use crate::runtime_ext::red_binary;
#[allow(unused_imports)]
use crate::runtime_ext::RuntimeTestExt;
#[allow(dead_code)]
#[path = "../../support/mod.rs"]
mod support;

use std::fs::File;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

const PROCESS_READY_TIMEOUT: Duration = Duration::from_secs(60);
const REPLICATION_TIMEOUT: Duration = Duration::from_secs(30);

#[path = "../../support/free_port.rs"]
mod free_port;

fn free_ports(count: usize) -> Vec<u16> {
    (0..count).map(|_| free_port::free_port()).collect()
}

struct ServerChild {
    child: Child,
    output_path: PathBuf,
}

struct FailoverConfig<'a> {
    backend_root: &'a Path,
    remote_key: &'a str,
    holder_id: &'a str,
    term: u64,
    lease_required: bool,
}

impl FailoverConfig<'_> {
    fn apply(&self, command: &mut Command) {
        command
            .env("RED_BACKEND", "fs")
            .env("RED_REMOTE_KEY", self.remote_key)
            .env("REDDB_LOCAL_BACKEND_ROOT", self.backend_root)
            .env("RED_LEASE_HOLDER_ID", self.holder_id)
            .env("RED_LEASE_TTL_SECS", "3")
            .env("RED_REPLICATION_TERM", self.term.to_string())
            .env(
                "RED_LEASE_REQUIRED",
                if self.lease_required { "true" } else { "false" },
            )
            .env("RED_BACKUP_ON_SHUTDOWN", "false");
    }
}

impl ServerChild {
    fn has_exited(&mut self) -> bool {
        self.child.try_wait().expect("").is_some()
    }
    fn stop_and_read_output(&mut self) -> String {
        let _ = self.child.kill();
        let _ = self.child.wait();
        std::fs::read_to_string(&self.output_path).unwrap_or_default()
    }
}

impl Drop for ServerChild {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn spawn_primary(path: &Path, http_port: u16, grpc_port: u16) -> ServerChild {
    spawn_primary_with_failover(path, http_port, grpc_port, None)
}

fn spawn_primary_with_failover(
    path: &Path,
    http_port: u16,
    grpc_port: u16,
    failover: Option<&FailoverConfig<'_>>,
) -> ServerChild {
    let output_path = path.with_extension("log");
    let output = File::create(&output_path).expect("");
    let mut command = Command::new(red_binary());
    command
        .args([
            "server",
            "--path",
            path.to_str().expect(""),
            "--grpc",
            "--http",
            "--grpc-bind",
            &format!("127.0.0.1:{grpc_port}"),
            "--http-bind",
            &format!("127.0.0.1:{http_port}"),
            "--role",
            "primary",
            "--storage-preset",
            "primary-replica-dev",
            "--no-auth",
        ])
        .stdin(Stdio::null())
        .stdout(output.try_clone().expect(""))
        .stderr(output);
    if let Some(failover) = failover {
        failover.apply(&mut command);
    }
    let child = command.spawn().expect("");
    ServerChild { child, output_path }
}

fn spawn_replica(
    path: &Path,
    http_port: u16,
    grpc_port: u16,
    primary_grpc_port: u16,
) -> ServerChild {
    spawn_replica_with_failover(path, http_port, grpc_port, primary_grpc_port, None)
}

fn spawn_replica_with_failover(
    path: &Path,
    http_port: u16,
    grpc_port: u16,
    primary_grpc_port: u16,
    failover: Option<&FailoverConfig<'_>>,
) -> ServerChild {
    let output_path = path.with_extension("log");
    let output = File::create(&output_path).expect("");
    let mut command = Command::new(red_binary());
    command
        .args([
            "replica",
            "--path",
            path.to_str().expect(""),
            "--primary-addr",
            &format!("http://127.0.0.1:{primary_grpc_port}"),
            "--grpc",
            "--grpc-bind",
            &format!("127.0.0.1:{grpc_port}"),
            "--http",
            "--http-bind",
            &format!("127.0.0.1:{http_port}"),
            "--storage-preset",
            "primary-replica-dev",
            "--no-auth",
        ])
        .stdin(Stdio::null())
        .stdout(output.try_clone().expect(""))
        .stderr(output);
    if let Some(failover) = failover {
        failover.apply(&mut command);
    }
    let child = command.spawn().expect("");
    ServerChild { child, output_path }
}

fn http_request(port: u16, method: &str, path: &str, body: Option<&str>) -> (u16, String) {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).expect("");
    stream
        .set_read_timeout(Some(Duration::from_secs(30)))
        .expect("");
    stream
        .set_write_timeout(Some(Duration::from_secs(5)))
        .expect("");
    let mut request =
        format!("{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n");
    if let Some(body) = body {
        request.push_str(&format!(
            "Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        ));
    } else {
        request.push_str("\r\n");
    }
    stream.write_all(request.as_bytes()).expect("");
    let mut response = Vec::new();
    stream.read_to_end(&mut response).expect("");
    let response = String::from_utf8_lossy(&response);
    let status = response
        .split_whitespace()
        .nth(1)
        .and_then(|value| value.parse::<u16>().ok())
        .unwrap_or(0);
    let body = response
        .split_once("\r\n\r\n")
        .map(|(_, body)| body)
        .unwrap_or_default()
        .to_string();
    (status, body)
}

fn wait_for_health(child: &mut ServerChild, port: u16, name: &str) {
    wait_for_probe(child, port, name, "/health");
}

fn wait_for_liveness(child: &mut ServerChild, port: u16, name: &str) {
    wait_for_probe(child, port, name, "/health/live");
}

fn wait_for_probe(child: &mut ServerChild, port: u16, name: &str, path: &str) {
    let deadline = Instant::now() + PROCESS_READY_TIMEOUT;
    let mut last_status_line = String::new();
    while Instant::now() < deadline {
        if child.has_exited() {
            let output = child.stop_and_read_output();
            panic!("{name} {output}");
        }
        if let Ok(mut stream) = TcpStream::connect(("127.0.0.1", port)) {
            let _ = stream.set_read_timeout(Some(Duration::from_secs(1)));
            let _ = stream.set_write_timeout(Some(Duration::from_secs(1)));
            let request =
                format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
            let _ = stream.write_all(request.as_bytes());
            let mut status_line = String::new();
            let _ = BufReader::new(stream).read_line(&mut status_line);
            if status_line.starts_with("HTTP/1.1 200") {
                return;
            }
            last_status_line = status_line;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    let output = child.stop_and_read_output();
    panic!("{name} {port} {last_status_line:?} {output}");
}

fn wait_for_exit(child: &mut ServerChild, timeout: Duration, name: &str) -> String {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if child.has_exited() {
            return std::fs::read_to_string(&child.output_path).unwrap_or_default();
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    let output = child.stop_and_read_output();
    panic!("{name} {timeout:?} {output}");
}

#[test]
fn cli_no_auth_primary_replicates_to_read_replica() {
    let temp = support::temp_data_dir("cli-primary-replica");
    let ports = free_ports(4);
    let (primary_http, primary_grpc, replica_http, replica_grpc) =
        (ports[0], ports[1], ports[2], ports[3]);
    let mut primary = spawn_primary(&temp.join("primary.rdb"), primary_http, primary_grpc);
    wait_for_health(&mut primary, primary_http, "primary");
    for query in [
        "CREATE TABLE repl_probe (id INTEGER, name TEXT)",
        "INSERT INTO repl_probe (id, name) VALUES (1, 'backlog')",
    ] {
        let body = format!(r#"{{"query":"{query}"}}"#);
        let (status, response) = http_request(primary_http, "POST", "/query", Some(&body));
        assert_eq!(status, 200);
    }
    let mut replica = spawn_replica(
        &temp.join("replica.rdb"),
        replica_http,
        replica_grpc,
        primary_grpc,
    );
    wait_for_health(&mut replica, replica_http, "replica");
    let healthy_deadline = Instant::now() + REPLICATION_TIMEOUT;
    loop {
        assert!(!replica.has_exited());
        let (status, body) = http_request(replica_http, "GET", "/replication/status", None);
        if status == 200 && body.contains("\"state\":\"healthy\"") {
            break;
        }
        assert!(Instant::now() < healthy_deadline);
        std::thread::sleep(Duration::from_millis(100));
    }
    let visible_deadline = Instant::now() + REPLICATION_TIMEOUT;
    loop {
        assert!(!replica.has_exited());
        let (status, body) = http_request(
            replica_http,
            "POST",
            "/query",
            Some(r#"{"query":"SELECT * FROM repl_probe WHERE id = 1"}"#),
        );
        if status == 200 && body.contains("backlog") {
            break;
        }
        assert!(Instant::now() < visible_deadline);
        std::thread::sleep(Duration::from_millis(50));
    }
    let (status, response) = http_request(
        primary_http,
        "POST",
        "/query",
        Some(r#"{"query":"INSERT INTO repl_probe (id, name) VALUES (2, 'live')"}"#),
    );
    assert_eq!(status, 200);
    let live_deadline = Instant::now() + REPLICATION_TIMEOUT;
    loop {
        assert!(!replica.has_exited());
        let (status, body) = http_request(
            replica_http,
            "POST",
            "/query",
            Some(r#"{"query":"SELECT * FROM repl_probe WHERE id = 2"}"#),
        );
        if status == 200 && body.contains("live") {
            break;
        }
        assert!(Instant::now() < live_deadline);
        std::thread::sleep(Duration::from_millis(50));
    }
    let (status, body) = http_request(primary_http, "GET", "/replication/status", None);
    assert_eq!(status, 200);
    assert!(body.contains("\"replica_count\":1"));
    #[cfg(feature = "grpc")]
    {
        use reddb_client::{QueryOptions, Reddb, ValueOut};
        fn contains_text(result: &reddb_client::QueryResult, expected: &str) -> bool {
            result
                .rows
                .iter()
                .flatten()
                .any(|(_, value)| matches!(value, ValueOut::String(value) if value == expected))
        }
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("");
        let uri = format!("grpc://127.0.0.1:{primary_grpc},127.0.0.1:{replica_grpc}");
        let client = runtime.block_on(Reddb::connect(&uri)).expect("");
        runtime
            .block_on(client.query("INSERT INTO repl_probe (id, name) VALUES (3, 'public-facade')"))
            .expect("");
        let facade_deadline = Instant::now() + REPLICATION_TIMEOUT;
        loop {
            let result = runtime.block_on(client.query_with_options(
                "SELECT name FROM repl_probe WHERE id = 3",
                QueryOptions::local(),
            ));
            if result
                .as_ref()
                .is_ok_and(|result| contains_text(result, "public-facade"))
            {
                break;
            }
            if Instant::now() >= facade_deadline {
                let primary_row = http_request(
                    primary_http,
                    "POST",
                    "/query",
                    Some(r#"{"query":"SELECT * FROM repl_probe WHERE id = 3"}"#),
                );
                let primary_status = http_request(primary_http, "GET", "/replication/status", None);
                let replica_status = http_request(replica_http, "GET", "/replication/status", None);
                panic!("{result:?} {primary_row:?} {primary_status:?} {replica_status:?}");
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        drop(primary);
        let local = runtime
            .block_on(client.query_with_options(
                "SELECT name FROM repl_probe WHERE id = 3",
                QueryOptions::local(),
            ))
            .expect("");
        assert!(contains_text(&local, "public-facade"));
        let strong = runtime.block_on(client.query_with_options(
            "SELECT name FROM repl_probe WHERE id = 3",
            QueryOptions::strong(),
        ));
        assert!(strong.is_err());
        let write = runtime.block_on(
            client.query("INSERT INTO repl_probe (id, name) VALUES (4, 'must-not-reach-replica')"),
        );
        assert!(write.is_err());
    }
}

#[test]
fn fresh_replica_requires_a_successful_snapshot_without_auth() {
    let directory = tempfile::tempdir().expect("");
    let path = directory.path().join("replica.rdb");
    let ports = free_ports(3);
    let mut replica = spawn_replica(&path, ports[0], ports[1], ports[2]);
    let _output = wait_for_exit(
        &mut replica,
        PROCESS_READY_TIMEOUT,
        "unbootstrapped replica",
    );
    assert!(!replica.child.wait().expect("").success());
    assert!(!path.exists());
}

#[test]
fn two_replicas_at_one_frontier_recover_a_single_counter() {
    let directory = tempfile::tempdir().expect("");
    let ports = free_ports(6);
    let paths = ["primary.rdb", "first.rdb", "second.rdb"].map(|name| directory.path().join(name));
    let mut primary = spawn_primary(&paths[0], ports[0], ports[1]);
    wait_for_health(&mut primary, ports[0], "primary");
    let query = |port, sql: &str, policy: &str| {
        let body = format!(r#"{{"query":"{sql}","commit_policy":"{policy}"}}"#);
        let (status, reply) = http_request(port, "POST", "/query", Some(&body));
        assert_eq!(status, 200);
        serde_json::from_str::<serde_json::Value>(&reply).expect("")
    };
    query(ports[0], "CREATE KV counters", "local");
    query(
        ports[0],
        "KV INCR counters.hot BY 99 EXPIRE 300000 ms",
        "local",
    );
    let mut replicas = Vec::new();
    for node in 1..=2 {
        let port = ports[2 * node];
        let mut replica = spawn_replica(&paths[node], port, ports[2 * node + 1], ports[1]);
        wait_for_liveness(&mut replica, port, "replica");
        let result = query(port, "KV GET counters.hot", "local");
        assert_eq!(result["result"]["records"][0]["values"]["value"], 99);
        replicas.push(replica);
    }
    let wait_for_replay = |write: &serde_json::Value| {
        let token = write["bookmark"]
            .as_str()
            .expect("acknowledged write bookmark");
        let target = reddb::replication::CausalBookmark::decode(token).expect("commit bookmark");
        let deadline = Instant::now() + REPLICATION_TIMEOUT;
        for port in [ports[2], ports[4]] {
            loop {
                let (status, body) = http_request(port, "GET", "/replication/status", None);
                assert_eq!(status, 200, "replica {port}: {body}");
                let progress: serde_json::Value =
                    serde_json::from_str(&body).expect("replica status JSON");
                assert_eq!(progress["current_term"], target.term(), "{body}");
                let applied = progress["last_applied_lsn"].as_u64().expect("applied LSN");
                if applied >= target.commit_lsn() {
                    break;
                }
                assert!(
                    Instant::now() < deadline,
                    "replica {port} did not apply {target:?}: {body}"
                );
                std::thread::sleep(Duration::from_millis(10));
            }
        }
    };
    let increment = |expected: i64| {
        let result = query(ports[0], "KV INCR counters.hot BY 1", "ack_n=2");
        assert_eq!(result["result"]["records"][0]["values"]["value"], expected);
        result
    };
    increment(100);
    wait_for_replay(&increment(101));
    for port in [ports[2], ports[4]] {
        let result = query(port, "KV GET counters.hot", "local");
        assert_eq!(result["result"]["records"][0]["values"]["value"], 101);
    }
    let created = query(ports[0], "CREATE KV late", "ack_n=2");
    wait_for_replay(&created);
    for port in [ports[0], ports[2], ports[4]] {
        let catalog = query(port, "SHOW COLLECTIONS WHERE name = 'late'", "local");
        assert_eq!(catalog["result"]["records"][0]["values"]["model"], "kv");
    }
    for (delta, expected) in [(1, 1), (2, 3), (4, 7)] {
        let sql = format!("KV INCR late.hot BY {delta}");
        let reply = query(ports[0], &sql, "ack_n=2");
        assert_eq!(reply["result"]["records"][0]["values"]["value"], expected);
        wait_for_replay(&reply);
        for port in [ports[0], ports[2], ports[4]] {
            let reply = query(port, "KV GET late.hot", "local");
            assert_eq!(reply["result"]["records"][0]["values"]["value"], expected);
        }
    }
    drop(primary);
    drop(replicas);
    for path in paths {
        let runtime = reddb::RedDBRuntime::with_options(
            reddb::RedDBOptions::persistent(&path)
                .with_storage_profile(reddb::StorageDeployPreset::PrimaryReplicaDev.selection())
                .expect(""),
        )
        .expect("");
        for (sql, expected) in [("KV GET late.hot", 7), ("KV INCR late.hot BY 4", 11)] {
            let reply = runtime.exec(sql);
            assert_eq!(
                reply.result.records[0].get("value"),
                Some(&reddb_types::Value::Integer(expected))
            );
        }
        let rows = runtime.exec("SELECT value FROM counters");
        assert_eq!(rows.result.len(), 1);
        let next = runtime.exec("KV INCR counters.hot BY 1");
        assert_eq!(
            next.result.records[0].get("value"),
            Some(&reddb_types::Value::Integer(102))
        );
    }
}

#[test]
fn cli_replication_snapshots_preserve_independent_native_generations() {
    use reddb::grpc::proto::red_db_client::RedDbClient;
    use reddb::grpc::proto::Empty;
    use reddb_wire::replication::BaseBackupChunk;
    let temp = support::temp_data_dir("cli-native-replication-snapshot");
    let ports = free_ports(2);
    let mut primary = spawn_primary(&temp.join("primary.rdb"), ports[0], ports[1]);
    wait_for_health(&mut primary, ports[0], "snapshot source");
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("");
    let endpoint =
        tonic::transport::Endpoint::from_shared(format!("http://127.0.0.1:{}", ports[1]))
            .expect("")
            .connect_timeout(Duration::from_secs(5))
            .timeout(Duration::from_secs(15));
    let channel = runtime.block_on(endpoint.connect()).expect("");
    let mut client = RedDbClient::new(channel).max_decoding_message_size(64 * 1024 * 1024);
    let mut snapshots = Vec::new();
    for (ordinal, query, expected) in [
        (
            1,
            "INSERT INTO snapshot_probe (id, name) VALUES (1, 'original')",
            "original",
        ),
        (
            2,
            "UPDATE snapshot_probe SET name = 'updated' WHERE id = 1",
            "updated",
        ),
    ] {
        let body = format!(r#"{{"query":"{query}"}}"#);
        let (status, response) = http_request(ports[0], "POST", "/query", Some(&body));
        assert_eq!(status, 200);
        let mut request = tonic::Request::new(Empty {});
        request
            .metadata_mut()
            .insert("x-reddb-replica-id", "snapshot-reader".parse().expect(""));
        let reply = runtime
            .block_on(client.replication_snapshot(request))
            .unwrap_or_else(|error| {
                panic!(
                    "{error:?} {}",
                    std::fs::read_to_string(&primary.output_path).unwrap_or_default()
                )
            })
            .into_inner();
        assert!(reply.ok);
        let chunk = BaseBackupChunk::decode_json(reply.payload.as_bytes()).expect("");
        assert!(chunk.snapshot_complete);
        let lsn = chunk.snapshot_lsn.expect("");
        let bytes = chunk.snapshot_hex.expect("");
        assert_eq!(chunk.snapshot_total_bytes, Some(bytes.len() as u64));
        let path = temp.join(format!("snapshot-{ordinal}.rdb"));
        std::fs::write(&path, bytes).expect("");
        snapshots.push((path, expected, lsn));
    }
    assert!(snapshots[1].2 > snapshots[0].2);
    for (path, expected, _) in snapshots {
        let reader = reddb::RedDBRuntime::with_options(
            reddb::RedDBOptions::persistent(&path)
                .with_storage_profile(reddb::StorageDeployPreset::PrimaryReplicaDev.selection())
                .expect("")
                .with_read_only(true),
        )
        .expect("");
        let point = reader.exec("SELECT name FROM snapshot_probe WHERE id = 1");
        assert_eq!(point.result.len(), 1);
        assert_eq!(
            point.result.records[0]
                .get("name")
                .and_then(|value| value.as_text()),
            Some(expected)
        );
        let scan = reader.exec("SELECT name FROM snapshot_probe");
        assert_eq!(scan.result.len(), 1);
        assert_eq!(
            scan.result.records[0]
                .get("name")
                .and_then(|value| value.as_text()),
            Some(expected)
        );
    }
}

#[test]
fn cli_manual_promotion_recovers_a_replica_below_the_fork_and_fences_the_old_primary() {
    use reddb_client::{QueryOptions, Reddb, ValueOut};
    use reddb_wire::replication::{FailoverPromotionReply, FailoverPromotionRequest};
    fn contains_text(result: &reddb_client::QueryResult, expected: &str) -> bool {
        result
            .rows
            .iter()
            .flatten()
            .any(|(_, value)| matches!(value, ValueOut::String(value) if value == expected))
    }
    fn wait_for_follower_row(port: u16, id: u64, expected: &str) {
        let deadline = Instant::now() + REPLICATION_TIMEOUT;
        let query = format!(r#"{{"query":"SELECT name FROM failover_probe WHERE id = {id}"}}"#);
        loop {
            let (status, row) = http_request(port, "POST", "/query", Some(&query));
            let (_, health) = http_request(port, "GET", "/replication/status", None);
            if status == 200 && row.contains(expected) && health.contains(r#""state":"healthy""#) {
                break;
            }
            assert!(Instant::now() < deadline);
            std::thread::sleep(Duration::from_millis(50));
        }
    }
    let temp = support::temp_data_dir("cli-manual-promotion");
    let backend_root = temp.join("lease-backend");
    std::fs::create_dir_all(&backend_root).expect("");
    let primary_path = temp.join("primary.rdb");
    let replica_path = temp.join("replica.rdb");
    let follower_path = temp.join("follower.rdb");
    let ports = free_ports(8);
    let (primary_http, primary_grpc, replica_http, replica_grpc, stale_http, stale_grpc) =
        (ports[0], ports[1], ports[2], ports[3], ports[4], ports[5]);
    let (follower_http, follower_grpc) = (ports[6], ports[7]);
    let primary_failover = FailoverConfig {
        backend_root: &backend_root,
        remote_key: "manual-promotion",
        holder_id: "primary-a",
        term: 1,
        lease_required: true,
    };
    let replica_failover = FailoverConfig {
        backend_root: &backend_root,
        remote_key: "manual-promotion",
        holder_id: "replica-b",
        term: 1,
        lease_required: false,
    };
    let mut primary = spawn_primary_with_failover(
        &primary_path,
        primary_http,
        primary_grpc,
        Some(&primary_failover),
    );
    wait_for_health(&mut primary, primary_http, "leased primary");
    for query in [
        "CREATE TABLE failover_probe (id INTEGER, name TEXT)",
        "INSERT INTO failover_probe (id, name) VALUES (1, 'initial-snapshot')",
    ] {
        let body = format!(r#"{{"query":"{query}"}}"#);
        let (status, response) = http_request(primary_http, "POST", "/query", Some(&body));
        assert_eq!(status, 200);
    }
    let mut replica = spawn_replica_with_failover(
        &replica_path,
        replica_http,
        replica_grpc,
        primary_grpc,
        Some(&replica_failover),
    );
    wait_for_health(&mut replica, replica_http, "promotion candidate");
    let replicated_deadline = Instant::now() + REPLICATION_TIMEOUT;
    loop {
        let (status, body) = http_request(
            replica_http,
            "POST",
            "/query",
            Some(r#"{"query":"SELECT * FROM failover_probe WHERE id = 1"}"#),
        );
        let (_, replication) = http_request(replica_http, "GET", "/replication/status", None);
        if status == 200
            && body.contains("initial-snapshot")
            && replication.contains("\"state\":\"healthy\"")
        {
            break;
        }
        assert!(Instant::now() < replicated_deadline);
        std::thread::sleep(Duration::from_millis(100));
    }
    let follower_failover = FailoverConfig {
        holder_id: "follower-c",
        ..replica_failover
    };
    let mut follower = spawn_replica_with_failover(
        &follower_path,
        follower_http,
        follower_grpc,
        primary_grpc,
        Some(&follower_failover),
    );
    wait_for_health(
        &mut follower,
        follower_http,
        "lagging promotion-era replica",
    );
    wait_for_follower_row(follower_http, 1, "initial-snapshot");
    let _ = follower.stop_and_read_output();
    let follower_replica_id = {
        let reader = reddb::RedDBRuntime::with_options(
            reddb::RedDBOptions::persistent(&follower_path)
                .with_storage_profile(reddb::StorageDeployPreset::PrimaryReplicaDev.selection())
                .expect("")
                .with_read_only(true),
        )
        .expect("");
        let replica_id = reader.replication_replica_id();
        assert!(!replica_id.is_empty());
        replica_id
    };
    let (status, update) = http_request(
        primary_http,
        "POST",
        "/query",
        Some(r#"{"query":"UPDATE failover_probe SET name = 'before-promotion' WHERE id = 1"}"#),
    );
    assert_eq!(status, 200);
    wait_for_follower_row(replica_http, 1, "before-promotion");
    let legacy_payload = backend_root.join("manual-promotion");
    let legacy_payload_bytes = b"a replica must not publish over this backend object";
    std::fs::write(&legacy_payload, legacy_payload_bytes).expect("");
    let (status, checkpoint) = http_request(replica_http, "POST", "/checkpoint", None);
    assert_eq!(status, 200);
    assert_eq!(
        std::fs::read(&legacy_payload).expect(""),
        legacy_payload_bytes
    );
    let _ = primary.stop_and_read_output();
    let foreign_head = backend_root.join("manual-promotion.serverless/HEAD.json");
    std::fs::create_dir_all(foreign_head.parent().expect("")).expect("");
    let foreign_head_bytes = b"unrelated serverless publication must remain untouched";
    std::fs::write(&foreign_head, foreign_head_bytes).expect("");
    let request = FailoverPromotionRequest {
        holder_id: Some("replica-b".to_string()),
        ttl_ms: Some(30_000),
    };
    let request = String::from_utf8(request.encode_json()).expect("");
    let promotion_deadline = Instant::now() + Duration::from_secs(10);
    let promotion = loop {
        let (status, body) = http_request(
            replica_http,
            "POST",
            "/admin/failover/promote",
            Some(&request),
        );
        if status == 200 {
            break FailoverPromotionReply::decode_json(body.as_bytes()).expect("");
        }
        assert_eq!(status, 409);
        assert!(Instant::now() < promotion_deadline);
        std::thread::sleep(Duration::from_millis(100));
    };
    assert_eq!(promotion.holder_id, "replica-b");
    assert_eq!(promotion.term, 2);
    assert!(promotion.applied_lsn > 0);
    let _ = replica.stop_and_read_output();
    let promoted_failover = FailoverConfig {
        backend_root: &backend_root,
        remote_key: "manual-promotion",
        holder_id: "replica-b",
        term: promotion.term,
        lease_required: true,
    };
    let mut promoted = spawn_primary_with_failover(
        &replica_path,
        replica_http,
        replica_grpc,
        Some(&promoted_failover),
    );
    wait_for_health(&mut promoted, replica_http, "promoted primary");
    let (status, retention) = http_request(replica_http, "GET", "/replication/status", None);
    assert_eq!(status, 200);
    assert!(retention.contains(r#""wal_retention_error":false"#));
    let follower_failover = FailoverConfig {
        term: promotion.term,
        ..follower_failover
    };
    let mut follower = spawn_replica_with_failover(
        &follower_path,
        follower_http,
        follower_grpc,
        replica_grpc,
        Some(&follower_failover),
    );
    wait_for_health(
        &mut follower,
        follower_http,
        "replica following the new primary",
    );
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("");
    let client = runtime
        .block_on(Reddb::connect(&format!("grpc://127.0.0.1:{replica_grpc}")))
        .expect("");
    runtime
        .block_on(
            client.query("INSERT INTO failover_probe (id, name) VALUES (2, 'after-promotion')"),
        )
        .expect("");
    let before = runtime
        .block_on(client.query_with_options(
            "SELECT name FROM failover_probe WHERE id = 1",
            QueryOptions::strong(),
        ))
        .expect("");
    let after = runtime
        .block_on(client.query_with_options(
            "SELECT name FROM failover_probe WHERE id = 2",
            QueryOptions::strong(),
        ))
        .expect("");
    assert!(contains_text(&before, "before-promotion"));
    assert!(contains_text(&after, "after-promotion"));
    wait_for_follower_row(follower_http, 1, "before-promotion");
    wait_for_follower_row(follower_http, 2, "after-promotion");
    let rebootstrap_marker = reddb_file::layout::rebootstrap_ready_marker_path(&follower_path);
    let rebootstrap_pending = reddb_file::layout::rebootstrap_pending_path(&follower_path);
    assert!(!rebootstrap_marker.exists() && !rebootstrap_pending.exists());
    let _ = follower.stop_and_read_output();
    follower = spawn_replica_with_failover(
        &follower_path,
        follower_http,
        follower_grpc,
        replica_grpc,
        Some(&follower_failover),
    );
    wait_for_liveness(
        &mut follower,
        follower_http,
        "replica after a restart on its new copy",
    );
    wait_for_follower_row(follower_http, 1, "before-promotion");
    wait_for_follower_row(follower_http, 2, "after-promotion");
    assert_eq!(std::fs::read(&foreign_head).expect(""), foreign_head_bytes);
    let _ = promoted.stop_and_read_output();
    let lease_path = backend_root.join(reddb_file::serverless_writer_lease_key(
        "leases/",
        "manual-promotion",
    ));
    let expired_lease_bytes = std::fs::read(&lease_path).expect("");
    let expired_lease =
        reddb_file::decode_serverless_writer_lease_json(&expired_lease_bytes).expect("");
    assert_eq!(expired_lease.term, promotion.term);
    let lease_expiry_deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let now_ms = u64::try_from(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("")
                .as_millis(),
        )
        .expect("");
        if expired_lease.is_expired(now_ms) {
            break;
        }
        assert!(Instant::now() < lease_expiry_deadline);
        std::thread::sleep(Duration::from_millis(25));
    }
    let mut stale_primary = spawn_primary_with_failover(
        &primary_path,
        stale_http,
        stale_grpc,
        Some(&primary_failover),
    );
    let stale_output = wait_for_exit(&mut stale_primary, Duration::from_secs(10), "stale primary");
    assert!(stale_output
        .to_ascii_lowercase()
        .contains("fenced lease op"));
    assert_eq!(std::fs::read(&lease_path).expect(""), expired_lease_bytes);
    let mut reopened = spawn_primary_with_failover(
        &replica_path,
        replica_http,
        replica_grpc,
        Some(&promoted_failover),
    );
    wait_for_health(&mut reopened, replica_http, "restarted promoted primary");
    let client = runtime
        .block_on(Reddb::connect(&format!("grpc://127.0.0.1:{replica_grpc}")))
        .expect("");
    for (id, expected) in [(1, "before-promotion"), (2, "after-promotion")] {
        let result = runtime
            .block_on(client.query_with_options(
                &format!("SELECT name FROM failover_probe WHERE id = {id}"),
                QueryOptions::strong(),
            ))
            .expect("");
        assert_eq!(result.rows.len(), 1);
        assert!(contains_text(&result, expected));
    }
    runtime
        .block_on(client.query("INSERT INTO failover_probe (id, name) VALUES (3, 'after-restart')"))
        .expect("");
    wait_for_follower_row(follower_http, 3, "after-restart");
    let _ = follower.stop_and_read_output();
    let recovered_follower = reddb::RedDBRuntime::with_options(
        reddb::RedDBOptions::persistent(&follower_path)
            .with_storage_profile(reddb::StorageDeployPreset::PrimaryReplicaDev.selection())
            .expect("")
            .with_read_only(true),
    )
    .expect("");
    assert_eq!(
        recovered_follower.replication_replica_id(),
        follower_replica_id
    );
    drop(recovered_follower);
    let scan = runtime
        .block_on(client.query_with_options(
            "SELECT id, name FROM failover_probe ORDER BY id",
            QueryOptions::strong(),
        ))
        .expect("");
    assert_eq!(scan.rows.len(), 3);
    for expected in ["before-promotion", "after-promotion", "after-restart"] {
        assert!(contains_text(&scan, expected));
    }
    let (status, checkpoint) = http_request(replica_http, "POST", "/checkpoint", None);
    assert_eq!(status, 200);
    let backup = reddb::RedDBRuntime::with_options(
        reddb::RedDBOptions::persistent(backend_root.join("manual-promotion"))
            .with_storage_profile(reddb::StorageDeployPreset::PrimaryReplicaDev.selection())
            .expect("")
            .with_read_only(true),
    )
    .expect("");
    let catalog = backup.primary_replica_slot_catalog().expect("").expect("");
    assert_eq!(catalog.timeline.0, 2);
    assert!(!catalog.slots.is_empty());
    assert_eq!(catalog.slots.len(), 1);
    assert_eq!(catalog.slots[0].replica_id, follower_replica_id);
    assert!(catalog.slots.iter().all(|slot| slot.timeline.0 == 2));
    backup
        .primary_replica_wal_retention_plan()
        .expect("")
        .expect("");
    let restored = backup.exec("SELECT id, name FROM failover_probe ORDER BY id");
    assert_eq!(restored.result.records.len(), 3);
    let names: Vec<_> = restored
        .result
        .records
        .iter()
        .map(|row| row.get("name").and_then(|value| value.as_text()).expect(""))
        .collect();
    assert_eq!(
        names,
        ["before-promotion", "after-promotion", "after-restart"]
    );
    assert_eq!(std::fs::read(&foreign_head).expect(""), foreign_head_bytes);
}
