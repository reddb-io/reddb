//! True 3-OS-process (`red` binary) sharded multi-writer cluster E2E test:
//! spawns 3 separate OS processes:
//!   - `node-1`: `red server --role cluster-member --no-auth`
//!   - `node-2`: `red server --role cluster-member --no-auth`
//!   - `node-3`: `red server --role cluster-member --no-auth`
//! with `REDDB_TOPOLOGY=cluster`, `REDDB_CLUSTER_REPLICATION_FACTOR=3`,
//! `REDDB_CLUSTER_COMMIT_POLICY=quorum`.
//!
//! Drives the cluster through the smart topology-aware
//! [`reddb_client::ClusterHttpClient`] (`RoutingCache` 1-hop owner routing),
//! verifies 3-node multi-writer writes + zero-duplicate scatter-gather reads,
//! sends OS-level `kill()` (TerminateProcess/SIGKILL) to `node-2`, measures
//! automatic per-range hot-mirror failover time, and verifies ZERO committed
//! rows lost and continued post-failover writes!

use std::fs::File;
use std::net::TcpListener;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use reddb_client::ClusterHttpClient;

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

fn extract_records(val: &serde_json::Value) -> Vec<serde_json::Map<String, serde_json::Value>> {
    let arr = val
        .get("result")
        .and_then(|r| r.get("records"))
        .or_else(|| val.get("rows"))
        .or_else(|| val.get("records"))
        .and_then(serde_json::Value::as_array);
    let Some(arr) = arr else {
        return Vec::new();
    };
    arr.iter()
        .filter_map(|item| {
            item.get("values")
                .and_then(serde_json::Value::as_object)
                .or_else(|| item.get("fields").and_then(serde_json::Value::as_object))
                .or_else(|| item.as_object())
                .cloned()
        })
        .collect()
}

fn extract_count(val: &serde_json::Value) -> Option<i64> {
    let records = extract_records(val);
    let first = records.first()?;
    for v in first.values() {
        if let Some(n) = v.as_i64() {
            return Some(n);
        }
        if let Some(f) = v.as_f64() {
            return Some(f as i64);
        }
    }
    None
}

#[test]
fn cli_three_os_process_sharded_cluster_multi_writer_and_sigkill_failover() {
    let dir = tempfile::tempdir().expect("tempdir");
    let ports = free_ports(6);
    let grpc_ports = [ports[0], ports[1], ports[2]];
    let http_ports = [ports[3], ports[4], ports[5]];

    let cluster_peers = format!(
        "node-1=grpc=http://127.0.0.1:{};http=http://127.0.0.1:{},node-2=grpc=http://127.0.0.1:{};http=http://127.0.0.1:{},node-3=grpc=http://127.0.0.1:{};http=http://127.0.0.1:{}",
        grpc_ports[0], http_ports[0],
        grpc_ports[1], http_ports[1],
        grpc_ports[2], http_ports[2],
    );

    let mut procs = Vec::new();
    for idx in 0..3 {
        let node_id = format!("node-{}", idx + 1);
        let node_dir = dir.path().join(&node_id);
        std::fs::create_dir_all(&node_dir).expect("mkdir node");
        let db_path = node_dir.join("data.rdb");
        let log_path = node_dir.join("server.log");
        let stdout_f = File::create(&log_path).expect("log file");
        let stderr_f = stdout_f.try_clone().expect("clone log");

        let child = Command::new(red_binary())
            .args([
                "server",
                "--role",
                "cluster-member",
                "--no-auth",
                "--path",
                db_path.to_str().unwrap(),
                "--grpc-bind",
                &format!("127.0.0.1:{}", grpc_ports[idx]),
                "--http-bind",
                &format!("127.0.0.1:{}", http_ports[idx]),
                "--workers",
                "2",
            ])
            .env("REDDB_TOPOLOGY", "cluster")
            .env("REDDB_NODE_ID", &node_id)
            .env("REDDB_CLUSTER_ID", "cli-e2e-cluster")
            .env("REDDB_CLUSTER_PEERS", &cluster_peers)
            .env("REDDB_CLUSTER_REPLICATION_FACTOR", "3")
            .env("REDDB_CLUSTER_RANGES_PER_COLLECTION", "6")
            .env("REDDB_CLUSTER_COMMIT_POLICY", "quorum")
            .env("REDDB_CLUSTER_FAILOVER_MS", "350")
            .env("REDDB_SUPERVISOR_HEARTBEAT_MS", "40")
            .env("REDDB_SUPERVISOR_ELECTION_TIMEOUT_MS", "240")
            .env("REDDB_SUPERVISOR_ELECTION_JITTER_MS", "60")
            .env("REDDB_SUPERVISOR_LEASE_WINDOW_MS", "1600")
            .env("REDDB_SUPERVISOR_LEASE_SAFETY_MARGIN_MS", "1200")
            .stdout(Stdio::from(stdout_f))
            .stderr(Stdio::from(stderr_f))
            .spawn()
            .expect("spawn red server cluster-member");
        procs.push(ChildGuard { child, log_path });
    }

    let seeds: Vec<String> = http_ports
        .iter()
        .map(|p| format!("http://127.0.0.1:{p}"))
        .collect();
    let client = ClusterHttpClient::new(seeds.clone());

    // Wait until all 3 OS processes are serving HTTP /cluster/topology.
    let boot_deadline = Instant::now() + Duration::from_secs(15);
    let mut ready = [false; 3];
    while Instant::now() < boot_deadline && !ready.iter().all(|r| *r) {
        for (i, seed) in seeds.iter().enumerate() {
            if !ready[i] {
                let probe = ClusterHttpClient::new([seed.as_str()]);
                if probe.refresh_topology().is_ok() {
                    ready[i] = true;
                }
            }
        }
        if !ready.iter().all(|r| *r) {
            std::thread::sleep(Duration::from_millis(60));
        }
    }
    assert!(
        ready.iter().all(|r| *r),
        "all 3 cluster processes must boot; logs:\n[n1]{}\n[n2]{}\n[n3]{}",
        procs[0].read_log(),
        procs[1].read_log(),
        procs[2].read_log(),
    );
    // Allow initial heartbeat quorum round to settle.
    std::thread::sleep(Duration::from_millis(250));

    // Create partitioned table and refresh smart client topology.
    client
        .query_any(
            "CREATE TABLE items (id BIGINT PRIMARY KEY, owner_hint TEXT, val BIGINT) PARTITION BY HASH (id)",
            None,
        )
        .expect("create items table");

    let range_count = client.refresh_topology().expect("refresh topology");
    assert_eq!(range_count, 6, "expected 6 hash-slot ranges across 3 nodes");

    // Write 60 rows via smart ClusterHttpClient (1-hop direct to each key's owner!).
    let mut owned_by_node2 = Vec::new();
    for id in 1..=60i64 {
        let key = id.to_string();
        if let Some(target) = client.target_owner_for("items", key.as_bytes()) {
            if target == seeds[1] {
                owned_by_node2.push(id);
            }
        }
        client
            .query_for_key(
                "items",
                key.as_bytes(),
                &format!(
                    "INSERT INTO items (id, owner_hint, val) VALUES ({id}, 'init', {})",
                    id * 7
                ),
                Some("quorum"),
            )
            .expect("1-hop quorum insert");
    }
    assert!(
        !owned_by_node2.is_empty(),
        "expected at least one of 60 keys to be owned by node-2"
    );

    let pre_count = client
        .query_any("SELECT COUNT(*) FROM items", None)
        .expect("pre-kill count");
    assert_eq!(
        extract_count(&pre_count),
        Some(60),
        "expected COUNT(*) == 60 before SIGKILL (reply={pre_count})"
    );

    // Let async 3rd mirror finish catching up (quorum 2/3 already acked sync).
    std::thread::sleep(Duration::from_millis(120));

    // HARD KILL OS Process 2 (`node-2`)!
    let kill_started = Instant::now();
    procs[1].kill_hard();

    // Poll surviving cluster topology until all ranges previously owned by
    // node-2 fail over to surviving hot-mirrors at epoch >= 2.
    let surviving_client = ClusterHttpClient::new([seeds[0].as_str(), seeds[2].as_str()]);
    let failover_deadline = Instant::now() + Duration::from_secs(8);
    let mut failover_done = false;
    while Instant::now() < failover_deadline {
        if surviving_client.refresh_topology().is_ok() {
            let cache = surviving_client.routing_cache();
            let routes = cache.ranges_for_collection("items");
            if routes.len() == 6 && routes.iter().all(|r| r.owner_id != "node-2") {
                failover_done = true;
                break;
            }
        }
        std::thread::sleep(Duration::from_millis(40));
    }
    let failover_ms = kill_started.elapsed().as_millis();
    assert!(
        failover_done,
        "node-2 ranges must auto-failover after SIGKILL; logs:\n[n1]{}\n[n3]{}",
        procs[0].read_log(),
        procs[2].read_log(),
    );
    eprintln!(
        "[phase-c-cli-e2e] 3-OS-process SIGKILL hot-mirror failover completed in {failover_ms} ms"
    );

    // Verify ZERO committed rows lost for every key originally owned by killed node-2!
    for id in &owned_by_node2 {
        let key = id.to_string();
        let reply = surviving_client
            .query_for_key(
                "items",
                key.as_bytes(),
                &format!("SELECT id, val FROM items WHERE id = {id}"),
                None,
            )
            .expect("read former node-2 key after SIGKILL");
        let rows = extract_records(&reply);
        assert_eq!(
            rows.len(),
            1,
            "committed row id={id} must survive node-2 SIGKILL (reply={reply})"
        );
        let got_val = rows[0]
            .get("val")
            .and_then(|v| v.as_i64().or_else(|| v.as_f64().map(|f| f as i64)));
        assert_eq!(got_val, Some(*id * 7));
    }

    // Verify scatter-gather COUNT(*) == 60 AND post-failover write succeeds!
    let post_count = surviving_client
        .query_any("SELECT COUNT(*) FROM items", None)
        .expect("post-kill count");
    assert_eq!(
        extract_count(&post_count),
        Some(60),
        "expected COUNT(*) == 60 after SIGKILL (reply={post_count})"
    );

    let sample_id = owned_by_node2[0];
    surviving_client
        .query_for_key(
            "items",
            sample_id.to_string().as_bytes(),
            &format!("UPDATE items SET val = 999999 WHERE id = {sample_id}"),
            Some("quorum"),
        )
        .expect("post-failover write to promoted range");
}
