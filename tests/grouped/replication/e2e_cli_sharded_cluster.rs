//! True 3-OS-process (`red` binary) sharded multi-writer cluster E2E test:
//! spawns 3 `cluster-member` processes with RF=3 and quorum commit policy,
//! drives 1-hop owner routing via `ClusterHttpClient`, hard-kills `node-2`,
//! and verifies automatic failover with zero committed rows lost.

use std::process::Command;
use std::time::{Duration, Instant};

use reddb_client::ClusterHttpClient;

use crate::repl_helpers::{free_ports, red_binary, ChildGuard};

fn extract_records(val: &serde_json::Value) -> Vec<serde_json::Map<String, serde_json::Value>> {
    val.get("result")
        .and_then(|r| r.get("records"))
        .or_else(|| val.get("rows"))
        .or_else(|| val.get("records"))
        .and_then(serde_json::Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(|item| {
                    item.get("values")
                        .and_then(serde_json::Value::as_object)
                        .or_else(|| item.get("fields").and_then(serde_json::Value::as_object))
                        .or_else(|| item.as_object())
                        .cloned()
                })
                .collect()
        })
        .unwrap_or_default()
}

fn extract_count(val: &serde_json::Value) -> Option<i64> {
    extract_records(val)
        .first()?
        .values()
        .find_map(|v| v.as_i64().or_else(|| v.as_f64().map(|f| f as i64)))
}

#[test]
fn cli_three_os_process_sharded_cluster_multi_writer_and_sigkill_failover() {
    let dir = tempfile::tempdir().expect("tempdir");
    let ports = free_ports(6);
    let (grpc_ports, http_ports) = (&ports[0..3], &ports[3..6]);

    let cluster_peers = (0..3)
        .map(|i| {
            format!(
                "node-{}=grpc=http://127.0.0.1:{};http=http://127.0.0.1:{}",
                i + 1,
                grpc_ports[i],
                http_ports[i]
            )
        })
        .collect::<Vec<_>>()
        .join(",");

    let mut procs: Vec<ChildGuard> = (0..3)
        .map(|idx| {
            let node_id = format!("node-{}", idx + 1);
            let node_dir = dir.path().join(&node_id);
            std::fs::create_dir_all(&node_dir).expect("mkdir node");
            let db_path = node_dir.join("data.rdb");
            let mut cmd = Command::new(red_binary());
            cmd.args([
                "server",
                "--role",
                "cluster-member",
                "--no-auth",
                "--path",
                db_path.to_str().expect("utf-8 path"),
                "--grpc-bind",
                &format!("127.0.0.1:{}", grpc_ports[idx]),
                "--http-bind",
                &format!("127.0.0.1:{}", http_ports[idx]),
                "--workers",
                "2",
            ])
            .envs([
                ("REDDB_TOPOLOGY", "cluster"),
                ("REDDB_NODE_ID", &node_id),
                ("REDDB_CLUSTER_ID", "cli-e2e-cluster"),
                ("REDDB_CLUSTER_PEERS", &cluster_peers),
                ("REDDB_CLUSTER_REPLICATION_FACTOR", "3"),
                ("REDDB_CLUSTER_RANGES_PER_COLLECTION", "6"),
                ("REDDB_CLUSTER_COMMIT_POLICY", "quorum"),
                ("REDDB_CLUSTER_FAILOVER_MS", "350"),
                ("REDDB_SUPERVISOR_HEARTBEAT_MS", "40"),
                ("REDDB_SUPERVISOR_ELECTION_TIMEOUT_MS", "240"),
                ("REDDB_SUPERVISOR_ELECTION_JITTER_MS", "60"),
                ("REDDB_SUPERVISOR_LEASE_WINDOW_MS", "1600"),
                ("REDDB_SUPERVISOR_LEASE_SAFETY_MARGIN_MS", "1200"),
            ]);
            ChildGuard::spawn_logged(cmd, node_dir.join("server.log"))
        })
        .collect();

    let seeds: Vec<String> = http_ports
        .iter()
        .map(|p| format!("http://127.0.0.1:{p}"))
        .collect();
    let client = ClusterHttpClient::new(seeds.clone());

    let boot_deadline = Instant::now() + Duration::from_secs(15);
    let mut ready = [false; 3];
    while Instant::now() < boot_deadline && !ready.iter().all(|r| *r) {
        for (i, seed) in seeds.iter().enumerate() {
            if !ready[i]
                && ClusterHttpClient::new([seed.as_str()])
                    .refresh_topology()
                    .is_ok()
            {
                ready[i] = true;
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
    std::thread::sleep(Duration::from_millis(250));

    client
        .query_any("CREATE TABLE items (id BIGINT PRIMARY KEY, owner_hint TEXT, val BIGINT) PARTITION BY HASH (id)", None)
        .expect("create items table");
    assert_eq!(
        client.refresh_topology().expect("refresh topology"),
        6,
        "expected 6 hash-slot ranges across 3 nodes"
    );

    let mut owned_by_node2 = Vec::new();
    for id in 1..=60i64 {
        let key = id.to_string();
        if client.target_owner_for("items", key.as_bytes()).as_deref() == Some(seeds[1].as_str()) {
            owned_by_node2.push(id);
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

    std::thread::sleep(Duration::from_millis(120));
    let kill_started = Instant::now();
    procs[1].kill_hard();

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
