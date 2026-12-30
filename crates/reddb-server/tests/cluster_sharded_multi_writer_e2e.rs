//! Live multi-node TCP E2E tests for Phase C (Sharded Multi-Writer Cluster):
//! 1. 3-node concurrent multi-writer scaling across 6 hash-slot ranges (`RF=3`,
//!    `CommitPolicy::Quorum` = 2-of-3 hot-mirror acks), transparent any-node
//!    forwarding (`ForwardCoordinator`), zero-duplicate scatter-gather reads
//!    (`ReadFanout`), and globally disjoint 16-bit-prefixed `EntityId`s.
//! 2. `RoutingPolicy::redirect_only()` returning canonical HTTP `421` +
//!    `X-RedDB-Moved` header AND RedWire `MessageKind::MovedRedirect` (`0x31`)
//!    frames with exact `slot`, `range_id`, `owner_addr`, `ownership_epoch`,
//!    and `catalog_version`.
//! 3. Automatic per-range hot-mirror failover when a data node crashes:
//!    Supervisor leader promotes dead node's ranges at `epoch = 2`, zero
//!    committed `RF=3` rows lost, new writes succeed immediately, and a zombie
//!    ex-owner's stale `epoch = 1` `ReplicateRangeBatch` is fenced (`fenced=true`).
//! 4. Explicit `BEGIN` transaction spanning two writers rejected cleanly with
//!    `WriteTransactionReject::CrossRange`.

extern crate reddb_server as reddb;
#[path = "../../../tests/support/prometheus.rs"]
mod prometheus;

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use reddb_grpc_proto::red_db_client::RedDbClient;
use reddb_grpc_proto::supervisor::red_db_supervisor_client::RedDbSupervisorClient;
use reddb_grpc_proto::supervisor::{ClusterRangeBatchRequest, ClusterTopologyRequest};
use reddb_grpc_proto::QueryRequest as GrpcQueryRequest;
use reddb_server::api::RedDBOptions;
use reddb_server::auth::{AuthConfig, AuthStore};
use reddb_server::cluster::{
    ClusterConfig, ClusterPeerInfo, CollectionId, LiveClusterCoordinator, RoutingPolicy,
};
use reddb_server::grpc::{GrpcServerOptions, RedDBGrpcServer};
use reddb_server::replication::supervisor::{SupervisorConfig, SupervisorMode, SupervisorNode};
use reddb_server::replication::{CommitPolicy, FailoverProfile};
use reddb_server::runtime::query_request::{
    ParamValue, PreparedRegistry, QueryRequest, QueryRequestExecutor,
};
use reddb_server::runtime::RedDBRuntime;
use reddb_server::server::{RedDBServer, ServerOptions};
use reddb_types::Value;
use reddb_wire::replication::{ChangeOperation, ChangeRecord};

fn bind_free_tcp() -> (TcpListener, u16) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    let port = listener.local_addr().expect("local addr").port();
    (listener, port)
}

fn exec_sql(
    runtime: &RedDBRuntime,
    sql: &str,
) -> Result<reddb_server::runtime::OwnedQueryResult, reddb_server::api::RedDBError> {
    let prepared = PreparedRegistry::new();
    QueryRequestExecutor::new(runtime, &prepared).execute(QueryRequest::sql(sql, Vec::new()))
}

fn http_request(port: u16, method: &str, path: &str, body: Option<&str>) -> (u16, String, String) {
    http_request_as(port, method, path, "application/json", body)
}

fn http_request_as(
    port: u16,
    method: &str,
    path: &str,
    content_type: &str,
    body: Option<&str>,
) -> (u16, String, String) {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).expect("connect http");
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .expect("timeout");
    let payload = body.unwrap_or("");
    let req = format!(
        "{method} {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{payload}",
        payload.len()
    );
    stream.write_all(req.as_bytes()).expect("write http");
    let mut resp = String::new();
    stream.read_to_string(&mut resp).expect("read http");
    let (headers, body) = resp.split_once("\r\n\r\n").unwrap_or((&resp, ""));
    let status = headers
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|c| c.parse::<u16>().ok())
        .unwrap_or(0);
    (status, headers.to_string(), body.to_string())
}

struct LiveClusterNode {
    node_id: String,
    grpc_addr: String,
    http_port: u16,
    runtime: RedDBRuntime,
    supervisor: Arc<SupervisorNode>,
    coordinator: Arc<LiveClusterCoordinator>,
    grpc_task: tokio::task::JoinHandle<()>,
    _http_thread: std::thread::JoinHandle<std::io::Result<()>>,
}

impl LiveClusterNode {
    fn kill(self) {
        self.supervisor.stop();
        self.grpc_task.abort();
        drop(self.runtime);
    }
}

async fn boot_three_node_cluster(
    dir: &Path,
    commit_policy: CommitPolicy,
    ranges_per_collection: usize,
) -> Vec<LiveClusterNode> {
    boot_three_node_cluster_with_lease(dir, commit_policy, ranges_per_collection, 2500, 2200).await
}

async fn boot_three_node_cluster_with_lease(
    dir: &Path,
    commit_policy: CommitPolicy,
    ranges_per_collection: usize,
    lease_window_ms: u64,
    lease_safety_margin_ms: u64,
) -> Vec<LiveClusterNode> {
    boot_three_node_cluster_with_lease_and_auth(
        dir,
        commit_policy,
        ranges_per_collection,
        lease_window_ms,
        lease_safety_margin_ms,
        false,
    )
    .await
}

async fn boot_three_node_cluster_with_lease_and_auth(
    dir: &Path,
    commit_policy: CommitPolicy,
    ranges_per_collection: usize,
    lease_window_ms: u64,
    lease_safety_margin_ms: u64,
    auth_enabled: bool,
) -> Vec<LiveClusterNode> {
    let mut listeners = Vec::new();
    let mut peers = Vec::new();
    for idx in 1..=3 {
        let (grpc_l, grpc_port) = bind_free_tcp();
        let (http_l, http_port) = bind_free_tcp();
        let node_id = format!("node-{idx}");
        let grpc_addr = format!("http://127.0.0.1:{grpc_port}");
        let http_addr = format!("http://127.0.0.1:{http_port}");
        peers.push(ClusterPeerInfo::data(
            node_id.clone(),
            grpc_addr.clone(),
            http_addr,
            String::new(),
        ));
        listeners.push((node_id, grpc_l, grpc_port, http_l, http_port, grpc_addr));
    }

    let sup_peers: Vec<_> = peers
        .iter()
        .map(ClusterPeerInfo::to_supervisor_peer)
        .collect();
    let handle = tokio::runtime::Handle::current();
    let mut nodes = Vec::with_capacity(3);

    for (node_id, grpc_l, grpc_port, http_l, http_port, grpc_addr) in listeners {
        let db_path = dir.join(&node_id).join("data.rdb");
        std::fs::create_dir_all(db_path.parent().unwrap()).expect("mkdir node dir");
        let opts = RedDBOptions::persistent(&db_path);
        let runtime = tokio::task::spawn_blocking(move || RedDBRuntime::with_options(opts))
            .await
            .expect("join")
            .expect("open runtime");

        let sup_cfg = SupervisorConfig::from_failover_profile(
            node_id.clone(),
            grpc_addr.clone(),
            sup_peers.clone(),
            FailoverProfile::AGGRESSIVE,
        )
        .with_mode(SupervisorMode::ShardedCluster)
        .with_timings(
            40,  // heartbeat_interval_ms
            360, // election_timeout_base_ms
            80,  // election_timeout_jitter_ms
            lease_window_ms,
            lease_safety_margin_ms,
        );
        let sup_cfg = if auth_enabled {
            sup_cfg.with_shared_secret("b98-cluster-test-secret")
        } else {
            sup_cfg
        };
        let supervisor = SupervisorNode::new_data(runtime.clone(), sup_cfg);

        let cluster_cfg = ClusterConfig::new(
            "e2e-cluster",
            node_id.clone(),
            grpc_addr.clone(),
            format!("http://127.0.0.1:{http_port}"),
            String::new(),
            peers.clone(),
        )
        .with_replication_factor(3)
        .with_ranges_per_collection(ranges_per_collection)
        .with_default_commit_policy(commit_policy)
        .with_failover_unreachable_ms(650);

        let coordinator = LiveClusterCoordinator::new(cluster_cfg, Arc::clone(&supervisor));
        coordinator
            .attach_runtime(runtime.clone(), handle.clone())
            .unwrap();

        let auth_store = Arc::new(AuthStore::new(AuthConfig {
            enabled: auth_enabled,
            require_auth: auth_enabled,
            ..AuthConfig::default()
        }));
        if auth_enabled {
            auth_store
                .create_user(
                    "b98_reader",
                    "b98-test-password",
                    reddb_server::auth::Role::Read,
                )
                .expect("create read-role user");
            auth_store
                .create_user(
                    "b98_writer",
                    "b98-test-password",
                    reddb_server::auth::Role::Write,
                )
                .expect("create write-role user");
            auth_store
                .create_user_in_tenant(
                    Some("acme"),
                    "b98_tenant_writer",
                    "b98-test-password",
                    reddb_server::auth::Role::Write,
                )
                .expect("create tenant write-role user");
            runtime.set_auth_store(Arc::clone(&auth_store));
        }
        let grpc_server = RedDBGrpcServer::with_options(
            runtime.clone(),
            GrpcServerOptions {
                bind_addr: format!("127.0.0.1:{grpc_port}"),
                tls: None,
            },
            auth_store,
        )
        .with_supervisor(Arc::clone(&supervisor));

        let grpc_task = tokio::spawn(async move {
            let _ = grpc_server.serve_on(grpc_l).await;
        });

        let http_server = RedDBServer::with_options(
            runtime.clone(),
            ServerOptions {
                bind_addr: format!("127.0.0.1:{http_port}"),
                ..ServerOptions::default()
            },
        );
        let http_thread = http_server.serve_in_background_on(http_l);

        nodes.push(LiveClusterNode {
            node_id,
            grpc_addr,
            http_port,
            runtime,
            supervisor,
            coordinator,
            grpc_task,
            _http_thread: http_thread,
        });
    }

    // Wait for all 3 nodes to establish heartbeat quorum AND receive an active
    // cluster lease before tests begin firing multi-writer requests.
    let deadline = Instant::now() + Duration::from_secs(15);
    while Instant::now() < deadline {
        if nodes.iter().any(|n| {
            n.supervisor.is_control_leader() && n.supervisor.handle_status().peers_reachable >= 2
        }) && nodes.iter().all(|n| n.supervisor.has_valid_cluster_lease())
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        nodes.iter().any(|n| {
            n.supervisor.is_control_leader() && n.supervisor.handle_status().peers_reachable >= 2
        }) && nodes.iter().all(|n| n.supervisor.has_valid_cluster_lease()),
        "cluster supervisor leader must reach both peers and grant leases before tests start"
    );

    nodes
}

/// Find `count` integer keys owned by `target_node_id` in `collection`.
fn keys_owned_by(
    coord: &LiveClusterCoordinator,
    collection: &str,
    target_node_id: &str,
    start: i64,
    count: usize,
) -> Vec<i64> {
    let catalog = coord.catalog_snapshot();
    let coll_id = CollectionId::new(collection).unwrap();
    let mut found = Vec::with_capacity(count);
    let mut k = start;
    while found.len() < count {
        let key_bytes = k.to_string().into_bytes();
        if let Some(range) = catalog.route_shard_key(&coll_id, &key_bytes) {
            if range.owner().as_str() == format!("CN={target_node_id}") {
                found.push(k);
            }
        }
        k += 1;
    }
    found
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn remote_write_quorum_survives_owner_loss_and_preserves_tenant() {
    use prometheus::{get_with_headers, label, post_remote_write_with_headers, sample};

    let dir = tempfile::tempdir().unwrap();
    let mut nodes = boot_three_node_cluster(dir.path(), CommitPolicy::Quorum, 1).await;
    let rt = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || exec_sql(&rt, "CREATE METRICS telemetry").unwrap())
        .await
        .unwrap();
    let collection = CollectionId::new("telemetry").unwrap();
    let owner = |node: &LiveClusterNode| {
        let catalog = node.coordinator.catalog_snapshot();
        let range = catalog.route_shard_key(&collection, b"any")?;
        Some((range.owner().as_str().to_owned(), range.epoch().value()))
    };
    let deadline = Instant::now() + Duration::from_secs(5);
    while !nodes.iter().all(|node| owner(node).is_some()) {
        assert!(Instant::now() < deadline, "missing metrics placement");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let (first_owner, epoch) = owner(&nodes[0]).unwrap();
    let index = nodes
        .iter()
        .position(|n| first_owner == format!("CN={}", n.node_id))
        .unwrap();
    let write = |rt: RedDBRuntime, timestamp| {
        let request = prometheus::WriteRequest {
            timeseries: vec![prometheus::TimeSeries {
                labels: vec![label("__name__", "up"), label("database_id", "orders")],
                samples: vec![sample(42.0, timestamp)],
            }],
        };
        post_remote_write_with_headers(rt, "telemetry", &request, &[("X-RedDB-Tenant", "south")])
    };
    let rt = nodes[index].runtime.clone();
    let (status, body) = tokio::task::spawn_blocking(move || write(rt, 1_704_067_200_000))
        .await
        .unwrap();
    assert_eq!(status, 204, "{body}");
    nodes.remove(index).kill();

    let deadline = Instant::now() + Duration::from_secs(10);
    while !nodes
        .iter()
        .all(|node| owner(node).is_some_and(|(id, current)| id != first_owner && current > epoch))
    {
        assert!(Instant::now() < deadline, "metrics owner was not promoted");
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let (promoted, _) = owner(&nodes[0]).unwrap();
    let index = nodes
        .iter()
        .position(|n| promoted == format!("CN={}", n.node_id))
        .unwrap();
    let rt = nodes[index].runtime.clone();
    tokio::task::spawn_blocking(move || {
        let selector = prometheus::encode_query_value(r#"up{database_id="orders"}"#);
        let path =
            format!("/api/v1/query_range?query={selector}&start=1704067200&end=1704067260&step=60");
        let read = |tenant: &str| {
            let (status, body) = get_with_headers(rt.clone(), &path, &[("X-RedDB-Tenant", tenant)]);
            assert_eq!(status, 200, "{body}");
            serde_json::from_str::<serde_json::Value>(&body).unwrap()["data"]["result"].clone()
        };
        assert_eq!(read("north"), serde_json::json!([]));
        let series = read("south");
        assert_eq!(series[0]["values"][0][1], "42", "{series}");
        assert_eq!(series[0]["metric"]["database_id"], "orders");
        assert_eq!(read_count_star(&rt, "telemetry"), 1);
        let (status, body) = prometheus::get(rt, &path);
        assert_eq!(status, 200, "{body}");
        let data: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(data["data"]["result"], serde_json::json!([]));
    })
    .await
    .unwrap();
    // Losing the other survivor must fence the promoted owner before storage.
    nodes.remove(1 - index).kill();
    let last = nodes.pop().unwrap();
    let deadline = Instant::now() + Duration::from_secs(6);
    while last.supervisor.has_valid_cluster_lease() {
        assert!(Instant::now() < deadline, "isolated owner kept its lease");
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let rt = last.runtime.clone();
    let (status, body) = tokio::task::spawn_blocking(move || write(rt, 1_704_067_260_000))
        .await
        .unwrap();
    assert!(!matches!(status, 200..=299), "{status} {body}");
    let store = last.runtime.db().store();
    assert_eq!(store.get_collection("telemetry").unwrap().count(), 1);
    last.kill();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn remote_write_forwards_whole_batch_across_ranges_without_truncation() {
    use prometheus::{label, post_remote_write_with_headers, sample};

    let dir = tempfile::tempdir().unwrap();
    let nodes = boot_three_node_cluster(dir.path(), CommitPolicy::Quorum, 3).await;
    let rt = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || exec_sql(&rt, "CREATE METRICS telemetry").unwrap())
        .await
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while !nodes
        .iter()
        .all(|n| n.coordinator.catalog_snapshot().range_count() == 3)
    {
        assert!(Instant::now() < deadline, "missing metrics ranges");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    // All three requests target the same tenant and namespace, so at least two
    // must forward. The first is larger than the SQL CDC poll window.
    for (index, node) in nodes.iter().enumerate() {
        let rt = node.runtime.clone();
        tokio::task::spawn_blocking(move || {
            let samples = if index == 0 { 4097 } else { 1 };
            let request = prometheus::WriteRequest {
                timeseries: vec![prometheus::TimeSeries {
                    labels: vec![
                        label("__name__", "up"),
                        label("instance", &index.to_string()),
                    ],
                    samples: (0..samples)
                        .map(|i| sample(1.0, 1_704_067_200_000 + i))
                        .collect(),
                }],
            };
            let headers = [("X-RedDB-Tenant", "south"), ("X-RedDB-Namespace", "prod")];
            let (status, body) =
                post_remote_write_with_headers(rt.clone(), "telemetry", &request, &headers);
            assert_eq!(status, 204, "ingress {index}: {body}");
            // Each POST drops its own HTTP runtime. A cached forwarding
            // channel must still reach the owner on the next request.
            let mut invalid = request;
            invalid.timeseries[0].samples = vec![sample(2.0, 1_704_067_300_000), sample(1.0, -1)];
            let (status, body) =
                post_remote_write_with_headers(rt.clone(), "telemetry", &invalid, &headers);
            assert_eq!(status, 400, "ingress {index}: {body}");
            assert!(body.contains("timestamp must be non-negative"), "{body}");
            let (status, body) = prometheus::post_remote_write(rt, "telemetry", &invalid);
            assert_eq!(status, 400, "{body}");
        })
        .await
        .unwrap();
    }
    let deadline = Instant::now() + Duration::from_secs(8);
    for node in &nodes {
        let store = node.runtime.db().store();
        let metrics = store.get_collection("telemetry").unwrap();
        while metrics.count() != 4099 {
            assert!(
                Instant::now() < deadline,
                "{} has {} samples",
                node.node_id,
                metrics.count()
            );
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
    }
    let rt = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || assert_eq!(read_count_star(&rt, "telemetry"), 4099))
        .await
        .unwrap();
    for node in nodes {
        node.kill();
    }
}

/// A server's part of an answer may be larger than 4 MiB. If it is larger than
/// one message can be, the reader is told so at once, not that a server is gone.
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn a_cluster_read_returns_more_than_four_mebibytes_per_server() {
    let dir = tempfile::tempdir().unwrap();
    let nodes = boot_three_node_cluster(dir.path(), CommitPolicy::Quorum, 3).await;
    let runtimes: Vec<_> = nodes.iter().map(|node| node.runtime.clone()).collect();
    let rt = runtimes[0].clone();
    tokio::task::spawn_blocking(move || {
        for table in ["pages", "blobs"] {
            exec_sql(&rt, &format!("CREATE TABLE {table} (id INT, body TEXT)")).unwrap();
        }
    })
    .await
    .unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while nodes[0].coordinator.catalog_snapshot().range_count() != 6 {
        assert!(Instant::now() < deadline, "missing ranges");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let blobs = keys_owned_by(&nodes[0].coordinator, "blobs", &nodes[1].node_id, 0, 49);
    tokio::task::spawn_blocking(move || {
        let first = &runtimes[0];
        // About 6 MiB on every owner.
        let body = "x".repeat(12 * 1024);
        for start in (0..1500).step_by(50) {
            let rows: Vec<_> = (start..start + 50)
                .map(|id| format!("({id}, '{body}')"))
                .collect();
            let sql = format!("INSERT INTO pages (id, body) VALUES {}", rows.join(","));
            exec_sql(first, &sql).unwrap();
        }
        for rt in &runtimes {
            let ids = |sql: &str| -> std::collections::BTreeSet<i64> {
                let answer = exec_sql(rt, sql).unwrap_or_else(|err| panic!("{sql}: {err}"));
                let records = &answer.result.records;
                assert!(records.iter().all(|row| {
                    matches!(row.get("body"), Some(Value::Text(text)) if text.len() == body.len())
                }));
                let ids: std::collections::BTreeSet<_> = records
                    .iter()
                    .filter_map(|row| val_as_i64(row.get("id")))
                    .collect();
                assert_eq!(ids.len(), records.len(), "{sql}");
                ids
            };
            assert_eq!(ids("SELECT * FROM pages"), (0..1500).collect());
            assert_eq!(ids("SELECT * FROM pages LIMIT 1000").len(), 1000);
        }

        // Every character takes six bytes in an answer: 36 MiB from one owner.
        let body = "\u{1}".repeat(128 * 1024);
        for ids in blobs.chunks(7) {
            let rows: Vec<_> = ids.iter().map(|id| format!("({id}, '{body}')")).collect();
            let sql = format!("INSERT INTO blobs (id, body) VALUES {}", rows.join(","));
            exec_sql(first, &sql).unwrap();
        }
        let started = Instant::now();
        let refusal = exec_sql(first, "SELECT * FROM blobs")
            .expect_err("larger than one message")
            .to_string();
        let waited = started.elapsed();
        assert!(refusal.contains("too large for one message"), "{refusal}");
        assert!(waited < Duration::from_secs(10), "{waited:?}");
        // No server counts as lost after that.
        assert_eq!(read_count_star(first, "blobs"), 49);
        let answer = exec_sql(first, "SELECT id FROM blobs").unwrap();
        assert_eq!(answer.result.records.len(), 49);

        let from = blobs.iter().copied().max().unwrap();
        for (rest, rows) in [
            ("LIMIT 5".to_owned(), 5),
            ("LIMIT 5 OFFSET 10".to_owned(), 5),
            (format!("WHERE id = {from} LIMIT 5"), 1),
            (format!("WHERE id < {from} LIMIT 3 OFFSET 2"), 3),
        ] {
            let sql = format!("SELECT * FROM blobs {rest}");
            let answer = exec_sql(first, &sql).unwrap_or_else(|err| panic!("{sql}: {err}"));
            assert_eq!(answer.result.records.len(), rows, "{sql}");
        }
        let refusal = exec_sql(first, "SELECT * FROM blobs LIMIT 1 OFFSET 48")
            .expect_err("the offset still needs all 49 rows")
            .to_string();
        assert!(refusal.contains("too large for one message"), "{refusal}");
    })
    .await
    .unwrap();
    for node in nodes {
        node.kill();
    }
}

/// The server that splits a batch writes new SQL for the others. A declared
/// column whose name is a keyword must get its values there too.
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn split_inserts_write_to_a_declared_keyword_column() {
    let dir = tempfile::tempdir().unwrap();
    let nodes = boot_three_node_cluster(dir.path(), CommitPolicy::Quorum, 3).await;
    let rt = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || {
        exec_sql(
            &rt,
            r#"CREATE TABLE logs (id INT PRIMARY KEY, "level" TEXT, note TEXT)"#,
        )
        .unwrap()
    })
    .await
    .unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while !nodes.iter().all(|n| {
        n.coordinator.catalog_snapshot().range_count() == 3
            && n.runtime.db().collection_contract("logs").is_some()
    }) {
        assert!(Instant::now() < deadline, "missing ranges or definition");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // Keys of the other two servers only, so this one owns none of the rows.
    let mut keys = keys_owned_by(&nodes[0].coordinator, "logs", &nodes[1].node_id, 1, 2);
    keys.extend(keys_owned_by(
        &nodes[0].coordinator,
        "logs",
        &nodes[2].node_id,
        1,
        2,
    ));
    let single = keys_owned_by(&nodes[0].coordinator, "logs", &nodes[1].node_id, 1_000, 1);
    let rows: Vec<String> = keys.iter().map(|k| format!("('warn', {k})")).collect();
    keys.extend(&single);
    let statements = [
        format!("INSERT INTO logs (level, id) VALUES {}", rows.join(", ")),
        format!(
            "INSERT INTO logs (level, id) VALUES ('warn', {})",
            single[0]
        ),
    ];
    let rt = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || {
        for sql in &statements {
            exec_sql(&rt, sql).expect(sql);
        }
    })
    .await
    .unwrap();

    let deadline = Instant::now() + Duration::from_secs(8);
    for node in &nodes {
        let store = node.runtime.db().store();
        let logs = store.get_collection("logs").unwrap();
        while logs.count() != keys.len() {
            assert!(Instant::now() < deadline, "{} misses rows", node.node_id);
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
        let rt = node.runtime.clone();
        let expected = keys.len();
        tokio::task::spawn_blocking(move || {
            let result = exec_sql(&rt, r#"SELECT id, "level", "LEVEL" FROM logs"#).unwrap();
            assert_eq!(result.result.records.len(), expected);
            for record in &result.result.records {
                assert_eq!(record.get("level"), Some(&Value::text("warn")));
                assert!(matches!(record.get("LEVEL"), None | Some(Value::Null)));
            }
        })
        .await
        .unwrap();
    }
    for node in nodes {
        node.kill();
    }
}

fn val_as_i64(val: Option<&Value>) -> Option<i64> {
    match val? {
        Value::Integer(n) | Value::BigInt(n) => Some(*n),
        Value::UnsignedInteger(u) => Some(*u as i64),
        _ => None,
    }
}

fn read_count_star(runtime: &RedDBRuntime, table: &str) -> i64 {
    let res = exec_sql(runtime, &format!("SELECT COUNT(*) FROM {table}")).expect("count query");
    let first = res.result.records.first().expect("count row");
    for (_k, v) in first.iter_fields() {
        if let Some(n) = val_as_i64(Some(v)) {
            return n;
        }
    }
    panic!(
        "no integer count column in result: {:?}",
        res.result.records
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn former_owner_resumes_mirroring_after_each_range_transfer() {
    let dir = tempfile::tempdir().unwrap();
    let nodes = boot_three_node_cluster(dir.path(), CommitPolicy::Quorum, 1).await;
    let execute = |rt: RedDBRuntime, sql: String| {
        tokio::task::spawn_blocking(move || exec_sql(&rt, &sql).unwrap())
    };
    execute(
        nodes[0].runtime.clone(),
        "CREATE TABLE handoff (id BIGINT PRIMARY KEY, v TEXT) PARTITION BY HASH (id)".into(),
    )
    .await
    .unwrap();
    let coll = CollectionId::new("handoff").unwrap();
    let leader = nodes
        .iter()
        .find(|n| n.supervisor.is_control_leader())
        .unwrap();
    for (round, owner) in [0, 1, 2, 0].into_iter().enumerate() {
        let target = &nodes[owner];
        if round > 0 {
            leader
                .coordinator
                .rebalance_range_online("handoff", 1, &target.node_id)
                .await
                .unwrap();
        }
        let deadline = Instant::now() + Duration::from_secs(5);
        while !nodes.iter().all(|n| {
            n.coordinator
                .catalog_snapshot()
                .route_shard_key(&coll, b"1")
                .is_some_and(|r| r.owner().as_str() == format!("CN={}", target.node_id))
        }) {
            assert!(Instant::now() < deadline, "ownership did not converge");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        execute(
            target.runtime.clone(),
            format!("INSERT INTO handoff (id, v) VALUES ({round}, 'value')"),
        )
        .await
        .unwrap();
        // Quorum alone can hide one former owner waiting on its own earlier writes.
        let deadline = Instant::now() + Duration::from_secs(3);
        for n in &nodes {
            while n.coordinator.local_range_applied_lsn("handoff", 1) < round as u64 + 1 {
                assert!(
                    Instant::now() < deadline,
                    "{} stalled in round {round}",
                    n.node_id
                );
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
    }
    for n in nodes {
        n.kill();
    }
}

async fn b98_connect_bearer(addr: std::net::SocketAddr, token: &str) -> tokio::net::TcpStream {
    use tokio::io::AsyncWriteExt;

    let mut stream = tokio::net::TcpStream::connect(addr)
        .await
        .expect("connect authenticated RedWire");
    stream
        .write_all(&[reddb_wire::redwire::REDWIRE_MAGIC, 1])
        .await
        .expect("write RedWire preface");
    let hello = reddb_wire::redwire::build_client_hello_frame(1, ["bearer"], 0, Some("b98"))
        .expect("build bearer hello");
    reddb_wire::redwire::write_frame_async(&mut stream, &hello)
        .await
        .expect("write bearer hello");
    assert_eq!(
        reddb_wire::redwire::read_frame_async(&mut stream)
            .await
            .expect("read hello ack")
            .kind,
        reddb_wire::redwire::MessageKind::HelloAck
    );
    let auth = reddb_wire::redwire::build_auth_response_frame(
        2,
        reddb_wire::redwire::build_auth_response_bearer_payload(token),
    )
    .expect("build bearer proof");
    reddb_wire::redwire::write_frame_async(&mut stream, &auth)
        .await
        .expect("write bearer proof");
    assert_eq!(
        reddb_wire::redwire::read_frame_async(&mut stream)
            .await
            .expect("read auth result")
            .kind,
        reddb_wire::redwire::MessageKind::AuthOk
    );
    stream
}

async fn b98_send_bulk(
    stream: &mut tokio::net::TcpStream,
    correlation_id: u64,
    kind: reddb_wire::redwire::MessageKind,
    collection: &str,
    columns: &[&str],
    rows: &[Vec<reddb_wire::legacy::WireValue>],
) -> reddb_wire::redwire::Frame {
    let payload = reddb_wire::redwire::encode_bulk_binary_payload(collection, columns, rows)
        .expect("encode binary batch");
    let frame = reddb_wire::redwire::build_request_frame(correlation_id, kind, payload)
        .expect("build binary batch frame");
    reddb_wire::redwire::write_frame_async(stream, &frame)
        .await
        .expect("send binary batch");
    reddb_wire::redwire::read_frame_async(stream)
        .await
        .expect("read binary batch response")
}

async fn b103_send_sql(
    stream: &mut tokio::net::TcpStream,
    correlation_id: u64,
    sql: &str,
) -> reddb_wire::redwire::Frame {
    let frame = reddb_wire::redwire::build_request_frame(
        correlation_id,
        reddb_wire::redwire::MessageKind::Query,
        sql.as_bytes().to_vec(),
    )
    .expect("build SQL frame");
    reddb_wire::redwire::write_frame_async(stream, &frame)
        .await
        .expect("send SQL frame");
    reddb_wire::redwire::read_frame_async(stream)
        .await
        .expect("read SQL response")
}

/// The `id` of every row in the answer. `Query` replies with a summary only,
/// so this sends the frame whose reply carries the rows.
async fn b103_select_ids(
    stream: &mut tokio::net::TcpStream,
    correlation_id: u64,
    sql: &str,
) -> Vec<i64> {
    let payload =
        reddb_wire::query_with_params::encode_query_with_params(sql, &[]).expect("encode SELECT");
    let frame = reddb_wire::redwire::build_query_with_params_frame(correlation_id, payload)
        .expect("build SELECT frame");
    reddb_wire::redwire::write_frame_async(stream, &frame)
        .await
        .expect("send SELECT frame");
    let reply = reddb_wire::redwire::read_frame_async(stream)
        .await
        .expect("read SELECT response");
    let text = String::from_utf8_lossy(&reply.payload);
    assert_eq!(
        reply.kind,
        reddb_wire::redwire::MessageKind::Result,
        "{sql}: {text}"
    );
    let answer: serde_json::Value = serde_json::from_str(&text).expect("SELECT answer");
    let mut ids: Vec<i64> = answer["result"]["records"]
        .as_array()
        .unwrap_or_else(|| panic!("no rows field, {sql}: {text}"))
        .iter()
        .map(|record| {
            let id = &record["values"]["id"];
            id.as_i64()
                .or_else(|| id.as_f64().map(|id| id as i64))
                .unwrap_or_else(|| panic!("row without id, {sql}: {text}"))
        })
        .collect();
    ids.sort_unstable();
    ids
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn b103_authenticated_cluster_sql_enforces_roles_and_remote_row_policies() {
    use reddb_wire::redwire::MessageKind;

    let dir = tempfile::tempdir().expect("tempdir");
    let nodes = boot_three_node_cluster_with_lease_and_auth(
        dir.path(),
        CommitPolicy::Quorum,
        6,
        2500,
        2200,
        true,
    )
    .await;
    let rt = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || {
        exec_sql(
            &rt,
            "CREATE TABLE b103_events (id BIGINT PRIMARY KEY, v BIGINT) PARTITION BY HASH (id)",
        )
        .expect("create ordinary collection");
        exec_sql(
            &rt,
            "CREATE TABLE b103_tenant_events (id BIGINT PRIMARY KEY, tenant_id TEXT, v BIGINT) PARTITION BY HASH (id) TENANT BY (tenant_id)",
        )
        .expect("create tenant collection");
        exec_sql(
            &rt,
            "CREATE TABLE b103_rls_events (id BIGINT PRIMARY KEY, v BIGINT) PARTITION BY HASH (id)",
        )
        .expect("create RLS collection");
        exec_sql(
            &rt,
            "CREATE POLICY b103_small_only ON b103_rls_events FOR INSERT USING (v < 10)",
        )
        .expect("create insert RLS policy");
        exec_sql(&rt, "ALTER TABLE b103_rls_events ENABLE ROW LEVEL SECURITY")
            .expect("enable insert RLS");
    })
    .await
    .expect("join DDL");

    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline
        && nodes
            .iter()
            .any(|node| node.coordinator.catalog_snapshot().range_count() != 18)
    {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(nodes
        .iter()
        .all(|node| node.coordinator.catalog_snapshot().range_count() == 18));

    let local = keys_owned_by(&nodes[0].coordinator, "b103_events", "node-1", 1, 2);
    let remote = keys_owned_by(&nodes[0].coordinator, "b103_events", "node-2", 1000, 2);
    let tenant_local = keys_owned_by(
        &nodes[0].coordinator,
        "b103_tenant_events",
        "node-1",
        2000,
        1,
    )[0];
    let tenant_remote = keys_owned_by(
        &nodes[0].coordinator,
        "b103_tenant_events",
        "node-2",
        3_000_000,
        3,
    );
    let rls_local = keys_owned_by(&nodes[0].coordinator, "b103_rls_events", "node-1", 4000, 1)[0];
    let rls_remote = keys_owned_by(
        &nodes[0].coordinator,
        "b103_rls_events",
        "node-2",
        5_000_000,
        2,
    );

    for node in &nodes {
        node.runtime
            .auth_store()
            .expect("runtime auth store")
            .create_user_in_tenant(
                Some("globex"),
                "b103_other_tenant",
                "b98-test-password",
                reddb_server::auth::Role::Read,
            )
            .expect("create other tenant's user");
    }
    let auth = nodes[0].runtime.auth_store().expect("runtime auth store");
    let reader_token = auth
        .authenticate("b98_reader", "b98-test-password")
        .expect("read login")
        .token;
    let writer_token = auth
        .authenticate("b98_writer", "b98-test-password")
        .expect("write login")
        .token;
    let tenant_token = auth
        .authenticate_in_tenant(Some("acme"), "b98_tenant_writer", "b98-test-password")
        .expect("tenant login")
        .token;
    let other_token = auth
        .authenticate_in_tenant(Some("globex"), "b103_other_tenant", "b98-test-password")
        .expect("other tenant login")
        .token;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind RedWire");
    let addr = listener.local_addr().expect("RedWire address");
    let rw_runtime = Arc::new(nodes[0].runtime.clone());
    let rw_task = tokio::spawn(async move {
        let _ = reddb_server::wire::redwire::start_redwire_listener_on(listener, rw_runtime).await;
    });
    let mut reader = b98_connect_bearer(addr, &reader_token).await;
    let mut writer = b98_connect_bearer(addr, &writer_token).await;
    let mut tenant_writer = b98_connect_bearer(addr, &tenant_token).await;
    let mut other_tenant = b98_connect_bearer(addr, &other_token).await;

    for (cid, key) in [
        (10, local[0]),
        (11, remote[0]),
        (12, local[1]),
        (13, remote[1]),
    ] {
        let sql = format!("INSERT INTO b103_events (id, v) VALUES ({key}, 7)");
        let reply = b103_send_sql(&mut writer, cid, &sql).await;
        assert_eq!(
            reply.kind,
            MessageKind::Result,
            "Write role could not insert key={key}: {}",
            String::from_utf8_lossy(&reply.payload)
        );
    }

    let mut cid = 20;
    for key in [local[0], remote[0]] {
        for sql in [
            format!("INSERT INTO b103_events (id, v) VALUES ({key}, 99)"),
            format!("UPDATE b103_events SET v=99 WHERE id={key}"),
            format!("DELETE FROM b103_events WHERE id={key}"),
        ] {
            let reply = b103_send_sql(&mut reader, cid, &sql).await;
            assert_eq!(
                reply.kind,
                MessageKind::Error,
                "Read role executed {sql}: {}",
                String::from_utf8_lossy(&reply.payload)
            );
            cid += 1;
        }
    }
    let rt = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || {
        assert_eq!(read_count_star(&rt, "b103_events"), 4);
    })
    .await
    .expect("join denied-write verification");

    let tenant_allowed = b103_send_sql(
        &mut tenant_writer,
        30,
        &format!(
            "INSERT INTO b103_tenant_events (id, tenant_id, v) VALUES ({tenant_local}, 'acme', 7)"
        ),
    )
    .await;
    assert_eq!(tenant_allowed.kind, MessageKind::Result);
    // The statement reaches the other node with the user's own identity,
    // so that node applies the tenant and row policy checks. Without a shared
    // secret the statement is refused before it leaves:
    // `b118b_verified_forward_identity_preserves_rls_masking_and_fails_closed_unauth`.
    let [foreign, own, refused] = tenant_remote[..] else {
        panic!("three remote tenant keys expected");
    };
    let owner = nodes[1].runtime.clone();
    tokio::task::spawn_blocking(move || {
        exec_sql(
            &owner,
            &format!(
                "INSERT INTO b103_tenant_events (id, tenant_id, v) VALUES ({foreign}, 'globex', 7)"
            ),
        )
        .expect("store another tenant's row on its owner");
    })
    .await
    .expect("join other tenant's row");

    let reply = b103_send_sql(
        &mut tenant_writer,
        31,
        &format!(
            "INSERT INTO b103_tenant_events (id, tenant_id, v) VALUES ({refused}, 'globex', 7)"
        ),
    )
    .await;
    assert_eq!(reply.kind, MessageKind::Error);
    let text = String::from_utf8_lossy(&reply.payload).into_owned();
    assert!(
        text.contains("INSERT tenant discriminator 'tenant_id' must match active tenant 'acme'"),
        "unexpected tenant denial: {text}"
    );

    let reply = b103_send_sql(
        &mut tenant_writer,
        32,
        &format!("INSERT INTO b103_tenant_events (id, tenant_id, v) VALUES ({own}, 'acme', 7)"),
    )
    .await;
    assert_eq!(
        reply.kind,
        MessageKind::Result,
        "own row on another node: {}",
        String::from_utf8_lossy(&reply.payload)
    );

    // Its own rows must show, or an empty answer would prove nothing.
    for (cid, filter, expected) in [
        (33, format!("WHERE id = {own}"), vec![own]),
        (34, format!("WHERE id = {foreign}"), vec![]),
        (35, String::new(), vec![tenant_local, own]),
        (36, "WHERE v = 7".to_string(), vec![tenant_local, own]),
        (37, "WHERE tenant_id = 'globex'".to_string(), vec![]),
    ] {
        let sql = format!("SELECT id FROM b103_tenant_events {filter}");
        assert_eq!(
            b103_select_ids(&mut tenant_writer, cid, &sql).await,
            expected,
            "{sql}"
        );
    }

    // Changes to the other tenant's row may be refused or hit nothing.
    for (cid, sql) in [
        (
            38,
            format!("UPDATE b103_tenant_events SET v = 99 WHERE id = {foreign}"),
        ),
        (
            39,
            format!("DELETE FROM b103_tenant_events WHERE id = {foreign}"),
        ),
    ] {
        b103_send_sql(&mut tenant_writer, cid, &sql).await;
    }
    let sql = format!("SELECT id FROM b103_tenant_events WHERE id = {foreign} AND v = 7");
    assert_eq!(
        b103_select_ids(&mut other_tenant, 45, &sql).await,
        [foreign],
        "another tenant's row was changed or deleted"
    );
    let stored = |node: &LiveClusterNode, table: &str, key: i64| {
        let mut found = Vec::new();
        node.runtime
            .db()
            .store()
            .get_collection(table)
            .expect("collection on every node")
            .scan_for_each(None, |entity| {
                if let Some(row) = entity.data.as_row() {
                    if val_as_i64(row.get_field("id")) == Some(key) {
                        found.push(val_as_i64(row.get_field("v")));
                    }
                }
                true
            });
        found
    };
    assert_eq!(
        stored(&nodes[1], "b103_tenant_events", foreign),
        [Some(7)],
        "another tenant's row changed"
    );
    assert_eq!(stored(&nodes[1], "b103_tenant_events", own), [Some(7)]);
    for node in &nodes {
        assert!(
            stored(node, "b103_tenant_events", refused).is_empty(),
            "{} stored a refused row",
            node.node_id
        );
    }

    let [rls_refused, rls_other] = rls_remote[..] else {
        panic!("two remote policy keys expected");
    };
    for (cid, key, v, allowed) in [
        (40, rls_local, 7, true),
        (41, rls_other, 7, true),
        (42, rls_refused, 99, false),
    ] {
        let sql = format!("INSERT INTO b103_rls_events (id, v) VALUES ({key}, {v})");
        let reply = b103_send_sql(&mut writer, cid, &sql).await;
        let text = String::from_utf8_lossy(&reply.payload).into_owned();
        if allowed {
            assert_eq!(reply.kind, MessageKind::Result, "{sql}: {text}");
        } else {
            assert_eq!(reply.kind, MessageKind::Error, "{sql}: {text}");
            assert!(
                text.contains("row-level security"),
                "unexpected RLS denial: {text}"
            );
        }
    }
    for node in &nodes {
        assert!(
            stored(node, "b103_rls_events", rls_refused).is_empty(),
            "{} stored a row its policy refuses",
            node.node_id
        );
    }
    assert_eq!(stored(&nodes[1], "b103_rls_events", rls_other), [Some(7)]);
    // No policy allows SELECT, so no row shows, wherever it is stored.
    for (cid, filter) in [
        (43, format!("WHERE id = {rls_local}")),
        (44, format!("WHERE id = {rls_other}")),
        (46, String::new()),
    ] {
        let sql = format!("SELECT id FROM b103_rls_events {filter}");
        assert!(
            b103_select_ids(&mut writer, cid, &sql).await.is_empty(),
            "{sql}"
        );
    }

    rw_task.abort();
    for node in nodes {
        node.kill();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn b103_no_auth_cluster_remote_sql_still_works() {
    let dir = tempfile::tempdir().expect("tempdir");
    let nodes = boot_three_node_cluster(dir.path(), CommitPolicy::Quorum, 6).await;
    let rt = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || {
        exec_sql(
            &rt,
            "CREATE TABLE b103_open_events (id BIGINT PRIMARY KEY, v BIGINT) PARTITION BY HASH (id)",
        )
        .expect("create unauthenticated collection");
    })
    .await
    .expect("join DDL");
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline
        && nodes
            .iter()
            .any(|node| node.coordinator.catalog_snapshot().range_count() != 6)
    {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(nodes
        .iter()
        .all(|node| node.coordinator.catalog_snapshot().range_count() == 6));
    let key = keys_owned_by(&nodes[0].coordinator, "b103_open_events", "node-2", 1000, 1)[0];
    let rt = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || {
        exec_sql(
            &rt,
            &format!("INSERT INTO b103_open_events (id, v) VALUES ({key}, 7)"),
        )
        .expect("unauthenticated remote insert");
        assert_eq!(read_count_star(&rt, "b103_open_events"), 1);
    })
    .await
    .expect("join unauthenticated query");
    for node in nodes {
        node.kill();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn b98_authenticated_cluster_binary_bulk_preserves_role_tenant_and_rls() {
    use reddb_wire::legacy::WireValue;
    use reddb_wire::redwire::MessageKind;

    let dir = tempfile::tempdir().expect("tempdir");
    let nodes = boot_three_node_cluster_with_lease_and_auth(
        dir.path(),
        CommitPolicy::Quorum,
        6,
        2500,
        2200,
        true,
    )
    .await;
    let rt = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || {
        exec_sql(
            &rt,
            "CREATE TABLE b98_events (id BIGINT PRIMARY KEY, v BIGINT) PARTITION BY HASH (id)",
        )
        .expect("create ordinary collection");
        exec_sql(
            &rt,
            "CREATE TABLE b98_tenant_events (id BIGINT PRIMARY KEY, tenant_id TEXT, v BIGINT) PARTITION BY HASH (id) TENANT BY (tenant_id)",
        )
        .expect("create tenant collection");
        exec_sql(
            &rt,
            "CREATE TABLE b98_rls_events (id BIGINT PRIMARY KEY, v BIGINT) PARTITION BY HASH (id)",
        )
        .expect("create RLS collection");
        exec_sql(
            &rt,
            "CREATE POLICY b98_small_only ON b98_rls_events FOR INSERT USING (v < 10)",
        )
        .expect("create insert RLS policy");
        exec_sql(&rt, "ALTER TABLE b98_rls_events ENABLE ROW LEVEL SECURITY")
            .expect("enable insert RLS");
    })
    .await
    .expect("join DDL");

    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline
        && nodes
            .iter()
            .any(|node| node.coordinator.catalog_snapshot().range_count() != 18)
    {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(
        nodes
            .iter()
            .all(|node| node.coordinator.catalog_snapshot().range_count() == 18),
        "all three collections must be placed before the auth differential"
    );

    let ordinary_local = keys_owned_by(&nodes[0].coordinator, "b98_events", "node-1", 1, 3);
    let ordinary_remote = keys_owned_by(&nodes[0].coordinator, "b98_events", "node-2", 1000, 4);
    let tenant_local = keys_owned_by(
        &nodes[0].coordinator,
        "b98_tenant_events",
        "node-1",
        2000,
        1,
    )[0];
    let tenant_remote = keys_owned_by(
        &nodes[0].coordinator,
        "b98_tenant_events",
        "node-2",
        3000,
        1,
    )[0];
    let rls_local = keys_owned_by(&nodes[0].coordinator, "b98_rls_events", "node-1", 4000, 1)[0];
    let rls_remote = keys_owned_by(&nodes[0].coordinator, "b98_rls_events", "node-2", 5000, 1)[0];

    let auth = nodes[0].runtime.auth_store().expect("runtime auth store");
    let reader_token = auth
        .authenticate("b98_reader", "b98-test-password")
        .expect("read login")
        .token;
    let writer_token = auth
        .authenticate("b98_writer", "b98-test-password")
        .expect("write login")
        .token;
    let tenant_token = auth
        .authenticate_in_tenant(Some("acme"), "b98_tenant_writer", "b98-test-password")
        .expect("tenant write login")
        .token;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind RedWire");
    let addr = listener.local_addr().expect("RedWire address");
    let rw_runtime = Arc::new(nodes[0].runtime.clone());
    let rw_task = tokio::spawn(async move {
        let _ = reddb_server::wire::redwire::start_redwire_listener_on(listener, rw_runtime).await;
    });
    let mut reader = b98_connect_bearer(addr, &reader_token).await;
    let mut writer = b98_connect_bearer(addr, &writer_token).await;
    let mut tenant_writer = b98_connect_bearer(addr, &tenant_token).await;

    for (cid, kind, key) in [
        (10, MessageKind::BulkInsertBinary, ordinary_local[0]),
        (11, MessageKind::BulkInsertBinary, ordinary_remote[0]),
        (12, MessageKind::BulkInsertPrevalidated, ordinary_remote[1]),
    ] {
        let reply = b98_send_bulk(
            &mut reader,
            cid,
            kind,
            "b98_events",
            &["id", "v"],
            &[vec![WireValue::I64(key), WireValue::I64(7)]],
        )
        .await;
        assert_eq!(
            reply.kind,
            MessageKind::Error,
            "Read role inserted key={key}"
        );
    }
    let mixed_read = b98_send_bulk(
        &mut reader,
        13,
        MessageKind::BulkInsertBinary,
        "b98_events",
        &["id", "v"],
        &[
            vec![WireValue::I64(ordinary_local[0]), WireValue::I64(7)],
            vec![WireValue::I64(ordinary_remote[0]), WireValue::I64(7)],
        ],
    )
    .await;
    assert_eq!(
        mixed_read.kind,
        MessageKind::Error,
        "Read role inserted a mixed-owner batch"
    );
    let rt = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || {
        assert_eq!(
            read_count_star(&rt, "b98_events"),
            0,
            "Read role left rows behind"
        );
    })
    .await
    .expect("join denied-write verification");

    for (cid, kind, keys) in [
        (20, MessageKind::BulkInsertBinary, vec![ordinary_local[1]]),
        (21, MessageKind::BulkInsertBinary, vec![ordinary_remote[2]]),
        (
            22,
            MessageKind::BulkInsertPrevalidated,
            vec![ordinary_remote[3]],
        ),
        (
            23,
            MessageKind::BulkInsertBinary,
            vec![ordinary_local[2], ordinary_remote[1]],
        ),
    ] {
        let rows: Vec<_> = keys
            .iter()
            .map(|key| vec![WireValue::I64(*key), WireValue::I64(7)])
            .collect();
        let reply = b98_send_bulk(&mut writer, cid, kind, "b98_events", &["id", "v"], &rows).await;
        assert_eq!(
            reply.kind,
            MessageKind::BulkOk,
            "Write role could not insert {keys:?}: {}",
            String::from_utf8_lossy(&reply.payload)
        );
    }

    let tenant_allowed = b98_send_bulk(
        &mut tenant_writer,
        30,
        MessageKind::BulkInsertBinary,
        "b98_tenant_events",
        &["id", "tenant_id", "v"],
        &[vec![
            WireValue::I64(tenant_local),
            WireValue::Text("acme".into()),
            WireValue::I64(7),
        ]],
    )
    .await;
    assert_eq!(tenant_allowed.kind, MessageKind::BulkOk);
    let tenant_denied = b98_send_bulk(
        &mut tenant_writer,
        31,
        MessageKind::BulkInsertBinary,
        "b98_tenant_events",
        &["id", "tenant_id", "v"],
        &[vec![
            WireValue::I64(tenant_remote),
            WireValue::Text("globex".into()),
            WireValue::I64(7),
        ]],
    )
    .await;
    assert_eq!(
        tenant_denied.kind,
        MessageKind::Error,
        "remote tenant mismatch was accepted"
    );

    let rls_allowed = b98_send_bulk(
        &mut writer,
        32,
        MessageKind::BulkInsertBinary,
        "b98_rls_events",
        &["id", "v"],
        &[vec![WireValue::I64(rls_local), WireValue::I64(7)]],
    )
    .await;
    assert_eq!(rls_allowed.kind, MessageKind::BulkOk);
    let rls_denied = b98_send_bulk(
        &mut writer,
        33,
        MessageKind::BulkInsertPrevalidated,
        "b98_rls_events",
        &["id", "v"],
        &[vec![WireValue::I64(rls_remote), WireValue::I64(99)]],
    )
    .await;
    assert_eq!(
        rls_denied.kind,
        MessageKind::Error,
        "remote RLS rejection was bypassed"
    );

    rw_task.abort();
    for node in nodes {
        node.kill();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn three_node_multi_writer_quorum_scaling_and_any_node_routing() {
    let dir = tempfile::tempdir().expect("tempdir");
    let nodes = boot_three_node_cluster(dir.path(), CommitPolicy::Quorum, 6).await;

    // 1. Create partitioned table on node-1 -> replicates DDL & 6 RF=3 ranges to all 3 nodes.
    let rt0 = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || {
        exec_sql(
            &rt0,
            "CREATE TABLE orders (id BIGINT PRIMARY KEY, tenant TEXT, amount BIGINT) PARTITION BY HASH (id)",
        )
        .expect("create orders");
    })
    .await
    .expect("join create");

    // Verify every node materialized all 6 ranges covering 0..16,384.
    let deadline = Instant::now() + Duration::from_secs(3);
    while Instant::now() < deadline {
        if nodes
            .iter()
            .all(|n| n.coordinator.catalog_snapshot().range_count() == 6)
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    for n in &nodes {
        assert_eq!(
            n.coordinator.catalog_snapshot().range_count(),
            6,
            "{} must materialize all 6 hash-slot ranges",
            n.node_id
        );
    }

    // Verify GET /cluster/topology over live HTTP returns all 6 ranges + 3 peers.
    let (status, _hdrs, topo_body) =
        http_request(nodes[1].http_port, "GET", "/cluster/topology", None);
    assert_eq!(status, 200, "GET /cluster/topology failed: {topo_body}");
    let topo_json: serde_json::Value = serde_json::from_str(&topo_body).expect("topology json");
    assert_eq!(topo_json["ranges"].as_array().unwrap().len(), 6);
    assert_eq!(topo_json["peers"].as_array().unwrap().len(), 3);

    // Also verify gRPC GetClusterTopology RPC.
    let mut sup_client = RedDbSupervisorClient::connect(nodes[2].grpc_addr.clone())
        .await
        .expect("connect supervisor");
    let topo_rpc = sup_client
        .get_cluster_topology(ClusterTopologyRequest {
            collection: "orders".into(),
        })
        .await
        .expect("get_cluster_topology")
        .into_inner();
    assert_eq!(topo_rpc.ranges.len(), 6);

    // 2. TRUE CONCURRENT MULTI-WRITER TEST: all 3 nodes simultaneously write
    //    40 disjoint owned keys locally under CommitPolicy::Quorum (RF=3, 2/3 acks).
    let keys_n1 = keys_owned_by(&nodes[0].coordinator, "orders", "node-1", 1, 40);
    let keys_n2 = keys_owned_by(&nodes[0].coordinator, "orders", "node-2", 1, 40);
    let keys_n3 = keys_owned_by(&nodes[0].coordinator, "orders", "node-3", 1, 40);

    let mut writers = Vec::new();
    for (idx, keys) in [keys_n1.clone(), keys_n2.clone(), keys_n3.clone()]
        .into_iter()
        .enumerate()
    {
        let rt = nodes[idx].runtime.clone();
        let tag = nodes[idx].node_id.clone();
        writers.push(tokio::task::spawn_blocking(move || {
            for k in keys {
                let sql = format!(
                    "INSERT INTO orders (id, tenant, amount) VALUES ({k}, '{tag}', {})",
                    k * 10
                );
                exec_sql(&rt, &sql).expect("local range quorum insert");
            }
        }));
    }
    for w in writers {
        w.await.expect("writer join");
    }

    // 3. ANY-NODE TRANSPARENT FORWARDING: write a node-2 key through node-1
    //    and read a node-3 key through node-1!
    let extra_n2_key = keys_owned_by(&nodes[0].coordinator, "orders", "node-2", 50_000, 1)[0];
    let rt0 = nodes[0].runtime.clone();
    let sample_n3_key = keys_n3[0];
    tokio::task::spawn_blocking(move || {
        exec_sql(
            &rt0,
            &format!(
                "INSERT INTO orders (id, tenant, amount) VALUES ({extra_n2_key}, 'forwarded', 999)"
            ),
        )
        .expect("forwarded write via node-1 to node-2");

        let read_n2 = exec_sql(
            &rt0,
            &format!("SELECT id, tenant, amount FROM orders WHERE id = {extra_n2_key}"),
        )
        .expect("forwarded point read of node-2 key via node-1");
        assert_eq!(read_n2.result.records.len(), 1);
        assert_eq!(
            val_as_i64(read_n2.result.records[0].get("amount")),
            Some(999)
        );

        let read_n3 = exec_sql(
            &rt0,
            &format!("SELECT id, tenant, amount FROM orders WHERE id = {sample_n3_key}"),
        )
        .expect("forwarded point read of node-3 key via node-1");
        assert_eq!(read_n3.result.records.len(), 1);
        assert_eq!(
            val_as_i64(read_n3.result.records[0].get("amount")),
            Some(sample_n3_key * 10)
        );
    })
    .await
    .expect("join forwarding");

    assert!(
        nodes[0].coordinator.forward_metrics().succeeded() >= 3,
        "node-1 must have recorded >= 3 successful forwards"
    );

    // 4. SCATTER-GATHER READ ZERO-DUPLICATE INVARIANT:
    //    All 3 nodes must observe EXACTLY 121 rows (40 + 40 + 40 + 1) despite
    //    every node storing RF=3 hot-mirror copies of remote ranges!
    for node in &nodes {
        let rt = node.runtime.clone();
        let node_id = node.node_id.clone();
        let count = tokio::task::spawn_blocking(move || read_count_star(&rt, "orders"))
            .await
            .expect("join count");
        assert_eq!(
            count, 121,
            "scatter-gather COUNT(*) on {node_id} must equal exact 121 with zero hot-mirror duplication"
        );
    }

    // 5. REDIRECT-ONLY MODE -> HTTP 421 + X-RedDB-Moved, gRPC FailedPrecondition +
    //    x-reddb-moved metadata, AND RedWire MessageKind::MovedRedirect (0x31)!
    nodes[0]
        .coordinator
        .set_routing_policy(RoutingPolicy::redirect_only());
    let n2_key = keys_n2[0];
    let redirect_sql = format!("SELECT * FROM orders WHERE id = {n2_key}");
    let expected_owner_addr = format!("http://127.0.0.1:{}", nodes[1].http_port);

    // 5a. HTTP 421 + X-RedDB-Moved header + JSON envelope
    let (status, headers, body) = http_request(
        nodes[0].http_port,
        "POST",
        "/query",
        Some(&format!(r#"{{"query":"{redirect_sql}"}}"#)),
    );
    assert_eq!(status, 421, "expected HTTP 421 MOVED, got {status}: {body}");
    assert!(
        headers.to_ascii_lowercase().contains("x-reddb-moved:"),
        "expected X-RedDB-Moved header in response: {headers}"
    );
    let moved_env: serde_json::Value = serde_json::from_str(&body).expect("moved json");
    assert_eq!(moved_env["code"], "MOVED");
    assert_eq!(moved_env["moved"]["owner_addr"], expected_owner_addr);
    let expected_slot = moved_env["moved"]["slot"].as_u64().expect("slot") as u16;

    // 5b. gRPC FailedPrecondition + x-reddb-moved metadata
    let mut grpc_client = RedDbClient::connect(nodes[0].grpc_addr.clone())
        .await
        .expect("connect grpc RedDb");
    let grpc_err = grpc_client
        .query(GrpcQueryRequest {
            query: redirect_sql.clone(),
            entity_types: Vec::new(),
            capabilities: Vec::new(),
            params: Vec::new(),
        })
        .await
        .expect_err("gRPC query in redirect_only mode must return MOVED status");
    assert_eq!(
        grpc_err.code(),
        tonic::Code::FailedPrecondition,
        "expected gRPC FailedPrecondition for MOVED, got {grpc_err:?}"
    );
    let grpc_moved_hdr = grpc_err
        .metadata()
        .get("x-reddb-moved")
        .expect("gRPC MOVED status must carry x-reddb-moved metadata")
        .to_str()
        .expect("ascii metadata");
    let grpc_moved_json: serde_json::Value =
        serde_json::from_str(grpc_moved_hdr).expect("parse x-reddb-moved metadata json");
    assert_eq!(grpc_moved_json["owner_addr"], expected_owner_addr);
    assert_eq!(
        grpc_moved_json["slot"].as_u64(),
        Some(u64::from(expected_slot))
    );

    // 5c. RedWire binary TCP MessageKind::MovedRedirect (0x31) frame
    let rw_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind redwire listener");
    let rw_addr = rw_listener.local_addr().expect("redwire local addr");
    let rw_runtime = Arc::new(nodes[0].runtime.clone());
    let rw_task = tokio::spawn(async move {
        let _ =
            reddb_server::wire::redwire::start_redwire_listener_on(rw_listener, rw_runtime).await;
    });
    {
        use tokio::io::AsyncWriteExt;
        let mut rw_stream = tokio::net::TcpStream::connect(rw_addr)
            .await
            .expect("connect redwire");
        rw_stream
            .write_all(&[reddb_wire::redwire::REDWIRE_MAGIC, 1])
            .await
            .expect("write redwire magic + minor version");
        let hello = reddb_wire::redwire::handshake::Hello {
            versions: vec![1],
            auth_methods: vec!["anonymous".into()],
            features: 0,
            client_name: Some("cluster-e2e".into()),
            read_only: false,
        };
        let hello_frame = reddb_wire::redwire::build_request_frame(
            1,
            reddb_wire::redwire::MessageKind::Hello,
            hello.to_payload(),
        )
        .expect("build hello");
        reddb_wire::redwire::write_frame_async(&mut rw_stream, &hello_frame)
            .await
            .expect("send hello");
        let hello_ack = reddb_wire::redwire::read_frame_async(&mut rw_stream)
            .await
            .expect("read hello_ack");
        assert_eq!(hello_ack.kind, reddb_wire::redwire::MessageKind::HelloAck);

        // Send anonymous AuthResponse (`{}`) if server requests Auth, or read AuthOk.
        let auth_resp = reddb_wire::redwire::build_request_frame(
            2,
            reddb_wire::redwire::MessageKind::AuthResponse,
            b"{}".to_vec(),
        )
        .expect("build auth resp");
        reddb_wire::redwire::write_frame_async(&mut rw_stream, &auth_resp)
            .await
            .expect("send auth resp");
        let auth_ok = reddb_wire::redwire::read_frame_async(&mut rw_stream)
            .await
            .expect("read auth_ok");
        assert_eq!(auth_ok.kind, reddb_wire::redwire::MessageKind::AuthOk);

        let query_frame = reddb_wire::redwire::build_request_frame(
            42,
            reddb_wire::redwire::MessageKind::Query,
            redirect_sql.as_bytes().to_vec(),
        )
        .expect("build query");
        reddb_wire::redwire::write_frame_async(&mut rw_stream, &query_frame)
            .await
            .expect("send query");
        let moved_frame = reddb_wire::redwire::read_frame_async(&mut rw_stream)
            .await
            .expect("read moved redirect frame");
        assert_eq!(
            moved_frame.kind,
            reddb_wire::redwire::MessageKind::MovedRedirect,
            "RedWire must emit MessageKind::MovedRedirect (0x31), got {:?}",
            moved_frame.kind
        );
        assert_eq!(moved_frame.correlation_id, 42);
        let decoded = reddb_wire::decode_moved_redirect(&moved_frame.payload)
            .expect("decode MovedRedirect frame payload");
        assert_eq!(decoded.slot, Some(u64::from(expected_slot)));
        assert_eq!(decoded.owner_addr, expected_owner_addr);
    }
    rw_task.abort();

    for n in nodes {
        n.kill();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn collection_replication_factor_is_checked_at_placement_and_survives_splits() {
    let dir = tempfile::tempdir().expect("tempdir");
    let nodes = boot_three_node_cluster(dir.path(), CommitPolicy::Quorum, 3).await;
    let port = nodes[0].http_port;
    let policy = |collection: &str, rf: u16| {
        let body = serde_json::json!({
            "collection": collection,
            "replication_factor": rf,
            "auto_split_rows": 1_000
        })
        .to_string();
        tokio::task::spawn_blocking(move || {
            http_request(port, "POST", "/cluster/tiering/policy", Some(&body))
        })
    };
    for rf in [0, 4] {
        let (status, _, body) = policy("events", rf).await.expect("invalid policy");
        assert_eq!(status, 400, "{body}");
        assert!(body.contains("replication_factor"), "{body}");
    }
    let (status, _, body) = policy("events", 2).await.expect("set policy");
    assert_eq!(status, 200, "{body}");
    let saved: serde_json::Value = serde_json::from_str(&body).expect("policy JSON");
    assert_eq!(saved["policy"]["replication_factor"], 2);
    let deadline = Instant::now() + Duration::from_secs(5);
    while !nodes.iter().all(|n| {
        let policies = n.coordinator.tiering_policies();
        policies.len() == 1 && policies[0].replication_factor == Some(2)
    }) {
        assert!(Instant::now() < deadline, "policy failed to replicate");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // A lagging member still proposing the old default must not win a CREATE.
    let stale = serde_json::json!({
        "type": "EstablishCollection", "collection": "events",
        "shard_column": "id", "shard_key_mode": "hash",
        "ranges": [{
            "collection": "events", "range_id": 1, "shard_key_mode": "hash",
            "slot_start": 0, "slot_end": 16384, "owner_id": "node-1",
            "hot_mirror_replicas": ["node-2", "node-3"], "replication_factor": 3,
            "ownership_epoch": 1, "catalog_version": 1
        }]
    });
    let reply = nodes[2]
        .supervisor
        .propose_to_leader(
            reddb_file::DurableControlPlaneKind::OwnershipTransition,
            stale.to_string().into_bytes(),
        )
        .await
        .expect("stale placement response");
    assert!(!reply.committed);
    assert!(reply.error.contains("replication_factor 2"), "{reply:?}");

    // Create on another member. Only events overrides the cluster's RF=3.
    let rt = nodes[1].runtime.clone();
    tokio::task::spawn_blocking(move || {
        for table in ["orders", "events"] {
            exec_sql(
                &rt,
                &format!("CREATE TABLE {table} (id BIGINT PRIMARY KEY) PARTITION BY HASH (id)"),
            )
            .expect("create collection");
            for id in 1..=12 {
                exec_sql(&rt, &format!("INSERT INTO {table} (id) VALUES ({id})"))
                    .expect("write with quorum");
            }
        }
    })
    .await
    .expect("join create");
    let coord = &nodes[1].coordinator;
    let (left, right) = coord
        .split_range_online("events", 2, None)
        .await
        .expect("split without adding a mirror");
    assert_eq!(left.hot_mirror_replicas, right.hot_mirror_replicas);
    for (name, rf, count) in [("orders", 3, 3), ("events", 2, 4)] {
        let id = CollectionId::new(name).expect("collection");
        let catalog = coord.catalog_snapshot();
        assert_eq!(catalog.ranges_for(&id).count(), count);
        for range in catalog.ranges_for(&id) {
            assert_eq!(range.placement().replication_factor(), rf);
            assert_eq!(range.hot_mirror_replicas().len() + 1, rf);
        }
        // QUORUM can return before the last RF=3 mirror applies its batch.
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let mut rows = 0;
            for node in &nodes {
                let db = node.runtime.db();
                let table = db.store().get_collection(name).expect("local collection");
                table.scan_for_each(None, |_| {
                    rows += 1;
                    true
                });
            }
            if rows == 12 * rf {
                break;
            }
            assert!(Instant::now() < deadline, "{name} has {rows} physical rows");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
    for (name, rf) in [("events", 3), ("orders", 2)] {
        let (status, _, body) = policy(name, rf).await.expect("change placed RF");
        assert_eq!(status, 400, "{body}");
        assert!(body.contains("already placed"), "{body}");
    }
    let (status, _, body) = policy("events", 2).await.expect("same RF");
    assert_eq!(status, 200, "{body}");
    for node in nodes {
        node.kill();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn multiple_collections_share_owners_before_and_after_a_node_loss() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut nodes = boot_three_node_cluster(dir.path(), CommitPolicy::Quorum, 4).await;
    let leader = &nodes[0].coordinator;
    for collection in ["orders", "events", "metrics"] {
        leader
            .ensure_collection_placed(collection, "id")
            .await
            .expect("place four ranges per collection");
    }
    // A committed placement can still be in flight to the third member.
    // Require identical ranges, owners and epochs on every live node.
    async fn wait_for_owners(nodes: &[LiveClusterNode], expected: [usize; 3]) {
        let deadline = Instant::now() + Duration::from_secs(6);
        loop {
            let catalog = nodes[0].coordinator.catalog_snapshot();
            let mut counts = [0; 3];
            for range in catalog.entries() {
                match range.owner().as_str() {
                    "CN=node-1" => counts[0] += 1,
                    "CN=node-2" => counts[1] += 1,
                    "CN=node-3" => counts[2] += 1,
                    other => panic!("unexpected owner {other}"),
                }
            }
            let agree = nodes[1..].iter().all(|n| {
                catalog
                    .entries()
                    .eq(n.coordinator.catalog_snapshot().entries())
            });
            if counts == expected && agree {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "expected {expected:?}, got {counts:?}, catalogs agree = {agree}"
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }
    wait_for_owners(&nodes, [4, 4, 4]).await;
    nodes.remove(1).kill();
    wait_for_owners(&nodes, [6, 0, 6]).await;
    for node in nodes {
        node.kill();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn compressed_third_replica_can_take_over_and_accept_quorum_writes() {
    let dir = tempfile::tempdir().unwrap();
    let mut nodes = boot_three_node_cluster(dir.path(), CommitPolicy::Quorum, 3).await;
    let port = nodes[0].http_port;
    let (status, _, body) = tokio::task::spawn_blocking(move || {
        http_request(
            port,
            "POST",
            "/cluster/tiering/policy",
            Some(r#"{"collection":"logs","replication_factor":3,"compress_third_replica":true}"#),
        )
    })
    .await
    .unwrap();
    assert_eq!(status, 200, "{body}");
    let rt = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || {
        exec_sql(
            &rt,
            "CREATE TABLE logs (id BIGINT PRIMARY KEY, payload TEXT) PARTITION BY HASH (id)",
        )
        .unwrap();
    })
    .await
    .unwrap();
    let coll = CollectionId::new("logs").unwrap();
    let rid = reddb_server::cluster::RangeId::new(2);
    let deadline = Instant::now() + Duration::from_secs(5);
    while !nodes.iter().all(|node| {
        node.coordinator.tiering_policies().iter().any(|p| {
            p.collection == "logs" && p.replication_factor == Some(3) && p.compress_third_replica
        }) && node
            .coordinator
            .catalog_snapshot()
            .range(&coll, rid)
            .is_some_and(|range| {
                range.owner().as_str() == "CN=node-2"
                    && range.hot_mirror_replicas().get(1)
                        == Some(nodes[0].coordinator.local_identity())
            })
    }) {
        assert!(
            Instant::now() < deadline,
            "policy or placement did not converge"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let id = keys_owned_by(&nodes[0].coordinator, "logs", "node-2", 1, 1)[0];
    let payload = "sensor-reading:".repeat(80);
    let sql = format!("INSERT INTO logs (id, payload) VALUES ({id}, '{payload}')");
    let rt = nodes[1].runtime.clone();
    tokio::task::spawn_blocking(move || exec_sql(&rt, &sql).unwrap())
        .await
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while !nodes
        .iter()
        .all(|n| n.coordinator.local_range_applied_lsn("logs", 2) > 0)
    {
        assert!(Instant::now() < deadline, "replicas did not catch up");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let rt = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || rt.flush().unwrap())
        .await
        .unwrap();
    // With both mirrors caught up and equally loaded, node-1 wins the tie.
    nodes.remove(1).kill();
    let deadline = Instant::now() + Duration::from_secs(10);
    while !nodes.iter().all(|n| {
        n.supervisor.has_valid_cluster_lease()
            && n.coordinator
                .catalog_snapshot()
                .range(&coll, rid)
                .is_some_and(|r| r.owner().as_str() == "CN=node-1" && r.epoch().value() > 1)
    }) {
        assert!(Instant::now() < deadline, "third replica was not promoted");
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let rt = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || {
        let sql = format!("SELECT payload FROM logs WHERE id = {id}");
        let read = || {
            exec_sql(&rt, &sql).unwrap().result.records[0]
                .get("payload")
                .cloned()
        };
        assert_eq!(read(), Some(Value::text(payload)));
        exec_sql(
            &rt,
            &format!("UPDATE logs SET payload = 'ok' WHERE id = {id}"),
        )
        .unwrap();
        assert_eq!(read(), Some(Value::text("ok")));
    })
    .await
    .unwrap();
    for node in nodes {
        node.kill();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn three_node_automatic_hot_mirror_failover_zero_loss_and_stale_epoch_fencing() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut nodes = boot_three_node_cluster(dir.path(), CommitPolicy::Quorum, 3).await;

    let rt0 = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || {
        exec_sql(
            &rt0,
            "CREATE TABLE accounts (id BIGINT PRIMARY KEY, balance BIGINT) PARTITION BY HASH (id)",
        )
        .expect("create accounts");
    })
    .await
    .expect("join create");

    let deadline = Instant::now() + Duration::from_secs(3);
    while Instant::now() < deadline {
        if nodes
            .iter()
            .all(|n| n.coordinator.catalog_snapshot().range_count() == 3)
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // Write 30 rows owned by node-1, 30 by node-2, 30 by node-3 (total 90) under RF=3 Quorum!
    let keys_n1 = keys_owned_by(&nodes[0].coordinator, "accounts", "node-1", 1, 30);
    let keys_n2 = keys_owned_by(&nodes[0].coordinator, "accounts", "node-2", 1, 30);
    let keys_n3 = keys_owned_by(&nodes[0].coordinator, "accounts", "node-3", 1, 30);

    for (idx, keys) in [keys_n1.clone(), keys_n2.clone(), keys_n3.clone()]
        .into_iter()
        .enumerate()
    {
        let rt = nodes[idx].runtime.clone();
        tokio::task::spawn_blocking(move || {
            for k in keys {
                exec_sql(
                    &rt,
                    &format!(
                        "INSERT INTO accounts (id, balance) VALUES ({k}, {})",
                        k * 100
                    ),
                )
                .expect("quorum insert");
            }
        })
        .await
        .expect("join insert");
    }

    // Wait briefly so all 3 hot-mirrors finish applying (2/3 already acked synchronously).
    tokio::time::sleep(Duration::from_millis(80)).await;

    // Identify which range node-2 owns before killing node-2.
    let n2_range_id = {
        let cat = nodes[0].coordinator.catalog_snapshot();
        let coll_id = CollectionId::new("accounts").unwrap();
        cat.route_shard_key(&coll_id, keys_n2[0].to_string().as_bytes())
            .expect("route")
            .range_id()
            .value()
    };

    // HARD KILL node-2!
    let kill_started = Instant::now();
    let dead_node2 = nodes.remove(1);
    dead_node2.kill();

    // Start both reads before the new catalog is available. Neither client
    // retries. A partial scatter over the two surviving owners must not win.
    let key = keys_n2[0];
    let point_rt = nodes[0].runtime.clone();
    let point = tokio::task::spawn_blocking(move || {
        let sql = format!("SELECT id, balance FROM accounts WHERE id = {key}");
        exec_sql(&point_rt, &sql)
            .expect("point read during owner loss")
            .result
            .records
            .len()
    });
    let scan_rt = nodes[1].runtime.clone();
    let scan = tokio::task::spawn_blocking(move || read_count_star(&scan_rt, "accounts"));

    // Wait for automatic per-range hot-mirror failover on surviving nodes (node-1 & node-3).
    let failover_deadline = Instant::now() + Duration::from_secs(6);
    let mut promoted_owner = String::new();
    let mut new_epoch = 0u64;
    while Instant::now() < failover_deadline {
        let cat = nodes[0].coordinator.catalog_snapshot();
        let coll_id = CollectionId::new("accounts").unwrap();
        if let Some(range) = cat.range(&coll_id, reddb_server::cluster::RangeId::new(n2_range_id)) {
            if range.owner().as_str() != "CN=node-2" && range.epoch().value() >= 2 {
                promoted_owner = range.owner().as_str().to_string();
                new_epoch = range.epoch().value();
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let failover_ms = kill_started.elapsed().as_millis();
    assert!(
        !promoted_owner.is_empty() && new_epoch >= 2,
        "node-2 range {n2_range_id} must auto-failover to a surviving hot-mirror at epoch>=2"
    );
    eprintln!(
        "[phase-c-e2e] node-2 range {n2_range_id} auto-failed over to {promoted_owner} at epoch={new_epoch} in {failover_ms} ms"
    );

    // Wait for node-3 (now nodes[1]) to also observe epoch >= 2 via heartbeat.
    let sync_deadline = Instant::now() + Duration::from_secs(2);
    while Instant::now() < sync_deadline {
        let cat = nodes[1].coordinator.catalog_snapshot();
        let coll_id = CollectionId::new("accounts").unwrap();
        if cat
            .range(&coll_id, reddb_server::cluster::RangeId::new(n2_range_id))
            .is_some_and(|r| r.epoch().value() >= 2)
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // 1. ZERO COMMITTED LOSS: verify EVERY single one of node-2's 30 rows is
    //    readable through surviving node-1 AND total COUNT(*) == 90!
    let (found, total) = tokio::join!(point, scan);
    assert_eq!(found.expect("point task"), 1);
    assert_eq!(total.expect("scatter task"), 90);
    let rt0 = nodes[0].runtime.clone();
    let check_keys = keys_n2.clone();
    tokio::task::spawn_blocking(move || {
        for k in &check_keys {
            let res = exec_sql(
                &rt0,
                &format!("SELECT id, balance FROM accounts WHERE id = {k}"),
            )
            .expect("post-failover point read");
            assert_eq!(
                res.result.records.len(),
                1,
                "committed row id={k} from dead node-2 must survive on promoted hot-mirror"
            );
            assert_eq!(
                val_as_i64(res.result.records[0].get("balance")),
                Some(*k * 100)
            );
        }
        let total = read_count_star(&rt0, "accounts");
        assert_eq!(
            total, 90,
            "total cluster rows must be exact 90 after node-2 crash"
        );

        // 2. Post-failover write to a key in node-2's former range succeeds immediately!
        let post_key = check_keys[0];
        exec_sql(
            &rt0,
            &format!("UPDATE accounts SET balance = 777777 WHERE id = {post_key}"),
        )
        .expect("post-failover write to promoted range must succeed");
        let after = exec_sql(
            &rt0,
            &format!("SELECT balance FROM accounts WHERE id = {post_key}"),
        )
        .expect("read updated post-failover row");
        assert_eq!(
            val_as_i64(after.result.records[0].get("balance")),
            Some(777777)
        );
    })
    .await
    .expect("join post-failover verification");

    // 3. STALE-EPOCH FENCING: simulate zombie ex-owner node-2 sending a
    //    ReplicateRangeBatch at stale epoch=1 to surviving node-3 -> MUST BE FENCED!
    let stale_record = ChangeRecord {
        term: 1,
        lsn: 9999,
        timestamp: 0,
        operation: ChangeOperation::Delete,
        collection: "accounts".into(),
        entity_id: 42,
        entity_kind: "table".into(),
        entity_bytes: None,
        metadata: None,
        publication: None,
        old_key: None,
        refresh_records: None,
        range_id: Some(n2_range_id),
        ownership_epoch: Some(1),
    };
    let mut survivor_client = RedDbSupervisorClient::connect(nodes[1].grpc_addr.clone())
        .await
        .expect("connect survivor");
    let fence_reply = survivor_client
        .replicate_range_batch(ClusterRangeBatchRequest {
            collection: "accounts".into(),
            range_id: n2_range_id,
            term: 1,
            ownership_epoch: 1,
            owner_id: "node-2".into(),
            change_records_json: vec![stale_record.encode()],
            ..Default::default()
        })
        .await
        .expect("replicate_range_batch rpc")
        .into_inner();
    assert!(
        !fence_reply.accepted && fence_reply.fenced,
        "stale epoch=1 batch from deposed node-2 must be fenced; got {fence_reply:?}"
    );

    for n in nodes {
        n.kill();
    }
}

/// `ON CONFLICT (email) DO UPDATE` runs where the new row belongs, but the row
/// with that email can belong to another server (B-1202).
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn an_upsert_by_another_column_is_refused_and_changes_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let nodes = boot_three_node_cluster(dir.path(), CommitPolicy::Quorum, 3).await;
    let rt = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || {
        exec_sql(
            &rt,
            "CREATE TABLE people (id BIGINT PRIMARY KEY, email TEXT UNIQUE, visits BIGINT)",
        )
        .unwrap()
    })
    .await
    .unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while !nodes.iter().all(|n| {
        n.coordinator.catalog_snapshot().range_count() == 3
            && n.runtime.db().collection_contract("people").is_some()
    }) {
        assert!(Instant::now() < deadline, "missing ranges or definition");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let key = |node: &str| keys_owned_by(&nodes[0].coordinator, "people", node, 1, 2);
    let (first, second) = (key(&nodes[0].node_id), key(&nodes[1].node_id));

    let rows = |rt: &RedDBRuntime| -> Vec<(i64, i64)> {
        let mut rows: Vec<_> = exec_sql(rt, "SELECT id, visits FROM people")
            .unwrap()
            .result
            .records
            .iter()
            .map(|r| {
                (
                    val_as_i64(r.get("id")).unwrap(),
                    val_as_i64(r.get("visits")).unwrap(),
                )
            })
            .collect();
        rows.sort();
        rows
    };
    let runtimes: Vec<_> = nodes.iter().map(|n| n.runtime.clone()).collect();
    tokio::task::spawn_blocking(move || {
        let upsert = |id: i64, target: &str| {
            format!(
                "INSERT INTO people (id, email, visits) VALUES ({id}, 'a@x', 5) \
                 ON CONFLICT ({target}) DO UPDATE SET visits = 5"
            )
        };
        exec_sql(
            &runtimes[0],
            &format!(
                "INSERT INTO people (id, email, visits) VALUES ({}, 'a@x', 1)",
                first[0]
            ),
        )
        .unwrap();
        let until_equal = |expected: &[(i64, i64)]| {
            let deadline = Instant::now() + Duration::from_secs(8);
            for rt in &runtimes {
                while rows(rt) != expected {
                    assert!(Instant::now() < deadline, "{:?}", rows(rt));
                    std::thread::sleep(Duration::from_millis(30));
                }
            }
        };
        until_equal(&[(first[0], 1)]);

        // Every server refuses it: the owner of the new row, the owner of the
        // old one and the third. Also for a new email.
        for rt in &runtimes {
            for id in [first[0], first[1], second[0]] {
                for sql in [
                    upsert(id, "email"),
                    upsert(id, "email").replace("a@x", "new@x"),
                ] {
                    let error = exec_sql(rt, &sql).expect_err(&sql).to_string();
                    assert!(error.contains("must name the column `id`"), "{error}");
                }
            }
            let text = "INSERT INTO people (id, email, visits) VALUES ($1, $2, $3) \
                        ON CONFLICT (email) DO UPDATE SET visits = EXCLUDED.visits";
            let values = || {
                vec![
                    ParamValue::Int64(second[0]),
                    ParamValue::Text("a@x".into()),
                    ParamValue::Int64(5),
                ]
            };
            let registry = PreparedRegistry::new();
            let prepared = registry.prepare(rt, text).unwrap().id;
            for request in [
                QueryRequest::sql(text, values()),
                QueryRequest::prepared(prepared, values()),
                QueryRequest::sql(
                    format!("WITH one AS (SELECT 1 AS n) {}", upsert(second[0], "email")),
                    Vec::new(),
                ),
            ] {
                let error = QueryRequestExecutor::new(rt, &registry)
                    .execute(request)
                    .expect_err("refused")
                    .to_string();
                assert!(error.contains("must name the column `id`"), "{error}");
            }
            exec_sql(
                rt,
                &format!(
                    "WITH one AS ({} RETURNING id) SELECT id FROM one",
                    upsert(second[0], "email")
                ),
            )
            .expect_err("inside WITH");

            exec_sql(rt, "BEGIN").unwrap();
            exec_sql(rt, &upsert(second[0], "email")).expect_err("inside BEGIN");
            exec_sql(rt, "COMMIT").expect_err("the transaction is over");
            exec_sql(rt, "ROLLBACK").unwrap();
        }
        until_equal(&[(first[0], 1)]);

        // By the column that places the rows, from every server.
        for rt in &runtimes {
            exec_sql(rt, &upsert(first[0], "id")).unwrap();
        }
        until_equal(&[(first[0], 5)]);
        // `DO NOTHING` is as before.
        exec_sql(
            &runtimes[2],
            &format!(
                "INSERT INTO people (id, email, visits) VALUES ({}, 'b@x', 2) \
                 ON CONFLICT (email) DO NOTHING",
                second[0]
            ),
        )
        .unwrap();
        let mut expected = vec![(first[0], 5), (second[0], 2)];
        expected.sort();
        until_equal(&expected);
    })
    .await
    .unwrap();
    for node in nodes {
        node.kill();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn cross_range_write_transaction_rejected_explicitly() {
    let dir = tempfile::tempdir().expect("tempdir");
    let nodes = boot_three_node_cluster(dir.path(), CommitPolicy::Local, 3).await;

    let rt0 = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || {
        exec_sql(
            &rt0,
            "CREATE TABLE ledger (id BIGINT PRIMARY KEY, delta BIGINT) PARTITION BY HASH (id)",
        )
        .expect("create ledger");
    })
    .await
    .expect("join create");

    let k1 = keys_owned_by(&nodes[0].coordinator, "ledger", "node-1", 1, 1)[0];
    let k2 = keys_owned_by(&nodes[0].coordinator, "ledger", "node-2", 1, 1)[0];

    let rt0 = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || {
        // 1. Single-key explicit BEGIN write on a sharded collection fails
        //    closed before mutating local or mirror state (`B-85`).
        exec_sql(&rt0, "BEGIN").expect("begin 1");
        let single_err = exec_sql(
            &rt0,
            &format!("INSERT INTO ledger (id, delta) VALUES ({k1}, 10)"),
        )
        .expect_err("explicit BEGIN write on sharded collection must fail closed");
        let single_msg = single_err.to_string().to_ascii_lowercase();
        assert!(
            single_msg.contains("unsupported") && single_msg.contains("transaction"),
            "expected explicit unsupported cluster transaction error, got: {single_msg}"
        );
        // Abort-only fence: COMMIT must be rejected until explicit ROLLBACK.
        let commit_err = exec_sql(&rt0, "COMMIT")
            .expect_err("COMMIT after rejected cluster transaction write must fail closed");
        assert!(
            commit_err
                .to_string()
                .to_ascii_lowercase()
                .contains("aborted"),
            "expected abort-only error on COMMIT, got: {commit_err}"
        );
        exec_sql(&rt0, "ROLLBACK").expect("rollback 1");

        // 2. Multi-row cross-writer write inside BEGIN preserves explicit
        //    WriteTransactionReject::CrossRange rejection.
        exec_sql(&rt0, "BEGIN").expect("begin 2");
        let err = exec_sql(
            &rt0,
            &format!("INSERT INTO ledger (id, delta) VALUES ({k1}, 10), ({k2}, -10)"),
        )
        .expect_err("cross-writer write inside BEGIN transaction must be rejected");
        let msg = err.to_string();
        assert!(
            msg.contains("cross-range write transaction spans") && msg.contains("unsupported"),
            "expected explicit WriteTransactionReject::CrossRange message, got: {msg}"
        );
        exec_sql(&rt0, "ROLLBACK").expect("rollback 2");

        // Zero uncommitted rows leaked to owner or mirrors.
        let count_res = exec_sql(&rt0, "SELECT COUNT(*) FROM ledger").expect("count ledger");
        let count = count_res.result.records[0]
            .get("count(*)")
            .or_else(|| count_res.result.records[0].get("count"))
            .expect("count column")
            .display_string();
        assert_eq!(count, "0", "rejected BEGIN writes must leave 0 rows");
    })
    .await
    .expect("join txn test");

    for n in nodes {
        n.kill();
    }
}

/// Regression test for all 4 Phase C hot-path fixes:
/// 1. `JoinSet::detach_all()` on `RF=3 QUORUM` must never abort the 2nd mirror RPC
///    (every mirror converges to exact owner watermark with zero LSN gaps).
/// 2. Ordered coalescing async shipper for `CommitPolicy::Local` (`ONE`) delivers
///    burst writes in strict LSN order with zero Condvar timeouts or lost rows.
/// 3. Concurrent writes to disjoint ranges of the same collection on the same node
///    never cross-contaminate CDC range streams.
/// 4. Lock-free `cached_control_plane_commit_index` serves queries without stale catalog.
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn rf3_quorum_and_async_one_converge_all_three_mirrors_without_lsn_gaps() {
    let dir = tempfile::tempdir().expect("tempdir");
    // This checks replication across 240 durable writes with stable owners.
    // Use the shipped lease profile, as in the range repair test.
    let profile = FailoverProfile::AGGRESSIVE;
    let nodes = boot_three_node_cluster_with_lease(
        dir.path(),
        CommitPolicy::Quorum,
        12,
        profile.lease_window_ms,
        profile.lease_safety_margin_ms(),
    )
    .await;

    let rt0 = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || {
        exec_sql(
            &rt0,
            "CREATE TABLE events (id BIGINT PRIMARY KEY, payload TEXT) PARTITION BY HASH (id)",
        )
        .expect("create events");
    })
    .await
    .expect("join create");

    let deadline = Instant::now() + Duration::from_secs(15);
    while !nodes.iter().all(|node| {
        node.coordinator.catalog_snapshot().range_count() == 12
            && node.supervisor.has_valid_cluster_lease()
    }) {
        assert!(
            Instant::now() < deadline,
            "all three nodes must have the 12 ranges and a valid lease before writes"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // 1. Concurrent QUORUM burst across all 3 nodes (120 rows across 12 ranges).
    let mut handles = Vec::new();
    for idx in 0..3 {
        let rt = nodes[idx].runtime.clone();
        let start = (idx as i64) * 40 + 1;
        handles.push(tokio::task::spawn_blocking(move || {
            for id in start..(start + 40) {
                exec_sql(
                    &rt,
                    &format!("INSERT INTO events (id, payload) VALUES ({id}, 'q-{id}')"),
                )
                .expect("quorum burst insert");
            }
        }));
    }
    for h in handles {
        h.await.expect("join quorum burst");
    }

    // 2. Concurrent ASYNC ONE (`CommitPolicy::Local`) burst across all 3 nodes (120 more rows).
    let mut one_handles = Vec::new();
    for idx in 0..3 {
        let rt = nodes[idx].runtime.clone();
        let start = 1000 + (idx as i64) * 40;
        one_handles.push(tokio::task::spawn_blocking(move || {
            let prepared = PreparedRegistry::new();
            let executor = QueryRequestExecutor::new(&rt, &prepared);
            for id in start..(start + 40) {
                let req = QueryRequest::sql(
                    format!("INSERT INTO events (id, payload) VALUES ({id}, 'one-{id}')"),
                    Vec::new(),
                )
                .with_commit_policy(CommitPolicy::Local);
                executor.execute(req).expect("async ONE burst insert");
            }
        }));
    }
    for h in one_handles {
        h.await.expect("join one burst");
    }

    // Wait for all 3 RF=3 nodes (including async 3rd mirror + ordered ONE shippers)
    // to converge to exact local watermark equality across every one of the 12 ranges!
    let conv_deadline = Instant::now() + Duration::from_secs(5);
    let mut converged = false;
    while Instant::now() < conv_deadline {
        let wms: Vec<std::collections::HashMap<u64, u64>> = nodes
            .iter()
            .map(|n| {
                n.coordinator
                    .local_range_watermarks_proto()
                    .into_iter()
                    .filter(|w| w.collection == "events")
                    .map(|w| (w.range_id, w.applied_lsn))
                    .collect()
            })
            .collect();
        let total_owner_lsns: u64 = (1..=12)
            .map(|rid| {
                wms.iter()
                    .filter_map(|m| m.get(&rid).copied())
                    .max()
                    .unwrap_or(0)
            })
            .sum();
        let all_equal = total_owner_lsns == 240
            && (1..=12).all(|rid| {
                let target = wms
                    .iter()
                    .filter_map(|m| m.get(&rid).copied())
                    .max()
                    .unwrap_or(0);
                target == 0
                    || wms
                        .iter()
                        .all(|m| m.get(&rid).copied().unwrap_or(0) == target)
            });
        if all_equal {
            converged = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
    assert!(
        converged,
        "all 3 RF=3 nodes must converge to exact owner LSN watermarks (total=240) with zero LSN gaps"
    );

    // Every node's scatter-gather COUNT(*) must equal exact 240!
    for node in &nodes {
        let rt = node.runtime.clone();
        let count = tokio::task::spawn_blocking(move || read_count_star(&rt, "events"))
            .await
            .expect("join count");
        assert_eq!(count, 240, "expected exact 240 rows on {}", node.node_id);
    }

    for n in nodes {
        n.kill();
    }
}

/// Phase D regression test: parallel multi-owner batch ingest (60 rows across 12 ranges)
/// uses `apply_fenced_batch` on hot-mirrors and converges all 3 RF=3 nodes cleanly.
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn parallel_multi_owner_batch_ingest_uses_fenced_batch_apply() {
    let dir = tempfile::tempdir().expect("tempdir");
    let nodes = boot_three_node_cluster(dir.path(), CommitPolicy::Quorum, 12).await;

    let rt0 = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || {
        exec_sql(
            &rt0,
            "CREATE TABLE bulk_items (id BIGINT PRIMARY KEY, val BIGINT) PARTITION BY HASH (id)",
        )
        .expect("create bulk_items");
    })
    .await
    .expect("join create");

    let deadline = Instant::now() + Duration::from_secs(3);
    while Instant::now() < deadline {
        if nodes
            .iter()
            .all(|n| n.coordinator.catalog_snapshot().range_count() == 12)
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // Single 60-row multi-owner INSERT spanning all 3 nodes and all 12 ranges!
    let values: Vec<String> = (1..=60i64)
        .map(|id| format!("({id}, {})", id * 11))
        .collect();
    let batch_sql = format!(
        "INSERT INTO bulk_items (id, val) VALUES {}",
        values.join(",")
    );
    let rt0 = nodes[0].runtime.clone();
    let affected = tokio::task::spawn_blocking(move || {
        exec_sql(&rt0, &batch_sql)
            .expect("parallel 60-row multi-owner batch insert")
            .affected_rows
    })
    .await
    .expect("join batch");
    assert_eq!(affected, 60);

    // Wait for all 3 RF=3 nodes to converge to exact 60 total applied LSNs!
    let conv_deadline = Instant::now() + Duration::from_secs(5);
    let mut converged = false;
    while Instant::now() < conv_deadline {
        let wms: Vec<std::collections::HashMap<u64, u64>> = nodes
            .iter()
            .map(|n| {
                n.coordinator
                    .local_range_watermarks_proto()
                    .into_iter()
                    .filter(|w| w.collection == "bulk_items")
                    .map(|w| (w.range_id, w.applied_lsn))
                    .collect()
            })
            .collect();
        let total: u64 = (1..=12)
            .map(|rid| {
                wms.iter()
                    .filter_map(|m| m.get(&rid).copied())
                    .max()
                    .unwrap_or(0)
            })
            .sum();
        if total == 60
            && (1..=12).all(|rid| {
                let target = wms
                    .iter()
                    .filter_map(|m| m.get(&rid).copied())
                    .max()
                    .unwrap_or(0);
                target == 0
                    || wms
                        .iter()
                        .all(|m| m.get(&rid).copied().unwrap_or(0) == target)
            })
        {
            converged = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        converged,
        "all 3 RF=3 nodes must converge to 60/60 after parallel multi-owner batch"
    );

    for node in &nodes {
        let rt = node.runtime.clone();
        let count = tokio::task::spawn_blocking(move || read_count_star(&rt, "bulk_items"))
            .await
            .expect("join count");
        assert_eq!(count, 60, "expected exact 60 rows on {}", node.node_id);
    }

    // A client lost the reply to a prefix and reconnected to another ingress.
    let retry = format!(
        "INSERT INTO bulk_items (id, val) VALUES {}, (61, 671), (62, 682) ON CONFLICT (id) DO NOTHING",
        values.join(",")
    );
    for (ingress, expected) in [(1, 2), (2, 0)] {
        let rt = nodes[ingress].runtime.clone();
        let sql = retry.clone();
        let affected = tokio::task::spawn_blocking(move || {
            exec_sql(&rt, &sql)
                .expect("retry by shard key")
                .affected_rows
        })
        .await
        .expect("join retry");
        assert_eq!(affected, expected);
    }
    // A subsequent retry must neither replay the old payload over an UPDATE
    // nor try to resolve a physical MVCC successor as a logical row ID.
    let writer = nodes[0].runtime.clone();
    let replayer = nodes[2].runtime.clone();
    tokio::task::spawn_blocking(move || {
        exec_sql(&writer, "UPDATE bulk_items SET val = 99 WHERE id = 7").unwrap();
        assert_eq!(exec_sql(&replayer, &retry).unwrap().affected_rows, 0);
        let result = exec_sql(&writer, "SELECT val FROM bulk_items WHERE id = 7").unwrap();
        assert_eq!(result.result.records.len(), 1);
        assert_eq!(val_as_i64(result.result.records[0].get("val")), Some(99));
        assert!(exec_sql(&writer, "INSERT INTO bulk_items (id, val) VALUES (7, 99)").is_err());
        let invalid = format!(
            "INSERT INTO bulk_items (id, val) VALUES {}, (NULL, 999) ON CONFLICT (id) DO NOTHING",
            values.join(",")
        );
        let error = exec_sql(&writer, &invalid).expect_err("nullable key cannot be retried");
        assert!(error.to_string().contains("non-null shard key"), "{error}");
        let wrong_target = retry.replace("CONFLICT (id)", "CONFLICT (val)");
        let error = exec_sql(&writer, &wrong_target).expect_err("not the partition key");
        assert!(
            error.to_string().contains("DO NOTHING on the shard key"),
            "{error}"
        );
        let update = retry.replace("DO NOTHING", "DO UPDATE SET val = 1");
        let error = exec_sql(&writer, &update).expect_err("cannot silently drop DO UPDATE");
        assert!(
            error.to_string().contains("DO NOTHING on the shard key"),
            "{error}"
        );
    })
    .await
    .expect("replay after update");
    // Skipping a duplicate locally does not establish a quorum. Each retry
    // must also have shipped the rows to another member under the range fence.
    let mut positions = std::collections::BTreeMap::<u64, Vec<u64>>::new();
    for node in &nodes {
        for w in node.coordinator.local_range_watermarks_proto() {
            if w.collection == "bulk_items" {
                positions.entry(w.range_id).or_default().push(w.applied_lsn);
            }
        }
    }
    let quorum_rows: u64 = positions
        .values_mut()
        .map(|lsns| {
            assert!(lsns.len() >= 2, "missing mirror watermark");
            lsns.sort_unstable_by(|a, b| b.cmp(a));
            lsns[1]
        })
        .sum();
    assert!(
        quorum_rows >= 60 + 3 * 62,
        "missing replay ACKs: {quorum_rows}"
    );
    for node in &nodes {
        let rt = node.runtime.clone();
        let count = tokio::task::spawn_blocking(move || read_count_star(&rt, "bulk_items"))
            .await
            .expect("join count after retries");
        assert_eq!(count, 62);
    }

    for n in nodes {
        n.kill();
    }
}

/// Phase D regression test: RedWire binary `Prepare` + `ExecutePrepared` routes
/// through `LiveClusterCoordinator` (never bypassed by `direct_scan`), executes
/// locally & remotely with `$1` parameters, and emits canonical `MessageKind::MovedRedirect`
/// (`0x31`) when `RoutingPolicy::redirect_only()` is active.
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn redwire_prepared_statements_route_and_emit_moved_on_sharded_cluster() {
    let dir = tempfile::tempdir().expect("tempdir");
    let nodes = boot_three_node_cluster(dir.path(), CommitPolicy::Quorum, 6).await;

    let rt0 = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || {
        exec_sql(
            &rt0,
            "CREATE TABLE prep_tbl (id BIGINT PRIMARY KEY, val BIGINT) PARTITION BY HASH (id)",
        )
        .expect("create prep_tbl");
    })
    .await
    .expect("join create");

    let deadline = Instant::now() + Duration::from_secs(3);
    while Instant::now() < deadline {
        if nodes
            .iter()
            .all(|n| n.coordinator.catalog_snapshot().range_count() == 6)
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let k_n1 = keys_owned_by(&nodes[0].coordinator, "prep_tbl", "node-1", 1, 1)[0];
    let k_n2 = keys_owned_by(&nodes[0].coordinator, "prep_tbl", "node-2", 1, 1)[0];

    let rw_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind redwire");
    let rw_addr = rw_listener.local_addr().expect("rw addr");
    let rw_runtime = Arc::new(nodes[0].runtime.clone());
    let rw_task = tokio::spawn(async move {
        let _ =
            reddb_server::wire::redwire::start_redwire_listener_on(rw_listener, rw_runtime).await;
    });

    {
        use tokio::io::AsyncWriteExt;
        let mut stream = tokio::net::TcpStream::connect(rw_addr)
            .await
            .expect("connect redwire");
        stream.set_nodelay(true).expect("nodelay");
        stream
            .write_all(&[reddb_wire::redwire::REDWIRE_MAGIC, 1])
            .await
            .expect("magic");
        let hello = reddb_wire::redwire::handshake::Hello {
            versions: vec![1],
            auth_methods: vec!["anonymous".into()],
            features: 0,
            client_name: Some("phase-d-prep-e2e".into()),
            read_only: false,
        };
        let hello_f = reddb_wire::redwire::build_request_frame(
            1,
            reddb_wire::redwire::MessageKind::Hello,
            hello.to_payload(),
        )
        .expect("hello");
        reddb_wire::redwire::write_frame_async(&mut stream, &hello_f)
            .await
            .expect("send hello");
        let ack = reddb_wire::redwire::read_frame_async(&mut stream)
            .await
            .expect("hello ack");
        assert_eq!(ack.kind, reddb_wire::redwire::MessageKind::HelloAck);

        let auth_f = reddb_wire::redwire::build_request_frame(
            2,
            reddb_wire::redwire::MessageKind::AuthResponse,
            b"{}".to_vec(),
        )
        .expect("auth");
        reddb_wire::redwire::write_frame_async(&mut stream, &auth_f)
            .await
            .expect("send auth");
        let auth_ok = reddb_wire::redwire::read_frame_async(&mut stream)
            .await
            .expect("auth ok");
        assert_eq!(auth_ok.kind, reddb_wire::redwire::MessageKind::AuthOk);

        // Prepare INSERT ($1, $2) and SELECT ($1) on node-1!
        let prep_ins = reddb_wire::redwire::build_request_frame(
            10,
            reddb_wire::redwire::MessageKind::Prepare,
            reddb_wire::redwire::encode_prepare_payload(
                1,
                "INSERT INTO prep_tbl (id, val) VALUES ($1, $2)",
            )
            .expect("prep ins"),
        )
        .expect("prep ins frame");
        reddb_wire::redwire::write_frame_async(&mut stream, &prep_ins)
            .await
            .expect("send prep ins");
        let prep_ins_ok = reddb_wire::redwire::read_frame_async(&mut stream)
            .await
            .expect("prep ins ok");
        assert_eq!(
            prep_ins_ok.kind,
            reddb_wire::redwire::MessageKind::PreparedOk
        );

        let prep_sel = reddb_wire::redwire::build_request_frame(
            11,
            reddb_wire::redwire::MessageKind::Prepare,
            reddb_wire::redwire::encode_prepare_payload(
                2,
                "SELECT id, val FROM prep_tbl WHERE id = $1",
            )
            .expect("prep sel"),
        )
        .expect("prep sel frame");
        reddb_wire::redwire::write_frame_async(&mut stream, &prep_sel)
            .await
            .expect("send prep sel");
        let prep_sel_ok = reddb_wire::redwire::read_frame_async(&mut stream)
            .await
            .expect("prep sel ok");
        assert_eq!(
            prep_sel_ok.kind,
            reddb_wire::redwire::MessageKind::PreparedOk
        );

        // Execute prepared INSERT for BOTH local node-1 key AND remote node-2 key!
        for (corr, k, v) in [(20, k_n1, 111i64), (21, k_n2, 222i64)] {
            let exec_f = reddb_wire::redwire::build_request_frame(
                corr,
                reddb_wire::redwire::MessageKind::ExecutePrepared,
                reddb_wire::redwire::encode_execute_prepared_payload(
                    1,
                    &[
                        reddb_wire::legacy::WireValue::I64(k),
                        reddb_wire::legacy::WireValue::I64(v),
                    ],
                )
                .expect("exec ins"),
            )
            .expect("exec ins frame");
            reddb_wire::redwire::write_frame_async(&mut stream, &exec_f)
                .await
                .expect("send exec ins");
            let reply = reddb_wire::redwire::read_frame_async(&mut stream)
                .await
                .expect("exec ins reply");
            assert_eq!(
                reply.kind,
                reddb_wire::redwire::MessageKind::Result,
                "prepared INSERT for key {k} must succeed; got {:?}: {}",
                reply.kind,
                String::from_utf8_lossy(&reply.payload)
            );
        }

        // Switch node-1 to redirect_only -> ExecutePrepared SELECT for node-2's key
        // MUST NOT take direct_scan and MUST emit MessageKind::MovedRedirect (0x31)!
        nodes[0]
            .coordinator
            .set_routing_policy(RoutingPolicy::redirect_only());
        let exec_sel_remote = reddb_wire::redwire::build_request_frame(
            30,
            reddb_wire::redwire::MessageKind::ExecutePrepared,
            reddb_wire::redwire::encode_execute_prepared_payload(
                2,
                &[reddb_wire::legacy::WireValue::I64(k_n2)],
            )
            .expect("exec sel"),
        )
        .expect("exec sel frame");
        reddb_wire::redwire::write_frame_async(&mut stream, &exec_sel_remote)
            .await
            .expect("send exec sel remote");
        let moved_reply = reddb_wire::redwire::read_frame_async(&mut stream)
            .await
            .expect("exec sel moved reply");
        assert_eq!(
            moved_reply.kind,
            reddb_wire::redwire::MessageKind::MovedRedirect,
            "ExecutePrepared on non-owner in redirect_only must emit MovedRedirect (0x31), got {:?}",
            moved_reply.kind
        );
        let decoded =
            reddb_wire::decode_moved_redirect(&moved_reply.payload).expect("decode moved");
        assert_eq!(
            decoded.owner_addr,
            format!("http://127.0.0.1:{}", nodes[1].http_port)
        );
    }
    rw_task.abort();

    // Confirm both rows (k_n1 + k_n2) were replicated cleanly across the cluster!
    let rt1 = nodes[1].runtime.clone();
    let count = tokio::task::spawn_blocking(move || read_count_star(&rt1, "prep_tbl"))
        .await
        .expect("join count");
    assert_eq!(count, 2);

    for n in nodes {
        n.kill();
    }
}

/// Helper: perform a RedWire v1 anonymous handshake on a live TCP stream.
async fn redwire_connect_anonymous(addr: std::net::SocketAddr) -> tokio::net::TcpStream {
    use tokio::io::AsyncWriteExt;
    let mut stream = tokio::net::TcpStream::connect(addr)
        .await
        .expect("connect redwire");
    stream
        .write_all(&[reddb_wire::redwire::REDWIRE_MAGIC, 1])
        .await
        .expect("write redwire preface");
    let hello = reddb_wire::redwire::handshake::Hello {
        versions: vec![1],
        auth_methods: vec!["anonymous".into()],
        features: 0,
        client_name: Some("phase-e-e2e".into()),
        read_only: false,
    };
    let hello_frame = reddb_wire::redwire::build_request_frame(
        1,
        reddb_wire::redwire::MessageKind::Hello,
        hello.to_payload(),
    )
    .expect("build hello");
    reddb_wire::redwire::write_frame_async(&mut stream, &hello_frame)
        .await
        .expect("send hello");
    let ack = reddb_wire::redwire::read_frame_async(&mut stream)
        .await
        .expect("read hello_ack");
    assert_eq!(ack.kind, reddb_wire::redwire::MessageKind::HelloAck);

    let auth_frame = reddb_wire::redwire::build_request_frame(
        2,
        reddb_wire::redwire::MessageKind::AuthResponse,
        b"{}".to_vec(),
    )
    .expect("build auth");
    reddb_wire::redwire::write_frame_async(&mut stream, &auth_frame)
        .await
        .expect("send auth");
    let auth_ok = reddb_wire::redwire::read_frame_async(&mut stream)
        .await
        .expect("read auth_ok");
    assert_eq!(auth_ok.kind, reddb_wire::redwire::MessageKind::AuthOk);
    stream
}

async fn check_large_statement(operation: &str, count: i64) {
    use reddb_wire::legacy::WireValue;
    use reddb_wire::redwire::{decode_bulk_ok_count_payload, MessageKind};

    let dir = tempfile::tempdir().unwrap();
    let nodes = boot_three_node_cluster(dir.path(), CommitPolicy::Quorum, 1).await;
    let run_sql = |sql: &str| {
        tokio::task::block_in_place(|| exec_sql(&nodes[0].runtime, sql))
            .unwrap_or_else(|error| panic!("{operation}: {error}"))
    };
    run_sql("CREATE TABLE statement_rows (id BIGINT PRIMARY KEY, v BIGINT) PARTITION BY HASH (id)");
    let deadline = Instant::now() + Duration::from_secs(10);
    while !nodes.iter().all(|node| {
        node.coordinator.catalog_snapshot().range_count() == 1
            && node
                .runtime
                .db()
                .collection_contract("statement_rows")
                .is_some()
    }) {
        assert!(Instant::now() < deadline, "range not ready");
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    let insert = |first: i64, count: i64| {
        let values = (first..first + count)
            .map(|id| format!("({id},7)"))
            .collect::<Vec<_>>()
            .join(",");
        run_sql(&format!(
            "INSERT INTO statement_rows (id,v) VALUES {values}"
        ));
    };
    let check_copies = |wanted: Option<i64>| {
        let expected: Vec<_> = wanted
            .into_iter()
            .flat_map(|value| (1..=count).map(move |id| (id, value)))
            .collect();
        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            let mut differences = Vec::new();
            for node in &nodes {
                // A checkpoint can replace the collection or page out its rows
                // while a copy is catching up. Read the current local view.
                let table = node
                    .runtime
                    .db()
                    .store()
                    .get_collection("statement_rows")
                    .unwrap();
                let mut actual = Vec::new();
                table
                    .try_scan_for_each(None, usize::MAX, |entity| {
                        let row = entity.data.as_row().expect("stored row");
                        actual.push((
                            val_as_i64(row.get_field("id")).unwrap(),
                            val_as_i64(row.get_field("v")).unwrap(),
                        ));
                        true
                    })
                    .expect("read local rows including paged data");
                actual.sort_unstable();
                if actual != expected {
                    let index = actual
                        .iter()
                        .zip(&expected)
                        .take_while(|(a, b)| a == b)
                        .count();
                    differences.push(format!(
                        "{}: {} rows, first difference at {index}: {:?} vs {:?}",
                        node.node_id,
                        actual.len(),
                        actual.get(index),
                        expected.get(index)
                    ));
                }
            }
            if differences.is_empty() {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "{operation}: expected {} rows with v={wanted:?}, {differences:?}",
                expected.len()
            );
            std::thread::sleep(Duration::from_millis(50));
        }
    };

    match operation {
        "insert" => insert(1, count),
        "update" | "delete" => {
            for start in (1..=count).step_by(1000) {
                insert(start, (count + 1 - start).min(1000));
            }
            tokio::task::block_in_place(|| check_copies(Some(7)));
            run_sql(if operation == "update" {
                "UPDATE statement_rows SET v = 9 WHERE v = 7"
            } else {
                "DELETE FROM statement_rows WHERE v = 7"
            });
        }
        "bulk" => {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let runtime = Arc::new(nodes[0].runtime.clone());
            let server = tokio::spawn(async move {
                let _ =
                    reddb_server::wire::redwire::start_redwire_listener_on(listener, runtime).await;
            });
            let mut stream = redwire_connect_anonymous(address).await;
            let rows: Vec<_> = (1..=count)
                .map(|id| vec![WireValue::I64(id), WireValue::I64(7)])
                .collect();
            let reply = b98_send_bulk(
                &mut stream,
                10,
                MessageKind::BulkInsertBinary,
                "statement_rows",
                &["id", "v"],
                &rows,
            )
            .await;
            server.abort();
            assert_eq!(
                reply.kind,
                MessageKind::BulkOk,
                "{}",
                String::from_utf8_lossy(&reply.payload)
            );
            assert_eq!(
                decode_bulk_ok_count_payload(&reply.payload).unwrap() as i64,
                count
            );
        }
        _ => unreachable!(),
    }
    let wanted = match operation {
        "delete" => None,
        "update" => Some(9),
        _ => Some(7),
    };
    tokio::task::block_in_place(|| check_copies(wanted));
    for node in nodes {
        node.kill();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn large_statement_insert_reaches_each_copy() {
    for count in [4095, 4096, 4097, 5000] {
        check_large_statement("insert", count).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn large_statement_update_reaches_each_copy() {
    check_large_statement("update", 5000).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn large_statement_delete_reaches_each_copy() {
    check_large_statement("delete", 5000).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn large_statement_bulk_reaches_each_copy() {
    check_large_statement("bulk", 5000).await;
}

/// Phase E Pillar 1: Cluster-aware zero-SQL-parse `BulkInsertBinary` and
/// `BulkInsertPrevalidated` partition rows by shard key across all 3 owners
/// (12 ranges), forward 1 binary batch per remote owner, write locally via
/// columnar bulk, and converge all RF=3 hot-mirrors under `QUORUM`.
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn cluster_bulk_insert_binary_multi_owner_quorum_converges_all_three_nodes() {
    let dir = tempfile::tempdir().expect("tempdir");
    let nodes = boot_three_node_cluster(dir.path(), CommitPolicy::Quorum, 12).await;

    let rt0 = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || {
        exec_sql(
            &rt0,
            "CREATE TABLE bulk_events (id BIGINT PRIMARY KEY, host TEXT, v BIGINT) PARTITION BY HASH (id)",
        )
        .expect("create bulk_events");
    })
    .await
    .expect("join create");

    let deadline = Instant::now() + Duration::from_secs(3);
    while Instant::now() < deadline {
        if nodes
            .iter()
            .all(|n| n.coordinator.catalog_snapshot().range_count() == 12)
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // Boot RedWire listener on node-1 and send mixed-owner BulkInsertBinary (120 rows)
    // plus BulkInsertPrevalidated (60 rows).
    let rw_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind redwire");
    let rw_addr = rw_listener.local_addr().expect("addr");
    let rw_rt = Arc::new(nodes[0].runtime.clone());
    let rw_task = tokio::spawn(async move {
        let _ = reddb_server::wire::redwire::start_redwire_listener_on(rw_listener, rw_rt).await;
    });

    {
        let mut stream = redwire_connect_anonymous(rw_addr).await;

        let rows1: Vec<Vec<reddb_wire::legacy::WireValue>> = (1..=120i64)
            .map(|id| {
                vec![
                    reddb_wire::legacy::WireValue::I64(id),
                    reddb_wire::legacy::WireValue::Text(format!("srv-{:02}", id % 12)),
                    reddb_wire::legacy::WireValue::I64(id * 7),
                ]
            })
            .collect();
        let payload1 = reddb_wire::redwire::encode_bulk_binary_payload(
            "bulk_events",
            &["id", "host", "v"],
            &rows1,
        )
        .expect("encode bulk1");
        let f1 = reddb_wire::redwire::build_request_frame(
            10,
            reddb_wire::redwire::MessageKind::BulkInsertBinary,
            payload1,
        )
        .expect("frame1");
        reddb_wire::redwire::write_frame_async(&mut stream, &f1)
            .await
            .expect("send bulk1");
        let r1 = reddb_wire::redwire::read_frame_async(&mut stream)
            .await
            .expect("reply1");
        assert_eq!(
            r1.kind,
            reddb_wire::redwire::MessageKind::BulkOk,
            "BulkInsertBinary failed: {:?}",
            String::from_utf8_lossy(&r1.payload)
        );
        assert_eq!(
            reddb_wire::redwire::decode_bulk_ok_count_payload(&r1.payload).expect("count1"),
            120
        );

        let rows2: Vec<Vec<reddb_wire::legacy::WireValue>> = (121..=180i64)
            .map(|id| {
                vec![
                    reddb_wire::legacy::WireValue::I64(id),
                    reddb_wire::legacy::WireValue::Text(format!("srv-{:02}", id % 12)),
                    reddb_wire::legacy::WireValue::I64(id * 7),
                ]
            })
            .collect();
        let payload2 = reddb_wire::redwire::encode_bulk_binary_payload(
            "bulk_events",
            &["id", "host", "v"],
            &rows2,
        )
        .expect("encode bulk2");
        let f2 = reddb_wire::redwire::build_request_frame(
            11,
            reddb_wire::redwire::MessageKind::BulkInsertPrevalidated,
            payload2,
        )
        .expect("frame2");
        reddb_wire::redwire::write_frame_async(&mut stream, &f2)
            .await
            .expect("send bulk2");
        let r2 = reddb_wire::redwire::read_frame_async(&mut stream)
            .await
            .expect("reply2");
        assert_eq!(
            r2.kind,
            reddb_wire::redwire::MessageKind::BulkOk,
            "BulkInsertPrevalidated failed: {:?}",
            String::from_utf8_lossy(&r2.payload)
        );
        assert_eq!(
            reddb_wire::redwire::decode_bulk_ok_count_payload(&r2.payload).expect("count2"),
            60
        );
    }
    rw_task.abort();

    // Every node must report exact COUNT(*) == 180 and point-read spot checks on all owners.
    for node in &nodes {
        let rt = node.runtime.clone();
        let node_id = node.node_id.clone();
        let node_id_inner = node_id.clone();
        let total = tokio::task::spawn_blocking(move || {
            let count = read_count_star(&rt, "bulk_events");
            for probe in [1i64, 42, 99, 120, 150, 180] {
                let res = exec_sql(
                    &rt,
                    &format!("SELECT v FROM bulk_events WHERE id = {probe}"),
                )
                .expect("point read after bulk");
                assert_eq!(
                    res.result.records.len(),
                    1,
                    "missing id={probe} on {node_id_inner}"
                );
                assert_eq!(val_as_i64(res.result.records[0].get("v")), Some(probe * 7));
            }
            count
        })
        .await
        .expect("join verify");
        assert_eq!(total, 180, "exact 180 rows expected on {node_id}");
    }

    for n in nodes {
        n.kill();
    }
}

/// Phase E Pillar 2: Live online elastic scale-out (3 -> 4 nodes) without
/// restarting nodes 1..3: `join_member` adds `node-4` to Supervisor quorum +
/// DDL sync, `rebalance_cluster_online` auto-splits widest range (`3 -> 4`
/// ranges), backfills data to `node-4`, commits atomic `epoch + 1` cutover,
/// preserves 100% of rows with zero duplicates, routes post-rebalance writes
/// to `node-4`, and emits `MOVED` from the deposed old owner.
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn live_scale_out_join_fourth_node_split_range_and_rebalance_zero_loss() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut nodes = boot_three_node_cluster(dir.path(), CommitPolicy::Quorum, 3).await;

    let rt0 = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || {
        exec_sql(
            &rt0,
            "CREATE TABLE scale_tbl (id BIGINT PRIMARY KEY, payload TEXT) PARTITION BY HASH (id)",
        )
        .expect("create scale_tbl");
    })
    .await
    .expect("join create");

    let deadline = Instant::now() + Duration::from_secs(3);
    while Instant::now() < deadline {
        if nodes
            .iter()
            .all(|n| n.coordinator.catalog_snapshot().range_count() == 3)
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // Write 90 rows spanning all 3 initial ranges under RF=3 QUORUM.
    let rt0 = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || {
        for k in 1..=90i64 {
            exec_sql(
                &rt0,
                &format!("INSERT INTO scale_tbl (id, payload) VALUES ({k}, 'v-{k}')"),
            )
            .expect("pre-scale insert");
        }
    })
    .await
    .expect("join pre-scale inserts");
    tokio::time::sleep(Duration::from_millis(80)).await;

    // Dynamically boot a 4th node (`node-4`) without restarting nodes 1..3!
    let (grpc4_l, grpc4_port) = bind_free_tcp();
    let (http4_l, http4_port) = bind_free_tcp();
    let grpc4_addr = format!("http://127.0.0.1:{grpc4_port}");
    let http4_addr = format!("http://127.0.0.1:{http4_port}");
    let peer4 = ClusterPeerInfo::data("node-4", grpc4_addr.clone(), http4_addr.clone(), "");

    let mut all_four_peers: Vec<ClusterPeerInfo> = nodes
        .iter()
        .map(|n| {
            ClusterPeerInfo::data(
                n.node_id.clone(),
                n.grpc_addr.clone(),
                format!("http://127.0.0.1:{}", n.http_port),
                "",
            )
        })
        .collect();
    all_four_peers.push(peer4.clone());
    let sup4_peers: Vec<_> = all_four_peers
        .iter()
        .map(ClusterPeerInfo::to_supervisor_peer)
        .collect();

    let db4_path = dir.path().join("node-4").join("data.rdb");
    std::fs::create_dir_all(db4_path.parent().unwrap()).expect("mkdir node-4");
    let rt4 = tokio::task::spawn_blocking(move || {
        RedDBRuntime::with_options(RedDBOptions::persistent(&db4_path))
    })
    .await
    .expect("join rt4")
    .expect("open rt4");
    let sup4_cfg = SupervisorConfig::from_failover_profile(
        "node-4",
        grpc4_addr.clone(),
        sup4_peers,
        FailoverProfile::AGGRESSIVE,
    )
    .with_mode(SupervisorMode::ShardedCluster)
    .with_timings(35, 240, 60, 1600, 1200);
    let sup4 = SupervisorNode::new_data(rt4.clone(), sup4_cfg);
    let cluster4_cfg = ClusterConfig::new(
        "e2e-cluster",
        "node-4",
        grpc4_addr.clone(),
        http4_addr.clone(),
        "",
        all_four_peers,
    )
    .with_replication_factor(3)
    .with_ranges_per_collection(3)
    .with_default_commit_policy(CommitPolicy::Quorum)
    .with_failover_unreachable_ms(320);
    let coord4 = LiveClusterCoordinator::new(cluster4_cfg, Arc::clone(&sup4));
    coord4
        .attach_runtime(rt4.clone(), tokio::runtime::Handle::current())
        .unwrap();

    let auth4 = Arc::new(AuthStore::new(AuthConfig {
        require_auth: false,
        ..AuthConfig::default()
    }));
    let grpc4_srv = RedDBGrpcServer::with_options(
        rt4.clone(),
        GrpcServerOptions {
            bind_addr: format!("127.0.0.1:{grpc4_port}"),
            tls: None,
        },
        auth4,
    )
    .with_supervisor(Arc::clone(&sup4));
    let grpc4_task = tokio::spawn(async move {
        let _ = grpc4_srv.serve_on(grpc4_l).await;
    });
    let http4_srv = RedDBServer::with_options(
        rt4.clone(),
        ServerOptions {
            bind_addr: format!("127.0.0.1:{http4_port}"),
            ..ServerOptions::default()
        },
    );
    let http4_thread = http4_srv.serve_in_background_on(http4_l);
    nodes.push(LiveClusterNode {
        node_id: "node-4".into(),
        grpc_addr: grpc4_addr,
        http_port: http4_port,
        runtime: rt4,
        supervisor: sup4,
        coordinator: coord4,
        grpc_task: grpc4_task,
        _http_thread: http4_thread,
    });

    // 1. Live online JOIN via leader (`node-1`): adds node-4 to Supervisor quorum + pushes DDL!
    let topo = nodes[0]
        .coordinator
        .join_member(peer4)
        .await
        .expect("live join_member node-4");
    assert_eq!(topo.peers.len(), 4, "topology must include all 4 peers");

    // 2. Live online REBALANCE: auto-splits 3 -> 4 ranges, backfills rows to node-4,
    //    and commits atomic `epoch + 1` ownership cutover!
    let moved = nodes[0]
        .coordinator
        .rebalance_cluster_online(Some("scale_tbl"))
        .await
        .expect("rebalance_cluster_online");
    assert!(
        !moved.is_empty(),
        "rebalance must transfer at least one range to newly joined node-4"
    );
    assert!(
        moved.iter().any(|r| r.owner_id == "node-4"),
        "node-4 must become owner of a rebalanced range: {moved:?}"
    );

    // Wait for all 4 nodes to converge on the 4-range topology via heartbeats.
    let sync_deadline = Instant::now() + Duration::from_secs(4);
    while Instant::now() < sync_deadline {
        if nodes.iter().all(|n| {
            let snap = n.coordinator.catalog_snapshot();
            snap.range_count() == 4 && snap.entries().any(|r| r.owner().as_str() == "CN=node-4")
        }) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    for n in &nodes {
        let snap = n.coordinator.catalog_snapshot();
        assert_eq!(
            snap.range_count(),
            4,
            "{} must observe 4 ranges after auto-split + rebalance",
            n.node_id
        );
        assert!(
            snap.entries().any(|r| r.owner().as_str() == "CN=node-4"),
            "{} must observe node-4 owning a range",
            n.node_id
        );
    }

    // 3. ZERO DATA LOSS + ZERO DUPLICATES: all 4 nodes see exact 90 rows and every row reads cleanly!
    for node in &nodes {
        let rt = node.runtime.clone();
        let node_id = node.node_id.clone();
        let count = tokio::task::spawn_blocking(move || read_count_star(&rt, "scale_tbl"))
            .await
            .expect("join count");
        assert_eq!(
            count, 90,
            "{node_id} must report exact 90 rows post-rebalance"
        );
    }
    let rt4 = nodes[3].runtime.clone();
    tokio::task::spawn_blocking(move || {
        for k in 1..=90i64 {
            let res = exec_sql(
                &rt4,
                &format!("SELECT payload FROM scale_tbl WHERE id = {k}"),
            )
            .expect("read via node-4");
            assert_eq!(
                res.result.records.len(),
                1,
                "missing id={k} after rebalance"
            );
            assert_eq!(
                res.result.records[0].get("payload"),
                Some(&Value::text(format!("v-{k}")))
            );
        }
    })
    .await
    .expect("join read-all via node-4");

    // 4. Post-rebalance writes to keys now owned by `node-4` succeed & replicate to mirrors!
    let keys_n4 = keys_owned_by(&nodes[3].coordinator, "scale_tbl", "node-4", 10_000, 10);
    let rt0 = nodes[0].runtime.clone();
    let keys_write = keys_n4.clone();
    tokio::task::spawn_blocking(move || {
        for k in keys_write {
            exec_sql(
                &rt0,
                &format!("INSERT INTO scale_tbl (id, payload) VALUES ({k}, 'post-{k}')"),
            )
            .expect("post-rebalance write routed to node-4");
        }
    })
    .await
    .expect("join post-rebalance writes");

    let rt4 = nodes[3].runtime.clone();
    let post_count = tokio::task::spawn_blocking(move || read_count_star(&rt4, "scale_tbl"))
        .await
        .expect("join post count");
    assert_eq!(
        post_count, 100,
        "exact 100 rows after 10 post-rebalance writes"
    );

    // 5. Redirect check: node-1 in redirect_only MUST emit MOVED pointing directly to node-4!
    nodes[0]
        .coordinator
        .set_routing_policy(RoutingPolicy::redirect_only());
    let probe_n4 = keys_n4[0];
    let (status, _hdrs, body) = http_request(
        nodes[0].http_port,
        "POST",
        "/query",
        Some(&format!(
            r#"{{"query":"SELECT * FROM scale_tbl WHERE id = {probe_n4}"}}"#
        )),
    );
    assert_eq!(
        status, 421,
        "expected HTTP 421 MOVED to node-4, got {status}: {body}"
    );
    let moved_json: serde_json::Value = serde_json::from_str(&body).expect("moved json");
    assert_eq!(
        moved_json["moved"]["owner_addr"],
        format!("http://127.0.0.1:{http4_port}")
    );

    for n in nodes {
        n.kill();
    }
}

/// Phase E Pillar 3: Distributed 2D Space x Time Hypertables & TimeSeries!
/// Verifies:
/// 1. `CREATE HYPERTABLE metrics TIME_COLUMN ts CHUNK_INTERVAL '1h' PARTITION BY HASH (host)`
///    replicates schema + `HypertableSpec` + 6 RF=3 ranges across all 3 nodes.
/// 2. Concurrent multi-writer writes at live timestamps across 3 hourly chunks
///    via BOTH SQL `INSERT` and RedWire `BulkInsertBinary` keep `HypertableRegistry`
///    chunk metadata synchronized across all 3 nodes (owners + hot-mirrors).
/// 3. Filtered time-window `SELECT COUNT(*) FROM metrics WHERE ts >= h1 AND ts < h2`
///    uses local chunk pruning with ZERO RF=3 mirror double-counting.
/// 4. Local RDCC columnar chunk sealing (`seal_hypertable_chunks`) preserves exact
///    query results.
/// 5. Cluster-wide `SELECT HYPERTABLE_DROP_CHUNKS_BEFORE('metrics', h1)` drops
///    expired chunks across all 3 nodes.
/// 6. Time-bucketed hypertable (`CREATE HYPERTABLE bucket_metrics ...`) routes
///    single-chunk windows in 1 hop.
/// 7. Hard-killing `node-2` auto-fails over ranges while preserving 100% of
///    telemetry rows and chunk metadata!
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn distributed_2d_hypertable_and_timeseries_multi_writer_chunk_pruning_sealing_and_failover()
{
    let dir = tempfile::tempdir().expect("tempdir");
    let mut nodes = boot_three_node_cluster(dir.path(), CommitPolicy::Quorum, 6).await;

    const HOUR_NS: i64 = 3_600_000_000_000;
    let h0 = 1_700_000_000_000_000_000i64 - (1_700_000_000_000_000_000i64 % HOUR_NS);
    let h1 = h0 + HOUR_NS;
    let h2 = h0 + 2 * HOUR_NS;
    let h3 = h0 + 3 * HOUR_NS;

    let rt0 = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || {
        exec_sql(
            &rt0,
            "CREATE HYPERTABLE metrics TIME_COLUMN ts CHUNK_INTERVAL '1h' PARTITION BY HASH (host)",
        )
        .expect("create 2d hypertable metrics");
        exec_sql(
            &rt0,
            "CREATE HYPERTABLE bucket_metrics TIME_COLUMN ts CHUNK_INTERVAL '1h'",
        )
        .expect("create time-bucketed hypertable");
        exec_sql(&rt0, "CREATE TIMESERIES cpu_series").expect("create timeseries");
    })
    .await
    .expect("join create hypertables");

    let deadline = Instant::now() + Duration::from_secs(3);
    while Instant::now() < deadline {
        if nodes.iter().all(|n| {
            n.coordinator.shard_column_for("metrics") == "host"
                && n.coordinator.time_bucket_ns_for("bucket_metrics") == Some(HOUR_NS as u64)
                && n.runtime.db().hypertables().get("metrics").is_some()
        }) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    for n in &nodes {
        assert_eq!(n.coordinator.shard_column_for("metrics"), "host");
        assert!(
            n.runtime.db().hypertables().get("metrics").is_some(),
            "{} must register HypertableSpec for metrics",
            n.node_id
        );
    }

    // Ingest 36 points in Hour 0 via SQL across all 3 nodes concurrently (12 hosts x 3 pts)
    // and 72 points across Hours 1 & 2 via RedWire BulkInsertBinary!
    let mut sql_writers = Vec::new();
    for node_idx in 0..3 {
        let rt = nodes[node_idx].runtime.clone();
        sql_writers.push(tokio::task::spawn_blocking(move || {
            for h_idx in (node_idx * 4)..((node_idx + 1) * 4) {
                let host = format!("srv-{h_idx:02}");
                for sample in 0..3i64 {
                    let ts = h0 + (sample + 1) * 60_000_000_000;
                    exec_sql(
                        &rt,
                        &format!(
                            "INSERT INTO metrics (host, ts, cpu) VALUES ('{host}', {ts}, {})",
                            20 + h_idx as i64 + sample
                        ),
                    )
                    .expect("sql hypertable insert");
                }
            }
        }));
    }
    for w in sql_writers {
        w.await.expect("join sql writers");
    }

    // BulkInsertBinary 36 points in Hour 1 + 36 points in Hour 2 across all 12 hosts!
    let rw_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind rw");
    let rw_addr = rw_listener.local_addr().expect("rw addr");
    let rw_rt = Arc::new(nodes[1].runtime.clone());
    let rw_task = tokio::spawn(async move {
        let _ = reddb_server::wire::redwire::start_redwire_listener_on(rw_listener, rw_rt).await;
    });
    {
        let mut stream = redwire_connect_anonymous(rw_addr).await;
        let mut bulk_rows = Vec::with_capacity(72);
        for hour_base in [h1, h2] {
            for h_idx in 0..12usize {
                let host = format!("srv-{h_idx:02}");
                for sample in 0..3i64 {
                    let ts = hour_base + (sample + 1) * 60_000_000_000;
                    bulk_rows.push(vec![
                        reddb_wire::legacy::WireValue::Text(host.clone()),
                        reddb_wire::legacy::WireValue::I64(ts),
                        reddb_wire::legacy::WireValue::I64(50 + h_idx as i64 + sample),
                    ]);
                }
            }
        }
        let payload = reddb_wire::redwire::encode_bulk_binary_payload(
            "metrics",
            &["host", "ts", "cpu"],
            &bulk_rows,
        )
        .expect("encode ht bulk");
        let frame = reddb_wire::redwire::build_request_frame(
            7,
            reddb_wire::redwire::MessageKind::BulkInsertBinary,
            payload,
        )
        .expect("ht bulk frame");
        reddb_wire::redwire::write_frame_async(&mut stream, &frame)
            .await
            .expect("send ht bulk");
        let reply = reddb_wire::redwire::read_frame_async(&mut stream)
            .await
            .expect("read ht bulk reply");
        assert_eq!(reply.kind, reddb_wire::redwire::MessageKind::BulkOk);
        assert_eq!(
            reddb_wire::redwire::decode_bulk_ok_count_payload(&reply.payload).unwrap(),
            72
        );
    }
    rw_task.abort();
    tokio::time::sleep(Duration::from_millis(80)).await;

    // 1. All 3 nodes must have 3 synchronized chunks (`h0`, `h1`, `h2`) on `metrics`!
    for n in &nodes {
        let chunks = n.runtime.db().hypertables().show_chunks("metrics");
        assert_eq!(
            chunks.len(),
            3,
            "{} must have all 3 hypertable chunks registered (owners + mirrors), got {:?}",
            n.node_id,
            chunks
        );
    }

    // 2. Exact total COUNT(*) == 108 AND exact filtered time-window COUNT(*) == 36
    //    (with local chunk pruning and ZERO RF=3 mirror duplication)!
    for n in &nodes {
        let rt = n.runtime.clone();
        let nid = n.node_id.clone();
        tokio::task::spawn_blocking(move || {
            assert_eq!(read_count_star(&rt, "metrics"), 108, "total on {nid}");

            let h1_res = exec_sql(
                &rt,
                &format!("SELECT COUNT(*) FROM metrics WHERE ts >= {h1} AND ts < {h2}"),
            )
            .expect("time-window count");
            let h1_cnt = h1_res
                .result
                .records
                .first()
                .and_then(|r| r.iter_fields().next().and_then(|(_, v)| val_as_i64(Some(v))))
                .unwrap_or(-1);
            assert_eq!(
                h1_cnt, 36,
                "filtered time-window COUNT(*) on {nid} must equal exact 36 (zero mirror double-counting)"
            );

            // 1-hop host + time-window point query!
            let host_res = exec_sql(
                &rt,
                &format!(
                    "SELECT host, ts, cpu FROM metrics WHERE host = 'srv-05' AND ts >= {h1} AND ts < {h2}"
                ),
            )
            .expect("1-hop host+time query");
            assert_eq!(
                host_res.result.records.len(),
                3,
                "1-hop host+time window on {nid} must return exact 3 rows"
            );
        })
        .await
        .expect("join ht queries");
    }

    // 3. Seal RDCC columnar chunks on all 3 nodes and re-verify exact query results!
    for n in &nodes {
        let rt = n.runtime.clone();
        tokio::task::spawn_blocking(move || {
            let _ = rt.seal_hypertable_chunks("metrics").expect("seal chunks");
        })
        .await
        .expect("join seal");
    }
    let rt0 = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || {
        let h1_res = exec_sql(
            &rt0,
            &format!("SELECT COUNT(*) FROM metrics WHERE ts >= {h1} AND ts < {h2}"),
        )
        .expect("post-seal time-window count");
        let h1_cnt = h1_res
            .result
            .records
            .first()
            .and_then(|r| {
                r.iter_fields()
                    .next()
                    .and_then(|(_, v)| val_as_i64(Some(v)))
            })
            .unwrap_or(-1);
        assert_eq!(
            h1_cnt, 36,
            "exact 36 rows after RDCC columnar chunk sealing"
        );
    })
    .await
    .expect("join post-seal check");

    // 4. Time-bucketed hypertable (`bucket_metrics`) single-chunk write & 1-hop read!
    let rt0 = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || {
        for i in 0..6i64 {
            let ts = h2 + (i + 1) * 10_000_000_000;
            exec_sql(
                &rt0,
                &format!("INSERT INTO bucket_metrics (ts, val) VALUES ({ts}, {i})"),
            )
            .expect("bucket insert");
        }
        let one_hop = exec_sql(
            &rt0,
            &format!("SELECT ts, val FROM bucket_metrics WHERE ts >= {h2} AND ts < {h3}"),
        )
        .expect("single-chunk 1-hop read");
        assert_eq!(one_hop.result.records.len(), 6);
    })
    .await
    .expect("join bucket_metrics");

    // 5. Cluster-wide `HYPERTABLE_DROP_CHUNKS_BEFORE('metrics', h1)` drops Hour 0 on ALL 3 nodes!
    let rt0 = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || {
        exec_sql(
            &rt0,
            &format!("SELECT HYPERTABLE_DROP_CHUNKS_BEFORE('metrics', {h1})"),
        )
        .expect("cluster drop_chunks_before");
    })
    .await
    .expect("join drop_chunks");
    for n in &nodes {
        let remaining = n.runtime.db().hypertables().show_chunks("metrics");
        assert_eq!(
            remaining.len(),
            2,
            "{} must have dropped Hour 0 chunk leaving 2 chunks, got {:?}",
            n.node_id,
            remaining
        );
    }

    // 6. Hard-kill `node-2` -> automatic hot-mirror failover preserves 100% of telemetry & chunks!
    let dead_n2 = nodes.remove(1);
    dead_n2.kill();

    let failover_deadline = Instant::now() + Duration::from_secs(6);
    while Instant::now() < failover_deadline {
        let cat = nodes[0].coordinator.catalog_snapshot();
        let coll_id = CollectionId::new("metrics").unwrap();
        if cat
            .ranges_for(&coll_id)
            .all(|r| r.owner().as_str() != "CN=node-2")
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let rt0 = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || {
        let h2_res = exec_sql(
            &rt0,
            &format!("SELECT COUNT(*) FROM metrics WHERE ts >= {h2} AND ts < {h3}"),
        )
        .expect("post-failover time-window count");
        let h2_cnt = h2_res
            .result
            .records
            .first()
            .and_then(|r| {
                r.iter_fields()
                    .next()
                    .and_then(|(_, v)| val_as_i64(Some(v)))
            })
            .unwrap_or(-1);
        assert_eq!(
            h2_cnt, 36,
            "exact 36 Hour-2 telemetry points after node-2 crash"
        );
    })
    .await
    .expect("join post-failover ht check");

    for n in nodes {
        n.kill();
    }
}

/// Phase F Pillar 3: Distributed two-phase partial-state metrics aggregations
/// (`COUNT`, `SUM`, `AVG`, `MIN`, `MAX`, `GROUP BY`, `ORDER BY`, `LIMIT`,
/// `OFFSET`) over a 2D Space×Time Hypertable with RF=3 hot-mirrors.
/// Proves zero mirror double-counting and exact weighted `AVG = SUM(sums)/SUM(counts)`
/// (not naive average-of-averages!) across hosts with skewed point counts.
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn distributed_metrics_aggregations_sum_avg_min_max_group_by_and_order_limit() {
    let dir = tempfile::tempdir().expect("tempdir");
    let nodes = boot_three_node_cluster(dir.path(), CommitPolicy::Quorum, 6).await;

    const HOUR_NS: i64 = 3_600_000_000_000;
    let h0: i64 = 1_700_000_000_000_000_000 - (1_700_000_000_000_000_000 % HOUR_NS);
    let h1: i64 = h0 + HOUR_NS;
    let h2: i64 = h1 + HOUR_NS;
    let h3: i64 = h2 + HOUR_NS;

    let rt0 = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || {
        exec_sql(
            &rt0,
            "CREATE HYPERTABLE customer_metrics TIME_COLUMN ts CHUNK_INTERVAL '1h' PARTITION BY HASH (db_id)",
        )
        .expect("create 2D customer_metrics hypertable");
    })
    .await
    .expect("join create");

    let deadline = Instant::now() + Duration::from_secs(3);
    while Instant::now() < deadline {
        if nodes
            .iter()
            .all(|n| n.coordinator.catalog_snapshot().range_count() >= 6)
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // Insert 10 customer databases with skewed point counts (db-0 has 1 pt/hr,
    // db-9 has 10 pts/hr => total = 55 pts/hr × 3 hours = 165 pts!) so any
    // naive average-of-averages or mirror double-count fails immediately.
    let mut expected_h1_cnt = 0i64;
    let mut expected_h1_reqs = 0i64;
    let mut expected_h1_cpu_sum = 0.0f64;
    let mut expected_h1_cpu_min = f64::INFINITY;
    let mut expected_h1_cpu_max = f64::NEG_INFINITY;

    let mut per_db: std::collections::BTreeMap<String, (i64, i64, f64, f64, f64)> =
        std::collections::BTreeMap::new();

    for hour_idx in 0..3i64 {
        let base_ts = h0 + hour_idx * 3_600_000_000_000;
        let mut rows = Vec::new();
        for db_idx in 0..10i64 {
            let db_id = format!("db-{db_idx:02}");
            let pts_for_db = db_idx + 1;
            for p in 0..pts_for_db {
                let ts = base_ts + (db_idx * 100 + p + 1) * 1_000_000_000;
                let cpu = 10.0 + (db_idx as f64) * 7.5 + (hour_idx as f64) * 2.0 + (p as f64) * 0.5;
                let reqs = (db_idx + 1) * 100 + hour_idx * 10 + p;
                rows.push((ts, db_id.clone(), cpu, reqs));
                if hour_idx == 1 {
                    expected_h1_cnt += 1;
                    expected_h1_reqs += reqs;
                    expected_h1_cpu_sum += cpu;
                    expected_h1_cpu_min = expected_h1_cpu_min.min(cpu);
                    expected_h1_cpu_max = expected_h1_cpu_max.max(cpu);
                }
                let e = per_db.entry(db_id.clone()).or_insert((
                    0,
                    0,
                    0.0,
                    f64::INFINITY,
                    f64::NEG_INFINITY,
                ));
                e.0 += 1;
                e.1 += reqs;
                e.2 += cpu;
                e.3 = e.3.min(cpu);
                e.4 = e.4.max(cpu);
            }
        }
        let rt_target = nodes[(hour_idx as usize) % 3].runtime.clone();
        tokio::task::spawn_blocking(move || {
            for (ts, db_id, cpu, reqs) in rows {
                exec_sql(
                    &rt_target,
                    &format!(
                        "INSERT INTO customer_metrics (ts, db_id, cpu, reqs) VALUES ({ts}, '{db_id}', {cpu:.4}, {reqs})"
                    ),
                )
                .expect("insert metric");
            }
        })
        .await
        .expect("join hour insert");
    }
    tokio::time::sleep(Duration::from_millis(80)).await;

    let expected_h1_avg = expected_h1_cpu_sum / (expected_h1_cnt as f64);

    // Verify from EVERY cluster node (any-node scatter-gather + partial merge).
    for n in &nodes {
        let rt = n.runtime.clone();
        let nid = n.node_id.clone();
        let per_db_clone = per_db.clone();
        tokio::task::spawn_blocking(move || {
            // 1. Global time-window multi-aggregate (with hypertable chunk pruning!).
            let global = exec_sql(
                &rt,
                &format!(
                    "SELECT COUNT(*) AS cnt, SUM(reqs) AS total_reqs, AVG(cpu) AS mean_cpu, \
                     MIN(cpu) AS min_cpu, MAX(cpu) AS max_cpu \
                     FROM customer_metrics WHERE ts >= {h1} AND ts < {h2}"
                ),
            )
            .expect("global multi-agg");
            assert_eq!(
                global.result.records.len(),
                1,
                "single global agg row on {nid}"
            );
            let r = &global.result.records[0];
            assert_eq!(
                val_as_i64(r.get("cnt")),
                Some(expected_h1_cnt),
                "cnt on {nid}"
            );
            assert_eq!(
                val_as_i64(r.get("total_reqs")),
                Some(expected_h1_reqs),
                "total_reqs on {nid}"
            );
            let mean_cpu = match r.get("mean_cpu") {
                Some(Value::Float(f)) => *f,
                other => panic!("expected Float mean_cpu on {nid}, got {other:?}"),
            };
            assert!(
                (mean_cpu - expected_h1_avg).abs() < 1e-6,
                "mean_cpu mismatch on {nid}: got {mean_cpu}, expected {expected_h1_avg}"
            );
            let min_cpu = match r.get("min_cpu") {
                Some(Value::Float(f)) => *f,
                other => panic!("expected Float min_cpu on {nid}, got {other:?}"),
            };
            let max_cpu = match r.get("max_cpu") {
                Some(Value::Float(f)) => *f,
                other => panic!("expected Float max_cpu on {nid}, got {other:?}"),
            };
            assert!((min_cpu - expected_h1_cpu_min).abs() < 1e-6);
            assert!((max_cpu - expected_h1_cpu_max).abs() < 1e-6);

            // 2. Grouped dashboard query: GROUP BY db_id ORDER BY avg_cpu DESC LIMIT 4 OFFSET 1.
            let grouped = exec_sql(
                &rt,
                "SELECT db_id, COUNT(*) AS pts, SUM(reqs) AS total_reqs, \
                 AVG(cpu) AS avg_cpu, MIN(cpu) AS min_cpu, MAX(cpu) AS max_cpu \
                 FROM customer_metrics GROUP BY db_id ORDER BY avg_cpu DESC LIMIT 4 OFFSET 1",
            )
            .expect("grouped metrics agg");
            assert_eq!(
                grouped.result.records.len(),
                4,
                "top-4 after offset 1 on {nid}"
            );

            let mut expected_ranked: Vec<(String, i64, i64, f64, f64, f64)> = per_db_clone
                .iter()
                .map(|(k, &(cnt, reqs, sum, mn, mx))| {
                    (k.clone(), cnt, reqs, sum / (cnt as f64), mn, mx)
                })
                .collect();
            expected_ranked.sort_by(|a, b| b.3.total_cmp(&a.3));
            let expected_slice = &expected_ranked[1..5];

            for (idx, exp) in expected_slice.iter().enumerate() {
                let row = &grouped.result.records[idx];
                let got_db: &str = match row.get("db_id") {
                    Some(Value::Text(s)) => s.as_ref(),
                    other => panic!("expected Text db_id, got {other:?}"),
                };
                assert_eq!(got_db, exp.0.as_str(), "rank {idx} db_id on {nid}");
                assert_eq!(val_as_i64(row.get("pts")), Some(exp.1));
                assert_eq!(val_as_i64(row.get("total_reqs")), Some(exp.2));
                let got_avg = match row.get("avg_cpu") {
                    Some(Value::Float(f)) => *f,
                    other => panic!("expected Float avg_cpu, got {other:?}"),
                };
                assert!(
                    (got_avg - exp.3).abs() < 1e-6,
                    "db {} avg mismatch: got {}, expected {}",
                    exp.0,
                    got_avg,
                    exp.3
                );
            }

            // 3. Empty window returns standard SQL 1-row ungrouped result (cnt=0, avg=NULL).
            let empty_res = exec_sql(
                &rt,
                &format!(
                    "SELECT COUNT(*) AS cnt, AVG(cpu) AS mean_cpu, SUM(reqs) AS total_reqs \
                     FROM customer_metrics WHERE ts >= {}",
                    h3 + 36_000_000_000_000
                ),
            )
            .expect("empty window agg");
            assert_eq!(empty_res.result.records.len(), 1);
            assert_eq!(val_as_i64(empty_res.result.records[0].get("cnt")), Some(0));
            assert_eq!(
                empty_res.result.records[0].get("mean_cpu"),
                Some(&Value::Null)
            );
            assert_eq!(
                empty_res.result.records[0].get("total_reqs"),
                Some(&Value::Null)
            );
        })
        .await
        .expect("join agg check");
    }

    for n in nodes {
        n.kill();
    }
}

/// Phase F Pillar 2A: One-call automatic elastic scale-out (`join_member_with_options(..., true)`),
/// automatic eviction of unowned range rows when a node leaves a range's replica set,
/// and 4-node node-kill chaos -> automatic under-replicated RF=3 self-healing onto
/// the surviving 3 nodes with zero human intervention!
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn auto_rebalance_on_join_eviction_and_four_node_rf3_self_healing() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut nodes = boot_three_node_cluster(dir.path(), CommitPolicy::Quorum, 6).await;

    let rt0 = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || {
        exec_sql(
            &rt0,
            "CREATE TABLE telemetry (id BIGINT PRIMARY KEY, val TEXT) PARTITION BY HASH (id)",
        )
        .expect("create telemetry");
    })
    .await
    .expect("join create");

    let deadline = Instant::now() + Duration::from_secs(3);
    while Instant::now() < deadline {
        if nodes
            .iter()
            .all(|n| n.coordinator.catalog_snapshot().range_count() == 6)
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let rt0 = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || {
        for k in 1..=96i64 {
            exec_sql(
                &rt0,
                &format!("INSERT INTO telemetry (id, val) VALUES ({k}, 'row-{k}')"),
            )
            .expect("insert telemetry");
        }
    })
    .await
    .expect("join inserts");
    tokio::time::sleep(Duration::from_millis(120)).await;

    // Boot a fresh 4th node (`node-4`) and join with `auto_rebalance = true` (ONE call!).
    let (grpc4_l, grpc4_port) = bind_free_tcp();
    let (http4_l, http4_port) = bind_free_tcp();
    let grpc4_addr = format!("http://127.0.0.1:{grpc4_port}");
    let http4_addr = format!("http://127.0.0.1:{http4_port}");
    let peer4 = ClusterPeerInfo::data("node-4", grpc4_addr.clone(), http4_addr.clone(), "");

    let mut all_four_peers: Vec<ClusterPeerInfo> = nodes
        .iter()
        .map(|n| {
            ClusterPeerInfo::data(
                n.node_id.clone(),
                n.grpc_addr.clone(),
                format!("http://127.0.0.1:{}", n.http_port),
                "",
            )
        })
        .collect();
    all_four_peers.push(peer4.clone());
    let sup4_peers: Vec<_> = all_four_peers
        .iter()
        .map(ClusterPeerInfo::to_supervisor_peer)
        .collect();

    let db4_path = dir.path().join("node-4").join("data.rdb");
    std::fs::create_dir_all(db4_path.parent().unwrap()).expect("mkdir node-4");
    let rt4 = tokio::task::spawn_blocking(move || {
        RedDBRuntime::with_options(RedDBOptions::persistent(&db4_path))
    })
    .await
    .expect("join rt4")
    .expect("open rt4");
    let sup4_cfg = SupervisorConfig::from_failover_profile(
        "node-4",
        grpc4_addr.clone(),
        sup4_peers,
        FailoverProfile::AGGRESSIVE,
    )
    .with_mode(SupervisorMode::ShardedCluster)
    .with_timings(40, 360, 80, 2000, 1400);
    let sup4 = SupervisorNode::new_data(rt4.clone(), sup4_cfg);
    let cluster4_cfg = ClusterConfig::new(
        "e2e-cluster",
        "node-4",
        grpc4_addr.clone(),
        http4_addr.clone(),
        "",
        all_four_peers,
    )
    .with_replication_factor(3)
    .with_ranges_per_collection(6)
    .with_default_commit_policy(CommitPolicy::Quorum)
    .with_failover_unreachable_ms(650);
    let coord4 = LiveClusterCoordinator::new(cluster4_cfg, Arc::clone(&sup4));
    coord4
        .attach_runtime(rt4.clone(), tokio::runtime::Handle::current())
        .unwrap();

    let auth4 = Arc::new(AuthStore::new(AuthConfig {
        require_auth: false,
        ..AuthConfig::default()
    }));
    let grpc4_srv = RedDBGrpcServer::with_options(
        rt4.clone(),
        GrpcServerOptions {
            bind_addr: format!("127.0.0.1:{grpc4_port}"),
            tls: None,
        },
        auth4,
    )
    .with_supervisor(Arc::clone(&sup4));
    let grpc4_task = tokio::spawn(async move {
        let _ = grpc4_srv.serve_on(grpc4_l).await;
    });
    let http4_srv = RedDBServer::with_options(
        rt4.clone(),
        ServerOptions {
            bind_addr: format!("127.0.0.1:{http4_port}"),
            ..ServerOptions::default()
        },
    );
    let http4_thread = http4_srv.serve_in_background_on(http4_l);
    nodes.push(LiveClusterNode {
        node_id: "node-4".to_string(),
        grpc_addr: grpc4_addr,
        http_port: http4_port,
        runtime: rt4,
        supervisor: sup4,
        coordinator: coord4,
        grpc_task: grpc4_task,
        _http_thread: http4_thread,
    });

    // ONE call joins `node-4` AND automatically rebalances ranges across all 4 nodes!
    let topo = nodes[0]
        .coordinator
        .join_member_with_options(peer4, true)
        .await
        .expect("auto-rebalance join_member_with_options");
    assert!(
        topo.ranges.iter().any(|r| r.owner_id == "node-4"),
        "node-4 must automatically own live ranges immediately after join"
    );
    // Six RF=3 ranges give 18 physical copies. Moving just a primary
    // leaves the fourth node with only one of them.
    let mut copies = Vec::new();
    for node in &nodes {
        let count = topo
            .ranges
            .iter()
            .filter(|r| r.owner_id == node.node_id || r.hot_mirror_replicas.contains(&node.node_id))
            .count();
        copies.push(count);
    }
    copies.sort_unstable();
    assert_eq!(copies, [4, 4, 5, 5]);
    assert!(nodes[0]
        .coordinator
        .rebalance_cluster_online(None)
        .await
        .expect("repeat rebalance")
        .is_empty());

    // Wait for heartbeats to propagate UpdateRange to all 4 nodes (triggering eviction!).
    let evict_deadline = Instant::now() + Duration::from_secs(4);
    let mut total_evicted = 0u64;
    let mut physical_rows = 0;
    while Instant::now() < evict_deadline {
        for n in &nodes {
            n.coordinator.sync_from_supervisor_log();
        }
        total_evicted = nodes
            .iter()
            .map(|n| n.coordinator.evicted_range_rows_total())
            .sum();
        physical_rows = 0;
        for node in &nodes {
            let db = node.runtime.db();
            let table = db.store().get_collection("telemetry").expect("telemetry");
            table.scan_for_each(None, |_| {
                physical_rows += 1;
                true
            });
        }
        if total_evicted > 0 && physical_rows == 96 * 3 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
    assert_eq!(physical_rows, 96 * 3, "physical row count after eviction");
    assert!(
        total_evicted > 0,
        "nodes leaving a range's replica set after 3->4 rebalance must automatically evict unowned rows"
    );

    // Verify all 96 rows remain 100% readable across all 4 nodes!
    for n in &nodes {
        let rt = n.runtime.clone();
        let nid = n.node_id.clone();
        let cnt = tokio::task::spawn_blocking(move || read_count_star(&rt, "telemetry"))
            .await
            .expect("join count");
        assert_eq!(
            cnt, 96,
            "exact 96 rows on {nid} after auto-rebalance + eviction"
        );
    }

    // Node-kill chaos test: hard-kill `node-2` in the 4-node cluster!
    // Expect automatic failover AND automatic under-replicated RF=3 self-healing
    // onto the 3 surviving healthy nodes {node-1, node-3, node-4}!
    let dead_n2 = nodes.remove(1);
    dead_n2.kill();

    let heal_deadline = Instant::now() + Duration::from_secs(18);
    let mut all_rf3_restored = false;
    while Instant::now() < heal_deadline {
        let topo = nodes[0].coordinator.build_topology_reply("telemetry");
        all_rf3_restored = !topo.ranges.is_empty()
            && topo.ranges.iter().all(|r| {
                r.owner_id != "node-2"
                    && r.hot_mirror_replicas.len() == 2
                    && !r.hot_mirror_replicas.iter().any(|m| m == "node-2")
            });
        if all_rf3_restored {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        all_rf3_restored,
        "after killing node-2 in a 4-node cluster, self-healing must restore full RF=3 on {{node-1, node-3, node-4}}; topology={:?}",
        nodes[0].coordinator.build_topology_reply("telemetry").ranges
    );
    let total_healed: u64 = nodes
        .iter()
        .map(|n| n.coordinator.healed_ranges_total())
        .sum();
    assert!(
        total_healed > 0,
        "healed_ranges_total must reflect automatic under-replicated RF=3 repairs"
    );

    // Write 24 MORE rows under RF=3 QUORUM on the healed 3-node survivor set!
    let rt0 = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || {
        for k in 97..=120i64 {
            exec_sql(
                &rt0,
                &format!("INSERT INTO telemetry (id, val) VALUES ({k}, 'post-heal-{k}')"),
            )
            .expect("post-heal insert");
        }
    })
    .await
    .expect("join post-heal inserts");
    tokio::time::sleep(Duration::from_millis(80)).await;

    for n in &nodes {
        let rt = n.runtime.clone();
        let nid = n.node_id.clone();
        let cnt = tokio::task::spawn_blocking(move || read_count_star(&rt, "telemetry"))
            .await
            .expect("join count");
        assert_eq!(
            cnt, 120,
            "exact 120 rows on survivor {nid} after RF=3 self-healing"
        );
    }

    for n in nodes {
        n.kill();
    }
}

struct GrpcOnlyNode {
    stop: tokio::sync::oneshot::Sender<()>,
    grpc_port: u16,
    db_path: std::path::PathBuf,
    runtime: RedDBRuntime,
    supervisor: Arc<SupervisorNode>,
    coordinator: Arc<LiveClusterCoordinator>,
    grpc_task: tokio::task::JoinHandle<()>,
}

impl GrpcOnlyNode {
    async fn shutdown(self) {
        self.supervisor.stop();
        let _ = self.stop.send(());
        self.grpc_task.await.unwrap();
        drop(self.coordinator);
        drop(self.supervisor);
        drop(self.runtime);
        // Allow OS TCP listener & Windows file handle cleanup before re-binding.
        tokio::time::sleep(Duration::from_millis(120)).await;
    }
}

async fn spawn_node(
    node_id: &str,
    grpc_port: u16,
    grpc_listener: std::net::TcpListener,
    db_path: std::path::PathBuf,
    peers: Vec<ClusterPeerInfo>,
) -> GrpcOnlyNode {
    let grpc_addr = format!("http://127.0.0.1:{grpc_port}");
    std::fs::create_dir_all(db_path.parent().unwrap()).expect("mkdir node");
    let db_open = db_path.clone();
    let runtime = tokio::task::spawn_blocking(move || {
        RedDBRuntime::with_options(RedDBOptions::persistent(&db_open))
    })
    .await
    .expect("join open")
    .expect("open runtime");

    let sup_peers: Vec<_> = peers
        .iter()
        .map(ClusterPeerInfo::to_supervisor_peer)
        .collect();
    let sup_cfg = SupervisorConfig::from_failover_profile(
        node_id,
        grpc_addr.clone(),
        sup_peers,
        FailoverProfile::AGGRESSIVE,
    )
    .with_mode(SupervisorMode::ShardedCluster)
    .with_timings(40, 320, 60, 1800, 1300);
    let supervisor = SupervisorNode::new_data(runtime.clone(), sup_cfg);
    let cluster_cfg = ClusterConfig::new(
        "chaos-cluster",
        node_id,
        grpc_addr,
        String::new(),
        String::new(),
        peers,
    )
    .with_replication_factor(3)
    .with_ranges_per_collection(6)
    .with_default_commit_policy(CommitPolicy::Quorum)
    .with_failover_unreachable_ms(450);
    let coordinator = LiveClusterCoordinator::new(cluster_cfg, Arc::clone(&supervisor));
    coordinator
        .attach_runtime(runtime.clone(), tokio::runtime::Handle::current())
        .unwrap();

    let auth_store = Arc::new(AuthStore::new(AuthConfig {
        require_auth: false,
        ..AuthConfig::default()
    }));
    let grpc_server = RedDBGrpcServer::with_options(
        runtime.clone(),
        GrpcServerOptions {
            bind_addr: format!("127.0.0.1:{grpc_port}"),
            tls: None,
        },
        auth_store,
    )
    .with_supervisor(Arc::clone(&supervisor));
    // Tonic spawns each accepted connection separately. Stopping just the
    // listener leaves live channels holding the old runtime and database lock.
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let grpc_task = tokio::task::spawn_blocking(move || {
        let server = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        server.block_on(async move {
            tokio::select! {
                result = grpc_server.serve_on(grpc_listener) => result.unwrap(),
                _ = stopped => {}
            }
        });
    });

    GrpcOnlyNode {
        stop,
        grpc_port,
        db_path,
        runtime,
        supervisor,
        coordinator,
        grpc_task,
    }
}

/// A spare member makes RF3 whole before the failed owner returns. Recovery
/// still needs to redistribute the existing ranges after the outage.
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn restored_rf3_rebalances_after_displaced_member_returns() {
    check_return_balance(&["events"]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn restored_rf3_finishes_owner_moves_before_balancing_mirrors_across_collections() {
    check_return_balance(&["events", "logs", "orders", "receipts"]).await;
}

async fn check_return_balance(tables: &'static [&'static str]) {
    let dir = tempfile::tempdir().unwrap();
    let listeners: Vec<_> = (0..4).map(|_| bind_free_tcp()).collect();
    let peers: Vec<_> = listeners
        .iter()
        .enumerate()
        .map(|(i, (_, port))| {
            ClusterPeerInfo::data(
                format!("node-{}", i + 1),
                format!("http://127.0.0.1:{port}"),
                "",
                "",
            )
        })
        .collect();
    let mut nodes = Vec::new();
    for ((listener, port), peer) in listeners.into_iter().zip(&peers) {
        let path = dir.path().join(&peer.node_id).join("data.rdb");
        nodes.push(spawn_node(&peer.node_id, port, listener, path, peers.clone()).await);
    }
    let mut deadline = Instant::now() + Duration::from_secs(8);
    while !nodes.iter().any(|n| {
        n.supervisor.is_control_leader() && n.supervisor.handle_status().peers_reachable == 3
    }) {
        assert!(
            Instant::now() < deadline,
            "four peers did not form a quorum"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let rt = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || {
        for table in tables {
            let ddl = format!(
                "CREATE TABLE {table} (id BIGINT PRIMARY KEY, body TEXT) PARTITION BY HASH (id)"
            );
            exec_sql(&rt, &ddl).unwrap();
        }
        for id in 1..=60 {
            exec_sql(
                &rt,
                &format!("INSERT INTO events (id, body) VALUES ({id}, 'initial')"),
            )
            .unwrap();
        }
    })
    .await
    .unwrap();
    let old = nodes.pop().unwrap();
    let port = old.grpc_port;
    let path = old.db_path.clone();
    assert!(old
        .coordinator
        .build_topology_reply("events")
        .ranges
        .iter()
        .any(|r| r.owner_id == "node-4"));
    old.shutdown().await;
    deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let placement = nodes[0].coordinator.build_topology_reply("");
        if placement.ranges.len() == 6 * tables.len()
            && placement.ranges.iter().all(|r| {
                r.owner_id != "node-4"
                    && r.hot_mirror_replicas.len() == 2
                    && !r.hot_mirror_replicas.iter().any(|m| m == "node-4")
            })
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "RF3 did not heal during the outage"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let rt = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || {
        exec_sql(&rt, "INSERT INTO events (id, body) VALUES (61, 'down')").unwrap();
        exec_sql(&rt, "DELETE FROM events WHERE id = 1").unwrap();
    })
    .await
    .unwrap();
    let listener = std::net::TcpListener::bind(("127.0.0.1", port)).unwrap();
    nodes.push(spawn_node("node-4", port, listener, path, peers).await);
    deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let balanced = nodes.iter().all(|n| {
            let mut copies = [0usize; 4];
            for table in tables {
                let placement = n.coordinator.build_topology_reply(table);
                let mut owners = [0usize; 4];
                for r in &placement.ranges {
                    if r.hot_mirror_replicas.len() != 2 {
                        return false;
                    }
                    for (i, peer) in n.coordinator.config().peers.iter().enumerate() {
                        let owns = r.owner_id == peer.node_id;
                        owners[i] += usize::from(owns);
                        copies[i] +=
                            usize::from(owns || r.hot_mirror_replicas.contains(&peer.node_id));
                    }
                }
                owners.sort_unstable();
                if owners != [1, 1, 2, 2] {
                    return false;
                }
            }
            copies.sort_unstable();
            copies[3] - copies[0] <= 1
        });
        if balanced {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "healthy RF3 left a returning member idle"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    for node in &nodes {
        let rt = node.runtime.clone();
        tokio::task::spawn_blocking(move || {
            assert_eq!(read_count_star(&rt, "events"), 60);
            assert!(exec_sql(&rt, "SELECT id FROM events WHERE id = 1")
                .unwrap()
                .result
                .records
                .is_empty());
            assert_eq!(
                exec_sql(&rt, "SELECT id FROM events WHERE id = 61")
                    .unwrap()
                    .result
                    .records
                    .len(),
                1
            );
        })
        .await
        .unwrap();
    }
    for node in nodes {
        node.shutdown().await;
    }
}

/// Phase F Pillar 2B (Node Crash & Restart Chaos Test):
/// 3-node RF=3 QUORUM cluster -> write 60 rows -> hard-kill `node-2` ->
/// keep writing 40 NEW rows AND deleting 10 OLD rows while `node-2` is down ->
/// RESTART `node-2` on its SAME `.rdb` file and SAME gRPC port ->
/// automatic self-healing detects `node-2` is back, streams fenced binary range
/// snapshots, eliminates the 10 deleted rows (zero resurrection!), catches up all
/// 40 missed writes, restores RF=3 across ALL 6 ranges, and survives a subsequent
/// kill of `node-3` with 0 data loss!
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn chaos_kill_write_while_down_restart_and_auto_rejoin_catchup() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut listeners = Vec::new();
    let mut peers = Vec::new();
    for idx in 1..=3usize {
        let (gl, gp) = bind_free_tcp();
        let id = format!("node-{idx}");
        let gaddr = format!("http://127.0.0.1:{gp}");
        peers.push(ClusterPeerInfo::data(id.clone(), gaddr, "", ""));
        listeners.push((id, gp, gl));
    }
    let mut nodes = Vec::new();
    for (id, gp, gl) in listeners {
        let db_path = dir.path().join(&id).join("data.rdb");
        nodes.push(spawn_node(&id, gp, gl, db_path, peers.clone()).await);
    }

    // Wait for initial supervisor leader & quorum.
    let boot_deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < boot_deadline {
        if nodes.iter().any(|n| {
            n.supervisor.is_control_leader() && n.supervisor.handle_status().peers_reachable >= 2
        }) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    let rt0 = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || {
        exec_sql(
            &rt0,
            "CREATE TABLE events (id BIGINT PRIMARY KEY, body TEXT) PARTITION BY HASH (id)",
        )
        .expect("create events");
    })
    .await
    .expect("join create");

    let place_deadline = Instant::now() + Duration::from_secs(3);
    while Instant::now() < place_deadline {
        if nodes
            .iter()
            .all(|n| n.coordinator.catalog_snapshot().range_count() == 6)
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // 1. Insert 60 initial rows under RF=3 QUORUM.
    let rt0 = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || {
        for k in 1..=60i64 {
            exec_sql(
                &rt0,
                &format!("INSERT INTO events (id, body) VALUES ({k}, 'init-{k}')"),
            )
            .expect("init insert");
        }
    })
    .await
    .expect("join init inserts");
    tokio::time::sleep(Duration::from_millis(120)).await;

    // 2. Hard-kill `node-2` (remembering its port & `.rdb` path for restart!).
    let killed_n2 = nodes.remove(1);
    let n2_port = killed_n2.grpc_port;
    let n2_db_path = killed_n2.db_path.clone();
    killed_n2.shutdown().await;

    // Wait for automatic failover of `node-2`'s ranges to surviving hot-mirrors.
    let fo_deadline = Instant::now() + Duration::from_secs(6);
    while Instant::now() < fo_deadline {
        let topo = nodes[0].coordinator.build_topology_reply("events");
        if topo.ranges.len() == 6 && topo.ranges.iter().all(|r| r.owner_id != "node-2") {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    // 3. While `node-2` is DEAD: insert 40 new rows (61..=100) AND delete 10 old rows (1..=10)!
    let rt0 = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || {
        for k in 61..=100i64 {
            exec_sql(
                &rt0,
                &format!("INSERT INTO events (id, body) VALUES ({k}, 'while-down-{k}')"),
            )
            .expect("insert while node-2 down");
        }
        for k in 1..=10i64 {
            exec_sql(&rt0, &format!("DELETE FROM events WHERE id = {k}"))
                .expect("delete while node-2 down");
        }
    })
    .await
    .expect("join down-period mutations");
    tokio::time::sleep(Duration::from_millis(100)).await;

    let rt0 = nodes[0].runtime.clone();
    let down_count = tokio::task::spawn_blocking(move || read_count_star(&rt0, "events"))
        .await
        .expect("join count");
    assert_eq!(
        down_count, 90,
        "expected 60 + 40 - 10 = 90 rows while node-2 is dead"
    );

    // 4. RESTART `node-2` on its SAME `.rdb` file and SAME gRPC port!
    let std_rebind = std::net::TcpListener::bind(("127.0.0.1", n2_port))
        .expect("rebind node-2 exact same grpc port");
    let restarted_n2 = spawn_node("node-2", n2_port, std_rebind, n2_db_path, peers.clone()).await;
    nodes.insert(1, restarted_n2);

    // 5. Wait for automatic self-healing to restore RF=3 across ALL 6 ranges AND
    //    catch `node-2`'s local physical storage up to exact 90 rows (zero resurrection!).
    let rejoin_deadline = Instant::now() + Duration::from_secs(10);
    let mut healed_exact = false;
    while Instant::now() < rejoin_deadline {
        let topo = nodes[0].coordinator.build_topology_reply("events");
        let rf3_ok =
            topo.ranges.len() == 6 && topo.ranges.iter().all(|r| r.hot_mirror_replicas.len() == 2);
        let n2_physical_rows = nodes[1]
            .runtime
            .db()
            .store()
            .get_collection("events")
            .map(|c| {
                let mut cnt = 0usize;
                c.scan_for_each(None, |_| {
                    cnt += 1;
                    true
                });
                cnt
            })
            .unwrap_or(0);
        // With no spare peer, all three members can have every row while
        // the returning peer is left serving zero primary ranges.
        let balanced = peers.iter().all(|peer| {
            topo.ranges
                .iter()
                .filter(|r| r.owner_id == peer.node_id)
                .count()
                == 2
        });
        if rf3_ok && n2_physical_rows == 90 && balanced {
            healed_exact = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let last_topo = nodes[0].coordinator.build_topology_reply("events");
    let last_n2_rows = nodes[1]
        .runtime
        .db()
        .store()
        .get_collection("events")
        .map(|c| {
            let mut cnt = 0usize;
            c.scan_for_each(None, |_| {
                cnt += 1;
                true
            });
            cnt
        })
        .unwrap_or(0);
    assert!(
        healed_exact,
        "restarted node-2 must reach two primary ranges, RF=3 and exactly 90 physical rows (no deleted-row resurrection!); \
         n2_rows={last_n2_rows}, leaders=[{},{},{}], healed=[{},{},{}], n1_rf={:?}, n3_rf={:?}, n2_wms={:?}, ranges={:?}",
        nodes[0].supervisor.is_control_leader(),
        nodes[1].supervisor.is_control_leader(),
        nodes[2].supervisor.is_control_leader(),
        nodes[0].coordinator.healed_ranges_total(),
        nodes[1].coordinator.healed_ranges_total(),
        nodes[2].coordinator.healed_ranges_total(),
        nodes[0].coordinator.catalog_snapshot().entries().map(|r| (r.range_id().value(), r.placement().replication_factor())).collect::<Vec<_>>(),
        nodes[2].coordinator.catalog_snapshot().entries().map(|r| (r.range_id().value(), r.placement().replication_factor())).collect::<Vec<_>>(),
        nodes[1].coordinator.local_range_watermarks_proto(),
        last_topo.ranges
    );

    // 6. Write 20 MORE rows AFTER rejoin -> live incremental binary replication
    //    must flow seamlessly to `node-2` (total = 110 rows on every node!).
    let rt0 = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || {
        for k in 101..=120i64 {
            exec_sql(
                &rt0,
                &format!("INSERT INTO events (id, body) VALUES ({k}, 'post-rejoin-{k}')"),
            )
            .expect("post-rejoin insert");
        }
    })
    .await
    .expect("join post-rejoin inserts");
    tokio::time::sleep(Duration::from_millis(120)).await;

    // 7. Kill `node-3` next! `node-1` + healed `node-2` must serve all 110 rows
    //    with 0 data loss and 0 resurrected deletes!
    let killed_n3 = nodes.remove(2);
    killed_n3.shutdown().await;

    let fo3_deadline = Instant::now() + Duration::from_secs(6);
    while Instant::now() < fo3_deadline {
        let all_updated = nodes.iter().all(|n| {
            let topo = n.coordinator.build_topology_reply("events");
            topo.ranges.len() == 6 && topo.ranges.iter().all(|r| r.owner_id != "node-3")
        });
        if all_updated {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    let rt_n2 = nodes[1].runtime.clone();
    tokio::task::spawn_blocking(move || {
        assert_eq!(
            read_count_star(&rt_n2, "events"),
            110,
            "node-1 + healed node-2 must serve exact 110 rows after second failure (node-3 kill)"
        );
        // Spot-check a deleted row (id=5) is GONE and a down-period row (id=88) + post-rejoin row (id=115) exist!
        let del_res = exec_sql(&rt_n2, "SELECT id FROM events WHERE id = 5").expect("read deleted");
        assert!(
            del_res.result.records.is_empty(),
            "deleted row id=5 must never resurrect!"
        );
        let miss_res =
            exec_sql(&rt_n2, "SELECT body FROM events WHERE id = 88").expect("read missed");
        assert_eq!(miss_res.result.records.len(), 1);
        let post_res =
            exec_sql(&rt_n2, "SELECT body FROM events WHERE id = 115").expect("read post");
        assert_eq!(post_res.result.records.len(), 1);
    })
    .await
    .expect("join post-second-kill verify");

    for n in nodes {
        n.shutdown().await;
    }
}

/// Phase G E2E: Cold-tier Reed-Solomon `2+1` erasure-coded archive survival,
/// silent on-disk shard bit-rot detection & parity healing, full node-loss
/// reconstruction, storage-amplification verification (~1.5x vs 3.0x RF=3),
/// and live `ArchivedRangeReplica` / `recover_archive_replica` ownership
/// recovery on a 2D Space×Time Hypertable.
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn cold_tier_erasure_2_plus_1_survival_bitrot_and_archive_recovery() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut nodes = boot_three_node_cluster(dir.path(), CommitPolicy::Quorum, 6).await;

    // 1. Create a 2D Space×Time Hypertable for multi-tenant metrics.
    let rt0 = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || {
        exec_sql(
            &rt0,
            "CREATE HYPERTABLE telemetry_cold TIME_COLUMN ts CHUNK_INTERVAL '1h' PARTITION BY HASH (db_id)",
        )
        .expect("create telemetry_cold hypertable");
    })
    .await
    .expect("join create");

    let place_deadline = Instant::now() + Duration::from_secs(3);
    while Instant::now() < place_deadline {
        if nodes
            .iter()
            .all(|n| n.coordinator.catalog_snapshot().range_count() == 6)
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // 2. Ingest 180 metrics points across 30 database IDs (6 ranges).
    let rt0 = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || {
        let base_ts = 1_735_689_600_000_000_000i64;
        for db in 1..=30i64 {
            for step in 0..6i64 {
                let ts = base_ts + step * 60_000_000_000;
                let cpu = 10.0 + (db as f64) * 1.5 + (step as f64) * 0.25;
                let mem = 128.0 + (db as f64) * 8.0 + (step as f64) * 2.0;
                exec_sql(
                    &rt0,
                    &format!(
                        "INSERT INTO telemetry_cold (db_id, ts, cpu, mem) VALUES ({db}, {ts}, {cpu}, {mem})"
                    ),
                )
                .expect("insert telemetry");
            }
        }
    })
    .await
    .expect("join ingest");
    tokio::time::sleep(Duration::from_millis(120)).await;

    let rt0 = nodes[0].runtime.clone();
    let total_before = tokio::task::spawn_blocking(move || read_count_star(&rt0, "telemetry_cold"))
        .await
        .expect("count before");
    assert_eq!(total_before, 180);

    // Pick a non-empty range `R` to archive with Reed-Solomon `2+1`.
    let topo = nodes[0].coordinator.build_topology_reply("telemetry_cold");
    let mut chosen_range = None;
    for r in &topo.ranges {
        let manifest = nodes[0]
            .coordinator
            .seal_range_to_erasure_archive(
                "telemetry_cold",
                r.range_id,
                2,
                1,
                Some(format!("cold-rs21-r{}", r.range_id)),
            )
            .await
            .expect("seal RS 2+1 archive");
        if manifest.records_count > 0 {
            chosen_range = Some((r.clone(), manifest));
            break;
        }
    }
    let (target_range, manifest) = chosen_range.expect("at least one range must contain rows");
    let rid = target_range.range_id;
    let expected_range_rows = manifest.records_count;
    assert_eq!(manifest.data_shards, 2);
    assert_eq!(manifest.parity_shards, 1);
    assert_eq!(manifest.shard_nodes.len(), 3);
    // All 3 shards must land on 3 distinct cluster data nodes.
    let distinct_nodes: std::collections::BTreeSet<&str> =
        manifest.shard_nodes.iter().map(String::as_str).collect();
    assert_eq!(
        distinct_nodes.len(),
        3,
        "every erasure shard must live on a distinct node"
    );

    // Verify cold storage overhead is ~1.5x (half of RF=3 3.0x!).
    let rf3_bytes = manifest.compressed_bytes_len * 3;
    let ratio = manifest.total_erasure_bytes as f64 / manifest.compressed_bytes_len.max(1) as f64;
    assert!(
        ratio <= 1.55 && manifest.total_erasure_bytes < rf3_bytes,
        "RS 2+1 total_erasure_bytes={} vs compressed={} (ratio={ratio:.3}, RF=3={rf3_bytes})",
        manifest.total_erasure_bytes,
        manifest.compressed_bytes_len
    );

    // Verify every node persisted its own `RDES` shard file on disk and knows the manifest.
    let sync_deadline = Instant::now() + Duration::from_secs(3);
    while Instant::now() < sync_deadline {
        if nodes.iter().all(|n| {
            n.coordinator
                .list_range_archives(Some("telemetry_cold"))
                .iter()
                .any(|m| m.archive_id == manifest.archive_id)
        }) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    for (shard_idx, node_id) in manifest.shard_nodes.iter().enumerate() {
        let node = nodes
            .iter()
            .find(|n| n.node_id == *node_id)
            .expect("shard node");
        let shard_path = node
            .coordinator
            .archive_shard_file_path(
                "telemetry_cold",
                rid,
                &manifest.archive_id,
                shard_idx as u32,
            )
            .expect("shard path");
        assert!(
            shard_path.exists(),
            "expected on-disk erasure shard at {}",
            shard_path.display()
        );
    }

    // 3. Sub-scenario A — Silent on-disk bit-rot on data shard 0 + wiped range on owner!
    let shard0_node_id = manifest.shard_nodes[0].clone();
    let shard0_node = nodes
        .iter()
        .find(|n| n.node_id == shard0_node_id)
        .expect("shard0 node");
    let shard0_path = shard0_node
        .coordinator
        .archive_shard_file_path("telemetry_cold", rid, &manifest.archive_id, 0)
        .expect("shard0 path");
    let mut corrupt_bytes = std::fs::read(&shard0_path).expect("read shard0");
    let last_idx = corrupt_bytes.len() - 1;
    corrupt_bytes[last_idx] ^= 0x5a; // Flip bits inside shard 0 payload on disk!
    std::fs::write(&shard0_path, &corrupt_bytes).expect("write bit-rotted shard0");

    // Quarantine/wipe range `R` on its current owner to simulate local range corruption.
    let owner_node = nodes
        .iter()
        .find(|n| n.node_id == target_range.owner_id)
        .expect("owner node");
    let quarantined = owner_node
        .coordinator
        .quarantine_local_range_rows("telemetry_cold", rid);
    assert_eq!(quarantined as u64, expected_range_rows);

    let rt0 = nodes[0].runtime.clone();
    let damaged_count =
        tokio::task::spawn_blocking(move || read_count_star(&rt0, "telemetry_cold"))
            .await
            .expect("damaged count");
    assert_eq!(
        damaged_count,
        180 - expected_range_rows as i64,
        "quarantining owner range R must drop cluster count by exact range rows"
    );

    // Reconstruct from RS 2+1 archive: bit-rotted shard 0 must be rejected via CRC32
    // and healed automatically using data shard 1 + parity shard 2!
    let bitrot_restore = nodes[0]
        .coordinator
        .restore_range_from_erasure_archive(
            &manifest.archive_id,
            Some(&target_range.owner_id),
            false,
            false,
            false,
            Some("heal corrupt owner range despite shard-0 bitrot"),
        )
        .await
        .expect("RS 2+1 must heal bit-rotted shard and repair owner range");
    assert_eq!(bitrot_restore.records_restored, expected_range_rows);
    assert_eq!(bitrot_restore.corrupt_shards_rejected, 1);
    assert_eq!(bitrot_restore.parity_shards_used, 1);
    assert!(bitrot_restore.is_zero_rpo);
    assert_eq!(bitrot_restore.rpo_lsn, 0);

    let rt0 = nodes[0].runtime.clone();
    let healed_count = tokio::task::spawn_blocking(move || read_count_star(&rt0, "telemetry_cold"))
        .await
        .expect("healed count");
    assert_eq!(
        healed_count, 180,
        "all 180 rows must be restored with zero loss"
    );

    // 4. Sub-scenario B — Seal a fresh clean RS 2+1 archive, HARD-KILL the node holding
    //    data shard 0, wipe range `R` on a surviving node, and recover via
    //    `ArchivedRangeReplica` + `recover_archive_replica` ownership promotion!
    let fresh_manifest = nodes[0]
        .coordinator
        .seal_range_to_erasure_archive(
            "telemetry_cold",
            rid,
            2,
            1,
            Some("cold-rs21-nodekill".to_string()),
        )
        .await
        .expect("seal fresh RS 2+1 archive");
    let kill_node_id = fresh_manifest.shard_nodes[0].clone();
    let kill_pos = nodes
        .iter()
        .position(|n| n.node_id == kill_node_id)
        .expect("find shard0 node");
    let killed = nodes.remove(kill_pos);
    killed.kill();

    // Wait for surviving 2 nodes to hold an active Supervisor leader.
    let leader_deadline = Instant::now() + Duration::from_secs(6);
    while Instant::now() < leader_deadline {
        if nodes.iter().any(|n| {
            n.supervisor.is_control_leader() && n.supervisor.handle_status().peers_reachable >= 1
        }) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
    }

    let survivor_idx = nodes
        .iter()
        .position(|n| n.supervisor.is_control_leader())
        .unwrap_or(0);
    let survivor_id = nodes[survivor_idx].node_id.clone();
    let prev_epoch = nodes[survivor_idx]
        .coordinator
        .build_topology_reply("telemetry_cold")
        .ranges
        .into_iter()
        .find(|r| r.range_id == rid)
        .map(|r| r.ownership_epoch)
        .unwrap_or(1);

    // Wipe range R locally on the surviving node, then reconstruct from the
    // surviving 1 data shard + 1 parity shard (while shard-0 node is DEAD!)
    // and promote `survivor_id` as authoritative owner via `recover_archive_replica`.
    let _ = nodes[survivor_idx]
        .coordinator
        .quarantine_local_range_rows("telemetry_cold", rid);
    let dr_outcome = nodes[survivor_idx]
        .coordinator
        .restore_range_from_erasure_archive(
            &fresh_manifest.archive_id,
            Some(&survivor_id),
            false,
            true,
            false,
            Some("disaster recovery after data-shard node loss"),
        )
        .await
        .expect("RS 2+1 must reconstruct after losing shard-0 node and promote survivor");
    assert_eq!(dr_outcome.records_restored, expected_range_rows);
    assert_eq!(dr_outcome.parity_shards_used, 1);
    assert_eq!(dr_outcome.data_shards_used, 1);
    assert_eq!(
        dr_outcome.ownership_promoted_to.as_deref(),
        Some(survivor_id.as_str())
    );
    assert!(
        dr_outcome.new_ownership_epoch > prev_epoch,
        "archive recovery must bump ownership epoch ({} > {prev_epoch})",
        dr_outcome.new_ownership_epoch
    );
    assert!(dr_outcome.is_zero_rpo);

    // Wait for automatic hot-mirror failover to finish moving any OTHER ranges
    // that were owned by the killed shard-0 node before counting all 180 rows.
    let fo_deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < fo_deadline {
        let all_moved = nodes.iter().all(|n| {
            let topo = n.coordinator.build_topology_reply("telemetry_cold");
            topo.ranges.len() == 6 && topo.ranges.iter().all(|r| r.owner_id != kill_node_id)
        });
        if all_moved {
            break;
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
    }

    // Verify full 180-row parity across the surviving 2-node cluster!
    let rt_surv = nodes[survivor_idx].runtime.clone();
    let post_dr_count =
        tokio::task::spawn_blocking(move || read_count_star(&rt_surv, "telemetry_cold"))
            .await
            .expect("post DR count");
    assert_eq!(post_dr_count, 180);

    // Cleanly exercise `DeleteArchiveShard` retention GC across surviving nodes.
    let deleted_shards = nodes[survivor_idx]
        .coordinator
        .delete_erasure_archive(&fresh_manifest.archive_id)
        .await
        .expect("delete archive shards");
    assert_eq!(
        deleted_shards, 2,
        "both surviving shard files should be deleted"
    );

    for n in nodes {
        n.kill();
    }
}

/// Phase G E2E: Physical single-range backup (`POST /cluster/range/backup`),
/// isolated corrupt-range repair (`POST /cluster/range/restore`) leaving all
/// other ranges and collections 100% untouched, watermark RPO guard enforcement,
/// and HTTP erasure archive registration visible in `GET /cluster/topology`.
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn range_level_physical_backup_and_isolated_corrupt_range_repair() {
    let dir = tempfile::tempdir().expect("tempdir");
    // Range repair needs a stable owner throughout the 160 durable writes.
    // Keep the short failover fixture for the tests that measure elections.
    let profile = FailoverProfile::AGGRESSIVE;
    let nodes = boot_three_node_cluster_with_lease(
        dir.path(),
        CommitPolicy::Quorum,
        6,
        profile.lease_window_ms,
        profile.lease_safety_margin_ms(),
    )
    .await;

    // 1. Create two independent collections: `metrics_a` (120 rows) and `metrics_b` (40 rows).
    let rt0 = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || {
        exec_sql(
            &rt0,
            "CREATE TABLE metrics_a (id BIGINT PRIMARY KEY, val BIGINT, tag TEXT) PARTITION BY HASH (id)",
        )
        .expect("create metrics_a");
        exec_sql(
            &rt0,
            "CREATE TABLE metrics_b (id BIGINT PRIMARY KEY, note TEXT) PARTITION BY HASH (id)",
        )
        .expect("create metrics_b");
    })
    .await
    .expect("join ddl");

    tokio::time::timeout(Duration::from_secs(30), async {
        while !nodes.iter().all(|node| {
            node.coordinator.catalog_snapshot().range_count() == 12
                && node.supervisor.has_valid_cluster_lease()
        }) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("all nodes must have both placements and a valid lease");

    let rt0 = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || {
        for id in 1..=120i64 {
            exec_sql(
                &rt0,
                &format!(
                    "INSERT INTO metrics_a (id, val, tag) VALUES ({id}, {}, 'row-{id}')",
                    id * 10
                ),
            )
            .expect("insert metrics_a");
        }
        for id in 1..=40i64 {
            exec_sql(
                &rt0,
                &format!("INSERT INTO metrics_b (id, note) VALUES ({id}, 'b-{id}')"),
            )
            .expect("insert metrics_b");
        }
    })
    .await
    .expect("join inserts");
    tokio::time::sleep(Duration::from_millis(120)).await;

    let http_port = nodes[0].http_port;
    let topo_a = nodes[0].coordinator.build_topology_reply("metrics_a");

    // 2. Export a single non-empty range `R` of `metrics_a` via HTTP `POST /cluster/range/backup`.
    let backup_file = dir.path().join("range_backup_isolated.redarc");
    let mut backed_up_range = None;
    for r in &topo_a.ranges {
        let req_body = serde_json::json!({
            "collection": "metrics_a",
            "range_id": r.range_id,
            "mode": "file",
            "path": backup_file.to_string_lossy(),
        })
        .to_string();
        let (status, _, body) = tokio::task::spawn_blocking(move || {
            http_request(http_port, "POST", "/cluster/range/backup", Some(&req_body))
        })
        .await
        .expect("join http backup");
        assert_eq!(status, 200, "backup failed: {body}");
        let parsed: serde_json::Value = serde_json::from_str(&body).expect("backup json");
        let rec_count = parsed["backup"]["records_count"].as_u64().unwrap_or(0);
        if rec_count > 0 {
            backed_up_range = Some((r.clone(), rec_count));
            break;
        }
    }
    let (target_range, range_rows) = backed_up_range.expect("non-empty metrics_a range");
    let rid = target_range.range_id;
    assert!(
        backup_file.exists(),
        "physical RDAR backup file must exist on disk"
    );

    // 3. Write a post-backup sentinel row into `metrics_b` AND quarantine/corrupt
    //    ONLY range `R` of `metrics_a` on its owner!
    let rt0 = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || {
        exec_sql(
            &rt0,
            "INSERT INTO metrics_b (id, note) VALUES (999, 'post-backup-sentinel')",
        )
        .expect("insert sentinel in metrics_b");
    })
    .await
    .expect("join sentinel");

    let owner_node = nodes
        .iter()
        .find(|n| n.node_id == target_range.owner_id)
        .expect("owner node");
    let wiped = owner_node
        .coordinator
        .quarantine_local_range_rows("metrics_a", rid);
    assert_eq!(wiped as u64, range_rows);

    let rt0 = nodes[0].runtime.clone();
    let (cnt_a_damaged, cnt_b_intact) = tokio::task::spawn_blocking(move || {
        (
            read_count_star(&rt0, "metrics_a"),
            read_count_star(&rt0, "metrics_b"),
        )
    })
    .await
    .expect("join damaged counts");
    assert_eq!(cnt_a_damaged, 120 - range_rows as i64);
    assert_eq!(cnt_b_intact, 41);

    // 4. Repair ONLY range `R` on its owner via HTTP `POST /cluster/range/restore`.
    let restore_body = serde_json::json!({
        "path": backup_file.to_string_lossy(),
        "target_node_id": target_range.owner_id,
        "repair_all_replicas": false,
    })
    .to_string();
    let (status, _, body) = tokio::task::spawn_blocking(move || {
        http_request(
            http_port,
            "POST",
            "/cluster/range/restore",
            Some(&restore_body),
        )
    })
    .await
    .expect("join http restore");
    assert_eq!(status, 200, "isolated range restore failed: {body}");
    let parsed: serde_json::Value = serde_json::from_str(&body).expect("restore json");
    assert_eq!(
        parsed["restore"]["records_restored"].as_u64(),
        Some(range_rows)
    );
    assert_eq!(parsed["restore"]["is_zero_rpo"].as_bool(), Some(true));
    assert_eq!(parsed["restore"]["rpo_lsn"].as_u64(), Some(0));

    let rt0 = nodes[0].runtime.clone();
    let (cnt_a_repaired, cnt_b_after) = tokio::task::spawn_blocking(move || {
        (
            read_count_star(&rt0, "metrics_a"),
            read_count_star(&rt0, "metrics_b"),
        )
    })
    .await
    .expect("join repaired counts");
    assert_eq!(
        cnt_a_repaired, 120,
        "metrics_a range R must be 100% restored"
    );
    assert_eq!(
        cnt_b_after, 41,
        "isolated range repair must leave metrics_b and post-backup sentinel untouched"
    );

    // 5. Watermark RPO guard: advance range `R` with new writes after the backup!
    //    A non-forced restore MUST be refused (HTTP 400); a forced restore with
    //    `force_with_rpo_evidence: true` must succeed and report exact `rpo_lsn > 0`!
    let mut keys_in_r = Vec::new();
    for id in 500..2000i64 {
        let slot = reddb_server::cluster::hash_shard_key_to_slot(id.to_string().as_bytes()).value();
        if slot >= target_range.slot_start as u16 && slot < target_range.slot_end as u16 {
            keys_in_r.push(id);
            if keys_in_r.len() == 5 {
                break;
            }
        }
    }
    assert_eq!(
        keys_in_r.len(),
        5,
        "should find 5 keys hashing into range R"
    );
    let rt0 = nodes[0].runtime.clone();
    let keys_clone = keys_in_r.clone();
    tokio::task::spawn_blocking(move || {
        for id in keys_clone {
            exec_sql(
                &rt0,
                &format!("INSERT INTO metrics_a (id, val, tag) VALUES ({id}, 777, 'post-{id}')"),
            )
            .expect("insert post-backup row in range R");
        }
    })
    .await
    .expect("join post-backup inserts");
    tokio::time::sleep(Duration::from_millis(120)).await;

    let refuse_body = serde_json::json!({
        "path": backup_file.to_string_lossy(),
        "force_with_rpo_evidence": false,
    })
    .to_string();
    let (refuse_status, _, refuse_resp) = tokio::task::spawn_blocking(move || {
        http_request(
            http_port,
            "POST",
            "/cluster/range/restore",
            Some(&refuse_body),
        )
    })
    .await
    .expect("join refuse restore");
    assert_eq!(
        refuse_status, 400,
        "stale archive without force_with_rpo_evidence must be rejected: {refuse_resp}"
    );

    let force_body = serde_json::json!({
        "path": backup_file.to_string_lossy(),
        "repair_all_replicas": true,
        "force_with_rpo_evidence": true,
    })
    .to_string();
    let (force_status, _, force_resp) = tokio::task::spawn_blocking(move || {
        http_request(
            http_port,
            "POST",
            "/cluster/range/restore",
            Some(&force_body),
        )
    })
    .await
    .expect("join force restore");
    assert_eq!(
        force_status, 200,
        "forced RPO restore must succeed: {force_resp}"
    );
    let force_json: serde_json::Value = serde_json::from_str(&force_resp).expect("force json");
    assert_eq!(force_json["restore"]["is_zero_rpo"].as_bool(), Some(false));
    assert!(
        force_json["restore"]["rpo_lsn"].as_u64().unwrap_or(0) >= 5,
        "forced restore must report RPO LSN gap >= 5: {force_resp}"
    );

    // 6. Verify HTTP erasure mode (`POST /cluster/range/backup` mode="erasure")
    //    and confirm the archive manifest appears in `GET /cluster/topology`.
    let ec_body = serde_json::json!({
        "collection": "metrics_a",
        "range_id": rid,
        "mode": "erasure",
        "data_shards": 2,
        "parity_shards": 1,
        "archive_id": "http-ec-metrics-a",
    })
    .to_string();
    let (ec_status, _, ec_resp) = tokio::task::spawn_blocking(move || {
        http_request(http_port, "POST", "/cluster/range/backup", Some(&ec_body))
    })
    .await
    .expect("join http ec backup");
    assert_eq!(ec_status, 200, "HTTP erasure backup failed: {ec_resp}");

    let (topo_status, _, topo_body) = tokio::task::spawn_blocking(move || {
        http_request(
            http_port,
            "GET",
            "/cluster/topology?collection=metrics_a",
            None,
        )
    })
    .await
    .expect("join http topo");
    assert_eq!(topo_status, 200);
    let topo_json: serde_json::Value = serde_json::from_str(&topo_body).expect("topo json");
    let archives = topo_json["archives"].as_array().expect("archives array");
    assert!(
        archives
            .iter()
            .any(|a| a["archive_id"].as_str() == Some("http-ec-metrics-a")),
        "GET /cluster/topology must surface registered cold-tier erasure archives: {topo_body}"
    );

    for n in nodes {
        n.kill();
    }
}

/// Phase H2: Self-driving cold-tier archival, retention GC, and hot-range auto-split!
/// Proves end-to-end on a live 3-node RF=3 cluster:
/// 1. `POST /cluster/tiering/policy` validates bad schemes (HTTP 400) and
///    replicates valid policies durably through `FileControlPlaneLog` so every
///    node exposes `"tiering_policies"` in `GET /cluster/topology`.
/// 2. Ingesting 90 Hypertable rows across 3 initial ranges triggers automatic
///    online hot-range splitting (`ranges > 3`, `auto_splits_total >= 1`) with
///    zero row loss (`SELECT COUNT(*) == 90`).
/// 3. Background `reconcile_cluster_health` automatically seals Reed-Solomon
///    `2+1` cold-tier erasure archives (`~1.5x` storage overhead).
/// 4. A second write wave after `seal_interval_ms` seals newer archive
///    generations and automatically rotates/deletes expired archives so every
///    `(collection, range_id)` retains at most `retain_archives_max` (= 1)
///    archive across the cluster catalog and node disks, with exact count 120.
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn automated_cold_tiering_policy_seals_rotates_and_auto_splits_hot_ranges() {
    let dir = tempfile::tempdir().expect("tempdir");
    let nodes = boot_three_node_cluster(dir.path(), CommitPolicy::Quorum, 3).await;

    const HOUR_NS: i64 = 3_600_000_000_000;
    let base_ts = 1_700_000_000_000_000_000i64 - (1_700_000_000_000_000_000i64 % HOUR_NS);

    let rt0 = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || {
        exec_sql(
            &rt0,
            "CREATE HYPERTABLE telemetry_auto TIME_COLUMN ts CHUNK_INTERVAL '1h' PARTITION BY HASH (host)",
        )
        .expect("create telemetry_auto hypertable");
    })
    .await
    .expect("join create hypertable");

    let place_deadline = Instant::now() + Duration::from_secs(4);
    while Instant::now() < place_deadline {
        if nodes.iter().all(|n| {
            n.coordinator
                .build_topology_reply("telemetry_auto")
                .ranges
                .len()
                == 3
        }) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    for n in &nodes {
        assert_eq!(
            n.coordinator
                .build_topology_reply("telemetry_auto")
                .ranges
                .len(),
            3
        );
    }

    let http_port = nodes[0].http_port;

    // 1. Invalid Reed-Solomon scheme (0 parity shards with seal_interval_ms > 0) must fail closed (HTTP 400).
    let bad_policy = serde_json::json!({
        "collection": "telemetry_auto",
        "enabled": true,
        "data_shards": 2,
        "parity_shards": 0,
        "seal_interval_ms": 150,
    })
    .to_string();
    let (bad_status, _, bad_resp) = tokio::task::spawn_blocking(move || {
        http_request(
            http_port,
            "POST",
            "/cluster/tiering/policy",
            Some(&bad_policy),
        )
    })
    .await
    .expect("join bad policy");
    assert_eq!(
        bad_status, 400,
        "invalid policy should return 400: {bad_resp}"
    );

    // 2. Register valid automated tiering + hot-range auto-split policy via HTTP.
    let policy_body = serde_json::json!({
        "collection": "telemetry_auto",
        "enabled": true,
        "data_shards": 2,
        "parity_shards": 1,
        "seal_interval_ms": 150,
        "min_rows": 5,
        "retain_archives_max": 1,
        "auto_split_rows": 25,
    })
    .to_string();
    let (pol_status, _, pol_resp) = tokio::task::spawn_blocking(move || {
        http_request(
            http_port,
            "POST",
            "/cluster/tiering/policy",
            Some(&policy_body),
        )
    })
    .await
    .expect("join set policy");
    assert_eq!(pol_status, 200, "set tiering policy failed: {pol_resp}");

    // Confirm policy replicated to every node in the cluster.
    let repl_deadline = Instant::now() + Duration::from_secs(4);
    while Instant::now() < repl_deadline {
        if nodes.iter().all(|n| {
            n.coordinator
                .tiering_policies()
                .iter()
                .any(|p| p.collection == "telemetry_auto" && p.auto_split_rows == 25)
        }) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
    for n in &nodes {
        assert!(
            n.coordinator
                .tiering_policies()
                .iter()
                .any(|p| p.collection == "telemetry_auto" && p.retain_archives_max == 1),
            "node {} must replicate tiering policy from FileControlPlaneLog",
            n.node_id
        );
    }

    // 3. Wave 1: insert 90 rows across 30 hosts (~30 rows per initial range, >= auto_split_rows = 25).
    let rt0 = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || {
        for h in 0..30i64 {
            for sample in 0..3i64 {
                let ts = base_ts + (sample + 1) * 60_000_000_000;
                exec_sql(
                    &rt0,
                    &format!(
                        "INSERT INTO telemetry_auto (host, ts, cpu) VALUES ('node-host-{h:02}', {ts}, {})",
                        10 + h + sample
                    ),
                )
                .expect("wave 1 insert");
            }
        }
    })
    .await
    .expect("join wave 1");

    // 4. Wait for background `reconcile_cluster_health` to automatically split
    //    hot ranges (> 3 ranges) AND seal at least one cold-tier RS 2+1 archive.
    let auto_deadline = Instant::now() + Duration::from_secs(18);
    while Instant::now() < auto_deadline {
        let range_count = nodes[0]
            .coordinator
            .build_topology_reply("telemetry_auto")
            .ranges
            .len();
        let total_splits: u64 = nodes
            .iter()
            .map(|n| n.coordinator.auto_splits_total())
            .sum();
        let total_seals: u64 = nodes
            .iter()
            .map(|n| n.coordinator.auto_sealed_archives_total())
            .sum();
        if range_count > 3 && total_splits >= 1 && total_seals >= 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(120)).await;
    }

    let (topo_status, _, topo_body) = tokio::task::spawn_blocking(move || {
        http_request(
            http_port,
            "GET",
            "/cluster/topology?collection=telemetry_auto",
            None,
        )
    })
    .await
    .expect("join topo wave 1");
    assert_eq!(topo_status, 200);
    let topo1: serde_json::Value = serde_json::from_str(&topo_body).expect("topo1 json");
    let ranges1 = topo1["ranges"].as_array().expect("ranges array");
    let archives1 = topo1["archives"].as_array().expect("archives array");
    let policies1 = topo1["tiering_policies"]
        .as_array()
        .expect("tiering_policies array");
    assert_eq!(policies1.len(), 1);
    assert!(
        ranges1.len() > 3,
        "auto_split_rows=25 must automatically split hot ranges above 3, got {}: {topo_body}",
        ranges1.len()
    );
    assert!(
        ranges1.iter().all(|r| r["ownership_epoch"] == 1),
        "automatic splits must preserve the writer during ingestion"
    );
    assert!(
        !archives1.is_empty(),
        "tiering policy must automatically seal at least one RS 2+1 archive: {topo_body}"
    );
    for a in archives1 {
        assert_eq!(a["data_shards"].as_u64(), Some(2));
        assert_eq!(a["parity_shards"].as_u64(), Some(1));
        let comp = a["compressed_bytes_len"].as_u64().unwrap_or(1).max(1) as f64;
        let ec = a["total_erasure_bytes"].as_u64().unwrap_or(0) as f64;
        assert!(
            ec / comp <= 1.75,
            "auto-sealed RS 2+1 archive should stay near 1.5x overhead, got {:.3}x",
            ec / comp
        );
    }

    let rt0 = nodes[0].runtime.clone();
    let count_w1 = tokio::task::spawn_blocking(move || read_count_star(&rt0, "telemetry_auto"))
        .await
        .expect("join count wave 1");
    assert_eq!(count_w1, 90, "live auto-split must preserve all 90 rows");

    let first_gen_ids: std::collections::HashSet<String> = archives1
        .iter()
        .filter_map(|a| a["archive_id"].as_str().map(str::to_string))
        .collect();
    let seals_before_wave2: u64 = nodes
        .iter()
        .map(|n| n.coordinator.auto_sealed_archives_total())
        .sum();

    // 5. Wave 2 after `seal_interval_ms`: insert 30 more rows (total 120) and
    //    verify newer archive generation + automatic retention GC (`<= 1` per range).
    tokio::time::sleep(Duration::from_millis(220)).await;
    let rt0 = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || {
        for h in 0..30i64 {
            let ts = base_ts + 4 * 60_000_000_000;
            exec_sql(
                &rt0,
                &format!(
                    "INSERT INTO telemetry_auto (host, ts, cpu) VALUES ('node-host-{h:02}', {ts}, {})",
                    50 + h
                ),
            )
            .expect("wave 2 insert");
        }
    })
    .await
    .expect("join wave 2");

    let rot_deadline = Instant::now() + Duration::from_secs(18);
    while Instant::now() < rot_deadline {
        let seals_now: u64 = nodes
            .iter()
            .map(|n| n.coordinator.auto_sealed_archives_total())
            .sum();
        let topo = nodes[0].coordinator.topology_json("telemetry_auto");
        let parsed: serde_json::Value = serde_json::from_str(&topo.to_string()).expect("topo json");
        let has_new_gen = parsed["archives"].as_array().is_some_and(|arr| {
            arr.iter().any(|a| {
                a["archive_id"]
                    .as_str()
                    .is_some_and(|id| !first_gen_ids.contains(id))
            })
        });
        if seals_now > seals_before_wave2 && has_new_gen {
            break;
        }
        tokio::time::sleep(Duration::from_millis(120)).await;
    }

    let (topo2_status, _, topo2_body) = tokio::task::spawn_blocking(move || {
        http_request(
            http_port,
            "GET",
            "/cluster/topology?collection=telemetry_auto",
            None,
        )
    })
    .await
    .expect("join topo wave 2");
    assert_eq!(topo2_status, 200);
    let topo2: serde_json::Value = serde_json::from_str(&topo2_body).expect("topo2 json");
    let archives2 = topo2["archives"].as_array().expect("archives2 array");
    assert!(
        archives2.iter().any(|a| {
            a["archive_id"]
                .as_str()
                .is_some_and(|id| !first_gen_ids.contains(id))
        }),
        "wave 2 must trigger at least one newer auto-sealed archive generation: {topo2_body}"
    );
    let mut per_range_counts: std::collections::HashMap<u64, usize> =
        std::collections::HashMap::new();
    for a in archives2 {
        let rid = a["range_id"].as_u64().expect("range_id");
        *per_range_counts.entry(rid).or_insert(0) += 1;
    }
    for (rid, cnt) in &per_range_counts {
        assert!(
            *cnt <= 1,
            "retain_archives_max=1 must prune older archive generations for range {rid}, found {cnt}: {topo2_body}"
        );
    }

    let rt0 = nodes[0].runtime.clone();
    let count_w2 = tokio::task::spawn_blocking(move || read_count_star(&rt0, "telemetry_auto"))
        .await
        .expect("join count wave 2");
    assert_eq!(
        count_w2, 120,
        "all 120 rows across Wave 1 + Wave 2 must be readable with zero loss"
    );

    for n in nodes {
        n.kill();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn cluster_replicates_and_fails_over_all_five_aux_models() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut nodes = boot_three_node_cluster(dir.path(), CommitPolicy::Quorum, 3).await;

    let rt0 = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || {
        for q in [
            "PUT CONFIG preferencias moeda = 'BRL'",
            "PUT CONFIG preferencias idioma = 'pt-BR'",
            "ROTATE CONFIG preferencias moeda = 'USD'",
            "CREATE QUEUE expedicao",
            "QUEUE PUSH expedicao '{\"order\":1}'",
            "QUEUE PUSH expedicao '{\"order\":2}'",
            "QUEUE PUSH expedicao '{\"order\":3}'",
            "CREATE HLL clientes_unicos",
            "HLL ADD clientes_unicos 'c1' 'c2' 'c3' 'c4' 'c5'",
            "CREATE SKETCH popularidade",
            "SKETCH ADD popularidade 'racao' 7",
            "SKETCH ADD popularidade 'petisco' 3",
            "CREATE FILTER processados CAPACITY 1000",
            "FILTER ADD processados 'pedido-42'",
            "FILTER ADD processados 'pedido-99'",
        ] {
            exec_sql(&rt0, q).unwrap_or_else(|err| panic!("node-0 query `{q}` failed: {err}"));
        }
    })
    .await
    .expect("join initial aux writes");

    let assert_all_five = |rt: &RedDBRuntime,
                           label: &str,
                           expected_moeda: &str,
                           expected_qlen: &str,
                           expected_hll: &str,
                           expected_sketch: &str,
                           expected_p99: &str| {
        let cfg = exec_sql(rt, "GET CONFIG preferencias moeda")
            .unwrap_or_else(|e| panic!("{label}: config get failed: {e}"));
        assert_eq!(
            cfg.result.records[0]
                .get("value")
                .expect("config value")
                .display_string()
                .trim_matches('\''),
            expected_moeda,
            "{label}: config moeda mismatch"
        );
        let qlen = exec_sql(rt, "QUEUE LEN expedicao")
            .unwrap_or_else(|e| panic!("{label}: queue len failed: {e}"));
        assert_eq!(
            qlen.result.records[0]
                .get("len")
                .expect("queue len")
                .display_string(),
            expected_qlen,
            "{label}: queue len mismatch"
        );
        let qcount = exec_sql(rt, "SELECT COUNT(*) FROM expedicao")
            .unwrap_or_else(|e| panic!("{label}: queue count(*) failed: {e}"));
        assert_eq!(
            qcount.result.records[0]
                .get("count(*)")
                .or_else(|| qcount.result.records[0].get("count"))
                .or_else(|| qcount.result.records[0].get("COUNT(*)"))
                .expect("queue count")
                .display_string(),
            expected_qlen,
            "{label}: queue SELECT COUNT(*) mismatch"
        );
        let hll = exec_sql(rt, "HLL COUNT clientes_unicos")
            .unwrap_or_else(|e| panic!("{label}: hll count failed: {e}"));
        assert_eq!(
            hll.result.records[0]
                .get("count")
                .expect("hll count")
                .display_string(),
            expected_hll,
            "{label}: hll count mismatch"
        );
        let sketch = exec_sql(rt, "SKETCH COUNT popularidade 'racao'")
            .unwrap_or_else(|e| panic!("{label}: sketch count failed: {e}"));
        assert_eq!(
            sketch.result.records[0]
                .get("estimate")
                .expect("sketch estimate")
                .display_string(),
            expected_sketch,
            "{label}: sketch estimate mismatch"
        );
        let f42 = exec_sql(rt, "FILTER CHECK processados 'pedido-42'")
            .unwrap_or_else(|e| panic!("{label}: filter check 42 failed: {e}"));
        assert_eq!(
            f42.result.records[0]
                .get("exists")
                .expect("filter 42 exists")
                .display_string(),
            "true",
            "{label}: filter pedido-42 mismatch"
        );
        let f99 = exec_sql(rt, "FILTER CHECK processados 'pedido-99'")
            .unwrap_or_else(|e| panic!("{label}: filter check 99 failed: {e}"));
        assert_eq!(
            f99.result.records[0]
                .get("exists")
                .expect("filter 99 exists")
                .display_string(),
            expected_p99,
            "{label}: filter pedido-99 mismatch"
        );
    };

    // Every single cluster node must observe identical state across all 5 models.
    for (idx, node) in nodes.iter().enumerate() {
        let rt = node.runtime.clone();
        let label = format!("pre-failover node-{idx}");
        tokio::task::spawn_blocking(move || {
            assert_all_five(&rt, &label, "USD", "3", "5", "7", "true");
        })
        .await
        .expect("join pre-failover check");
    }

    // Kill node-0 and wait for surviving nodes to fail over and accept new mutations.
    let dead = nodes.remove(0);
    let dead_id = dead.node_id.clone();
    dead.kill();

    let failover_deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let rt_check = nodes[0].runtime.clone();
        let ok = tokio::task::spawn_blocking(move || {
            exec_sql(&rt_check, "GET CONFIG preferencias moeda").is_ok()
                && exec_sql(&rt_check, "QUEUE LEN expedicao").is_ok()
                && exec_sql(&rt_check, "HLL COUNT clientes_unicos").is_ok()
                && exec_sql(&rt_check, "SKETCH COUNT popularidade 'racao'").is_ok()
                && exec_sql(&rt_check, "FILTER CHECK processados 'pedido-42'").is_ok()
        })
        .await
        .expect("join failover probe");
        let catalog = nodes[0].coordinator.catalog_snapshot();
        let still_owner = [
            "preferencias",
            "expedicao",
            "clientes_unicos",
            "popularidade",
            "processados",
        ]
        .iter()
        .any(|coll| {
            let cid = CollectionId::new(coll).expect("collection id");
            catalog
                .ranges_for(&cid)
                .any(|r| r.owner().as_str().contains(&dead_id))
        });
        if ok && !still_owner {
            break;
        }
        assert!(
            Instant::now() < failover_deadline,
            "timed out waiting for failover away from {dead_id}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // Mutate all 5 models while degraded (2-of-3 nodes alive) via surviving node-1.
    let rt1 = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || {
        for q in [
            "PUT CONFIG preferencias moeda = 'EUR'",
            "QUEUE POP expedicao",
            "HLL ADD clientes_unicos 'c6'",
            "SKETCH ADD popularidade 'racao' 5",
            "FILTER DELETE processados 'pedido-99'",
        ] {
            exec_sql(&rt1, q).unwrap_or_else(|err| panic!("degraded query `{q}` failed: {err}"));
        }
    })
    .await
    .expect("join degraded writes");

    for (idx, node) in nodes.iter().enumerate() {
        let rt = node.runtime.clone();
        let label = format!("post-failover survivor-{idx}");
        tokio::task::spawn_blocking(move || {
            assert_all_five(&rt, &label, "EUR", "2", "6", "12", "false");
        })
        .await
        .expect("join post-failover check");
    }

    for n in nodes {
        n.kill();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn cluster_scatter_executes_tier_b_approx_aggregates_across_shards() {
    let dir = tempfile::tempdir().expect("tempdir");
    let nodes = boot_three_node_cluster(dir.path(), CommitPolicy::Quorum, 3).await;

    let rt0 = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || {
        exec_sql(
            &rt0,
            "CREATE TABLE kpis (id INTEGER PRIMARY KEY, tenant TEXT, revenue_cents INTEGER)",
        )
        .expect("create kpis");
        for i in 1..=120i64 {
            let tenant = format!("t-{:02}", i % 10);
            exec_sql(
                &rt0,
                &format!(
                    "INSERT INTO kpis (id, tenant, revenue_cents) VALUES ({i}, '{tenant}', {})",
                    i * 100
                ),
            )
            .expect("insert kpi");
        }
    })
    .await
    .expect("join seed");

    // Query from every node (including non-primary scatter legs) and verify
    // ungrouped + grouped Tier B approximate aggregates merge across shards.
    for (idx, node) in nodes.iter().enumerate() {
        let rt = node.runtime.clone();
        tokio::task::spawn_blocking(move || {
            let res = exec_sql(
                &rt,
                "SELECT APPROX_COUNT_DISTINCT(tenant) AS approx_tenants, \
                 APPROX_PERCENTILE(revenue_cents, 0.99) AS p99_rev, \
                 APPROX_TOP_K(tenant, 3) AS top_tenants FROM kpis",
            )
            .unwrap_or_else(|e| panic!("node-{idx} approx query failed: {e}"));
            assert_eq!(res.result.records.len(), 1);
            let row = &res.result.records[0];
            let approx_tenants = match row.get("approx_tenants") {
                Some(Value::Integer(n)) => *n,
                other => panic!("node-{idx} unexpected approx_tenants: {other:?}"),
            };
            assert!(
                (9..=11).contains(&approx_tenants),
                "node-{idx} expected ~10 distinct tenants, got {approx_tenants}"
            );
            let p99 = match row.get("p99_rev") {
                Some(Value::Float(f)) => *f,
                other => panic!("node-{idx} unexpected p99_rev: {other:?}"),
            };
            assert!(
                (11_000.0..=12_000.0).contains(&p99),
                "node-{idx} expected p99 ~11880, got {p99}"
            );
            let top = match row.get("top_tenants") {
                Some(Value::Array(arr)) => arr.len(),
                other => panic!("node-{idx} unexpected top_tenants: {other:?}"),
            };
            assert_eq!(top, 3, "node-{idx} expected 3 top_tenants");

            let grp = exec_sql(
                &rt,
                "SELECT tenant, APPROX_PERCENTILE(revenue_cents, 0.5) AS p50_rev \
                 FROM kpis GROUP BY tenant",
            )
            .unwrap_or_else(|e| panic!("node-{idx} grouped approx query failed: {e}"));
            assert_eq!(grp.result.records.len(), 10);
        })
        .await
        .expect("join verify");
    }

    for n in nodes {
        n.kill();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn cluster_singleflight_coalesces_hot_key_reads_without_stale_reads() {
    let dir = tempfile::tempdir().expect("tempdir");
    let nodes = boot_three_node_cluster(dir.path(), CommitPolicy::Quorum, 3).await;

    let rt0 = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || {
        exec_sql(
            &rt0,
            "CREATE TABLE hot_accounts (id INTEGER PRIMARY KEY, balance INTEGER)",
        )
        .expect("create hot_accounts");
        exec_sql(
            &rt0,
            "INSERT INTO hot_accounts (id, balance) VALUES (42, 100)",
        )
        .expect("insert hot key");
    })
    .await
    .expect("join seed");

    // Fire 24 concurrent readers on every node (covering both local owner and
    // forwarded non-owner ingress paths) and verify exact results + coalescing.
    for round in 0..3usize {
        let expected = 100 + (round as i64) * 50;
        if round > 0 {
            let rt_w = nodes[round % nodes.len()].runtime.clone();
            tokio::task::spawn_blocking(move || {
                exec_sql(
                    &rt_w,
                    &format!("UPDATE hot_accounts SET balance = {expected} WHERE id = 42"),
                )
                .expect("update hot key");
            })
            .await
            .expect("join update");
        }

        let target_rt = nodes[(round + 1) % nodes.len()].runtime.clone();
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(24));
        let mut handles = Vec::new();
        for _ in 0..24 {
            let rt = target_rt.clone();
            let b = std::sync::Arc::clone(&barrier);
            handles.push(std::thread::spawn(move || {
                b.wait();
                let res = exec_sql(&rt, "SELECT balance FROM hot_accounts WHERE id = 42")
                    .expect("hot key select");
                assert_eq!(res.result.records.len(), 1);
                assert_eq!(
                    res.result.records[0].get("balance"),
                    Some(&Value::Integer(expected)),
                    "strict linearizability: every coalesced reader must observe {expected}"
                );
            }));
        }
        for h in handles {
            h.join().expect("reader thread join");
        }
    }

    let total_coalesced: u64 = nodes
        .iter()
        .map(|n| n.coordinator.singleflight_read_metrics().1)
        .sum();
    assert!(
        total_coalesced > 0,
        "expected hot-key storm to coalesce at least some concurrent reads, got 0"
    );

    for n in nodes {
        n.kill();
    }
}

/// A PostgreSQL client that sends plain statements, as `psql` does.
struct PlainPg(TcpStream);

impl PlainPg {
    fn connect(port: u16, user: &str, tenant: Option<&str>) -> Self {
        let stream = TcpStream::connect(("127.0.0.1", port)).expect("connect PostgreSQL");
        stream
            .set_read_timeout(Some(Duration::from_secs(20)))
            .expect("timeout");
        let mut client = Self(stream);
        let mut startup = (3u32 << 16).to_be_bytes().to_vec();
        startup.extend_from_slice(format!("user\0{user}\0database\0reddb\0").as_bytes());
        if let Some(tenant) = tenant {
            startup.extend_from_slice(format!("tenant\0{tenant}\0").as_bytes());
        }
        startup.push(0);
        let length = (startup.len() as u32 + 4).to_be_bytes();
        client.0.write_all(&length).expect("startup length");
        client.0.write_all(&startup).expect("startup");
        loop {
            match client.read() {
                (b'R', body) if body == 3u32.to_be_bytes() => {
                    client.send(b'p', b"b98-test-password\0");
                }
                (b'E', body) => panic!("login of {user}: {}", String::from_utf8_lossy(&body)),
                (b'Z', _) => return client,
                _ => {}
            }
        }
    }

    fn send(&mut self, tag: u8, body: &[u8]) {
        let mut frame = vec![tag];
        frame.extend_from_slice(&(body.len() as u32 + 4).to_be_bytes());
        frame.extend_from_slice(body);
        self.0.write_all(&frame).expect("send");
    }

    fn read(&mut self) -> (u8, Vec<u8>) {
        let mut head = [0u8; 5];
        self.0.read_exact(&mut head).expect("answer");
        let length = u32::from_be_bytes([head[1], head[2], head[3], head[4]]) as usize;
        let mut body = vec![0; length - 4];
        self.0.read_exact(&mut body).expect("answer body");
        (head[0], body)
    }

    /// The command tag, or the error. `rows` go out if the server asks for them.
    fn copy(&mut self, sql: &str, rows: &str) -> Result<String, String> {
        self.send(b'Q', format!("{sql}\0").as_bytes());
        let mut answer = Err("no answer".to_string());
        loop {
            match self.read() {
                (b'G', _) => {
                    self.send(b'd', rows.as_bytes());
                    self.send(b'c', b"");
                }
                (b'C', body) => {
                    answer = Ok(String::from_utf8_lossy(&body)
                        .trim_end_matches('\0')
                        .to_string());
                }
                (b'E', body) => {
                    answer = Err(String::from_utf8_lossy(&body).replace('\0', " "));
                }
                (b'Z', _) => return answer,
                _ => {}
            }
        }
    }

    fn run(&mut self, sql: &str) -> Result<String, String> {
        self.copy(sql, "")
    }

    /// The first column of every row, for a statement with integer parameters
    /// that is prepared as drivers do it.
    fn prepared(&mut self, sql: &str, values: &[i64]) -> Result<Vec<String>, String> {
        let count = (values.len() as u16).to_be_bytes();
        let mut parse = format!(" {sql} ").into_bytes();
        parse.extend_from_slice(&count);
        let mut bind = vec![0, 0, 0, 0];
        bind.extend_from_slice(&count);
        for value in values {
            parse.extend_from_slice(&20u32.to_be_bytes());
            let text = value.to_string();
            bind.extend_from_slice(&(text.len() as u32).to_be_bytes());
            bind.extend_from_slice(text.as_bytes());
        }
        bind.extend_from_slice(&[0, 0]);
        self.send(b'P', &parse);
        self.send(b'B', &bind);
        self.send(b'E', &[0; 5]);
        self.send(b'S', b"");
        let mut answer = Ok(Vec::new());
        loop {
            match self.read() {
                (b'D', body) => {
                    let length = u32::from_be_bytes([body[2], body[3], body[4], body[5]]);
                    let value = &body[6..6 + length as usize];
                    if let Ok(rows) = &mut answer {
                        rows.push(String::from_utf8_lossy(value).to_string());
                    }
                }
                (b'E', body) => {
                    answer = Err(String::from_utf8_lossy(&body).replace(' ', " "));
                }
                (b'Z', _) => return answer,
                _ => {}
            }
        }
    }
}

async fn serve_postgres(runtime: &RedDBRuntime) -> (u16, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind PostgreSQL");
    let address = listener.local_addr().expect("address");
    let runtime = Arc::new(runtime.clone());
    let config = reddb_server::wire::postgres::PgWireConfig {
        bind_addr: address.to_string(),
        ..Default::default()
    };
    let task = tokio::spawn(async move {
        let _ = reddb_server::wire::postgres::start_pg_wire_listener_on(listener, config, runtime)
            .await;
    });
    (address.port(), task)
}

/// Every row of `table` as `id=v`, in the order of the ids.
fn ids_and_values(runtime: &RedDBRuntime, table: &str) -> Vec<String> {
    let answer = exec_sql(runtime, &format!("SELECT id, v FROM {table}")).expect("read");
    let mut rows: Vec<(i64, String)> = answer
        .result
        .records
        .iter()
        .map(|row| {
            let text = match row.get("v") {
                Some(Value::Text(text)) => text.to_string(),
                other => format!("{other:?}"),
            };
            (val_as_i64(row.get("id")).expect("id"), text)
        })
        .collect();
    rows.sort();
    rows.iter().map(|(id, v)| format!("{id}={v}")).collect()
}

/// What this server holds, whoever may read it. A copy can arrive a moment
/// after the confirmation.
fn assert_stored(runtime: &RedDBRuntime, table: &str, wanted: &[String]) {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let mut rows = Vec::new();
        runtime
            .db()
            .store()
            .get_collection(table)
            .expect("table")
            .scan_for_each(None, |entity| {
                if let Some(row) = entity.data.as_row() {
                    let id = val_as_i64(row.get_field("id")).expect("id");
                    let text = match row.get_field("v") {
                        Some(Value::Text(text)) => text.to_string(),
                        other => val_as_i64(other).expect("v").to_string(),
                    };
                    rows.push((id, text));
                }
                true
            });
        rows.sort();
        let rows: Vec<String> = rows.iter().map(|(id, v)| format!("{id}={v}")).collect();
        if rows == wanted {
            return;
        }
        assert!(Instant::now() < deadline, "{table}: {rows:?}");
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// Writes that carry no SQL, over HTTP.
fn direct_http_writes(table: &str, rid: u64) -> Vec<(&'static str, String, &'static str)> {
    let path = |rest: &str| format!("/collections/{table}{rest}");
    vec![
        ("POST", path("/rows"), r#"{"fields":{"id":900,"v":"x"}}"#),
        (
            "POST",
            path("/bulk/rows"),
            r#"{"items":[{"fields":{"id":901,"v":"x"}}]}"#,
        ),
        ("POST", path("/batch"), r#"[{"fields":{"id":902,"v":"x"}}]"#),
        ("POST", path("/documents"), r#"{"body":{"a":1}}"#),
        ("POST", path("/nodes"), r#"{"label":"a","node_type":"x"}"#),
        (
            "POST",
            path("/vectors"),
            r#"{"dense":[1,2,3],"content":"c"}"#,
        ),
        ("PUT", path("/kvs/k"), r#"{"value":"x"}"#),
        ("DELETE", path("/kvs/k"), ""),
        ("POST", path("/kvs/invalidate_tags"), r#"{"tags":["x"]}"#),
        (
            "PATCH",
            path(&format!("/entities/{rid}")),
            r#"{"fields":{"v":"patched"}}"#,
        ),
        ("DELETE", path(&format!("/entities/{rid}")), ""),
        (
            "POST",
            "/collections".to_string(),
            r#"{"name":"b635_made"}"#,
        ),
    ]
}

/// B-635: a write that did not come over `POST /query` changed only what the
/// server that got it holds. The client read "ok".
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn every_write_reaches_all_rows_or_is_refused() {
    use reddb_wire::redwire::MessageKind;

    let dir = tempfile::tempdir().expect("tempdir");
    let nodes = boot_three_node_cluster(dir.path(), CommitPolicy::Quorum, 6).await;
    for (index, node) in nodes.iter().enumerate() {
        let table = format!("w{index}");
        let (pg_port, pg_task) = serve_postgres(&node.runtime).await;
        let (statements, runtime) = (table.clone(), node.runtime.clone());
        let mut pg = tokio::task::spawn_blocking(move || {
            let mut pg = PlainPg::connect(pg_port, "reddb", None);
            let table = statements;
            pg.run(&format!(
                "CREATE TABLE {table} (id BIGINT PRIMARY KEY, v TEXT)"
            ))
            .expect("CREATE TABLE");
            pg.run(&format!(
                "INSERT INTO {table} (id, v) VALUES (1, 'a'), (2, 'a'), (3, 'a'), (4, 'a'), \
                 (5, 'a'), (6, 'a'), (7, 'a'), (8, 'a')"
            ))
            .expect("INSERT of many rows");
            for id in 9..=16 {
                pg.run(&format!("INSERT INTO {table} (id, v) VALUES ({id}, 'a')"))
                    .expect("INSERT of one row");
            }
            assert_eq!(
                pg.run(&format!("UPDATE {table} SET v = 'b' WHERE id > 8")),
                Ok("UPDATE 8".into())
            );
            assert_eq!(
                pg.run(&format!("DELETE FROM {table} WHERE id <= 4")),
                Ok("DELETE 4".into())
            );
            let mut wanted: Vec<String> = (5..=8).map(|id| format!("{id}=a")).collect();
            wanted.extend((9..=16).map(|id| format!("{id}=b")));
            assert_eq!(ids_and_values(&runtime, &table), wanted);
            pg
        })
        .await
        .expect("PostgreSQL");
        for other in &nodes {
            assert!(
                other.runtime.db().store().get_collection(&table).is_some(),
                "a table made over PostgreSQL is missing on {}",
                other.node_id
            );
        }

        // RedWire: what `insert`, `bulkInsert` and `delete` of the clients send.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind redwire");
        let address = listener.local_addr().expect("address");
        let shared = Arc::new(node.runtime.clone());
        let wire_task = tokio::spawn(async move {
            let _ = reddb_server::wire::redwire::start_redwire_listener_on(listener, shared).await;
        });
        let mut wire = redwire_connect_anonymous(address).await;
        let mut correlation = 10;
        let mut ask = async |kind: MessageKind, payload: Vec<u8>| {
            correlation += 1;
            let frame = reddb_wire::redwire::build_request_frame(correlation, kind, payload)
                .expect("frame");
            reddb_wire::redwire::write_frame_async(&mut wire, &frame)
                .await
                .expect("send");
            let answer = reddb_wire::redwire::read_frame_async(&mut wire)
                .await
                .expect("answer");
            (
                answer.kind,
                String::from_utf8_lossy(&answer.payload).into_owned(),
            )
        };
        let many: Vec<String> = (17..=28)
            .map(|id| format!(r#"{{"id":{id},"v":"c"}}"#))
            .collect();
        for body in [
            format!(r#"{{"collection":"{table}","payload":{{"id":29,"v":"c"}}}}"#),
            format!(
                r#"{{"collection":"{table}","payloads":[{}]}}"#,
                many.join(",")
            ),
        ] {
            let (kind, text) = ask(MessageKind::BulkInsert, body.into_bytes()).await;
            assert_eq!(kind, MessageKind::BulkOk, "{text}");
        }
        let (runtime, name) = (node.runtime.clone(), table.clone());
        let rids: Vec<u64> = tokio::task::spawn_blocking(move || {
            exec_sql(&runtime, &format!("SELECT rid FROM {name} WHERE id > 24"))
                .expect("rids")
                .result
                .records
                .iter()
                .map(|row| val_as_i64(row.get("rid")).expect("rid") as u64)
                .collect()
        })
        .await
        .expect("join");
        assert_eq!(rids.len(), 5);
        for rid in &rids[..4] {
            let body = format!(r#"{{"collection":"{table}","id":"{rid}"}}"#);
            let (kind, text) = ask(MessageKind::Delete, body.into_bytes()).await;
            assert_eq!(kind, MessageKind::DeleteOk, "{text}");
        }

        // Without SQL nothing knows the owner, so these are refused.
        let typed =
            reddb_wire::redwire::encode_typed_insert(&reddb_wire::redwire::TypedInsertRequest {
                collection: table.clone(),
                fields: vec![reddb_wire::redwire::TypedInsertField {
                    name: "id".into(),
                    value: reddb_wire::query_with_params::ParamValue::Int(903),
                }],
            })
            .expect("typed insert");
        let (kind, text) = ask(MessageKind::TypedInsert, typed).await;
        assert_eq!(kind, MessageKind::Error, "{text}");
        assert!(text.contains("query()"), "{text}");

        let start = reddb_wire::redwire::encode_bulk_stream_start_payload(&table, &["id", "v"])
            .expect("stream start");
        assert_eq!(
            ask(MessageKind::BulkStreamStart, start).await.0,
            MessageKind::BulkStreamAck
        );
        let rows = reddb_wire::redwire::encode_bulk_stream_rows_payload(
            &[vec![
                reddb_wire::legacy::WireValue::I64(904),
                reddb_wire::legacy::WireValue::Text("x".into()),
            ]],
            2,
        )
        .expect("stream rows");
        let frame = reddb_wire::redwire::build_request_frame(5, MessageKind::BulkStreamRows, rows)
            .expect("frame");
        // Rows have no answer of their own.
        reddb_wire::redwire::write_frame_async(&mut wire, &frame)
            .await
            .expect("send rows");
        let commit =
            reddb_wire::redwire::build_request_frame(6, MessageKind::BulkStreamCommit, Vec::new())
                .expect("frame");
        reddb_wire::redwire::write_frame_async(&mut wire, &commit)
            .await
            .expect("send commit");
        let answer = reddb_wire::redwire::read_frame_async(&mut wire)
            .await
            .expect("answer");
        assert_eq!(answer.kind, MessageKind::Error);

        let (port, runtime, name) = (node.http_port, node.runtime.clone(), table.clone());
        let kept = rids[4];
        tokio::task::spawn_blocking(move || {
            for (method, path, body) in direct_http_writes(&name, kept) {
                let (status, _, text) = http_request(port, method, &path, Some(body));
                assert_eq!(status, 400, "{method} {path}: {text}");
                assert!(text.contains("POST /query"), "{method} {path}: {text}");
            }
            let refused = pg.copy(&format!("COPY {name} (id, v) FROM STDIN"), "905\tx\n");
            assert!(
                refused
                    .as_ref()
                    .is_err_and(|error| error.contains("POST /query")),
                "COPY: {refused:?}"
            );
            // Statements that one server could undo and another not.
            pg.run("BEGIN").expect("BEGIN");
            for id in 906..=909 {
                let refused = pg.run(&format!("INSERT INTO {name} (id, v) VALUES ({id}, 'x')"));
                assert!(refused.is_err(), "a write in a transaction: {refused:?}");
            }
            pg.run("ROLLBACK").expect("ROLLBACK");
            pg.run(&format!("INSERT INTO {name} (id, v) VALUES (30, 'd')"))
                .expect("INSERT after a refused transaction");

            let rows = ids_and_values(&runtime, &name);
            assert_eq!(rows.len(), 12 + 13 - 4 + 1, "{rows:?}");
            assert!(
                rows.iter()
                    .all(|row| row.split('=').next().unwrap().parse::<i64>().unwrap() <= 30),
                "a refused row was stored: {rows:?}"
            );
            // A stream of rows over HTTP makes statements of its own.
            let lines: String = (31..=42)
                .map(|id| format!("{{\"row\":{{\"id\":{id},\"v\":\"e\"}}}}\n"))
                .collect();
            let body = format!(
                "{{\"open\":{{\"target\":\"{name}\",\"columns\":[\"id\",\"v\"]}}}}\n{lines}"
            );
            let (status, _, text) = http_request_as(
                port,
                "POST",
                "/streams/input",
                "application/x-ndjson",
                Some(&body),
            );
            assert_eq!(status, 200, "{text}");
            assert_eq!(
                ids_and_values(&runtime, &name).len(),
                rows.len() + 12,
                "{text}"
            );
            pg.run(&format!("ALTER TABLE {name} ADD COLUMN extra TEXT"))
                .expect("ALTER TABLE");
        })
        .await
        .expect("refusals");
        for other in &nodes {
            let columns = other
                .runtime
                .db()
                .collection_contract(&table)
                .expect("definition")
                .declared_columns
                .len();
            assert_eq!(columns, 3, "ALTER TABLE did not reach {}", other.node_id);
        }
        let (runtime, name) = (node.runtime.clone(), table.clone());
        tokio::task::spawn_blocking(move || {
            PlainPg::connect(pg_port, "reddb", None)
                .run(&format!("DROP TABLE {name}"))
                .expect("DROP TABLE");
            drop(runtime);
        })
        .await
        .expect("drop");
        for other in &nodes {
            assert!(
                other.runtime.db().store().get_collection(&table).is_none(),
                "DROP TABLE did not reach {}",
                other.node_id
            );
        }
        pg_task.abort();
        wire_task.abort();
    }
    for node in nodes {
        node.kill();
    }
}

/// B-919: a prepared read by key over PostgreSQL looked only at the rows of the
/// server that got it, and answered with no row if another one had it. Only as
/// long as the server replayed no change of the others since its start.
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn reads_by_key_find_the_rows_of_other_servers() {
    const ROWS: i64 = 60;
    let dir = tempfile::tempdir().expect("tempdir");
    let nodes = boot_three_node_cluster(dir.path(), CommitPolicy::Quorum, 6).await;
    let (port, runtime) = (nodes[0].http_port, nodes[0].runtime.clone());
    tokio::task::spawn_blocking(move || {
        let one_copy = r#"{"collection":"part","replication_factor":1}"#;
        let path = "/cluster/tiering/policy";
        let (status, _, body) = http_request(port, "POST", path, Some(one_copy));
        assert_eq!(status, 200, "{body}");
        for sql in [
            "CREATE TABLE part (id BIGINT PRIMARY KEY, grp BIGINT NOT NULL, n BIGINT NOT NULL)",
            "CREATE INDEX part_grp ON part (grp, n)",
        ] {
            exec_sql(&runtime, sql).expect(sql);
        }
        for id in 1..=ROWS {
            let sql = format!("INSERT INTO part (id, grp, n) VALUES ({id}, 7, {id})");
            exec_sql(&runtime, &sql).expect("row");
        }
    })
    .await
    .expect("table");
    let hold_a_part = nodes.iter().filter(|node| {
        let table = node.runtime.db().store().get_collection("part");
        table.expect("table").count() < ROWS as usize
    });
    assert!(hold_a_part.count() >= 2, "every server has every row");
    for node in &nodes {
        let (pg_port, pg_task) = serve_postgres(&node.runtime).await;
        let (name, http_port) = (node.node_id.clone(), node.http_port);
        tokio::task::spawn_blocking(move || {
            let mut pg = PlainPg::connect(pg_port, "reddb", None);
            for id in 1..=ROWS {
                let row = Ok(vec![id.to_string()]);
                let sql = "SELECT n FROM part WHERE id = $1";
                assert_eq!(pg.prepared(sql, &[id]), row, "{name}, prepared");
                let sql = format!("SELECT n FROM part WHERE id = {id}");
                assert_eq!(pg.run(&sql), Ok("SELECT 1".into()), "{name}, plain, {id}");
                let body = format!(
                    r#"{{"query":"SELECT n AS found FROM part WHERE id = $1","params":[{id}]}}"#
                );
                let (status, _, body) = http_request(http_port, "POST", "/query", Some(&body));
                assert_eq!(status, 200, "{body}");
                assert!(body.contains(&format!(r#""found":{id}"#)), "{name}: {body}");
            }
            let sql = "SELECT n FROM part WHERE grp = $1 AND n BETWEEN $2 AND $3                        ORDER BY n ASC LIMIT 100";
            let wanted: Vec<String> = (11..=50).map(|n| n.to_string()).collect();
            assert_eq!(pg.prepared(sql, &[7, 11, 50]), Ok(wanted), "{name}, range");
        })
        .await
        .expect("reads");
        pg_task.abort();
    }
    for node in nodes {
        node.kill();
    }
}

/// A plain statement over PostgreSQL runs with the rights and the tenant of its
/// connection, on whichever server the row lives.
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn plain_postgres_statements_keep_the_rights_of_the_connection() {
    let dir = tempfile::tempdir().expect("tempdir");
    let nodes = boot_three_node_cluster_with_lease_and_auth(
        dir.path(),
        CommitPolicy::Quorum,
        6,
        2500,
        2200,
        true,
    )
    .await;
    let runtime = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || {
        for sql in [
            "CREATE TABLE plain (id BIGINT PRIMARY KEY, v TEXT)",
            "CREATE TABLE owned (id BIGINT PRIMARY KEY, tenant_id TEXT, v TEXT) TENANT BY (tenant_id)",
            "CREATE TABLE small (id BIGINT PRIMARY KEY, v BIGINT)",
            "CREATE POLICY small_only ON small FOR INSERT USING (v < 10)",
            "ALTER TABLE small ENABLE ROW LEVEL SECURITY",
        ] {
            exec_sql(&runtime, sql).expect(sql);
        }
    })
    .await
    .expect("tables");
    for node in &nodes {
        node.runtime
            .auth_store()
            .expect("auth store")
            .create_user_in_tenant(
                Some("globex"),
                "b635_other_tenant",
                "b98-test-password",
                reddb_server::auth::Role::Write,
            )
            .expect("a user of another tenant");
    }
    let (port, task) = serve_postgres(&nodes[0].runtime).await;
    let runtime = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || {
        let mut writer = PlainPg::connect(port, "b98_writer", None);
        let mut reader = PlainPg::connect(port, "b98_reader", None);
        let mut acme = PlainPg::connect(port, "b98_tenant_writer", Some("acme"));
        let mut globex = PlainPg::connect(port, "b635_other_tenant", Some("globex"));
        for id in 1..=12 {
            globex
                .run(&format!(
                    "INSERT INTO owned (id, tenant_id, v) VALUES ({id}, 'globex', 'theirs')"
                ))
                .expect("rows of another tenant");
        }
        for id in 1..=12 {
            writer
                .run(&format!("INSERT INTO plain (id, v) VALUES ({id}, 'a')"))
                .expect("a user who may write");
            for sql in [
                format!("INSERT INTO plain (id, v) VALUES ({}, 'x')", id + 100),
                format!("UPDATE plain SET v = 'x' WHERE id = {id}"),
                format!("DELETE FROM plain WHERE id = {id}"),
            ] {
                assert!(reader.run(&sql).is_err(), "a user who may only read: {sql}");
            }

            acme.run(&format!(
                "INSERT INTO owned (id, tenant_id, v) VALUES ({}, 'acme', 'ours')",
                id + 100
            ))
            .expect("a row of the own tenant");
            let foreign = format!(
                "INSERT INTO owned (id, tenant_id, v) VALUES ({}, 'globex', 'x')",
                id + 200
            );
            assert!(acme.run(&foreign).is_err(), "{foreign}");
            // Refused, or no row to change: both are right.
            for sql in [
                format!("UPDATE owned SET v = 'x' WHERE id = {id}"),
                format!("DELETE FROM owned WHERE id = {id}"),
            ] {
                let _ = acme.run(&sql);
            }

            writer
                .run(&format!("INSERT INTO small (id, v) VALUES ({id}, 7)"))
                .expect("a row that the policy allows");
            let large = format!("INSERT INTO small (id, v) VALUES ({}, 70)", id + 100);
            assert!(writer.run(&large).is_err(), "{large}");
        }
        assert_eq!(
            acme.run("UPDATE owned SET v = 'changed'"),
            Ok("UPDATE 12".into())
        );
        let _ = acme.run("DELETE FROM owned WHERE v = 'theirs'");
        let wanted: Vec<String> = (1..=12).map(|id| format!("{id}=a")).collect();
        assert_eq!(ids_and_values(&runtime, "plain"), wanted);
        let theirs = (1..=12).map(|id| format!("{id}=theirs"));
        let ours = (101..=112).map(|id| format!("{id}=changed"));
        assert_stored(&runtime, "owned", &theirs.chain(ours).collect::<Vec<_>>());
        let small: Vec<String> = (1..=12).map(|id| format!("{id}=7")).collect();
        assert_stored(&runtime, "small", &small);
    })
    .await
    .expect("statements");
    task.abort();
    for node in nodes {
        node.kill();
    }
}

/// `SELECT` on one table over PostgreSQL gives every row or an error, never a
/// part of them.
/// With one snapshot for the transaction, as after a plain `BEGIN`, the rows
/// must all be on this server.
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn postgres_reads_give_every_row_or_an_error() {
    let dir = tempfile::tempdir().expect("tempdir");
    let nodes = boot_three_node_cluster(dir.path(), CommitPolicy::Quorum, 6).await;
    let port = nodes[0].http_port;
    let (status, _, body) = tokio::task::spawn_blocking(move || {
        let policy = r#"{"collection":"two","replication_factor":2}"#;
        http_request(port, "POST", "/cluster/tiering/policy", Some(policy))
    })
    .await
    .expect("policy");
    assert_eq!(status, 200, "{body}");
    let deadline = Instant::now() + Duration::from_secs(5);
    while !nodes
        .iter()
        .all(|node| node.coordinator.tiering_policies().len() == 1)
    {
        assert!(Instant::now() < deadline, "the policy did not arrive");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let wanted: Vec<String> = (1..=30).map(|id| format!("{id}=a")).collect();
    let runtimes: Vec<RedDBRuntime> = nodes.iter().map(|node| node.runtime.clone()).collect();
    let rows = wanted.clone();
    tokio::task::spawn_blocking(move || {
        for table in ["three", "two"] {
            exec_sql(
                &runtimes[0],
                &format!("CREATE TABLE {table} (id BIGINT PRIMARY KEY, v TEXT)"),
            )
            .expect("CREATE TABLE");
            for id in 1..=30 {
                exec_sql(
                    &runtimes[0],
                    &format!("INSERT INTO {table} (id, v) VALUES ({id}, 'a')"),
                )
                .expect("INSERT");
            }
        }
        for runtime in &runtimes {
            assert_stored(runtime, "three", &rows);
        }
    })
    .await
    .expect("tables");

    for (server, node) in nodes.iter().enumerate() {
        let (pg_port, task) = serve_postgres(&node.runtime).await;
        let writer = nodes[(server + 1) % 3].runtime.clone();
        let own = node.runtime.clone();
        tokio::task::spawn_blocking(move || {
            let mut pg = PlainPg::connect(pg_port, "reddb", None);
            // Each earlier server added one row to `three`.
            let rows = 30 + server;
            for begin in [None, Some("BEGIN ISOLATION LEVEL READ COMMITTED")] {
                if let Some(begin) = begin {
                    pg.run(begin).expect(begin);
                }
                for (table, count) in [("three", rows), ("two", 30)] {
                    let read = pg.run(&format!("SELECT id, v FROM {table}"));
                    assert_eq!(read, Ok(format!("SELECT {count}")), "{table} {begin:?}");
                }
                for table in ["three", "two"] {
                    for id in 1..=6 {
                        let read = pg.run(&format!("SELECT id, v FROM {table} WHERE id = {id}"));
                        assert_eq!(read, Ok("SELECT 1".to_string()), "{table} {id} {begin:?}");
                    }
                }
                if begin.is_some() {
                    pg.run("COMMIT").expect("COMMIT");
                }
            }
            for level in ["", "REPEATABLE READ", "SERIALIZABLE"] {
                let begin = match level {
                    "" => "BEGIN".to_string(),
                    level => format!("BEGIN ISOLATION LEVEL {level}"),
                };
                pg.run(&begin).expect("BEGIN");
                for sql in [
                    "SELECT id, v FROM three",
                    "SELECT id FROM three WHERE id IN (SELECT id FROM three)",
                    "WITH all_rows AS (SELECT id FROM three) SELECT id FROM all_rows",
                ] {
                    assert_eq!(pg.run(sql), Ok(format!("SELECT {rows}")), "{level} {sql}");
                }
                for id in 1..=6 {
                    let read = pg.run(&format!("SELECT id, v FROM three WHERE id = {id}"));
                    assert_eq!(read, Ok("SELECT 1".to_string()), "{id} {level}");
                }
                if level == "SERIALIZABLE" {
                    // The transaction keeps its first view.
                    let id = 101 + server;
                    exec_sql(
                        &writer,
                        &format!("INSERT INTO three (id, v) VALUES ({id}, 'a')"),
                    )
                    .expect("INSERT of another client");
                    let mut now: Vec<String> = (1..=30).map(|id| format!("{id}=a")).collect();
                    now.extend((101..=id).map(|id| format!("{id}=a")));
                    assert_stored(&own, "three", &now);
                    let read = pg.run("SELECT id, v FROM three");
                    assert_eq!(read, Ok(format!("SELECT {rows}")), "{level}");
                }
                pg.run("COMMIT").expect("COMMIT");

                // One table that is only partly here is enough to refuse.
                for sql in [
                    "SELECT id, v FROM two",
                    "SELECT id FROM three WHERE id IN (SELECT id FROM two)",
                    "SELECT id FROM three WHERE id NOT IN (SELECT id FROM two)",
                ] {
                    pg.run(&begin).expect("BEGIN");
                    let refused = pg.run(sql).expect_err(sql);
                    assert!(refused.contains("READ COMMITTED"), "{sql}: {refused}");
                    pg.run("ROLLBACK").expect("ROLLBACK");
                }

                let mut refusals = 0;
                for id in 1..=30 {
                    pg.run(&begin).expect("BEGIN");
                    match pg.run(&format!("SELECT id, v FROM two WHERE id = {id}")) {
                        Ok(read) => assert_eq!(read, "SELECT 1", "{id} {level}"),
                        Err(refused) => {
                            assert!(refused.contains("READ COMMITTED"), "{refused}");
                            refusals += 1;
                        }
                    }
                    pg.run("ROLLBACK").expect("ROLLBACK");
                }
                assert!((1..30).contains(&refusals), "{refusals} {level}");
            }
        })
        .await
        .expect("reads");
        task.abort();
    }
    for node in nodes {
        node.kill();
    }
}

/// A statement that needs every row of a table on one server is refused when
/// the table has fewer copies than the cluster has servers (B-676). It read the
/// rows that the asked server had, and a `DELETE` removed rows because of that.
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn no_statement_takes_a_part_of_a_table_for_the_whole() {
    let dir = tempfile::tempdir().expect("tempdir");
    let nodes = boot_three_node_cluster(dir.path(), CommitPolicy::Quorum, 6).await;
    let port = nodes[0].http_port;
    tokio::task::spawn_blocking(move || {
        for table in ["part", "other_part"] {
            let policy = format!(r#"{{"collection":"{table}","replication_factor":2}}"#);
            let (status, _, body) =
                http_request(port, "POST", "/cluster/tiering/policy", Some(&policy));
            assert_eq!(status, 200, "{body}");
        }
    })
    .await
    .expect("policies");
    let deadline = Instant::now() + Duration::from_secs(5);
    while !nodes
        .iter()
        .all(|node| node.coordinator.tiering_policies().len() == 2)
    {
        assert!(Instant::now() < deadline, "the policies did not arrive");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let runtimes: Vec<RedDBRuntime> = nodes.iter().map(|node| node.runtime.clone()).collect();
    tokio::task::spawn_blocking(move || {
        let first = &runtimes[0];
        for table in ["whole", "other_whole", "part", "other_part"] {
            let sql = format!("CREATE TABLE {table} (id BIGINT PRIMARY KEY, n BIGINT, v TEXT)");
            exec_sql(first, &sql).expect("CREATE TABLE");
            for id in 1..=30 {
                let n = 31 - id;
                let sql = format!("INSERT INTO {table} (id, n, v) VALUES ({id}, {n}, 'a')");
                exec_sql(first, &sql).expect("INSERT");
            }
        }
        exec_sql(first, "CREATE VIEW seen AS SELECT id FROM part").expect("CREATE VIEW");
        let rows: Vec<String> = (1..=30).map(|id| format!("{id}=a")).collect();
        for runtime in &runtimes {
            for table in ["whole", "other_whole"] {
                assert_stored(runtime, table, &rows);
            }
        }

        for (server, runtime) in runtimes.iter().enumerate() {
            let refused = [
                "SELECT a.id FROM whole a JOIN part b ON a.id = b.id",
                "SELECT a.id FROM part a LEFT JOIN whole b ON a.id = b.id",
                "SELECT a.id FROM part a JOIN other_part b ON a.id = b.id",
                "WITH w AS (SELECT id FROM part) SELECT id FROM w",
                "SELECT id FROM (SELECT id FROM part) d",
                "SELECT id FROM whole UNION ALL SELECT id FROM part",
                "SELECT id FROM seen",
                "SELECT id FROM whole WHERE 30 = (SELECT COUNT(*) FROM part)",
                "SELECT id, (SELECT COUNT(*) FROM part) AS c FROM whole",
                "SELECT id FROM whole WHERE id IN (SELECT n FROM part)",
                "SELECT id FROM part WHERE id NOT IN (SELECT n FROM other_part)",
                "SELECT id FROM part WHERE EXISTS (SELECT 1 FROM other_part)",
                "DELETE FROM whole WHERE id = 3 AND 30 > (SELECT COUNT(*) FROM part)",
                "DELETE FROM part WHERE id = 3 AND id NOT IN (SELECT n FROM other_part)",
            ];
            for sql in refused {
                let error = exec_sql(runtime, sql).expect_err(sql).to_string();
                assert!(
                    error.contains("part` on one server"),
                    "{server}: {sql}: {error}"
                );
            }
            for (sql, count) in [
                ("SELECT id FROM part", 30),
                ("SELECT a.id FROM whole a JOIN other_whole b ON a.id = b.id", 30),
                ("WITH w AS (SELECT id FROM whole) SELECT id FROM w", 30),
                (
                    "SELECT id FROM part WHERE id IN (SELECT n FROM whole) AND n > 5",
                    25,
                ),
                // The same key places both tables, so the partners are together.
                (
                    "SELECT id FROM part WHERE id IN (SELECT id FROM other_part WHERE n > 5)",
                    25,
                ),
                (
                    "SELECT id FROM part WHERE id NOT IN (SELECT id FROM other_part WHERE n > 5)",
                    5,
                ),
                (
                    "SELECT id FROM part a WHERE EXISTS (SELECT 1 FROM other_part b WHERE b.id = a.id AND b.n > 5)",
                    25,
                ),
                (
                    "SELECT id FROM part a WHERE NOT EXISTS (SELECT 1 FROM other_part b WHERE b.id = a.id AND b.n > 5)",
                    5,
                ),
                (
                    "SELECT id FROM part WHERE id = 3 AND id IN (SELECT id FROM other_part)",
                    1,
                ),
            ] {
                let found = exec_sql(runtime, sql).expect(sql).result.records.len();
                assert_eq!(found, count, "{server}: {sql}");
            }
        }
        for table in ["whole", "part"] {
            let sql = format!("SELECT id FROM {table}");
            assert_eq!(exec_sql(first, &sql).expect(&sql).result.records.len(), 30);
        }
    })
    .await
    .expect("statements");
    for node in nodes {
        node.kill();
    }
}

/// A window function and `DISTINCT` compare rows of the whole table. Each server
/// did that for its own rows only (B-678).
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn a_window_function_sees_the_rows_of_every_server() {
    let dir = tempfile::tempdir().expect("tempdir");
    let nodes = boot_three_node_cluster(dir.path(), CommitPolicy::Quorum, 6).await;
    let port = nodes[0].http_port;
    tokio::task::spawn_blocking(move || {
        let policy = r#"{"collection":"part","replication_factor":2}"#;
        let (status, _, body) = http_request(port, "POST", "/cluster/tiering/policy", Some(policy));
        assert_eq!(status, 200, "{body}");
    })
    .await
    .expect("policy");
    let deadline = Instant::now() + Duration::from_secs(5);
    while !nodes
        .iter()
        .all(|node| node.coordinator.tiering_policies().len() == 1)
    {
        assert!(Instant::now() < deadline, "the policy did not arrive");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let runtimes: Vec<RedDBRuntime> = nodes.iter().map(|node| node.runtime.clone()).collect();
    tokio::task::spawn_blocking(move || {
        let first = &runtimes[0];
        for table in ["whole", "part"] {
            let sql = format!("CREATE TABLE {table} (id BIGINT PRIMARY KEY, n BIGINT, v TEXT)");
            exec_sql(first, &sql).expect("CREATE TABLE");
            for id in 1..=30 {
                let n = id % 3;
                let sql = format!("INSERT INTO {table} (id, n, v) VALUES ({id}, {n}, 'a')");
                exec_sql(first, &sql).expect("INSERT");
            }
        }
        let rows: Vec<String> = (1..=30).map(|id| format!("{id}=a")).collect();
        for runtime in &runtimes {
            assert_stored(runtime, "whole", &rows);
        }
        let read = |runtime: &RedDBRuntime, sql: &str| -> Vec<(i64, i64)> {
            let mut rows: Vec<_> = exec_sql(runtime, sql)
                .expect(sql)
                .result
                .records
                .iter()
                .map(|row| {
                    let value = |name| val_as_i64(row.get(name)).unwrap_or(-1);
                    (value("id"), value("w"))
                })
                .collect();
            rows.sort_unstable();
            rows
        };
        let expected = |w: &dyn Fn(i64) -> i64| -> Vec<(i64, i64)> {
            (1..=30).map(|id| (id, w(id))).collect()
        };
        for (server, runtime) in runtimes.iter().enumerate() {
            for (sql, wanted) in [
                (
                    "SELECT id, ROW_NUMBER() OVER (ORDER BY id) AS w FROM whole",
                    expected(&|id| id),
                ),
                (
                    "SELECT id, ROW_NUMBER() OVER (PARTITION BY n ORDER BY id) AS w FROM whole",
                    expected(&|id| (id + 2) / 3),
                ),
                (
                    "SELECT id, COUNT(*) OVER () AS w FROM whole WHERE id > 0",
                    expected(&|_| 30),
                ),
                (
                    "SELECT id, LAG(id) OVER (ORDER BY id) AS w FROM whole WHERE id > 1",
                    (2..=30)
                        .map(|id| (id, if id == 2 { -1 } else { id - 1 }))
                        .collect(),
                ),
            ] {
                assert_eq!(read(runtime, sql), wanted, "{server}: {sql}");
            }
            for (sql, count) in [
                ("SELECT DISTINCT n FROM whole", 3),
                ("SELECT DISTINCT n, v FROM whole WHERE n > 0", 2),
                ("SELECT DISTINCT ON (n) n, id FROM whole ORDER BY n, id", 3),
                // The key places the rows, so each server can answer for its own.
                ("SELECT DISTINCT id, n FROM part", 30),
                ("SELECT DISTINCT * FROM part", 30),
                (
                    "SELECT id, ROW_NUMBER() OVER (PARTITION BY id ORDER BY n) AS w FROM part",
                    30,
                ),
                (
                    "SELECT id, ROW_NUMBER() OVER (ORDER BY id) AS w FROM part WHERE id = 7",
                    1,
                ),
            ] {
                let found = exec_sql(runtime, sql).expect(sql).result.records.len();
                assert_eq!(found, count, "{server}: {sql}");
            }
            for sql in [
                "SELECT id, ROW_NUMBER() OVER (ORDER BY id) AS w FROM part",
                "SELECT id, COUNT(*) OVER (PARTITION BY n) AS w FROM part",
                "SELECT DISTINCT n FROM part",
                "SELECT DISTINCT ON (n) n, id FROM part ORDER BY n, id",
            ] {
                let error = exec_sql(runtime, sql).expect_err(sql).to_string();
                assert!(
                    error.contains("every row of `part` on one server"),
                    "{server}: {sql}: {error}"
                );
            }
        }
    })
    .await
    .expect("statements");
    for node in nodes {
        node.kill();
    }
}

/// Outside a cluster nothing of this is refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn writes_without_sql_work_outside_a_cluster() {
    use reddb_server::replication::ReplicationConfig;

    let dir = tempfile::tempdir().expect("tempdir");
    for (name, primary) in [("single", false), ("primary", true)] {
        let mut options = RedDBOptions::persistent(dir.path().join(name).join("data.rdb"));
        std::fs::create_dir_all(dir.path().join(name)).expect("folder");
        if primary {
            options = options.with_replication(ReplicationConfig::primary());
        }
        let runtime = tokio::task::spawn_blocking(move || RedDBRuntime::with_options(options))
            .await
            .expect("join")
            .expect("open");
        let (listener, port) = bind_free_tcp();
        let server = RedDBServer::with_options(
            runtime.clone(),
            ServerOptions {
                bind_addr: format!("127.0.0.1:{port}"),
                ..ServerOptions::default()
            },
        );
        let _http = server.serve_in_background_on(listener);
        let (pg_port, task) = serve_postgres(&runtime).await;
        tokio::task::spawn_blocking(move || {
            let mut pg = PlainPg::connect(pg_port, "reddb", None);
            pg.run("CREATE TABLE t (id BIGINT PRIMARY KEY, v TEXT)")
                .expect("CREATE TABLE");
            pg.run("INSERT INTO t (id, v) VALUES (1, 'a'), (2, 'a')")
                .expect("INSERT");
            pg.copy("COPY t (id, v) FROM STDIN", "3\ta\n4\ta\n")
                .expect("COPY");
            pg.run("BEGIN").expect("BEGIN");
            pg.run("INSERT INTO t (id, v) VALUES (5, 'a')")
                .expect("INSERT in a transaction");
            pg.run("COMMIT").expect("COMMIT");
            for (path, body) in [
                ("/collections/t/rows", r#"{"fields":{"id":6,"v":"a"}}"#),
                (
                    "/collections/t/bulk/rows",
                    r#"{"items":[{"fields":{"id":7,"v":"a"}}]}"#,
                ),
                ("/collections", r#"{"name":"made"}"#),
            ] {
                let (status, _, text) = http_request(port, "POST", path, Some(body));
                assert_eq!(status, 200, "{name} {path}: {text}");
            }
            let wanted: Vec<String> = (1..=7).map(|id| format!("{id}=a")).collect();
            assert_eq!(ids_and_values(&runtime, "t"), wanted, "{name}");
        })
        .await
        .expect("statements");
        task.abort();
    }
}
