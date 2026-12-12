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

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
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
use reddb_server::runtime::query_request::{PreparedRegistry, QueryRequest, QueryRequestExecutor};
use reddb_server::runtime::{OwnedQueryResult, RedDBRuntime};
use reddb_server::server::{RedDBServer, ServerOptions};
use reddb_types::Value;
use reddb_wire::legacy::WireValue;
use reddb_wire::redwire::{
    decode_bulk_ok_count_payload, encode_bulk_binary_payload, encode_execute_prepared_payload,
    encode_frame, encode_prepare_payload, handshake::Hello, read_frame_async, Frame, MessageKind,
    REDWIRE_MAGIC,
};
use reddb_wire::replication::{ChangeOperation, ChangeRecord};
use tokio::io::AsyncWriteExt;

const HOUR_NS: i64 = 3_600_000_000_000;

fn bind_free_tcp() -> (TcpListener, u16) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    let port = listener.local_addr().expect("local addr").port();
    (listener, port)
}

fn exec_sql(
    runtime: &RedDBRuntime,
    sql: &str,
) -> Result<OwnedQueryResult, reddb_server::api::RedDBError> {
    let prepared = PreparedRegistry::new();
    QueryRequestExecutor::new(runtime, &prepared).execute(QueryRequest::sql(sql, Vec::new()))
}

async fn run_sql(runtime: &RedDBRuntime, sql: impl Into<String>) -> OwnedQueryResult {
    let rt = runtime.clone();
    let sql = sql.into();
    tokio::task::spawn_blocking(move || {
        exec_sql(&rt, &sql).unwrap_or_else(|e| panic!("{sql}: {e}"))
    })
    .await
    .expect("join sql")
}

async fn run_sql_batch(runtime: &RedDBRuntime, stmts: Vec<String>) {
    let rt = runtime.clone();
    tokio::task::spawn_blocking(move || {
        for sql in stmts {
            exec_sql(&rt, &sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
        }
    })
    .await
    .expect("join sql batch");
}

async fn wait_until(timeout: Duration, step: Duration, mut pred: impl FnMut() -> bool) -> bool {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if pred() {
            return true;
        }
        tokio::time::sleep(step).await;
    }
    pred()
}

fn http_request(port: u16, method: &str, path: &str, body: Option<&str>) -> (u16, String, String) {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).expect("connect http");
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .expect("timeout");
    let payload = body.unwrap_or("");
    let req = format!(
        "{method} {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{payload}",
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

async fn http_req_async(
    port: u16,
    method: &'static str,
    path: &'static str,
    body: Option<String>,
) -> (u16, String, String) {
    tokio::task::spawn_blocking(move || http_request(port, method, path, body.as_deref()))
        .await
        .expect("join http")
}

struct LiveClusterNode {
    node_id: String,
    grpc_port: u16,
    grpc_addr: String,
    http_port: u16,
    db_path: PathBuf,
    runtime: RedDBRuntime,
    supervisor: Arc<SupervisorNode>,
    coordinator: Arc<LiveClusterCoordinator>,
    grpc_task: tokio::task::JoinHandle<()>,
    _http_thread: Option<std::thread::JoinHandle<std::io::Result<()>>>,
}

impl LiveClusterNode {
    fn kill(self) {
        self.supervisor.stop();
        self.grpc_task.abort();
        drop(self.runtime);
    }

    async fn shutdown(self) {
        self.supervisor.stop();
        self.grpc_task.abort();
        let _ = self.grpc_task.await;
        drop(self.coordinator);
        drop(self.supervisor);
        drop(self.runtime);
        // Allow OS TCP listener & Windows file handle cleanup before re-binding.
        tokio::time::sleep(Duration::from_millis(120)).await;
    }
}

fn kill_all(nodes: Vec<LiveClusterNode>) {
    for n in nodes {
        n.kill();
    }
}

struct NodeBootCfg {
    cluster_name: &'static str,
    ranges_per_collection: usize,
    commit_policy: CommitPolicy,
    timings: (u64, u64, u64, u64, u64),
    failover_unreachable_ms: u64,
}

async fn spawn_cluster_node(
    node_id: String,
    grpc_l: TcpListener,
    grpc_port: u16,
    http: Option<(TcpListener, u16)>,
    db_path: PathBuf,
    peers: Vec<ClusterPeerInfo>,
    cfg: &NodeBootCfg,
) -> LiveClusterNode {
    let grpc_addr = format!("http://127.0.0.1:{grpc_port}");
    let (http_port, http_addr, http_l) = match http {
        Some((l, p)) => (p, format!("http://127.0.0.1:{p}"), Some(l)),
        None => (0, String::new(), None),
    };
    std::fs::create_dir_all(db_path.parent().expect("node dir")).expect("mkdir node dir");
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
    let (hb, elect, jitter, lease, margin) = cfg.timings;
    let sup_cfg = SupervisorConfig::from_failover_profile(
        node_id.clone(),
        grpc_addr.clone(),
        sup_peers,
        FailoverProfile::AGGRESSIVE,
    )
    .with_mode(SupervisorMode::ShardedCluster)
    .with_timings(hb, elect, jitter, lease, margin);
    let supervisor = SupervisorNode::new_data(runtime.clone(), sup_cfg);

    let cluster_cfg = ClusterConfig::new(
        cfg.cluster_name,
        node_id.clone(),
        grpc_addr.clone(),
        http_addr,
        String::new(),
        peers,
    )
    .with_replication_factor(3)
    .with_ranges_per_collection(cfg.ranges_per_collection)
    .with_default_commit_policy(cfg.commit_policy)
    .with_failover_unreachable_ms(cfg.failover_unreachable_ms);

    let coordinator = LiveClusterCoordinator::new(cluster_cfg, Arc::clone(&supervisor));
    coordinator.attach_runtime(runtime.clone(), tokio::runtime::Handle::current());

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
    let grpc_task = tokio::spawn(async move {
        let _ = grpc_server.serve_on(grpc_l).await;
    });

    let http_thread = http_l.map(|l| {
        RedDBServer::with_options(
            runtime.clone(),
            ServerOptions {
                bind_addr: format!("127.0.0.1:{http_port}"),
                ..ServerOptions::default()
            },
        )
        .serve_in_background_on(l)
    });

    LiveClusterNode {
        node_id,
        grpc_port,
        grpc_addr,
        http_port,
        db_path,
        runtime,
        supervisor,
        coordinator,
        grpc_task,
        _http_thread: http_thread,
    }
}

async fn boot_three_node_cluster(
    dir: &Path,
    commit_policy: CommitPolicy,
    ranges_per_collection: usize,
) -> Vec<LiveClusterNode> {
    let mut listeners = Vec::new();
    let mut peers = Vec::new();
    for idx in 1..=3 {
        let (grpc_l, grpc_port) = bind_free_tcp();
        let (http_l, http_port) = bind_free_tcp();
        let node_id = format!("node-{idx}");
        peers.push(ClusterPeerInfo::data(
            node_id.clone(),
            format!("http://127.0.0.1:{grpc_port}"),
            format!("http://127.0.0.1:{http_port}"),
            String::new(),
        ));
        listeners.push((node_id, grpc_l, grpc_port, http_l, http_port));
    }

    let cfg = NodeBootCfg {
        cluster_name: "e2e-cluster",
        ranges_per_collection,
        commit_policy,
        timings: (40, 360, 80, 2500, 2200),
        failover_unreachable_ms: 650,
    };
    let mut nodes = Vec::with_capacity(3);
    for (node_id, grpc_l, grpc_port, http_l, http_port) in listeners {
        let db_path = dir.join(&node_id).join("data.rdb");
        nodes.push(
            spawn_cluster_node(
                node_id,
                grpc_l,
                grpc_port,
                Some((http_l, http_port)),
                db_path,
                peers.clone(),
                &cfg,
            )
            .await,
        );
    }

    // Wait for all 3 nodes to establish heartbeat quorum AND receive an active
    // cluster lease before tests begin firing multi-writer requests.
    let ready = wait_until(Duration::from_secs(15), Duration::from_millis(25), || {
        nodes.iter().any(|n| {
            n.supervisor.is_control_leader() && n.supervisor.handle_status().peers_reachable >= 2
        }) && nodes.iter().all(|n| n.supervisor.has_valid_cluster_lease())
    })
    .await;
    assert!(
        ready,
        "cluster supervisor leader must reach both peers and grant leases before tests start"
    );
    nodes
}

async fn boot_fourth_node(
    nodes: &mut Vec<LiveClusterNode>,
    dir: &Path,
    cfg: &NodeBootCfg,
) -> (ClusterPeerInfo, u16) {
    let (grpc4_l, grpc4_port) = bind_free_tcp();
    let (http4_l, http4_port) = bind_free_tcp();
    let peer4 = ClusterPeerInfo::data(
        "node-4",
        format!("http://127.0.0.1:{grpc4_port}"),
        format!("http://127.0.0.1:{http4_port}"),
        "",
    );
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
    let node4 = spawn_cluster_node(
        "node-4".into(),
        grpc4_l,
        grpc4_port,
        Some((http4_l, http4_port)),
        dir.join("node-4").join("data.rdb"),
        all_four_peers,
        cfg,
    )
    .await;
    nodes.push(node4);
    (peer4, http4_port)
}

async fn create_and_wait_ranges(nodes: &[LiveClusterNode], ddl: &str, expected_ranges: usize) {
    run_sql(&nodes[0].runtime, ddl).await;
    wait_until(Duration::from_secs(3), Duration::from_millis(20), || {
        nodes
            .iter()
            .all(|n| n.coordinator.catalog_snapshot().range_count() >= expected_ranges)
    })
    .await;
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

fn val_as_i64(val: Option<&Value>) -> Option<i64> {
    match val? {
        Value::Integer(n) | Value::BigInt(n) => Some(*n),
        Value::UnsignedInteger(u) => Some(*u as i64),
        _ => None,
    }
}

fn val_as_f64(val: Option<&Value>, label: &str) -> f64 {
    match val {
        Some(Value::Float(f)) => *f,
        other => panic!("expected Float {label}, got {other:?}"),
    }
}

fn read_first_i64(runtime: &RedDBRuntime, sql: &str) -> i64 {
    let res = exec_sql(runtime, sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    let first = res.result.records.first().expect("count row");
    for (_k, v) in first.iter_fields() {
        if let Some(n) = val_as_i64(Some(v)) {
            return n;
        }
    }
    panic!("no integer column in result: {:?}", res.result.records);
}

fn read_count_star(runtime: &RedDBRuntime, table: &str) -> i64 {
    read_first_i64(runtime, &format!("SELECT COUNT(*) FROM {table}"))
}

async fn count_star_async(runtime: &RedDBRuntime, table: &str) -> i64 {
    let rt = runtime.clone();
    let tbl = table.to_string();
    tokio::task::spawn_blocking(move || read_count_star(&rt, &tbl))
        .await
        .expect("join count")
}

async fn assert_all_counts(nodes: &[LiveClusterNode], table: &str, expected: i64, ctx: &str) {
    for node in nodes {
        let count = count_star_async(&node.runtime, table).await;
        assert_eq!(count, expected, "{ctx} on {}", node.node_id);
    }
}

async fn wait_watermarks_converged(
    nodes: &[LiveClusterNode],
    collection: &str,
    range_count: u64,
    expected_total: u64,
) -> bool {
    wait_until(Duration::from_secs(5), Duration::from_millis(25), || {
        let wms: Vec<HashMap<u64, u64>> = nodes
            .iter()
            .map(|n| {
                n.coordinator
                    .local_range_watermarks_proto()
                    .into_iter()
                    .filter(|w| w.collection == collection)
                    .map(|w| (w.range_id, w.applied_lsn))
                    .collect()
            })
            .collect();
        let total: u64 = (1..=range_count)
            .map(|rid| {
                wms.iter()
                    .filter_map(|m| m.get(&rid).copied())
                    .max()
                    .unwrap_or(0)
            })
            .sum();
        total == expected_total
            && (1..=range_count).all(|rid| {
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
    })
    .await
}

fn physical_row_count(runtime: &RedDBRuntime, collection: &str) -> usize {
    runtime
        .db()
        .store()
        .get_collection(collection)
        .map(|c| {
            let mut cnt = 0usize;
            c.scan_for_each(None, |_| {
                cnt += 1;
                true
            });
            cnt
        })
        .unwrap_or(0)
}

async fn start_redwire(runtime: &RedDBRuntime) -> (SocketAddr, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind redwire listener");
    let addr = listener.local_addr().expect("redwire local addr");
    let rt = Arc::new(runtime.clone());
    let task = tokio::spawn(async move {
        let _ = reddb_server::wire::redwire::start_redwire_listener_on(listener, rt).await;
    });
    (addr, task)
}

async fn rw_send_recv(
    stream: &mut tokio::net::TcpStream,
    corr_id: u64,
    kind: MessageKind,
    payload: Vec<u8>,
) -> Frame {
    let frame = reddb_wire::FrameBuilder::request(corr_id)
        .kind(kind)
        .payload(payload)
        .build()
        .expect("build frame");
    stream
        .write_all(&encode_frame(&frame))
        .await
        .expect("send frame");
    read_frame_async(stream).await.expect("read frame")
}

/// Helper: perform a RedWire v1 anonymous handshake on a live TCP stream.
async fn redwire_connect_anonymous(addr: SocketAddr) -> tokio::net::TcpStream {
    let mut stream = tokio::net::TcpStream::connect(addr)
        .await
        .expect("connect redwire");
    stream.set_nodelay(true).expect("nodelay");
    stream
        .write_all(&[REDWIRE_MAGIC, 1])
        .await
        .expect("write redwire preface");
    let hello = Hello {
        versions: vec![1],
        auth_methods: vec!["anonymous".into()],
        features: 0,
        client_name: Some("cluster-e2e".into()),
    };
    let ack = rw_send_recv(&mut stream, 1, MessageKind::Hello, hello.to_payload()).await;
    assert_eq!(ack.kind, MessageKind::HelloAck);
    let auth_ok = rw_send_recv(&mut stream, 2, MessageKind::AuthResponse, b"{}".to_vec()).await;
    assert_eq!(auth_ok.kind, MessageKind::AuthOk);
    stream
}

async fn rw_bulk_insert(
    stream: &mut tokio::net::TcpStream,
    corr_id: u64,
    kind: MessageKind,
    table: &str,
    cols: &[&str],
    rows: &[Vec<WireValue>],
) -> u64 {
    let payload = encode_bulk_binary_payload(table, cols, rows).expect("encode bulk");
    let reply = rw_send_recv(stream, corr_id, kind, payload).await;
    assert_eq!(
        reply.kind,
        MessageKind::BulkOk,
        "{kind:?} failed: {:?}",
        String::from_utf8_lossy(&reply.payload)
    );
    decode_bulk_ok_count_payload(&reply.payload).expect("bulk count")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn three_node_multi_writer_quorum_scaling_and_any_node_routing() {
    let dir = tempfile::tempdir().expect("tempdir");
    let nodes = boot_three_node_cluster(dir.path(), CommitPolicy::Quorum, 6).await;

    // 1. Create partitioned table on node-1 -> replicates DDL & 6 RF=3 ranges to all 3 nodes.
    create_and_wait_ranges(
        &nodes,
        "CREATE TABLE orders (id BIGINT PRIMARY KEY, tenant TEXT, amount BIGINT) PARTITION BY HASH (id)",
        6,
    )
    .await;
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
                exec_sql(
                    &rt,
                    &format!(
                        "INSERT INTO orders (id, tenant, amount) VALUES ({k}, '{tag}', {})",
                        k * 10
                    ),
                )
                .expect("local range quorum insert");
            }
        }));
    }
    for w in writers {
        w.await.expect("writer join");
    }

    // 3. ANY-NODE TRANSPARENT FORWARDING: write a node-2 key through node-1
    //    and read a node-3 key through node-1!
    let extra_n2_key = keys_owned_by(&nodes[0].coordinator, "orders", "node-2", 50_000, 1)[0];
    let sample_n3_key = keys_n3[0];
    let rt0 = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || {
        exec_sql(
            &rt0,
            &format!(
                "INSERT INTO orders (id, tenant, amount) VALUES ({extra_n2_key}, 'forwarded', 999)"
            ),
        )
        .expect("forwarded write via node-1 to node-2");
        for (key, expected_amount) in [(extra_n2_key, 999), (sample_n3_key, sample_n3_key * 10)] {
            let res = exec_sql(
                &rt0,
                &format!("SELECT id, tenant, amount FROM orders WHERE id = {key}"),
            )
            .expect("forwarded point read");
            assert_eq!(res.result.records.len(), 1);
            assert_eq!(
                val_as_i64(res.result.records[0].get("amount")),
                Some(expected_amount)
            );
        }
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
    assert_all_counts(
        &nodes,
        "orders",
        121,
        "scatter-gather COUNT(*) must equal exact 121 with zero hot-mirror duplication",
    )
    .await;

    // 5. REDIRECT-ONLY MODE -> HTTP 421 + X-RedDB-Moved, gRPC FailedPrecondition +
    //    x-reddb-moved metadata, AND RedWire MessageKind::MovedRedirect (0x31)!
    nodes[0]
        .coordinator
        .set_routing_policy(RoutingPolicy::redirect_only());
    let redirect_sql = format!("SELECT * FROM orders WHERE id = {}", keys_n2[0]);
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
    let (rw_addr, rw_task) = start_redwire(&nodes[0].runtime).await;
    {
        let mut rw_stream = redwire_connect_anonymous(rw_addr).await;
        let moved_frame = rw_send_recv(
            &mut rw_stream,
            42,
            MessageKind::Query,
            redirect_sql.as_bytes().to_vec(),
        )
        .await;
        assert_eq!(
            moved_frame.kind,
            MessageKind::MovedRedirect,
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
    kill_all(nodes);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn three_node_automatic_hot_mirror_failover_zero_loss_and_stale_epoch_fencing() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut nodes = boot_three_node_cluster(dir.path(), CommitPolicy::Quorum, 3).await;

    create_and_wait_ranges(
        &nodes,
        "CREATE TABLE accounts (id BIGINT PRIMARY KEY, balance BIGINT) PARTITION BY HASH (id)",
        3,
    )
    .await;

    // Write 30 rows owned by node-1, 30 by node-2, 30 by node-3 (total 90) under RF=3 Quorum!
    let keys_n1 = keys_owned_by(&nodes[0].coordinator, "accounts", "node-1", 1, 30);
    let keys_n2 = keys_owned_by(&nodes[0].coordinator, "accounts", "node-2", 1, 30);
    let keys_n3 = keys_owned_by(&nodes[0].coordinator, "accounts", "node-3", 1, 30);

    for (idx, keys) in [keys_n1, keys_n2.clone(), keys_n3].into_iter().enumerate() {
        let stmts = keys
            .into_iter()
            .map(|k| {
                format!(
                    "INSERT INTO accounts (id, balance) VALUES ({k}, {})",
                    k * 100
                )
            })
            .collect();
        run_sql_batch(&nodes[idx].runtime, stmts).await;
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
    nodes.remove(1).kill();

    // Wait for automatic per-range hot-mirror failover on surviving nodes (node-1 & node-3).
    let mut promoted_owner = String::new();
    let mut new_epoch = 0u64;
    wait_until(Duration::from_secs(6), Duration::from_millis(25), || {
        let cat = nodes[0].coordinator.catalog_snapshot();
        let coll_id = CollectionId::new("accounts").unwrap();
        if let Some(range) = cat.range(&coll_id, reddb_server::cluster::RangeId::new(n2_range_id)) {
            if range.owner().as_str() != "CN=node-2" && range.epoch().value() >= 2 {
                promoted_owner = range.owner().as_str().to_string();
                new_epoch = range.epoch().value();
                return true;
            }
        }
        false
    })
    .await;
    let failover_ms = kill_started.elapsed().as_millis();
    assert!(
        !promoted_owner.is_empty() && new_epoch >= 2,
        "node-2 range {n2_range_id} must auto-failover to a surviving hot-mirror at epoch>=2"
    );
    eprintln!(
        "[phase-c-e2e] node-2 range {n2_range_id} auto-failed over to {promoted_owner} at epoch={new_epoch} in {failover_ms} ms"
    );

    // Wait for node-3 (now nodes[1]) to also observe epoch >= 2 via heartbeat.
    wait_until(Duration::from_secs(2), Duration::from_millis(20), || {
        let cat = nodes[1].coordinator.catalog_snapshot();
        let coll_id = CollectionId::new("accounts").unwrap();
        cat.range(&coll_id, reddb_server::cluster::RangeId::new(n2_range_id))
            .is_some_and(|r| r.epoch().value() >= 2)
    })
    .await;

    // 1. ZERO COMMITTED LOSS: verify EVERY single one of node-2's 30 rows is
    //    readable through surviving node-1 AND total COUNT(*) == 90!
    let rt0 = nodes[0].runtime.clone();
    let check_keys = keys_n2;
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
        assert_eq!(
            read_count_star(&rt0, "accounts"),
            90,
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
    kill_all(nodes);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn cross_range_write_transaction_rejected_explicitly() {
    let dir = tempfile::tempdir().expect("tempdir");
    let nodes = boot_three_node_cluster(dir.path(), CommitPolicy::Local, 3).await;

    run_sql(
        &nodes[0].runtime,
        "CREATE TABLE ledger (id BIGINT PRIMARY KEY, delta BIGINT) PARTITION BY HASH (id)",
    )
    .await;

    let k1 = keys_owned_by(&nodes[0].coordinator, "ledger", "node-1", 1, 1)[0];
    let k2 = keys_owned_by(&nodes[0].coordinator, "ledger", "node-2", 1, 1)[0];

    let rt0 = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || {
        exec_sql(&rt0, "BEGIN").expect("begin");
        exec_sql(
            &rt0,
            &format!("INSERT INTO ledger (id, delta) VALUES ({k1}, 10)"),
        )
        .expect("first owned write in txn");
        let err = exec_sql(
            &rt0,
            &format!("INSERT INTO ledger (id, delta) VALUES ({k2}, -10)"),
        )
        .expect_err("cross-writer write inside BEGIN transaction must be rejected");
        let msg = err.to_string();
        assert!(
            msg.contains("cross-range write transaction spans") && msg.contains("unsupported"),
            "expected explicit WriteTransactionReject::CrossRange message, got: {msg}"
        );
        let _ = exec_sql(&rt0, "ROLLBACK");
    })
    .await
    .expect("join txn test");
    kill_all(nodes);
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
    let nodes = boot_three_node_cluster(dir.path(), CommitPolicy::Quorum, 12).await;

    create_and_wait_ranges(
        &nodes,
        "CREATE TABLE events (id BIGINT PRIMARY KEY, payload TEXT) PARTITION BY HASH (id)",
        12,
    )
    .await;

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
    assert!(
        wait_watermarks_converged(&nodes, "events", 12, 240).await,
        "all 3 RF=3 nodes must converge to exact owner LSN watermarks (total=240) with zero LSN gaps"
    );

    // Every node's scatter-gather COUNT(*) must equal exact 240!
    assert_all_counts(&nodes, "events", 240, "expected exact 240 rows").await;
    kill_all(nodes);
}

/// Phase D regression test: parallel multi-owner batch ingest (60 rows across 12 ranges)
/// uses `apply_fenced_batch` on hot-mirrors and converges all 3 RF=3 nodes cleanly.
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn parallel_multi_owner_batch_ingest_uses_fenced_batch_apply() {
    let dir = tempfile::tempdir().expect("tempdir");
    let nodes = boot_three_node_cluster(dir.path(), CommitPolicy::Quorum, 12).await;

    create_and_wait_ranges(
        &nodes,
        "CREATE TABLE bulk_items (id BIGINT PRIMARY KEY, val BIGINT) PARTITION BY HASH (id)",
        12,
    )
    .await;

    // Single 60-row multi-owner INSERT spanning all 3 nodes and all 12 ranges!
    let values: Vec<String> = (1..=60i64)
        .map(|id| format!("({id}, {})", id * 11))
        .collect();
    let affected = run_sql(
        &nodes[0].runtime,
        format!(
            "INSERT INTO bulk_items (id, val) VALUES {}",
            values.join(",")
        ),
    )
    .await
    .affected_rows;
    assert_eq!(affected, 60);

    // Wait for all 3 RF=3 nodes to converge to exact 60 total applied LSNs!
    assert!(
        wait_watermarks_converged(&nodes, "bulk_items", 12, 60).await,
        "all 3 RF=3 nodes must converge to 60/60 after parallel multi-owner batch"
    );

    assert_all_counts(&nodes, "bulk_items", 60, "expected exact 60 rows").await;
    kill_all(nodes);
}

/// Phase D regression test: RedWire binary `Prepare` + `ExecutePrepared` routes
/// through `LiveClusterCoordinator` (never bypassed by `direct_scan`), executes
/// locally & remotely with `$1` parameters, and emits canonical `MessageKind::MovedRedirect`
/// (`0x31`) when `RoutingPolicy::redirect_only()` is active.
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn redwire_prepared_statements_route_and_emit_moved_on_sharded_cluster() {
    let dir = tempfile::tempdir().expect("tempdir");
    let nodes = boot_three_node_cluster(dir.path(), CommitPolicy::Quorum, 6).await;

    create_and_wait_ranges(
        &nodes,
        "CREATE TABLE prep_tbl (id BIGINT PRIMARY KEY, val BIGINT) PARTITION BY HASH (id)",
        6,
    )
    .await;

    let k_n1 = keys_owned_by(&nodes[0].coordinator, "prep_tbl", "node-1", 1, 1)[0];
    let k_n2 = keys_owned_by(&nodes[0].coordinator, "prep_tbl", "node-2", 1, 1)[0];

    let (rw_addr, rw_task) = start_redwire(&nodes[0].runtime).await;
    {
        let mut stream = redwire_connect_anonymous(rw_addr).await;

        // Prepare INSERT ($1, $2) and SELECT ($1) on node-1!
        for (corr, stmt_id, sql) in [
            (10, 1, "INSERT INTO prep_tbl (id, val) VALUES ($1, $2)"),
            (11, 2, "SELECT id, val FROM prep_tbl WHERE id = $1"),
        ] {
            let reply = rw_send_recv(
                &mut stream,
                corr,
                MessageKind::Prepare,
                encode_prepare_payload(stmt_id, sql).expect("prep"),
            )
            .await;
            assert_eq!(reply.kind, MessageKind::PreparedOk);
        }

        // Execute prepared INSERT for BOTH local node-1 key AND remote node-2 key!
        for (corr, k, v) in [(20, k_n1, 111i64), (21, k_n2, 222i64)] {
            let reply = rw_send_recv(
                &mut stream,
                corr,
                MessageKind::ExecutePrepared,
                encode_execute_prepared_payload(1, &[WireValue::I64(k), WireValue::I64(v)])
                    .expect("exec ins"),
            )
            .await;
            assert_eq!(
                reply.kind,
                MessageKind::Result,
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
        let moved_reply = rw_send_recv(
            &mut stream,
            30,
            MessageKind::ExecutePrepared,
            encode_execute_prepared_payload(2, &[WireValue::I64(k_n2)]).expect("exec sel"),
        )
        .await;
        assert_eq!(
            moved_reply.kind,
            MessageKind::MovedRedirect,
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
    assert_eq!(count_star_async(&nodes[1].runtime, "prep_tbl").await, 2);
    kill_all(nodes);
}

/// Phase E Pillar 1: Cluster-aware zero-SQL-parse `BulkInsertBinary` and
/// `BulkInsertPrevalidated` partition rows by shard key across all 3 owners
/// (12 ranges), forward 1 binary batch per remote owner, write locally via
/// columnar bulk, and converge all RF=3 hot-mirrors under `QUORUM`.
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn cluster_bulk_insert_binary_multi_owner_quorum_converges_all_three_nodes() {
    let dir = tempfile::tempdir().expect("tempdir");
    let nodes = boot_three_node_cluster(dir.path(), CommitPolicy::Quorum, 12).await;

    create_and_wait_ranges(
        &nodes,
        "CREATE TABLE bulk_events (id BIGINT PRIMARY KEY, host TEXT, v BIGINT) PARTITION BY HASH (id)",
        12,
    )
    .await;

    // Boot RedWire listener on node-1 and send mixed-owner BulkInsertBinary (120 rows)
    // plus BulkInsertPrevalidated (60 rows).
    let (rw_addr, rw_task) = start_redwire(&nodes[0].runtime).await;
    {
        let mut stream = redwire_connect_anonymous(rw_addr).await;
        let mk_rows = |range: std::ops::RangeInclusive<i64>| -> Vec<Vec<WireValue>> {
            range
                .map(|id| {
                    vec![
                        WireValue::I64(id),
                        WireValue::Text(format!("srv-{:02}", id % 12)),
                        WireValue::I64(id * 7),
                    ]
                })
                .collect()
        };
        let c1 = rw_bulk_insert(
            &mut stream,
            10,
            MessageKind::BulkInsertBinary,
            "bulk_events",
            &["id", "host", "v"],
            &mk_rows(1..=120),
        )
        .await;
        assert_eq!(c1, 120);
        let c2 = rw_bulk_insert(
            &mut stream,
            11,
            MessageKind::BulkInsertPrevalidated,
            "bulk_events",
            &["id", "host", "v"],
            &mk_rows(121..=180),
        )
        .await;
        assert_eq!(c2, 60);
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
    kill_all(nodes);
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

    create_and_wait_ranges(
        &nodes,
        "CREATE TABLE scale_tbl (id BIGINT PRIMARY KEY, payload TEXT) PARTITION BY HASH (id)",
        3,
    )
    .await;

    // Write 90 rows spanning all 3 initial ranges under RF=3 QUORUM.
    run_sql_batch(
        &nodes[0].runtime,
        (1..=90i64)
            .map(|k| format!("INSERT INTO scale_tbl (id, payload) VALUES ({k}, 'v-{k}')"))
            .collect(),
    )
    .await;
    tokio::time::sleep(Duration::from_millis(80)).await;

    // Dynamically boot a 4th node (`node-4`) without restarting nodes 1..3!
    let (peer4, http4_port) = boot_fourth_node(
        &mut nodes,
        dir.path(),
        &NodeBootCfg {
            cluster_name: "e2e-cluster",
            ranges_per_collection: 3,
            commit_policy: CommitPolicy::Quorum,
            timings: (35, 240, 60, 1600, 1200),
            failover_unreachable_ms: 320,
        },
    )
    .await;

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
    wait_until(Duration::from_secs(4), Duration::from_millis(25), || {
        nodes.iter().all(|n| {
            let snap = n.coordinator.catalog_snapshot();
            snap.range_count() == 4 && snap.entries().any(|r| r.owner().as_str() == "CN=node-4")
        })
    })
    .await;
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
    assert_all_counts(
        &nodes,
        "scale_tbl",
        90,
        "must report exact 90 rows post-rebalance",
    )
    .await;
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
    run_sql_batch(
        &nodes[0].runtime,
        keys_n4
            .iter()
            .map(|k| format!("INSERT INTO scale_tbl (id, payload) VALUES ({k}, 'post-{k}')"))
            .collect(),
    )
    .await;
    assert_eq!(
        count_star_async(&nodes[3].runtime, "scale_tbl").await,
        100,
        "exact 100 rows after 10 post-rebalance writes"
    );

    // 5. Redirect check: node-1 in redirect_only MUST emit MOVED pointing directly to node-4!
    nodes[0]
        .coordinator
        .set_routing_policy(RoutingPolicy::redirect_only());
    let (status, _hdrs, body) = http_request(
        nodes[0].http_port,
        "POST",
        "/query",
        Some(&format!(
            r#"{{"query":"SELECT * FROM scale_tbl WHERE id = {}"}}"#,
            keys_n4[0]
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
    kill_all(nodes);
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

    let h0 = 1_700_000_000_000_000_000i64 - (1_700_000_000_000_000_000i64 % HOUR_NS);
    let (h1, h2, h3) = (h0 + HOUR_NS, h0 + 2 * HOUR_NS, h0 + 3 * HOUR_NS);

    run_sql_batch(
        &nodes[0].runtime,
        vec![
            "CREATE HYPERTABLE metrics TIME_COLUMN ts CHUNK_INTERVAL '1h' PARTITION BY HASH (host)"
                .into(),
            "CREATE HYPERTABLE bucket_metrics TIME_COLUMN ts CHUNK_INTERVAL '1h'".into(),
            "CREATE TIMESERIES cpu_series".into(),
        ],
    )
    .await;

    wait_until(Duration::from_secs(3), Duration::from_millis(20), || {
        nodes.iter().all(|n| {
            n.coordinator.shard_column_for("metrics") == "host"
                && n.coordinator.time_bucket_ns_for("bucket_metrics") == Some(HOUR_NS as u64)
                && n.runtime.db().hypertables().get("metrics").is_some()
        })
    })
    .await;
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
    let (rw_addr, rw_task) = start_redwire(&nodes[1].runtime).await;
    {
        let mut stream = redwire_connect_anonymous(rw_addr).await;
        let mut bulk_rows = Vec::with_capacity(72);
        for hour_base in [h1, h2] {
            for h_idx in 0..12usize {
                let host = format!("srv-{h_idx:02}");
                for sample in 0..3i64 {
                    let ts = hour_base + (sample + 1) * 60_000_000_000;
                    bulk_rows.push(vec![
                        WireValue::Text(host.clone()),
                        WireValue::I64(ts),
                        WireValue::I64(50 + h_idx as i64 + sample),
                    ]);
                }
            }
        }
        let inserted = rw_bulk_insert(
            &mut stream,
            7,
            MessageKind::BulkInsertBinary,
            "metrics",
            &["host", "ts", "cpu"],
            &bulk_rows,
        )
        .await;
        assert_eq!(inserted, 72);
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
            assert_eq!(
                read_first_i64(
                    &rt,
                    &format!("SELECT COUNT(*) FROM metrics WHERE ts >= {h1} AND ts < {h2}")
                ),
                36,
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
    let sealed_cnt = tokio::task::spawn_blocking(move || {
        read_first_i64(
            &rt0,
            &format!("SELECT COUNT(*) FROM metrics WHERE ts >= {h1} AND ts < {h2}"),
        )
    })
    .await
    .expect("join post-seal check");
    assert_eq!(
        sealed_cnt, 36,
        "exact 36 rows after RDCC columnar chunk sealing"
    );

    // 4. Time-bucketed hypertable (`bucket_metrics`) single-chunk write & 1-hop read!
    run_sql_batch(
        &nodes[0].runtime,
        (0..6i64)
            .map(|i| {
                let ts = h2 + (i + 1) * 10_000_000_000;
                format!("INSERT INTO bucket_metrics (ts, val) VALUES ({ts}, {i})")
            })
            .collect(),
    )
    .await;
    let one_hop = run_sql(
        &nodes[0].runtime,
        format!("SELECT ts, val FROM bucket_metrics WHERE ts >= {h2} AND ts < {h3}"),
    )
    .await;
    assert_eq!(one_hop.result.records.len(), 6);

    // 5. Cluster-wide `HYPERTABLE_DROP_CHUNKS_BEFORE('metrics', h1)` drops Hour 0 on ALL 3 nodes!
    run_sql(
        &nodes[0].runtime,
        format!("SELECT HYPERTABLE_DROP_CHUNKS_BEFORE('metrics', {h1})"),
    )
    .await;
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
    nodes.remove(1).kill();
    wait_until(Duration::from_secs(6), Duration::from_millis(25), || {
        let cat = nodes[0].coordinator.catalog_snapshot();
        let coll_id = CollectionId::new("metrics").unwrap();
        let failed_over = cat.ranges_for(&coll_id).all(|r| r.owner().as_str() != "CN=node-2");
        failed_over
    })
    .await;
    let rt0 = nodes[0].runtime.clone();
    let h2_cnt = tokio::task::spawn_blocking(move || {
        read_first_i64(
            &rt0,
            &format!("SELECT COUNT(*) FROM metrics WHERE ts >= {h2} AND ts < {h3}"),
        )
    })
    .await
    .expect("join post-failover ht check");
    assert_eq!(
        h2_cnt, 36,
        "exact 36 Hour-2 telemetry points after node-2 crash"
    );
    kill_all(nodes);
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

    let h0: i64 = 1_700_000_000_000_000_000 - (1_700_000_000_000_000_000 % HOUR_NS);
    let (h1, h2, h3) = (h0 + HOUR_NS, h0 + 2 * HOUR_NS, h0 + 3 * HOUR_NS);

    create_and_wait_ranges(
        &nodes,
        "CREATE HYPERTABLE customer_metrics TIME_COLUMN ts CHUNK_INTERVAL '1h' PARTITION BY HASH (db_id)",
        6,
    )
    .await;

    // Insert 10 customer databases with skewed point counts (db-0 has 1 pt/hr,
    // db-9 has 10 pts/hr => total = 55 pts/hr × 3 hours = 165 pts!) so any
    // naive average-of-averages or mirror double-count fails immediately.
    let (mut exp_h1_cnt, mut exp_h1_reqs) = (0i64, 0i64);
    let (mut exp_h1_sum, mut exp_h1_min, mut exp_h1_max) =
        (0.0f64, f64::INFINITY, f64::NEG_INFINITY);
    let mut per_db: BTreeMap<String, (i64, i64, f64, f64, f64)> = BTreeMap::new();

    for hour_idx in 0..3i64 {
        let base_ts = h0 + hour_idx * HOUR_NS;
        let mut stmts = Vec::new();
        for db_idx in 0..10i64 {
            let db_id = format!("db-{db_idx:02}");
            for p in 0..=db_idx {
                let ts = base_ts + (db_idx * 100 + p + 1) * 1_000_000_000;
                let cpu = 10.0 + (db_idx as f64) * 7.5 + (hour_idx as f64) * 2.0 + (p as f64) * 0.5;
                let reqs = (db_idx + 1) * 100 + hour_idx * 10 + p;
                stmts.push(format!(
                    "INSERT INTO customer_metrics (ts, db_id, cpu, reqs) VALUES ({ts}, '{db_id}', {cpu:.4}, {reqs})"
                ));
                if hour_idx == 1 {
                    exp_h1_cnt += 1;
                    exp_h1_reqs += reqs;
                    exp_h1_sum += cpu;
                    exp_h1_min = exp_h1_min.min(cpu);
                    exp_h1_max = exp_h1_max.max(cpu);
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
        run_sql_batch(&nodes[(hour_idx as usize) % 3].runtime, stmts).await;
    }
    tokio::time::sleep(Duration::from_millis(80)).await;

    let exp_h1_avg = exp_h1_sum / (exp_h1_cnt as f64);
    let mut expected_ranked: Vec<(String, i64, i64, f64, f64, f64)> = per_db
        .iter()
        .map(|(k, &(cnt, reqs, sum, mn, mx))| (k.clone(), cnt, reqs, sum / (cnt as f64), mn, mx))
        .collect();
    expected_ranked.sort_by(|a, b| b.3.total_cmp(&a.3));

    // Verify from EVERY cluster node (any-node scatter-gather + partial merge).
    for n in &nodes {
        let rt = n.runtime.clone();
        let nid = n.node_id.clone();
        let ranked = expected_ranked.clone();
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
            assert_eq!(val_as_i64(r.get("cnt")), Some(exp_h1_cnt), "cnt on {nid}");
            assert_eq!(
                val_as_i64(r.get("total_reqs")),
                Some(exp_h1_reqs),
                "total_reqs on {nid}"
            );
            assert!((val_as_f64(r.get("mean_cpu"), "mean_cpu") - exp_h1_avg).abs() < 1e-6);
            assert!((val_as_f64(r.get("min_cpu"), "min_cpu") - exp_h1_min).abs() < 1e-6);
            assert!((val_as_f64(r.get("max_cpu"), "max_cpu") - exp_h1_max).abs() < 1e-6);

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
            for (idx, exp) in ranked[1..5].iter().enumerate() {
                let row = &grouped.result.records[idx];
                let got_db = match row.get("db_id") {
                    Some(Value::Text(s)) => s.as_ref(),
                    other => panic!("expected Text db_id, got {other:?}"),
                };
                assert_eq!(got_db, exp.0.as_str(), "rank {idx} db_id on {nid}");
                assert_eq!(val_as_i64(row.get("pts")), Some(exp.1));
                assert_eq!(val_as_i64(row.get("total_reqs")), Some(exp.2));
                assert!((val_as_f64(row.get("avg_cpu"), "avg_cpu") - exp.3).abs() < 1e-6);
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
    kill_all(nodes);
}

/// Phase F Pillar 2A: One-call automatic elastic scale-out (`join_member_with_options(..., true)`),
/// automatic eviction of unowned range rows when a node leaves a range's replica set,
/// and 4-node node-kill chaos -> automatic under-replicated RF=3 self-healing onto
/// the surviving 3 nodes with zero human intervention!
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn auto_rebalance_on_join_eviction_and_four_node_rf3_self_healing() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut nodes = boot_three_node_cluster(dir.path(), CommitPolicy::Quorum, 6).await;

    create_and_wait_ranges(
        &nodes,
        "CREATE TABLE telemetry (id BIGINT PRIMARY KEY, val TEXT) PARTITION BY HASH (id)",
        6,
    )
    .await;

    run_sql_batch(
        &nodes[0].runtime,
        (1..=96i64)
            .map(|k| format!("INSERT INTO telemetry (id, val) VALUES ({k}, 'row-{k}')"))
            .collect(),
    )
    .await;
    tokio::time::sleep(Duration::from_millis(120)).await;

    // Boot a fresh 4th node (`node-4`) and join with `auto_rebalance = true` (ONE call!).
    let (peer4, _) = boot_fourth_node(
        &mut nodes,
        dir.path(),
        &NodeBootCfg {
            cluster_name: "e2e-cluster",
            ranges_per_collection: 6,
            commit_policy: CommitPolicy::Quorum,
            timings: (40, 360, 80, 2000, 1400),
            failover_unreachable_ms: 650,
        },
    )
    .await;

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

    // Wait for heartbeats to propagate UpdateRange to all 4 nodes (triggering eviction!).
    let evicted = wait_until(Duration::from_secs(4), Duration::from_millis(30), || {
        for n in &nodes {
            n.coordinator.sync_from_supervisor_log();
        }
        nodes
            .iter()
            .map(|n| n.coordinator.evicted_range_rows_total())
            .sum::<u64>()
            > 0
    })
    .await;
    assert!(
        evicted,
        "nodes leaving a range's replica set after 3->4 rebalance must automatically evict unowned rows"
    );

    // Verify all 96 rows remain 100% readable across all 4 nodes!
    assert_all_counts(
        &nodes,
        "telemetry",
        96,
        "exact 96 rows after auto-rebalance + eviction",
    )
    .await;

    // Node-kill chaos test: hard-kill `node-2` in the 4-node cluster!
    // Expect automatic failover AND automatic under-replicated RF=3 self-healing
    // onto the 3 surviving healthy nodes {node-1, node-3, node-4}!
    nodes.remove(1).kill();

    let all_rf3_restored = wait_until(Duration::from_secs(18), Duration::from_millis(50), || {
        let topo = nodes[0].coordinator.build_topology_reply("telemetry");
        !topo.ranges.is_empty()
            && topo.ranges.iter().all(|r| {
                r.owner_id != "node-2"
                    && r.hot_mirror_replicas.len() == 2
                    && !r.hot_mirror_replicas.iter().any(|m| m == "node-2")
            })
    })
    .await;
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
    run_sql_batch(
        &nodes[0].runtime,
        (97..=120i64)
            .map(|k| format!("INSERT INTO telemetry (id, val) VALUES ({k}, 'post-heal-{k}')"))
            .collect(),
    )
    .await;
    tokio::time::sleep(Duration::from_millis(80)).await;

    assert_all_counts(
        &nodes,
        "telemetry",
        120,
        "exact 120 rows on survivor after RF=3 self-healing",
    )
    .await;
    kill_all(nodes);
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
    let chaos_cfg = NodeBootCfg {
        cluster_name: "chaos-cluster",
        ranges_per_collection: 6,
        commit_policy: CommitPolicy::Quorum,
        timings: (40, 320, 60, 1800, 1300),
        failover_unreachable_ms: 450,
    };

    let mut listeners = Vec::new();
    let mut peers = Vec::new();
    for idx in 1..=3usize {
        let (gl, gp) = bind_free_tcp();
        let id = format!("node-{idx}");
        peers.push(ClusterPeerInfo::data(
            id.clone(),
            format!("http://127.0.0.1:{gp}"),
            "",
            "",
        ));
        listeners.push((id, gp, gl));
    }
    let mut nodes = Vec::new();
    for (id, gp, gl) in listeners {
        let db_path = dir.path().join(&id).join("data.rdb");
        nodes.push(spawn_cluster_node(id, gl, gp, None, db_path, peers.clone(), &chaos_cfg).await);
    }

    // Wait for initial supervisor leader & quorum.
    wait_until(Duration::from_secs(5), Duration::from_millis(25), || {
        nodes.iter().any(|n| {
            n.supervisor.is_control_leader() && n.supervisor.handle_status().peers_reachable >= 2
        })
    })
    .await;

    create_and_wait_ranges(
        &nodes,
        "CREATE TABLE events (id BIGINT PRIMARY KEY, body TEXT) PARTITION BY HASH (id)",
        6,
    )
    .await;

    // 1. Insert 60 initial rows under RF=3 QUORUM.
    run_sql_batch(
        &nodes[0].runtime,
        (1..=60i64)
            .map(|k| format!("INSERT INTO events (id, body) VALUES ({k}, 'init-{k}')"))
            .collect(),
    )
    .await;
    tokio::time::sleep(Duration::from_millis(120)).await;

    // 2. Hard-kill `node-2` (remembering its port & `.rdb` path for restart!).
    let killed_n2 = nodes.remove(1);
    let (n2_port, n2_db_path) = (killed_n2.grpc_port, killed_n2.db_path.clone());
    killed_n2.shutdown().await;

    // Wait for automatic failover of `node-2`'s ranges to surviving hot-mirrors.
    wait_until(Duration::from_secs(6), Duration::from_millis(25), || {
        let topo = nodes[0].coordinator.build_topology_reply("events");
        topo.ranges.len() == 6 && topo.ranges.iter().all(|r| r.owner_id != "node-2")
    })
    .await;

    // 3. While `node-2` is DEAD: insert 40 new rows (61..=100) AND delete 10 old rows (1..=10)!
    let mut down_stmts: Vec<String> = (61..=100i64)
        .map(|k| format!("INSERT INTO events (id, body) VALUES ({k}, 'while-down-{k}')"))
        .collect();
    down_stmts.extend((1..=10i64).map(|k| format!("DELETE FROM events WHERE id = {k}")));
    run_sql_batch(&nodes[0].runtime, down_stmts).await;
    tokio::time::sleep(Duration::from_millis(100)).await;

    assert_eq!(
        count_star_async(&nodes[0].runtime, "events").await,
        90,
        "expected 60 + 40 - 10 = 90 rows while node-2 is dead"
    );

    // 4. RESTART `node-2` on its SAME `.rdb` file and SAME gRPC port!
    let std_rebind =
        TcpListener::bind(("127.0.0.1", n2_port)).expect("rebind node-2 exact same grpc port");
    let restarted_n2 = spawn_cluster_node(
        "node-2".into(),
        std_rebind,
        n2_port,
        None,
        n2_db_path,
        peers,
        &chaos_cfg,
    )
    .await;
    nodes.insert(1, restarted_n2);

    // 5. Wait for automatic self-healing to restore RF=3 across ALL 6 ranges AND
    //    catch `node-2`'s local physical storage up to exact 90 rows (zero resurrection!).
    let healed_exact = wait_until(Duration::from_secs(10), Duration::from_millis(50), || {
        let topo = nodes[0].coordinator.build_topology_reply("events");
        let rf3_ok =
            topo.ranges.len() == 6 && topo.ranges.iter().all(|r| r.hot_mirror_replicas.len() == 2);
        rf3_ok && physical_row_count(&nodes[1].runtime, "events") == 90
    })
    .await;
    let last_topo = nodes[0].coordinator.build_topology_reply("events");
    let last_n2_rows = physical_row_count(&nodes[1].runtime, "events");
    assert!(
        healed_exact,
        "restarted node-2 must auto-heal back to RF=3 and exact 90 physical rows (no deleted-row resurrection!); \
         n2_rows={last_n2_rows}, leaders=[{},{},{}], healed=[{},{},{}], n1_rf={:?}, n3_rf={:?}, n2_wms={:?}, ranges={:?}",
        nodes[0].supervisor.is_control_leader(),
        nodes[1].supervisor.is_control_leader(),
        nodes[2].supervisor.is_control_leader(),
        nodes[0].coordinator.healed_ranges_total(),
        nodes[1].coordinator.healed_ranges_total(),
        nodes[2].coordinator.healed_ranges_total(),
        nodes[0]
            .coordinator
            .catalog_snapshot()
            .entries()
            .map(|r| (r.range_id().value(), r.placement().replication_factor()))
            .collect::<Vec<_>>(),
        nodes[2]
            .coordinator
            .catalog_snapshot()
            .entries()
            .map(|r| (r.range_id().value(), r.placement().replication_factor()))
            .collect::<Vec<_>>(),
        nodes[1].coordinator.local_range_watermarks_proto(),
        last_topo.ranges
    );

    // 6. Write 20 MORE rows AFTER rejoin -> live incremental binary replication
    //    must flow seamlessly to `node-2` (total = 110 rows on every node!).
    run_sql_batch(
        &nodes[0].runtime,
        (101..=120i64)
            .map(|k| format!("INSERT INTO events (id, body) VALUES ({k}, 'post-rejoin-{k}')"))
            .collect(),
    )
    .await;
    tokio::time::sleep(Duration::from_millis(120)).await;

    // 7. Kill `node-3` next! `node-1` + healed `node-2` must serve all 110 rows
    //    with 0 data loss and 0 resurrected deletes!
    nodes.remove(2).shutdown().await;

    wait_until(Duration::from_secs(6), Duration::from_millis(25), || {
        nodes.iter().all(|n| {
            let topo = n.coordinator.build_topology_reply("events");
            topo.ranges.len() == 6 && topo.ranges.iter().all(|r| r.owner_id != "node-3")
        })
    })
    .await;

    let rt_n2 = nodes[1].runtime.clone();
    tokio::task::spawn_blocking(move || {
        assert_eq!(
            read_count_star(&rt_n2, "events"),
            110,
            "node-1 + healed node-2 must serve exact 110 rows after second failure (node-3 kill)"
        );
        // Spot-check a deleted row (id=5) is GONE and a down-period row (id=88) + post-rejoin row (id=115) exist!
        assert!(exec_sql(&rt_n2, "SELECT id FROM events WHERE id = 5")
            .expect("read deleted")
            .result
            .records
            .is_empty());
        for id in [88, 115] {
            let res = exec_sql(&rt_n2, &format!("SELECT body FROM events WHERE id = {id}"))
                .expect("read surviving row");
            assert_eq!(res.result.records.len(), 1);
        }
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
    create_and_wait_ranges(
        &nodes,
        "CREATE HYPERTABLE telemetry_cold TIME_COLUMN ts CHUNK_INTERVAL '1h' PARTITION BY HASH (db_id)",
        6,
    )
    .await;

    // 2. Ingest 180 metrics points across 30 database IDs (6 ranges).
    let base_ts = 1_735_689_600_000_000_000i64;
    let mut ingest_stmts = Vec::with_capacity(180);
    for db in 1..=30i64 {
        for step in 0..6i64 {
            let ts = base_ts + step * 60_000_000_000;
            let cpu = 10.0 + (db as f64) * 1.5 + (step as f64) * 0.25;
            let mem = 128.0 + (db as f64) * 8.0 + (step as f64) * 2.0;
            ingest_stmts.push(format!(
                "INSERT INTO telemetry_cold (db_id, ts, cpu, mem) VALUES ({db}, {ts}, {cpu}, {mem})"
            ));
        }
    }
    run_sql_batch(&nodes[0].runtime, ingest_stmts).await;
    tokio::time::sleep(Duration::from_millis(120)).await;

    assert_eq!(
        count_star_async(&nodes[0].runtime, "telemetry_cold").await,
        180
    );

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
    let distinct_nodes: BTreeSet<&str> = manifest.shard_nodes.iter().map(String::as_str).collect();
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
    wait_until(Duration::from_secs(3), Duration::from_millis(25), || {
        nodes.iter().all(|n| {
            n.coordinator
                .list_range_archives(Some("telemetry_cold"))
                .iter()
                .any(|m| m.archive_id == manifest.archive_id)
        })
    })
    .await;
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
    let shard0_node = nodes
        .iter()
        .find(|n| n.node_id == manifest.shard_nodes[0])
        .expect("shard0 node");
    let shard0_path = shard0_node
        .coordinator
        .archive_shard_file_path("telemetry_cold", rid, &manifest.archive_id, 0)
        .expect("shard0 path");
    let mut corrupt_bytes = std::fs::read(&shard0_path).expect("read shard0");
    *corrupt_bytes.last_mut().expect("non-empty shard") ^= 0x5a;
    std::fs::write(&shard0_path, &corrupt_bytes).expect("write bit-rotted shard0");

    // Quarantine/wipe range `R` on its current owner to simulate local range corruption.
    let owner_node = nodes
        .iter()
        .find(|n| n.node_id == target_range.owner_id)
        .expect("owner node");
    assert_eq!(
        owner_node
            .coordinator
            .quarantine_local_range_rows("telemetry_cold", rid) as u64,
        expected_range_rows
    );
    assert_eq!(
        count_star_async(&nodes[0].runtime, "telemetry_cold").await,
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
    assert_eq!(
        count_star_async(&nodes[0].runtime, "telemetry_cold").await,
        180,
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
    nodes.remove(kill_pos).kill();

    // Wait for surviving 2 nodes to hold an active Supervisor leader.
    wait_until(Duration::from_secs(6), Duration::from_millis(30), || {
        nodes.iter().any(|n| {
            n.supervisor.is_control_leader() && n.supervisor.handle_status().peers_reachable >= 1
        })
    })
    .await;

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
    wait_until(Duration::from_secs(10), Duration::from_millis(30), || {
        nodes.iter().all(|n| {
            let topo = n.coordinator.build_topology_reply("telemetry_cold");
            topo.ranges.len() == 6 && topo.ranges.iter().all(|r| r.owner_id != kill_node_id)
        })
    })
    .await;

    // Verify full 180-row parity across the surviving 2-node cluster!
    assert_eq!(
        count_star_async(&nodes[survivor_idx].runtime, "telemetry_cold").await,
        180
    );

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
    kill_all(nodes);
}

/// Phase G E2E: Physical single-range backup (`POST /cluster/range/backup`),
/// isolated corrupt-range repair (`POST /cluster/range/restore`) leaving all
/// other ranges and collections 100% untouched, watermark RPO guard enforcement,
/// and HTTP erasure archive registration visible in `GET /cluster/topology`.
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn range_level_physical_backup_and_isolated_corrupt_range_repair() {
    let dir = tempfile::tempdir().expect("tempdir");
    let nodes = boot_three_node_cluster(dir.path(), CommitPolicy::Quorum, 6).await;

    // 1. Create two independent collections: `metrics_a` (120 rows) and `metrics_b` (40 rows).
    run_sql_batch(
        &nodes[0].runtime,
        vec![
            "CREATE TABLE metrics_a (id BIGINT PRIMARY KEY, val BIGINT, tag TEXT) PARTITION BY HASH (id)"
                .into(),
            "CREATE TABLE metrics_b (id BIGINT PRIMARY KEY, note TEXT) PARTITION BY HASH (id)"
                .into(),
        ],
    )
    .await;
    wait_until(Duration::from_secs(3), Duration::from_millis(20), || {
        nodes
            .iter()
            .all(|n| n.coordinator.catalog_snapshot().range_count() == 12)
    })
    .await;

    let mut stmts: Vec<String> = (1..=120i64)
        .map(|id| {
            format!(
                "INSERT INTO metrics_a (id, val, tag) VALUES ({id}, {}, 'row-{id}')",
                id * 10
            )
        })
        .collect();
    stmts.extend(
        (1..=40i64).map(|id| format!("INSERT INTO metrics_b (id, note) VALUES ({id}, 'b-{id}')")),
    );
    run_sql_batch(&nodes[0].runtime, stmts).await;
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
        let (status, _, body) =
            http_req_async(http_port, "POST", "/cluster/range/backup", Some(req_body)).await;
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
    run_sql(
        &nodes[0].runtime,
        "INSERT INTO metrics_b (id, note) VALUES (999, 'post-backup-sentinel')",
    )
    .await;
    let owner_node = nodes
        .iter()
        .find(|n| n.node_id == target_range.owner_id)
        .expect("owner node");
    assert_eq!(
        owner_node
            .coordinator
            .quarantine_local_range_rows("metrics_a", rid) as u64,
        range_rows
    );
    assert_eq!(
        count_star_async(&nodes[0].runtime, "metrics_a").await,
        120 - range_rows as i64
    );
    assert_eq!(count_star_async(&nodes[0].runtime, "metrics_b").await, 41);

    // 4. Repair ONLY range `R` on its owner via HTTP `POST /cluster/range/restore`.
    let restore_body = serde_json::json!({
        "path": backup_file.to_string_lossy(),
        "target_node_id": target_range.owner_id,
        "repair_all_replicas": false,
    })
    .to_string();
    let (status, _, body) = http_req_async(
        http_port,
        "POST",
        "/cluster/range/restore",
        Some(restore_body),
    )
    .await;
    assert_eq!(status, 200, "isolated range restore failed: {body}");
    let parsed: serde_json::Value = serde_json::from_str(&body).expect("restore json");
    assert_eq!(
        parsed["restore"]["records_restored"].as_u64(),
        Some(range_rows)
    );
    assert_eq!(parsed["restore"]["is_zero_rpo"].as_bool(), Some(true));
    assert_eq!(parsed["restore"]["rpo_lsn"].as_u64(), Some(0));

    assert_eq!(
        count_star_async(&nodes[0].runtime, "metrics_a").await,
        120,
        "metrics_a range R must be 100% restored"
    );
    assert_eq!(
        count_star_async(&nodes[0].runtime, "metrics_b").await,
        41,
        "isolated range repair must leave metrics_b and post-backup sentinel untouched"
    );

    // 5. Watermark RPO guard: advance range `R` with new writes after the backup!
    //    A non-forced restore MUST be refused (HTTP 400); a forced restore with
    //    `force_with_rpo_evidence: true` must succeed and report exact `rpo_lsn > 0`!
    let keys_in_r: Vec<i64> = (500..2000i64)
        .filter(|id| {
            let slot =
                reddb_server::cluster::hash_shard_key_to_slot(id.to_string().as_bytes()).value();
            slot >= target_range.slot_start as u16 && slot < target_range.slot_end as u16
        })
        .take(5)
        .collect();
    assert_eq!(
        keys_in_r.len(),
        5,
        "should find 5 keys hashing into range R"
    );
    run_sql_batch(
        &nodes[0].runtime,
        keys_in_r
            .iter()
            .map(|id| {
                format!("INSERT INTO metrics_a (id, val, tag) VALUES ({id}, 777, 'post-{id}')")
            })
            .collect(),
    )
    .await;
    tokio::time::sleep(Duration::from_millis(120)).await;

    let refuse_body = serde_json::json!({
        "path": backup_file.to_string_lossy(),
        "force_with_rpo_evidence": false,
    })
    .to_string();
    let (refuse_status, _, refuse_resp) = http_req_async(
        http_port,
        "POST",
        "/cluster/range/restore",
        Some(refuse_body),
    )
    .await;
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
    let (force_status, _, force_resp) = http_req_async(
        http_port,
        "POST",
        "/cluster/range/restore",
        Some(force_body),
    )
    .await;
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
    let (ec_status, _, ec_resp) =
        http_req_async(http_port, "POST", "/cluster/range/backup", Some(ec_body)).await;
    assert_eq!(ec_status, 200, "HTTP erasure backup failed: {ec_resp}");

    let (topo_status, _, topo_body) = http_req_async(
        http_port,
        "GET",
        "/cluster/topology?collection=metrics_a",
        None,
    )
    .await;
    assert_eq!(topo_status, 200);
    let topo_json: serde_json::Value = serde_json::from_str(&topo_body).expect("topo json");
    let archives = topo_json["archives"].as_array().expect("archives array");
    assert!(
        archives
            .iter()
            .any(|a| a["archive_id"].as_str() == Some("http-ec-metrics-a")),
        "GET /cluster/topology must surface registered cold-tier erasure archives: {topo_body}"
    );
    kill_all(nodes);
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
    let base_ts = 1_700_000_000_000_000_000i64 - (1_700_000_000_000_000_000i64 % HOUR_NS);

    run_sql(
        &nodes[0].runtime,
        "CREATE HYPERTABLE telemetry_auto TIME_COLUMN ts CHUNK_INTERVAL '1h' PARTITION BY HASH (host)",
    )
    .await;
    wait_until(Duration::from_secs(4), Duration::from_millis(20), || {
        nodes.iter().all(|n| {
            n.coordinator
                .build_topology_reply("telemetry_auto")
                .ranges
                .len()
                == 3
        })
    })
    .await;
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
    let (bad_status, _, bad_resp) = http_req_async(
        http_port,
        "POST",
        "/cluster/tiering/policy",
        Some(bad_policy),
    )
    .await;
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
    let (pol_status, _, pol_resp) = http_req_async(
        http_port,
        "POST",
        "/cluster/tiering/policy",
        Some(policy_body),
    )
    .await;
    assert_eq!(pol_status, 200, "set tiering policy failed: {pol_resp}");

    // Confirm policy replicated to every node in the cluster.
    wait_until(Duration::from_secs(4), Duration::from_millis(30), || {
        nodes.iter().all(|n| {
            n.coordinator
                .tiering_policies()
                .iter()
                .any(|p| p.collection == "telemetry_auto" && p.auto_split_rows == 25)
        })
    })
    .await;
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
    let mut wave1 = Vec::with_capacity(90);
    for h in 0..30i64 {
        for sample in 0..3i64 {
            let ts = base_ts + (sample + 1) * 60_000_000_000;
            wave1.push(format!(
                "INSERT INTO telemetry_auto (host, ts, cpu) VALUES ('node-host-{h:02}', {ts}, {})",
                10 + h + sample
            ));
        }
    }
    run_sql_batch(&nodes[0].runtime, wave1).await;

    // 4. Wait for background `reconcile_cluster_health` to automatically split
    //    hot ranges (> 3 ranges) AND seal at least one cold-tier RS 2+1 archive.
    wait_until(Duration::from_secs(18), Duration::from_millis(120), || {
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
        range_count > 3 && total_splits >= 1 && total_seals >= 1
    })
    .await;

    let (topo_status, _, topo_body) = http_req_async(
        http_port,
        "GET",
        "/cluster/topology?collection=telemetry_auto",
        None,
    )
    .await;
    assert_eq!(topo_status, 200);
    let topo1: serde_json::Value = serde_json::from_str(&topo_body).expect("topo1 json");
    let ranges1 = topo1["ranges"].as_array().expect("ranges array");
    let archives1 = topo1["archives"].as_array().expect("archives array");
    assert_eq!(
        topo1["tiering_policies"]
            .as_array()
            .expect("tiering_policies array")
            .len(),
        1
    );
    assert!(
        ranges1.len() > 3,
        "auto_split_rows=25 must automatically split hot ranges above 3, got {}: {topo_body}",
        ranges1.len()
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

    assert_eq!(
        count_star_async(&nodes[0].runtime, "telemetry_auto").await,
        90,
        "live auto-split and rebalance must preserve all 90 rows"
    );

    let first_gen_ids: HashSet<String> = archives1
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
    run_sql_batch(
        &nodes[0].runtime,
        (0..30i64)
            .map(|h| {
                let ts = base_ts + 4 * 60_000_000_000;
                format!(
                    "INSERT INTO telemetry_auto (host, ts, cpu) VALUES ('node-host-{h:02}', {ts}, {})",
                    50 + h
                )
            })
            .collect(),
    )
    .await;

    wait_until(Duration::from_secs(18), Duration::from_millis(120), || {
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
        seals_now > seals_before_wave2 && has_new_gen
    })
    .await;

    let (topo2_status, _, topo2_body) = http_req_async(
        http_port,
        "GET",
        "/cluster/topology?collection=telemetry_auto",
        None,
    )
    .await;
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
    let mut per_range_counts: HashMap<u64, usize> = HashMap::new();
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

    assert_eq!(
        count_star_async(&nodes[0].runtime, "telemetry_auto").await,
        120,
        "all 120 rows across Wave 1 + Wave 2 must be readable with zero loss"
    );
    kill_all(nodes);
}
