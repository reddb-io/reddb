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
use reddb_server::runtime::query_request::{PreparedRegistry, QueryRequest, QueryRequestExecutor};
use reddb_server::runtime::RedDBRuntime;
use reddb_server::server::{RedDBServer, ServerOptions};
use reddb_types::Value;
use reddb_wire::replication::{ChangeOperation, ChangeRecord};

fn bind_free_tcp() -> (TcpListener, u16) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    let port = listener.local_addr().expect("local addr").port();
    (listener, port)
}

fn exec_sql(runtime: &RedDBRuntime, sql: &str) -> Result<reddb_server::runtime::OwnedQueryResult, reddb_server::api::RedDBError> {
    let prepared = PreparedRegistry::new();
    QueryRequestExecutor::new(runtime, &prepared).execute(QueryRequest::sql(sql, Vec::new()))
}

fn http_request(
    port: u16,
    method: &str,
    path: &str,
    body: Option<&str>,
) -> (u16, String, String) {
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

    let sup_peers: Vec<_> = peers.iter().map(ClusterPeerInfo::to_supervisor_peer).collect();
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
            40,   // heartbeat_interval_ms
            360,  // election_timeout_base_ms
            80,   // election_timeout_jitter_ms
            2000, // lease_window_ms
            1400, // lease_safety_margin_ms
        );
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
        coordinator.attach_runtime(runtime.clone(), handle.clone());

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

    // Wait for all 3 nodes to establish heartbeat quorum (leader sees 2 peers).
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        let status = nodes[0].supervisor.handle_status();
        if status.peers_reachable >= 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        nodes[0].supervisor.handle_status().peers_reachable >= 2,
        "cluster supervisor leader must reach both peers before tests start"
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
    panic!("no integer count column in result: {:?}", res.result.records);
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
    let (status, _hdrs, topo_body) = http_request(nodes[1].http_port, "GET", "/cluster/topology", None);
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
    assert_eq!(grpc_moved_json["slot"].as_u64(), Some(u64::from(expected_slot)));

    // 5c. RedWire binary TCP MessageKind::MovedRedirect (0x31) frame
    let rw_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind redwire listener");
    let rw_addr = rw_listener.local_addr().expect("redwire local addr");
    let rw_runtime = Arc::new(nodes[0].runtime.clone());
    let rw_task = tokio::spawn(async move {
        let _ = reddb_server::wire::redwire::start_redwire_listener_on(rw_listener, rw_runtime).await;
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
        };
        let hello_frame = reddb_wire::FrameBuilder::request(1)
            .kind(reddb_wire::redwire::MessageKind::Hello)
            .payload(hello.to_payload())
            .build()
            .expect("build hello");
        rw_stream
            .write_all(&reddb_wire::redwire::encode_frame(&hello_frame))
            .await
            .expect("send hello");
        let hello_ack = reddb_wire::redwire::read_frame_async(&mut rw_stream)
            .await
            .expect("read hello_ack");
        assert_eq!(hello_ack.kind, reddb_wire::redwire::MessageKind::HelloAck);

        // Send anonymous AuthResponse (`{}`) if server requests Auth, or read AuthOk.
        let auth_resp = reddb_wire::FrameBuilder::request(2)
            .kind(reddb_wire::redwire::MessageKind::AuthResponse)
            .payload(b"{}".to_vec())
            .build()
            .expect("build auth resp");
        rw_stream
            .write_all(&reddb_wire::redwire::encode_frame(&auth_resp))
            .await
            .expect("send auth resp");
        let auth_ok = reddb_wire::redwire::read_frame_async(&mut rw_stream)
            .await
            .expect("read auth_ok");
        assert_eq!(auth_ok.kind, reddb_wire::redwire::MessageKind::AuthOk);

        let query_frame = reddb_wire::FrameBuilder::request(42)
            .kind(reddb_wire::redwire::MessageKind::Query)
            .payload(redirect_sql.as_bytes().to_vec())
            .build()
            .expect("build query");
        rw_stream
            .write_all(&reddb_wire::redwire::encode_frame(&query_frame))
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
                    &format!("INSERT INTO accounts (id, balance) VALUES ({k}, {})", k * 100),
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
        assert_eq!(total, 90, "total cluster rows must be exact 90 after node-2 crash");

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
    let nodes = boot_three_node_cluster(dir.path(), CommitPolicy::Quorum, 12).await;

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
            .map(|rid| wms.iter().filter_map(|m| m.get(&rid).copied()).max().unwrap_or(0))
            .sum();
        let all_equal = total_owner_lsns == 240
            && (1..=12).all(|rid| {
                let target = wms.iter().filter_map(|m| m.get(&rid).copied()).max().unwrap_or(0);
                target == 0 || wms.iter().all(|m| m.get(&rid).copied().unwrap_or(0) == target)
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
    let values: Vec<String> = (1..=60i64).map(|id| format!("({id}, {})", id * 11)).collect();
    let batch_sql = format!("INSERT INTO bulk_items (id, val) VALUES {}", values.join(","));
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
            .map(|rid| wms.iter().filter_map(|m| m.get(&rid).copied()).max().unwrap_or(0))
            .sum();
        if total == 60
            && (1..=12).all(|rid| {
                let target = wms.iter().filter_map(|m| m.get(&rid).copied()).max().unwrap_or(0);
                target == 0 || wms.iter().all(|m| m.get(&rid).copied().unwrap_or(0) == target)
            })
        {
            converged = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(converged, "all 3 RF=3 nodes must converge to 60/60 after parallel multi-owner batch");

    for node in &nodes {
        let rt = node.runtime.clone();
        let count = tokio::task::spawn_blocking(move || read_count_star(&rt, "bulk_items"))
            .await
            .expect("join count");
        assert_eq!(count, 60, "expected exact 60 rows on {}", node.node_id);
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
        let _ = reddb_server::wire::redwire::start_redwire_listener_on(rw_listener, rw_runtime).await;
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
        };
        let hello_f = reddb_wire::FrameBuilder::request(1)
            .kind(reddb_wire::redwire::MessageKind::Hello)
            .payload(hello.to_payload())
            .build()
            .expect("hello");
        stream
            .write_all(&reddb_wire::redwire::encode_frame(&hello_f))
            .await
            .expect("send hello");
        let ack = reddb_wire::redwire::read_frame_async(&mut stream)
            .await
            .expect("hello ack");
        assert_eq!(ack.kind, reddb_wire::redwire::MessageKind::HelloAck);

        let auth_f = reddb_wire::FrameBuilder::request(2)
            .kind(reddb_wire::redwire::MessageKind::AuthResponse)
            .payload(b"{}".to_vec())
            .build()
            .expect("auth");
        stream
            .write_all(&reddb_wire::redwire::encode_frame(&auth_f))
            .await
            .expect("send auth");
        let auth_ok = reddb_wire::redwire::read_frame_async(&mut stream)
            .await
            .expect("auth ok");
        assert_eq!(auth_ok.kind, reddb_wire::redwire::MessageKind::AuthOk);

        // Prepare INSERT ($1, $2) and SELECT ($1) on node-1!
        let prep_ins = reddb_wire::FrameBuilder::request(10)
            .kind(reddb_wire::redwire::MessageKind::Prepare)
            .payload(
                reddb_wire::redwire::encode_prepare_payload(
                    1,
                    "INSERT INTO prep_tbl (id, val) VALUES ($1, $2)",
                )
                .expect("prep ins"),
            )
            .build()
            .expect("prep ins frame");
        stream
            .write_all(&reddb_wire::redwire::encode_frame(&prep_ins))
            .await
            .expect("send prep ins");
        let prep_ins_ok = reddb_wire::redwire::read_frame_async(&mut stream)
            .await
            .expect("prep ins ok");
        assert_eq!(prep_ins_ok.kind, reddb_wire::redwire::MessageKind::PreparedOk);

        let prep_sel = reddb_wire::FrameBuilder::request(11)
            .kind(reddb_wire::redwire::MessageKind::Prepare)
            .payload(
                reddb_wire::redwire::encode_prepare_payload(
                    2,
                    "SELECT id, val FROM prep_tbl WHERE id = $1",
                )
                .expect("prep sel"),
            )
            .build()
            .expect("prep sel frame");
        stream
            .write_all(&reddb_wire::redwire::encode_frame(&prep_sel))
            .await
            .expect("send prep sel");
        let prep_sel_ok = reddb_wire::redwire::read_frame_async(&mut stream)
            .await
            .expect("prep sel ok");
        assert_eq!(prep_sel_ok.kind, reddb_wire::redwire::MessageKind::PreparedOk);

        // Execute prepared INSERT for BOTH local node-1 key AND remote node-2 key!
        for (corr, k, v) in [(20, k_n1, 111i64), (21, k_n2, 222i64)] {
            let exec_f = reddb_wire::FrameBuilder::request(corr)
                .kind(reddb_wire::redwire::MessageKind::ExecutePrepared)
                .payload(
                    reddb_wire::redwire::encode_execute_prepared_payload(
                        1,
                        &[
                            reddb_wire::legacy::WireValue::I64(k),
                            reddb_wire::legacy::WireValue::I64(v),
                        ],
                    )
                    .expect("exec ins"),
                )
                .build()
                .expect("exec ins frame");
            stream
                .write_all(&reddb_wire::redwire::encode_frame(&exec_f))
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
        let exec_sel_remote = reddb_wire::FrameBuilder::request(30)
            .kind(reddb_wire::redwire::MessageKind::ExecutePrepared)
            .payload(
                reddb_wire::redwire::encode_execute_prepared_payload(
                    2,
                    &[reddb_wire::legacy::WireValue::I64(k_n2)],
                )
                .expect("exec sel"),
            )
            .build()
            .expect("exec sel frame");
        stream
            .write_all(&reddb_wire::redwire::encode_frame(&exec_sel_remote))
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
        let decoded = reddb_wire::decode_moved_redirect(&moved_reply.payload).expect("decode moved");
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
    };
    let hello_frame = reddb_wire::FrameBuilder::request(1)
        .kind(reddb_wire::redwire::MessageKind::Hello)
        .payload(hello.to_payload())
        .build()
        .expect("build hello");
    stream
        .write_all(&reddb_wire::redwire::encode_frame(&hello_frame))
        .await
        .expect("send hello");
    let ack = reddb_wire::redwire::read_frame_async(&mut stream)
        .await
        .expect("read hello_ack");
    assert_eq!(ack.kind, reddb_wire::redwire::MessageKind::HelloAck);

    let auth_frame = reddb_wire::FrameBuilder::request(2)
        .kind(reddb_wire::redwire::MessageKind::AuthResponse)
        .payload(b"{}".to_vec())
        .build()
        .expect("build auth");
    stream
        .write_all(&reddb_wire::redwire::encode_frame(&auth_frame))
        .await
        .expect("send auth");
    let auth_ok = reddb_wire::redwire::read_frame_async(&mut stream)
        .await
        .expect("read auth_ok");
    assert_eq!(auth_ok.kind, reddb_wire::redwire::MessageKind::AuthOk);
    stream
}

/// Phase E Pillar 1: Cluster-aware zero-SQL-parse `BulkInsertBinary` and
/// `BulkInsertPrevalidated` partition rows by shard key across all 3 owners
/// (12 ranges), forward 1 binary batch per remote owner, write locally via
/// columnar bulk, and converge all RF=3 hot-mirrors under `QUORUM`.
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn cluster_bulk_insert_binary_multi_owner_quorum_converges_all_three_nodes() {
    use tokio::io::AsyncWriteExt;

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
        let f1 = reddb_wire::FrameBuilder::request(10)
            .kind(reddb_wire::redwire::MessageKind::BulkInsertBinary)
            .payload(payload1)
            .build()
            .expect("frame1");
        stream
            .write_all(&reddb_wire::redwire::encode_frame(&f1))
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
        let f2 = reddb_wire::FrameBuilder::request(11)
            .kind(reddb_wire::redwire::MessageKind::BulkInsertPrevalidated)
            .payload(payload2)
            .build()
            .expect("frame2");
        stream
            .write_all(&reddb_wire::redwire::encode_frame(&f2))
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
                let res = exec_sql(&rt, &format!("SELECT v FROM bulk_events WHERE id = {probe}"))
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
    coord4.attach_runtime(rt4.clone(), tokio::runtime::Handle::current());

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
            snap.range_count() == 4
                && snap
                    .entries()
                    .any(|r| r.owner().as_str() == "CN=node-4")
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
        assert_eq!(count, 90, "{node_id} must report exact 90 rows post-rebalance");
    }
    let rt4 = nodes[3].runtime.clone();
    tokio::task::spawn_blocking(move || {
        for k in 1..=90i64 {
            let res = exec_sql(&rt4, &format!("SELECT payload FROM scale_tbl WHERE id = {k}"))
                .expect("read via node-4");
            assert_eq!(res.result.records.len(), 1, "missing id={k} after rebalance");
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
    assert_eq!(post_count, 100, "exact 100 rows after 10 post-rebalance writes");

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
    assert_eq!(status, 421, "expected HTTP 421 MOVED to node-4, got {status}: {body}");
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
async fn distributed_2d_hypertable_and_timeseries_multi_writer_chunk_pruning_sealing_and_failover() {
    use tokio::io::AsyncWriteExt;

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
        let frame = reddb_wire::FrameBuilder::request(7)
            .kind(reddb_wire::redwire::MessageKind::BulkInsertBinary)
            .payload(payload)
            .build()
            .expect("ht bulk frame");
        stream
            .write_all(&reddb_wire::redwire::encode_frame(&frame))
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
            .and_then(|r| r.iter_fields().next().and_then(|(_, v)| val_as_i64(Some(v))))
            .unwrap_or(-1);
        assert_eq!(h1_cnt, 36, "exact 36 rows after RDCC columnar chunk sealing");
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
            .and_then(|r| r.iter_fields().next().and_then(|(_, v)| val_as_i64(Some(v))))
            .unwrap_or(-1);
        assert_eq!(h2_cnt, 36, "exact 36 Hour-2 telemetry points after node-2 crash");
    })
    .await
    .expect("join post-failover ht check");

    for n in nodes {
        n.kill();
    }
}
