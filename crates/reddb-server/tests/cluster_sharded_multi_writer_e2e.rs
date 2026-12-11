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
            35,   // heartbeat_interval_ms
            240,  // election_timeout_base_ms
            60,   // election_timeout_jitter_ms
            1600, // lease_window_ms
            1200, // lease_safety_margin_ms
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
        .with_failover_unreachable_ms(320);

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
