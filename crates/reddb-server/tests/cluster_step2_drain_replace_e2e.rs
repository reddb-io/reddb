//! Wave 2 — Step 2 PR 2 end-to-end crash/kill verification:
//! 1. Unsafe drain refusal (3-node RF=3, wrong-zone 4th node) and zero-RF-drop
//!    online replacement (`join_member` with `failure_domains` -> `drain_member`
//!    under live writes -> `remove_drained_member`) preserving `{z1, z2, z3}`
//!    spread and 100% key/value parity across node restart.
//! 2. Draining members receive zero ranges on `CREATE TABLE`, premature
//!    `remove_drained_member` refuses fail-closed while ranges remain, and HTTP
//!    cluster drain/remove/status endpoints enforce 409 / 400 / 200 contracts.
//! 3. Supervisor leader kill mid-drain persists `draining_peers` in
//!    `FileControlPlaneLog` across failover & restart and resumes drain/remove
//!    cleanly with zero lost writes.
//! 4. Crashed member force-remove refuses planned removal and blank reason,
//!    returns durable `ForceRemoveAudit`, removes dead member, and fences the
//!    old ownership epoch when the crashed member restarts from disk.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use reddb_grpc_proto::supervisor::ClusterRangeBatchRequest;
use reddb_server::api::RedDBOptions;
use reddb_server::auth::{AuthConfig, AuthStore};
use reddb_server::cluster::failure_domain::{FailureDomainMap, SpreadLevel};
use reddb_server::cluster::live_coordinator::node_id_from_identity;
use reddb_server::cluster::{ClusterConfig, ClusterPeerInfo, CollectionId, LiveClusterCoordinator};
use reddb_server::grpc::{GrpcServerOptions, RedDBGrpcServer};
use reddb_server::replication::supervisor::{SupervisorConfig, SupervisorMode, SupervisorNode};
use reddb_server::replication::{CommitPolicy, FailoverProfile};
use reddb_server::runtime::query_request::{PreparedRegistry, QueryRequest, QueryRequestExecutor};
use reddb_server::runtime::RedDBRuntime;
use reddb_server::server::RedDBServer;
use reddb_types::Value;

fn bind_free_tcp() -> (TcpListener, u16) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    let port = listener.local_addr().expect("local addr").port();
    (listener, port)
}

async fn bind_tcp_with_retry(port: u16) -> TcpListener {
    let addr = format!("127.0.0.1:{port}");
    for attempt in 0..40u32 {
        match TcpListener::bind(&addr) {
            Ok(listener) => return listener,
            Err(_) if attempt < 39 => tokio::time::sleep(Duration::from_millis(25)).await,
            Err(err) => panic!("rebind {addr} failed after retries: {err}"),
        }
    }
    unreachable!("retry loop returns or panics")
}

async fn open_runtime_with_retry(db_path: PathBuf) -> RedDBRuntime {
    for attempt in 0..40u32 {
        let path_clone = db_path.clone();
        let res = tokio::task::spawn_blocking(move || {
            RedDBRuntime::with_options(RedDBOptions::persistent(&path_clone))
        })
        .await
        .expect("join open runtime");
        match res {
            Ok(rt) => return rt,
            Err(_) if attempt < 39 => tokio::time::sleep(Duration::from_millis(25)).await,
            Err(err) => panic!("open runtime {} failed: {err}", db_path.display()),
        }
    }
    unreachable!("retry loop returns or panics")
}

fn exec_sql(
    runtime: &RedDBRuntime,
    sql: &str,
) -> Result<reddb_server::runtime::OwnedQueryResult, reddb_server::api::RedDBError> {
    let prepared = PreparedRegistry::new();
    QueryRequestExecutor::new(runtime, &prepared).execute(QueryRequest::sql(sql, Vec::new()))
}

fn val_as_i64(val: Option<&Value>) -> Option<i64> {
    match val? {
        Value::Integer(n) | Value::BigInt(n) => Some(*n),
        Value::UnsignedInteger(u) => i64::try_from(*u).ok(),
        _ => None,
    }
}

fn http_request(addr: SocketAddr, method: &str, path: &str, body: &str) -> (u16, String) {
    let mut stream = TcpStream::connect(addr).expect("connect test http server");
    stream
        .set_read_timeout(Some(Duration::from_secs(30)))
        .expect("set http read timeout");
    write!(
        stream,
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\n\
         Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
    .expect("write http request");
    let mut raw = String::new();
    stream.read_to_string(&mut raw).expect("read http response");
    let status = raw
        .split(' ')
        .nth(1)
        .and_then(|code| code.parse::<u16>().ok())
        .unwrap_or_else(|| panic!("malformed HTTP response: {raw}"));
    let body_text = raw
        .split_once("\r\n\r\n")
        .map(|(_, b)| b.to_owned())
        .unwrap_or_default();
    (status, body_text)
}

fn keys_owned_by(
    coord: &LiveClusterCoordinator,
    collection: &str,
    target_node_id: &str,
    start: i64,
    count: usize,
) -> Vec<i64> {
    let catalog = coord.catalog_snapshot();
    let coll_id = CollectionId::new(collection).expect("collection id");
    let mut found = Vec::with_capacity(count);
    let mut key = start;
    while found.len() < count {
        if let Some(range) = catalog.route_shard_key(&coll_id, key.to_string().as_bytes()) {
            if node_id_from_identity(range.owner()) == target_node_id {
                found.push(key);
            }
        }
        key += 1;
    }
    found
}

fn is_retryable_live_write_err(err: &reddb_server::api::RedDBError) -> bool {
    let msg = err.to_string().to_ascii_lowercase();
    msg.contains("stale ownership epoch")
        || msg.contains("fenced by hot-mirror")
        || msg.contains("not range owner")
        || msg.contains("expected epoch")
        || msg.contains("moved")
        || msg.contains("range transfer")
        || msg.contains("quorum")
        || msg.contains("unavailable")
        || msg.contains("forwarded query outcome unknown")
        || msg.contains("timeout")
}

struct LiveClusterNode {
    node_id: String,
    grpc_port: u16,
    db_path: PathBuf,
    runtime: RedDBRuntime,
    supervisor: Arc<SupervisorNode>,
    coordinator: Arc<LiveClusterCoordinator>,
    grpc_task: Option<tokio::task::JoinHandle<()>>,
    node_rt: Option<tokio::runtime::Runtime>,
}

impl LiveClusterNode {
    async fn kill_and_release(mut self) {
        self.supervisor.stop();
        if let Some(task) = self.grpc_task.take() {
            task.abort();
            let _ = task.await;
        }
        self.runtime.detach_cluster_coordinator();
        let rt = self.runtime.clone();
        let node_rt = self.node_rt.take();
        drop(self);
        let _ = tokio::task::spawn_blocking(move || {
            if let Some(nrt) = node_rt {
                nrt.shutdown_timeout(Duration::from_secs(2));
            }
            let _ = rt.graceful_shutdown(false);
            drop(rt);
        })
        .await;
    }
}

impl Drop for LiveClusterNode {
    fn drop(&mut self) {
        self.supervisor.stop();
        if let Some(task) = self.grpc_task.take() {
            task.abort();
        }
        if let Some(nrt) = self.node_rt.take() {
            nrt.shutdown_background();
        }
    }
}

struct NodeBootParams {
    cluster_id: String,
    node_id: String,
    grpc_port: u16,
    listener: TcpListener,
    db_path: PathBuf,
    peers: Vec<ClusterPeerInfo>,
    domains: BTreeMap<String, FailureDomainMap>,
    spread_key: Option<SpreadLevel>,
    replication_factor: usize,
    ranges_per_collection: usize,
    commit_policy: CommitPolicy,
    failover_unreachable_ms: u64,
    lease_window_ms: u64,
    lease_safety_margin_ms: u64,
}

async fn boot_single_node(params: NodeBootParams) -> LiveClusterNode {
    if let Some(parent) = params.db_path.parent() {
        std::fs::create_dir_all(parent).expect("mkdir node dir");
    }
    let runtime = open_runtime_with_retry(params.db_path.clone()).await;
    let grpc_addr = format!("http://127.0.0.1:{}", params.grpc_port);
    let sup_peers: Vec<_> = params
        .peers
        .iter()
        .map(ClusterPeerInfo::to_supervisor_peer)
        .collect();
    let sup_cfg = SupervisorConfig::from_failover_profile(
        params.node_id.clone(),
        grpc_addr.clone(),
        sup_peers,
        FailoverProfile::AGGRESSIVE,
    )
    .with_cluster_id(params.cluster_id.clone())
    .with_mode(SupervisorMode::ShardedCluster)
    .with_timings(
        40,
        360,
        80,
        params.lease_window_ms,
        params.lease_safety_margin_ms,
    );
    let supervisor = SupervisorNode::new_data(runtime.clone(), sup_cfg);

    let mut cluster_cfg = ClusterConfig::new(
        params.cluster_id,
        params.node_id.clone(),
        grpc_addr.clone(),
        String::new(),
        String::new(),
        params.peers,
    )
    .with_replication_factor(params.replication_factor)
    .with_ranges_per_collection(params.ranges_per_collection)
    .with_default_commit_policy(params.commit_policy)
    .with_failover_unreachable_ms(params.failover_unreachable_ms)
    .with_failure_domains(params.domains);
    if let Some(level) = params.spread_key {
        cluster_cfg = cluster_cfg.with_spread_key(level);
    }

    let node_rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("build per-node tokio runtime");
    let node_handle = node_rt.handle().clone();

    let coordinator = LiveClusterCoordinator::new(cluster_cfg, Arc::clone(&supervisor));
    coordinator
        .attach_runtime(runtime.clone(), node_handle.clone())
        .expect("attach runtime");

    let auth_store = Arc::new(AuthStore::new(AuthConfig {
        enabled: false,
        require_auth: false,
        ..AuthConfig::default()
    }));
    let grpc_server = RedDBGrpcServer::with_options(
        runtime.clone(),
        GrpcServerOptions {
            bind_addr: format!("127.0.0.1:{}", params.grpc_port),
            tls: None,
        },
        auth_store,
    )
    .with_supervisor(Arc::clone(&supervisor));

    let listener = params.listener;
    let grpc_task = node_handle.spawn(async move {
        let _ = grpc_server.serve_on(listener).await;
    });

    LiveClusterNode {
        node_id: params.node_id,
        grpc_port: params.grpc_port,
        db_path: params.db_path,
        runtime,
        supervisor,
        coordinator,
        grpc_task: Some(grpc_task),
        node_rt: Some(node_rt),
    }
}

async fn wait_for_cluster_ready(nodes: &[LiveClusterNode], min_peers_reachable: u32) {
    let deadline = Instant::now() + Duration::from_secs(15);
    while Instant::now() < deadline {
        let has_leader = nodes.iter().any(|n| {
            n.supervisor.is_control_leader()
                && n.supervisor.handle_status().peers_reachable >= min_peers_reachable
        });
        let all_leased = nodes.iter().all(|n| n.supervisor.has_valid_cluster_lease());
        if has_leader && all_leased {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("cluster failed to elect leader with {min_peers_reachable} reachable peers and leases");
}

fn find_leader(nodes: &[LiveClusterNode]) -> &LiveClusterNode {
    nodes
        .iter()
        .find(|n| n.supervisor.is_control_leader())
        .expect("active control leader")
}

async fn boot_zoned_cluster(
    dir: &Path,
    cluster_id: &str,
    node_specs: &[(&str, &str)],
    spread_key: Option<SpreadLevel>,
    rf: usize,
    ranges_per_collection: usize,
    failover_unreachable_ms: u64,
) -> (
    Vec<LiveClusterNode>,
    Vec<ClusterPeerInfo>,
    BTreeMap<String, FailureDomainMap>,
) {
    let mut domains = BTreeMap::new();
    let mut listeners = Vec::with_capacity(node_specs.len());
    let mut peers = Vec::with_capacity(node_specs.len());

    for (node_id, fd_spec) in node_specs {
        let fd = FailureDomainMap::parse_member_spec(fd_spec).expect("valid member spec");
        let (listener, port) = bind_free_tcp();
        let grpc_addr = format!("http://127.0.0.1:{port}");
        peers.push(
            ClusterPeerInfo::data(*node_id, grpc_addr, "", "")
                .with_failure_domains(fd.as_map().clone()),
        );
        domains.insert((*node_id).to_owned(), fd);
        listeners.push(((*node_id).to_owned(), listener, port));
    }

    let mut nodes = Vec::with_capacity(listeners.len());
    for (node_id, listener, grpc_port) in listeners {
        let db_path = dir.join(&node_id).join("data.rdb");
        let node = boot_single_node(NodeBootParams {
            cluster_id: cluster_id.to_owned(),
            node_id,
            grpc_port,
            listener,
            db_path,
            peers: peers.clone(),
            domains: domains.clone(),
            spread_key: spread_key.clone(),
            replication_factor: rf,
            ranges_per_collection,
            commit_policy: CommitPolicy::Quorum,
            failover_unreachable_ms,
            lease_window_ms: 2_500,
            lease_safety_margin_ms: 2_200,
        })
        .await;
        nodes.push(node);
    }

    let expected_remote = u32::try_from(node_specs.len().saturating_sub(1)).expect("peer count");
    wait_for_cluster_ready(&nodes, expected_remote).await;
    (nodes, peers, domains)
}

async fn boot_and_join_replacement(
    dir: &Path,
    cluster_id: &str,
    node_id: &str,
    fd_spec: &str,
    existing_nodes: &mut Vec<LiveClusterNode>,
    peers: &mut Vec<ClusterPeerInfo>,
    domains: &mut BTreeMap<String, FailureDomainMap>,
    rf: usize,
    ranges_per_collection: usize,
    failover_unreachable_ms: u64,
) {
    let fd = FailureDomainMap::parse_member_spec(fd_spec).expect("valid replacement spec");
    let (listener, port) = bind_free_tcp();
    let grpc_addr = format!("http://127.0.0.1:{port}");
    let peer =
        ClusterPeerInfo::data(node_id, grpc_addr, "", "").with_failure_domains(fd.as_map().clone());
    peers.push(peer.clone());
    domains.insert(node_id.to_owned(), fd);

    let new_node = boot_single_node(NodeBootParams {
        cluster_id: cluster_id.to_owned(),
        node_id: node_id.to_owned(),
        grpc_port: port,
        listener,
        db_path: dir.join(node_id).join("data.rdb"),
        peers: peers.clone(),
        domains: domains.clone(),
        spread_key: Some(SpreadLevel::Zone),
        replication_factor: rf,
        ranges_per_collection,
        commit_policy: CommitPolicy::Quorum,
        failover_unreachable_ms,
        lease_window_ms: 2_500,
        lease_safety_margin_ms: 2_200,
    })
    .await;

    let leader = find_leader(existing_nodes);
    leader
        .coordinator
        .join_member(peer)
        .await
        .expect("join replacement member");
    existing_nodes.push(new_node);

    let expected_remote = u32::try_from(existing_nodes.len().saturating_sub(1)).expect("peers");
    wait_for_cluster_ready(existing_nodes, expected_remote).await;

    let sync_deadline = Instant::now() + Duration::from_secs(8);
    while Instant::now() < sync_deadline {
        let all_synced = existing_nodes.iter().all(|n| {
            n.coordinator.sync_from_supervisor_log();
            n.coordinator.peer_info(node_id).is_some()
        });
        if all_synced {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

fn read_all_orders(runtime: &RedDBRuntime, table: &str) -> BTreeMap<i64, String> {
    let res = exec_sql(
        runtime,
        &format!("SELECT id, label FROM {table} ORDER BY id"),
    )
    .expect("select");
    let mut rows = BTreeMap::new();
    for rec in &res.result.records {
        let id = val_as_i64(rec.get("id")).expect("id col");
        let label = match rec.get("label").expect("label col") {
            Value::Text(t) => t.to_string(),
            other => panic!("expected Value::Text for label, got {other:?}"),
        };
        rows.insert(id, label);
    }
    rows
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn step2_drain_refuses_unsafe_and_replaces_member_zero_rf_drop_across_restart() {
    let dir = tempfile::tempdir().expect("tempdir");
    let initial_specs = [
        ("node-1", "region=us-east-1,zone=z1,host=h1,disk=d1"),
        ("node-2", "region=us-east-1,zone=z2,host=h2,disk=d2"),
        ("node-3", "region=us-east-1,zone=z3,host=h3,disk=d3"),
    ];
    let (mut nodes, mut peers, mut domains) = boot_zoned_cluster(
        dir.path(),
        "step2-drain-replace-cluster",
        &initial_specs,
        Some(SpreadLevel::Zone),
        3,
        3,
        10_000,
    )
    .await;
    let initial_peers = peers.clone();
    let initial_domains = domains.clone();

    // 1. Create RF=3 zoned table and seed 18 deterministic rows.
    let rt0 = nodes[0].runtime.clone();
    let mut expected_rows = BTreeMap::new();
    for id in 1..=18i64 {
        expected_rows.insert(id, format!("pre-{id}"));
    }
    tokio::task::spawn_blocking(move || {
        exec_sql(&rt0, "CREATE TABLE orders (id INT PRIMARY KEY, label TEXT)")
            .expect("create orders");
        for id in 1..=18i64 {
            exec_sql(
                &rt0,
                &format!("INSERT INTO orders (id, label) VALUES ({id}, 'pre-{id}')"),
            )
            .expect("seed pre-drain row");
        }
    })
    .await
    .expect("join seed writes");

    // 2. Draining node-3 on a 3-node RF=3 cluster MUST be refused fail-closed.
    let err_3node = find_leader(&nodes)
        .coordinator
        .drain_member("node-3")
        .await
        .expect_err("3-node RF=3 drain must fail closed");
    assert!(
        err_3node.to_string().contains("below required RF 3"),
        "unexpected 3-node drain refusal: {err_3node}"
    );
    assert!(!find_leader(&nodes).coordinator.is_member_draining("node-3"));

    // 3. Join node-4 in the WRONG zone (`z2`) -> drain of `node-3` (sole `z3`) MUST still refuse.
    boot_and_join_replacement(
        dir.path(),
        "step2-drain-replace-cluster",
        "node-4",
        "region=us-east-1,zone=z2,host=h4,disk=d4",
        &mut nodes,
        &mut peers,
        &mut domains,
        3,
        3,
        10_000,
    )
    .await;

    let err_wrong_zone = find_leader(&nodes)
        .coordinator
        .drain_member("node-3")
        .await
        .expect_err("wrong-zone replacement must still refuse drain of sole z3 member");
    assert!(
        err_wrong_zone
            .to_string()
            .contains("distinct \"zone\" domains"),
        "unexpected wrong-zone drain refusal: {err_wrong_zone}"
    );
    assert!(!find_leader(&nodes).coordinator.is_member_draining("node-3"));

    // 4. Join node-5 in the REQUIRED zone (`z3`).
    boot_and_join_replacement(
        dir.path(),
        "step2-drain-replace-cluster",
        "node-5",
        "region=us-east-1,zone=z3,host=h5,disk=d5",
        &mut nodes,
        &mut peers,
        &mut domains,
        3,
        3,
        10_000,
    )
    .await;

    // 5. Run live writes + continuous RF=3 invariant observer concurrently during drain of node-3.
    let stop_live = Arc::new(AtomicBool::new(false));
    let rf_dropped = Arc::new(AtomicBool::new(false));
    let live_committed = Arc::new(Mutex::new(BTreeMap::<i64, String>::new()));

    let stop_observer = Arc::clone(&stop_live);
    let rf_dropped_observer = Arc::clone(&rf_dropped);
    let observer_coord = Arc::clone(&find_leader(&nodes).coordinator);
    let observer_task = tokio::spawn(async move {
        let coll = CollectionId::new("orders").expect("orders coll");
        while !stop_observer.load(Ordering::Acquire) {
            observer_coord.sync_from_supervisor_log();
            let snap = observer_coord.catalog_snapshot();
            for range in snap.ranges_for(&coll) {
                let copies = 1 + range.hot_mirror_replicas().len();
                if copies < 3 {
                    rf_dropped_observer.store(true, Ordering::Release);
                }
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    });

    let stop_writer = Arc::clone(&stop_live);
    let writer_rt = nodes[0].runtime.clone();
    let writer_committed = Arc::clone(&live_committed);
    let writer_task = tokio::task::spawn_blocking(move || {
        for seq in 0..24i64 {
            if stop_writer.load(Ordering::Acquire) && seq >= 12 {
                break;
            }
            let id = 1_000 + seq;
            let label = format!("live-{id}");
            let sql = format!("INSERT INTO orders (id, label) VALUES ({id}, '{label}')");
            let mut committed = false;
            for _attempt in 0..40usize {
                match exec_sql(&writer_rt, &sql) {
                    Ok(_) => {
                        committed = true;
                        break;
                    }
                    Err(err) if is_retryable_live_write_err(&err) => {
                        std::thread::sleep(Duration::from_millis(25));
                    }
                    Err(err) => {
                        let check = exec_sql(
                            &writer_rt,
                            &format!("SELECT id FROM orders WHERE id = {id}"),
                        );
                        if matches!(check, Ok(ref res) if !res.result.records.is_empty()) {
                            committed = true;
                            break;
                        }
                        panic!("unexpected non-retryable live write error for id={id}: {err}");
                    }
                }
            }
            assert!(committed, "live write id={id} must commit during drain");
            writer_committed
                .lock()
                .expect("lock committed")
                .insert(id, label);
            std::thread::sleep(Duration::from_millis(15));
        }
    });

    let leader_coord = Arc::clone(&find_leader(&nodes).coordinator);
    let report = leader_coord
        .drain_member("node-3")
        .await
        .expect("drain node-3 with valid z3 replacement must succeed");

    stop_live.store(true, Ordering::Release);
    writer_task.await.expect("join live writer");
    observer_task.await.expect("join rf observer");

    assert!(
        !rf_dropped.load(Ordering::Acquire),
        "RF must NEVER drop below 3 at any instant during online member drain"
    );
    assert!(report.status.is_draining, "node-3 must be draining");
    assert!(
        report.status.owned_ranges.is_empty(),
        "node-3 must own 0 ranges after drain: {:?}",
        report.status.owned_ranges
    );
    assert!(
        report.status.replicated_ranges.is_empty(),
        "node-3 must replicate 0 ranges after drain: {:?}",
        report.status.replicated_ranges
    );
    assert!(report.status.removable, "drained node-3 must be removable");
    assert!(
        report.handoffs_completed >= 1,
        "at least 1 owned range handoff expected"
    );
    assert!(
        report.evacuations_completed >= 1,
        "at least 1 mirror evacuation expected"
    );

    // Verify topology_json reports state="draining" for node-3 before removal.
    let topo_draining: serde_json::Value =
        serde_json::from_str(&leader_coord.topology_json("orders").to_string())
            .expect("parse draining topology");
    let peer3_state = topo_draining["peers"]
        .as_array()
        .expect("peers")
        .iter()
        .find(|p| p["node_id"].as_str() == Some("node-3"))
        .and_then(|p| p["state"].as_str());
    assert_eq!(peer3_state, Some("draining"));

    // 6. Remove drained node-3 and stop it cleanly.
    nodes[0]
        .coordinator
        .remove_drained_member("node-3")
        .await
        .expect("remove drained node-3");
    let node3_idx = nodes
        .iter()
        .position(|n| n.node_id == "node-3")
        .expect("node-3 present");
    let removed_node3 = nodes.remove(node3_idx);
    removed_node3.kill_and_release().await;

    wait_for_cluster_ready(&nodes, 3).await;

    // 7. Verify post-removal RF=3 placement across {z1, z2, z3} with zero node-3 references.
    let expected_zones: BTreeSet<String> =
        ["z1", "z2", "z3"].into_iter().map(str::to_owned).collect();
    let coll_id = CollectionId::new("orders").expect("orders coll");
    let surviving_leader = find_leader(&nodes);
    surviving_leader.coordinator.sync_from_supervisor_log();
    let snap = surviving_leader.coordinator.catalog_snapshot();
    assert_eq!(snap.ranges_for(&coll_id).count(), 3);
    for range in snap.ranges_for(&coll_id) {
        let owner = node_id_from_identity(range.owner());
        let mirrors: Vec<String> = range
            .hot_mirror_replicas()
            .iter()
            .map(node_id_from_identity)
            .collect();
        let holders: Vec<String> = std::iter::once(owner).chain(mirrors).collect();
        assert_eq!(holders.len(), 3, "every range must remain RF=3");
        assert!(
            !holders.iter().any(|id| id == "node-3"),
            "removed node-3 must not hold range {}",
            range.range_id().value()
        );
        assert!(
            holders.iter().any(|id| id == "node-5"),
            "replacement node-5 (z3) must hold range {}",
            range.range_id().value()
        );
        let zones: BTreeSet<String> = holders
            .iter()
            .map(|id| {
                domains
                    .get(id)
                    .and_then(FailureDomainMap::zone)
                    .expect("zone label")
                    .to_owned()
            })
            .collect();
        assert_eq!(
            zones, expected_zones,
            "every RF=3 range must span {{z1, z2, z3}}"
        );
    }

    // 8. Restart surviving node-2 from disk (with its original 3-node static config)
    //    and verify RemoveMember persisted through FileControlPlaneLog across restart.
    let node2_idx = nodes
        .iter()
        .position(|n| n.node_id == "node-2")
        .expect("node-2 present");
    let node2 = nodes.remove(node2_idx);
    let node2_port = node2.grpc_port;
    let node2_path = node2.db_path.clone();
    node2.kill_and_release().await;

    let listener2 = bind_tcp_with_retry(node2_port).await;
    let restarted_node2 = boot_single_node(NodeBootParams {
        cluster_id: "step2-drain-replace-cluster".to_owned(),
        node_id: "node-2".to_owned(),
        grpc_port: node2_port,
        listener: listener2,
        db_path: node2_path,
        peers: initial_peers,
        domains: initial_domains,
        spread_key: Some(SpreadLevel::Zone),
        replication_factor: 3,
        ranges_per_collection: 3,
        commit_policy: CommitPolicy::Quorum,
        failover_unreachable_ms: 10_000,
        lease_window_ms: 2_500,
        lease_safety_margin_ms: 2_200,
    })
    .await;
    nodes.push(restarted_node2);
    wait_for_cluster_ready(&nodes, 3).await;

    let node2_ref = nodes
        .iter()
        .find(|n| n.node_id == "node-2")
        .expect("restarted node-2");
    node2_ref.coordinator.sync_from_supervisor_log();
    assert!(
        node2_ref.coordinator.peer_info("node-3").is_none(),
        "restarted node-2 must keep node-3 removed via FileControlPlaneLog"
    );
    assert!(
        node2_ref.coordinator.peer_info("node-5").is_some(),
        "restarted node-2 must recover joined node-5"
    );

    // 9. Insert post-removal rows and verify 100% key+value parity across all writes.
    for (id, label) in live_committed.lock().expect("lock committed").iter() {
        expected_rows.insert(*id, label.clone());
    }
    let rt_post = nodes[0].runtime.clone();
    for id in 2_001..=2_006i64 {
        expected_rows.insert(id, format!("post-{id}"));
    }
    tokio::task::spawn_blocking(move || {
        for id in 2_001..=2_006i64 {
            exec_sql(
                &rt_post,
                &format!("INSERT INTO orders (id, label) VALUES ({id}, 'post-{id}')"),
            )
            .expect("post-removal write");
        }
    })
    .await
    .expect("join post-removal writes");

    let rt_read = nodes[0].runtime.clone();
    let observed = tokio::task::spawn_blocking(move || read_all_orders(&rt_read, "orders"))
        .await
        .expect("join final read");
    assert_eq!(
        observed, expected_rows,
        "100% key+value parity must hold across pre-drain, live-drain, removal, and restart"
    );

    for node in nodes {
        node.kill_and_release().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn step2_drain_excludes_new_tables_and_refuses_premature_removal() {
    let dir = tempfile::tempdir().expect("tempdir");
    let specs = [
        ("node-1", "region=us-east-1,zone=z1,host=h1,disk=d1"),
        ("node-2", "region=us-east-1,zone=z2,host=h2,disk=d2"),
        ("node-3", "region=us-east-1,zone=z3,host=h3,disk=d3"),
        ("node-4", "region=us-east-1,zone=z3,host=h4,disk=d4"),
    ];
    let (nodes, _, _) = boot_zoned_cluster(
        dir.path(),
        "step2-drain-exclude-cluster",
        &specs,
        Some(SpreadLevel::Zone),
        3,
        4,
        10_000,
    )
    .await;

    // 1. Place table `t_before` across all 4 active nodes.
    let rt0 = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || {
        exec_sql(&rt0, "CREATE TABLE t_before (id INT PRIMARY KEY, v INT)")
            .expect("create t_before");
        for id in 1..=12i64 {
            exec_sql(
                &rt0,
                &format!("INSERT INTO t_before (id, v) VALUES ({id}, {})", id * 10),
            )
            .expect("insert t_before");
        }
    })
    .await
    .expect("join t_before");

    let leader = find_leader(&nodes);

    // 2. Removing a non-draining member must refuse fail-closed.
    let err_not_draining = leader
        .coordinator
        .remove_drained_member("node-3")
        .await
        .expect_err("non-draining removal must fail closed");
    assert!(
        err_not_draining
            .to_string()
            .contains("must be marked draining"),
        "unexpected non-draining error: {err_not_draining}"
    );

    // 3. Mark node-3 draining (valid: node-1(z1), node-2(z2), node-4(z3) remain).
    leader
        .coordinator
        .begin_drain_member("node-3")
        .await
        .expect("begin drain node-3");

    let sync_deadline = Instant::now() + Duration::from_secs(6);
    while Instant::now() < sync_deadline {
        if nodes.iter().all(|n| {
            n.coordinator.sync_from_supervisor_log();
            n.coordinator.is_member_draining("node-3")
        }) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    for node in &nodes {
        assert!(
            node.coordinator.is_member_draining("node-3"),
            "{} must observe node-3 draining",
            node.node_id
        );
    }

    // 4. CREATE TABLE `t_after` MUST place 0 owned ranges and 0 mirror replicas on node-3.
    let rt0 = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || {
        exec_sql(&rt0, "CREATE TABLE t_after (id INT PRIMARY KEY, v INT)").expect("create t_after");
        for id in 1..=12i64 {
            exec_sql(
                &rt0,
                &format!("INSERT INTO t_after (id, v) VALUES ({id}, {})", id * 20),
            )
            .expect("insert t_after");
        }
    })
    .await
    .expect("join t_after");

    let t_after_coll = CollectionId::new("t_after").expect("t_after coll");
    let snap = leader.coordinator.catalog_snapshot();
    assert_eq!(snap.ranges_for(&t_after_coll).count(), 4);
    for range in snap.ranges_for(&t_after_coll) {
        let owner = node_id_from_identity(range.owner());
        let mirrors: Vec<String> = range
            .hot_mirror_replicas()
            .iter()
            .map(node_id_from_identity)
            .collect();
        assert_ne!(owner, "node-3", "draining node-3 must own 0 t_after ranges");
        assert!(
            !mirrors.iter().any(|m| m == "node-3"),
            "draining node-3 must mirror 0 t_after ranges"
        );
        assert_eq!(1 + mirrors.len(), 3, "t_after must still be placed at RF=3");
    }

    // 5. Premature `remove_drained_member("node-3")` MUST refuse while `t_before` ranges remain.
    let err_premature = leader
        .coordinator
        .remove_drained_member("node-3")
        .await
        .expect_err("premature removal while ranges remain must fail closed");
    let err_msg = err_premature.to_string();
    assert!(
        err_msg.contains("still owns") || err_msg.contains("still replicates"),
        "unexpected premature removal error: {err_msg}"
    );
    assert!(leader.coordinator.peer_info("node-3").is_some());

    // 6. Verify HTTP admin/ops endpoints on live server:
    //    - GET /cluster/drain/status?node_id=node-3 & /v1/ops/cluster/drain/status
    //    - POST /cluster/remove returns 409 on remaining dependencies
    //    - POST /v1/admin/cluster/remove with force=true & blank reason returns 400
    //    - POST /cluster/join with invalid failure_domains returns 400
    let (http_listener, _) = bind_free_tcp();
    let http_addr = http_listener.local_addr().expect("http addr");
    let _http_handle =
        RedDBServer::new(leader.runtime.clone()).serve_in_background_on(http_listener);
    tokio::time::sleep(Duration::from_millis(80)).await;

    let (st_status, body_status, st_v1, st_rem, st_force_blank, st_bad_fd) =
        tokio::task::spawn_blocking(move || {
            let (s1, b1) =
                http_request(http_addr, "GET", "/cluster/drain/status?node_id=node-3", "");
            let (s2, _) = http_request(
                http_addr,
                "GET",
                "/v1/ops/cluster/drain/status?node_id=node-3",
                "",
            );
            let (s3, _) = http_request(
                http_addr,
                "POST",
                "/cluster/remove",
                r#"{"node_id":"node-3","force":false}"#,
            );
            let (s4, _) = http_request(
                http_addr,
                "POST",
                "/v1/admin/cluster/remove",
                r#"{"node_id":"node-3","force":true,"reason":"   "}"#,
            );
            let bad_join_body = concat!(
                r#"{"node_id":"node-bad","grpc_addr":"http://127.0.0.1:59999","#,
                r#""failure_domains":{"Zone":"bad"}}"#,
            );
            let (s5, _) = http_request(http_addr, "POST", "/cluster/join", bad_join_body);
            (s1, b1, s2, s3, s4, s5)
        })
        .await
        .expect("join http checks");

    assert_eq!(st_status, 200, "drain status body: {body_status}");
    assert_eq!(st_v1, 200, "canonical v1 drain status must return 200");
    let parsed_status: serde_json::Value =
        serde_json::from_str(&body_status).expect("parse drain status json");
    assert_eq!(parsed_status["is_draining"].as_bool(), Some(true));
    assert_eq!(parsed_status["removable"].as_bool(), Some(false));
    assert_eq!(
        st_rem, 409,
        "POST /cluster/remove with remaining ranges must return 409 Conflict"
    );
    assert_eq!(
        st_force_blank, 400,
        "POST /v1/admin/cluster/remove with blank force reason must return 400"
    );
    assert_eq!(
        st_bad_fd, 400,
        "POST /cluster/join with invalid uppercase failure_domains key must return 400"
    );

    for node in nodes {
        node.kill_and_release().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn step2_leader_kill_mid_drain_persists_state_and_resumes_cleanly() {
    let dir = tempfile::tempdir().expect("tempdir");
    let specs = [
        ("node-1", "region=us-east-1,zone=z1,host=h1,disk=d1"),
        ("node-2", "region=us-east-1,zone=z2,host=h2,disk=d2"),
        ("node-3", "region=us-east-1,zone=z3,host=h3,disk=d3"),
        ("node-4", "region=us-east-1,zone=z3,host=h4,disk=d4"),
    ];
    let (mut nodes, peers, domains) = boot_zoned_cluster(
        dir.path(),
        "step2-leader-kill-drain-cluster",
        &specs,
        Some(SpreadLevel::Zone),
        3,
        4,
        10_000,
    )
    .await;

    // 1. Seed initial table & rows.
    let mut expected_rows = BTreeMap::new();
    for id in 1..=16i64 {
        expected_rows.insert(id, format!("pre-{id}"));
    }
    let rt0 = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || {
        exec_sql(&rt0, "CREATE TABLE orders (id INT PRIMARY KEY, label TEXT)")
            .expect("create orders");
        for id in 1..=16i64 {
            exec_sql(
                &rt0,
                &format!("INSERT INTO orders (id, label) VALUES ({id}, 'pre-{id}')"),
            )
            .expect("seed orders");
        }
    })
    .await
    .expect("join seed writes");

    // 2. Commit BeginDrainMember on a non-leader z3 member.
    let leader_idx = nodes
        .iter()
        .position(|n| n.supervisor.is_control_leader())
        .expect("active leader");
    let drain_target = if nodes[leader_idx].node_id == "node-3" {
        "node-4".to_owned()
    } else {
        "node-3".to_owned()
    };
    nodes[leader_idx]
        .coordinator
        .begin_drain_member(&drain_target)
        .await
        .expect("commit BeginDrainMember");

    // Wait for all 4 nodes to persist BeginDrainMember in FileControlPlaneLog.
    let sync_deadline = Instant::now() + Duration::from_secs(6);
    while Instant::now() < sync_deadline {
        if nodes.iter().all(|n| {
            n.coordinator.sync_from_supervisor_log();
            n.coordinator.is_member_draining(&drain_target)
        }) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(nodes
        .iter()
        .all(|n| n.coordinator.is_member_draining(&drain_target)));

    // Write mid-drain rows before killing the leader.
    for id in 17..=24i64 {
        expected_rows.insert(id, format!("mid-{id}"));
    }
    let rt_mid = nodes[leader_idx].runtime.clone();
    tokio::task::spawn_blocking(move || {
        for id in 17..=24i64 {
            exec_sql(
                &rt_mid,
                &format!("INSERT INTO orders (id, label) VALUES ({id}, 'mid-{id}')"),
            )
            .expect("mid-drain insert");
        }
    })
    .await
    .expect("join mid-drain writes");

    // 3. Kill the Supervisor leader mid-drain!
    let killed_leader = nodes.remove(leader_idx);
    let killed_id = killed_leader.node_id.clone();
    let killed_port = killed_leader.grpc_port;
    let killed_path = killed_leader.db_path.clone();
    killed_leader.kill_and_release().await;

    // 4. Wait for surviving 3-of-4 nodes to elect a new Supervisor leader.
    let elect_deadline = Instant::now() + Duration::from_secs(12);
    while Instant::now() < elect_deadline {
        if nodes
            .iter()
            .any(|n| n.supervisor.is_control_leader() && n.supervisor.has_valid_cluster_lease())
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let new_leader = find_leader(&nodes);
    new_leader.coordinator.sync_from_supervisor_log();
    assert!(
        new_leader.coordinator.is_member_draining(&drain_target),
        "new leader {} must preserve draining_peers={{{drain_target}}} from FileControlPlaneLog",
        new_leader.node_id
    );

    // 5. Restart the killed leader from disk and verify it ALSO recovers draining state.
    let listener = bind_tcp_with_retry(killed_port).await;
    let restarted_leader = boot_single_node(NodeBootParams {
        cluster_id: "step2-leader-kill-drain-cluster".to_owned(),
        node_id: killed_id.clone(),
        grpc_port: killed_port,
        listener,
        db_path: killed_path,
        peers,
        domains: domains.clone(),
        spread_key: Some(SpreadLevel::Zone),
        replication_factor: 3,
        ranges_per_collection: 4,
        commit_policy: CommitPolicy::Quorum,
        failover_unreachable_ms: 10_000,
        lease_window_ms: 2_500,
        lease_safety_margin_ms: 2_200,
    })
    .await;
    assert!(
        restarted_leader
            .coordinator
            .is_member_draining(&drain_target),
        "restarted {killed_id} must recover draining_peers={{{drain_target}}} \
         from FileControlPlaneLog on boot"
    );
    nodes.push(restarted_leader);
    wait_for_cluster_ready(&nodes, 3).await;

    // 6. Resume and complete drain + safe removal cleanly on the surviving cluster.
    let resume_coord = Arc::clone(&find_leader(&nodes).coordinator);
    let report = resume_coord
        .drain_member(&drain_target)
        .await
        .expect("resumed drain must complete cleanly");
    assert!(report.status.owned_ranges.is_empty());
    assert!(report.status.replicated_ranges.is_empty());
    assert!(report.status.removable);

    let survivor_coord = Arc::clone(
        &nodes
            .iter()
            .find(|n| n.node_id != drain_target)
            .expect("surviving node")
            .coordinator,
    );
    survivor_coord
        .remove_drained_member(&drain_target)
        .await
        .expect("remove drained member after leader kill");

    let drained_idx = nodes
        .iter()
        .position(|n| n.node_id == drain_target)
        .expect("drained node");
    let drained_node = nodes.remove(drained_idx);
    drained_node.kill_and_release().await;

    wait_for_cluster_ready(&nodes, 2).await;

    // 7. Write post-removal rows and verify zero lost writes & exact parity.
    for id in 25..=32i64 {
        expected_rows.insert(id, format!("post-{id}"));
    }
    let rt_post = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || {
        for id in 25..=32i64 {
            exec_sql(
                &rt_post,
                &format!("INSERT INTO orders (id, label) VALUES ({id}, 'post-{id}')"),
            )
            .expect("post-removal insert");
        }
    })
    .await
    .expect("join post-removal writes");

    let rt_read = nodes[0].runtime.clone();
    let observed = tokio::task::spawn_blocking(move || read_all_orders(&rt_read, "orders"))
        .await
        .expect("join parity read");
    assert_eq!(
        observed, expected_rows,
        "all 32 rows must survive leader kill mid-drain, resume, and removal"
    );

    for node in nodes {
        node.kill_and_release().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn step2_crash_member_force_remove_audit_and_fencing() {
    let dir = tempfile::tempdir().expect("tempdir");
    let specs = [
        ("node-1", "region=us-east-1,zone=z1,host=h1,disk=d1"),
        ("node-2", "region=us-east-1,zone=z2,host=h2,disk=d2"),
        ("node-3", "region=us-east-1,zone=z3,host=h3,disk=d3"),
    ];
    let (mut nodes, peers, domains) = boot_zoned_cluster(
        dir.path(),
        "step2-force-remove-cluster",
        &specs,
        Some(SpreadLevel::Zone),
        3,
        3,
        60_000,
    )
    .await;

    // 1. Create table `orders` and seed 18 rows.
    let mut expected_rows = BTreeMap::new();
    for id in 1..=18i64 {
        expected_rows.insert(id, format!("seed-{id}"));
    }
    let rt0 = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || {
        exec_sql(&rt0, "CREATE TABLE orders (id INT PRIMARY KEY, label TEXT)")
            .expect("create orders");
        for id in 1..=18i64 {
            exec_sql(
                &rt0,
                &format!("INSERT INTO orders (id, label) VALUES ({id}, 'seed-{id}')"),
            )
            .expect("seed orders");
        }
    })
    .await
    .expect("join seed writes");

    let coll_id = CollectionId::new("orders").expect("orders coll");
    let snap_before = nodes[0].coordinator.catalog_snapshot();
    let node3_owned: Vec<(u64, u64)> = snap_before
        .ranges_for(&coll_id)
        .filter(|r| node_id_from_identity(r.owner()) == "node-3")
        .map(|r| (r.range_id().value(), r.epoch().value()))
        .collect();
    assert!(
        !node3_owned.is_empty(),
        "node-3 must own at least 1 range before crash"
    );
    let (fenced_range_id, old_epoch) = node3_owned[0];
    let fenced_key = keys_owned_by(&nodes[0].coordinator, "orders", "node-3", 5_000, 1)[0];

    // Wait briefly so all mirrors report fresh watermarks to the leader.
    tokio::time::sleep(Duration::from_millis(150)).await;

    // 2. Crash/kill node-3.
    let node3_idx = nodes
        .iter()
        .position(|n| n.node_id == "node-3")
        .expect("node-3 present");
    let dead_node3 = nodes.remove(node3_idx);
    let node3_port = dead_node3.grpc_port;
    let node3_path = dead_node3.db_path.clone();
    dead_node3.kill_and_release().await;

    // Ensure a surviving node (node-1 or node-2) holds leadership with 2/3 quorum.
    let leader_deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < leader_deadline {
        if nodes
            .iter()
            .any(|n| n.supervisor.is_control_leader() && n.supervisor.has_valid_cluster_lease())
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let leader_coord = Arc::clone(&find_leader(&nodes).coordinator);

    // 3. Planned removal MUST refuse on crashed non-draining member.
    assert!(
        leader_coord.remove_drained_member("node-3").await.is_err(),
        "planned removal of crashed node-3 must refuse fail-closed"
    );

    // 4. Force-remove with blank reason MUST be rejected fail-closed.
    let blank_err = leader_coord
        .force_remove_member("node-3", "ops:oncall", "   ")
        .await
        .expect_err("blank reason must be rejected");
    assert!(
        blank_err.to_string().contains("explicit operator reason"),
        "unexpected blank reason error: {blank_err}"
    );
    assert!(leader_coord.peer_info("node-3").is_some());

    // 5. Execute audited force_remove_member with valid operator reason.
    let audit = leader_coord
        .force_remove_member("node-3", "ops:oncall", "node-3 unrecoverable disk failure")
        .await
        .expect("force_remove_member with valid reason must succeed");
    assert_eq!(audit.capability_holder, "ops:oncall");
    assert_eq!(audit.reason, "node-3 unrecoverable disk failure");
    assert_eq!(
        audit.promotions.len(),
        node3_owned.len(),
        "every range owned by dead node-3 must be force-promoted"
    );
    assert!(audit.unrecoverable.is_empty());
    assert!(
        audit.replica_copies_dropped >= 1,
        "stale replica copies on dead node-3 must be dropped"
    );
    let audit_line = audit.to_string();
    assert!(audit_line.contains("FORCE remove"));
    assert!(audit_line.contains("ops:oncall"));
    assert!(audit_line.contains("unrecoverable disk failure"));

    // Verify surviving nodes removed node-3 and bumped epochs on promoted ranges.
    let sync_deadline = Instant::now() + Duration::from_secs(6);
    while Instant::now() < sync_deadline {
        if nodes.iter().all(|n| {
            n.coordinator.sync_from_supervisor_log();
            n.coordinator.peer_info("node-3").is_none()
        }) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    for n in &nodes {
        assert!(
            n.coordinator.peer_info("node-3").is_none(),
            "{} must remove node-3 from peers",
            n.node_id
        );
        let snap = n.coordinator.catalog_snapshot();
        for range in snap.ranges_for(&coll_id) {
            assert_ne!(node_id_from_identity(range.owner()), "node-3");
            assert!(!range
                .hot_mirror_replicas()
                .iter()
                .any(|m| node_id_from_identity(m) == "node-3"));
            if range.range_id().value() == fenced_range_id {
                assert!(
                    range.epoch().value() > old_epoch,
                    "promoted range {fenced_range_id} must bump epoch past {old_epoch}"
                );
            }
        }
    }

    // Verify surviving 2-node cluster still serves quorum writes & reads.
    for id in 101..=106i64 {
        expected_rows.insert(id, format!("post-force-{id}"));
    }
    let rt_surv = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || {
        for id in 101..=106i64 {
            exec_sql(
                &rt_surv,
                &format!("INSERT INTO orders (id, label) VALUES ({id}, 'post-force-{id}')"),
            )
            .expect("surviving cluster quorum write");
        }
    })
    .await
    .expect("join post-force writes");

    // 6. Restart killed node-3 on its old disk and verify its old epoch is fenced!
    let listener3 = bind_tcp_with_retry(node3_port).await;
    let restarted_node3 = boot_single_node(NodeBootParams {
        cluster_id: "step2-force-remove-cluster".to_owned(),
        node_id: "node-3".to_owned(),
        grpc_port: node3_port,
        listener: listener3,
        db_path: node3_path,
        peers,
        domains,
        spread_key: Some(SpreadLevel::Zone),
        replication_factor: 3,
        ranges_per_collection: 3,
        commit_policy: CommitPolicy::Quorum,
        failover_unreachable_ms: 60_000,
        lease_window_ms: 2_500,
        lease_safety_margin_ms: 2_200,
    })
    .await;

    // 6a. Direct stale-epoch replication batch from restarted node-3's old epoch MUST be fenced.
    let stale_reply = nodes[0]
        .coordinator
        .handle_replicate_range_batch(ClusterRangeBatchRequest {
            collection: "orders".to_owned(),
            range_id: fenced_range_id,
            term: 1,
            ownership_epoch: old_epoch,
            owner_id: "node-3".to_owned(),
            ..Default::default()
        });
    assert!(
        !stale_reply.accepted && stale_reply.fenced,
        "surviving node must fence stale epoch {old_epoch}: {stale_reply:?}"
    );
    assert!(
        stale_reply.error.contains("stale ownership epoch"),
        "unexpected fencing error: {}",
        stale_reply.error
    );

    // 6b. Local write attempt on restarted node-3 for its formerly-owned key MUST fail closed
    //     (surviving mirrors fence old epoch immediately, and restarted node-3 has no voters).
    let rt_zombie = restarted_node3.runtime.clone();
    let zombie_res = tokio::task::spawn_blocking(move || {
        exec_sql(
            &rt_zombie,
            &format!("INSERT INTO orders (id, label) VALUES ({fenced_key}, 'zombie-write')"),
        )
    })
    .await
    .expect("join zombie write attempt");
    assert!(
        zombie_res.is_err(),
        "restarted force-removed node-3 must be fenced from committing writes on its old epoch"
    );

    // 6c. Surviving cluster data remains 100% intact with zero zombie writes.
    let rt_read = nodes[0].runtime.clone();
    let observed = tokio::task::spawn_blocking(move || read_all_orders(&rt_read, "orders"))
        .await
        .expect("join surviving read");
    assert_eq!(
        observed, expected_rows,
        "surviving cluster must preserve all committed rows and reject fenced zombie writes"
    );

    restarted_node3.kill_and_release().await;
    for node in nodes {
        node.kill_and_release().await;
    }
}
