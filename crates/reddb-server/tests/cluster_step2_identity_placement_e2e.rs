//! Wave 2 — Step 2 PR 1 end-to-end crash/kill verification:
//! 1. Stable durable per-node identity (`cluster-identity.json`) survives kill,
//!    restart, and peer-list shifts without `EntityId` prefix drift or collision.
//! 2. Identity mismatches (`cluster_id`, `node_id`, booting data disk as witness)
//!    and torn/corrupt `cluster-identity.json` fail closed before opening traffic.
//! 3. Impossible layouts (RF=3 over 2 zones, 2 data + 1 witness for RF=3, shared
//!    disk across hosts, duplicate gRPC address, malformed `REDDB_CLUSTER_FAILURE_DOMAINS`,
//!    and collection RF > distinct `spread_key` domains) reject fail-closed.
//! 4. Strict `spread_key=zone` placement and post-kill mirror healing preserve
//!    exact `{z1, z2, z3}` spread across every RF=3 range without co-location.
//! 5. Persistent DDL catalog (`RecordDdl` / `DropDdl` in `FileControlPlaneLog`)
//!    survives leader kill, full cluster restart, and blank-disk `node-4` join.

use std::collections::{BTreeMap, BTreeSet};
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use reddb_file::{
    cluster_identity_path, load_cluster_identity, primary_replica_root, ClusterMemberKind,
};
use reddb_server::api::RedDBOptions;
use reddb_server::auth::{AuthConfig, AuthStore};
use reddb_server::cluster::failure_domain::{FailureDomainMap, SpreadLevel};
use reddb_server::cluster::live_coordinator::node_id_from_identity;
use reddb_server::cluster::{
    ClusterConfig, ClusterPeerInfo, CollectionId, LiveClusterCoordinator, WireTieringPolicy,
};
use reddb_server::grpc::{GrpcServerOptions, RedDBGrpcServer};
use reddb_server::replication::supervisor::{SupervisorConfig, SupervisorMode, SupervisorNode};
use reddb_server::replication::{CommitPolicy, FailoverProfile};
use reddb_server::runtime::query_request::{PreparedRegistry, QueryRequest, QueryRequestExecutor};
use reddb_server::runtime::RedDBRuntime;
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

fn parse_domains(spec: &str) -> BTreeMap<String, FailureDomainMap> {
    FailureDomainMap::parse_cluster_env(spec).expect("valid test failure domain map")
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

fn entity_id_prefix_counts(
    runtime: &RedDBRuntime,
    collection: &str,
) -> (BTreeSet<u64>, BTreeMap<u16, usize>) {
    let mut ids = BTreeSet::new();
    let mut prefixes = BTreeMap::new();
    if let Some(manager) = runtime.db().store().get_collection(collection) {
        let _ = manager.try_for_each_projected_record(
            usize::MAX,
            |_| false,
            |_, entity_opt, _| {
                if let Some(entity) = entity_opt {
                    if reddb_server::storage::SegmentManager::scan_entity_visible(None, &entity) {
                        ids.insert(entity.id.0);
                        let prefix = u16::try_from(entity.id.0 >> 48).expect("u16 entity prefix");
                        *prefixes.entry(prefix).or_insert(0) += 1;
                    }
                }
                true
            },
        );
    }
    (ids, prefixes)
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

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn step2_stable_identity_survives_kill_restart_and_peer_list_change() {
    let dir = tempfile::tempdir().expect("tempdir");
    let specs = [
        ("node-1", "region=us-east-1,zone=z1,host=h1,disk=d1"),
        ("node-2", "region=us-east-1,zone=z2,host=h2,disk=d2"),
        ("node-3", "region=us-east-1,zone=z3,host=h3,disk=d3"),
    ];
    let (mut nodes, peers, domains) = boot_zoned_cluster(
        dir.path(),
        "step2-identity-cluster",
        &specs,
        Some(SpreadLevel::Zone),
        3,
        3,
        10_000,
    )
    .await;

    // 1. Verify cluster-identity.json persisted on disk for all 3 nodes.
    for node in &nodes {
        let root = primary_replica_root(&node.db_path);
        assert!(
            cluster_identity_path(&root).is_file(),
            "{} must persist cluster-identity.json",
            node.node_id
        );
        let persisted = load_cluster_identity(&root)
            .expect("load identity")
            .expect("identity present");
        assert_eq!(persisted.cluster_id, "step2-identity-cluster");
        assert_eq!(persisted.node_id, node.node_id);
        assert_eq!(persisted.member_kind, ClusterMemberKind::Data);
        assert_eq!(
            persisted.entity_id_node_tag,
            node.coordinator.effective_entity_id_node_tag()
        );
    }

    let node2_tag_before = nodes[1].coordinator.effective_entity_id_node_tag();
    let node3_tag = nodes[2].coordinator.effective_entity_id_node_tag();
    assert_eq!(node2_tag_before, 2);
    assert_eq!(node3_tag, 3);

    // Verify topology_json exposes entity_id_node_tag and per-peer failure_domains.
    let topo_before: serde_json::Value =
        serde_json::from_str(&nodes[1].coordinator.topology_json("").to_string())
            .expect("parse topology json");
    assert_eq!(
        topo_before["entity_id_node_tag"].as_i64(),
        Some(i64::from(node2_tag_before))
    );
    let peer2_json = topo_before["peers"]
        .as_array()
        .expect("peers array")
        .iter()
        .find(|p| p["node_id"].as_str() == Some("node-2"))
        .expect("node-2 in peers");
    assert_eq!(peer2_json["failure_domains"]["zone"].as_str(), Some("z2"));

    // 2. Create table and insert deterministic pre-kill rows owned by each of the 3 nodes.
    let rt0 = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || {
        exec_sql(&rt0, "CREATE TABLE items (id INT PRIMARY KEY, label TEXT)")
            .expect("create items");
    })
    .await
    .expect("join create items");

    let pre_n1 = keys_owned_by(&nodes[0].coordinator, "items", "node-1", 1, 6);
    let pre_n2 = keys_owned_by(&nodes[0].coordinator, "items", "node-2", 1, 6);
    let pre_n3 = keys_owned_by(&nodes[0].coordinator, "items", "node-3", 1, 6);
    let mut expected_rows = BTreeMap::new();
    let mut pre_keys = Vec::with_capacity(18);
    for id in pre_n1.into_iter().chain(pre_n2).chain(pre_n3) {
        expected_rows.insert(id, format!("pre-{id}"));
        pre_keys.push(id);
    }
    let rt0 = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || {
        for id in pre_keys {
            exec_sql(
                &rt0,
                &format!("INSERT INTO items (id, label) VALUES ({id}, 'pre-{id}')"),
            )
            .expect("insert pre-kill row");
        }
    })
    .await
    .expect("join pre-kill writes");

    let sync_pre_deadline = Instant::now() + Duration::from_secs(20);
    while Instant::now() < sync_pre_deadline {
        let all_synced = nodes
            .iter()
            .all(|n| entity_id_prefix_counts(&n.runtime, "items").0.len() == 18);
        if all_synced {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let (pre_ids, pre_prefixes) = entity_id_prefix_counts(&nodes[1].runtime, "items");
    assert_eq!(
        pre_ids.len(),
        18,
        "all 18 pre-kill rows must replicate to node-2"
    );
    assert_eq!(
        pre_prefixes.get(&node2_tag_before).copied().unwrap_or(0),
        6,
        "node-2 must mint 6 pre-kill EntityIds with tag {node2_tag_before}"
    );
    assert_eq!(
        pre_prefixes.get(&node3_tag).copied().unwrap_or(0),
        6,
        "node-3 must mint 6 pre-kill EntityIds with tag {node3_tag}"
    );

    // 3. Kill node-2 and restart node-2 on the SAME disk with an expanded peer list
    //    adding a lexicographically earlier `node-0` (which would shift unpinned tag 2 -> 3).
    let node2 = nodes.remove(1);
    let node2_port = node2.grpc_port;
    let node2_path = node2.db_path.clone();
    node2.kill_and_release().await;

    let (_unused_l, node0_port) = bind_free_tcp();
    drop(_unused_l);
    let mut expanded_peers =
        vec![
            ClusterPeerInfo::data("node-0", format!("http://127.0.0.1:{node0_port}"), "", "")
                .with_failure_domains(
                    FailureDomainMap::parse_member_spec("region=us-east-1,zone=z0,host=h0,disk=d0")
                        .expect("node-0 spec")
                        .into_map(),
                ),
        ];
    expanded_peers.extend(peers);
    let mut expanded_domains = domains;
    expanded_domains.insert(
        "node-0".to_owned(),
        FailureDomainMap::parse_member_spec("region=us-east-1,zone=z0,host=h0,disk=d0")
            .expect("node-0 spec"),
    );

    let listener2 = bind_tcp_with_retry(node2_port).await;
    let restarted_node2 = boot_single_node(NodeBootParams {
        cluster_id: "step2-identity-cluster".to_owned(),
        node_id: "node-2".to_owned(),
        grpc_port: node2_port,
        listener: listener2,
        db_path: node2_path,
        peers: expanded_peers,
        domains: expanded_domains,
        spread_key: Some(SpreadLevel::Zone),
        replication_factor: 3,
        ranges_per_collection: 3,
        commit_policy: CommitPolicy::Quorum,
        failover_unreachable_ms: 10_000,
        lease_window_ms: 2_500,
        lease_safety_margin_ms: 2_200,
    })
    .await;

    // Unpinned config tag shifted 2 -> 3 due to `node-0`, yet effective pinned tag stays 2!
    assert_eq!(restarted_node2.coordinator.config().entity_id_node_tag(), 3);
    assert_eq!(
        restarted_node2.coordinator.effective_entity_id_node_tag(),
        node2_tag_before
    );
    assert_eq!(
        restarted_node2
            .coordinator
            .bound_identity()
            .expect("bound identity")
            .entity_id_node_tag,
        node2_tag_before
    );
    let topo_after: serde_json::Value =
        serde_json::from_str(&restarted_node2.coordinator.topology_json("").to_string())
            .expect("parse restarted topology json");
    assert_eq!(
        topo_after["entity_id_node_tag"].as_i64(),
        Some(i64::from(node2_tag_before))
    );

    nodes.insert(1, restarted_node2);
    wait_for_cluster_ready(&nodes, 2).await;

    // 4. Write deterministic post-restart rows owned by node-2 and node-3; verify ZERO
    //    EntityId collision, pinned tag continuity (node-2 keeps tag 2, never shifts to 3),
    //    and exact key/value parity across all 30 rows.
    let post_n2 = keys_owned_by(&nodes[1].coordinator, "items", "node-2", 10_000, 6);
    let post_n3 = keys_owned_by(&nodes[2].coordinator, "items", "node-3", 10_000, 6);
    for id in post_n2.iter().chain(post_n3.iter()) {
        expected_rows.insert(*id, format!("post-{id}"));
    }
    let rt2 = nodes[1].runtime.clone();
    let rt3 = nodes[2].runtime.clone();
    tokio::task::spawn_blocking(move || {
        for id in post_n2 {
            exec_sql(
                &rt2,
                &format!("INSERT INTO items (id, label) VALUES ({id}, 'post-{id}')"),
            )
            .expect("post-restart insert via node-2");
        }
        for id in post_n3 {
            exec_sql(
                &rt3,
                &format!("INSERT INTO items (id, label) VALUES ({id}, 'post-{id}')"),
            )
            .expect("post-restart insert via node-3");
        }
    })
    .await
    .expect("join post-restart writes");

    let sync_post_deadline = Instant::now() + Duration::from_secs(30);
    while Instant::now() < sync_post_deadline {
        let all_synced = nodes
            .iter()
            .all(|n| entity_id_prefix_counts(&n.runtime, "items").0.len() == expected_rows.len());
        if all_synced {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let rt_read = nodes[0].runtime.clone();
    let rows = tokio::task::spawn_blocking(move || {
        exec_sql(&rt_read, "SELECT id, label FROM items ORDER BY id")
            .expect("select all items")
            .result
            .records
            .clone()
    })
    .await
    .expect("join select");
    assert_eq!(
        rows.len(),
        expected_rows.len(),
        "all 18 pre-kill + 12 post-restart rows must exist"
    );
    for rec in &rows {
        let id = val_as_i64(rec.get("id")).expect("id col");
        let label = match rec.get("label").expect("label col") {
            Value::Text(text) => text.as_ref(),
            other => panic!("expected Value::Text for label, got {other:?}"),
        };
        assert_eq!(
            expected_rows.get(&id).map(String::as_str),
            Some(label),
            "row mismatch for id={id}"
        );
    }

    // Verify ZERO EntityId collisions across all 30 rows on all 3 nodes (including
    // restarted node-2's paged+resident storage) and that node-2 kept minting
    // with pinned tag 2 while node-3 minted with tag 3 (never colliding on tag 3!).
    for node in &nodes {
        let (post_ids, post_prefixes) = entity_id_prefix_counts(&node.runtime, "items");
        assert_eq!(
            post_ids.len(),
            expected_rows.len(),
            "{} must have all {} globally unique EntityIds without collision (prefixes={post_prefixes:?})",
            node.node_id,
            expected_rows.len(),
        );
        assert_eq!(
            post_prefixes.get(&node2_tag_before).copied().unwrap_or(0),
            12,
            "{}: node-2 must keep pinned EntityId prefix {node2_tag_before} across restart (6 pre + 6 post)",
            node.node_id
        );
        assert_eq!(
            post_prefixes.get(&node3_tag).copied().unwrap_or(0),
            12,
            "{}: node-3 must have exactly 12 EntityIds with tag {node3_tag} (6 pre + 6 post, zero spill from node-2)",
            node.node_id
        );
    }

    for node in nodes {
        node.kill_and_release().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn step2_identity_mismatch_and_torn_file_fail_closed_on_crash_restart() {
    let dir = tempfile::tempdir().expect("tempdir");
    let data_path = dir.path().join("node-1").join("data.rdb");
    std::fs::create_dir_all(data_path.parent().expect("parent")).expect("mkdir");
    let peers = vec![ClusterPeerInfo::data(
        "node-1",
        "http://127.0.0.1:55101",
        "",
        "",
    )];

    // 1. Initial boot binds durable data identity (`cluster-alpha`, `node-1`, Data).
    {
        let rt = open_runtime_with_retry(data_path.clone()).await;
        let sup_cfg = SupervisorConfig::from_failover_profile(
            "node-1",
            "http://127.0.0.1:55101",
            vec![],
            FailoverProfile::AGGRESSIVE,
        )
        .with_cluster_id("cluster-alpha")
        .with_mode(SupervisorMode::ShardedCluster);
        let sup = SupervisorNode::new_data(rt.clone(), sup_cfg);
        let cfg = ClusterConfig::new(
            "cluster-alpha",
            "node-1",
            "http://127.0.0.1:55101",
            "",
            "",
            peers.clone(),
        )
        .with_replication_factor(1)
        .with_allow_single_node_dev(true);
        let coord = LiveClusterCoordinator::new(cfg, Arc::clone(&sup));
        coord
            .attach_runtime(rt.clone(), tokio::runtime::Handle::current())
            .expect("initial identity bind");
        sup.stop();
        rt.detach_cluster_coordinator();
        let _ = tokio::task::spawn_blocking(move || {
            let _ = rt.graceful_shutdown(false);
        })
        .await;
    }

    // 2. Wrong cluster_id must fail closed before attaching coordinator.
    {
        let rt = open_runtime_with_retry(data_path.clone()).await;
        let sup_cfg = SupervisorConfig::from_failover_profile(
            "node-1",
            "http://127.0.0.1:55101",
            vec![],
            FailoverProfile::AGGRESSIVE,
        )
        .with_mode(SupervisorMode::ShardedCluster);
        let sup = SupervisorNode::new_data(rt.clone(), sup_cfg);
        let cfg = ClusterConfig::new(
            "cluster-beta",
            "node-1",
            "http://127.0.0.1:55101",
            "",
            "",
            peers.clone(),
        );
        let coord = LiveClusterCoordinator::new(cfg, Arc::clone(&sup));
        let err = coord
            .attach_runtime(rt.clone(), tokio::runtime::Handle::current())
            .expect_err("wrong cluster_id must fail closed");
        assert!(err.contains("cluster_id mismatch"), "unexpected err: {err}");
        sup.stop();
        let _ = tokio::task::spawn_blocking(move || {
            let _ = rt.graceful_shutdown(false);
        })
        .await;
    }

    // 3. Wrong node_id must fail closed.
    {
        let rt = open_runtime_with_retry(data_path.clone()).await;
        let sup_cfg = SupervisorConfig::from_failover_profile(
            "node-99",
            "http://127.0.0.1:55101",
            vec![],
            FailoverProfile::AGGRESSIVE,
        )
        .with_mode(SupervisorMode::ShardedCluster);
        let sup = SupervisorNode::new_data(rt.clone(), sup_cfg);
        let cfg = ClusterConfig::new(
            "cluster-alpha",
            "node-99",
            "http://127.0.0.1:55101",
            "",
            "",
            peers.clone(),
        );
        let coord = LiveClusterCoordinator::new(cfg, Arc::clone(&sup));
        let err = coord
            .attach_runtime(rt.clone(), tokio::runtime::Handle::current())
            .expect_err("wrong node_id must fail closed");
        assert!(err.contains("node_id mismatch"), "unexpected err: {err}");
        sup.stop();
        let _ = tokio::task::spawn_blocking(move || {
            let _ = rt.graceful_shutdown(false);
        })
        .await;
    }

    // 4. Booting a data disk (either primary_replica_root or data file directory) as a witness
    //    must fail closed.
    let witness_cfg = SupervisorConfig::from_failover_profile(
        "node-1",
        "http://127.0.0.1:55101",
        vec![],
        FailoverProfile::AGGRESSIVE,
    )
    .with_cluster_id("cluster-alpha");
    let data_root = primary_replica_root(&data_path);
    let err_root = SupervisorNode::new_witness(&data_root, witness_cfg.clone())
        .err()
        .expect("witness on data primary-replica root must fail closed");
    assert!(
        err_root.contains("member_kind mismatch"),
        "unexpected witness-on-data-root error: {err_root}"
    );
    let err_dir = SupervisorNode::new_witness(data_path.parent().expect("dir"), witness_cfg)
        .err()
        .expect("witness on directory containing .rdb must fail closed");
    assert!(
        err_dir.contains("refusing to boot witness on data directory"),
        "unexpected witness-on-rdb-dir error: {err_dir}"
    );

    // 5. Witness durable identity: fresh boot creates Witness record; mismatch fails closed.
    let witness_dir = dir.path().join("witness-1");
    let w_cfg = SupervisorConfig::from_failover_profile(
        "witness-1",
        "http://127.0.0.1:55109",
        vec![],
        FailoverProfile::AGGRESSIVE,
    )
    .with_cluster_id("cluster-alpha");
    let w_node = SupervisorNode::new_witness(&witness_dir, w_cfg.clone()).expect("fresh witness");
    w_node.stop();
    drop(w_node);

    let w_persisted = load_cluster_identity(&witness_dir)
        .expect("load witness identity")
        .expect("witness identity exists");
    assert_eq!(w_persisted.member_kind, ClusterMemberKind::Witness);
    assert!(w_persisted.entity_id_node_tag >= 1);

    let w_reopen = SupervisorNode::new_witness(&witness_dir, w_cfg).expect("matching reopen");
    w_reopen.stop();
    drop(w_reopen);

    let w_wrong_cluster = SupervisorConfig::from_failover_profile(
        "witness-1",
        "http://127.0.0.1:55109",
        vec![],
        FailoverProfile::AGGRESSIVE,
    )
    .with_cluster_id("cluster-wrong");
    assert!(
        SupervisorNode::new_witness(&witness_dir, w_wrong_cluster).is_err(),
        "witness wrong cluster_id must fail closed"
    );

    // 6. Torn/truncated cluster-identity.json on BOTH data node and witness fails closed
    //    and never overwrites the damaged file.
    let id_file = cluster_identity_path(&data_root);
    let torn_bytes = b"{\"version\":1,\"cluster_id\":\"cluster-alpha\",\"node_id\":\"no";
    std::fs::write(&id_file, torn_bytes).expect("write torn data identity");
    {
        let rt = open_runtime_with_retry(data_path.clone()).await;
        let sup_cfg = SupervisorConfig::from_failover_profile(
            "node-1",
            "http://127.0.0.1:55101",
            vec![],
            FailoverProfile::AGGRESSIVE,
        )
        .with_mode(SupervisorMode::ShardedCluster);
        let sup = SupervisorNode::new_data(rt.clone(), sup_cfg);
        let cfg = ClusterConfig::new(
            "cluster-alpha",
            "node-1",
            "http://127.0.0.1:55101",
            "",
            "",
            peers,
        );
        let coord = LiveClusterCoordinator::new(cfg, Arc::clone(&sup));
        assert!(
            coord
                .attach_runtime(rt.clone(), tokio::runtime::Handle::current())
                .is_err(),
            "torn cluster-identity.json must fail closed"
        );
        assert_eq!(
            std::fs::read(&id_file).expect("read back torn bytes"),
            torn_bytes,
            "torn identity file must never be silently overwritten"
        );
        sup.stop();
        let _ = tokio::task::spawn_blocking(move || {
            let _ = rt.graceful_shutdown(false);
        })
        .await;
    }

    let w_id_file = cluster_identity_path(&witness_dir);
    std::fs::write(&w_id_file, torn_bytes).expect("write torn witness identity");
    let w_retry_cfg = SupervisorConfig::from_failover_profile(
        "witness-1",
        "http://127.0.0.1:55109",
        vec![],
        FailoverProfile::AGGRESSIVE,
    )
    .with_cluster_id("cluster-alpha");
    assert!(
        SupervisorNode::new_witness(&witness_dir, w_retry_cfg).is_err(),
        "torn witness cluster-identity.json must fail closed"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn step2_impossible_layouts_rejected_fail_closed() {
    // 1. RF=3 over only 2 zones rejected fail-closed.
    let two_zone_peers = vec![
        ClusterPeerInfo::data("n1", "http://127.0.0.1:55201", "", ""),
        ClusterPeerInfo::data("n2", "http://127.0.0.1:55202", "", ""),
        ClusterPeerInfo::data("n3", "http://127.0.0.1:55203", "", ""),
    ];
    let two_zone_cfg = ClusterConfig::new(
        "layout-cluster",
        "n1",
        "http://127.0.0.1:55201",
        "",
        "",
        two_zone_peers.clone(),
    )
    .with_replication_factor(3)
    .with_spread_key(SpreadLevel::Zone)
    .with_failure_domains(parse_domains("n1=zone=z1;n2=zone=z1;n3=zone=z2"));
    let err = two_zone_cfg
        .validate_layout(None)
        .expect_err("RF=3 over 2 zones must fail closed");
    assert!(
        err.contains("insufficient distinct"),
        "unexpected two-zone err: {err}"
    );

    // 2. 2 data + 1 witness for RF=3 rejected fail-closed.
    let two_data_one_witness = vec![
        ClusterPeerInfo::data("n1", "http://127.0.0.1:55211", "", ""),
        ClusterPeerInfo::data("n2", "http://127.0.0.1:55212", "", ""),
        ClusterPeerInfo::witness("w1", "http://127.0.0.1:55213"),
    ];
    let witness_rf3_cfg = ClusterConfig::new(
        "layout-cluster",
        "n1",
        "http://127.0.0.1:55211",
        "",
        "",
        two_data_one_witness,
    )
    .with_replication_factor(3)
    .with_spread_key(SpreadLevel::Zone)
    .with_failure_domains(parse_domains("n1=zone=z1;n2=zone=z2;w1=zone=z3"));
    let err = witness_rf3_cfg
        .validate_layout(None)
        .expect_err("2 data + 1 witness for RF=3 must fail closed");
    assert!(
        err.contains("insufficient active data members"),
        "unexpected witness-rf3 err: {err}"
    );

    // 3. Shared disk across distinct hosts rejected fail-closed.
    let shared_disk_cfg = ClusterConfig::new(
        "layout-cluster",
        "n1",
        "http://127.0.0.1:55201",
        "",
        "",
        two_zone_peers.clone(),
    )
    .with_replication_factor(3)
    .with_failure_domains(parse_domains(
        "n1=zone=z1,host=h1,disk=san0;n2=zone=z2,host=h2,disk=san0;n3=zone=z3,host=h3,disk=d3",
    ));
    let err = shared_disk_cfg
        .validate_layout(None)
        .expect_err("shared cross-host disk must fail closed");
    assert!(
        err.contains("shared across distinct hosts"),
        "unexpected shared-disk err: {err}"
    );

    // 4. Duplicate gRPC address rejected fail-closed.
    let dup_addr_peers = vec![
        ClusterPeerInfo::data("n1", "http://127.0.0.1:55201", "", ""),
        ClusterPeerInfo::data("n2", "http://127.0.0.1:55201", "", ""),
        ClusterPeerInfo::data("n3", "http://127.0.0.1:55203", "", ""),
    ];
    let dup_addr_cfg = ClusterConfig::new(
        "layout-cluster",
        "n1",
        "http://127.0.0.1:55201",
        "",
        "",
        dup_addr_peers,
    )
    .with_replication_factor(3)
    .with_spread_key(SpreadLevel::Zone)
    .with_failure_domains(parse_domains("n1=zone=z1;n2=zone=z2;n3=zone=z3"));
    let err = dup_addr_cfg
        .validate_layout(None)
        .expect_err("duplicate gRPC address must fail closed");
    assert!(
        err.contains("duplicate cluster gRPC address"),
        "unexpected duplicate-addr err: {err}"
    );

    // 5. Malformed REDDB_CLUSTER_FAILURE_DOMAINS rejected fail-closed.
    for bad in [
        "n1=region=r1,zone=z1,n2=region=r2,zone=z2",
        "n1=h1,n1=h2",
        "n1=h1,n2=",
        "garbage_no_equals",
    ] {
        assert!(
            FailureDomainMap::parse_cluster_env(bad).is_err(),
            "malformed REDDB_CLUSTER_FAILURE_DOMAINS {bad:?} must fail closed"
        );
    }

    // 6. Live cluster with 3 nodes across 2 zones (`z1, z1, z2`), spread_key=zone, RF=2:
    //    RF=2 collection placement succeeds, while collection RF=3 (> 2 distinct zones)
    //    MUST fail closed at both SetTieringPolicy and ensure_collection_placed.
    let dir = tempfile::tempdir().expect("tempdir");
    let specs = [
        ("node-1", "region=us-east-1,zone=z1,host=h1,disk=d1"),
        ("node-2", "region=us-east-1,zone=z1,host=h2,disk=d2"),
        ("node-3", "region=us-east-1,zone=z2,host=h3,disk=d3"),
    ];
    let (nodes, _, _) = boot_zoned_cluster(
        dir.path(),
        "step2-two-zone-cluster",
        &specs,
        Some(SpreadLevel::Zone),
        2,
        2,
        1_500,
    )
    .await;

    nodes[0]
        .coordinator
        .ensure_collection_placed("t_rf2", "id")
        .await
        .expect("RF=2 over 2 distinct zones must succeed");

    let impossible_policy = WireTieringPolicy {
        collection: "t_rf3".to_string(),
        replication_factor: Some(3),
        compress_third_replica: false,
        enabled: false,
        data_shards: 0,
        parity_shards: 0,
        seal_interval_ms: 0,
        min_rows: 1,
        retain_archives_max: 0,
        auto_split_rows: 0,
    };
    let policy_err = nodes[0]
        .coordinator
        .set_tiering_policy(impossible_policy)
        .await
        .expect_err("SetTieringPolicy RF=3 over 2 zones must fail closed");
    assert!(
        policy_err.to_string().contains("insufficient distinct"),
        "unexpected policy rejection: {policy_err}"
    );

    // Direct strict placement with RF=3 over only 2 zones must also fail closed without co-locating.
    let dir_rf3 = tempfile::tempdir().expect("tempdir rf3");
    let (rf3_nodes, _, _) = boot_zoned_cluster(
        dir_rf3.path(),
        "step2-rf3-two-zone",
        &specs,
        Some(SpreadLevel::Zone),
        3,
        2,
        1_500,
    )
    .await;
    let place_err = rf3_nodes[0]
        .coordinator
        .ensure_collection_placed("t_bad_rf3", "id")
        .await
        .expect_err("ensure_collection_placed RF=3 over 2 zones must fail closed");
    assert!(
        place_err.to_string().contains("insufficient distinct"),
        "unexpected placement rejection: {place_err}"
    );
    assert_eq!(
        rf3_nodes[0].coordinator.catalog_snapshot().range_count(),
        0,
        "failed strict placement must not commit any co-located ranges"
    );

    for node in rf3_nodes {
        node.kill_and_release().await;
    }
    for node in nodes {
        node.kill_and_release().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn step2_strict_zone_placement_and_kill_heal_preserves_spread() {
    let dir = tempfile::tempdir().expect("tempdir");
    let specs = [
        ("node-1", "region=us-east-1,zone=z1,host=h1,disk=d1"),
        ("node-2", "region=us-east-1,zone=z2,host=h2,disk=d2"),
        ("node-3", "region=us-east-1,zone=z3,host=h3,disk=d3"),
        ("node-4", "region=us-east-1,zone=z3,host=h4,disk=d4"),
    ];
    let (mut nodes, _peers, domains) = boot_zoned_cluster(
        dir.path(),
        "step2-strict-zone-cluster",
        &specs,
        Some(SpreadLevel::Zone),
        3,
        4,
        450,
    )
    .await;

    let zone_of = |node_id: &str| -> String {
        domains
            .get(node_id)
            .and_then(FailureDomainMap::zone)
            .expect("node has zone")
            .to_owned()
    };

    // 1. Create table `orders` (4 ranges, RF=3) and seed 24 rows.
    let rt0 = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || {
        exec_sql(&rt0, "CREATE TABLE orders (id INT PRIMARY KEY, v INT)").expect("create orders");
        for id in 1..=24i64 {
            exec_sql(
                &rt0,
                &format!("INSERT INTO orders (id, v) VALUES ({id}, {})", id * 10),
            )
            .expect("insert order row");
        }
    })
    .await
    .expect("join order inserts");

    // 2. Verify EVERY RF=3 range spans all 3 distinct zones {z1, z2, z3}, and that
    //    `node-3` (z3) is currently a mirror on at least one range.
    let expected_zones: BTreeSet<String> =
        ["z1", "z2", "z3"].into_iter().map(str::to_owned).collect();
    let coll_id = CollectionId::new("orders").expect("orders coll id");
    let initial_catalog = nodes[0].coordinator.catalog_snapshot();
    let initial_ranges: Vec<_> = initial_catalog.ranges_for(&coll_id).collect();
    assert_eq!(initial_ranges.len(), 4);
    let mut node3_was_mirror = false;
    for range in &initial_ranges {
        assert_eq!(range.placement().replication_factor(), 3);
        assert_eq!(range.hot_mirror_replicas().len(), 2);
        let owner = node_id_from_identity(range.owner());
        let mirrors: Vec<String> = range
            .hot_mirror_replicas()
            .iter()
            .map(node_id_from_identity)
            .collect();
        if mirrors.iter().any(|m| m == "node-3") {
            node3_was_mirror = true;
        }
        let zones: BTreeSet<String> = std::iter::once(owner)
            .chain(mirrors)
            .map(|id| zone_of(&id))
            .collect();
        assert_eq!(
            zones,
            expected_zones,
            "initial range {} must span {{z1, z2, z3}}, got {zones:?}",
            range.range_id().value()
        );
    }
    assert!(
        node3_was_mirror,
        "node-3 (z3) should be a mirror on at least one range before kill"
    );

    // 3. Kill `node-3` (z3). Surviving 3 nodes `{node-1(z1), node-2(z2), node-4(z3)}`
    //    maintain quorum (3 of 4) and can satisfy strict `{z1, z2, z3}` spread!
    let dead_node3 = nodes.remove(2);
    assert_eq!(dead_node3.node_id, "node-3");
    dead_node3.kill_and_release().await;

    // 4. Wait for failover + strict-spread self-healing to replace `node-3` with `node-4` (z3)
    //    on every range (never co-locating into z1 or z2).
    let heal_deadline = Instant::now() + Duration::from_secs(20);
    let mut healed = false;
    while Instant::now() < heal_deadline {
        if let Some(leader) = nodes.iter().find(|n| n.supervisor.is_control_leader()) {
            leader.coordinator.sync_from_supervisor_log();
            let snap = leader.coordinator.catalog_snapshot();
            let all_healed = snap.ranges_for(&coll_id).count() == 4
                && snap.ranges_for(&coll_id).all(|r| {
                    let owner = node_id_from_identity(r.owner());
                    let mirrors: Vec<String> = r
                        .hot_mirror_replicas()
                        .iter()
                        .map(node_id_from_identity)
                        .collect();
                    let all_holders: Vec<String> = std::iter::once(owner).chain(mirrors).collect();
                    let zones: BTreeSet<String> =
                        all_holders.iter().map(|id| zone_of(id)).collect();
                    all_holders.len() == 3
                        && !all_holders.iter().any(|id| id == "node-3")
                        && all_holders.iter().any(|id| id == "node-4")
                        && zones == expected_zones
                });
            if all_healed {
                healed = true;
                break;
            }
            leader.coordinator.reconcile_cluster_health().await;
        }
        tokio::time::sleep(Duration::from_millis(120)).await;
    }
    assert!(
        healed,
        "after killing node-3 (z3), all 4 RF=3 ranges must heal onto node-4 (z3) preserving {{z1, z2, z3}}"
    );

    // 5. Verify all 24 committed rows survive and post-heal quorum writes succeed.
    let rt_surv = nodes[0].runtime.clone();
    let total_rows = tokio::task::spawn_blocking(move || {
        exec_sql(&rt_surv, "INSERT INTO orders (id, v) VALUES (25, 250)")
            .expect("post-heal quorum write");
        read_count_star(&rt_surv, "orders")
    })
    .await
    .expect("join post-heal read");
    assert_eq!(total_rows, 25);

    for node in nodes {
        node.kill_and_release().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn step2_ddl_catalog_survives_leader_kill_full_restart_and_blank_join() {
    let dir = tempfile::tempdir().expect("tempdir");
    let specs = [
        ("node-1", "region=us-east-1,zone=z1,host=h1,disk=d1"),
        ("node-2", "region=us-east-1,zone=z2,host=h2,disk=d2"),
        ("node-3", "region=us-east-1,zone=z3,host=h3,disk=d3"),
    ];
    let (mut nodes, peers, domains) = boot_zoned_cluster(
        dir.path(),
        "step2-ddl-cluster",
        &specs,
        Some(SpreadLevel::Zone),
        3,
        3,
        800,
    )
    .await;

    // 1. Create a table, a 2D hypertable, an index (then DROP INDEX), and a throwaway table
    //    (then DROP TABLE) to verify RecordDdl + DropDdl semantics in FileControlPlaneLog.
    let rt0 = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || {
        exec_sql(
            &rt0,
            "CREATE TABLE orders (id INT PRIMARY KEY, customer TEXT, amount INT)",
        )
        .expect("create orders");
        exec_sql(
            &rt0,
            "CREATE HYPERTABLE sensor_metrics TIME_COLUMN ts CHUNK_INTERVAL '1h' PARTITION BY HASH (host)",
        )
        .expect("create hypertable sensor_metrics");
        exec_sql(&rt0, "CREATE INDEX idx_orders_customer ON orders (customer) USING HASH")
            .expect("create index");
        exec_sql(&rt0, "DROP INDEX idx_orders_customer ON orders").expect("drop index");
        exec_sql(&rt0, "CREATE TABLE temp_drop (id INT PRIMARY KEY)").expect("create temp_drop");
        exec_sql(&rt0, "DROP TABLE temp_drop").expect("drop temp_drop");

        for id in 1..=12i64 {
            exec_sql(
                &rt0,
                &format!(
                    "INSERT INTO orders (id, customer, amount) VALUES ({id}, 'cust-{id}', {})",
                    id * 100
                ),
            )
            .expect("insert order");
        }
        let base_ts: i64 = 1_700_000_000_000_000_000;
        for host_idx in 0..3i64 {
            for sample in 0..3i64 {
                let ts = base_ts + (sample + 1) * 60_000_000_000;
                exec_sql(
                    &rt0,
                    &format!(
                        "INSERT INTO sensor_metrics (host, ts, cpu) VALUES ('srv-{host_idx}', {ts}, {})",
                        10 + host_idx * 10 + sample
                    ),
                )
                .expect("insert sensor metric");
            }
        }
    })
    .await
    .expect("join ddl + inserts");

    // Wait for all 3 nodes to replicate RecordDdl / DropDdl through FileControlPlaneLog.
    let ddl_deadline = Instant::now() + Duration::from_secs(6);
    while Instant::now() < ddl_deadline {
        if nodes.iter().all(|n| {
            let ddls = n.coordinator.known_ddl_collections();
            ddls.iter().any(|c| c == "orders")
                && ddls.iter().any(|c| c == "sensor_metrics")
                && !ddls.iter().any(|c| c == "temp_drop")
        }) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    for n in &nodes {
        let ddls = n.coordinator.known_ddl_collections();
        assert!(
            ddls.iter().any(|c| c == "orders") && ddls.iter().any(|c| c == "sensor_metrics"),
            "{} must persist orders & sensor_metrics DDLs, got {ddls:?}",
            n.node_id
        );
        assert!(
            !ddls.iter().any(|c| c == "temp_drop"),
            "{} must drop temp_drop via DropDdl, got {ddls:?}",
            n.node_id
        );
    }

    // 2. Kill the current control leader and confirm a surviving follower wins leadership.
    let saved_nodes: Vec<(String, u16, PathBuf)> = nodes
        .iter()
        .map(|n| (n.node_id.clone(), n.grpc_port, n.db_path.clone()))
        .collect();
    let leader_idx = nodes
        .iter()
        .position(|n| n.supervisor.is_control_leader())
        .expect("active control leader");
    let killed_leader = nodes.remove(leader_idx);
    killed_leader.kill_and_release().await;

    let failover_deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < failover_deadline {
        if nodes
            .iter()
            .any(|n| n.supervisor.is_control_leader() && n.supervisor.has_valid_cluster_lease())
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        nodes
            .iter()
            .any(|n| n.supervisor.is_control_leader() && n.supervisor.has_valid_cluster_lease()),
        "surviving follower must take leadership after leader kill"
    );

    // 3. Full cluster restart: stop remaining nodes and reboot all 3 from disk.
    for survivor in nodes {
        survivor.kill_and_release().await;
    }

    let mut restarted = Vec::with_capacity(saved_nodes.len());
    for (node_id, grpc_port, db_path) in saved_nodes {
        let listener = bind_tcp_with_retry(grpc_port).await;
        let node = boot_single_node(NodeBootParams {
            cluster_id: "step2-ddl-cluster".to_owned(),
            node_id,
            grpc_port,
            listener,
            db_path,
            peers: peers.clone(),
            domains: domains.clone(),
            spread_key: Some(SpreadLevel::Zone),
            replication_factor: 3,
            ranges_per_collection: 3,
            commit_policy: CommitPolicy::Quorum,
            failover_unreachable_ms: 800,
            lease_window_ms: 2_500,
            lease_safety_margin_ms: 2_200,
        })
        .await;
        restarted.push(node);
    }
    wait_for_cluster_ready(&restarted, 2).await;

    // Every restarted node must have recovered both DDLs from FileControlPlaneLog on boot.
    for n in &restarted {
        let ddls = n.coordinator.known_ddl_collections();
        assert!(
            ddls.iter().any(|c| c == "orders") && ddls.iter().any(|c| c == "sensor_metrics"),
            "restarted {} must recover orders & sensor_metrics DDLs from FileControlPlaneLog, got {ddls:?}",
            n.node_id
        );
        assert!(
            !ddls.iter().any(|c| c == "temp_drop"),
            "restarted {} must not resurrect dropped temp_drop, got {ddls:?}",
            n.node_id
        );
    }

    // 4. Join a brand-new blank-disk `node-4` and verify it receives all persisted DDLs
    //    automatically from the restarted leader and serves queries cleanly.
    let (listener4, port4) = bind_free_tcp();
    let grpc4_addr = format!("http://127.0.0.1:{port4}");
    let node4_fd = FailureDomainMap::parse_member_spec("region=us-east-1,zone=z3,host=h4,disk=d4")
        .expect("node-4 fd");
    let peer4 = ClusterPeerInfo::data("node-4", grpc4_addr, "", "")
        .with_failure_domains(node4_fd.as_map().clone());
    let mut all_four_peers = peers.clone();
    all_four_peers.push(peer4.clone());
    let mut all_four_domains = domains.clone();
    all_four_domains.insert("node-4".to_owned(), node4_fd);

    let node4 = boot_single_node(NodeBootParams {
        cluster_id: "step2-ddl-cluster".to_owned(),
        node_id: "node-4".to_owned(),
        grpc_port: port4,
        listener: listener4,
        db_path: dir.path().join("node-4").join("data.rdb"),
        peers: all_four_peers,
        domains: all_four_domains,
        spread_key: Some(SpreadLevel::Zone),
        replication_factor: 3,
        ranges_per_collection: 3,
        commit_policy: CommitPolicy::Quorum,
        failover_unreachable_ms: 800,
        lease_window_ms: 2_500,
        lease_safety_margin_ms: 2_200,
    })
    .await;

    let active_leader = restarted
        .iter()
        .find(|n| n.supervisor.is_control_leader())
        .expect("restarted cluster leader");
    let join_topo = active_leader
        .coordinator
        .join_member(peer4)
        .await
        .expect("join blank-disk node-4");
    assert_eq!(join_topo.peers.len(), 4);

    // Wait for blank-disk node-4 to sync control-plane log + schemas + lease.
    let orders_coll = CollectionId::new("orders").expect("orders coll");
    let metrics_coll = CollectionId::new("sensor_metrics").expect("metrics coll");
    let join_deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < join_deadline {
        node4.coordinator.sync_from_supervisor_log();
        let ddls = node4.coordinator.known_ddl_collections();
        let snap = node4.coordinator.catalog_snapshot();
        if node4
            .runtime
            .db()
            .store()
            .get_collection("orders")
            .is_some()
            && node4
                .runtime
                .db()
                .hypertables()
                .get("sensor_metrics")
                .is_some()
            && ddls.iter().any(|c| c == "orders")
            && ddls.iter().any(|c| c == "sensor_metrics")
            && snap.ranges_for(&orders_coll).count() == 3
            && snap.ranges_for(&metrics_coll).count() == 3
            && node4.supervisor.has_valid_cluster_lease()
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    assert!(
        node4
            .runtime
            .db()
            .store()
            .get_collection("orders")
            .is_some(),
        "blank-disk node-4 must automatically receive orders table DDL"
    );
    assert!(
        node4
            .runtime
            .db()
            .hypertables()
            .get("sensor_metrics")
            .is_some(),
        "blank-disk node-4 must automatically receive sensor_metrics hypertable DDL"
    );
    let node4_ddls = node4.coordinator.known_ddl_collections();
    assert!(
        node4_ddls.iter().any(|c| c == "orders")
            && node4_ddls.iter().any(|c| c == "sensor_metrics"),
        "node-4 must persist replicated DDL catalog, got {node4_ddls:?}"
    );

    // Execute queries directly through freshly joined blank-disk node-4.
    let rt4 = node4.runtime.clone();
    let (orders_count, metrics_count) = tokio::task::spawn_blocking(move || {
        (
            read_count_star(&rt4, "orders"),
            read_count_star(&rt4, "sensor_metrics"),
        )
    })
    .await
    .expect("join node-4 queries");
    assert_eq!(orders_count, 12, "node-4 must serve all 12 orders rows");
    assert_eq!(
        metrics_count, 9,
        "node-4 must serve all 9 sensor_metrics rows"
    );

    node4.kill_and_release().await;
    for node in restarted {
        node.kill_and_release().await;
    }
}
