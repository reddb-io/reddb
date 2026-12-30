//! ADR 0089 Step 5 live multi-node E2E qualification suite for opt-in
//! automatic regional failover, witness exclusion, sibling tail-fetch, and
//! no-auto-failback on returning regional members:
//! 1. `step5_two_region_plus_witness_data_region_kill_halts_strict_writes_fail_closed`:
//!    2 data regions (`us-east` `n1`, `eu-west` `n2`) + 1 voting witness
//!    (`ap-south` `w3`), verifying witness exclusion from both automatic
//!    placement and explicit `OwnershipTransition` proposals, pre-kill strict
//!    writes, and fail-closed strict-write halt without unsafe single-region
//!    promotion after killing data node `n2` while supervisor Raft quorum
//!    survives (`n1` + `w3`).
//! 2. `step5_three_region_opt_in_auto_failover_executes_sibling_tail_fetch_and_preserves_writes`:
//!    3 data regions (`us-east` `n1`, `eu-west` `n2`, `ap-south` `n3`), RF=3,
//!    persistent disks, verifying default `automatic_regional_failover_enabled
//!    == false` blocks failover and halts `orders/1`, real sibling lag gap
//!    (`n2 > n3`) verified via live `ProbeRangeCursor` + `FetchRangeWalTail`,
//!    opt-in `RegionalFailoverConfig::enabled_for_qualification()` promotion to
//!    `epoch == 2` preserving 100% of confirmed rows, halt clearance, and
//!    post-failover writes across surviving regions (`n2`, `n3`).
//! 3. `step5_returning_lost_region_repairs_without_auto_failback`:
//!    3-region failover after killing owner `n1`, promoting a survivor (`n2` or
//!    `n3`), writing additional outage rows, restarting `n1` on its persistent
//!    disk, waiting for mirror repair and convergence, and asserting `n1`
//!    catches up to 100% physical parity while ownership remains pinned on the
//!    promoted successor with no automatic failback.

use std::collections::{BTreeMap, BTreeSet};
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use reddb_file::DurableControlPlaneKind;
use reddb_grpc_proto::supervisor::{
    ClusterFetchRangeWalTailReply, ClusterFetchRangeWalTailRequest, ClusterRangeCursorProbeReply,
    ClusterRangeCursorProbeRequest,
};
use reddb_server::api::{DurabilityMode, RedDBError, RedDBOptions};
use reddb_server::auth::{AuthConfig, AuthStore};
use reddb_server::cluster::failure_domain::{FailureDomainMap, SpreadLevel};
use reddb_server::cluster::live_coordinator::slot_for_key;
use reddb_server::cluster::regional_failover::RegionalFailoverConfig;
use reddb_server::cluster::slot::PRODUCTION_HASH_SLOT_COUNT;
use reddb_server::cluster::strict_durability::{
    ReplicaDescriptor, ReplicaDurabilityClass, StrictQuorumSpec,
};
use reddb_server::cluster::voter_reconfig::{VoterMember, VoterReconfigPolicy};
use reddb_server::cluster::{
    ClusterCatalogEvent, ClusterConfig, ClusterPeerInfo, CollectionId, LiveClusterCoordinator,
    RangeId, WireRangeOwnership,
};
use reddb_server::grpc::{GrpcServerOptions, RedDBGrpcServer, WitnessGrpcServer};
use reddb_server::replication::election::ElectionOutcome;
use reddb_server::replication::supervisor::{SupervisorConfig, SupervisorMode, SupervisorNode};
use reddb_server::replication::{CommitPolicy, FailoverProfile};
use reddb_server::runtime::query_request::{PreparedRegistry, QueryRequest, QueryRequestExecutor};
use reddb_server::runtime::RedDBRuntime;
use reddb_server::storage::SegmentManager;
use reddb_types::Value;

const RPC_TIMEOUT: Duration = Duration::from_secs(5);
const WRITE_RETRY_BUDGET: Duration = Duration::from_secs(15);
const FAILOVER_UNREACHABLE_MS: u64 = 600;

fn bind_free_tcp() -> (TcpListener, u16) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    let port = listener.local_addr().expect("local addr").port();
    (listener, port)
}

async fn bind_tcp_with_retry(port: u16) -> TcpListener {
    let addr = format!("127.0.0.1:{port}");
    for attempt in 0..60u32 {
        match TcpListener::bind(&addr) {
            Ok(listener) => return listener,
            Err(_) if attempt < 59 => tokio::time::sleep(Duration::from_millis(25)).await,
            Err(err) => panic!("rebind {addr} failed after retries: {err}"),
        }
    }
    unreachable!("retry loop returns or panics")
}

async fn open_runtime_with_retry(db_path: PathBuf) -> RedDBRuntime {
    for attempt in 0..60u32 {
        let path_clone = db_path.clone();
        let res = tokio::task::spawn_blocking(move || {
            RedDBRuntime::with_options(
                RedDBOptions::persistent(&path_clone)
                    .with_durability_mode(DurabilityMode::WalDurableGrouped),
            )
        })
        .await
        .expect("join open runtime");
        match res {
            Ok(rt) => return rt,
            Err(_) if attempt < 59 => tokio::time::sleep(Duration::from_millis(25)).await,
            Err(err) => panic!("open runtime {} failed: {err}", db_path.display()),
        }
    }
    unreachable!("retry loop returns or panics")
}

fn exec_sql(
    runtime: &RedDBRuntime,
    sql: &str,
) -> Result<reddb_server::runtime::OwnedQueryResult, RedDBError> {
    let prepared = PreparedRegistry::new();
    QueryRequestExecutor::new(runtime, &prepared).execute(QueryRequest::sql(sql, Vec::new()))
}

fn is_retryable_live_err(err: &RedDBError) -> bool {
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
        || msg.contains("timed out")
        || msg.contains("waiting for cluster admission")
        || msg.contains("local_install_pending")
        || msg.contains("lease expired")
        || msg.contains("self-fenced")
}

fn exec_sql_with_retry(runtime: &RedDBRuntime, sql: &str) {
    let deadline = Instant::now() + WRITE_RETRY_BUDGET;
    loop {
        match exec_sql(runtime, sql) {
            Ok(_) => return,
            Err(err) if Instant::now() < deadline && is_retryable_live_err(&err) => {
                std::thread::sleep(Duration::from_millis(50));
            }
            Err(err) => panic!("SQL `{sql}` failed: {err}"),
        }
    }
}

fn val_as_i64(val: Option<&Value>) -> Option<i64> {
    match val? {
        Value::Integer(n) | Value::BigInt(n) => Some(*n),
        Value::UnsignedInteger(u) => i64::try_from(*u).ok(),
        _ => None,
    }
}

fn read_all_rows(runtime: &RedDBRuntime, table: &str) -> BTreeMap<i64, String> {
    let res = exec_sql(
        runtime,
        &format!("SELECT id, label FROM {table} ORDER BY id"),
    )
    .expect("select rows");
    let mut rows = BTreeMap::new();
    for rec in &res.result.records {
        let id = val_as_i64(rec.get("id")).expect("id column");
        let label = match rec.get("label").expect("label column") {
            Value::Text(t) => t.to_string(),
            other => panic!("expected Value::Text for label, got {other:?}"),
        };
        rows.insert(id, label);
    }
    rows
}

fn read_local_physical_rows(runtime: &RedDBRuntime, table: &str) -> BTreeMap<i64, String> {
    let mut rows = BTreeMap::new();
    let Some(manager) = runtime.db().store().get_collection(table) else {
        return rows;
    };
    let _ = manager.try_for_each_projected_record(
        usize::MAX,
        |_| false,
        |_, entity_opt, _| {
            if let Some(entity) = entity_opt {
                if SegmentManager::scan_entity_visible(None, &entity) {
                    if let Some(row) = entity.data.as_row() {
                        let id_val = row.get_field("id").or_else(|| row.columns.first());
                        let label_val = row.get_field("label").or_else(|| row.columns.get(1));
                        if let (Some(id), Some(Value::Text(label))) =
                            (val_as_i64(id_val), label_val)
                        {
                            rows.insert(id, label.to_string());
                        }
                    }
                }
            }
            true
        },
    );
    rows
}

fn find_id_for_range(wire: &WireRangeOwnership, start_id: i64) -> i64 {
    for id in start_id..(start_id + 10_000) {
        let slot = slot_for_key(&id.to_string()).value();
        if slot >= wire.slot_start && slot < wire.slot_end {
            return id;
        }
    }
    panic!(
        "failed to find shard key id in range {} [{}, {})",
        wire.range_id, wire.slot_start, wire.slot_end
    );
}

fn node_region<'a>(domains: &'a BTreeMap<String, FailureDomainMap>, node_id: &str) -> &'a str {
    domains
        .get(node_id)
        .and_then(FailureDomainMap::region)
        .unwrap_or_else(|| panic!("missing region failure domain for `{node_id}`"))
}

fn voters_from_peers(
    peers: &[ClusterPeerInfo],
    domains: &BTreeMap<String, FailureDomainMap>,
) -> (BTreeMap<String, VoterMember>, BTreeMap<String, String>) {
    let mut voters = BTreeMap::new();
    let mut addrs = BTreeMap::new();
    for peer in peers {
        let region = domains
            .get(&peer.node_id)
            .and_then(FailureDomainMap::region)
            .unwrap_or("default")
            .to_owned();
        let member = if peer.is_witness {
            VoterMember::witness_voter(peer.node_id.as_str(), region)
        } else {
            VoterMember::data_voter(peer.node_id.as_str(), region)
        };
        voters.insert(peer.node_id.clone(), member);
        addrs.insert(peer.node_id.clone(), peer.grpc_addr.clone());
    }
    (voters, addrs)
}

fn range_wire(
    coord: &LiveClusterCoordinator,
    collection: &str,
    range_id: u64,
) -> WireRangeOwnership {
    let coll_id = CollectionId::new(collection).expect("valid collection id");
    let snap = coord.catalog_snapshot();
    let range = snap
        .range(&coll_id, RangeId::new(range_id))
        .unwrap_or_else(|| panic!("missing range {collection}/{range_id}"));
    WireRangeOwnership::from_range(range)
}

fn make_grpc_server(
    runtime: RedDBRuntime,
    supervisor: Arc<SupervisorNode>,
    grpc_port: u16,
) -> RedDBGrpcServer {
    let auth_store = Arc::new(AuthStore::new(AuthConfig {
        enabled: false,
        require_auth: false,
        ..AuthConfig::default()
    }));
    RedDBGrpcServer::with_options(
        runtime,
        GrpcServerOptions {
            bind_addr: format!("127.0.0.1:{grpc_port}"),
            tls: None,
        },
        auth_store,
    )
    .with_supervisor(supervisor)
}

struct LiveClusterNode {
    node_id: String,
    grpc_port: u16,
    db_path: PathBuf,
    runtime: RedDBRuntime,
    supervisor: Arc<SupervisorNode>,
    coordinator: Arc<LiveClusterCoordinator>,
    grpc_task: Option<tokio::task::JoinHandle<()>>,
    grpc_rt: Option<tokio::runtime::Runtime>,
    node_rt: Option<tokio::runtime::Runtime>,
}

impl LiveClusterNode {
    fn grpc_addr(&self) -> String {
        format!("http://127.0.0.1:{}", self.grpc_port)
    }

    async fn pause_grpc(&mut self) {
        if let Some(task) = self.grpc_task.take() {
            task.abort();
            let _ = task.await;
        }
        if let Some(grpc_rt) = self.grpc_rt.take() {
            let _ = tokio::task::spawn_blocking(move || {
                grpc_rt.shutdown_timeout(Duration::from_secs(2));
            })
            .await;
        }
    }

    async fn resume_grpc(&mut self) {
        assert!(
            self.grpc_task.is_none() && self.grpc_rt.is_none(),
            "gRPC server already running on {}",
            self.node_id
        );
        let listener = bind_tcp_with_retry(self.grpc_port).await;
        let grpc_rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .expect("build per-node gRPC runtime");
        let grpc_server = make_grpc_server(
            self.runtime.clone(),
            Arc::clone(&self.supervisor),
            self.grpc_port,
        );
        let task = grpc_rt.handle().spawn(async move {
            let _ = grpc_server.serve_on(listener).await;
        });
        self.grpc_task = Some(task);
        self.grpc_rt = Some(grpc_rt);
    }

    async fn kill_and_release(mut self) {
        self.supervisor.stop();
        if let Some(task) = self.grpc_task.take() {
            task.abort();
            let _ = task.await;
        }
        self.runtime.detach_cluster_coordinator();
        let rt = self.runtime.clone();
        let grpc_rt = self.grpc_rt.take();
        let node_rt = self.node_rt.take();
        drop(self);
        let _ = tokio::task::spawn_blocking(move || {
            if let Some(grt) = grpc_rt {
                grt.shutdown_timeout(Duration::from_secs(2));
            }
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
        if let Some(grt) = self.grpc_rt.take() {
            grt.shutdown_background();
        }
        if let Some(nrt) = self.node_rt.take() {
            nrt.shutdown_background();
        }
    }
}

struct LiveWitnessNode {
    state_dir: PathBuf,
    supervisor: Arc<SupervisorNode>,
    grpc_task: Option<tokio::task::JoinHandle<()>>,
    node_rt: Option<tokio::runtime::Runtime>,
}

impl LiveWitnessNode {
    async fn kill_and_release(mut self) {
        self.supervisor.stop();
        if let Some(task) = self.grpc_task.take() {
            task.abort();
            let _ = task.await;
        }
        let node_rt = self.node_rt.take();
        drop(self);
        let _ = tokio::task::spawn_blocking(move || {
            if let Some(nrt) = node_rt {
                nrt.shutdown_timeout(Duration::from_secs(2));
            }
        })
        .await;
    }
}

impl Drop for LiveWitnessNode {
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
    replication_factor: usize,
    ranges_per_collection: usize,
    failover_unreachable_ms: u64,
    initial_voters: Option<(BTreeMap<String, VoterMember>, BTreeMap<String, String>)>,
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
    let mut sup_cfg = SupervisorConfig::from_failover_profile(
        params.node_id.clone(),
        grpc_addr.clone(),
        sup_peers,
        FailoverProfile::AGGRESSIVE,
    )
    .with_cluster_id(params.cluster_id.clone())
    .with_mode(SupervisorMode::ShardedCluster)
    .with_timings(40, 360, 80, 2_500, 2_200);
    if let Some(fd) = params.domains.get(&params.node_id) {
        sup_cfg.failure_domains = fd.as_map().clone();
    }
    let supervisor = SupervisorNode::new_data(runtime.clone(), sup_cfg);
    if let Some((voters, addrs)) = params.initial_voters {
        let _ = supervisor.ensure_voter_machine_initialized(
            voters,
            VoterReconfigPolicy::default(),
            addrs,
        );
    }

    let cluster_cfg = ClusterConfig::new(
        params.cluster_id,
        params.node_id.clone(),
        grpc_addr,
        String::new(),
        String::new(),
        params.peers,
    )
    .with_replication_factor(params.replication_factor)
    .with_ranges_per_collection(params.ranges_per_collection)
    .with_default_commit_policy(CommitPolicy::Quorum)
    .with_failover_unreachable_ms(params.failover_unreachable_ms)
    .with_failure_domains(params.domains)
    .with_spread_key(SpreadLevel::Region);

    assert_eq!(
        cluster_cfg.regional_failover,
        RegionalFailoverConfig::default(),
        "ClusterConfig.regional_failover must default to opt-in disabled"
    );

    let node_rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("build per-node tokio runtime");
    let node_handle = node_rt.handle().clone();

    let coordinator = LiveClusterCoordinator::new(cluster_cfg, Arc::clone(&supervisor));
    coordinator
        .attach_runtime(runtime.clone(), node_handle)
        .expect("attach runtime");

    let grpc_rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .expect("build per-node gRPC runtime");
    let grpc_server = make_grpc_server(runtime.clone(), Arc::clone(&supervisor), params.grpc_port);
    let listener = params.listener;
    let grpc_task = grpc_rt.handle().spawn(async move {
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
        grpc_rt: Some(grpc_rt),
        node_rt: Some(node_rt),
    }
}

async fn boot_witness_node(
    state_dir: PathBuf,
    cluster_id: &str,
    node_id: &str,
    grpc_port: u16,
    listener: TcpListener,
    peers: &[ClusterPeerInfo],
    failure_domains: BTreeMap<String, String>,
) -> LiveWitnessNode {
    let grpc_addr = format!("http://127.0.0.1:{grpc_port}");
    let sup_peers: Vec<_> = peers
        .iter()
        .map(ClusterPeerInfo::to_supervisor_peer)
        .collect();
    let mut sup_cfg = SupervisorConfig::from_failover_profile(
        node_id,
        grpc_addr,
        sup_peers,
        FailoverProfile::AGGRESSIVE,
    )
    .with_cluster_id(cluster_id)
    .with_mode(SupervisorMode::ShardedCluster)
    .with_timings(40, 360, 80, 2_500, 2_200);
    sup_cfg.failure_domains = failure_domains;

    let supervisor = SupervisorNode::new_witness(&state_dir, sup_cfg).expect("boot witness");
    let node_rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("build witness runtime");
    let witness_server = WitnessGrpcServer::new(
        Arc::clone(&supervisor),
        GrpcServerOptions {
            bind_addr: format!("127.0.0.1:{grpc_port}"),
            tls: None,
        },
    );
    let grpc_task = node_rt.handle().spawn(async move {
        let _ = witness_server.serve_on(listener).await;
    });

    LiveWitnessNode {
        state_dir,
        supervisor,
        grpc_task: Some(grpc_task),
        node_rt: Some(node_rt),
    }
}

async fn boot_three_region_cluster(
    dir: &Path,
    cluster_id: &str,
    ranges_per_collection: usize,
) -> (
    Vec<LiveClusterNode>,
    Vec<ClusterPeerInfo>,
    BTreeMap<String, FailureDomainMap>,
) {
    let node_specs = [
        ("n1", "region=us-east,zone=us-east-a,host=h1,disk=d1"),
        ("n2", "region=eu-west,zone=eu-west-a,host=h2,disk=d2"),
        ("n3", "region=ap-south,zone=ap-south-a,host=h3,disk=d3"),
    ];
    let mut domains = BTreeMap::new();
    let mut listeners = Vec::with_capacity(node_specs.len());
    let mut peers = Vec::with_capacity(node_specs.len());

    for (node_id, fd_spec) in node_specs {
        let fd = FailureDomainMap::parse_member_spec(fd_spec).expect("valid member spec");
        let (listener, port) = bind_free_tcp();
        let grpc_addr = format!("http://127.0.0.1:{port}");
        peers.push(
            ClusterPeerInfo::data(node_id, grpc_addr, "", "")
                .with_failure_domains(fd.as_map().clone()),
        );
        domains.insert(node_id.to_owned(), fd);
        listeners.push((node_id.to_owned(), listener, port));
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
            replication_factor: 3,
            ranges_per_collection,
            failover_unreachable_ms: FAILOVER_UNREACHABLE_MS,
            initial_voters: None,
        })
        .await;
        nodes.push(node);
    }

    wait_for_cluster_ready(&nodes, 2).await;
    (nodes, peers, domains)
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

async fn wait_for_data_ready(nodes: &[LiveClusterNode]) {
    let deadline = Instant::now() + Duration::from_secs(15);
    while Instant::now() < deadline {
        if nodes.iter().all(|n| {
            n.coordinator.sync_from_supervisor_log();
            n.coordinator.readiness_snapshot().data_complete
                && n.supervisor.has_valid_cluster_lease()
        }) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
    panic!("cluster nodes did not reach data_complete readiness before deadline");
}

async fn wait_until_peer_unreachable(
    nodes: &[LiveClusterNode],
    dead_node_id: &str,
    unreachable_ms: u64,
) {
    let window = Duration::from_millis(unreachable_ms);
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        if let Some(leader) = nodes.iter().find(|n| n.supervisor.is_control_leader()) {
            let live = leader.supervisor.recently_seen_peers(window);
            if !live.contains(dead_node_id) {
                return;
            }
        }
        tokio::time::sleep(Duration::from_millis(40)).await;
    }
    panic!("leader never marked `{dead_node_id}` unreachable past {unreachable_ms}ms");
}

fn sync_all_nodes(nodes: &[LiveClusterNode]) {
    for node in nodes {
        node.coordinator.sync_from_supervisor_log();
    }
}

fn find_leader(nodes: &[LiveClusterNode]) -> &LiveClusterNode {
    nodes
        .iter()
        .find(|n| n.supervisor.is_control_leader())
        .expect("active control leader")
}

fn find_node<'a>(nodes: &'a [LiveClusterNode], node_id: &str) -> &'a LiveClusterNode {
    nodes
        .iter()
        .find(|n| n.node_id == node_id)
        .unwrap_or_else(|| panic!("expected node `{node_id}` in cluster"))
}

async fn probe_cursor(
    caller: &LiveClusterNode,
    target: &LiveClusterNode,
    collection: &str,
    range_id: u64,
    expected_epoch: u64,
) -> ClusterRangeCursorProbeReply {
    caller
        .supervisor
        .send_probe_range_cursor_rpc(
            &target.grpc_addr(),
            ClusterRangeCursorProbeRequest {
                collection: collection.to_owned(),
                range_id,
                expected_epoch,
            },
            RPC_TIMEOUT,
        )
        .await
        .unwrap_or_else(|err| {
            panic!(
                "ProbeRangeCursor RPC to `{}` ({collection}/{range_id}) failed: {err}",
                target.node_id
            )
        })
}

async fn fetch_wal_tail(
    caller: &LiveClusterNode,
    donor: &LiveClusterNode,
    collection: &str,
    range_id: u64,
    ownership_epoch: u64,
    after_lsn: u64,
    through_lsn: u64,
    expected_tail_hash: Vec<u8>,
) -> ClusterFetchRangeWalTailReply {
    caller
        .supervisor
        .send_fetch_range_wal_tail_rpc(
            &donor.grpc_addr(),
            ClusterFetchRangeWalTailRequest {
                collection: collection.to_owned(),
                range_id,
                ownership_epoch,
                after_lsn,
                through_lsn,
                expected_tail_hash,
            },
            RPC_TIMEOUT,
        )
        .await
        .unwrap_or_else(|err| {
            panic!(
                "FetchRangeWalTail RPC to `{}` ({collection}/{range_id}) failed: {err}",
                donor.node_id
            )
        })
}

async fn wait_for_probe_lsn(
    caller: &LiveClusterNode,
    target: &LiveClusterNode,
    collection: &str,
    range_id: u64,
    expected_epoch: u64,
    min_lsn: u64,
) -> ClusterRangeCursorProbeReply {
    let deadline = Instant::now() + Duration::from_secs(15);
    let mut last_probe = None;
    while Instant::now() < deadline {
        if let Ok(reply) = caller
            .supervisor
            .send_probe_range_cursor_rpc(
                &target.grpc_addr(),
                ClusterRangeCursorProbeRequest {
                    collection: collection.to_owned(),
                    range_id,
                    expected_epoch,
                },
                RPC_TIMEOUT,
            )
            .await
        {
            if reply.ok && reply.gap_free && reply.durable_lsn >= min_lsn {
                return reply;
            }
            last_probe = Some(reply);
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!(
        "replica `{}` did not reach gap-free durable_lsn >= {min_lsn} for {collection}/{range_id}; \
         last_probe={last_probe:?}",
        target.node_id
    );
}

async fn trigger_and_wait_for_promotion(
    nodes: &[LiveClusterNode],
    dead_node_id: &str,
    collection: &str,
    range_id: u64,
    expected_new_epoch: u64,
) -> WireRangeOwnership {
    let deadline = Instant::now() + Duration::from_secs(12);
    while Instant::now() < deadline {
        sync_all_nodes(nodes);
        let wire = range_wire(&find_leader(nodes).coordinator, collection, range_id);
        if wire.owner_id != dead_node_id && wire.ownership_epoch == expected_new_epoch {
            return wire;
        }
        let leader_coord = Arc::clone(&find_leader(nodes).coordinator);
        let _ = leader_coord.failover_unreachable_member(dead_node_id).await;
        drop(leader_coord);
        sync_all_nodes(nodes);
        let after = range_wire(&find_leader(nodes).coordinator, collection, range_id);
        if after.owner_id != dead_node_id && after.ownership_epoch == expected_new_epoch {
            return after;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let observed = range_wire(&find_leader(nodes).coordinator, collection, range_id);
    panic!(
        "{collection}/{range_id} did not promote away from `{dead_node_id}` to epoch \
         {expected_new_epoch}; observed={observed:?}"
    );
}

fn three_region_orders_spec() -> StrictQuorumSpec {
    let spec = StrictQuorumSpec {
        owner_id: "n1".to_owned(),
        owner_region: "us-east".to_owned(),
        local_replicas: Vec::new(),
        remote_replicas: vec![
            ReplicaDescriptor::new("n2", "eu-west", ReplicaDurabilityClass::FullDurable),
            ReplicaDescriptor::new("n3", "ap-south", ReplicaDurabilityClass::FullDurable),
        ],
        local_write_quorum: 1,
        remote_write_regions_min: 1,
        remote_recovery_quorum_min: 2,
    };
    spec.validate().expect("valid 3-region strict quorum spec");
    spec
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn step5_two_region_plus_witness_data_region_kill_halts_strict_writes_fail_closed() {
    let dir = tempfile::tempdir().expect("tempdir");
    let cluster_id = "step5-two-region-witness-halt";

    let (l1, p1) = bind_free_tcp();
    let (l2, p2) = bind_free_tcp();
    let (lw, pw) = bind_free_tcp();

    let fd1 = FailureDomainMap::parse_member_spec("region=us-east,zone=us-east-a,host=h1,disk=d1")
        .expect("fd1");
    let fd2 = FailureDomainMap::parse_member_spec("region=eu-west,zone=eu-west-a,host=h2,disk=d2")
        .expect("fd2");
    let fdw =
        FailureDomainMap::parse_member_spec("region=ap-south,zone=ap-south-a,host=hw,disk=dw")
            .expect("fdw");

    let peers = vec![
        ClusterPeerInfo::data("n1", format!("http://127.0.0.1:{p1}"), "", "")
            .with_failure_domains(fd1.as_map().clone()),
        ClusterPeerInfo::data("n2", format!("http://127.0.0.1:{p2}"), "", "")
            .with_failure_domains(fd2.as_map().clone()),
        ClusterPeerInfo::witness("w3", format!("http://127.0.0.1:{pw}"))
            .with_failure_domains(fdw.as_map().clone()),
    ];
    let mut domains = BTreeMap::new();
    domains.insert("n1".to_owned(), fd1);
    domains.insert("n2".to_owned(), fd2);
    domains.insert("w3".to_owned(), fdw.clone());

    let witness = boot_witness_node(
        dir.path().join("w3"),
        cluster_id,
        "w3",
        pw,
        lw,
        &peers,
        fdw.as_map().clone(),
    )
    .await;
    assert!(
        !witness.supervisor.boots_data_plane(),
        "witness must never boot data plane"
    );
    assert!(witness.supervisor.is_voter("w3"), "witness must be a voter");
    assert!(
        !witness.supervisor.is_electable_voter("w3"),
        "witness must never be electable"
    );
    assert_eq!(
        witness.supervisor.run_election_round().await,
        ElectionOutcome::NotElectable,
        "witness must refuse leadership candidacy"
    );

    let initial_voters = voters_from_peers(&peers, &domains);
    let mut data_nodes = Vec::with_capacity(2);
    for (node_id, port, listener) in [("n1", p1, l1), ("n2", p2, l2)] {
        let node = boot_single_node(NodeBootParams {
            cluster_id: cluster_id.to_owned(),
            node_id: node_id.to_owned(),
            grpc_port: port,
            listener,
            db_path: dir.path().join(node_id).join("data.rdb"),
            peers: peers.clone(),
            domains: domains.clone(),
            replication_factor: 2,
            ranges_per_collection: 2,
            failover_unreachable_ms: FAILOVER_UNREACHABLE_MS,
            initial_voters: Some(initial_voters.clone()),
        })
        .await;
        data_nodes.push(node);
    }
    wait_for_cluster_ready(&data_nodes, 2).await;

    // 1. Place `orders` (RF=2, 2 ranges across n1 & n2) and verify witness `w3` is excluded.
    let rt0 = data_nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || {
        exec_sql(&rt0, "CREATE TABLE orders (id INT PRIMARY KEY, label TEXT)")
            .expect("create orders");
    })
    .await
    .expect("join create orders");
    sync_all_nodes(&data_nodes);

    let orders_coll = CollectionId::new("orders").expect("orders coll");
    let placed_wires: Vec<WireRangeOwnership> = {
        let snap = find_leader(&data_nodes).coordinator.catalog_snapshot();
        snap.ranges_for(&orders_coll)
            .map(WireRangeOwnership::from_range)
            .collect()
    };
    assert_eq!(
        placed_wires.len(),
        2,
        "expected 2 ranges for orders across 2 data regions"
    );
    for wire in &placed_wires {
        assert_ne!(
            wire.owner_id, "w3",
            "witness must never be placed as range owner: {wire:?}"
        );
        assert!(
            !wire.hot_mirror_replicas.iter().any(|id| id == "w3"),
            "witness must never be placed as hot mirror: {wire:?}"
        );
        let holders: BTreeSet<&str> = std::iter::once(wire.owner_id.as_str())
            .chain(wire.hot_mirror_replicas.iter().map(String::as_str))
            .collect();
        assert_eq!(
            holders,
            BTreeSet::from(["n1", "n2"]),
            "RF=2 range holders must be exclusively data nodes n1 and n2"
        );
    }

    // Explicitly propose witness `w3` as owner and as hot mirror via OwnershipTransition
    // control-plane proposals -> `guard_placement_proposal` MUST reject every proposal.
    let leader_sup = Arc::clone(&find_leader(&data_nodes).supervisor);
    let witness_as_owner_create = ClusterCatalogEvent::EstablishCollection {
        collection: "witness_owner_rejected".to_owned(),
        shard_column: "id".to_owned(),
        shard_key_mode: "hash".to_owned(),
        ranges: vec![WireRangeOwnership {
            collection: "witness_owner_rejected".to_owned(),
            range_id: 1,
            shard_key_mode: "hash".to_owned(),
            slot_start: 0,
            slot_end: PRODUCTION_HASH_SLOT_COUNT,
            owner_id: "w3".to_owned(),
            hot_mirror_replicas: vec!["n1".to_owned()],
            replication_factor: 2,
            ownership_epoch: 1,
            catalog_version: 1,
        }],
        time_bucket_ns: None,
    };
    let owner_create_reply = leader_sup
        .propose_to_leader(
            DurableControlPlaneKind::OwnershipTransition,
            serde_json::to_vec(&witness_as_owner_create).expect("serialize witness owner proposal"),
        )
        .await
        .expect("propose witness owner");
    assert!(
        !owner_create_reply.committed && !owner_create_reply.error.is_empty(),
        "guard_placement_proposal must reject witness as EstablishCollection owner: \
         {owner_create_reply:?}"
    );

    let witness_as_mirror_create = ClusterCatalogEvent::EstablishCollection {
        collection: "witness_mirror_rejected".to_owned(),
        shard_column: "id".to_owned(),
        shard_key_mode: "hash".to_owned(),
        ranges: vec![WireRangeOwnership {
            collection: "witness_mirror_rejected".to_owned(),
            range_id: 1,
            shard_key_mode: "hash".to_owned(),
            slot_start: 0,
            slot_end: PRODUCTION_HASH_SLOT_COUNT,
            owner_id: "n1".to_owned(),
            hot_mirror_replicas: vec!["w3".to_owned()],
            replication_factor: 2,
            ownership_epoch: 1,
            catalog_version: 1,
        }],
        time_bucket_ns: None,
    };
    let mirror_create_reply = leader_sup
        .propose_to_leader(
            DurableControlPlaneKind::OwnershipTransition,
            serde_json::to_vec(&witness_as_mirror_create)
                .expect("serialize witness mirror proposal"),
        )
        .await
        .expect("propose witness mirror");
    assert!(
        !mirror_create_reply.committed && !mirror_create_reply.error.is_empty(),
        "guard_placement_proposal must reject witness as EstablishCollection hot mirror: \
         {mirror_create_reply:?}"
    );

    let base_range = placed_wires[0].clone();
    let mut witness_owner_update = base_range.clone();
    witness_owner_update.owner_id = "w3".to_owned();
    witness_owner_update.hot_mirror_replicas = vec!["n1".to_owned()];
    witness_owner_update.ownership_epoch += 1;
    witness_owner_update.catalog_version += 1;
    let owner_update_reply = leader_sup
        .propose_to_leader(
            DurableControlPlaneKind::OwnershipTransition,
            serde_json::to_vec(&ClusterCatalogEvent::UpdateRange {
                range: witness_owner_update,
            })
            .expect("serialize witness owner update"),
        )
        .await
        .expect("propose witness owner update");
    assert!(
        !owner_update_reply.committed && !owner_update_reply.error.is_empty(),
        "guard_placement_proposal must reject witness as UpdateRange owner: {owner_update_reply:?}"
    );

    let mut witness_mirror_update = base_range;
    witness_mirror_update.hot_mirror_replicas = vec!["w3".to_owned()];
    witness_mirror_update.catalog_version += 1;
    let mirror_update_reply = leader_sup
        .propose_to_leader(
            DurableControlPlaneKind::OwnershipTransition,
            serde_json::to_vec(&ClusterCatalogEvent::UpdateRange {
                range: witness_mirror_update,
            })
            .expect("serialize witness mirror update"),
        )
        .await
        .expect("propose witness mirror update");
    assert!(
        !mirror_update_reply.committed && !mirror_update_reply.error.is_empty(),
        "guard_placement_proposal must reject witness as UpdateRange hot mirror: \
         {mirror_update_reply:?}"
    );
    drop(leader_sup);

    sync_all_nodes(&data_nodes);
    {
        let snap = find_leader(&data_nodes).coordinator.catalog_snapshot();
        let rejected_owner_coll =
            CollectionId::new("witness_owner_rejected").expect("valid coll id");
        let rejected_mirror_coll =
            CollectionId::new("witness_mirror_rejected").expect("valid coll id");
        assert_eq!(
            snap.ranges_for(&rejected_owner_coll).count(),
            0,
            "rejected witness-owner collection must have 0 ranges"
        );
        assert_eq!(
            snap.ranges_for(&rejected_mirror_coll).count(),
            0,
            "rejected witness-mirror collection must have 0 ranges"
        );
        for range in snap.ranges_for(&orders_coll) {
            let wire = WireRangeOwnership::from_range(range);
            assert_eq!(wire.catalog_version, 1, "rejected updates must not commit");
            assert_ne!(wire.owner_id, "w3");
            assert!(!wire.hot_mirror_replicas.iter().any(|id| id == "w3"));
        }
    }

    // 2. Configure regional strict ranges across us-east (n1) and eu-west (n2), verify
    //    pre-kill writes succeed, and enable RegionalFailoverConfig::enabled_for_qualification().
    let n1_owned_range = placed_wires
        .iter()
        .find(|w| w.owner_id == "n1")
        .expect("range owned by n1")
        .clone();
    let n2_owned_range = placed_wires
        .iter()
        .find(|w| w.owner_id == "n2")
        .expect("range owned by n2")
        .clone();

    for wire in &placed_wires {
        let mirror_id = wire.hot_mirror_replicas[0].as_str();
        let spec = StrictQuorumSpec {
            owner_id: wire.owner_id.clone(),
            owner_region: node_region(&domains, &wire.owner_id).to_owned(),
            local_replicas: Vec::new(),
            remote_replicas: vec![
                ReplicaDescriptor::new(
                    mirror_id,
                    node_region(&domains, mirror_id),
                    ReplicaDurabilityClass::FullDurable,
                ),
                ReplicaDescriptor::new("w3", "ap-south", ReplicaDurabilityClass::Witness),
            ],
            local_write_quorum: 1,
            remote_write_regions_min: 1,
            remote_recovery_quorum_min: 1,
        };
        spec.validate().expect("valid 2-region + witness spec");
        for node in &data_nodes {
            node.coordinator
                .configure_regional_strict_range("orders", wire.range_id, spec.clone());
            assert_eq!(
                node.coordinator
                    .regional_strict_spec("orders", wire.range_id),
                Some(spec.clone())
            );
        }
    }

    let rt_seed = data_nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || {
        for id in 1..=8i64 {
            exec_sql_with_retry(
                &rt_seed,
                &format!("INSERT INTO orders (id, label) VALUES ({id}, 'pre-{id}')"),
            );
        }
    })
    .await
    .expect("join pre-kill seed writes");

    let rt_check = data_nodes[0].runtime.clone();
    let pre_rows = tokio::task::spawn_blocking(move || read_all_rows(&rt_check, "orders"))
        .await
        .expect("join pre-kill read");
    assert_eq!(pre_rows.len(), 8, "all 8 pre-kill writes must commit");

    for node in &data_nodes {
        assert!(
            !node
                .coordinator
                .regional_failover_config()
                .automatic_regional_failover_enabled,
            "default automatic regional failover must start disabled"
        );
        node.coordinator
            .set_regional_failover_config(RegionalFailoverConfig::enabled_for_qualification());
        assert!(
            node.coordinator
                .regional_failover_config()
                .automatic_regional_failover_enabled
        );
    }

    // 3. Kill data node `n2`: supervisor Raft quorum survives (`n1` + witness `w3`),
    //    YET strict writes HALT fail-closed with zero unsafe single-region promotion!
    let n2_idx = data_nodes
        .iter()
        .position(|n| n.node_id == "n2")
        .expect("n2 present");
    data_nodes.remove(n2_idx).kill_and_release().await;

    wait_for_cluster_ready(&data_nodes, 1).await;
    assert_eq!(data_nodes.len(), 1);
    assert_eq!(data_nodes[0].node_id, "n1");
    assert!(
        data_nodes[0].supervisor.is_control_leader(),
        "n1 must hold control leadership via witness w3 quorum"
    );
    assert!(
        !witness.supervisor.is_control_leader(),
        "witness w3 must NEVER become control leader"
    );

    let cp_reply = data_nodes[0]
        .supervisor
        .propose_to_leader(
            DurableControlPlaneKind::LeaderConfiguration,
            b"two-region-plus-witness-quorum-proof".to_vec(),
        )
        .await
        .expect("propose control-plane entry under n1 + w3 quorum");
    assert!(
        cp_reply.committed,
        "supervisor Raft quorum (n1 + witness w3) must remain alive: {cp_reply:?}"
    );

    wait_until_peer_unreachable(&data_nodes, "n2", FAILOVER_UNREACHABLE_MS).await;

    let n1_coord = Arc::clone(&data_nodes[0].coordinator);
    n1_coord.check_regional_strict_write_capacity();
    let promoted = n1_coord.failover_unreachable_member("n2").await;
    assert_eq!(
        promoted, 0,
        "2-region + witness losing a data region must NEVER perform single-region promotion"
    );

    sync_all_nodes(&data_nodes);
    let n2_range_after = range_wire(&n1_coord, "orders", n2_owned_range.range_id);
    assert_eq!(
        n2_range_after.owner_id, "n2",
        "dead n2's range must not be unsafely promoted to sole surviving region n1: \
         {n2_range_after:?}"
    );
    assert_eq!(
        n2_range_after.ownership_epoch, 1,
        "range epoch must remain 1 when promotion is blocked"
    );

    for rid in [n1_owned_range.range_id, n2_owned_range.range_id] {
        let halt = n1_coord.regional_halt_reason("orders", rid);
        assert!(
            halt.is_some(),
            "orders/{rid} must be halted fail-closed with only 1 surviving FullDurable data region"
        );
    }
    drop(n1_coord);

    // Subsequent writes targeting BOTH n1's locally owned range AND n2's range MUST fail closed.
    let n1_target_id = find_id_for_range(&n1_owned_range, 100);
    let n2_target_id = find_id_for_range(&n2_owned_range, 500);
    let rt_after = data_nodes[0].runtime.clone();
    let (res_n1_range, res_n2_range) = tokio::task::spawn_blocking(move || {
        let r1 = exec_sql(
            &rt_after,
            &format!("INSERT INTO orders (id, label) VALUES ({n1_target_id}, 'halted-n1')"),
        );
        let r2 = exec_sql(
            &rt_after,
            &format!("INSERT INTO orders (id, label) VALUES ({n2_target_id}, 'halted-n2')"),
        );
        (r1, r2)
    })
    .await
    .expect("join halted write probes");

    assert!(
        res_n1_range.is_err(),
        "strict write to surviving owner n1's range must fail closed while halted: {res_n1_range:?}"
    );
    assert!(
        res_n2_range.is_err(),
        "strict write to lost region n2's range must fail closed while halted: {res_n2_range:?}"
    );

    let local_rows = read_local_physical_rows(&data_nodes[0].runtime, "orders");
    assert!(
        !local_rows.contains_key(&n1_target_id) && !local_rows.contains_key(&n2_target_id),
        "halted writes must not persist into local storage"
    );

    let witness_has_rdb = std::fs::read_dir(&witness.state_dir)
        .expect("read witness dir")
        .filter_map(Result::ok)
        .any(|entry| entry.path().extension().and_then(|ext| ext.to_str()) == Some("rdb"));
    assert!(
        !witness_has_rdb,
        "witness node must never create any .rdb data file"
    );

    witness.kill_and_release().await;
    for node in data_nodes {
        node.kill_and_release().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn step5_three_region_opt_in_auto_failover_executes_sibling_tail_fetch_and_preserves_writes()
{
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut nodes, _, _) =
        boot_three_region_cluster(dir.path(), "step5-three-region-tail-fetch", 1).await;

    // 1. Create single-range RF=3 `orders/1` owned by `n1`, mirrors `n2` and `n3`.
    let rt_create = find_node(&nodes, "n1").runtime.clone();
    tokio::task::spawn_blocking(move || {
        exec_sql(
            &rt_create,
            "CREATE TABLE orders (id INT PRIMARY KEY, label TEXT)",
        )
        .expect("create orders");
    })
    .await
    .expect("join create orders");
    sync_all_nodes(&nodes);

    let initial_wire = range_wire(&find_leader(&nodes).coordinator, "orders", 1);
    assert_eq!(initial_wire.owner_id, "n1", "orders/1 owner must be n1");
    let initial_mirrors: BTreeSet<&str> = initial_wire
        .hot_mirror_replicas
        .iter()
        .map(String::as_str)
        .collect();
    assert_eq!(
        initial_mirrors,
        BTreeSet::from(["n2", "n3"]),
        "orders/1 mirrors must be n2 and n3"
    );
    assert_eq!(initial_wire.ownership_epoch, 1);

    let spec = three_region_orders_spec();
    for node in &nodes {
        assert!(
            !node
                .coordinator
                .regional_failover_config()
                .automatic_regional_failover_enabled,
            "automatic regional failover must default to disabled on {}",
            node.node_id
        );
        node.coordinator
            .configure_regional_strict_range("orders", 1, spec.clone());
        assert_eq!(
            node.coordinator.regional_strict_spec("orders", 1),
            Some(spec.clone())
        );
    }

    // 2. Seed baseline committed rows 1..=6 replicated durably to n1, n2, and n3.
    let mut expected_rows = BTreeMap::new();
    for id in 1..=6i64 {
        expected_rows.insert(id, format!("seed-{id}"));
    }
    let rt_seed = find_node(&nodes, "n1").runtime.clone();
    tokio::task::spawn_blocking(move || {
        for id in 1..=6i64 {
            exec_sql_with_retry(
                &rt_seed,
                &format!("INSERT INTO orders (id, label) VALUES ({id}, 'seed-{id}')"),
            );
        }
    })
    .await
    .expect("join baseline seed writes");

    let n1_ref = find_node(&nodes, "n1");
    let base_n2 = wait_for_probe_lsn(n1_ref, find_node(&nodes, "n2"), "orders", 1, 1, 6).await;
    let base_n3 = wait_for_probe_lsn(n1_ref, find_node(&nodes, "n3"), "orders", 1, 1, 6).await;
    assert_eq!(
        base_n2.durable_lsn, base_n3.durable_lsn,
        "baseline n2 and n3 durable LSN must match before lag injection"
    );
    assert_eq!(
        base_n2.tail_hash_blake3, base_n3.tail_hash_blake3,
        "baseline BLAKE3 tail hashes must match"
    );
    let baseline_lsn = base_n2.durable_lsn;

    // 3. Inject a real sibling lag gap: partition n3's inbound gRPC listener while n1 commits
    //    rows 7..=9 to n1 + n2 (2-of-3 quorum), then kill owner n1 BEFORE resuming n3 so n1
    //    can never deliver rows 7..=9 to n3.
    {
        let n3_mut = nodes
            .iter_mut()
            .find(|n| n.node_id == "n3")
            .expect("n3 present");
        n3_mut.pause_grpc().await;
    }

    for id in 7..=9i64 {
        expected_rows.insert(id, format!("lag-{id}"));
    }
    let rt_lag = find_node(&nodes, "n1").runtime.clone();
    tokio::task::spawn_blocking(move || {
        for id in 7..=9i64 {
            exec_sql_with_retry(
                &rt_lag,
                &format!("INSERT INTO orders (id, label) VALUES ({id}, 'lag-{id}')"),
            );
        }
    })
    .await
    .expect("join lag-gap writes");

    let ahead_n2 = wait_for_probe_lsn(
        find_node(&nodes, "n1"),
        find_node(&nodes, "n2"),
        "orders",
        1,
        1,
        baseline_lsn + 3,
    )
    .await;
    assert!(
        ahead_n2.durable_lsn > baseline_lsn,
        "n2 must advance past baseline LSN {baseline_lsn}, got {}",
        ahead_n2.durable_lsn
    );
    assert_eq!(
        read_local_physical_rows(&find_node(&nodes, "n2").runtime, "orders"),
        expected_rows,
        "n2 must physically hold all 9 rows before owner n1 kill"
    );
    assert_eq!(
        read_local_physical_rows(&find_node(&nodes, "n3").runtime, "orders").len(),
        6,
        "partitioned n3 must remain at 6 baseline rows before owner n1 kill"
    );

    let n1_idx = nodes
        .iter()
        .position(|n| n.node_id == "n1")
        .expect("n1 present");
    nodes.remove(n1_idx).kill_and_release().await;

    {
        let n3_mut = nodes
            .iter_mut()
            .find(|n| n.node_id == "n3")
            .expect("n3 present");
        n3_mut.resume_grpc().await;
    }

    wait_for_cluster_ready(&nodes, 1).await;
    wait_until_peer_unreachable(&nodes, "n1", FAILOVER_UNREACHABLE_MS).await;

    // 4. Verify live gRPC ProbeRangeCursor observes n2 > n3 (both FullDurable, gap-free)
    //    and FetchRangeWalTail serves the exact framed sibling delta (n3..=n2] from n2.
    let leader_ref = find_leader(&nodes);
    let probe_n2 = probe_cursor(leader_ref, find_node(&nodes, "n2"), "orders", 1, 1).await;
    let probe_n3 = probe_cursor(leader_ref, find_node(&nodes, "n3"), "orders", 1, 1).await;
    assert!(
        probe_n2.ok && probe_n2.gap_free && probe_n2.durability_class == "full_durable",
        "n2 probe must be gap-free full_durable: {probe_n2:?}"
    );
    assert_eq!(probe_n2.region, "eu-west");
    assert!(
        probe_n3.ok && probe_n3.gap_free && probe_n3.durability_class == "full_durable",
        "n3 probe must be gap-free full_durable: {probe_n3:?}"
    );
    assert_eq!(probe_n3.region, "ap-south");
    assert!(
        probe_n2.durable_lsn > probe_n3.durable_lsn,
        "live ProbeRangeCursor must observe sibling lag n2 ({}) > n3 ({})",
        probe_n2.durable_lsn,
        probe_n3.durable_lsn
    );
    assert_eq!(probe_n3.durable_lsn, baseline_lsn);

    let tail_reply = fetch_wal_tail(
        leader_ref,
        find_node(&nodes, "n2"),
        "orders",
        1,
        1,
        probe_n3.durable_lsn,
        probe_n2.durable_lsn,
        probe_n2.tail_hash_blake3.clone(),
    )
    .await;
    assert!(
        tail_reply.ok && !tail_reply.needs_snapshot,
        "live FetchRangeWalTail from n2 must serve contiguous sibling delta: {tail_reply:?}"
    );
    assert_eq!(tail_reply.first_lsn, probe_n3.durable_lsn + 1);
    assert_eq!(tail_reply.last_lsn, probe_n2.durable_lsn);
    assert_eq!(tail_reply.tail_hash_blake3, probe_n2.tail_hash_blake3);
    assert!(
        !tail_reply.wal.is_empty(),
        "framed sibling WAL delta payload must be non-empty"
    );

    // 5. Default `automatic_regional_failover_enabled == false` MUST block failover and halt.
    let leader_coord = Arc::clone(&find_leader(&nodes).coordinator);
    let blocked_promoted = leader_coord.failover_unreachable_member("n1").await;
    assert_eq!(
        blocked_promoted, 0,
        "default automatic_regional_failover_enabled=false must block failover"
    );
    sync_all_nodes(&nodes);
    let still_n1 = range_wire(&leader_coord, "orders", 1);
    assert_eq!(still_n1.owner_id, "n1", "owner must stay n1 while blocked");
    assert_eq!(
        still_n1.ownership_epoch, 1,
        "epoch must stay 1 while blocked"
    );
    assert!(
        leader_coord.regional_halt_reason("orders", 1).is_some(),
        "blocked regional failover must halt orders/1 fail-closed"
    );
    drop(leader_coord);

    // 6. Enable opt-in RegionalFailoverConfig::enabled_for_qualification(), clear halt,
    //    and trigger live failover -> promotes survivor to epoch == 2 with 100% row parity.
    for node in &nodes {
        node.coordinator
            .set_regional_failover_config(RegionalFailoverConfig::enabled_for_qualification());
        assert!(
            node.coordinator
                .regional_failover_config()
                .automatic_regional_failover_enabled
        );
        let _ = node.coordinator.clear_regional_halt("orders", 1);
        assert!(node.coordinator.regional_halt_reason("orders", 1).is_none());
    }

    let promoted_wire = trigger_and_wait_for_promotion(&nodes, "n1", "orders", 1, 2).await;
    let promoted_owner = promoted_wire.owner_id.clone();
    assert!(
        promoted_owner == "n2" || promoted_owner == "n3",
        "promoted owner must be a surviving region member (n2 or n3), got {promoted_owner}"
    );
    assert_eq!(
        promoted_wire.ownership_epoch, 2,
        "promoted range must advance to epoch 2"
    );
    assert!(
        find_leader(&nodes)
            .coordinator
            .regional_halt_reason("orders", 1)
            .is_none(),
        "halt must be cleared after successful regional promotion"
    );

    let new_owner_node = find_node(&nodes, &promoted_owner);
    assert_eq!(
        read_local_physical_rows(&new_owner_node.runtime, "orders"),
        expected_rows,
        "100% of confirmed rows (including lag-gap rows 7..=9) must exist on promoted owner \
         `{promoted_owner}`"
    );
    let rt_verify_pre = new_owner_node.runtime.clone();
    let sql_rows_after_failover =
        tokio::task::spawn_blocking(move || read_all_rows(&rt_verify_pre, "orders"))
            .await
            .expect("join post-promotion read");
    assert_eq!(sql_rows_after_failover, expected_rows);

    // 7. Ensure surviving mirror catches up if it lagged, then verify post-failover writes
    //    succeed across surviving regions (`n2`, `n3`).
    let other_survivor_id = if promoted_owner == "n2" { "n3" } else { "n2" };
    let catchup_deadline = Instant::now() + Duration::from_secs(15);
    while Instant::now() < catchup_deadline {
        let leader_coord = Arc::clone(&find_leader(&nodes).coordinator);
        leader_coord.reconcile_cluster_health().await;
        drop(leader_coord);
        if read_local_physical_rows(&find_node(&nodes, other_survivor_id).runtime, "orders")
            == expected_rows
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    for id in 10..=12i64 {
        expected_rows.insert(id, format!("post-{id}"));
    }
    let rt_post = find_node(&nodes, &promoted_owner).runtime.clone();
    tokio::task::spawn_blocking(move || {
        for id in 10..=12i64 {
            exec_sql_with_retry(
                &rt_post,
                &format!("INSERT INTO orders (id, label) VALUES ({id}, 'post-{id}')"),
            );
        }
    })
    .await
    .expect("join post-failover writes");

    let rt_final = find_node(&nodes, &promoted_owner).runtime.clone();
    let final_rows = tokio::task::spawn_blocking(move || read_all_rows(&rt_final, "orders"))
        .await
        .expect("join final read");
    assert_eq!(
        final_rows, expected_rows,
        "post-failover reads must contain all 12 pre-kill, lag-gap, and post-failover rows"
    );

    let mirror_parity_deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < mirror_parity_deadline {
        if read_local_physical_rows(&find_node(&nodes, other_survivor_id).runtime, "orders")
            == expected_rows
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(
        read_local_physical_rows(&find_node(&nodes, other_survivor_id).runtime, "orders"),
        expected_rows,
        "surviving remote mirror `{other_survivor_id}` must replicate all post-failover writes"
    );

    for node in nodes {
        node.kill_and_release().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn step5_returning_lost_region_repairs_without_auto_failback() {
    let dir = tempfile::tempdir().expect("tempdir");
    let cluster_id = "step5-returning-region-no-failback";
    let (mut nodes, peers, domains) = boot_three_region_cluster(dir.path(), cluster_id, 1).await;

    let rt_create = find_node(&nodes, "n1").runtime.clone();
    tokio::task::spawn_blocking(move || {
        exec_sql(
            &rt_create,
            "CREATE TABLE orders (id INT PRIMARY KEY, label TEXT)",
        )
        .expect("create orders");
    })
    .await
    .expect("join create orders");
    sync_all_nodes(&nodes);

    let initial_wire = range_wire(&find_leader(&nodes).coordinator, "orders", 1);
    assert_eq!(initial_wire.owner_id, "n1", "orders/1 must start on n1");
    assert_eq!(initial_wire.ownership_epoch, 1);

    let spec = three_region_orders_spec();
    for node in &nodes {
        node.coordinator
            .configure_regional_strict_range("orders", 1, spec.clone());
        node.coordinator
            .set_regional_failover_config(RegionalFailoverConfig::enabled_for_qualification());
    }

    // 1. Seed pre-kill rows 1..=6 and verify replication across all 3 regions.
    let mut expected_rows = BTreeMap::new();
    for id in 1..=6i64 {
        expected_rows.insert(id, format!("pre-{id}"));
    }
    let rt_seed = find_node(&nodes, "n1").runtime.clone();
    tokio::task::spawn_blocking(move || {
        for id in 1..=6i64 {
            exec_sql_with_retry(
                &rt_seed,
                &format!("INSERT INTO orders (id, label) VALUES ({id}, 'pre-{id}')"),
            );
        }
    })
    .await
    .expect("join pre-kill seed writes");

    let n1_ref = find_node(&nodes, "n1");
    let _ = wait_for_probe_lsn(n1_ref, find_node(&nodes, "n2"), "orders", 1, 1, 6).await;
    let _ = wait_for_probe_lsn(n1_ref, find_node(&nodes, "n3"), "orders", 1, 1, 6).await;

    // 2. Kill owner `n1`, promote a survivor (`n2` or `n3`) to epoch 2, and write outage rows.
    let n1_idx = nodes
        .iter()
        .position(|n| n.node_id == "n1")
        .expect("n1 present");
    let dead_n1 = nodes.remove(n1_idx);
    let n1_port = dead_n1.grpc_port;
    let n1_path = dead_n1.db_path.clone();
    dead_n1.kill_and_release().await;

    wait_for_cluster_ready(&nodes, 1).await;
    wait_until_peer_unreachable(&nodes, "n1", FAILOVER_UNREACHABLE_MS).await;

    let promoted_wire = trigger_and_wait_for_promotion(&nodes, "n1", "orders", 1, 2).await;
    let promoted_owner = promoted_wire.owner_id.clone();
    assert!(
        promoted_owner == "n2" || promoted_owner == "n3",
        "promoted successor must be n2 or n3, got {promoted_owner}"
    );
    assert_eq!(promoted_wire.ownership_epoch, 2);

    for id in 7..=12i64 {
        expected_rows.insert(id, format!("outage-{id}"));
    }
    let rt_outage = find_node(&nodes, &promoted_owner).runtime.clone();
    tokio::task::spawn_blocking(move || {
        for id in 7..=12i64 {
            exec_sql_with_retry(
                &rt_outage,
                &format!("INSERT INTO orders (id, label) VALUES ({id}, 'outage-{id}')"),
            );
        }
    })
    .await
    .expect("join outage writes");

    let rt_outage_check = find_node(&nodes, &promoted_owner).runtime.clone();
    let outage_observed =
        tokio::task::spawn_blocking(move || read_all_rows(&rt_outage_check, "orders"))
            .await
            .expect("join outage parity read");
    assert_eq!(outage_observed, expected_rows);

    // 3. Restart `n1` on its exact persistent disk & port and let mirror repair converge.
    let listener = bind_tcp_with_retry(n1_port).await;
    let restarted_n1 = boot_single_node(NodeBootParams {
        cluster_id: cluster_id.to_owned(),
        node_id: "n1".to_owned(),
        grpc_port: n1_port,
        listener,
        db_path: n1_path,
        peers,
        domains,
        replication_factor: 3,
        ranges_per_collection: 1,
        failover_unreachable_ms: FAILOVER_UNREACHABLE_MS,
        initial_voters: None,
    })
    .await;
    restarted_n1
        .coordinator
        .set_regional_failover_config(RegionalFailoverConfig::enabled_for_qualification());
    nodes.push(restarted_n1);

    wait_for_cluster_ready(&nodes, 2).await;

    let repair_deadline = Instant::now() + Duration::from_secs(20);
    while Instant::now() < repair_deadline {
        sync_all_nodes(&nodes);
        let leader_coord = Arc::clone(&find_leader(&nodes).coordinator);
        leader_coord.reconcile_cluster_health().await;
        drop(leader_coord);
        sync_all_nodes(&nodes);

        let wire = range_wire(&find_leader(&nodes).coordinator, "orders", 1);
        let n1_node = find_node(&nodes, "n1");
        let n1_is_mirror = wire.hot_mirror_replicas.iter().any(|id| id == "n1");
        let n1_complete = n1_node.coordinator.readiness_snapshot().data_complete;
        let n1_rows = read_local_physical_rows(&n1_node.runtime, "orders");
        if n1_is_mirror && n1_complete && n1_rows == expected_rows {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    wait_for_data_ready(&nodes).await;

    // Assert returning `n1` caught up to 100% physical parity (all pre-kill + outage rows).
    let n1_repaired_rows = read_local_physical_rows(&find_node(&nodes, "n1").runtime, "orders");
    assert_eq!(
        n1_repaired_rows, expected_rows,
        "returning node n1 must catch up to 100% parity with all pre-kill + outage rows"
    );

    let owner_probe = probe_cursor(
        find_leader(&nodes),
        find_node(&nodes, &promoted_owner),
        "orders",
        1,
        2,
    )
    .await;
    let n1_probe = probe_cursor(find_leader(&nodes), find_node(&nodes, "n1"), "orders", 1, 2).await;
    assert!(
        n1_probe.ok && n1_probe.gap_free && n1_probe.epoch == 2,
        "rejoined n1 cursor must adopt epoch 2 and be gap-free: {n1_probe:?}"
    );
    assert!(
        n1_probe.durable_lsn >= owner_probe.durable_lsn,
        "rejoined n1 durable_lsn ({}) must match promoted owner `{promoted_owner}` ({})",
        n1_probe.durable_lsn,
        owner_probe.durable_lsn
    );

    // 4. Exercise multiple reconciliation cycles past the stability window and assert NO
    //    automatic failback back to `n1` occurs under regional policy.
    let settle_rounds = 4usize;
    let round_sleep = Duration::from_millis((FAILOVER_UNREACHABLE_MS / 2).max(200));
    for _ in 0..settle_rounds {
        tokio::time::sleep(round_sleep).await;
        let leader_coord = Arc::clone(&find_leader(&nodes).coordinator);
        leader_coord.reconcile_cluster_health().await;
        drop(leader_coord);
        sync_all_nodes(&nodes);
    }

    for node in &nodes {
        let wire = range_wire(&node.coordinator, "orders", 1);
        assert_eq!(
            wire.owner_id, promoted_owner,
            "node `{}` must keep ownership pinned on promoted successor `{promoted_owner}` \
             without auto-failback to returning `n1`: {wire:?}",
            node.node_id
        );
        assert_eq!(
            wire.ownership_epoch, 2,
            "epoch on `{}` must stay at 2 (no failback epoch bump)",
            node.node_id
        );
        assert!(
            wire.hot_mirror_replicas.iter().any(|id| id == "n1"),
            "returning `n1` must remain a hot mirror on `{}`: {wire:?}",
            node.node_id
        );
    }

    // 5. Post-rejoin writes continue smoothly on the promoted successor and replicate to `n1`.
    for id in 13..=14i64 {
        expected_rows.insert(id, format!("rejoined-{id}"));
    }
    let rt_post = find_node(&nodes, &promoted_owner).runtime.clone();
    tokio::task::spawn_blocking(move || {
        for id in 13..=14i64 {
            exec_sql_with_retry(
                &rt_post,
                &format!("INSERT INTO orders (id, label) VALUES ({id}, 'rejoined-{id}')"),
            );
        }
    })
    .await
    .expect("join post-rejoin writes");

    let final_deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < final_deadline {
        if read_local_physical_rows(&find_node(&nodes, "n1").runtime, "orders") == expected_rows {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(
        read_local_physical_rows(&find_node(&nodes, "n1").runtime, "orders"),
        expected_rows,
        "rejoined mirror n1 must replicate post-rejoin writes"
    );
    assert_eq!(
        range_wire(&find_leader(&nodes).coordinator, "orders", 1).owner_id,
        promoted_owner,
        "ownership must remain pinned on `{promoted_owner}` after post-rejoin writes"
    );

    for node in nodes {
        node.kill_and_release().await;
    }
}
