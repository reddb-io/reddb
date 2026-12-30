//! Wave 2 — Step 2 PR 3 end-to-end crash/kill verification:
//! 1. Learner catch-up gating (`LearnerNotCaughtUp`), single-step voter add/remove
//!    (`+1` / `-1`), HTTP `/cluster/voters*` + `/v1/{ops,admin}/cluster/voters*`
//!    contracts (200 & 409), and full cluster restart restoring persisted voter
//!    membership from `FileControlPlaneLog`.
//! 2. Raft Joint Consensus leader kill between Phase 1 (`C_old,new`) and Phase 2
//!    (`C_new`): surviving leader auto-finalizes `C_old,new -> C_new`, and killing
//!    the replaced voter proves `(n1, n2, n4)` retains control-plane quorum and
//!    data writes.
//! 3. Leader self-replacement via Joint Consensus (`(n1, n2, n3) -> (n2, n3, n4)`):
//!    current leader `n1` commits `C_new`, steps down cleanly, and `(n2, n3, n4)`
//!    elects a new leader that continues commits & quorum writes.
//! 4. Concurrent reconfiguration rejection (`ConcurrentReconfigInFlight`) during
//!    `JointPendingCommit` and `JointCommitted`, plus live `WitnessGrpcServer`
//!    participating in quorum without ever winning leader election (and ADR 0089
//!    regional survival assessment via `GET /cluster/voters`).
//! 5. Full 3-zone RF=3 regional member replacement drill (`join -> replace voter ->
//!    drain -> remove -> kill & restart all surviving nodes`) verifying stable
//!    durable identity tags, RF=3 across `{z1, z2, z3}`, 100% key+value parity,
//!    and continued quorum writes.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use reddb_file::DurableControlPlaneKind;
use reddb_grpc_proto::supervisor::{
    SupervisorControlPlaneEntry, SupervisorControlPlaneProposal, SupervisorHeartbeatRequest,
    SupervisorVoteRequest,
};
use reddb_server::api::RedDBOptions;
use reddb_server::auth::{AuthConfig, AuthStore};
use reddb_server::cluster::failure_domain::{FailureDomainMap, SpreadLevel};
use reddb_server::cluster::live_coordinator::node_id_from_identity;
use reddb_server::cluster::voter_reconfig::{
    VoterConfig, VoterMember, VoterReconfigPhase, VoterReconfigPolicy,
};
use reddb_server::cluster::{ClusterConfig, ClusterPeerInfo, CollectionId, LiveClusterCoordinator};
use reddb_server::grpc::{GrpcServerOptions, RedDBGrpcServer, WitnessGrpcServer};
use reddb_server::replication::election::ElectionOutcome;
use reddb_server::replication::supervisor::{
    SupervisorConfig, SupervisorMode, SupervisorNode, SupervisorPeer, VoterReconfigLogEntry,
};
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

async fn http_request_once(
    runtime: RedDBRuntime,
    method: &str,
    path: &str,
    body: &str,
) -> (u16, String) {
    let method = method.to_owned();
    let path = path.to_owned();
    let body = body.to_owned();
    tokio::task::spawn_blocking(move || {
        let (listener, _) = bind_free_tcp();
        let addr = listener.local_addr().expect("http addr");
        let server = RedDBServer::new(runtime);
        let handle = std::thread::spawn(move || {
            let _ = server.serve_one_on(listener);
        });
        let reply = http_request(addr, &method, &path, &body);
        let _ = handle.join();
        reply
    })
    .await
    .expect("join http_request_once")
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
        || msg.contains("waiting for cluster admission")
}

fn exec_sql_with_retry(runtime: &RedDBRuntime, sql: &str) {
    for attempt in 0..40usize {
        match exec_sql(runtime, sql) {
            Ok(_) => return,
            Err(err) if attempt < 39 && is_retryable_live_write_err(&err) => {
                std::thread::sleep(Duration::from_millis(50));
            }
            Err(err) => panic!("SQL `{sql}` failed: {err}"),
        }
    }
}

async fn wait_for_data_ready(nodes: &[LiveClusterNode]) {
    let deadline = Instant::now() + Duration::from_secs(12);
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
}

fn id_set(ids: &[&str]) -> BTreeSet<String> {
    ids.iter().map(|s| (*s).to_owned()).collect()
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
    spread_key: Option<SpreadLevel>,
    replication_factor: usize,
    ranges_per_collection: usize,
    commit_policy: CommitPolicy,
    failover_unreachable_ms: u64,
    lease_window_ms: u64,
    lease_safety_margin_ms: u64,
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
    if let Some((voters, addrs)) = params.initial_voters {
        let _ = supervisor.ensure_voter_machine_initialized(
            voters,
            VoterReconfigPolicy::default(),
            addrs,
        );
    }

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
    let node_handle = node_rt.handle().clone();
    let witness_server = WitnessGrpcServer::new(
        Arc::clone(&supervisor),
        GrpcServerOptions {
            bind_addr: format!("127.0.0.1:{grpc_port}"),
            tls: None,
        },
    );
    let grpc_task = node_handle.spawn(async move {
        let _ = witness_server.serve_on(listener).await;
    });

    LiveWitnessNode {
        state_dir,
        supervisor,
        grpc_task: Some(grpc_task),
        node_rt: Some(node_rt),
    }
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

async fn wait_for_learner_caught_up(leader: &LiveClusterNode, learner_id: &str) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        let commit_idx = leader.supervisor.control_plane_commit_index();
        if leader
            .supervisor
            .peer_control_match_index(learner_id)
            .is_some_and(|matched| matched >= commit_idx)
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!(
        "learner {learner_id} failed to catch up to commit_index {}",
        leader.supervisor.control_plane_commit_index()
    );
}

async fn wait_for_voter_set(
    nodes: &[LiveClusterNode],
    expected_voters: &BTreeSet<String>,
    expected_phase: VoterReconfigPhase,
) {
    let deadline = Instant::now() + Duration::from_secs(15);
    while Instant::now() < deadline {
        let converged = nodes.iter().all(|n| {
            n.coordinator.sync_from_supervisor_log();
            n.supervisor.sync_voter_config_from_log();
            n.supervisor.voter_reconfig_snapshot().is_some_and(|snap| {
                snap.phase == expected_phase
                    && &snap.active_config.active_voter_ids() == expected_voters
            })
        });
        if converged {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let observed: Vec<(String, Option<(VoterReconfigPhase, BTreeSet<String>)>)> = nodes
        .iter()
        .map(|n| {
            (
                n.node_id.clone(),
                n.supervisor
                    .voter_reconfig_snapshot()
                    .map(|s| (s.phase, s.active_config.active_voter_ids())),
            )
        })
        .collect();
    panic!(
        "nodes did not converge to phase={expected_phase:?} voters={expected_voters:?}; \
         observed={observed:?}"
    );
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
            initial_voters: None,
        })
        .await;
        nodes.push(node);
    }

    let expected_remote = u32::try_from(node_specs.len().saturating_sub(1)).expect("peer count");
    wait_for_cluster_ready(&nodes, expected_remote).await;
    (nodes, peers, domains)
}

#[allow(clippy::too_many_arguments)]
async fn boot_and_join_non_voting_learner(
    dir: &Path,
    cluster_id: &str,
    node_id: &str,
    fd_spec: &str,
    existing_nodes: &mut Vec<LiveClusterNode>,
    seed_peers: &[ClusterPeerInfo],
    domains: &mut BTreeMap<String, FailureDomainMap>,
    spread_key: Option<SpreadLevel>,
    rf: usize,
    ranges_per_collection: usize,
    failover_unreachable_ms: u64,
) -> (ClusterPeerInfo, u16) {
    let fd = FailureDomainMap::parse_member_spec(fd_spec).expect("valid learner spec");
    let (listener, port) = bind_free_tcp();
    let grpc_addr = format!("http://127.0.0.1:{port}");
    let peer =
        ClusterPeerInfo::data(node_id, grpc_addr, "", "").with_failure_domains(fd.as_map().clone());
    domains.insert(node_id.to_owned(), fd);

    let initial_voters = voters_from_peers(seed_peers, domains);
    let learner_node = boot_single_node(NodeBootParams {
        cluster_id: cluster_id.to_owned(),
        node_id: node_id.to_owned(),
        grpc_port: port,
        listener,
        db_path: dir.join(node_id).join("data.rdb"),
        peers: seed_peers.to_vec(),
        domains: domains.clone(),
        spread_key,
        replication_factor: rf,
        ranges_per_collection,
        commit_policy: CommitPolicy::Quorum,
        failover_unreachable_ms,
        lease_window_ms: 2_500,
        lease_safety_margin_ms: 2_200,
        initial_voters: Some(initial_voters),
    })
    .await;
    assert!(
        !learner_node.supervisor.is_voter(node_id),
        "newly booted learner {node_id} must start non-voting before promotion"
    );

    let leader = find_leader(existing_nodes);
    leader
        .coordinator
        .join_member(peer.clone())
        .await
        .expect("join learner member");
    existing_nodes.push(learner_node);

    let leader_ref = find_leader(existing_nodes);
    wait_for_learner_caught_up(leader_ref, node_id).await;
    let sync_deadline = Instant::now() + Duration::from_secs(8);
    while Instant::now() < sync_deadline {
        if existing_nodes.iter().all(|n| {
            n.coordinator.sync_from_supervisor_log();
            n.coordinator.peer_info(node_id).is_some()
        }) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    (peer, port)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn step2_voter_learner_catchup_gate_and_single_step_reconfig_survives_restart() {
    let dir = tempfile::tempdir().expect("tempdir");
    let specs = [
        ("node-1", "region=us-east,zone=z1,host=h1,disk=d1"),
        ("node-2", "region=eu-west,zone=z2,host=h2,disk=d2"),
        ("node-3", "region=ap-south,zone=z3,host=h3,disk=d3"),
    ];
    let (mut nodes, initial_peers, mut domains) = boot_zoned_cluster(
        dir.path(),
        "step2-voter-single-step",
        &specs,
        Some(SpreadLevel::Zone),
        3,
        3,
        15_000,
    )
    .await;

    let rt0 = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || {
        exec_sql(&rt0, "CREATE TABLE items (id INT PRIMARY KEY, label TEXT)")
            .expect("create items");
        for id in 1..=9i64 {
            exec_sql(
                &rt0,
                &format!("INSERT INTO items (id, label) VALUES ({id}, 'seed-{id}')"),
            )
            .expect("seed item");
        }
    })
    .await
    .expect("join seed writes");

    // Join node-4 as a non-voting learner, then kill it so it falls behind on FileControlPlaneLog.
    let (_peer4, port4) = boot_and_join_non_voting_learner(
        dir.path(),
        "step2-voter-single-step",
        "node-4",
        "region=ap-south,zone=z3,host=h4,disk=d4",
        &mut nodes,
        &initial_peers,
        &mut domains,
        Some(SpreadLevel::Zone),
        3,
        3,
        15_000,
    )
    .await;

    let node4_idx = nodes
        .iter()
        .position(|n| n.node_id == "node-4")
        .expect("node-4 present");
    let dead_node4 = nodes.remove(node4_idx);
    let node4_path = dead_node4.db_path.clone();
    dead_node4.kill_and_release().await;

    // Wait until leader observes node-4 unreachable (clears peer_control_match_index).
    let lag_deadline = Instant::now() + Duration::from_secs(6);
    while Instant::now() < lag_deadline {
        if find_leader(&nodes)
            .supervisor
            .peer_control_match_index("node-4")
            .is_none()
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    // 1. Lagging learner promotion MUST fail closed with LearnerNotCaughtUp (both API & HTTP 409).
    let leader_coord = Arc::clone(&find_leader(&nodes).coordinator);
    let err_lag = leader_coord
        .add_voter("node-4")
        .await
        .expect_err("lagging learner must be rejected with LearnerNotCaughtUp");
    assert!(
        err_lag.to_string().contains("LearnerNotCaughtUp"),
        "expected LearnerNotCaughtUp, got: {err_lag}"
    );
    drop(leader_coord);

    let (st_lag, body_lag) = http_request_once(
        find_leader(&nodes).runtime.clone(),
        "POST",
        "/cluster/voters/add",
        r#"{"node_id":"node-4"}"#,
    )
    .await;
    assert_eq!(st_lag, 409, "lagging add_voter must return 409: {body_lag}");
    assert!(
        body_lag.contains("LearnerNotCaughtUp"),
        "HTTP 409 body must name LearnerNotCaughtUp: {body_lag}"
    );

    // 2. Restart node-4 and wait for it to catch up on FileControlPlaneLog.
    let listener4 = bind_tcp_with_retry(port4).await;
    let restarted_node4 = boot_single_node(NodeBootParams {
        cluster_id: "step2-voter-single-step".to_owned(),
        node_id: "node-4".to_owned(),
        grpc_port: port4,
        listener: listener4,
        db_path: node4_path,
        peers: initial_peers.clone(),
        domains: domains.clone(),
        spread_key: Some(SpreadLevel::Zone),
        replication_factor: 3,
        ranges_per_collection: 3,
        commit_policy: CommitPolicy::Quorum,
        failover_unreachable_ms: 15_000,
        lease_window_ms: 2_500,
        lease_safety_margin_ms: 2_200,
        initial_voters: Some(voters_from_peers(&initial_peers, &domains)),
    })
    .await;
    nodes.push(restarted_node4);
    wait_for_learner_caught_up(find_leader(&nodes), "node-4").await;

    // Strict odd-voter policy rejects 3 -> 4 even voter count with HTTP 409.
    let (st_even, body_even) = http_request_once(
        find_leader(&nodes).runtime.clone(),
        "POST",
        "/v1/admin/cluster/voters/add",
        r#"{"node_id":"node-4","require_odd_voters":true}"#,
    )
    .await;
    assert_eq!(
        st_even, 409,
        "even voter policy must return 409: {body_even}"
    );
    assert!(
        body_even.contains("EvenVoterCount"),
        "expected EvenVoterCount: {body_even}"
    );

    // 3. Single-step add (+1 -> 4 voters) then remove (-1 -> 3 voters) via HTTP routes.
    let (st_add, body_add) = http_request_once(
        find_leader(&nodes).runtime.clone(),
        "POST",
        "/cluster/voters/add",
        r#"{"node_id":"node-4"}"#,
    )
    .await;
    let (st_rm, body_rm) = http_request_once(
        find_leader(&nodes).runtime.clone(),
        "POST",
        "/v1/admin/cluster/voters/remove",
        r#"{"node_id":"node-3"}"#,
    )
    .await;
    let (st_get, body_get) = http_request_once(
        find_leader(&nodes).runtime.clone(),
        "GET",
        "/cluster/voters",
        "",
    )
    .await;
    let (st_v1_get, _) = http_request_once(
        find_leader(&nodes).runtime.clone(),
        "GET",
        "/v1/ops/cluster/voters",
        "",
    )
    .await;

    assert_eq!(st_add, 200, "add_voter failed: {body_add}");
    assert_eq!(st_rm, 200, "remove_voter failed: {body_rm}");
    assert_eq!(st_get, 200, "GET /cluster/voters failed: {body_get}");
    assert_eq!(st_v1_get, 200, "GET /v1/ops/cluster/voters failed");

    let expected_voters = id_set(&["node-1", "node-2", "node-4"]);
    wait_for_voter_set(&nodes, &expected_voters, VoterReconfigPhase::Stable).await;

    let status_json: serde_json::Value =
        serde_json::from_str(&body_get).expect("parse voter status json");
    assert_eq!(status_json["phase"].as_str(), Some("Stable"));
    assert_eq!(
        status_json["regional_survival"]["can_survive_any_single_region_loss"].as_bool(),
        Some(true),
        "3-region data voters must survive any single-region loss: {status_json}"
    );

    // 4. Full cluster restart of all nodes from disk -> persisted voter set restores cleanly!
    let mut saved = Vec::new();
    for node in nodes {
        let info = (node.node_id.clone(), node.grpc_port, node.db_path.clone());
        node.kill_and_release().await;
        saved.push(info);
    }

    let mut restarted = Vec::with_capacity(saved.len());
    for (node_id, port, db_path) in saved {
        let listener = bind_tcp_with_retry(port).await;
        let node = boot_single_node(NodeBootParams {
            cluster_id: "step2-voter-single-step".to_owned(),
            node_id,
            grpc_port: port,
            listener,
            db_path,
            peers: initial_peers.clone(),
            domains: domains.clone(),
            spread_key: Some(SpreadLevel::Zone),
            replication_factor: 3,
            ranges_per_collection: 3,
            commit_policy: CommitPolicy::Quorum,
            failover_unreachable_ms: 15_000,
            lease_window_ms: 2_500,
            lease_safety_margin_ms: 2_200,
            initial_voters: None,
        })
        .await;
        restarted.push(node);
    }
    wait_for_voter_set(&restarted, &expected_voters, VoterReconfigPhase::Stable).await;
    for node in &restarted {
        assert!(
            !node.supervisor.is_voter("node-3"),
            "{} must keep node-3 demoted after full restart",
            node.node_id
        );
        assert!(
            node.supervisor.is_electable_voter("node-4"),
            "{} must keep node-4 as an electable voter after full restart",
            node.node_id
        );
    }

    let elect_deadline = Instant::now() + Duration::from_secs(12);
    while Instant::now() < elect_deadline {
        if restarted
            .iter()
            .any(|n| n.supervisor.is_control_leader() && n.supervisor.has_valid_cluster_lease())
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        restarted.iter().any(|n| n.supervisor.is_control_leader()),
        "restarted cluster must elect a control leader from persisted voters"
    );

    for node in restarted {
        node.kill_and_release().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn step2_voter_joint_consensus_leader_kill_between_phase1_and_phase2_auto_finalizes() {
    let dir = tempfile::tempdir().expect("tempdir");
    let specs = [
        ("node-1", "region=us-east,zone=z1,host=h1,disk=d1"),
        ("node-2", "region=eu-west,zone=z2,host=h2,disk=d2"),
        ("node-3", "region=ap-south,zone=z3,host=h3,disk=d3"),
    ];
    let (mut nodes, initial_peers, mut domains) = boot_zoned_cluster(
        dir.path(),
        "step2-voter-joint-kill",
        &specs,
        Some(SpreadLevel::Zone),
        3,
        3,
        1_200,
    )
    .await;

    let rt0 = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || {
        exec_sql(&rt0, "CREATE TABLE orders (id INT PRIMARY KEY, label TEXT)")
            .expect("create orders");
        for id in 1..=9i64 {
            exec_sql(
                &rt0,
                &format!("INSERT INTO orders (id, label) VALUES ({id}, 'pre-{id}')"),
            )
            .expect("seed order");
        }
    })
    .await
    .expect("join seed writes");

    let (_peer4, _port4) = boot_and_join_non_voting_learner(
        dir.path(),
        "step2-voter-joint-kill",
        "node-4",
        "region=ap-south,zone=z3,host=h4,disk=d4",
        &mut nodes,
        &initial_peers,
        &mut domains,
        Some(SpreadLevel::Zone),
        3,
        3,
        1_200,
    )
    .await;

    // Replace (node-1, node-2, node-3) -> (node-1, node-2, node-4).
    let leader_idx = nodes
        .iter()
        .position(|n| n.supervisor.is_control_leader())
        .expect("active leader");
    let leader_id = nodes[leader_idx].node_id.clone();
    let replaced_id = if leader_id == "node-3" {
        "node-2".to_owned()
    } else {
        "node-3".to_owned()
    };
    let mut target_voters: BTreeSet<String> = ["node-1", "node-2", "node-3"]
        .into_iter()
        .filter(|id| *id != replaced_id.as_str())
        .map(str::to_owned)
        .collect();
    target_voters.insert("node-4".to_owned());

    // 1. Commit Phase 1 (C_old,new) ONLY on the current leader, pausing before Phase 2.
    let phase1 = nodes[leader_idx]
        .coordinator
        .replace_voters_joint_phase1(target_voters.clone())
        .await
        .expect("Phase 1 joint consensus commit");
    assert_eq!(phase1.phase, VoterReconfigPhase::JointCommitted);
    assert!(
        matches!(phase1.active_config, VoterConfig::Joint { .. }),
        "Phase 1 must leave active_config in VoterConfig::Joint"
    );

    let joint_union = id_set(&["node-1", "node-2", "node-3", "node-4"]);
    wait_for_voter_set(&nodes, &joint_union, VoterReconfigPhase::JointCommitted).await;

    // 2. Kill the leader immediately after Phase 1 commits and before Phase 2!
    let killed_leader = nodes.remove(leader_idx);
    let killed_port = killed_leader.grpc_port;
    let killed_path = killed_leader.db_path.clone();
    killed_leader.kill_and_release().await;

    // 3. Surviving nodes MUST elect a leader under Joint Consensus and auto-finalize
    //    `C_old,new -> C_new` without manual intervention!
    let finalize_deadline = Instant::now() + Duration::from_secs(15);
    while Instant::now() < finalize_deadline {
        let finalized_on_survivors = nodes
            .iter()
            .filter(|n| target_voters.contains(&n.node_id))
            .all(|n| {
                n.coordinator.sync_from_supervisor_log();
                n.supervisor.sync_voter_config_from_log();
                n.supervisor.voter_reconfig_snapshot().is_some_and(|snap| {
                    snap.phase == VoterReconfigPhase::Stable
                        && snap.active_config.active_voter_ids() == target_voters
                })
            });
        let has_new_leader = nodes.iter().any(|n| {
            target_voters.contains(&n.node_id)
                && n.supervisor.is_control_leader()
                && n.supervisor.has_valid_cluster_lease()
        });
        if finalized_on_survivors && has_new_leader {
            break;
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
    }

    for n in nodes.iter().filter(|n| target_voters.contains(&n.node_id)) {
        let snap = n
            .supervisor
            .voter_reconfig_snapshot()
            .expect("auto-finalized snapshot");
        assert_eq!(
            snap.phase,
            VoterReconfigPhase::Stable,
            "{} must auto-finalize JointCommitted -> Stable",
            n.node_id
        );
        assert_eq!(
            snap.active_config.active_voter_ids(),
            target_voters,
            "{} must converge to C_new={target_voters:?}",
            n.node_id
        );
    }

    // 4. Kill the replaced old voter (`replaced_id`). Even while the killed Phase-1 leader
    //    is still down, the remaining 2 of 3 C_new voters hold control-plane quorum!
    let old_idx = nodes
        .iter()
        .position(|n| n.node_id == replaced_id)
        .expect("replaced voter present");
    let dead_old = nodes.remove(old_idx);
    dead_old.kill_and_release().await;

    let cp_reply = find_leader(&nodes)
        .supervisor
        .propose_to_leader(
            DurableControlPlaneKind::LeaderConfiguration,
            b"post-auto-finalize-quorum-check".to_vec(),
        )
        .await
        .expect("propose control-plane entry on surviving C_new quorum");
    assert!(
        cp_reply.committed,
        "2-of-3 surviving C_new voters must keep quorum after killing {replaced_id}: {cp_reply:?}"
    );

    // 5. Restart the killed Phase-1 leader (leaving `replaced_id` permanently killed)
    //    and confirm the full C_new cluster serves quorum data writes cleanly!
    let listener_reborn = bind_tcp_with_retry(killed_port).await;
    let reborn_leader = boot_single_node(NodeBootParams {
        cluster_id: "step2-voter-joint-kill".to_owned(),
        node_id: leader_id,
        grpc_port: killed_port,
        listener: listener_reborn,
        db_path: killed_path,
        peers: initial_peers,
        domains,
        spread_key: Some(SpreadLevel::Zone),
        replication_factor: 3,
        ranges_per_collection: 3,
        commit_policy: CommitPolicy::Quorum,
        failover_unreachable_ms: 1_200,
        lease_window_ms: 2_500,
        lease_safety_margin_ms: 2_200,
        initial_voters: None,
    })
    .await;
    nodes.push(reborn_leader);
    wait_for_voter_set(&nodes, &target_voters, VoterReconfigPhase::Stable).await;
    wait_for_cluster_ready(&nodes, 2).await;

    // Wait for automatic hot-mirror failover to evacuate ownership off killed `replaced_id`
    // and for the restarted node's mirrors to finish reconciling.
    let coll_orders = CollectionId::new("orders").expect("orders coll");
    let fo_deadline = Instant::now() + Duration::from_secs(12);
    while Instant::now() < fo_deadline {
        let leader = find_leader(&nodes);
        leader.coordinator.sync_from_supervisor_log();
        let snap = leader.coordinator.catalog_snapshot();
        let old_still_owns = snap
            .ranges_for(&coll_orders)
            .any(|r| node_id_from_identity(r.owner()) == replaced_id);
        if !old_still_owns {
            break;
        }
        tokio::time::sleep(Duration::from_millis(40)).await;
    }
    wait_for_data_ready(&nodes).await;

    let rt_write = find_leader(&nodes).runtime.clone();
    tokio::task::spawn_blocking(move || {
        for id in 10..=15i64 {
            exec_sql_with_retry(
                &rt_write,
                &format!("INSERT INTO orders (id, label) VALUES ({id}, 'post-{id}')"),
            );
        }
    })
    .await
    .expect("join post-finalize writes");

    let rt_read = find_leader(&nodes).runtime.clone();
    let rows = tokio::task::spawn_blocking(move || read_all_rows(&rt_read, "orders"))
        .await
        .expect("join read");
    assert_eq!(
        rows.len(),
        15,
        "all 15 rows must be readable after recovery"
    );

    for node in nodes {
        node.kill_and_release().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn step2_voter_leader_self_replacement_steps_down_cleanly() {
    let dir = tempfile::tempdir().expect("tempdir");
    let specs = [
        ("node-1", "region=us-east,zone=z1,host=h1,disk=d1"),
        ("node-2", "region=eu-west,zone=z2,host=h2,disk=d2"),
        ("node-3", "region=ap-south,zone=z3,host=h3,disk=d3"),
    ];
    let (mut nodes, initial_peers, mut domains) = boot_zoned_cluster(
        dir.path(),
        "step2-voter-self-replace",
        &specs,
        Some(SpreadLevel::Zone),
        3,
        3,
        60_000,
    )
    .await;

    let rt0 = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || {
        exec_sql(
            &rt0,
            "CREATE TABLE accounts (id INT PRIMARY KEY, label TEXT)",
        )
        .expect("create accounts");
        for id in 1..=9i64 {
            exec_sql(
                &rt0,
                &format!("INSERT INTO accounts (id, label) VALUES ({id}, 'pre-{id}')"),
            )
            .expect("seed account");
        }
    })
    .await
    .expect("join seed");

    let (_peer4, _port4) = boot_and_join_non_voting_learner(
        dir.path(),
        "step2-voter-self-replace",
        "node-4",
        "region=us-east,zone=z1,host=h4,disk=d4",
        &mut nodes,
        &initial_peers,
        &mut domains,
        Some(SpreadLevel::Zone),
        3,
        3,
        60_000,
    )
    .await;

    // Identify the current Supervisor leader (node-1) and replace it with node-4 via Joint.
    let old_leader_id = find_leader(&nodes).node_id.clone();
    let new_voters: BTreeSet<String> = ["node-1", "node-2", "node-3"]
        .into_iter()
        .filter(|id| *id != old_leader_id.as_str())
        .map(str::to_owned)
        .chain(std::iter::once("node-4".to_owned()))
        .collect();

    let report = find_leader(&nodes)
        .coordinator
        .replace_voters_joint(new_voters.clone())
        .await
        .expect("leader self-replacement via Joint Consensus must succeed");
    assert_eq!(report.phase, VoterReconfigPhase::Stable);
    assert_eq!(report.active_config.active_voter_ids(), new_voters);

    // 1. Old leader MUST step down cleanly and lose voter eligibility.
    let old_leader = nodes
        .iter()
        .find(|n| n.node_id == old_leader_id)
        .expect("old leader node");
    assert!(
        !old_leader.supervisor.is_control_leader(),
        "replaced leader {old_leader_id} must step down immediately after committing C_new"
    );
    assert!(
        !old_leader.supervisor.is_voter(&old_leader_id),
        "replaced leader {old_leader_id} must no longer be a voter"
    );

    // 2. Surviving C_new voters (node-2, node-3, node-4) MUST elect a new leader.
    let elect_deadline = Instant::now() + Duration::from_secs(15);
    let mut new_leader_id = None;
    while Instant::now() < elect_deadline {
        if let Some(leader) = nodes.iter().find(|n| {
            new_voters.contains(&n.node_id)
                && n.supervisor.is_control_leader()
                && n.supervisor.has_valid_cluster_lease()
        }) {
            new_leader_id = Some(leader.node_id.clone());
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let elected_id = new_leader_id.expect("C_new voters must elect a new Supervisor leader");
    assert_ne!(elected_id, old_leader_id);
    assert!(new_voters.contains(&elected_id));

    wait_for_voter_set(&nodes, &new_voters, VoterReconfigPhase::Stable).await;

    // 3. New leader continues control-plane commits & quorum data writes cleanly.
    let rt_new = find_leader(&nodes).runtime.clone();
    tokio::task::spawn_blocking(move || {
        exec_sql(
            &rt_new,
            "CREATE TABLE post_stepdown (id INT PRIMARY KEY, label TEXT)",
        )
        .expect("create table under new leader");
        for id in 10..=15i64 {
            exec_sql(
                &rt_new,
                &format!("INSERT INTO accounts (id, label) VALUES ({id}, 'post-{id}')"),
            )
            .expect("write accounts under new leader");
            exec_sql(
                &rt_new,
                &format!("INSERT INTO post_stepdown (id, label) VALUES ({id}, 'new-{id}')"),
            )
            .expect("write post_stepdown under new leader");
        }
    })
    .await
    .expect("join post-stepdown writes");

    let rt_read = find_leader(&nodes).runtime.clone();
    let (acc_rows, post_rows) = tokio::task::spawn_blocking(move || {
        (
            read_all_rows(&rt_read, "accounts"),
            read_all_rows(&rt_read, "post_stepdown"),
        )
    })
    .await
    .expect("join reads");
    assert_eq!(acc_rows.len(), 15);
    assert_eq!(post_rows.len(), 6);

    for node in nodes {
        node.kill_and_release().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn step2_voter_concurrent_reconfig_and_witness_leader_refusal() {
    let dir = tempfile::tempdir().expect("tempdir");

    // 1. Deterministic `JointPendingCommit` concurrent reconfig rejection proof:
    //    when an uncommitted Joint config is in flight, a concurrent MembershipChange
    //    proposal MUST be rejected fail-closed with `ConcurrentReconfigInFlight`.
    {
        let pending_rt = RedDBRuntime::with_options(RedDBOptions::persistent(
            dir.path().join("pending-leader.rdb"),
        ))
        .expect("pending runtime");
        let pending_cfg = SupervisorConfig::from_failover_profile(
            "n1",
            "http://127.0.0.1:59101",
            vec![
                SupervisorPeer::data("n1", "http://127.0.0.1:59101"),
                SupervisorPeer::data("n2", "http://127.0.0.1:59102"),
                SupervisorPeer::data("n3", "http://127.0.0.1:59103"),
            ],
            FailoverProfile::AGGRESSIVE,
        )
        .with_mode(SupervisorMode::ShardedCluster);
        let pending_sup = SupervisorNode::new_data(pending_rt, pending_cfg);
        assert!(pending_sup.is_control_leader());

        let old_voters: BTreeMap<String, VoterMember> = [
            ("n1", VoterMember::data_voter("n1", "r1")),
            ("n2", VoterMember::data_voter("n2", "r2")),
            ("n3", VoterMember::data_voter("n3", "r3")),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_owned(), v))
        .collect();
        let new_voters: BTreeMap<String, VoterMember> = [
            ("n1", VoterMember::data_voter("n1", "r1")),
            ("n2", VoterMember::data_voter("n2", "r2")),
            ("n4", VoterMember::data_voter("n4", "r3")),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_owned(), v))
        .collect();
        let joint_entry = VoterReconfigLogEntry {
            config: VoterConfig::Joint {
                old_voters: old_voters.clone(),
                new_voters,
            },
            phase: VoterReconfigPhase::JointPendingCommit,
            policy: VoterReconfigPolicy::default(),
            peer_addrs: BTreeMap::new(),
        };
        let joint_payload = serde_json::to_vec(&joint_entry).expect("serialize joint");
        // Seed uncommitted index 1 (commit_index = 0) into FileControlPlaneLog and hydrate.
        let hb = pending_sup.handle_heartbeat(SupervisorHeartbeatRequest {
            leader_id: "n1".into(),
            leader_addr: "http://127.0.0.1:59101".into(),
            term: 1,
            control_plane_commit_index: 0,
            control_plane_entries: vec![SupervisorControlPlaneEntry {
                index: 1,
                term: 1,
                kind: u32::from(DurableControlPlaneKind::MembershipChange.as_u8()),
                payload: joint_payload,
            }],
            ..Default::default()
        });
        assert!(hb.accepted);
        let snap = pending_sup
            .voter_reconfig_snapshot()
            .expect("pending snapshot");
        assert_eq!(snap.phase, VoterReconfigPhase::JointPendingCommit);
        assert!(snap.committed_index < snap.config_index);

        let concurrent_rm = VoterReconfigLogEntry {
            config: VoterConfig::Single(
                old_voters
                    .into_iter()
                    .filter(|(id, _)| id != "n3")
                    .collect(),
            ),
            phase: VoterReconfigPhase::Stable,
            policy: VoterReconfigPolicy::default(),
            peer_addrs: BTreeMap::new(),
        };
        let reply = pending_sup
            .handle_propose_control_plane_entry(SupervisorControlPlaneProposal {
                kind: u32::from(DurableControlPlaneKind::MembershipChange.as_u8()),
                payload: serde_json::to_vec(&concurrent_rm).expect("serialize concurrent"),
            })
            .await;
        assert!(!reply.committed);
        assert!(
            reply.error.contains("ConcurrentReconfigInFlight")
                && reply.error.contains("JointPendingCommit"),
            "concurrent reconfig during JointPendingCommit must fail with \
             ConcurrentReconfigInFlight: {}",
            reply.error
        );
    }

    // 2. Live 2-data + 1-witness cluster: verify witness participates in quorum,
    //    never wins election, concurrent reconfig returns HTTP 409 during JointCommitted,
    //    and GET /cluster/voters reports ADR 0089 regional survival halt on data-region loss.
    let (l1, p1) = bind_free_tcp();
    let (l2, p2) = bind_free_tcp();
    let (lw, pw) = bind_free_tcp();

    let fd1 =
        FailureDomainMap::parse_member_spec("region=us-east,zone=z1,host=h1,disk=d1").expect("fd1");
    let fd2 =
        FailureDomainMap::parse_member_spec("region=eu-west,zone=z2,host=h2,disk=d2").expect("fd2");
    let fdw = FailureDomainMap::parse_member_spec("region=ap-south,zone=z3,host=hw,disk=dw")
        .expect("fdw");

    let initial_peers = vec![
        ClusterPeerInfo::data("node-1", format!("http://127.0.0.1:{p1}"), "", "")
            .with_failure_domains(fd1.as_map().clone()),
        ClusterPeerInfo::data("node-2", format!("http://127.0.0.1:{p2}"), "", "")
            .with_failure_domains(fd2.as_map().clone()),
        ClusterPeerInfo::witness("witness-1", format!("http://127.0.0.1:{pw}"))
            .with_failure_domains(fdw.as_map().clone()),
    ];
    let mut domains = BTreeMap::new();
    domains.insert("node-1".to_owned(), fd1);
    domains.insert("node-2".to_owned(), fd2);
    domains.insert("witness-1".to_owned(), fdw.clone());

    let witness = boot_witness_node(
        dir.path().join("witness-1"),
        "step2-witness-quorum",
        "witness-1",
        pw,
        lw,
        &initial_peers,
        fdw.as_map().clone(),
    )
    .await;
    assert!(!witness.supervisor.boots_data_plane());
    assert!(witness.supervisor.is_voter("witness-1"));
    assert!(!witness.supervisor.is_electable_voter("witness-1"));

    let mut data_nodes = Vec::new();
    for (node_id, port, listener) in [("node-1", p1, l1), ("node-2", p2, l2)] {
        let node = boot_single_node(NodeBootParams {
            cluster_id: "step2-witness-quorum".to_owned(),
            node_id: node_id.to_owned(),
            grpc_port: port,
            listener,
            db_path: dir.path().join(node_id).join("data.rdb"),
            peers: initial_peers.clone(),
            domains: domains.clone(),
            spread_key: Some(SpreadLevel::Zone),
            replication_factor: 2,
            ranges_per_collection: 2,
            commit_policy: CommitPolicy::Quorum,
            failover_unreachable_ms: 60_000,
            lease_window_ms: 2_500,
            lease_safety_margin_ms: 2_200,
            initial_voters: Some(voters_from_peers(&initial_peers, &domains)),
        })
        .await;
        data_nodes.push(node);
    }
    wait_for_cluster_ready(&data_nodes, 2).await;

    // Witness MUST NEVER stand for election and data voters MUST refuse votes to a witness.
    assert_eq!(
        witness.supervisor.run_election_round().await,
        ElectionOutcome::NotElectable
    );
    let witness_vote_refused =
        data_nodes[0]
            .supervisor
            .handle_request_vote(SupervisorVoteRequest {
                candidate_id: "witness-1".into(),
                term: 10,
                last_log_lsn: 1_000,
                dry_run: false,
                candidate_addr: format!("http://127.0.0.1:{pw}"),
            });
    assert!(!witness_vote_refused.granted);
    assert_eq!(witness_vote_refused.refusal_reason, "not_voter");

    // Verify ADR 0089 regional survival via GET /cluster/voters: losing a data region in
    // 2-data + 1-witness retains voting quorum YET halts strict writes (only 1 data region left).
    let (st_voters, body_voters) = http_request_once(
        find_leader(&data_nodes).runtime.clone(),
        "GET",
        "/cluster/voters",
        "",
    )
    .await;
    assert_eq!(st_voters, 200, "GET /cluster/voters failed: {body_voters}");
    let status_val: serde_json::Value =
        serde_json::from_str(&body_voters).expect("parse voter status");
    assert_eq!(
        status_val["regional_survival"]["can_survive_any_single_region_loss"].as_bool(),
        Some(false)
    );
    assert_eq!(
        status_val["regional_survival"]["single_region_loss"]["us-east"]["voting_quorum_available"]
            .as_bool(),
        Some(true)
    );
    assert_eq!(
        status_val["regional_survival"]["single_region_loss"]["us-east"]
            ["strict_data_regions_available"]
            .as_u64(),
        Some(1)
    );

    // Join node-3, enter JointCommitted via Phase 1, verify concurrent reconfig returns 409.
    let (_peer3, _port3) = boot_and_join_non_voting_learner(
        dir.path(),
        "step2-witness-quorum",
        "node-3",
        "region=ap-south,zone=z3,host=h3,disk=d3",
        &mut data_nodes,
        &initial_peers,
        &mut domains,
        Some(SpreadLevel::Zone),
        2,
        2,
        60_000,
    )
    .await;

    let target_with_n3 = id_set(&["node-1", "node-2", "node-3"]);
    let phase1 = find_leader(&data_nodes)
        .coordinator
        .replace_voters_joint_phase1(target_with_n3)
        .await
        .expect("enter JointCommitted");
    assert_eq!(phase1.phase, VoterReconfigPhase::JointCommitted);

    let (st_conflict, body_conflict) = http_request_once(
        find_leader(&data_nodes).runtime.clone(),
        "POST",
        "/cluster/voters/remove",
        r#"{"node_id":"witness-1"}"#,
    )
    .await;
    assert_eq!(
        st_conflict, 409,
        "concurrent reconfig during JointCommitted must return 409: {body_conflict}"
    );
    assert!(
        body_conflict.contains("ConcurrentReconfigInFlight"),
        "expected ConcurrentReconfigInFlight in 409 body: {body_conflict}"
    );

    // Finalize Phase 2 to {node-1, node-2, node-3}, then replace node-3 back with witness-1
    // so witness-1 participates in live failover quorum.
    find_leader(&data_nodes)
        .coordinator
        .finalize_joint_voters()
        .await
        .expect("finalize joint to node-3");
    wait_for_learner_caught_up(find_leader(&data_nodes), "witness-1").await;
    let witness_voter_set = id_set(&["node-1", "node-2", "witness-1"]);
    find_leader(&data_nodes)
        .coordinator
        .replace_voters_joint(witness_voter_set.clone())
        .await
        .expect("restore witness-1 as voter");
    wait_for_voter_set(&data_nodes, &witness_voter_set, VoterReconfigPhase::Stable).await;
    let w_sync_deadline = Instant::now() + Duration::from_secs(8);
    while Instant::now() < w_sync_deadline {
        witness.supervisor.sync_voter_config_from_log();
        if witness
            .supervisor
            .voter_reconfig_snapshot()
            .is_some_and(|s| {
                s.phase == VoterReconfigPhase::Stable
                    && s.active_config.active_voter_ids() == witness_voter_set
            })
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    // Kill leader node-1 and node-3: ONLY node-2 (Data) + witness-1 (Witness) remain!
    let n3_idx = data_nodes
        .iter()
        .position(|n| n.node_id == "node-3")
        .expect("node-3 present");
    data_nodes.remove(n3_idx).kill_and_release().await;

    let leader_idx = data_nodes
        .iter()
        .position(|n| n.supervisor.is_control_leader())
        .expect("leader present");
    let killed_id = data_nodes[leader_idx].node_id.clone();
    data_nodes.remove(leader_idx).kill_and_release().await;

    // Surviving single data node MUST win election using witness-1's vote (2/3 quorum),
    // and witness-1 MUST NEVER become leader or create any `.rdb` data file!
    let survivor = &data_nodes[0];
    assert_ne!(survivor.node_id, killed_id);
    let elect_deadline = Instant::now() + Duration::from_secs(12);
    while Instant::now() < elect_deadline {
        if survivor.supervisor.is_control_leader() && survivor.supervisor.has_valid_cluster_lease()
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        survivor.supervisor.is_control_leader(),
        "surviving data node {} must win election with witness-1 quorum",
        survivor.node_id
    );
    assert!(
        !witness.supervisor.is_control_leader(),
        "witness-1 must NEVER become control leader"
    );

    let cp_reply = survivor
        .supervisor
        .propose_to_leader(
            DurableControlPlaneKind::LeaderConfiguration,
            b"witness-quorum-commit".to_vec(),
        )
        .await
        .expect("commit with witness quorum");
    assert!(
        cp_reply.committed,
        "2-of-3 data+witness quorum must commit control-plane entries: {cp_reply:?}"
    );

    let witness_has_rdb = std::fs::read_dir(&witness.state_dir)
        .expect("read witness dir")
        .filter_map(Result::ok)
        .any(|entry| entry.path().extension().and_then(|e| e.to_str()) == Some("rdb"));
    assert!(
        !witness_has_rdb,
        "witness node must never create a .rdb data file"
    );

    witness.kill_and_release().await;
    for node in data_nodes {
        node.kill_and_release().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn step2_full_regional_member_replacement_drill_survives_kill_restart() {
    let dir = tempfile::tempdir().expect("tempdir");
    let initial_specs = [
        ("node-1", "region=us-east-1,zone=z1,host=h1,disk=d1"),
        ("node-2", "region=us-east-1,zone=z2,host=h2,disk=d2"),
        ("node-3", "region=us-east-1,zone=z3,host=h3,disk=d3"),
    ];
    let (mut nodes, initial_peers, mut domains) = boot_zoned_cluster(
        dir.path(),
        "step2-full-drill-cluster",
        &initial_specs,
        Some(SpreadLevel::Zone),
        3,
        3,
        15_000,
    )
    .await;

    let mut original_tags: BTreeMap<String, u16> = BTreeMap::new();
    for node in &nodes {
        let tag = node.coordinator.effective_entity_id_node_tag();
        assert!(tag >= 1, "entity_id_node_tag must be non-zero");
        original_tags.insert(node.node_id.clone(), tag);
    }

    // 1. Create RF=3 zoned table `orders` and seed 18 deterministic rows.
    let mut expected_rows = BTreeMap::new();
    for id in 1..=18i64 {
        expected_rows.insert(id, format!("pre-{id}"));
    }
    let rt0 = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || {
        exec_sql(&rt0, "CREATE TABLE orders (id INT PRIMARY KEY, label TEXT)")
            .expect("create orders");
        for id in 1..=18i64 {
            exec_sql(
                &rt0,
                &format!("INSERT INTO orders (id, label) VALUES ({id}, 'pre-{id}')"),
            )
            .expect("seed order");
        }
    })
    .await
    .expect("join seed writes");

    // 2. Join replacement node-4 in zone z3.
    let (_peer4, _port4) = boot_and_join_non_voting_learner(
        dir.path(),
        "step2-full-drill-cluster",
        "node-4",
        "region=us-east-1,zone=z3,host=h4,disk=d4",
        &mut nodes,
        &initial_peers,
        &mut domains,
        Some(SpreadLevel::Zone),
        3,
        3,
        15_000,
    )
    .await;
    let node4_tag = nodes
        .iter()
        .find(|n| n.node_id == "node-4")
        .expect("node-4 present")
        .coordinator
        .effective_entity_id_node_tag();
    assert!(node4_tag >= 1);
    original_tags.insert("node-4".to_owned(), node4_tag);

    // 3. Replace voter node-3 -> node-4 via Raft Joint Consensus.
    let target_voters = id_set(&["node-1", "node-2", "node-4"]);
    let reconfig = find_leader(&nodes)
        .coordinator
        .replace_voters_joint(target_voters.clone())
        .await
        .expect("replace voter node-3 -> node-4 via Joint Consensus");
    assert_eq!(reconfig.phase, VoterReconfigPhase::Stable);
    assert_eq!(reconfig.active_config.active_voter_ids(), target_voters);
    wait_for_voter_set(&nodes, &target_voters, VoterReconfigPhase::Stable).await;

    // 4. Drain node-3 and remove it cleanly with zero RF drop.
    let drain_report = find_leader(&nodes)
        .coordinator
        .drain_member("node-3")
        .await
        .expect("drain node-3 after voter handoff");
    assert!(drain_report.status.owned_ranges.is_empty());
    assert!(drain_report.status.replicated_ranges.is_empty());
    assert!(drain_report.status.removable);

    let survivor_coord = Arc::clone(
        &nodes
            .iter()
            .find(|n| n.node_id != "node-3")
            .expect("survivor")
            .coordinator,
    );
    survivor_coord
        .remove_drained_member("node-3")
        .await
        .expect("remove drained node-3");
    drop(survivor_coord);

    let node3_idx = nodes
        .iter()
        .position(|n| n.node_id == "node-3")
        .expect("node-3 present");
    nodes.remove(node3_idx).kill_and_release().await;
    wait_for_cluster_ready(&nodes, 2).await;

    // Write mid-drill rows on {node-1, node-2, node-4} before killing & restarting all survivors.
    for id in 19..=24i64 {
        expected_rows.insert(id, format!("mid-{id}"));
    }
    let rt_mid = find_leader(&nodes).runtime.clone();
    tokio::task::spawn_blocking(move || {
        for id in 19..=24i64 {
            exec_sql(
                &rt_mid,
                &format!("INSERT INTO orders (id, label) VALUES ({id}, 'mid-{id}')"),
            )
            .expect("mid-drill quorum write");
        }
    })
    .await
    .expect("join mid-drill writes");

    // 5. Kill & restart ALL surviving nodes (node-1, node-2, node-4) from disk!
    let mut survivors_info = Vec::new();
    for node in nodes {
        let info = (node.node_id.clone(), node.grpc_port, node.db_path.clone());
        node.kill_and_release().await;
        survivors_info.push(info);
    }

    let mut restarted = Vec::with_capacity(survivors_info.len());
    for (node_id, port, db_path) in survivors_info {
        let listener = bind_tcp_with_retry(port).await;
        let node = boot_single_node(NodeBootParams {
            cluster_id: "step2-full-drill-cluster".to_owned(),
            node_id,
            grpc_port: port,
            listener,
            db_path,
            peers: initial_peers.clone(),
            domains: domains.clone(),
            spread_key: Some(SpreadLevel::Zone),
            replication_factor: 3,
            ranges_per_collection: 3,
            commit_policy: CommitPolicy::Quorum,
            failover_unreachable_ms: 15_000,
            lease_window_ms: 2_500,
            lease_safety_margin_ms: 2_200,
            initial_voters: None,
        })
        .await;
        restarted.push(node);
    }
    wait_for_voter_set(&restarted, &target_voters, VoterReconfigPhase::Stable).await;
    wait_for_cluster_ready(&restarted, 2).await;
    wait_for_data_ready(&restarted).await;

    // 6. Verify stable identity tags, persisted voter set, and RF=3 placement across {z1, z2, z3}.
    for node in &restarted {
        node.coordinator.sync_from_supervisor_log();
        assert_eq!(
            node.coordinator.effective_entity_id_node_tag(),
            original_tags[&node.node_id],
            "entity_id_node_tag for {} must remain identical across kill & restart",
            node.node_id
        );
        assert!(
            !node.supervisor.is_voter("node-3"),
            "{} must keep node-3 excluded from voters",
            node.node_id
        );
        assert!(
            node.coordinator.peer_info("node-3").is_none(),
            "{} must keep node-3 removed from membership",
            node.node_id
        );
        assert!(
            node.coordinator.peer_info("node-4").is_some(),
            "{} must retain joined node-4 across restart",
            node.node_id
        );
    }

    let expected_zones = id_set(&["z1", "z2", "z3"]);
    let coll_id = CollectionId::new("orders").expect("orders coll");
    let snap = find_leader(&restarted).coordinator.catalog_snapshot();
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
            "removed node-3 must hold 0 ranges"
        );
        assert!(
            holders.iter().any(|id| id == "node-4"),
            "replacement node-4 must hold every range"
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

    // 7. Verify continued quorum writes and 100% key+value parity across all 30 rows.
    for id in 25..=30i64 {
        expected_rows.insert(id, format!("post-{id}"));
    }
    let rt_post = find_leader(&restarted).runtime.clone();
    tokio::task::spawn_blocking(move || {
        for id in 25..=30i64 {
            exec_sql_with_retry(
                &rt_post,
                &format!("INSERT INTO orders (id, label) VALUES ({id}, 'post-{id}')"),
            );
        }
    })
    .await
    .expect("join post-restart writes");

    let rt_read = find_leader(&restarted).runtime.clone();
    let observed = tokio::task::spawn_blocking(move || read_all_rows(&rt_read, "orders"))
        .await
        .expect("join final parity read");
    assert_eq!(
        observed, expected_rows,
        "100% key+value parity must hold across voter replacement, drain, removal, and kill/restart"
    );

    for node in restarted {
        node.kill_and_release().await;
    }
}
