//! ADR 0089 Step 7 live multi-node migration and placement-advice E2E suite:
//! 1. `step7_live_transfer_range_preserves_concurrent_writes_and_supports_transfer_back`:
//!    3-node multi-region RF=3 persistent cluster (`us-east`, `eu-west`, `ap-south`)
//!    with a continuous concurrent writer journaled externally while range ownership
//!    transfers `owner_a -> owner_b` and then back `owner_b -> owner_a`, asserting
//!    100% acknowledged-write durability, zero duplicates, and identical row sets
//!    across all 3 nodes both live and after persistent disk reopen.
//! 2. `step7_transfer_range_abort_before_cutover_on_target_kill_leaves_source_serving`:
//!    3-node multi-region RF=3 persistent cluster where the migration target is
//!    killed (`kill_and_release`) before cutover; asserts `rebalance_range_online`
//!    fails closed cleanly (`Err`), leaves the source owner serving immediate writes
//!    at the original ownership epoch without stalling, and succeeds cleanly with
//!    100% row parity after restarting the killed node on persistent disk.
//! 3. `step7_placement_advice_http_endpoint_reports_passive_rtt_demand_and_dry_run_only`:
//!    3-node multi-region cluster exercising real cross-region heartbeats and SQL
//!    reads/writes so passive RTT (`SupervisorNode::peer_rtt_snapshot`) and demand
//!    telemetry populate organically without active probe RPCs; queries HTTP
//!    `GET /v1/ops/cluster/placement/advice` (unfiltered, `?collection=orders`,
//!    alias `/cluster/placement/advice`) via `serve_one_on` and asserts HTTP `200`,
//!    `auto_apply == false`, non-empty passive RTT observations, schema compliance
//!    with `placement_advice_live.rs`, and 100% unchanged ownership & epochs.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use reddb_server::api::{RedDBError, RedDBOptions};
use reddb_server::auth::{AuthConfig, AuthStore};
use reddb_server::cluster::demand_telemetry::RTT_OBSERVATION_MODE_PASSIVE;
use reddb_server::cluster::failure_domain::{FailureDomainMap, SpreadLevel};
use reddb_server::cluster::live_coordinator::node_id_from_identity;
use reddb_server::cluster::placement_advisor::ADVICE_MODE_DRY_RUN;
use reddb_server::cluster::{
    ClusterConfig, ClusterPeerInfo, CollectionId, LiveClusterCoordinator, RangeId,
    WireRangeOwnership,
};
use reddb_server::grpc::{GrpcServerOptions, RedDBGrpcServer};
use reddb_server::replication::supervisor::{SupervisorConfig, SupervisorMode, SupervisorNode};
use reddb_server::replication::{CommitPolicy, FailoverProfile};
use reddb_server::runtime::query_request::{PreparedRegistry, QueryRequest, QueryRequestExecutor};
use reddb_server::runtime::{OwnedQueryResult, RedDBRuntime};
use reddb_server::server::RedDBServer;
use reddb_types::Value;

const TEST_REGIONS: [&str; 3] = ["us-east", "eu-west", "ap-south"];
const REGIONAL_SPECS: [(&str, &str); 3] = [
    ("n1", "region=us-east,zone=us-east-a,host=h1,disk=d1"),
    ("n2", "region=eu-west,zone=eu-west-a,host=h2,disk=d2"),
    ("n3", "region=ap-south,zone=ap-south-a,host=h3,disk=d3"),
];

type OrderRow = (i64, String, i64, String);
type OwnershipSnapshot = BTreeMap<(String, u64), (String, u64, BTreeSet<String>)>;

fn now_epoch_ms() -> u64 {
    let millis = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("invariant: system clock must be after UNIX_EPOCH")
        .as_millis();
    u64::try_from(millis).unwrap_or(u64::MAX)
}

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

fn exec_sql(runtime: &RedDBRuntime, sql: &str) -> Result<OwnedQueryResult, RedDBError> {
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
        || msg.contains("range changed during")
        || msg.contains("handoff")
        || msg.contains("awaiting mirror acknowledgement")
        || msg.contains("quorum")
        || msg.contains("unavailable")
        || msg.contains("forwarded query outcome unknown")
        || msg.contains("timeout")
        || msg.contains("waiting for cluster admission")
        || msg.contains("local_install_pending")
}

fn is_duplicate_pk_err(err: &RedDBError) -> bool {
    let msg = err.to_string().to_ascii_lowercase();
    msg.contains("duplicate") || msg.contains("already exists") || msg.contains("unique")
}

fn is_transient_transfer_err(err: &RedDBError) -> bool {
    let msg = err.to_string().to_ascii_lowercase();
    msg.contains("range changed during")
        || msg.contains("awaiting mirror acknowledgement")
        || msg.contains("transfer drain already active")
        || msg.contains("backfill already active")
        || msg.contains("placement changed before backfill")
        || msg.contains("stale ownership epoch")
        || msg.contains("fenced for handoff")
}

fn exec_sql_with_retry(runtime: &RedDBRuntime, sql: &str) -> OwnedQueryResult {
    for attempt in 0..50usize {
        match exec_sql(runtime, sql) {
            Ok(res) => return res,
            Err(err) if attempt < 49 && is_retryable_live_err(&err) => {
                std::thread::sleep(Duration::from_millis(40));
            }
            Err(err) => panic!("SQL `{sql}` failed: {err}"),
        }
    }
    unreachable!("retry loop returns or panics")
}

fn val_as_i64(val: Option<&Value>) -> Option<i64> {
    match val? {
        Value::Integer(n) | Value::BigInt(n) => Some(*n),
        Value::UnsignedInteger(u) => i64::try_from(*u).ok(),
        _ => None,
    }
}

fn read_order_rows(runtime: &RedDBRuntime) -> Result<Vec<OrderRow>, RedDBError> {
    let res = exec_sql(
        runtime,
        "SELECT id, region, amount, label FROM orders ORDER BY id",
    )?;
    let mut rows = Vec::with_capacity(res.result.records.len());
    for rec in &res.result.records {
        let id = val_as_i64(rec.get("id")).expect("order row id must be integer");
        let region = match rec.get("region").expect("order row region column") {
            Value::Text(t) => t.to_string(),
            other => panic!("expected Value::Text for region, got {other:?}"),
        };
        let amount = val_as_i64(rec.get("amount")).expect("order row amount must be integer");
        let label = match rec.get("label").expect("order row label column") {
            Value::Text(t) => t.to_string(),
            other => panic!("expected Value::Text for label, got {other:?}"),
        };
        rows.push((id, region, amount, label));
    }
    Ok(rows)
}

fn read_order_rows_with_retry(runtime: &RedDBRuntime) -> Vec<OrderRow> {
    for attempt in 0..40usize {
        match read_order_rows(runtime) {
            Ok(rows) => return rows,
            Err(err) if attempt < 39 && is_retryable_live_err(&err) => {
                std::thread::sleep(Duration::from_millis(40));
            }
            Err(err) => panic!("SELECT orders failed: {err}"),
        }
    }
    unreachable!("retry loop returns or panics")
}

fn assert_order_rows_match_journal(
    rows: &[OrderRow],
    journal_ids: &BTreeSet<i64>,
    expected_rows: &BTreeMap<i64, OrderRow>,
    label: &str,
) {
    let mut seen_ids = BTreeSet::new();
    for row in rows {
        assert!(
            seen_ids.insert(row.0),
            "{label}: duplicate order row detected for id={}",
            row.0
        );
    }
    assert_eq!(
        seen_ids, *journal_ids,
        "{label}: observed row IDs differ from acknowledged client journal"
    );
    let expected_vec: Vec<OrderRow> = expected_rows.values().cloned().collect();
    assert_eq!(
        rows,
        expected_vec.as_slice(),
        "{label}: row contents differ from acknowledged client journal"
    );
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
    stream.flush().expect("flush http request");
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

async fn http_get_once(runtime: RedDBRuntime, path: &str) -> (u16, String) {
    let path = path.to_owned();
    tokio::task::spawn_blocking(move || {
        let (listener, _) = bind_free_tcp();
        let addr = listener.local_addr().expect("http addr");
        let server = RedDBServer::new(runtime);
        let handle = std::thread::spawn(move || {
            let _ = server.serve_one_on(listener);
        });
        let reply = http_request(addr, "GET", &path, "");
        let _ = handle.join();
        reply
    })
    .await
    .expect("join http_get_once")
}

async fn http_get_json(runtime: RedDBRuntime, path: &str) -> serde_json::Value {
    let (status, body) = http_get_once(runtime, path).await;
    assert_eq!(
        status, 200,
        "GET {path} expected HTTP 200, got {status}: {body}"
    );
    serde_json::from_str(&body)
        .unwrap_or_else(|err| panic!("GET {path} returned invalid JSON: {err}: {body}"))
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
        grpc_addr,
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

async fn boot_regional_cluster(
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
    panic!("cluster nodes failed to reach data_complete readiness");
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

fn range_owner_and_epoch(
    coord: &LiveClusterCoordinator,
    collection: &str,
    range_id: u64,
) -> (String, u64) {
    coord.sync_from_supervisor_log();
    let coll_id = CollectionId::new(collection).expect("valid collection id");
    let snap = coord.catalog_snapshot();
    let range = snap
        .range(&coll_id, RangeId::new(range_id))
        .unwrap_or_else(|| panic!("range {collection}/{range_id} must exist in catalog"));
    (node_id_from_identity(range.owner()), range.epoch().value())
}

fn snapshot_all_range_ownership(coord: &LiveClusterCoordinator) -> OwnershipSnapshot {
    coord.sync_from_supervisor_log();
    let snap = coord.catalog_snapshot();
    let mut out = BTreeMap::new();
    for range in snap.entries() {
        let owner = node_id_from_identity(range.owner());
        let epoch = range.epoch().value();
        let mirrors: BTreeSet<String> = range
            .hot_mirror_replicas()
            .iter()
            .map(node_id_from_identity)
            .collect();
        out.insert(
            (
                range.collection().as_str().to_owned(),
                range.range_id().value(),
            ),
            (owner, epoch, mirrors),
        );
    }
    out
}

async fn wait_for_range_owner_convergence(
    nodes: &[LiveClusterNode],
    collection: &str,
    range_id: u64,
    expected_owner: &str,
    min_epoch: u64,
) -> u64 {
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        sync_all_nodes(nodes);
        let observed: Vec<(String, u64)> = nodes
            .iter()
            .map(|n| range_owner_and_epoch(&n.coordinator, collection, range_id))
            .collect();
        if let Some((_, first_epoch)) = observed.first() {
            let first_epoch = *first_epoch;
            if first_epoch >= min_epoch
                && observed
                    .iter()
                    .all(|(owner, epoch)| owner == expected_owner && *epoch == first_epoch)
            {
                return first_epoch;
            }
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let snapshot: Vec<(String, String, u64)> = nodes
        .iter()
        .map(|n| {
            let (owner, epoch) = range_owner_and_epoch(&n.coordinator, collection, range_id);
            (n.node_id.clone(), owner, epoch)
        })
        .collect();
    panic!(
        "range {collection}/{range_id} failed to converge on owner={expected_owner} \
         epoch>={min_epoch}: {snapshot:?}"
    );
}

async fn wait_for_range_lsn_convergence(
    nodes: &[LiveClusterNode],
    collection: &str,
    range_id: u64,
    min_lsn: u64,
) {
    let deadline = Instant::now() + Duration::from_secs(12);
    while Instant::now() < deadline {
        if nodes
            .iter()
            .all(|n| n.coordinator.local_range_applied_lsn(collection, range_id) >= min_lsn)
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let lsns: Vec<(String, u64)> = nodes
        .iter()
        .map(|n| {
            (
                n.node_id.clone(),
                n.coordinator.local_range_applied_lsn(collection, range_id),
            )
        })
        .collect();
    panic!("range {collection}/{range_id} replicas did not catch up to lsn>={min_lsn}: {lsns:?}");
}

async fn transfer_range_with_retry(
    leader_coord: &Arc<LiveClusterCoordinator>,
    collection: &str,
    range_id: u64,
    target_owner: &str,
) -> WireRangeOwnership {
    for attempt in 0..25usize {
        match leader_coord
            .rebalance_range_online(collection, range_id, target_owner)
            .await
        {
            Ok(moved) => return moved,
            Err(err) if attempt < 24 && is_transient_transfer_err(&err) => {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            Err(err) => panic!(
                "transfer {collection}/{range_id} -> {target_owner} failed on attempt {}: {err}",
                attempt + 1
            ),
        }
    }
    unreachable!("retry loop returns or panics")
}

async fn reopen_and_verify_all_persistent_disks(
    node_disks: &[(String, PathBuf)],
    journal_ids: &BTreeSet<i64>,
    expected_rows: &BTreeMap<i64, OrderRow>,
) {
    let mut all_reopened_sets: Vec<(String, Vec<OrderRow>)> = Vec::with_capacity(node_disks.len());
    for (node_id, db_path) in node_disks {
        let rt = open_runtime_with_retry(db_path.clone()).await;
        let rt_query = rt.clone();
        let rows = tokio::task::spawn_blocking(move || {
            let rows = read_order_rows(&rt_query)
                .unwrap_or_else(|err| panic!("standalone reopen query failed: {err}"));
            let _ = rt_query.graceful_shutdown(false);
            rows
        })
        .await
        .expect("join standalone reopen query");
        drop(rt);
        assert_order_rows_match_journal(
            &rows,
            journal_ids,
            expected_rows,
            &format!("reopened persistent disk {node_id}"),
        );
        all_reopened_sets.push((node_id.clone(), rows));
    }
    let baseline = &all_reopened_sets[0].1;
    for (node_id, rows) in &all_reopened_sets[1..] {
        assert_eq!(
            rows, baseline,
            "reopened persistent disk {node_id} diverged from {}",
            all_reopened_sets[0].0
        );
    }
}

fn assert_rtt_snapshot_non_empty(snapshot: &serde_json::Value, context: &str) {
    assert_eq!(
        snapshot.get("mode").and_then(serde_json::Value::as_str),
        Some(RTT_OBSERVATION_MODE_PASSIVE),
        "{context}: rtt snapshot mode must be passive_only: {snapshot}"
    );
    let region_count = snapshot
        .get("tracked_region_count")
        .and_then(serde_json::Value::as_u64)
        .expect("tracked_region_count u64");
    assert!(
        region_count >= 2,
        "{context}: expected >= 2 tracked regions in passive RTT snapshot, got {region_count}: {snapshot}"
    );
    let pair_count = snapshot
        .get("tracked_pair_count")
        .and_then(serde_json::Value::as_u64)
        .expect("tracked_pair_count u64");
    assert!(
        pair_count >= 2,
        "{context}: expected >= 2 tracked passive RTT pairs, got {pair_count}: {snapshot}"
    );
    let pairs = snapshot
        .get("pairs")
        .and_then(serde_json::Value::as_array)
        .expect("rtt snapshot pairs array");
    assert_eq!(
        u64::try_from(pairs.len()).expect("pairs len fits u64"),
        pair_count,
        "{context}: pairs.len() must equal tracked_pair_count"
    );
    for pair in pairs {
        let src = pair
            .get("source_region")
            .and_then(serde_json::Value::as_str)
            .expect("pair.source_region str");
        let dst = pair
            .get("target_region")
            .and_then(serde_json::Value::as_str)
            .expect("pair.target_region str");
        let samples = pair
            .get("sample_count")
            .and_then(serde_json::Value::as_u64)
            .expect("pair.sample_count u64");
        let ewma = pair
            .get("ewma_ms")
            .and_then(serde_json::Value::as_f64)
            .expect("pair.ewma_ms f64");
        let p50 = pair
            .get("p50_ms")
            .and_then(serde_json::Value::as_f64)
            .expect("pair.p50_ms f64");
        let p95 = pair
            .get("p95_ms")
            .and_then(serde_json::Value::as_f64)
            .expect("pair.p95_ms f64");
        assert!(
            !src.is_empty() && !dst.is_empty(),
            "{context}: blank region in {pair}"
        );
        assert!(
            samples >= 1,
            "{context}: sample_count must be >= 1 in {pair}"
        );
        assert!(
            ewma.is_finite() && ewma >= 0.0,
            "{context}: invalid ewma_ms in {pair}"
        );
        assert!(
            p50.is_finite() && p95.is_finite() && p50 >= 0.0 && p50 <= p95,
            "{context}: invalid p50/p95 in {pair}"
        );
    }
}

fn assert_advice_payload_contract(
    payload: &serde_json::Value,
    expected_filter: Option<&str>,
    expected_evaluated_ranges: usize,
    expected_eligible_members: usize,
    context: &str,
) {
    assert_eq!(
        payload.get("ok").and_then(serde_json::Value::as_bool),
        Some(true),
        "{context}: ok must be true: {payload}"
    );
    assert_eq!(
        payload.get("mode").and_then(serde_json::Value::as_str),
        Some(ADVICE_MODE_DRY_RUN),
        "{context}: mode must be dry_run: {payload}"
    );
    assert_eq!(
        payload
            .get("auto_apply")
            .and_then(serde_json::Value::as_bool),
        Some(false),
        "{context}: auto_apply must always be false: {payload}"
    );
    assert_eq!(
        payload
            .get("auto_apply_enabled")
            .and_then(serde_json::Value::as_bool),
        Some(false),
        "{context}: auto_apply_enabled must always be false: {payload}"
    );
    assert_eq!(
        payload
            .get("constraints_honored")
            .and_then(serde_json::Value::as_bool),
        Some(true),
        "{context}: constraints_honored must be true: {payload}"
    );
    let generated_at_ms = payload
        .get("generated_at_ms")
        .and_then(serde_json::Value::as_u64)
        .expect("generated_at_ms u64");
    assert!(
        generated_at_ms > 0,
        "{context}: generated_at_ms must be > 0"
    );

    match expected_filter {
        Some(filter) => assert_eq!(
            payload
                .get("collection_filter")
                .and_then(serde_json::Value::as_str),
            Some(filter),
            "{context}: collection_filter mismatch: {payload}"
        ),
        None => assert_eq!(
            payload.get("collection_filter"),
            Some(&serde_json::Value::Null),
            "{context}: unfiltered collection_filter must be null: {payload}"
        ),
    }

    assert_eq!(
        payload
            .get("evaluated_range_count")
            .and_then(serde_json::Value::as_u64),
        Some(u64::try_from(expected_evaluated_ranges).expect("range count fits u64")),
        "{context}: evaluated_range_count mismatch: {payload}"
    );
    assert_eq!(
        payload
            .get("eligible_member_count")
            .and_then(serde_json::Value::as_u64),
        Some(u64::try_from(expected_eligible_members).expect("member count fits u64")),
        "{context}: eligible_member_count mismatch: {payload}"
    );

    let recommendations = payload
        .get("recommendations")
        .and_then(serde_json::Value::as_array)
        .expect("recommendations array");
    let skipped = payload
        .get("skipped")
        .and_then(serde_json::Value::as_array)
        .expect("skipped array");
    assert_eq!(
        recommendations.len() + skipped.len(),
        expected_evaluated_ranges,
        "{context}: recommendations + skipped must partition evaluated ranges: {payload}"
    );

    for rec in recommendations {
        let coll = rec
            .get("collection")
            .and_then(serde_json::Value::as_str)
            .expect("rec.collection str");
        if let Some(filter) = expected_filter {
            assert_eq!(
                coll, filter,
                "{context}: recommendation leaked collection {coll}"
            );
        }
        assert!(
            rec.get("range_id")
                .and_then(serde_json::Value::as_str)
                .is_some_and(|s| !s.is_empty()),
            "{context}: recommendation missing range_id: {rec}"
        );
        assert!(
            rec.get("recommended_owner_region")
                .and_then(serde_json::Value::as_str)
                .is_some_and(|s| !s.is_empty()),
            "{context}: recommendation missing recommended_owner_region: {rec}"
        );
        assert_eq!(
            rec.get("blocked_by_constraint")
                .and_then(serde_json::Value::as_bool),
            Some(false),
            "{context}: emitted recommendation must not be blocked_by_constraint: {rec}"
        );
    }

    for item in skipped {
        let coll = item
            .get("collection")
            .and_then(serde_json::Value::as_str)
            .expect("skipped.collection str");
        if let Some(filter) = expected_filter {
            assert_eq!(
                coll, filter,
                "{context}: skipped item leaked collection {coll}"
            );
        }
        assert!(
            item.get("range_id")
                .and_then(serde_json::Value::as_str)
                .is_some_and(|s| !s.is_empty()),
            "{context}: skipped item missing range_id: {item}"
        );
        assert!(
            item.get("reason")
                .and_then(serde_json::Value::as_str)
                .is_some_and(|s| !s.is_empty()),
            "{context}: skipped item missing reason: {item}"
        );
        assert!(
            item.get("detail")
                .and_then(serde_json::Value::as_str)
                .is_some_and(|s| !s.is_empty()),
            "{context}: skipped item missing detail: {item}"
        );
    }

    for counter in [
        "suppressed_by_hysteresis_count",
        "suppressed_by_cooldown_count",
        "suppressed_by_constraint_count",
    ] {
        assert!(
            payload
                .get(counter)
                .and_then(serde_json::Value::as_u64)
                .is_some(),
            "{context}: missing numeric demand-hysteresis counter `{counter}`: {payload}"
        );
    }

    let rtt_matrix = payload
        .get("rtt_matrix")
        .expect("payload must include rtt_matrix");
    assert_rtt_snapshot_non_empty(rtt_matrix, &format!("{context}.rtt_matrix"));

    let rtt_summary = payload
        .get("rtt_matrix_summary")
        .expect("payload must include rtt_matrix_summary");
    assert_rtt_snapshot_non_empty(rtt_summary, &format!("{context}.rtt_matrix_summary"));

    let guardrails = payload
        .get("guardrails")
        .and_then(serde_json::Value::as_object)
        .expect("payload must include guardrails object");
    assert_eq!(
        guardrails.get("mode").and_then(serde_json::Value::as_str),
        Some(ADVICE_MODE_DRY_RUN),
        "{context}: guardrails.mode must be dry_run"
    );
    assert_eq!(
        guardrails
            .get("auto_apply")
            .and_then(serde_json::Value::as_bool),
        Some(false),
        "{context}: guardrails.auto_apply must be false"
    );
    assert_eq!(
        guardrails
            .get("auto_apply_enabled")
            .and_then(serde_json::Value::as_bool),
        Some(false),
        "{context}: guardrails.auto_apply_enabled must be false"
    );
    assert_eq!(
        guardrails
            .get("rtt_observation_mode")
            .and_then(serde_json::Value::as_str),
        Some(RTT_OBSERVATION_MODE_PASSIVE),
        "{context}: guardrails.rtt_observation_mode must be passive_only"
    );
    assert_eq!(
        guardrails
            .get("constraints_honored")
            .and_then(serde_json::Value::as_bool),
        Some(true),
        "{context}: guardrails.constraints_honored must be true"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn step7_live_transfer_range_preserves_concurrent_writes_and_supports_transfer_back() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (nodes, _, _) = boot_regional_cluster(
        dir.path(),
        "step7-live-transfer-cluster",
        &REGIONAL_SPECS,
        Some(SpreadLevel::Region),
        3,
        1,
        10_000,
    )
    .await;

    let client_journal = Arc::new(Mutex::new(BTreeSet::<i64>::new()));
    let expected_rows = Arc::new(Mutex::new(BTreeMap::<i64, OrderRow>::new()));

    // Seed table `orders` on the RF=3 multi-region cluster.
    let rt_seed = nodes[0].runtime.clone();
    let seed_journal = Arc::clone(&client_journal);
    let seed_expected = Arc::clone(&expected_rows);
    tokio::task::spawn_blocking(move || {
        exec_sql(
            &rt_seed,
            "CREATE TABLE orders (id INT PRIMARY KEY, region TEXT, amount INT, label TEXT)",
        )
        .expect("create orders table");
        for id in 1..=10i64 {
            let region = TEST_REGIONS[usize::try_from((id - 1) % 3).expect("region index")];
            let amount = id * 100;
            let label = format!("seed-{region}-{id}");
            let sql = format!(
                "INSERT INTO orders (id, region, amount, label) \
                 VALUES ({id}, '{region}', {amount}, '{label}')"
            );
            exec_sql_with_retry(&rt_seed, &sql);
            seed_journal.lock().expect("lock journal").insert(id);
            seed_expected
                .lock()
                .expect("lock expected")
                .insert(id, (id, region.to_owned(), amount, label));
        }
    })
    .await
    .expect("join seed writes");

    sync_all_nodes(&nodes);
    wait_for_range_lsn_convergence(&nodes, "orders", 1, 10).await;

    let leader_coord = Arc::clone(&find_leader(&nodes).coordinator);
    let (owner_a, epoch_0) = range_owner_and_epoch(&leader_coord, "orders", 1);
    let owner_b = nodes
        .iter()
        .find(|n| n.node_id != owner_a)
        .expect("distinct target owner node")
        .node_id
        .clone();

    // Start continuous concurrent writer streaming across all 3 regional nodes.
    let stop_writer = Arc::new(AtomicBool::new(false));
    let committed_live = Arc::new(AtomicU64::new(0));
    let writer_stop = Arc::clone(&stop_writer);
    let writer_committed = Arc::clone(&committed_live);
    let writer_journal = Arc::clone(&client_journal);
    let writer_expected = Arc::clone(&expected_rows);
    let writer_runtimes: Vec<RedDBRuntime> = nodes.iter().map(|n| n.runtime.clone()).collect();

    let writer_task = tokio::task::spawn_blocking(move || {
        let mut next_id = 1_000i64;
        while !writer_stop.load(Ordering::Acquire) {
            let id = next_id;
            next_id += 1;
            let idx = usize::try_from(id).expect("positive id");
            let region = TEST_REGIONS[idx % TEST_REGIONS.len()];
            let amount = id * 10;
            let label = format!("stream-{region}-{id}");
            let sql = format!(
                "INSERT INTO orders (id, region, amount, label) \
                 VALUES ({id}, '{region}', {amount}, '{label}')"
            );

            let mut acknowledged = false;
            for attempt in 0..80usize {
                let rt = &writer_runtimes[(idx + attempt) % writer_runtimes.len()];
                match exec_sql(rt, &sql) {
                    Ok(_) => {
                        acknowledged = true;
                        break;
                    }
                    Err(err) if is_retryable_live_err(&err) => {
                        std::thread::sleep(Duration::from_millis(25));
                    }
                    Err(err) if is_duplicate_pk_err(&err) => {
                        let verify_sql = format!("SELECT id FROM orders WHERE id = {id}");
                        if matches!(exec_sql(rt, &verify_sql), Ok(ref res) if !res.result.records.is_empty())
                        {
                            acknowledged = true;
                            break;
                        }
                        panic!("duplicate key error without persisted row id={id}: {err}");
                    }
                    Err(err) => {
                        let verify_sql = format!("SELECT id FROM orders WHERE id = {id}");
                        if matches!(exec_sql(rt, &verify_sql), Ok(ref res) if !res.result.records.is_empty())
                        {
                            acknowledged = true;
                            break;
                        }
                        panic!("unexpected non-retryable concurrent write error id={id}: {err}");
                    }
                }
            }
            assert!(
                acknowledged,
                "concurrent write id={id} failed to commit within retry budget"
            );
            writer_journal.lock().expect("lock journal").insert(id);
            writer_expected
                .lock()
                .expect("lock expected")
                .insert(id, (id, region.to_owned(), amount, label));
            writer_committed.fetch_add(1, Ordering::Release);
            std::thread::sleep(Duration::from_millis(10));
        }
    });

    // Wait for active writes to stream before triggering migration #1 (`owner_a -> owner_b`).
    let pre_deadline = Instant::now() + Duration::from_secs(10);
    while committed_live.load(Ordering::Acquire) < 5 {
        assert!(
            Instant::now() < pre_deadline,
            "concurrent writer did not commit initial streaming rows"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let moved_ab = transfer_range_with_retry(&leader_coord, "orders", 1, &owner_b).await;
    assert_eq!(
        moved_ab.owner_id, owner_b,
        "transfer #1 must assign ownership to {owner_b}"
    );
    assert!(
        moved_ab.ownership_epoch > epoch_0,
        "transfer #1 must increment epoch past {epoch_0}, got {}",
        moved_ab.ownership_epoch
    );
    let epoch_1 =
        wait_for_range_owner_convergence(&nodes, "orders", 1, &owner_b, epoch_0 + 1).await;

    // Keep streaming concurrent writes under `owner_b` before migrating BACK `owner_b -> owner_a`.
    let count_after_ab = committed_live.load(Ordering::Acquire);
    let mid_deadline = Instant::now() + Duration::from_secs(12);
    while committed_live.load(Ordering::Acquire) < count_after_ab + 8 {
        assert!(
            Instant::now() < mid_deadline,
            "concurrent writer stalled while {owner_b} owned orders/1"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let moved_ba = transfer_range_with_retry(&leader_coord, "orders", 1, &owner_a).await;
    assert_eq!(
        moved_ba.owner_id, owner_a,
        "transfer #2 must return ownership back to {owner_a}"
    );
    assert!(
        moved_ba.ownership_epoch > epoch_1,
        "transfer #2 must increment epoch past {epoch_1}, got {}",
        moved_ba.ownership_epoch
    );
    let epoch_2 =
        wait_for_range_owner_convergence(&nodes, "orders", 1, &owner_a, epoch_1 + 1).await;
    assert!(epoch_2 > epoch_1 && epoch_1 > epoch_0);

    // Continue writing briefly after transferring back, then stop and join writer cleanly.
    let count_after_ba = committed_live.load(Ordering::Acquire);
    let post_deadline = Instant::now() + Duration::from_secs(12);
    while committed_live.load(Ordering::Acquire) < count_after_ba + 8 {
        assert!(
            Instant::now() < post_deadline,
            "concurrent writer stalled after transferring orders/1 back to {owner_a}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    stop_writer.store(true, Ordering::Release);
    writer_task.await.expect("join concurrent writer task");

    let final_journal = client_journal.lock().expect("lock final journal").clone();
    let final_expected = expected_rows.lock().expect("lock final expected").clone();
    assert!(
        final_journal.len() >= 10 + 21,
        "expected >= 31 acknowledged rows across seed + both transfers, got {}",
        final_journal.len()
    );

    // Wait for all 3 replicas to apply through the current owner's committed LSN.
    let owner_node = nodes
        .iter()
        .find(|n| n.node_id == owner_a)
        .expect("owner_a present");
    let settled_lsn = owner_node.coordinator.local_range_applied_lsn("orders", 1);
    assert!(
        settled_lsn >= u64::try_from(final_journal.len()).expect("journal len fits u64"),
        "owner applied LSN {settled_lsn} must cover all {} acknowledged rows",
        final_journal.len()
    );
    wait_for_range_lsn_convergence(&nodes, "orders", 1, settled_lsn).await;
    wait_for_data_ready(&nodes).await;

    // Verify 100% live query parity across all 3 nodes.
    let mut live_sets = Vec::with_capacity(nodes.len());
    for node in &nodes {
        let rt = node.runtime.clone();
        let node_id = node.node_id.clone();
        let rows = tokio::task::spawn_blocking(move || read_order_rows_with_retry(&rt))
            .await
            .expect("join live read");
        assert_order_rows_match_journal(
            &rows,
            &final_journal,
            &final_expected,
            &format!("live node {node_id}"),
        );
        live_sets.push((node_id, rows));
    }
    for (node_id, rows) in &live_sets[1..] {
        assert_eq!(
            rows, &live_sets[0].1,
            "live node {node_id} row set diverged from {}",
            live_sets[0].0
        );
    }

    // Release all runtimes/coordinators cleanly before reopening all 3 persistent disks on Windows.
    let node_disks: Vec<(String, PathBuf)> = nodes
        .iter()
        .map(|n| (n.node_id.clone(), n.db_path.clone()))
        .collect();
    drop(leader_coord);
    for node in nodes {
        node.kill_and_release().await;
    }

    reopen_and_verify_all_persistent_disks(&node_disks, &final_journal, &final_expected).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn step7_transfer_range_abort_before_cutover_on_target_kill_leaves_source_serving() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut nodes, peers, domains) = boot_regional_cluster(
        dir.path(),
        "step7-abort-target-kill-cluster",
        &REGIONAL_SPECS,
        Some(SpreadLevel::Region),
        3,
        1,
        5_000,
    )
    .await;

    let mut journal_ids = BTreeSet::<i64>::new();
    let mut expected_rows = BTreeMap::<i64, OrderRow>::new();
    let mut seed_sqls = Vec::with_capacity(12);
    for id in 1..=12i64 {
        let region = TEST_REGIONS[usize::try_from((id - 1) % 3).expect("region index")];
        let amount = id * 50;
        let label = format!("seed-{region}-{id}");
        journal_ids.insert(id);
        expected_rows.insert(id, (id, region.to_owned(), amount, label.clone()));
        seed_sqls.push(format!(
            "INSERT INTO orders (id, region, amount, label) \
             VALUES ({id}, '{region}', {amount}, '{label}')"
        ));
    }

    let rt_seed = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || {
        exec_sql(
            &rt_seed,
            "CREATE TABLE orders (id INT PRIMARY KEY, region TEXT, amount INT, label TEXT)",
        )
        .expect("create orders");
        for sql in &seed_sqls {
            exec_sql_with_retry(&rt_seed, sql);
        }
    })
    .await
    .expect("join seed writes");

    sync_all_nodes(&nodes);
    wait_for_range_lsn_convergence(&nodes, "orders", 1, 12).await;

    let (source_owner, original_epoch) =
        range_owner_and_epoch(&find_leader(&nodes).coordinator, "orders", 1);

    // Choose a non-owner target node (prefer non-leader so control plane stays steady) and kill it.
    let target_idx = nodes
        .iter()
        .position(|n| n.node_id != source_owner && !n.supervisor.is_control_leader())
        .or_else(|| nodes.iter().position(|n| n.node_id != source_owner))
        .expect("distinct migration target node");
    let killed_target = nodes.remove(target_idx);
    let target_id = killed_target.node_id.clone();
    let target_port = killed_target.grpc_port;
    let target_path = killed_target.db_path.clone();
    killed_target.kill_and_release().await;

    wait_for_cluster_ready(&nodes, 1).await;

    // Commit 2 quorum writes while `target_id` is down so source LSN strictly advances past
    // `target_id`'s last watermark, forcing `rebalance_range_online` to dial `target_id`.
    let source_rt_pre = nodes
        .iter()
        .find(|n| n.node_id == source_owner)
        .expect("source owner alive")
        .runtime
        .clone();
    let mut pre_abort_sqls = Vec::with_capacity(2);
    for id in 101..=102i64 {
        let region = TEST_REGIONS[usize::try_from(id % 3).expect("region index")];
        let amount = id * 50;
        let label = format!("pre-abort-{id}");
        journal_ids.insert(id);
        expected_rows.insert(id, (id, region.to_owned(), amount, label.clone()));
        pre_abort_sqls.push(format!(
            "INSERT INTO orders (id, region, amount, label) \
             VALUES ({id}, '{region}', {amount}, '{label}')"
        ));
    }
    tokio::task::spawn_blocking(move || {
        for sql in &pre_abort_sqls {
            exec_sql_with_retry(&source_rt_pre, sql);
        }
    })
    .await
    .expect("join pre-abort writes");

    let leader_coord = Arc::clone(&find_leader(&nodes).coordinator);
    assert_eq!(
        range_owner_and_epoch(&leader_coord, "orders", 1),
        (source_owner.clone(), original_epoch),
        "ownership must remain on {source_owner} at epoch {original_epoch} before aborted transfer"
    );

    // Invoke transfer toward the killed target: must fail closed cleanly before cutover.
    let abort_err = leader_coord
        .rebalance_range_online("orders", 1, &target_id)
        .await
        .expect_err("transfer toward killed target must fail closed cleanly");
    assert!(
        !abort_err.to_string().is_empty(),
        "aborted transfer error must include diagnostic message"
    );

    // Verify ownership and epoch are untouched on all surviving nodes.
    sync_all_nodes(&nodes);
    for node in &nodes {
        assert_eq!(
            range_owner_and_epoch(&node.coordinator, "orders", 1),
            (source_owner.clone(), original_epoch),
            "node {} must retain original owner {source_owner} at epoch {original_epoch} after abort",
            node.node_id
        );
    }

    // Source owner must immediately accept new writes at the original epoch without stalling.
    let source_rt_post = nodes
        .iter()
        .find(|n| n.node_id == source_owner)
        .expect("source owner alive")
        .runtime
        .clone();
    let mut post_abort_sqls = Vec::with_capacity(6);
    for id in 201..=206i64 {
        let region = TEST_REGIONS[usize::try_from(id % 3).expect("region index")];
        let amount = id * 50;
        let label = format!("post-abort-{id}");
        journal_ids.insert(id);
        expected_rows.insert(id, (id, region.to_owned(), amount, label.clone()));
        post_abort_sqls.push(format!(
            "INSERT INTO orders (id, region, amount, label) \
             VALUES ({id}, '{region}', {amount}, '{label}')"
        ));
    }
    tokio::time::timeout(
        Duration::from_secs(10),
        tokio::task::spawn_blocking(move || {
            for sql in &post_abort_sqls {
                exec_sql(&source_rt_post, sql).unwrap_or_else(|err| {
                    panic!("source owner must immediately accept write `{sql}` after abort: {err}")
                });
            }
        }),
    )
    .await
    .expect("source owner writes must not stall or deadlock after transfer abort")
    .expect("join post-abort source writes");

    assert_eq!(
        range_owner_and_epoch(&leader_coord, "orders", 1),
        (source_owner.clone(), original_epoch),
        "post-abort writes must commit at the original ownership epoch {original_epoch}"
    );
    drop(leader_coord);

    // Restart the killed target node on its exact persistent disk path and gRPC port.
    let listener = bind_tcp_with_retry(target_port).await;
    let restarted = boot_single_node(NodeBootParams {
        cluster_id: "step7-abort-target-kill-cluster".to_owned(),
        node_id: target_id.clone(),
        grpc_port: target_port,
        listener,
        db_path: target_path,
        peers,
        domains,
        spread_key: Some(SpreadLevel::Region),
        replication_factor: 3,
        ranges_per_collection: 1,
        commit_policy: CommitPolicy::Quorum,
        failover_unreachable_ms: 5_000,
        lease_window_ms: 2_500,
        lease_safety_margin_ms: 2_200,
    })
    .await;
    nodes.push(restarted);

    wait_for_cluster_ready(&nodes, 2).await;
    wait_for_data_ready(&nodes).await;
    sync_all_nodes(&nodes);

    // Subsequent transfer toward the restarted target must succeed cleanly with epoch bump.
    let recovery_leader = Arc::clone(&find_leader(&nodes).coordinator);
    let moved = transfer_range_with_retry(&recovery_leader, "orders", 1, &target_id).await;
    assert_eq!(
        moved.owner_id, target_id,
        "post-restart transfer must move ownership to {target_id}"
    );
    assert!(
        moved.ownership_epoch > original_epoch,
        "post-restart transfer must advance epoch past {original_epoch}, got {}",
        moved.ownership_epoch
    );
    let _ =
        wait_for_range_owner_convergence(&nodes, "orders", 1, &target_id, original_epoch + 1).await;

    // Commit post-migration writes served by the restarted target as new owner.
    let target_rt = nodes
        .iter()
        .find(|n| n.node_id == target_id)
        .expect("restarted target present")
        .runtime
        .clone();
    let mut post_recovery_sqls = Vec::with_capacity(4);
    for id in 301..=304i64 {
        let region = TEST_REGIONS[usize::try_from(id % 3).expect("region index")];
        let amount = id * 50;
        let label = format!("post-recovery-{id}");
        journal_ids.insert(id);
        expected_rows.insert(id, (id, region.to_owned(), amount, label.clone()));
        post_recovery_sqls.push(format!(
            "INSERT INTO orders (id, region, amount, label) \
             VALUES ({id}, '{region}', {amount}, '{label}')"
        ));
    }
    tokio::task::spawn_blocking(move || {
        for sql in &post_recovery_sqls {
            exec_sql_with_retry(&target_rt, sql);
        }
    })
    .await
    .expect("join post-recovery writes");

    let new_owner_lsn = nodes
        .iter()
        .find(|n| n.node_id == target_id)
        .expect("restarted target present")
        .coordinator
        .local_range_applied_lsn("orders", 1);
    wait_for_range_lsn_convergence(&nodes, "orders", 1, new_owner_lsn).await;
    wait_for_data_ready(&nodes).await;

    for node in &nodes {
        let rt = node.runtime.clone();
        let node_id = node.node_id.clone();
        let rows = tokio::task::spawn_blocking(move || read_order_rows_with_retry(&rt))
            .await
            .expect("join live parity read");
        assert_order_rows_match_journal(
            &rows,
            &journal_ids,
            &expected_rows,
            &format!("post-recovery live node {node_id}"),
        );
    }

    let node_disks: Vec<(String, PathBuf)> = nodes
        .iter()
        .map(|n| (n.node_id.clone(), n.db_path.clone()))
        .collect();
    drop(recovery_leader);
    for node in nodes {
        node.kill_and_release().await;
    }

    reopen_and_verify_all_persistent_disks(&node_disks, &journal_ids, &expected_rows).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn step7_placement_advice_http_endpoint_reports_passive_rtt_demand_and_dry_run_only() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (nodes, _, _) = boot_regional_cluster(
        dir.path(),
        "step7-placement-advice-http-cluster",
        &REGIONAL_SPECS,
        Some(SpreadLevel::Region),
        3,
        3,
        10_000,
    )
    .await;

    // Create two collections (`orders` and `sessions`) so collection filtering is exercised live.
    let rt0 = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || {
        exec_sql(
            &rt0,
            "CREATE TABLE orders (id INT PRIMARY KEY, region TEXT, amount INT, label TEXT)",
        )
        .expect("create orders");
        exec_sql(
            &rt0,
            "CREATE TABLE sessions (id INT PRIMARY KEY, region TEXT, amount INT, label TEXT)",
        )
        .expect("create sessions");
    })
    .await
    .expect("join DDL creation");
    sync_all_nodes(&nodes);

    // Execute real cross-region writes and reads across all 3 regional nodes so passive RTT
    // and demand telemetry populate organically without active probe RPCs.
    let runtimes: Vec<RedDBRuntime> = nodes.iter().map(|n| n.runtime.clone()).collect();
    tokio::task::spawn_blocking(move || {
        for id in 1..=18i64 {
            let idx = usize::try_from(id - 1).expect("positive index");
            let region = TEST_REGIONS[idx % TEST_REGIONS.len()];
            let rt = &runtimes[idx % runtimes.len()];
            exec_sql_with_retry(
                rt,
                &format!(
                    "INSERT INTO orders (id, region, amount, label) \
                     VALUES ({id}, '{region}', {}, 'ord-{id}')",
                    id * 25
                ),
            );
        }
        for id in 1..=9i64 {
            let idx = usize::try_from(id - 1).expect("positive index");
            let region = TEST_REGIONS[idx % TEST_REGIONS.len()];
            let rt = &runtimes[(idx + 1) % runtimes.len()];
            exec_sql_with_retry(
                rt,
                &format!(
                    "INSERT INTO sessions (id, region, amount, label) \
                     VALUES ({id}, '{region}', {}, 'sess-{id}')",
                    id * 10
                ),
            );
        }
        for rt in &runtimes {
            let rows = read_order_rows_with_retry(rt);
            assert_eq!(
                rows.len(),
                18,
                "cross-region read must observe all 18 orders"
            );
            for probe_id in [1i64, 7, 13, 18] {
                let res = exec_sql_with_retry(
                    rt,
                    &format!("SELECT id, region, amount, label FROM orders WHERE id = {probe_id}"),
                );
                assert_eq!(res.result.records.len(), 1);
            }
            let sess_res = exec_sql_with_retry(rt, "SELECT id FROM sessions ORDER BY id");
            assert_eq!(sess_res.result.records.len(), 9);
        }
    })
    .await
    .expect("join cross-region traffic");

    // Trigger real supervisor heartbeats and wait for passive RTT samples to all remote regions.
    let leader = find_leader(&nodes);
    let rtt_deadline = Instant::now() + Duration::from_secs(8);
    loop {
        let _ = leader.supervisor.broadcast_heartbeat_once().await;
        let peer_rtts = leader.supervisor.peer_rtt_snapshot();
        if peer_rtts.len() >= 2 {
            for (peer_id, rtt_ms, _) in &peer_rtts {
                assert!(!peer_id.is_empty(), "passive RTT peer_id must be non-empty");
                assert!(
                    rtt_ms.is_finite() && *rtt_ms >= 0.0,
                    "passive RTT for {peer_id} must be finite non-negative, got {rtt_ms}"
                );
            }
            break;
        }
        assert!(
            Instant::now() < rtt_deadline,
            "supervisor failed to capture >= 2 organic passive peer RTTs: {peer_rtts:?}"
        );
        tokio::time::sleep(Duration::from_millis(30)).await;
    }

    let now_ms = now_epoch_ms();
    leader.coordinator.sync_passive_rtt_from_supervisor(now_ms);
    let direct_rtt_json = leader
        .coordinator
        .placement_telemetry()
        .rtt_snapshot_json(now_ms);
    assert_rtt_snapshot_non_empty(&direct_rtt_json, "coordinator.placement_telemetry");

    sync_all_nodes(&nodes);
    let orders_coll = CollectionId::new("orders").expect("orders coll");
    let sessions_coll = CollectionId::new("sessions").expect("sessions coll");
    let leader_snap = leader.coordinator.catalog_snapshot();
    let orders_range_count = leader_snap.ranges_for(&orders_coll).count();
    let sessions_range_count = leader_snap.ranges_for(&sessions_coll).count();
    let total_catalog_ranges = leader_snap.range_count();
    assert_eq!(orders_range_count, 3, "orders must span 3 ranges");
    assert_eq!(sessions_range_count, 3, "sessions must span 3 ranges");
    assert!(
        total_catalog_ranges >= orders_range_count + sessions_range_count,
        "catalog must include both orders and sessions ranges"
    );

    // Snapshot ownership across all 3 nodes BEFORE querying placement advice via HTTP.
    let ownership_before: Vec<(String, OwnershipSnapshot)> = nodes
        .iter()
        .map(|n| {
            (
                n.node_id.clone(),
                snapshot_all_range_ownership(&n.coordinator),
            )
        })
        .collect();

    // Query canonical v1 endpoint (unfiltered + filtered), alias, and nonexistent collection
    // using `serve_one_on` per request.
    let leader_rt = leader.runtime.clone();
    let unfiltered = http_get_json(leader_rt.clone(), "/v1/ops/cluster/placement/advice").await;
    assert_advice_payload_contract(
        &unfiltered,
        None,
        total_catalog_ranges,
        3,
        "GET /v1/ops/cluster/placement/advice",
    );

    let orders_filtered = http_get_json(
        leader_rt.clone(),
        "/v1/ops/cluster/placement/advice?collection=orders",
    )
    .await;
    assert_advice_payload_contract(
        &orders_filtered,
        Some("orders"),
        orders_range_count,
        3,
        "GET /v1/ops/cluster/placement/advice?collection=orders",
    );

    let alias_filtered = http_get_json(
        leader_rt.clone(),
        "/cluster/placement/advice?collection=orders",
    )
    .await;
    assert_advice_payload_contract(
        &alias_filtered,
        Some("orders"),
        orders_range_count,
        3,
        "GET /cluster/placement/advice?collection=orders",
    );

    let missing_filtered = http_get_json(
        leader_rt.clone(),
        "/v1/ops/cluster/placement/advice?collection=nonexistent",
    )
    .await;
    assert_advice_payload_contract(
        &missing_filtered,
        Some("nonexistent"),
        0,
        3,
        "GET /v1/ops/cluster/placement/advice?collection=nonexistent",
    );

    // Cross-check direct coordinator API matches the HTTP dry-run contract.
    let direct_advice = leader
        .coordinator
        .build_placement_advice_json(Some("orders"), now_epoch_ms());
    assert_advice_payload_contract(
        &direct_advice,
        Some("orders"),
        orders_range_count,
        3,
        "coordinator.build_placement_advice_json(orders)",
    );

    // Verify querying placement advice NEVER mutates ownership, replicas, or epochs.
    sync_all_nodes(&nodes);
    let ownership_after: Vec<(String, OwnershipSnapshot)> = nodes
        .iter()
        .map(|n| {
            (
                n.node_id.clone(),
                snapshot_all_range_ownership(&n.coordinator),
            )
        })
        .collect();
    assert_eq!(
        ownership_after, ownership_before,
        "dry-run placement advice queries must leave range ownership and epochs 100% unchanged"
    );

    drop(leader_rt);
    for node in nodes {
        node.kill_and_release().await;
    }
}
