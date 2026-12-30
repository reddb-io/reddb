//! ADR 0089 Step 4 live multi-node E2E qualification suite for strict cross-region
//! durability, durable op-dedup idempotency across retries and crash restarts, and
//! fail-closed manual strict recovery over HTTP:
//! 1. `step4_strict_cross_region_quorum_enforces_durability_and_rejects_degraded_writes`:
//!    3-node, 3-region (`us-east`, `eu-west`, `ap-south`) RF=3 cluster with
//!    `StrictRangeWriteConfig` requiring cross-region `FullDurable` acks
//!    (`min_regions >= 2`). Verifies writes succeed while quorum regions are healthy,
//!    fail closed when a remote region is killed or the range is halted, and resume
//!    cleanly once quorum regions recover.
//! 2. `step4_op_dedup_prevents_duplicate_mutations_across_retries_and_crash_restart`:
//!    Persistent 3-node cluster executing SQL mutations with `operation_id` and
//!    `operation_created_at_ms` over HTTP `POST /query` (`serve_one_on`). Replays the
//!    exact same `operation_id` both before and after owner crash-restart, asserting
//!    exact-once debits, zero duplicate rows, and fail-closed payload conflict rejection.
//! 3. `step4_strict_range_blocks_auto_failover_and_recovers_via_manual_http_endpoint_after_owner_kill`:
//!    Persistent 3-node cluster with strict ranges: kills the range owner
//!    (`kill_and_release`), verifies `failover_unreachable_member` refuses automatic
//!    failover and halts the ranges, then exercises `POST /v1/admin/cluster/recovery/strict`
//!    (`serve_one_on`) for invalid input (`400`), safe quorum recovery (`200` promoting
//!    the highest-LSN replica, clearing the halt, preserving all acknowledged writes,
//!    and resuming writes), and unsafe recovery (`409` with `requires_data_loss_override: true`
//!    until `allow_data_loss_override: true` with a non-empty `reason` is supplied).

use std::collections::{BTreeMap, BTreeSet};
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use reddb_server::api::RedDBOptions;
use reddb_server::auth::{AuthConfig, AuthStore};
use reddb_server::cluster::failure_domain::{FailureDomainMap, SpreadLevel};
use reddb_server::cluster::live_coordinator::node_id_from_identity;
use reddb_server::cluster::live_coordinator::strict_write::{
    StrictAckVerdict, StrictRangeWriteConfig,
};
use reddb_server::cluster::placement_policy::DurabilityFloor;
use reddb_server::cluster::strict_durability::{
    ReplicaDescriptor, ReplicaDurabilityClass, StrictQuorumSpec,
};
use reddb_server::cluster::{
    ClusterConfig, ClusterPeerInfo, CollectionId, LiveClusterCoordinator, RangeId, RangeOwnership,
};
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

fn current_epoch_ms() -> u64 {
    let millis = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis();
    u64::try_from(millis).unwrap_or(u64::MAX).max(1)
}

fn exec_sql(
    runtime: &RedDBRuntime,
    sql: &str,
) -> Result<reddb_server::runtime::OwnedQueryResult, reddb_server::api::RedDBError> {
    let prepared = PreparedRegistry::new();
    QueryRequestExecutor::new(runtime, &prepared).execute(QueryRequest::sql(sql, Vec::new()))
}

fn is_retryable_live_err(err: &reddb_server::api::RedDBError) -> bool {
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
        || msg.contains("local_install_pending")
}

fn exec_sql_with_retry(runtime: &RedDBRuntime, sql: &str) {
    for attempt in 0..40usize {
        match exec_sql(runtime, sql) {
            Ok(_) => return,
            Err(err) if attempt < 39 && is_retryable_live_err(&err) => {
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

fn val_as_text(val: Option<&Value>) -> Option<String> {
    match val? {
        Value::Text(t) => Some(t.to_string()),
        _ => None,
    }
}

fn http_request(
    addr: SocketAddr,
    method: &str,
    path: &str,
    body: &str,
    extra_headers: &[(&str, &str)],
) -> (u16, String) {
    let mut stream = TcpStream::connect(addr).expect("connect test http server");
    stream
        .set_read_timeout(Some(Duration::from_secs(30)))
        .expect("set http read timeout");
    let mut head = format!(
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\n"
    );
    for (name, val) in extra_headers {
        head.push_str(&format!("{name}: {val}\r\n"));
    }
    head.push_str(&format!(
        "Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    ));
    stream
        .write_all(head.as_bytes())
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

async fn http_request_once(
    runtime: RedDBRuntime,
    method: &str,
    path: &str,
    body: &str,
    extra_headers: &[(&str, &str)],
) -> (u16, String) {
    let method = method.to_owned();
    let path = path.to_owned();
    let body = body.to_owned();
    let owned_headers: Vec<(String, String)> = extra_headers
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect();
    tokio::task::spawn_blocking(move || {
        let (listener, _) = bind_free_tcp();
        let addr = listener.local_addr().expect("http addr");
        let server = RedDBServer::new(runtime);
        let handle = std::thread::spawn(move || {
            let _ = server.serve_one_on(listener);
        });
        let borrowed: Vec<(&str, &str)> = owned_headers
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_str()))
            .collect();
        let reply = http_request(addr, &method, &path, &body, &borrowed);
        let _ = handle.join();
        reply
    })
    .await
    .expect("join http_request_once")
}

async fn http_post_query_with_op(
    runtime: RedDBRuntime,
    sql: &str,
    operation_id_body: Option<&str>,
    operation_created_at_ms: Option<u64>,
    extra_headers: &[(&str, &str)],
) -> (u16, serde_json::Value) {
    let mut payload = serde_json::Map::new();
    payload.insert(
        "query".to_owned(),
        serde_json::Value::String(sql.to_owned()),
    );
    if let Some(op_id) = operation_id_body {
        payload.insert(
            "operation_id".to_owned(),
            serde_json::Value::String(op_id.to_owned()),
        );
    }
    if let Some(created_at_ms) = operation_created_at_ms {
        payload.insert(
            "operation_created_at_ms".to_owned(),
            serde_json::Value::Number(serde_json::Number::from(created_at_ms)),
        );
    }
    let body = serde_json::Value::Object(payload).to_string();
    let (status, resp_body) =
        http_request_once(runtime, "POST", "/query", &body, extra_headers).await;
    let parsed: serde_json::Value = serde_json::from_str(&resp_body).unwrap_or_else(|err| {
        panic!("invalid JSON response for `{sql}` ({status}): {err}: {resp_body}")
    });
    (status, parsed)
}

async fn http_post_query_ok_with_retry(
    runtime: RedDBRuntime,
    sql: &str,
    operation_id_body: Option<&str>,
    operation_created_at_ms: Option<u64>,
    extra_headers: &[(&str, &str)],
) -> serde_json::Value {
    for attempt in 0..25usize {
        let (status, parsed) = http_post_query_with_op(
            runtime.clone(),
            sql,
            operation_id_body,
            operation_created_at_ms,
            extra_headers,
        )
        .await;
        if (status == 503 || status == 504) && attempt < 24 {
            tokio::time::sleep(Duration::from_millis(60)).await;
            continue;
        }
        assert_eq!(
            status, 200,
            "POST /query for `{sql}` returned status {status}: {parsed}"
        );
        assert_eq!(
            parsed["ok"].as_bool(),
            Some(true),
            "POST /query for `{sql}` returned ok != true: {parsed}"
        );
        return parsed;
    }
    unreachable!("retry loop returns or panics")
}

async fn http_post_strict_recovery(
    runtime: RedDBRuntime,
    body: serde_json::Value,
) -> (u16, serde_json::Value) {
    let raw = body.to_string();
    let (status, resp_body) = http_request_once(
        runtime,
        "POST",
        "/v1/admin/cluster/recovery/strict",
        &raw,
        &[],
    )
    .await;
    let parsed: serde_json::Value = serde_json::from_str(&resp_body).unwrap_or_else(|err| {
        panic!("invalid JSON from strict recovery ({status}): {err}: {resp_body}")
    });
    (status, parsed)
}

fn node_region<'a>(domains: &'a BTreeMap<String, FailureDomainMap>, node_id: &str) -> &'a str {
    domains
        .get(node_id)
        .and_then(FailureDomainMap::region)
        .unwrap_or_else(|| panic!("missing region failure domain for node `{node_id}`"))
}

fn build_strict_range_config(
    range: &RangeOwnership,
    domains: &BTreeMap<String, FailureDomainMap>,
    extra_remote_replicas: &[ReplicaDescriptor],
    remote_write_regions_min: usize,
    remote_recovery_quorum_min: usize,
    allow_auto_failover: bool,
) -> StrictRangeWriteConfig {
    let owner_id = node_id_from_identity(range.owner());
    let owner_region = node_region(domains, &owner_id).to_owned();
    let mut local_replicas = Vec::new();
    let mut remote_replicas = Vec::new();
    for replica in range.hot_mirror_replicas() {
        let replica_id = node_id_from_identity(replica);
        let replica_region = node_region(domains, &replica_id).to_owned();
        let desc = ReplicaDescriptor::new(
            replica_id,
            replica_region.clone(),
            ReplicaDurabilityClass::FullDurable,
        );
        if replica_region == owner_region {
            local_replicas.push(desc);
        } else {
            remote_replicas.push(desc);
        }
    }
    remote_replicas.extend(extra_remote_replicas.iter().cloned());
    let spec = StrictQuorumSpec {
        owner_id,
        owner_region,
        local_replicas,
        remote_replicas,
        local_write_quorum: 1,
        remote_write_regions_min,
        remote_recovery_quorum_min,
    };
    StrictRangeWriteConfig {
        spec,
        joint_new_spec: None,
        durability_floor: DurabilityFloor::GlobalStrict,
        allow_auto_failover,
    }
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

async fn wait_for_peer_unreachable(
    node: &LiveClusterNode,
    dead_peer_id: &str,
    unreachable_window_ms: u64,
) {
    let window = Duration::from_millis(unreachable_window_ms);
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        let seen = node.supervisor.recently_seen_peers(window);
        if !seen.contains(dead_peer_id) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(40)).await;
    }
    panic!(
        "peer `{dead_peer_id}` remained reachable on `{}` past deadline",
        node.node_id
    );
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

fn range_snapshot(
    coord: &LiveClusterCoordinator,
    collection: &str,
    range_id: u64,
) -> RangeOwnership {
    let coll_id = CollectionId::new(collection).expect("valid collection id");
    coord
        .catalog_snapshot()
        .range(&coll_id, RangeId::new(range_id))
        .unwrap_or_else(|| panic!("missing range {collection}/{range_id}"))
        .clone()
}

fn find_node_index(nodes: &[LiveClusterNode], node_id: &str) -> usize {
    nodes
        .iter()
        .position(|n| n.node_id == node_id)
        .unwrap_or_else(|| panic!("node `{node_id}` not found in cluster"))
}

async fn ensure_range_owner(
    nodes: &[LiveClusterNode],
    collection: &str,
    range_id: u64,
    target_owner_id: &str,
) {
    sync_all_nodes(nodes);
    let current = range_snapshot(&nodes[0].coordinator, collection, range_id);
    let current_owner = node_id_from_identity(current.owner());
    if current_owner == target_owner_id {
        return;
    }
    let leader = find_leader(nodes);
    leader
        .coordinator
        .rebalance_range_online(collection, range_id, target_owner_id)
        .await
        .unwrap_or_else(|err| {
            panic!("rebalance {collection}/{range_id} to `{target_owner_id}` failed: {err}")
        });
    sync_all_nodes(nodes);
    let updated = range_snapshot(&leader.coordinator, collection, range_id);
    assert_eq!(
        node_id_from_identity(updated.owner()),
        target_owner_id,
        "range {collection}/{range_id} owner must match `{target_owner_id}`"
    );
}

type VaultRow = (i64, i64, String);

fn query_vault_rows_local(runtime: &RedDBRuntime, table: &str) -> Vec<VaultRow> {
    let sql = format!("SELECT id, amount, tag FROM {table} ORDER BY id");
    let res = runtime
        .execute_query(&sql)
        .unwrap_or_else(|err| panic!("local query `{sql}` failed: {err}"));
    res.result
        .records
        .iter()
        .map(|rec| {
            let id = val_as_i64(rec.get("id")).expect("vault id i64");
            let amount = val_as_i64(rec.get("amount")).expect("vault amount i64");
            let tag = val_as_text(rec.get("tag")).expect("vault tag text");
            (id, amount, tag)
        })
        .collect()
}

fn query_vault_rows_routed(runtime: &RedDBRuntime, table: &str) -> Vec<VaultRow> {
    let sql = format!("SELECT id, amount, tag FROM {table} ORDER BY id");
    let res =
        exec_sql(runtime, &sql).unwrap_or_else(|err| panic!("routed query `{sql}` failed: {err}"));
    res.result
        .records
        .iter()
        .map(|rec| {
            let id = val_as_i64(rec.get("id")).expect("vault id i64");
            let amount = val_as_i64(rec.get("amount")).expect("vault amount i64");
            let tag = val_as_text(rec.get("tag")).expect("vault tag text");
            (id, amount, tag)
        })
        .collect()
}

async fn wait_for_vault_parity(nodes: &[LiveClusterNode], table: &str, expected: &[VaultRow]) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        let mut all_match = true;
        for node in nodes {
            let rt = node.runtime.clone();
            let tbl = table.to_owned();
            let rows = tokio::task::spawn_blocking(move || query_vault_rows_local(&rt, &tbl))
                .await
                .expect("join local vault read");
            if rows != expected {
                all_match = false;
                break;
            }
        }
        if all_match {
            return;
        }
        tokio::time::sleep(Duration::from_millis(40)).await;
    }
    for node in nodes {
        let rt = node.runtime.clone();
        let tbl = table.to_owned();
        let rows = tokio::task::spawn_blocking(move || query_vault_rows_local(&rt, &tbl))
            .await
            .expect("join final local vault read");
        assert_eq!(
            rows, expected,
            "local storage parity mismatch for `{table}` on `{}`",
            node.node_id
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn step4_strict_cross_region_quorum_enforces_durability_and_rejects_degraded_writes() {
    let dir = tempfile::tempdir().expect("tempdir");
    let specs = [
        ("n1", "region=us-east,zone=us-east-a,host=h1,disk=d1"),
        ("n2", "region=eu-west,zone=eu-west-a,host=h2,disk=d2"),
        ("n3", "region=ap-south,zone=ap-south-a,host=h3,disk=d3"),
    ];
    let (mut nodes, peers, domains) = boot_regional_cluster(
        dir.path(),
        "step4-strict-quorum-cluster",
        &specs,
        Some(SpreadLevel::Region),
        3,
        1,
        700,
    )
    .await;

    let rt0 = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || {
        exec_sql(
            &rt0,
            "CREATE TABLE strict_ledger (id INT PRIMARY KEY, amount INT, tag TEXT)",
        )
        .expect("create strict_ledger");
    })
    .await
    .expect("join create strict_ledger");

    sync_all_nodes(&nodes);
    let range = range_snapshot(&nodes[0].coordinator, "strict_ledger", 1);
    let owner_id = node_id_from_identity(range.owner());
    let mirror_ids: Vec<String> = range
        .hot_mirror_replicas()
        .iter()
        .map(node_id_from_identity)
        .collect();
    assert_eq!(
        mirror_ids.len(),
        2,
        "RF=3 strict_ledger range must have 2 remote mirrors"
    );

    let mut distinct_regions = BTreeSet::new();
    distinct_regions.insert(node_region(&domains, &owner_id));
    for mid in &mirror_ids {
        distinct_regions.insert(node_region(&domains, mid));
    }
    assert_eq!(
        distinct_regions.len(),
        3,
        "strict_ledger copies must span all 3 regions: {distinct_regions:?}"
    );

    // Require owner region + both remote FullDurable regions (3 total regions >= 2).
    // Killing a single remote region drops surviving remote regions to 1 < 2 while keeping
    // the 2/3 supervisor Raft lease healthy, isolating strict durability enforcement.
    let strict_cfg = build_strict_range_config(&range, &domains, &[], 2, 2, false);
    for node in &nodes {
        node.coordinator
            .configure_strict_range("strict_ledger", 1, strict_cfg.clone())
            .expect("configure strict_ledger range 1");
        assert!(node
            .coordinator
            .strict_writes()
            .is_strict_range("strict_ledger", 1));
        assert!(!node
            .coordinator
            .strict_writes()
            .allows_auto_failover("strict_ledger", 1));
    }

    // Verify FullDurable eligibility directly on StrictWriteRegistry: non-FullDurable acks
    // (AsyncWal / Witness) cannot satisfy cross-region strict quorum.
    let owner_desc = ReplicaDescriptor::new(
        &owner_id,
        node_region(&domains, &owner_id),
        ReplicaDurabilityClass::FullDurable,
    );
    let mirror0_full = ReplicaDescriptor::new(
        &mirror_ids[0],
        node_region(&domains, &mirror_ids[0]),
        ReplicaDurabilityClass::FullDurable,
    );
    let mirror1_full = ReplicaDescriptor::new(
        &mirror_ids[1],
        node_region(&domains, &mirror_ids[1]),
        ReplicaDurabilityClass::FullDurable,
    );
    let mirror1_async = ReplicaDescriptor::new(
        &mirror_ids[1],
        node_region(&domains, &mirror_ids[1]),
        ReplicaDurabilityClass::AsyncWal,
    );
    assert!(matches!(
        nodes[0]
            .coordinator
            .strict_writes()
            .evaluate_write_acks(
                "strict_ledger",
                1,
                &owner_desc,
                &[mirror0_full.clone(), mirror1_full],
            )
            .expect("evaluate full durable acks"),
        StrictAckVerdict::Satisfied { .. }
    ));
    assert!(matches!(
        nodes[0]
            .coordinator
            .strict_writes()
            .evaluate_write_acks(
                "strict_ledger",
                1,
                &owner_desc,
                &[mirror0_full, mirror1_async],
            )
            .expect("evaluate degraded async_wal acks"),
        StrictAckVerdict::Unsatisfied { .. }
    ));

    // Phase 1: Healthy 3-region writes succeed and replicate to all 3 regions.
    let mut expected_rows: Vec<VaultRow> = Vec::new();
    let owner_idx = find_node_index(&nodes, &owner_id);
    let rt_owner = nodes[owner_idx].runtime.clone();
    tokio::task::spawn_blocking(move || {
        for id in 1..=5i64 {
            let amount = id * 100;
            let sql = format!(
                "INSERT INTO strict_ledger (id, amount, tag) VALUES ({id}, {amount}, 'healthy-{id}')"
            );
            exec_sql_with_retry(&rt_owner, &sql);
        }
        exec_sql_with_retry(
            &rt_owner,
            "UPDATE strict_ledger SET amount = 150 WHERE id = 1",
        );
    })
    .await
    .expect("join healthy strict writes");

    expected_rows.push((1, 150, "healthy-1".to_owned()));
    for id in 2..=5i64 {
        expected_rows.push((id, id * 100, format!("healthy-{id}")));
    }
    wait_for_vault_parity(&nodes, "strict_ledger", &expected_rows).await;

    // Phase 2: Kill one remote region replica so strict cross-region quorum (2 remote regions)
    // cannot be satisfied while supervisor 2/3 lease remains healthy.
    let victim_idx = nodes
        .iter()
        .position(|n| n.node_id != owner_id && !n.supervisor.is_control_leader())
        .or_else(|| nodes.iter().position(|n| n.node_id != owner_id))
        .expect("remote mirror node to stop");
    let victim = nodes.remove(victim_idx);
    let victim_id = victim.node_id.clone();
    let victim_port = victim.grpc_port;
    let victim_path = victim.db_path.clone();
    victim.kill_and_release().await;

    wait_for_cluster_ready(&nodes, 1).await;
    let owner_idx = find_node_index(&nodes, &owner_id);
    wait_for_peer_unreachable(&nodes[owner_idx], &victim_id, 700).await;
    assert!(
        nodes[owner_idx].supervisor.has_valid_cluster_lease(),
        "surviving 2/3 cluster must retain valid lease so rejection comes from strict durability"
    );

    let rt_degraded = nodes[owner_idx].runtime.clone();
    let degraded_res = tokio::task::spawn_blocking(move || {
        exec_sql(
            &rt_degraded,
            "INSERT INTO strict_ledger (id, amount, tag) VALUES (100, 999, 'degraded-reject')",
        )
    })
    .await
    .expect("join degraded strict write");
    assert!(
        degraded_res.is_err(),
        "strict write must fail closed when remote FullDurable region count falls below quorum"
    );

    let (http_status, http_body) = http_post_query_with_op(
        nodes[owner_idx].runtime.clone(),
        "INSERT INTO strict_ledger (id, amount, tag) VALUES (101, 999, 'degraded-http-reject')",
        None,
        None,
        &[],
    )
    .await;
    assert!(
        http_status >= 400 || http_body["ok"].as_bool() != Some(true),
        "HTTP strict write during degraded region quorum must fail closed: status={http_status}, body={http_body}"
    );

    // Phase 3: Restart the killed remote node; once all 3 regions are healthy again, strict
    // writes resume and replicate across all 3 nodes.
    let listener = bind_tcp_with_retry(victim_port).await;
    let restarted = boot_single_node(NodeBootParams {
        cluster_id: "step4-strict-quorum-cluster".to_owned(),
        node_id: victim_id,
        grpc_port: victim_port,
        listener,
        db_path: victim_path,
        peers,
        domains,
        spread_key: Some(SpreadLevel::Region),
        replication_factor: 3,
        ranges_per_collection: 1,
        commit_policy: CommitPolicy::Quorum,
        failover_unreachable_ms: 700,
        lease_window_ms: 2_500,
        lease_safety_margin_ms: 2_200,
    })
    .await;
    restarted
        .coordinator
        .configure_strict_range("strict_ledger", 1, strict_cfg)
        .expect("reapply strict config on restarted node");
    nodes.push(restarted);

    wait_for_cluster_ready(&nodes, 2).await;
    wait_for_data_ready(&nodes).await;
    sync_all_nodes(&nodes);

    let owner_idx = find_node_index(&nodes, &owner_id);
    let rt_recovered = nodes[owner_idx].runtime.clone();
    tokio::task::spawn_blocking(move || {
        exec_sql_with_retry(
            &rt_recovered,
            "INSERT INTO strict_ledger (id, amount, tag) VALUES (200, 2000, 'recovered-200')",
        );
    })
    .await
    .expect("join post-recovery strict write");
    expected_rows.push((200, 2000, "recovered-200".to_owned()));

    // Verify explicit range halt also fails closed before unhalting.
    nodes[owner_idx].coordinator.strict_writes().halt_range(
        "strict_ledger",
        1,
        "operator verification halt".to_owned(),
    );
    assert!(nodes[owner_idx]
        .coordinator
        .strict_writes()
        .is_halted("strict_ledger", 1));
    let rt_halted = nodes[owner_idx].runtime.clone();
    let halted_res = tokio::task::spawn_blocking(move || {
        exec_sql(
            &rt_halted,
            "INSERT INTO strict_ledger (id, amount, tag) VALUES (300, 3000, 'halted-reject')",
        )
    })
    .await
    .expect("join halted write");
    assert!(
        halted_res.is_err(),
        "explicitly halted strict range must fail closed"
    );
    let cleared = nodes[owner_idx]
        .coordinator
        .strict_writes()
        .clear_halt("strict_ledger", 1);
    assert!(
        cleared.is_some(),
        "clear_halt must return prior halt reason"
    );

    let rt_after_unhalt = nodes[owner_idx].runtime.clone();
    tokio::task::spawn_blocking(move || {
        exec_sql_with_retry(
            &rt_after_unhalt,
            "INSERT INTO strict_ledger (id, amount, tag) VALUES (201, 2010, 'unhalted-201')",
        );
    })
    .await
    .expect("join post-unhalt strict write");
    expected_rows.push((201, 2010, "unhalted-201".to_owned()));

    // Confirm all acknowledged rows survive on every node (ignoring any unacknowledged
    // local artifact from degraded writes if the implementation checked post-write).
    for node in &nodes {
        let rt = node.runtime.clone();
        let rows =
            tokio::task::spawn_blocking(move || query_vault_rows_routed(&rt, "strict_ledger"))
                .await
                .expect("join routed strict_ledger check");
        for expected in &expected_rows {
            assert!(
                rows.contains(expected),
                "acknowledged row {expected:?} missing on `{}`: {rows:?}",
                node.node_id
            );
        }
        assert!(
            !rows.iter().any(|(id, _, _)| *id == 300),
            "halted write id=300 must never commit on `{}`: {rows:?}",
            node.node_id
        );
    }

    for node in nodes {
        node.kill_and_release().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn step4_op_dedup_prevents_duplicate_mutations_across_retries_and_crash_restart() {
    let dir = tempfile::tempdir().expect("tempdir");
    let specs = [
        ("n1", "region=us-east,zone=us-east-a,host=h1,disk=d1"),
        ("n2", "region=eu-west,zone=eu-west-a,host=h2,disk=d2"),
        ("n3", "region=ap-south,zone=ap-south-a,host=h3,disk=d3"),
    ];
    let (mut nodes, peers, domains) = boot_regional_cluster(
        dir.path(),
        "step4-op-dedup-cluster",
        &specs,
        Some(SpreadLevel::Region),
        3,
        1,
        10_000,
    )
    .await;

    let rt0 = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || {
        exec_sql(
            &rt0,
            "CREATE TABLE wallet_accounts (account_id INT PRIMARY KEY, balance INT)",
        )
        .expect("create wallet_accounts");
        exec_sql(
            &rt0,
            "CREATE TABLE debit_journal (account_id INT, delta INT, note TEXT)",
        )
        .expect("create debit_journal");
    })
    .await
    .expect("join create op-dedup tables");

    sync_all_nodes(&nodes);
    let wallet_range = range_snapshot(&nodes[0].coordinator, "wallet_accounts", 1);
    let owner_id = node_id_from_identity(wallet_range.owner());
    ensure_range_owner(&nodes, "debit_journal", 1, &owner_id).await;

    let owner_idx = find_node_index(&nodes, &owner_id);
    // Verify coordinator exposes its live op-dedup coordinator.
    let _op_dedup_ref = nodes[owner_idx].coordinator.op_dedup();

    // Seed initial wallet balance = 1000.
    let rt_seed = nodes[owner_idx].runtime.clone();
    tokio::task::spawn_blocking(move || {
        exec_sql_with_retry(
            &rt_seed,
            "INSERT INTO wallet_accounts (account_id, balance) VALUES (1, 1000)",
        );
    })
    .await
    .expect("join seed wallet_accounts");

    let op_ts_ms = current_epoch_ms();
    let debit_sql = "UPDATE wallet_accounts SET balance = balance - 150 WHERE account_id = 1";
    let journal_sql =
        "INSERT INTO debit_journal (account_id, delta, note) VALUES (1, -150, 'escrow-debit-1')";

    // Execute mutation with operation_id over HTTP POST /query (serve_one_on) and replay
    // both via JSON body `operation_id` and via `X-RedDB-Operation-Id` header before restart.
    let _ = http_post_query_ok_with_retry(
        nodes[owner_idx].runtime.clone(),
        debit_sql,
        Some("op-debit-acct-1"),
        Some(op_ts_ms),
        &[],
    )
    .await;
    let _ = http_post_query_ok_with_retry(
        nodes[owner_idx].runtime.clone(),
        debit_sql,
        Some("op-debit-acct-1"),
        Some(op_ts_ms),
        &[],
    )
    .await;
    let _ = http_post_query_ok_with_retry(
        nodes[owner_idx].runtime.clone(),
        debit_sql,
        None,
        Some(op_ts_ms),
        &[("X-RedDB-Operation-Id", "op-debit-acct-1")],
    )
    .await;

    // Insert non-PK journal row with operation_id and replay twice before restart.
    for _ in 0..3 {
        let _ = http_post_query_ok_with_retry(
            nodes[owner_idx].runtime.clone(),
            journal_sql,
            Some("op-journal-acct-1"),
            Some(op_ts_ms),
            &[],
        )
        .await;
    }

    let check_wallet_and_journal = |rt: &RedDBRuntime| -> (i64, usize) {
        let bal_res = exec_sql(
            rt,
            "SELECT balance FROM wallet_accounts WHERE account_id = 1",
        )
        .expect("select wallet balance");
        assert_eq!(bal_res.result.records.len(), 1);
        let balance = val_as_i64(bal_res.result.records[0].get("balance")).expect("balance i64");
        let j_res = exec_sql(
            rt,
            "SELECT account_id, delta, note FROM debit_journal WHERE account_id = 1",
        )
        .expect("select debit_journal");
        (balance, j_res.result.records.len())
    };

    let rt_pre = nodes[owner_idx].runtime.clone();
    let (pre_balance, pre_journal_count) =
        tokio::task::spawn_blocking(move || check_wallet_and_journal(&rt_pre))
            .await
            .expect("join pre-crash dedup check");
    assert_eq!(
        pre_balance, 850,
        "replayed operation_id must debit balance exactly once before restart (1000 - 150 = 850)"
    );
    assert_eq!(
        pre_journal_count, 1,
        "replayed INSERT operation_id must produce zero duplicate rows before restart"
    );

    // Crash-kill the range owner and restart it on the exact same persistent disk path.
    let victim = nodes.remove(owner_idx);
    let victim_id = victim.node_id.clone();
    let victim_port = victim.grpc_port;
    let victim_path = victim.db_path.clone();
    victim.kill_and_release().await;

    let listener = bind_tcp_with_retry(victim_port).await;
    let restarted = boot_single_node(NodeBootParams {
        cluster_id: "step4-op-dedup-cluster".to_owned(),
        node_id: victim_id,
        grpc_port: victim_port,
        listener,
        db_path: victim_path,
        peers,
        domains,
        spread_key: Some(SpreadLevel::Region),
        replication_factor: 3,
        ranges_per_collection: 1,
        commit_policy: CommitPolicy::Quorum,
        failover_unreachable_ms: 10_000,
        lease_window_ms: 2_500,
        lease_safety_margin_ms: 2_200,
    })
    .await;
    nodes.push(restarted);

    wait_for_cluster_ready(&nodes, 2).await;
    wait_for_data_ready(&nodes).await;
    sync_all_nodes(&nodes);

    let current_owner_id =
        node_id_from_identity(range_snapshot(&nodes[0].coordinator, "wallet_accounts", 1).owner());
    let current_owner_idx = find_node_index(&nodes, &current_owner_id);

    // Replay the exact same operation_ids AFTER owner crash-restart!
    let _ = http_post_query_ok_with_retry(
        nodes[current_owner_idx].runtime.clone(),
        debit_sql,
        Some("op-debit-acct-1"),
        Some(op_ts_ms),
        &[],
    )
    .await;
    let _ = http_post_query_ok_with_retry(
        nodes[current_owner_idx].runtime.clone(),
        debit_sql,
        None,
        Some(op_ts_ms),
        &[("X-RedDB-Operation-Id", "op-debit-acct-1")],
    )
    .await;
    let _ = http_post_query_ok_with_retry(
        nodes[current_owner_idx].runtime.clone(),
        journal_sql,
        Some("op-journal-acct-1"),
        Some(op_ts_ms),
        &[],
    )
    .await;

    let rt_post = nodes[current_owner_idx].runtime.clone();
    let (post_balance, post_journal_count) =
        tokio::task::spawn_blocking(move || check_wallet_and_journal(&rt_post))
            .await
            .expect("join post-crash dedup check");
    assert_eq!(
        post_balance, 850,
        "replayed operation_id after crash-restart must preserve exact-once balance 850"
    );
    assert_eq!(
        post_journal_count, 1,
        "replayed INSERT operation_id after crash-restart must keep exactly 1 journal row"
    );

    // Conflicting SQL payload reusing an already-committed operation_id must fail closed.
    let (conflict_status, conflict_body) = http_post_query_with_op(
        nodes[current_owner_idx].runtime.clone(),
        "UPDATE wallet_accounts SET balance = balance - 999 WHERE account_id = 1",
        Some("op-debit-acct-1"),
        Some(op_ts_ms),
        &[],
    )
    .await;
    assert!(
        conflict_status >= 400 || conflict_body["ok"].as_bool() != Some(true),
        "reusing operation_id with mismatched payload must fail closed: status={conflict_status}, body={conflict_body}"
    );

    // A fresh operation_id executes normally after crash-restart.
    let _ = http_post_query_ok_with_retry(
        nodes[current_owner_idx].runtime.clone(),
        "UPDATE wallet_accounts SET balance = balance - 50 WHERE account_id = 1",
        Some("op-debit-acct-2"),
        Some(op_ts_ms.saturating_add(1)),
        &[],
    )
    .await;
    let _ = http_post_query_ok_with_retry(
        nodes[current_owner_idx].runtime.clone(),
        "INSERT INTO debit_journal (account_id, delta, note) VALUES (1, -50, 'escrow-debit-2')",
        Some("op-journal-acct-2"),
        Some(op_ts_ms.saturating_add(1)),
        &[],
    )
    .await;

    // Verify all 3 nodes observe the exact-once final state (balance = 800, 2 journal rows).
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        let mut converged = true;
        for node in &nodes {
            let rt = node.runtime.clone();
            let (bal, cnt) = tokio::task::spawn_blocking(move || {
                let bal_res = rt
                    .execute_query("SELECT balance FROM wallet_accounts WHERE account_id = 1")
                    .expect("local wallet select");
                let bal = bal_res
                    .result
                    .records
                    .first()
                    .and_then(|r| val_as_i64(r.get("balance")))
                    .unwrap_or(-1);
                let j_res = rt
                    .execute_query("SELECT account_id FROM debit_journal WHERE account_id = 1")
                    .expect("local journal select");
                (bal, j_res.result.records.len())
            })
            .await
            .expect("join local parity check");
            if bal != 800 || cnt != 2 {
                converged = false;
                break;
            }
        }
        if converged {
            break;
        }
        tokio::time::sleep(Duration::from_millis(40)).await;
    }

    for node in &nodes {
        let rt = node.runtime.clone();
        let (bal, cnt) = tokio::task::spawn_blocking(move || check_wallet_and_journal(&rt))
            .await
            .expect("join routed parity check");
        assert_eq!(bal, 800, "wallet balance mismatch on `{}`", node.node_id);
        assert_eq!(cnt, 2, "debit_journal count mismatch on `{}`", node.node_id);
    }

    for node in nodes {
        node.kill_and_release().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn step4_strict_range_blocks_auto_failover_and_recovers_via_manual_http_endpoint_after_owner_kill(
) {
    let dir = tempfile::tempdir().expect("tempdir");
    let specs = [
        ("n1", "region=us-east,zone=us-east-a,host=h1,disk=d1"),
        ("n2", "region=eu-west,zone=eu-west-a,host=h2,disk=d2"),
        ("n3", "region=ap-south,zone=ap-south-a,host=h3,disk=d3"),
    ];
    let (mut nodes, _peers, domains) = boot_regional_cluster(
        dir.path(),
        "step4-strict-recovery-cluster",
        &specs,
        Some(SpreadLevel::Region),
        3,
        1,
        700,
    )
    .await;

    let rt0 = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || {
        exec_sql(
            &rt0,
            "CREATE TABLE strict_vault (id INT PRIMARY KEY, amount INT, tag TEXT)",
        )
        .expect("create strict_vault");
        exec_sql(
            &rt0,
            "CREATE TABLE strict_override_vault (id INT PRIMARY KEY, amount INT, tag TEXT)",
        )
        .expect("create strict_override_vault");
    })
    .await
    .expect("join create strict recovery tables");

    sync_all_nodes(&nodes);
    let vault_range = range_snapshot(&nodes[0].coordinator, "strict_vault", 1);
    let orig_owner_id = node_id_from_identity(vault_range.owner());
    ensure_range_owner(&nodes, "strict_override_vault", 1, &orig_owner_id).await;

    let vault_range = range_snapshot(&nodes[0].coordinator, "strict_vault", 1);
    let override_range = range_snapshot(&nodes[0].coordinator, "strict_override_vault", 1);
    let vault_epoch_before = vault_range.epoch().value();
    let override_epoch_before = override_range.epoch().value();

    // `strict_vault/1`: 1 owner + 2 remote FullDurable regions (remote_write_regions_min=1,
    // remote_recovery_quorum_min=2). After owner kill, both surviving remote replicas are
    // reachable, satisfying safe manual recovery AND allowing post-recovery writes across
    // the 2 surviving regions.
    let safe_cfg = build_strict_range_config(&vault_range, &domains, &[], 1, 2, false);
    for node in &nodes {
        node.coordinator
            .configure_strict_range("strict_vault", 1, safe_cfg.clone())
            .expect("configure strict_vault range 1");
    }

    // Seed acknowledged pre-kill writes on both strict tables.
    let owner_idx = find_node_index(&nodes, &orig_owner_id);
    let rt_seed = nodes[owner_idx].runtime.clone();
    tokio::task::spawn_blocking(move || {
        for id in 1..=5i64 {
            exec_sql_with_retry(
                &rt_seed,
                &format!(
                    "INSERT INTO strict_vault (id, amount, tag) VALUES ({id}, {}, 'pre-kill-{id}')",
                    id * 100
                ),
            );
        }
        exec_sql_with_retry(
            &rt_seed,
            "UPDATE strict_vault SET amount = 150 WHERE id = 1",
        );
        for id in 1..=3i64 {
            exec_sql_with_retry(
                &rt_seed,
                &format!(
                    "INSERT INTO strict_override_vault (id, amount, tag) \
                     VALUES ({id}, {}, 'override-pre-{id}')",
                    id * 10
                ),
            );
        }
    })
    .await
    .expect("join pre-kill strict vault writes");

    let mut expected_vault = vec![(1, 150, "pre-kill-1".to_owned())];
    for id in 2..=5i64 {
        expected_vault.push((id, id * 100, format!("pre-kill-{id}")));
    }
    let expected_override: Vec<VaultRow> = (1..=3i64)
        .map(|id| (id, id * 10, format!("override-pre-{id}")))
        .collect();

    wait_for_vault_parity(&nodes, "strict_vault", &expected_vault).await;
    wait_for_vault_parity(&nodes, "strict_override_vault", &expected_override).await;

    // `strict_override_vault/1`: requires 3 remote FullDurable replicas for recovery quorum
    // (the 2 surviving mirrors + an unreachable 3rd remote region `sa-east`). Safe recovery
    // cannot verify quorum and must fail with HTTP 409 (`requires_data_loss_override: true`)
    // until an explicit operator override with non-empty reason is supplied.
    let missing_remote = ReplicaDescriptor::new(
        "n4-sa-offline",
        "sa-east",
        ReplicaDurabilityClass::FullDurable,
    );
    let override_cfg =
        build_strict_range_config(&override_range, &domains, &[missing_remote], 1, 3, false);
    for node in &nodes {
        node.coordinator
            .configure_strict_range("strict_override_vault", 1, override_cfg.clone())
            .expect("configure strict_override_vault range 1");
    }

    // Kill the owner cleanly (`kill_and_release`).
    let victim = nodes.remove(owner_idx);
    victim.kill_and_release().await;

    wait_for_cluster_ready(&nodes, 1).await;
    let leader = find_leader(&nodes);
    wait_for_peer_unreachable(leader, &orig_owner_id, 700).await;

    // Automatic failover MUST refuse promotion for strict ranges and halt them.
    let promoted_count = leader
        .coordinator
        .failover_unreachable_member(&orig_owner_id)
        .await;
    assert_eq!(
        promoted_count, 0,
        "failover_unreachable_member must refuse automatic failover for strict ranges"
    );
    sync_all_nodes(&nodes);

    let vault_after_auto = range_snapshot(&leader.coordinator, "strict_vault", 1);
    assert_eq!(
        node_id_from_identity(vault_after_auto.owner()),
        orig_owner_id,
        "strict_vault/1 owner must remain unchanged after refused auto-failover"
    );
    assert_eq!(
        vault_after_auto.epoch().value(),
        vault_epoch_before,
        "strict_vault/1 epoch must not advance during refused auto-failover"
    );
    assert!(
        leader
            .coordinator
            .strict_writes()
            .is_halted("strict_vault", 1),
        "refused strict auto-failover must halt strict_vault/1"
    );
    assert!(
        leader
            .coordinator
            .strict_writes()
            .halt_reason("strict_vault", 1)
            .is_some(),
        "halted strict_vault/1 must record a halt reason"
    );
    assert!(
        leader
            .coordinator
            .strict_writes()
            .is_halted("strict_override_vault", 1),
        "refused strict auto-failover must halt strict_override_vault/1"
    );

    // Invalid input on POST /v1/admin/cluster/recovery/strict returns HTTP 400.
    let (bad_coll_status, _) = http_post_strict_recovery(
        leader.runtime.clone(),
        serde_json::json!({
            "collection": "",
            "range_id": 1,
            "allow_data_loss_override": false,
            "target_node_id": null,
            "reason": "invalid empty collection"
        }),
    )
    .await;
    assert_eq!(
        bad_coll_status, 400,
        "empty collection must return HTTP 400"
    );

    let (bad_range_status, _) = http_post_strict_recovery(
        leader.runtime.clone(),
        serde_json::json!({
            "collection": "strict_vault",
            "range_id": 0,
            "allow_data_loss_override": false,
            "target_node_id": null,
            "reason": "invalid zero range_id"
        }),
    )
    .await;
    assert_eq!(bad_range_status, 400, "range_id=0 must return HTTP 400");

    // Capture surviving replicas' applied LSNs before safe recovery to verify highest-LSN
    // replica promotion.
    let pre_recovery_lsns: BTreeMap<String, u64> = nodes
        .iter()
        .map(|n| {
            (
                n.node_id.clone(),
                n.coordinator.local_range_applied_lsn("strict_vault", 1),
            )
        })
        .collect();
    let max_surviving_lsn = pre_recovery_lsns.values().copied().max().unwrap_or(0);
    assert!(
        max_surviving_lsn > 0,
        "surviving replicas must hold committed pre-kill LSNs: {pre_recovery_lsns:?}"
    );

    // Safe manual recovery on `strict_vault/1` succeeds with HTTP 200.
    let (safe_status, safe_json) = http_post_strict_recovery(
        leader.runtime.clone(),
        serde_json::json!({
            "collection": "strict_vault",
            "range_id": 1,
            "allow_data_loss_override": false,
            "target_node_id": null,
            "reason": "operator verified surviving 2-region quorum after us-east owner loss"
        }),
    )
    .await;
    assert_eq!(
        safe_status, 200,
        "safe strict recovery must return HTTP 200: {safe_json}"
    );
    sync_all_nodes(&nodes);

    let vault_recovered = range_snapshot(&leader.coordinator, "strict_vault", 1);
    let promoted_owner = node_id_from_identity(vault_recovered.owner());
    assert_ne!(
        promoted_owner, orig_owner_id,
        "safe recovery must promote a surviving replica away from dead owner `{orig_owner_id}`"
    );
    assert!(
        vault_recovered.epoch().value() > vault_epoch_before,
        "safe recovery must monotonically bump ownership epoch"
    );
    let promoted_pre_lsn = pre_recovery_lsns
        .get(&promoted_owner)
        .copied()
        .expect("promoted owner must be one of the surviving replicas");
    assert_eq!(
        promoted_pre_lsn, max_surviving_lsn,
        "safe recovery must promote a highest-LSN surviving replica: \
         promoted=`{promoted_owner}` lsn={promoted_pre_lsn}, all={pre_recovery_lsns:?}"
    );
    assert!(
        !leader
            .coordinator
            .strict_writes()
            .is_halted("strict_vault", 1),
        "safe recovery must clear strict write halt on leader"
    );
    let promoted_idx = find_node_index(&nodes, &promoted_owner);
    assert!(
        !nodes[promoted_idx]
            .coordinator
            .strict_writes()
            .is_halted("strict_vault", 1),
        "safe recovery must clear strict write halt on promoted owner"
    );
    if let Some(post_cfg) = leader
        .coordinator
        .strict_writes()
        .range_config("strict_vault", 1)
    {
        if post_cfg.spec.owner_id == promoted_owner {
            for node in &nodes {
                if node
                    .coordinator
                    .strict_writes()
                    .range_config("strict_vault", 1)
                    .is_some_and(|cfg| cfg.spec.owner_id != promoted_owner)
                {
                    node.coordinator
                        .configure_strict_range("strict_vault", 1, post_cfg.clone())
                        .expect("sync post-recovery strict config across surviving nodes");
                }
            }
        }
    }

    // All pre-kill acknowledged writes must be preserved after safe recovery.
    let rt_check = nodes[promoted_idx].runtime.clone();
    let recovered_rows =
        tokio::task::spawn_blocking(move || query_vault_rows_routed(&rt_check, "strict_vault"))
            .await
            .expect("join post-recovery vault read");
    assert_eq!(
        recovered_rows, expected_vault,
        "all acknowledged pre-kill writes must survive safe manual strict recovery"
    );

    // Writes must resume cleanly on the newly promoted owner across the 2 surviving regions.
    let rt_resume = nodes[promoted_idx].runtime.clone();
    tokio::task::spawn_blocking(move || {
        exec_sql_with_retry(
            &rt_resume,
            "INSERT INTO strict_vault (id, amount, tag) VALUES (6, 600, 'post-recovery-6')",
        );
        exec_sql_with_retry(
            &rt_resume,
            "UPDATE strict_vault SET amount = 250 WHERE id = 2",
        );
    })
    .await
    .expect("join post-recovery writes");

    expected_vault[1].1 = 250;
    expected_vault.push((6, 600, "post-recovery-6".to_owned()));
    wait_for_vault_parity(&nodes, "strict_vault", &expected_vault).await;

    // Unsafe recovery on `strict_override_vault/1` (quorum 3 cannot be met with 2 surviving
    // replicas): without override -> HTTP 409 with `requires_data_loss_override: true`.
    let (unsafe_status, unsafe_json) = http_post_strict_recovery(
        leader.runtime.clone(),
        serde_json::json!({
            "collection": "strict_override_vault",
            "range_id": 1,
            "allow_data_loss_override": false,
            "target_node_id": null,
            "reason": "attempt safe recovery while sa-east replica is unreachable"
        }),
    )
    .await;
    assert_eq!(
        unsafe_status, 409,
        "unsafe strict recovery without override must return HTTP 409: {unsafe_json}"
    );
    assert_eq!(
        unsafe_json["requires_data_loss_override"].as_bool(),
        Some(true),
        "HTTP 409 response must set requires_data_loss_override=true: {unsafe_json}"
    );
    sync_all_nodes(&nodes);
    assert_eq!(
        node_id_from_identity(
            range_snapshot(&leader.coordinator, "strict_override_vault", 1).owner()
        ),
        orig_owner_id,
        "refused unsafe recovery must leave ownership unchanged"
    );

    // Override with empty reason must be rejected (400 or 409, never 200).
    let (empty_reason_status, empty_reason_json) = http_post_strict_recovery(
        leader.runtime.clone(),
        serde_json::json!({
            "collection": "strict_override_vault",
            "range_id": 1,
            "allow_data_loss_override": true,
            "target_node_id": null,
            "reason": "   "
        }),
    )
    .await;
    assert!(
        empty_reason_status == 400 || empty_reason_status == 409,
        "data-loss override with empty reason must be rejected (400/409): \
         status={empty_reason_status}, body={empty_reason_json}"
    );

    // Override with `allow_data_loss_override: true` and non-empty `reason` succeeds (200).
    let (override_status, override_json) = http_post_strict_recovery(
        leader.runtime.clone(),
        serde_json::json!({
            "collection": "strict_override_vault",
            "range_id": 1,
            "allow_data_loss_override": true,
            "target_node_id": null,
            "reason": "operator emergency override: sa-east unreachable, authorize promotion"
        }),
    )
    .await;
    assert_eq!(
        override_status, 200,
        "overridden strict recovery with non-empty reason must return HTTP 200: {override_json}"
    );
    sync_all_nodes(&nodes);

    let override_after = range_snapshot(&leader.coordinator, "strict_override_vault", 1);
    let override_owner = node_id_from_identity(override_after.owner());
    assert_ne!(
        override_owner, orig_owner_id,
        "overridden recovery must promote a surviving replica"
    );
    assert!(
        override_after.epoch().value() > override_epoch_before,
        "overridden recovery must advance ownership epoch"
    );
    assert!(
        !leader
            .coordinator
            .strict_writes()
            .is_halted("strict_override_vault", 1),
        "overridden recovery must clear strict write halt"
    );

    let override_owner_idx = find_node_index(&nodes, &override_owner);
    let rt_override_check = nodes[override_owner_idx].runtime.clone();
    let override_rows = tokio::task::spawn_blocking(move || {
        query_vault_rows_routed(&rt_override_check, "strict_override_vault")
    })
    .await
    .expect("join post-override vault read");
    assert_eq!(
        override_rows, expected_override,
        "acknowledged pre-kill writes on strict_override_vault must survive forced promotion"
    );

    for node in nodes {
        node.kill_and_release().await;
    }
}
