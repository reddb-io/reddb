//! ADR 0089 Step 3 live multi-node E2E qualification suite:
//! 1. `step3_partitioned_queries_match_unpartitioned_reference_oracle_and_emit_range_trace`:
//!    3-node cluster vs standalone unpartitioned `RedDBRuntime` reference oracle
//!    with composite `LIST(region)` + `HASH(id)` partitioning, HTTP `POST /query`
//!    opt-in `range_trace` (body + header + opt-out omission), exact row-set
//!    parity, and strictly pruned range touch counts.
//! 2. `step3_explicit_colocation_aligns_ai_credits_tables_while_non_colocated_spreads`:
//!    Explicit co-location of `credit_holds` and `credit_ledger` onto
//!    `credit_accounts` across a 3-region cluster (`us-east`, `eu-west`,
//!    `ap-south`), asserting identical owner and hot-mirror replica sets per
//!    range while non-colocated `audit_events` spreads normally across regions.
//! 3. `step3_region_residency_policy_enforces_required_regions_and_fails_closed_on_impossible_placement`:
//!    Hierarchy (`database` / `collection` / `partition`) residency enforcement
//!    requiring `eu-west` and excluding `ap-south` on `eu_customers`, plus
//!    fail-closed rejection with zero ranges placed for impossible `sa-east`
//!    residency on `impossible_coll`.
//! 4. `step3_partition_routing_and_colocation_survive_owner_kill_and_restart`:
//!    Persistent 3-node cluster with partitioned and co-located tables, owner
//!    kill (`kill_and_release`), failover writes during outage, restart on the
//!    same persistent disk, convergence, and 100% intact row parity plus
//!    partition-pruned `range_trace` reads and post-restart co-location.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use reddb_server::api::RedDBOptions;
use reddb_server::auth::{AuthConfig, AuthStore};
use reddb_server::cluster::failure_domain::{FailureDomainMap, SpreadLevel};
use reddb_server::cluster::live_coordinator::node_id_from_identity;
use reddb_server::cluster::partitioning::{CompositePartitionScheme, PartitionLevel};
use reddb_server::cluster::placement_policy::PlacementPolicyLayer;
use reddb_server::cluster::{
    ClusterConfig, ClusterPeerInfo, CollectionId, LiveClusterCoordinator, RangeBounds,
};
use reddb_server::grpc::{GrpcServerOptions, RedDBGrpcServer};
use reddb_server::replication::supervisor::{SupervisorConfig, SupervisorMode, SupervisorNode};
use reddb_server::replication::{CommitPolicy, FailoverProfile};
use reddb_server::runtime::query_request::{PreparedRegistry, QueryRequest, QueryRequestExecutor};
use reddb_server::runtime::RedDBRuntime;
use reddb_server::server::RedDBServer;
use reddb_types::Value;

const DEFAULT_DATABASE: &str = "default";
const TEST_REGIONS: [&str; 3] = ["us-east", "eu-west", "ap-south"];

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

async fn http_query_json_with_retry(
    runtime: RedDBRuntime,
    sql: &str,
    range_trace: Option<bool>,
    extra_headers: &[(&str, &str)],
) -> serde_json::Value {
    let mut payload = serde_json::Map::new();
    payload.insert(
        "query".to_owned(),
        serde_json::Value::String(sql.to_owned()),
    );
    if let Some(flag) = range_trace {
        payload.insert("range_trace".to_owned(), serde_json::Value::Bool(flag));
    }
    let body = serde_json::Value::Object(payload).to_string();
    for attempt in 0..25usize {
        let (status, resp_body) =
            http_request_once(runtime.clone(), "POST", "/query", &body, extra_headers).await;
        if (status == 503 || status == 504) && attempt < 24 {
            tokio::time::sleep(Duration::from_millis(60)).await;
            continue;
        }
        assert_eq!(
            status, 200,
            "POST /query for `{sql}` returned status {status}: {resp_body}"
        );
        let parsed: serde_json::Value = serde_json::from_str(&resp_body)
            .unwrap_or_else(|err| panic!("invalid JSON response for `{sql}`: {err}: {resp_body}"));
        assert_eq!(
            parsed["ok"].as_bool(),
            Some(true),
            "query `{sql}` returned ok != true: {parsed}"
        );
        return parsed;
    }
    unreachable!("retry loop returns or panics")
}

fn region_set(regions: &[&str]) -> BTreeSet<String> {
    regions.iter().map(|r| (*r).to_owned()).collect()
}

fn node_region<'a>(domains: &'a BTreeMap<String, FailureDomainMap>, node_id: &str) -> &'a str {
    domains
        .get(node_id)
        .and_then(FailureDomainMap::region)
        .unwrap_or_else(|| panic!("missing region failure domain for node `{node_id}`"))
}

fn orders_composite_scheme() -> CompositePartitionScheme {
    let mut groups = BTreeMap::new();
    for region in TEST_REGIONS {
        groups.insert(region.to_owned(), vec![region.to_owned()]);
    }
    CompositePartitionScheme::new(vec![
        PartitionLevel::List {
            column: "region".to_owned(),
            groups,
            allow_default: false,
        },
        PartitionLevel::Hash {
            column: "id".to_owned(),
            bucket_count: 2,
        },
    ])
    .expect("valid composite LIST + HASH partition scheme")
}

type OrderRow = (i64, String, i64, String);

fn extract_order_rows_from_http(payload: &serde_json::Value) -> Vec<OrderRow> {
    let records = payload["result"]["records"]
        .as_array()
        .expect("result.records JSON array");
    let mut rows = Vec::with_capacity(records.len());
    for rec in records {
        let values = rec
            .get("values")
            .and_then(serde_json::Value::as_object)
            .expect("record.values JSON object");
        let id = values
            .get("id")
            .and_then(serde_json::Value::as_i64)
            .expect("order id i64");
        let region = values
            .get("region")
            .and_then(serde_json::Value::as_str)
            .expect("order region str")
            .to_owned();
        let amount = values
            .get("amount")
            .and_then(serde_json::Value::as_i64)
            .expect("order amount i64");
        let label = values
            .get("label")
            .and_then(serde_json::Value::as_str)
            .expect("order label str")
            .to_owned();
        rows.push((id, region, amount, label));
    }
    rows
}

fn extract_order_rows_from_runtime(runtime: &RedDBRuntime, sql: &str) -> Vec<OrderRow> {
    let res = exec_sql(runtime, sql).expect("oracle select query");
    let mut rows = Vec::with_capacity(res.result.records.len());
    for rec in &res.result.records {
        let id = val_as_i64(rec.get("id")).expect("oracle id");
        let region = match rec.get("region").expect("oracle region") {
            Value::Text(t) => t.to_string(),
            other => panic!("expected Value::Text for region, got {other:?}"),
        };
        let amount = val_as_i64(rec.get("amount")).expect("oracle amount");
        let label = match rec.get("label").expect("oracle label") {
            Value::Text(t) => t.to_string(),
            other => panic!("expected Value::Text for label, got {other:?}"),
        };
        rows.push((id, region, amount, label));
    }
    rows
}

fn verify_and_extract_touched_ranges(
    payload: &serde_json::Value,
    expected_collection: &str,
) -> (Vec<u64>, bool) {
    let trace = payload
        .get("range_trace")
        .unwrap_or_else(|| panic!("expected range_trace in response: {payload}"));
    let touched_ids: Vec<u64> = trace["touched_range_ids"]
        .as_array()
        .expect("range_trace.touched_range_ids array")
        .iter()
        .map(|v| v.as_u64().expect("range_id u64"))
        .collect();
    let has_scatter = trace["has_scatter"]
        .as_bool()
        .expect("range_trace.has_scatter bool");
    let touches = trace["touches"]
        .as_array()
        .expect("range_trace.touches array");
    assert!(
        !touches.is_empty(),
        "range_trace.touches must be non-empty for `{expected_collection}`: {trace}"
    );
    let mut ids_from_touches = BTreeSet::new();
    for touch in touches {
        assert_eq!(
            touch["collection"].as_str(),
            Some(expected_collection),
            "unexpected collection in RangeTouch: {touch}"
        );
        let rid = touch["range_id"].as_u64().expect("touch.range_id u64");
        let owner = touch["owner_id"].as_str().expect("touch.owner_id str");
        let epoch = touch["ownership_epoch"]
            .as_u64()
            .expect("touch.ownership_epoch u64");
        let kind = touch["kind"].as_str().expect("touch.kind str");
        assert!(!owner.is_empty(), "touch.owner_id must be non-empty");
        assert!(epoch >= 1, "touch.ownership_epoch must be >= 1");
        assert!(!kind.is_empty(), "touch.kind must be non-empty");
        ids_from_touches.insert(rid);
    }
    let expected_ids: Vec<u64> = ids_from_touches.into_iter().collect();
    assert_eq!(
        touched_ids, expected_ids,
        "touched_range_ids must match sorted unique range_ids from touches"
    );
    (touched_ids, has_scatter)
}

fn collection_range_layout(
    coord: &LiveClusterCoordinator,
    collection: &str,
) -> Vec<(String, BTreeSet<String>, RangeBounds)> {
    let coll_id = CollectionId::new(collection).expect("valid collection id");
    let snap = coord.catalog_snapshot();
    let mut ranges: Vec<_> = snap.ranges_for(&coll_id).collect();
    ranges.sort_by(|left, right| {
        left.bounds()
            .cmp(right.bounds())
            .then_with(|| left.range_id().cmp(&right.range_id()))
    });
    ranges
        .into_iter()
        .map(|range| {
            let owner = node_id_from_identity(range.owner());
            let mirrors: BTreeSet<String> = range
                .hot_mirror_replicas()
                .iter()
                .map(node_id_from_identity)
                .collect();
            (owner, mirrors, range.bounds().clone())
        })
        .collect()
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn step3_partitioned_queries_match_unpartitioned_reference_oracle_and_emit_range_trace() {
    let dir = tempfile::tempdir().expect("tempdir");
    let specs = [
        ("n1", "region=us-east,zone=us-east-a,host=h1,disk=d1"),
        ("n2", "region=eu-west,zone=eu-west-a,host=h2,disk=d2"),
        ("n3", "region=ap-south,zone=ap-south-a,host=h3,disk=d3"),
    ];
    let (nodes, _, _) = boot_regional_cluster(
        dir.path(),
        "step3-partition-oracle-cluster",
        &specs,
        Some(SpreadLevel::Region),
        3,
        6,
        10_000,
    )
    .await;

    let scheme = orders_composite_scheme();
    for node in &nodes {
        node.coordinator
            .register_collection_partition_scheme("orders", scheme.clone())
            .expect("register orders partition scheme");
    }

    let oracle = RedDBRuntime::in_memory().expect("standalone reference oracle runtime");
    let create_sql =
        "CREATE TABLE orders (id INT PRIMARY KEY, region TEXT, amount INT, label TEXT)";
    exec_sql(&oracle, create_sql).expect("create oracle orders");

    let rt0 = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || {
        exec_sql(&rt0, create_sql).expect("create cluster orders");
    })
    .await
    .expect("join create orders");

    sync_all_nodes(&nodes);
    for node in &nodes {
        if node
            .coordinator
            .partition_catalog()
            .read()
            .collection_ranges("orders")
            .is_none()
        {
            node.coordinator
                .register_collection_partition_scheme("orders", scheme.clone())
                .expect("ensure orders partition ranges registered");
        }
    }

    let mut insert_sqls = Vec::with_capacity(18);
    for id in 1..=18i64 {
        let region = TEST_REGIONS[usize::try_from((id - 1) % 3).expect("region index")];
        let amount = id * 100;
        let label = format!("ord-{region}-{id}");
        let sql = format!(
            "INSERT INTO orders (id, region, amount, label) \
             VALUES ({id}, '{region}', {amount}, '{label}')"
        );
        exec_sql(&oracle, &sql).expect("seed oracle row");
        insert_sqls.push(sql);
    }
    let rt_seed = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || {
        for sql in &insert_sqls {
            exec_sql_with_retry(&rt_seed, sql);
        }
    })
    .await
    .expect("join cluster seed writes");

    sync_all_nodes(&nodes);
    let orders_coll = CollectionId::new("orders").expect("orders coll");
    let total_ranges = nodes[0]
        .coordinator
        .catalog_snapshot()
        .ranges_for(&orders_coll)
        .count();
    assert!(
        total_ranges >= 3,
        "orders must span multiple physical ranges, got {total_ranges}"
    );

    // 1. Opt-out / default requests omit `range_trace` while preserving full row parity.
    let full_sql = "SELECT id, region, amount, label FROM orders ORDER BY id";
    let oracle_full = extract_order_rows_from_runtime(&oracle, full_sql);
    assert_eq!(oracle_full.len(), 18, "oracle must hold all 18 rows");

    let opt_out =
        http_query_json_with_retry(nodes[0].runtime.clone(), full_sql, Some(false), &[]).await;
    assert!(
        opt_out.get("range_trace").is_none(),
        "range_trace must be omitted when range_trace=false: {opt_out}"
    );
    assert_eq!(extract_order_rows_from_http(&opt_out), oracle_full);

    let point_sql = "SELECT id, region, amount, label FROM orders WHERE id = 7";
    let oracle_point = extract_order_rows_from_runtime(&oracle, point_sql);
    assert_eq!(oracle_point.len(), 1, "oracle must hold row id=7");

    let default_point =
        http_query_json_with_retry(nodes[0].runtime.clone(), point_sql, None, &[]).await;
    assert!(
        default_point.get("range_trace").is_none(),
        "range_trace must be omitted by default: {default_point}"
    );
    assert_eq!(extract_order_rows_from_http(&default_point), oracle_point);

    // 2. Full scatter with range_trace=true consults every range and matches oracle row-for-row.
    let full_traced =
        http_query_json_with_retry(nodes[0].runtime.clone(), full_sql, Some(true), &[]).await;
    assert_eq!(extract_order_rows_from_http(&full_traced), oracle_full);
    let (full_touched, full_has_scatter) =
        verify_and_extract_touched_ranges(&full_traced, "orders");
    assert_eq!(
        full_touched.len(),
        total_ranges,
        "full scatter must consult all {total_ranges} ranges: {full_touched:?}"
    );
    assert!(
        full_has_scatter,
        "unbounded full scatter must set has_scatter=true"
    );

    // 3. Point lookup by PK with body flag and via X-RedDB-Range-Trace header.
    let point_traced =
        http_query_json_with_retry(nodes[0].runtime.clone(), point_sql, Some(true), &[]).await;
    assert_eq!(extract_order_rows_from_http(&point_traced), oracle_point);
    let (point_touched, _) = verify_and_extract_touched_ranges(&point_traced, "orders");
    assert!(
        !point_touched.is_empty() && point_touched.len() < full_touched.len(),
        "point lookup must touch strictly fewer ranges than full scatter: \
         point={point_touched:?}, full={full_touched:?}"
    );

    let header_traced = http_query_json_with_retry(
        nodes[1].runtime.clone(),
        point_sql,
        None,
        &[("X-RedDB-Range-Trace", "true")],
    )
    .await;
    assert_eq!(extract_order_rows_from_http(&header_traced), oracle_point);
    let (header_touched, _) = verify_and_extract_touched_ranges(&header_traced, "orders");
    assert_eq!(
        header_touched, point_touched,
        "X-RedDB-Range-Trace header must produce identical touched ranges"
    );

    // 4. Partition-pruned LIST scan (`WHERE region = 'eu-west'`) from a non-seed node.
    let eu_sql =
        "SELECT id, region, amount, label FROM orders WHERE region = 'eu-west' ORDER BY id";
    let oracle_eu = extract_order_rows_from_runtime(&oracle, eu_sql);
    assert_eq!(oracle_eu.len(), 6, "oracle must hold 6 eu-west rows");

    let eu_traced =
        http_query_json_with_retry(nodes[1].runtime.clone(), eu_sql, Some(true), &[]).await;
    assert_eq!(extract_order_rows_from_http(&eu_traced), oracle_eu);
    let (eu_touched, _) = verify_and_extract_touched_ranges(&eu_traced, "orders");
    assert!(
        !eu_touched.is_empty() && eu_touched.len() < full_touched.len(),
        "LIST-pruned query must consult strictly fewer ranges than full scatter: \
         eu={eu_touched:?}, full={full_touched:?}"
    );

    // 5. Partition-pruned LIST + secondary range predicate.
    let us_filtered_sql = "SELECT id, region, amount, label FROM orders \
                           WHERE region = 'us-east' AND amount >= 700 ORDER BY id";
    let oracle_us_filtered = extract_order_rows_from_runtime(&oracle, us_filtered_sql);
    assert_eq!(
        oracle_us_filtered.len(),
        4,
        "oracle must hold 4 us-east rows with amount >= 700"
    );
    let us_filtered_traced =
        http_query_json_with_retry(nodes[2].runtime.clone(), us_filtered_sql, Some(true), &[])
            .await;
    assert_eq!(
        extract_order_rows_from_http(&us_filtered_traced),
        oracle_us_filtered
    );
    let (us_touched, _) = verify_and_extract_touched_ranges(&us_filtered_traced, "orders");
    assert!(
        !us_touched.is_empty() && us_touched.len() < full_touched.len(),
        "pruned us-east filtered scan must consult strictly fewer ranges than full scatter: \
         us={us_touched:?}, full={full_touched:?}"
    );

    // 6. Composite LIST + HASH exact lookup (`WHERE region = 'eu-west' AND id = 2`).
    let composite_sql =
        "SELECT id, region, amount, label FROM orders WHERE region = 'eu-west' AND id = 2";
    let oracle_composite = extract_order_rows_from_runtime(&oracle, composite_sql);
    assert_eq!(oracle_composite.len(), 1);
    let composite_traced =
        http_query_json_with_retry(nodes[0].runtime.clone(), composite_sql, Some(true), &[]).await;
    assert_eq!(
        extract_order_rows_from_http(&composite_traced),
        oracle_composite
    );
    let (composite_touched, _) = verify_and_extract_touched_ranges(&composite_traced, "orders");
    assert_eq!(
        composite_touched.len(),
        1,
        "composite LIST + HASH lookup must hit exactly 1 range: {composite_touched:?}"
    );

    // 7. Non-partition-key filter safely falls back to full scatter with exact oracle parity.
    let non_part_sql =
        "SELECT id, region, amount, label FROM orders WHERE amount >= 1000 ORDER BY id";
    let oracle_non_part = extract_order_rows_from_runtime(&oracle, non_part_sql);
    assert_eq!(oracle_non_part.len(), 9);
    let non_part_traced =
        http_query_json_with_retry(nodes[0].runtime.clone(), non_part_sql, Some(true), &[]).await;
    assert_eq!(
        extract_order_rows_from_http(&non_part_traced),
        oracle_non_part
    );
    let (non_part_touched, _) = verify_and_extract_touched_ranges(&non_part_traced, "orders");
    assert_eq!(
        non_part_touched.len(),
        total_ranges,
        "non-partition predicate must fall back safely to all {total_ranges} ranges"
    );

    let _ = oracle.graceful_shutdown(false);
    for node in nodes {
        node.kill_and_release().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn step3_explicit_colocation_aligns_ai_credits_tables_while_non_colocated_spreads() {
    let dir = tempfile::tempdir().expect("tempdir");
    let specs = [
        ("n1", "region=us-east,zone=us-east-a,host=h1,disk=d1"),
        ("n2", "region=eu-west,zone=eu-west-a,host=h2,disk=d2"),
        ("n3", "region=ap-south,zone=ap-south-a,host=h3,disk=d3"),
    ];
    // RF=2 with 4 ranges across 3 regions makes owner+mirror alignment non-trivial.
    let (nodes, _, domains) = boot_regional_cluster(
        dir.path(),
        "step3-colocation-cluster",
        &specs,
        Some(SpreadLevel::Region),
        2,
        4,
        10_000,
    )
    .await;

    let shared_policy = PlacementPolicyLayer {
        replica_regions: Some(region_set(&TEST_REGIONS)),
        min_replicas: Some(2),
        min_regions: Some(2),
        spread_key: Some("region".to_owned()),
        ..PlacementPolicyLayer::default()
    };

    for node in &nodes {
        for coll in ["credit_accounts", "credit_holds", "credit_ledger"] {
            node.coordinator
                .configure_collection_placement_policy(
                    DEFAULT_DATABASE,
                    coll,
                    shared_policy.clone(),
                )
                .expect("configure shared credit placement policy");
        }
        node.coordinator
            .configure_collection_colocation(DEFAULT_DATABASE, "credit_holds", "credit_accounts")
            .expect("colocate credit_holds with credit_accounts");
        node.coordinator
            .configure_collection_colocation(DEFAULT_DATABASE, "credit_ledger", "credit_accounts")
            .expect("colocate credit_ledger with credit_accounts");

        // Reject co-location cycles fail-closed.
        let cycle_err = node
            .coordinator
            .configure_collection_colocation(DEFAULT_DATABASE, "credit_accounts", "credit_holds")
            .expect_err("colocation cycle must fail closed");
        assert!(
            !cycle_err.to_string().is_empty(),
            "cycle error must carry diagnostic message"
        );
    }

    {
        let policies = nodes[0].coordinator.placement_policies().read();
        assert_eq!(
            policies.colocate_with(DEFAULT_DATABASE, "credit_holds"),
            Some("credit_accounts")
        );
        assert_eq!(
            policies
                .resolve_colocation_root(DEFAULT_DATABASE, "credit_ledger")
                .expect("resolve colocation root"),
            Some("credit_accounts".to_owned())
        );
    }

    // Place parent first, then co-located children, then unrelated collection.
    let leader = find_leader(&nodes);
    leader
        .coordinator
        .ensure_collection_placed("credit_accounts", "account_id")
        .await
        .expect("place credit_accounts");
    leader
        .coordinator
        .ensure_collection_placed("credit_holds", "account_id")
        .await
        .expect("place credit_holds");
    leader
        .coordinator
        .ensure_collection_placed("credit_ledger", "account_id")
        .await
        .expect("place credit_ledger");
    leader
        .coordinator
        .ensure_collection_placed("audit_events", "event_id")
        .await
        .expect("place audit_events");

    sync_all_nodes(&nodes);

    let accounts_layout = collection_range_layout(&leader.coordinator, "credit_accounts");
    let holds_layout = collection_range_layout(&leader.coordinator, "credit_holds");
    let ledger_layout = collection_range_layout(&leader.coordinator, "credit_ledger");
    let audit_layout = collection_range_layout(&leader.coordinator, "audit_events");

    assert_eq!(
        accounts_layout.len(),
        4,
        "credit_accounts must have 4 ranges"
    );
    assert_eq!(
        holds_layout, accounts_layout,
        "every range of credit_holds must share exact owner, hot-mirror replica set, and bounds \
         with credit_accounts"
    );
    assert_eq!(
        ledger_layout, accounts_layout,
        "every range of credit_ledger must share exact owner, hot-mirror replica set, and bounds \
         with credit_accounts"
    );

    // Verify per-key routing parity across all 3 co-located tables on every cluster node.
    let accounts_id = CollectionId::new("credit_accounts").expect("accounts id");
    let holds_id = CollectionId::new("credit_holds").expect("holds id");
    let ledger_id = CollectionId::new("credit_ledger").expect("ledger id");
    for node in &nodes {
        let snap = node.coordinator.catalog_snapshot();
        for account_id in 1..=24i64 {
            let key = account_id.to_string();
            let acc_r = snap
                .route_shard_key(&accounts_id, key.as_bytes())
                .expect("route credit_accounts");
            let hold_r = snap
                .route_shard_key(&holds_id, key.as_bytes())
                .expect("route credit_holds");
            let led_r = snap
                .route_shard_key(&ledger_id, key.as_bytes())
                .expect("route credit_ledger");
            assert_eq!(
                hold_r.owner(),
                acc_r.owner(),
                "account_id={account_id} credit_holds owner mismatch on {}",
                node.node_id
            );
            assert_eq!(
                led_r.owner(),
                acc_r.owner(),
                "account_id={account_id} credit_ledger owner mismatch on {}",
                node.node_id
            );
            let acc_mirrors: BTreeSet<String> = acc_r
                .hot_mirror_replicas()
                .iter()
                .map(node_id_from_identity)
                .collect();
            let hold_mirrors: BTreeSet<String> = hold_r
                .hot_mirror_replicas()
                .iter()
                .map(node_id_from_identity)
                .collect();
            let led_mirrors: BTreeSet<String> = led_r
                .hot_mirror_replicas()
                .iter()
                .map(node_id_from_identity)
                .collect();
            assert_eq!(hold_mirrors, acc_mirrors);
            assert_eq!(led_mirrors, acc_mirrors);
        }
    }

    // Verify unrelated `audit_events` spreads normally across all 3 regions at RF=2.
    assert_eq!(audit_layout.len(), 4, "audit_events must have 4 ranges");
    let mut audit_owners = BTreeSet::new();
    for (owner, mirrors, _) in &audit_layout {
        assert_eq!(1 + mirrors.len(), 2, "audit_events range must retain RF=2");
        audit_owners.insert(owner.clone());
        let mut copy_regions = BTreeSet::new();
        copy_regions.insert(node_region(&domains, owner));
        for mirror in mirrors {
            copy_regions.insert(node_region(&domains, mirror));
        }
        assert_eq!(
            copy_regions.len(),
            2,
            "audit_events copies must spread across 2 distinct regions"
        );
    }
    assert_eq!(
        audit_owners.len(),
        3,
        "audit_events owners should spread across all 3 regional nodes: {audit_owners:?}"
    );

    for node in nodes {
        node.kill_and_release().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn step3_region_residency_policy_enforces_required_regions_and_fails_closed_on_impossible_placement(
) {
    let dir = tempfile::tempdir().expect("tempdir");
    let specs = [
        ("n1", "region=us-east,zone=us-east-a,host=h1,disk=d1"),
        ("n2", "region=eu-west,zone=eu-west-a,host=h2,disk=d2"),
        ("n3", "region=ap-south,zone=ap-south-a,host=h3,disk=d3"),
    ];
    let (nodes, _, domains) = boot_regional_cluster(
        dir.path(),
        "step3-residency-cluster",
        &specs,
        Some(SpreadLevel::Region),
        2,
        3,
        10_000,
    )
    .await;

    // Database-level default (`min_replicas = 2`) plus hierarchy widening guard check.
    let db_default = PlacementPolicyLayer {
        min_replicas: Some(2),
        spread_key: Some("region".to_owned()),
        ..PlacementPolicyLayer::default()
    };
    let eu_only_db = PlacementPolicyLayer {
        owner_regions: Some(region_set(&["eu-west"])),
        replica_regions: Some(region_set(&["eu-west"])),
        ..PlacementPolicyLayer::default()
    };
    let illegal_widening = PlacementPolicyLayer {
        replica_regions: Some(region_set(&["eu-west", "ap-south"])),
        ..PlacementPolicyLayer::default()
    };

    // Collection policy requiring `eu-west` and excluding `ap-south` via allowlist.
    let eu_customers_policy = PlacementPolicyLayer {
        owner_regions: Some(region_set(&["eu-west"])),
        replica_regions: Some(region_set(&["eu-west", "us-east"])),
        required_regions: Some(region_set(&["eu-west"])),
        fixed_home: Some("eu-west".to_owned()),
        min_replicas: Some(2),
        min_regions: Some(2),
        spread_key: Some("region".to_owned()),
        ..PlacementPolicyLayer::default()
    };
    let eu_partition_override = PlacementPolicyLayer {
        owner_regions: Some(region_set(&["eu-west"])),
        fixed_home: Some("eu-west".to_owned()),
        ..PlacementPolicyLayer::default()
    };

    for node in &nodes {
        node.coordinator
            .configure_database_placement_policy(DEFAULT_DATABASE, db_default.clone())
            .expect("configure default database policy");
        node.coordinator
            .configure_collection_placement_policy(
                DEFAULT_DATABASE,
                "eu_customers",
                eu_customers_policy.clone(),
            )
            .expect("configure eu_customers residency policy");
        node.coordinator
            .configure_partition_placement_policy(
                DEFAULT_DATABASE,
                "eu_customers",
                "eu-west",
                eu_partition_override.clone(),
            )
            .expect("configure eu_customers partition override");

        // Verify narrowing-only hierarchy refuses widening on a restricted database.
        node.coordinator
            .configure_database_placement_policy("eu_strict_db", eu_only_db.clone())
            .expect("configure eu_strict_db policy");
        let widen_err = node
            .coordinator
            .configure_collection_placement_policy(
                "eu_strict_db",
                "leaked_table",
                illegal_widening.clone(),
            )
            .expect_err("widening replica_regions beyond database residency must fail closed");
        assert!(
            !widen_err.to_string().is_empty(),
            "widening rejection must return explicit error"
        );
    }

    // Place `eu_customers` via DDL and verify every single range honors `eu-west` residency,
    // NEVER touches `ap-south`, and serves live reads/writes cleanly.
    let rt_eu = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || {
        exec_sql(
            &rt_eu,
            "CREATE TABLE eu_customers (customer_id INT PRIMARY KEY, name TEXT)",
        )
        .expect("create eu_customers under valid residency policy");
        for cid in 1..=6i64 {
            exec_sql_with_retry(
                &rt_eu,
                &format!(
                    "INSERT INTO eu_customers (customer_id, name) VALUES ({cid}, 'eu-cust-{cid}')"
                ),
            );
        }
    })
    .await
    .expect("join eu_customers seed writes");
    sync_all_nodes(&nodes);

    let eu_count = http_query_json_with_retry(
        nodes[1].runtime.clone(),
        "SELECT customer_id, name FROM eu_customers ORDER BY customer_id",
        Some(false),
        &[],
    )
    .await;
    assert_eq!(
        eu_count["record_count"].as_u64(),
        Some(6),
        "all 6 eu_customers rows must be readable under eu-west residency"
    );

    let leader = find_leader(&nodes);

    let eu_coll = CollectionId::new("eu_customers").expect("eu_customers id");
    for node in &nodes {
        let snap = node.coordinator.catalog_snapshot();
        let ranges: Vec<_> = snap.ranges_for(&eu_coll).collect();
        assert_eq!(
            ranges.len(),
            3,
            "eu_customers must have 3 placed ranges on {}",
            node.node_id
        );
        for range in ranges {
            let owner_id = node_id_from_identity(range.owner());
            let owner_region = node_region(&domains, &owner_id);
            let mut regions = BTreeSet::new();
            regions.insert(owner_region);
            for mirror in range.hot_mirror_replicas() {
                let mirror_id = node_id_from_identity(mirror);
                regions.insert(node_region(&domains, &mirror_id));
            }
            assert_eq!(
                owner_region,
                "eu-west",
                "eu_customers range {} owner must reside in fixed_home eu-west, got {owner_region}",
                range.range_id().value()
            );
            assert!(
                regions.contains("eu-west"),
                "eu_customers range {} must cover required region eu-west: {regions:?}",
                range.range_id().value()
            );
            assert!(
                !regions.contains("ap-south"),
                "eu_customers range {} must NEVER touch excluded region ap-south: {regions:?}",
                range.range_id().value()
            );
            assert_eq!(
                1 + range.hot_mirror_replicas().len(),
                2,
                "eu_customers range {} must have RF=2",
                range.range_id().value()
            );
        }
    }

    // Configure an impossible policy requiring non-existent region `sa-east` and verify
    // placement fails closed with ZERO ranges placed across the entire cluster.
    let impossible_policy = PlacementPolicyLayer {
        replica_regions: Some(region_set(&["sa-east", "eu-west"])),
        required_regions: Some(region_set(&["sa-east"])),
        min_replicas: Some(2),
        min_regions: Some(2),
        spread_key: Some("region".to_owned()),
        ..PlacementPolicyLayer::default()
    };

    let mut rejected_at_config = false;
    for node in &nodes {
        if let Err(err) = node.coordinator.configure_collection_placement_policy(
            DEFAULT_DATABASE,
            "impossible_coll",
            impossible_policy.clone(),
        ) {
            assert!(
                !err.to_string().is_empty(),
                "impossible policy config rejection must explain why"
            );
            rejected_at_config = true;
        }
    }

    if !rejected_at_config {
        let place_err = leader
            .coordinator
            .ensure_collection_placed("impossible_coll", "id")
            .await
            .expect_err("impossible sa-east residency must fail closed during placement");
        let msg = place_err.to_string();
        assert!(
            !msg.is_empty(),
            "impossible placement error must be explicit"
        );
    }

    sync_all_nodes(&nodes);
    let impossible_coll = CollectionId::new("impossible_coll").expect("impossible_coll id");
    for node in &nodes {
        assert_eq!(
            node.coordinator
                .catalog_snapshot()
                .ranges_for(&impossible_coll)
                .count(),
            0,
            "impossible_coll must have ZERO placed ranges on {}",
            node.node_id
        );
    }

    for node in nodes {
        node.kill_and_release().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn step3_partition_routing_and_colocation_survive_owner_kill_and_restart() {
    let dir = tempfile::tempdir().expect("tempdir");
    let specs = [
        ("n1", "region=us-east,zone=us-east-a,host=h1,disk=d1"),
        ("n2", "region=eu-west,zone=eu-west-a,host=h2,disk=d2"),
        ("n3", "region=ap-south,zone=ap-south-a,host=h3,disk=d3"),
    ];
    let (mut nodes, peers, domains) = boot_regional_cluster(
        dir.path(),
        "step3-kill-restart-cluster",
        &specs,
        Some(SpreadLevel::Region),
        3,
        6,
        700,
    )
    .await;

    let scheme = orders_composite_scheme();
    let rf3_policy = PlacementPolicyLayer {
        replica_regions: Some(region_set(&TEST_REGIONS)),
        min_replicas: Some(3),
        min_regions: Some(3),
        spread_key: Some("region".to_owned()),
        ..PlacementPolicyLayer::default()
    };

    for node in &nodes {
        node.coordinator
            .configure_collection_placement_policy(DEFAULT_DATABASE, "orders", rf3_policy.clone())
            .expect("configure orders policy");
        node.coordinator
            .configure_collection_placement_policy(
                DEFAULT_DATABASE,
                "order_items",
                rf3_policy.clone(),
            )
            .expect("configure order_items policy");
        node.coordinator
            .configure_collection_colocation(DEFAULT_DATABASE, "order_items", "orders")
            .expect("colocate order_items with orders");
        node.coordinator
            .register_collection_partition_scheme("orders", scheme.clone())
            .expect("register orders partition scheme");
        node.coordinator
            .register_collection_partition_scheme("order_items", scheme.clone())
            .expect("register order_items partition scheme");
    }

    let rt0 = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || {
        exec_sql(
            &rt0,
            "CREATE TABLE orders (id INT PRIMARY KEY, region TEXT, amount INT, label TEXT)",
        )
        .expect("create orders");
        exec_sql(
            &rt0,
            "CREATE TABLE order_items (id INT PRIMARY KEY, region TEXT, amount INT, label TEXT)",
        )
        .expect("create order_items");
    })
    .await
    .expect("join table creation");

    sync_all_nodes(&nodes);
    for node in &nodes {
        if node
            .coordinator
            .partition_catalog()
            .read()
            .collection_ranges("orders")
            .is_none()
        {
            node.coordinator
                .register_collection_partition_scheme("orders", scheme.clone())
                .expect("ensure orders partition ranges");
        }
    }

    // Confirm pre-kill co-location alignment between `orders` and `order_items`.
    let orders_layout_before = collection_range_layout(&nodes[0].coordinator, "orders");
    let items_layout_before = collection_range_layout(&nodes[0].coordinator, "order_items");
    assert!(
        orders_layout_before.len() >= 3,
        "orders must have >= 3 ranges before kill"
    );
    assert_eq!(
        items_layout_before, orders_layout_before,
        "order_items must be co-located with orders before kill"
    );

    let mut expected_orders = Vec::new();
    let mut expected_items = Vec::new();
    let mut seed_sqls = Vec::new();
    for id in 1..=18i64 {
        let region = TEST_REGIONS[usize::try_from((id - 1) % 3).expect("region index")];
        let amount = id * 50;
        let order_label = format!("pre-ord-{region}-{id}");
        let item_label = format!("pre-item-{region}-{id}");
        expected_orders.push((id, region.to_owned(), amount, order_label.clone()));
        expected_items.push((id, region.to_owned(), amount + 1, item_label.clone()));
        seed_sqls.push(format!(
            "INSERT INTO orders (id, region, amount, label) \
             VALUES ({id}, '{region}', {amount}, '{order_label}')"
        ));
        seed_sqls.push(format!(
            "INSERT INTO order_items (id, region, amount, label) \
             VALUES ({id}, '{region}', {}, '{item_label}')",
            amount + 1
        ));
    }

    let rt_seed = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || {
        for sql in &seed_sqls {
            exec_sql_with_retry(&rt_seed, sql);
        }
    })
    .await
    .expect("join pre-kill seed writes");

    let full_orders_sql = "SELECT id, region, amount, label FROM orders ORDER BY id";
    let eu_orders_sql =
        "SELECT id, region, amount, label FROM orders WHERE region = 'eu-west' ORDER BY id";
    let full_items_sql = "SELECT id, region, amount, label FROM order_items ORDER BY id";

    let pre_full =
        http_query_json_with_retry(nodes[0].runtime.clone(), full_orders_sql, Some(true), &[])
            .await;
    assert_eq!(extract_order_rows_from_http(&pre_full), expected_orders);
    let (pre_full_touched, _) = verify_and_extract_touched_ranges(&pre_full, "orders");

    let pre_eu =
        http_query_json_with_retry(nodes[0].runtime.clone(), eu_orders_sql, Some(true), &[]).await;
    let expected_pre_eu: Vec<OrderRow> = expected_orders
        .iter()
        .filter(|r| r.1 == "eu-west")
        .cloned()
        .collect();
    assert_eq!(extract_order_rows_from_http(&pre_eu), expected_pre_eu);
    let (pre_eu_touched, _) = verify_and_extract_touched_ranges(&pre_eu, "orders");
    assert!(
        !pre_eu_touched.is_empty() && pre_eu_touched.len() < pre_full_touched.len(),
        "pre-kill pruned eu-west query must consult strictly fewer ranges than full scatter"
    );

    // Choose a node that owns at least 1 range of `orders` and kill it cleanly.
    let orders_coll = CollectionId::new("orders").expect("orders coll");
    let victim_idx = nodes
        .iter()
        .position(|n| {
            !n.supervisor.is_control_leader()
                && n.coordinator
                    .catalog_snapshot()
                    .ranges_for(&orders_coll)
                    .any(|r| node_id_from_identity(r.owner()) == n.node_id)
        })
        .or_else(|| {
            nodes.iter().position(|n| {
                n.coordinator
                    .catalog_snapshot()
                    .ranges_for(&orders_coll)
                    .any(|r| node_id_from_identity(r.owner()) == n.node_id)
            })
        })
        .expect("at least one node owns an orders range");

    let victim = nodes.remove(victim_idx);
    let victim_id = victim.node_id.clone();
    let victim_port = victim.grpc_port;
    let victim_path = victim.db_path.clone();
    victim.kill_and_release().await;

    // Wait for surviving 2 nodes to hold leadership and fail over ranges owned by `victim_id`.
    wait_for_cluster_ready(&nodes, 1).await;
    let items_coll = CollectionId::new("order_items").expect("order_items coll");
    let failover_deadline = Instant::now() + Duration::from_secs(12);
    while Instant::now() < failover_deadline {
        sync_all_nodes(&nodes);
        let leader = find_leader(&nodes);
        let snap = leader.coordinator.catalog_snapshot();
        let any_owned_by_victim = snap
            .ranges_for(&orders_coll)
            .chain(snap.ranges_for(&items_coll))
            .any(|r| node_id_from_identity(r.owner()) == victim_id);
        if !any_owned_by_victim {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // Write additional rows across all 3 partitions while the killed owner is down.
    let mut outage_sqls = Vec::new();
    for id in 19..=24i64 {
        let region = TEST_REGIONS[usize::try_from((id - 1) % 3).expect("region index")];
        let amount = id * 50;
        let order_label = format!("outage-ord-{region}-{id}");
        let item_label = format!("outage-item-{region}-{id}");
        expected_orders.push((id, region.to_owned(), amount, order_label.clone()));
        expected_items.push((id, region.to_owned(), amount + 1, item_label.clone()));
        outage_sqls.push(format!(
            "INSERT INTO orders (id, region, amount, label) \
             VALUES ({id}, '{region}', {amount}, '{order_label}')"
        ));
        outage_sqls.push(format!(
            "INSERT INTO order_items (id, region, amount, label) \
             VALUES ({id}, '{region}', {}, '{item_label}')",
            amount + 1
        ));
    }
    let rt_surv = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || {
        for sql in &outage_sqls {
            exec_sql_with_retry(&rt_surv, sql);
        }
    })
    .await
    .expect("join outage writes");

    // Restart the killed node on its exact persistent disk path and port.
    let listener = bind_tcp_with_retry(victim_port).await;
    let restarted = boot_single_node(NodeBootParams {
        cluster_id: "step3-kill-restart-cluster".to_owned(),
        node_id: victim_id.clone(),
        grpc_port: victim_port,
        listener,
        db_path: victim_path,
        peers,
        domains,
        spread_key: Some(SpreadLevel::Region),
        replication_factor: 3,
        ranges_per_collection: 6,
        commit_policy: CommitPolicy::Quorum,
        failover_unreachable_ms: 700,
        lease_window_ms: 2_500,
        lease_safety_margin_ms: 2_200,
    })
    .await;
    nodes.push(restarted);

    wait_for_cluster_ready(&nodes, 2).await;
    wait_for_data_ready(&nodes).await;
    sync_all_nodes(&nodes);

    // Reapply in-memory policies and partition scheme across all coordinators after restart.
    for node in &nodes {
        node.coordinator
            .configure_collection_placement_policy(DEFAULT_DATABASE, "orders", rf3_policy.clone())
            .expect("reapply orders policy");
        node.coordinator
            .configure_collection_placement_policy(
                DEFAULT_DATABASE,
                "order_items",
                rf3_policy.clone(),
            )
            .expect("reapply order_items policy");
        node.coordinator
            .configure_collection_placement_policy(
                DEFAULT_DATABASE,
                "order_payments",
                rf3_policy.clone(),
            )
            .expect("configure order_payments policy");
        node.coordinator
            .configure_collection_colocation(DEFAULT_DATABASE, "order_items", "orders")
            .expect("reapply order_items colocation");
        node.coordinator
            .configure_collection_colocation(DEFAULT_DATABASE, "order_payments", "orders")
            .expect("colocate order_payments with orders");
        node.coordinator
            .register_collection_partition_scheme("orders", scheme.clone())
            .expect("reapply orders partition scheme");
        node.coordinator
            .register_collection_partition_scheme("order_items", scheme.clone())
            .expect("reapply order_items partition scheme");
        node.coordinator
            .register_collection_partition_scheme("order_payments", scheme.clone())
            .expect("register order_payments partition scheme");
    }

    // Verify 100% row parity AND partition-pruned range_trace reads from BOTH a surviving
    // node and the restarted node.
    let restarted_idx = nodes
        .iter()
        .position(|n| n.node_id == victim_id)
        .expect("restarted victim present");
    let survivor_idx = usize::from(restarted_idx == 0);

    let expected_eu_all: Vec<OrderRow> = expected_orders
        .iter()
        .filter(|r| r.1 == "eu-west")
        .cloned()
        .collect();
    let expected_ap_all: Vec<OrderRow> = expected_orders
        .iter()
        .filter(|r| r.1 == "ap-south")
        .cloned()
        .collect();
    let ap_orders_sql =
        "SELECT id, region, amount, label FROM orders WHERE region = 'ap-south' ORDER BY id";

    for idx in [survivor_idx, restarted_idx] {
        let rt = nodes[idx].runtime.clone();
        let node_label = nodes[idx].node_id.clone();

        let post_full =
            http_query_json_with_retry(rt.clone(), full_orders_sql, Some(true), &[]).await;
        assert_eq!(
            extract_order_rows_from_http(&post_full),
            expected_orders,
            "full orders parity failed on {node_label} after kill+restart"
        );
        let (post_full_touched, _) = verify_and_extract_touched_ranges(&post_full, "orders");

        let post_eu = http_query_json_with_retry(rt.clone(), eu_orders_sql, Some(true), &[]).await;
        assert_eq!(
            extract_order_rows_from_http(&post_eu),
            expected_eu_all,
            "pruned eu-west parity failed on {node_label} after kill+restart"
        );
        let (post_eu_touched, _) = verify_and_extract_touched_ranges(&post_eu, "orders");
        assert!(
            !post_eu_touched.is_empty() && post_eu_touched.len() < post_full_touched.len(),
            "post-restart eu-west scan on {node_label} must prune ranges: \
             eu={post_eu_touched:?}, full={post_full_touched:?}"
        );

        let post_ap = http_query_json_with_retry(rt.clone(), ap_orders_sql, Some(true), &[]).await;
        assert_eq!(
            extract_order_rows_from_http(&post_ap),
            expected_ap_all,
            "pruned ap-south parity failed on {node_label} after kill+restart"
        );
        let (post_ap_touched, _) = verify_and_extract_touched_ranges(&post_ap, "orders");
        assert!(
            !post_ap_touched.is_empty() && post_ap_touched.len() < post_full_touched.len(),
            "post-restart ap-south scan on {node_label} must prune ranges: \
             ap={post_ap_touched:?}, full={post_full_touched:?}"
        );

        let post_items =
            http_query_json_with_retry(rt.clone(), full_items_sql, Some(false), &[]).await;
        assert!(
            post_items.get("range_trace").is_none(),
            "range_trace=false must omit trace on {node_label}"
        );
        assert_eq!(
            extract_order_rows_from_http(&post_items),
            expected_items,
            "order_items parity failed on {node_label} after kill+restart"
        );
    }

    // Placing a new co-located table after kill+restart aligns cleanly with the live
    // post-failover owners and hot mirrors of `orders`.
    let post_leader = find_leader(&nodes);
    post_leader
        .coordinator
        .ensure_collection_placed("order_payments", "id")
        .await
        .expect("place order_payments co-located with orders after restart");
    sync_all_nodes(&nodes);

    let post_orders_layout = collection_range_layout(&post_leader.coordinator, "orders");
    let post_payments_layout = collection_range_layout(&post_leader.coordinator, "order_payments");
    assert_eq!(
        post_payments_layout, post_orders_layout,
        "post-restart co-located order_payments must match current orders owners and mirrors"
    );

    for node in nodes {
        node.kill_and_release().await;
    }
}
