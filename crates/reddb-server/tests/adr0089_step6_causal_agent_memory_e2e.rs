//! ADR 0089 Step 6 live multi-node E2E qualification suite — Workload 2 (Causal Agent Memory &
//! Vector Search Routing):
//! 1. `step6_causal_rbm2_bookmark_enforces_read_your_writes_and_vector_search_routing`:
//!    3-node multi-region cluster (`us-east`, `eu-west`, `ap-south`) with a
//!    multi-range `agent_memory` vector collection (`CREATE VECTOR agent_memory
//!    DIM 4 METRIC cosine`). Writes an agent memory vector on Node A via HTTP
//!    `POST /query`, captures and validates the returned `rbm2` `bookmark` via
//!    `decode_bookmark_compat`, and immediately queries non-owner follower/hot
//!    mirror nodes with `min_bookmark` (both JSON body and
//!    `X-RedDB-Min-Bookmark` header) for both SQL reads and `VECTOR SEARCH`
//!    top-K similarity retrieval, asserting read-your-writes visibility
//!    (`applied_lsn` / `indexed_lsn >= min_bookmark`) and accurate top-K
//!    cosine ranking.
//! 2. `step6_causal_fallback_modes_and_owner_kill_recovery`:
//!    Verifies `causal_fallback: "wait_then_forward"` serves fresh SQL and
//!    vector reads from a non-owner mirror even with a tight wait budget when
//!    the owner has committed the bookmark, while `causal_fallback:
//!    "fail_closed"` with a short `bookmark_wait_timeout_ms` against a strictly
//!    ahead bookmark returns HTTP `503` with `code: "causal_bookmark_timeout"`
//!    for both SQL and `VECTOR SEARCH`. Then kills an owner with
//!    `kill_and_release`, fails over to a higher ownership epoch, writes new
//!    outage memories capturing post-failover `rbm2` bookmarks, restarts the
//!    killed node on its persistent disk, and verifies both SQL and `VECTOR
//!    SEARCH` reads with post-failover bookmarks succeed with zero lost
//!    memories.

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
use reddb_server::cluster::{ClusterConfig, ClusterPeerInfo, CollectionId, LiveClusterCoordinator};
use reddb_server::grpc::{GrpcServerOptions, RedDBGrpcServer};
use reddb_server::replication::supervisor::{SupervisorConfig, SupervisorMode, SupervisorNode};
use reddb_server::replication::{CommitPolicy, FailoverProfile};
use reddb_server::runtime::RedDBRuntime;
use reddb_server::server::RedDBServer;
use reddb_wire::replication::range_bookmark::{
    decode_bookmark_compat, encode_single_range_bookmark, DecodedBookmark, RangeCausalBookmark,
    RANGE_BOOKMARK_PREFIX,
};

const CREATE_AGENT_MEMORY_SQL: &str = "CREATE VECTOR agent_memory DIM 4 METRIC cosine";

#[derive(Debug, Default, Clone)]
struct HttpQueryOpts<'a> {
    min_bookmark: Option<&'a str>,
    bookmark_wait_timeout_ms: Option<u64>,
    causal_fallback: Option<&'a str>,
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

async fn http_post_query(
    runtime: RedDBRuntime,
    sql: &str,
    opts: HttpQueryOpts<'_>,
    extra_headers: &[(&str, &str)],
) -> (u16, serde_json::Value) {
    let mut payload = serde_json::Map::new();
    payload.insert(
        "query".to_owned(),
        serde_json::Value::String(sql.to_owned()),
    );
    if let Some(bm) = opts.min_bookmark {
        payload.insert(
            "min_bookmark".to_owned(),
            serde_json::Value::String(bm.to_owned()),
        );
    }
    if let Some(timeout_ms) = opts.bookmark_wait_timeout_ms {
        payload.insert(
            "bookmark_wait_timeout_ms".to_owned(),
            serde_json::Value::Number(timeout_ms.into()),
        );
    }
    if let Some(fallback) = opts.causal_fallback {
        payload.insert(
            "causal_fallback".to_owned(),
            serde_json::Value::String(fallback.to_owned()),
        );
    }
    let body = serde_json::Value::Object(payload).to_string();
    let (status, resp_body) =
        http_request_once(runtime, "POST", "/query", &body, extra_headers).await;
    let parsed: serde_json::Value = serde_json::from_str(&resp_body).unwrap_or_else(|err| {
        panic!("invalid JSON response (status={status}) for `{sql}`: {err}: {resp_body}")
    });
    (status, parsed)
}

async fn http_query_ok_with_retry(
    runtime: RedDBRuntime,
    sql: &str,
    opts: HttpQueryOpts<'_>,
    extra_headers: &[(&str, &str)],
) -> serde_json::Value {
    for attempt in 0..25usize {
        let (status, parsed) =
            http_post_query(runtime.clone(), sql, opts.clone(), extra_headers).await;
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
            "query `{sql}` returned ok != true: {parsed}"
        );
        return parsed;
    }
    unreachable!("retry loop returns or panics")
}

fn insert_memory_sql(embedding: [f32; 4], content: &str, org: &str, space: &str) -> String {
    format!(
        "INSERT INTO agent_memory VECTOR (embedding, content, metadata) \
         VALUES ([{:.4}, {:.4}, {:.4}, {:.4}], '{content}', \
         '{{\"org\":\"{org}\",\"space\":\"{space}\"}}')",
        embedding[0], embedding[1], embedding[2], embedding[3]
    )
}

fn extract_contents_from_http(payload: &serde_json::Value) -> Vec<String> {
    let records = payload["result"]["records"]
        .as_array()
        .expect("result.records JSON array");
    records
        .iter()
        .map(|rec| {
            rec["values"]["content"]
                .as_str()
                .unwrap_or_else(|| panic!("expected string `content` in record: {rec}"))
                .to_owned()
        })
        .collect()
}

fn extract_vector_hits_from_http(payload: &serde_json::Value) -> Vec<(String, f64)> {
    let records = payload["result"]["records"]
        .as_array()
        .expect("vector result.records JSON array");
    records
        .iter()
        .map(|rec| {
            let values = rec
                .get("values")
                .and_then(serde_json::Value::as_object)
                .unwrap_or_else(|| panic!("expected record.values object: {rec}"));
            let content = values
                .get("content")
                .and_then(serde_json::Value::as_str)
                .unwrap_or_else(|| panic!("expected string `content` in vector hit: {rec}"))
                .to_owned();
            let score = values
                .get("score")
                .and_then(serde_json::Value::as_f64)
                .unwrap_or_else(|| panic!("expected numeric `score` in vector hit: {rec}"));
            (content, score)
        })
        .collect()
}

fn decode_required_rbm2_bookmark(
    response: &serde_json::Value,
    collection: &str,
    expected_range_id: u64,
) -> (String, RangeCausalBookmark) {
    let token = response
        .get("bookmark")
        .and_then(serde_json::Value::as_str)
        .unwrap_or_else(|| panic!("write response must include non-empty `bookmark`: {response}"))
        .to_owned();
    assert!(
        token.starts_with(RANGE_BOOKMARK_PREFIX),
        "expected `{RANGE_BOOKMARK_PREFIX}` bookmark token, got `{token}`"
    );
    let decoded = decode_bookmark_compat(&token)
        .unwrap_or_else(|err| panic!("decode_bookmark_compat failed for `{token}`: {err}"));
    let DecodedBookmark::Sharded(rbm) = decoded else {
        panic!("expected DecodedBookmark::Sharded for `{token}`, got {decoded:?}");
    };
    let entry = rbm
        .entry_for(collection, expected_range_id)
        .unwrap_or_else(|| {
            panic!(
                "rbm2 bookmark `{token}` missing entry for ({collection}, range {expected_range_id}): \
                 {rbm:?}"
            )
        });
    assert!(
        entry.ownership_epoch >= 1 && entry.range_lsn >= 1,
        "rbm2 entry must carry positive epoch and range_lsn: {entry:?}"
    );
    (token, rbm)
}

fn route_memory_key(
    coord: &LiveClusterCoordinator,
    key: &str,
) -> (u64, u64, String, BTreeSet<String>) {
    let coll_id = CollectionId::new("agent_memory").expect("agent_memory coll");
    let snap = coord.catalog_snapshot();
    let range = snap
        .route_shard_key(&coll_id, key.as_bytes())
        .unwrap_or_else(|| panic!("failed to route agent_memory key `{key}`"));
    let owner = node_id_from_identity(range.owner());
    let mirrors: BTreeSet<String> = range
        .hot_mirror_replicas()
        .iter()
        .map(node_id_from_identity)
        .collect();
    (
        range.range_id().value(),
        range.epoch().value(),
        owner,
        mirrors,
    )
}

fn find_key_for_owner(
    coord: &LiveClusterCoordinator,
    prefix: &str,
    target_owner_id: &str,
) -> (String, u64, u64) {
    for attempt in 0..256u32 {
        let candidate = format!("{prefix}-{attempt}");
        let (range_id, epoch, owner, _) = route_memory_key(coord, &candidate);
        if owner == target_owner_id {
            return (candidate, range_id, epoch);
        }
    }
    panic!("could not find agent_memory key owned by `{target_owner_id}` with prefix `{prefix}`");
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
    .with_default_commit_policy(params.commit_policy)
    .with_failover_unreachable_ms(params.failover_unreachable_ms)
    .with_failure_domains(params.domains)
    .with_spread_key(SpreadLevel::Region);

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
    failover_unreachable_ms: u64,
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
            ranges_per_collection: 6,
            commit_policy: CommitPolicy::Quorum,
            failover_unreachable_ms,
            lease_window_ms: 2_500,
            lease_safety_margin_ms: 2_200,
        })
        .await;
        nodes.push(node);
    }

    wait_for_cluster_ready(&nodes, 2).await;
    (nodes, peers, domains)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn step6_causal_rbm2_bookmark_enforces_read_your_writes_and_vector_search_routing() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (nodes, _, _) = boot_regional_cluster(dir.path(), "step6-causal-ryw-cluster", 10_000).await;

    http_query_ok_with_retry(
        nodes[0].runtime.clone(),
        CREATE_AGENT_MEMORY_SQL,
        HttpQueryOpts::default(),
        &[],
    )
    .await;
    sync_all_nodes(&nodes);

    let coll_id = CollectionId::new("agent_memory").expect("agent_memory coll");
    let snap = nodes[0].coordinator.catalog_snapshot();
    let range_count = snap.ranges_for(&coll_id).count();
    let owners: BTreeSet<String> = snap
        .ranges_for(&coll_id)
        .map(|r| node_id_from_identity(r.owner()))
        .collect();
    assert_eq!(range_count, 6, "agent_memory must span 6 ranges");
    assert_eq!(
        owners.len(),
        3,
        "agent_memory owners must span all 3 regional nodes: {owners:?}"
    );

    // Seed 12 background memories in the negative/mixed quadrant so our freshly written
    // basis-aligned memories unambiguously rank #1 under cosine similarity.
    let mut all_expected_contents = BTreeSet::new();
    for i in 0..12usize {
        let key = format!("mem-seed-{i:02}");
        let emb = [-0.80, -0.45, 0.05 + (i as f32) * 0.015, -0.30];
        let sql = insert_memory_sql(emb, &key, "org-bg", "space-bg");
        http_query_ok_with_retry(
            nodes[0].runtime.clone(),
            &sql,
            HttpQueryOpts::default(),
            &[],
        )
        .await;
        all_expected_contents.insert(key);
    }

    // Write `mem-ryw-alpha` on its authoritative Owner Node A via HTTP POST /query.
    let (alpha_key, alpha_range_id, _) =
        find_key_for_owner(&nodes[0].coordinator, "mem-ryw-alpha", &nodes[0].node_id);
    let (_, _, alpha_owner, alpha_mirrors) = route_memory_key(&nodes[0].coordinator, &alpha_key);
    assert_eq!(alpha_owner, nodes[0].node_id);
    assert!(
        alpha_mirrors.contains(&nodes[1].node_id),
        "Node B must hold a hot mirror for range {alpha_range_id}: {alpha_mirrors:?}"
    );

    let alpha_insert_sql =
        insert_memory_sql([1.0, 0.0, 0.0, 0.0], &alpha_key, "org-alpha", "space-1");
    let alpha_write_resp = http_query_ok_with_retry(
        nodes[0].runtime.clone(),
        &alpha_insert_sql,
        HttpQueryOpts::default(),
        &[],
    )
    .await;
    all_expected_contents.insert(alpha_key.clone());

    let (alpha_bookmark, alpha_rbm) =
        decode_required_rbm2_bookmark(&alpha_write_resp, "agent_memory", alpha_range_id);
    let alpha_entry = alpha_rbm
        .entry_for("agent_memory", alpha_range_id)
        .expect("verified alpha bookmark entry");

    // Immediately query Node B (follower / hot mirror) with `min_bookmark` + `fail_closed`
    // so Node B must enforce read-your-writes visibility (`applied_lsn` and `indexed_lsn >=
    // min_bookmark`) for BOTH SQL lookup and top-K vector similarity search.
    let alpha_sql_read = format!("SELECT content FROM agent_memory WHERE content = '{alpha_key}'");
    let (sql_status, sql_resp) = http_post_query(
        nodes[1].runtime.clone(),
        &alpha_sql_read,
        HttpQueryOpts {
            min_bookmark: Some(&alpha_bookmark),
            bookmark_wait_timeout_ms: Some(5_000),
            causal_fallback: Some("fail_closed"),
        },
        &[],
    )
    .await;
    assert_eq!(
        sql_status, 200,
        "Node B causal SQL read failed for `{alpha_key}`: {sql_resp}"
    );
    assert_eq!(
        extract_contents_from_http(&sql_resp),
        vec![alpha_key.clone()]
    );

    let alpha_vec_sql = "VECTOR SEARCH agent_memory SIMILAR TO [1.0, 0.0, 0.0, 0.0] LIMIT 3";
    let (vec_status, vec_resp) = http_post_query(
        nodes[1].runtime.clone(),
        alpha_vec_sql,
        HttpQueryOpts {
            min_bookmark: Some(&alpha_bookmark),
            bookmark_wait_timeout_ms: Some(5_000),
            causal_fallback: Some("fail_closed"),
        },
        &[],
    )
    .await;
    assert_eq!(
        vec_status, 200,
        "Node B causal VECTOR SEARCH failed for `{alpha_key}`: {vec_resp}"
    );
    let alpha_hits = extract_vector_hits_from_http(&vec_resp);
    assert_eq!(
        alpha_hits.len(),
        3,
        "expected top-3 vector hits: {alpha_hits:?}"
    );
    assert_eq!(
        alpha_hits[0].0, alpha_key,
        "newly written memory must rank #1 on Node B vector search: {alpha_hits:?}"
    );
    assert!(
        alpha_hits[0].1 > 0.99,
        "top-1 cosine similarity must be ~1.0, got {}",
        alpha_hits[0].1
    );

    // Confirm Node B's local range watermark covers at least `alpha_entry.range_lsn`
    // (bounded wait handles async third-replica mirror catch-up if Node B routed to owner).
    let wm_deadline = Instant::now() + Duration::from_secs(5);
    let mut node_b_applied = nodes[1]
        .coordinator
        .local_range_applied_lsn("agent_memory", alpha_range_id);
    while node_b_applied < alpha_entry.range_lsn && Instant::now() < wm_deadline {
        tokio::time::sleep(Duration::from_millis(20)).await;
        node_b_applied = nodes[1]
            .coordinator
            .local_range_applied_lsn("agent_memory", alpha_range_id);
    }
    assert!(
        node_b_applied >= alpha_entry.range_lsn,
        "Node B applied_lsn ({node_b_applied}) must cover bookmark range_lsn ({})",
        alpha_entry.range_lsn
    );
    if let Some(wm) = nodes[1]
        .coordinator
        .local_range_watermarks_proto()
        .into_iter()
        .find(|w| w.collection == "agent_memory" && w.range_id == alpha_range_id)
    {
        assert!(
            wm.applied_lsn >= alpha_entry.range_lsn,
            "Node B watermark applied_lsn {} < required {}",
            wm.applied_lsn,
            alpha_entry.range_lsn
        );
        if wm.indexed_lsn > 0 {
            assert!(
                wm.indexed_lsn >= alpha_entry.range_lsn,
                "Node B watermark indexed_lsn {} < required {}",
                wm.indexed_lsn,
                alpha_entry.range_lsn
            );
        }
    }

    // Write a second memory `mem-ryw-beta` owned by Node B, forwarded via Node A, and
    // verify causal `X-RedDB-Min-Bookmark` header propagation on Node C for filtered vector
    // search + full SQL scatter.
    let (beta_key, beta_range_id, _) =
        find_key_for_owner(&nodes[0].coordinator, "mem-ryw-beta", &nodes[1].node_id);
    let beta_insert_sql = insert_memory_sql([0.0, 1.0, 0.0, 0.0], &beta_key, "org-beta", "space-2");
    let beta_write_resp = http_query_ok_with_retry(
        nodes[0].runtime.clone(),
        &beta_insert_sql,
        HttpQueryOpts::default(),
        &[],
    )
    .await;
    all_expected_contents.insert(beta_key.clone());
    let (beta_bookmark, _) =
        decode_required_rbm2_bookmark(&beta_write_resp, "agent_memory", beta_range_id);

    let beta_vec_sql = "VECTOR SEARCH agent_memory SIMILAR TO [0.0, 1.0, 0.0, 0.0] \
                        WHERE org = 'org-beta' MODE EXACT LIMIT 2";
    let (beta_vec_status, beta_vec_resp) = http_post_query(
        nodes[2].runtime.clone(),
        beta_vec_sql,
        HttpQueryOpts {
            min_bookmark: None,
            bookmark_wait_timeout_ms: Some(5_000),
            causal_fallback: Some("wait_then_forward"),
        },
        &[("X-RedDB-Min-Bookmark", &beta_bookmark)],
    )
    .await;
    assert_eq!(
        beta_vec_status, 200,
        "Node C header-bookmark filtered VECTOR SEARCH failed: {beta_vec_resp}"
    );
    let beta_hits = extract_vector_hits_from_http(&beta_vec_resp);
    assert_eq!(beta_hits.len(), 1, "expected 1 org-beta hit: {beta_hits:?}");
    assert_eq!(beta_hits[0].0, beta_key);
    assert!(beta_hits[0].1 > 0.99);

    let (scatter_status, scatter_resp) = http_post_query(
        nodes[2].runtime.clone(),
        "SELECT content FROM agent_memory ORDER BY content",
        HttpQueryOpts {
            min_bookmark: Some(&beta_bookmark),
            bookmark_wait_timeout_ms: Some(5_000),
            causal_fallback: Some("wait_then_forward"),
        },
        &[],
    )
    .await;
    assert_eq!(
        scatter_status, 200,
        "Node C causal scatter SQL read failed: {scatter_resp}"
    );
    let got_contents: BTreeSet<String> = extract_contents_from_http(&scatter_resp)
        .into_iter()
        .collect();
    assert_eq!(
        got_contents, all_expected_contents,
        "causal scatter SQL read must return all seeded + freshly written memories"
    );

    for node in nodes {
        node.kill_and_release().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn step6_causal_fallback_modes_and_owner_kill_recovery() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut nodes, peers, domains) =
        boot_regional_cluster(dir.path(), "step6-causal-kill-cluster", 700).await;

    http_query_ok_with_retry(
        nodes[0].runtime.clone(),
        CREATE_AGENT_MEMORY_SQL,
        HttpQueryOpts::default(),
        &[],
    )
    .await;
    sync_all_nodes(&nodes);

    // Seed 6 baseline memories across the cluster.
    let mut expected_memories = BTreeSet::new();
    for i in 0..6usize {
        let key = format!("mem-base-{i:02}");
        let emb = [-0.75, -0.50, 0.10 + (i as f32) * 0.02, -0.25];
        let sql = insert_memory_sql(emb, &key, "org-base", "space-base");
        http_query_ok_with_retry(
            nodes[0].runtime.clone(),
            &sql,
            HttpQueryOpts::default(),
            &[],
        )
        .await;
        expected_memories.insert(key);
    }

    // Write a causal target memory owned by Node 0 and verify both fallback modes from a
    // non-owner hot mirror (Node 1).
    let (target_key, target_range_id, _) = find_key_for_owner(
        &nodes[0].coordinator,
        "mem-causal-target",
        &nodes[0].node_id,
    );
    let target_insert_sql =
        insert_memory_sql([0.0, 0.0, 1.0, 0.0], &target_key, "org-causal", "space-c");
    let target_write_resp = http_query_ok_with_retry(
        nodes[0].runtime.clone(),
        &target_insert_sql,
        HttpQueryOpts::default(),
        &[],
    )
    .await;
    expected_memories.insert(target_key.clone());

    let (real_bookmark, real_rbm) =
        decode_required_rbm2_bookmark(&target_write_resp, "agent_memory", target_range_id);
    let real_entry = real_rbm
        .entry_for("agent_memory", target_range_id)
        .expect("target bookmark entry");

    // 1. `causal_fallback: "wait_then_forward"` serves fresh data from non-owner mirror even
    //    with a 1ms wait budget (either caught up locally or transparently forwarded to owner).
    let target_sql_read =
        format!("SELECT content FROM agent_memory WHERE content = '{target_key}'");
    let (fwd_sql_status, fwd_sql_resp) = http_post_query(
        nodes[1].runtime.clone(),
        &target_sql_read,
        HttpQueryOpts {
            min_bookmark: Some(&real_bookmark),
            bookmark_wait_timeout_ms: Some(1),
            causal_fallback: Some("wait_then_forward"),
        },
        &[],
    )
    .await;
    assert_eq!(
        fwd_sql_status, 200,
        "wait_then_forward SQL read must succeed: {fwd_sql_resp}"
    );
    assert_eq!(
        extract_contents_from_http(&fwd_sql_resp),
        vec![target_key.clone()]
    );

    let target_vec_sql = "VECTOR SEARCH agent_memory SIMILAR TO [0.0, 0.0, 1.0, 0.0] LIMIT 3";
    let (fwd_vec_status, fwd_vec_resp) = http_post_query(
        nodes[1].runtime.clone(),
        target_vec_sql,
        HttpQueryOpts {
            min_bookmark: Some(&real_bookmark),
            bookmark_wait_timeout_ms: Some(1),
            causal_fallback: Some("wait_then_forward"),
        },
        &[],
    )
    .await;
    assert_eq!(
        fwd_vec_status, 200,
        "wait_then_forward VECTOR SEARCH must succeed: {fwd_vec_resp}"
    );
    let fwd_hits = extract_vector_hits_from_http(&fwd_vec_resp);
    assert_eq!(fwd_hits[0].0, target_key);
    assert!(fwd_hits[0].1 > 0.99);

    // 2. `causal_fallback: "fail_closed"` with a short `bookmark_wait_timeout_ms` against a
    //    strictly ahead bookmark (`range_lsn + 10_000`) MUST fail closed with HTTP 503
    //    `causal_bookmark_timeout` for BOTH SQL and VECTOR SEARCH.
    let future_bookmark = encode_single_range_bookmark(
        real_rbm.catalog_version,
        "agent_memory",
        target_range_id,
        real_entry.ownership_epoch,
        real_entry.range_lsn.saturating_add(10_000),
    )
    .expect("encode future rbm2 bookmark");

    for (label, query_sql) in [
        ("SQL read", target_sql_read.as_str()),
        ("VECTOR SEARCH", target_vec_sql),
    ] {
        let (timeout_status, timeout_resp) = http_post_query(
            nodes[1].runtime.clone(),
            query_sql,
            HttpQueryOpts {
                min_bookmark: Some(&future_bookmark),
                bookmark_wait_timeout_ms: Some(80),
                causal_fallback: Some("fail_closed"),
            },
            &[],
        )
        .await;
        assert_eq!(
            timeout_status, 503,
            "fail_closed {label} must return HTTP 503 on bookmark timeout: {timeout_resp}"
        );
        assert_eq!(timeout_resp["ok"].as_bool(), Some(false));
        assert_eq!(
            timeout_resp["code"].as_str(),
            Some("causal_bookmark_timeout"),
            "fail_closed {label} must emit `causal_bookmark_timeout` code: {timeout_resp}"
        );
    }

    // Also confirm unknown `causal_fallback` values fail closed with HTTP 400.
    let (bad_fb_status, bad_fb_resp) = http_post_query(
        nodes[1].runtime.clone(),
        &target_sql_read,
        HttpQueryOpts {
            min_bookmark: Some(&real_bookmark),
            bookmark_wait_timeout_ms: Some(50),
            causal_fallback: Some("silently_stale"),
        },
        &[],
    )
    .await;
    assert_eq!(
        bad_fb_status, 400,
        "invalid causal_fallback must fail closed with 400: {bad_fb_resp}"
    );
    assert_eq!(
        bad_fb_resp["code"].as_str(),
        Some("INVALID_CAUSAL_FALLBACK")
    );

    // 3. Kill an owner (`kill_and_release`), fail over to a higher ownership epoch, write new
    //    outage memories targeting the failed-over range, restart on persistent disk, and
    //    verify zero lost memories + post-failover bookmark reads.
    let coll_id = CollectionId::new("agent_memory").expect("agent_memory coll");
    let victim_idx = nodes
        .iter()
        .position(|n| {
            !n.supervisor.is_control_leader()
                && n.coordinator
                    .catalog_snapshot()
                    .ranges_for(&coll_id)
                    .any(|r| node_id_from_identity(r.owner()) == n.node_id)
        })
        .or_else(|| {
            nodes.iter().position(|n| {
                n.coordinator
                    .catalog_snapshot()
                    .ranges_for(&coll_id)
                    .any(|r| node_id_from_identity(r.owner()) == n.node_id)
            })
        })
        .expect("a node owns an agent_memory range");

    let victim_id = nodes[victim_idx].node_id.clone();
    let (outage_primary_key, victim_range_id, victim_pre_kill_epoch) =
        find_key_for_owner(&nodes[0].coordinator, "mem-outage-victim", &victim_id);

    let victim = nodes.remove(victim_idx);
    let victim_port = victim.grpc_port;
    let victim_path = victim.db_path.clone();
    victim.kill_and_release().await;

    wait_for_cluster_ready(&nodes, 1).await;
    let failover_deadline = Instant::now() + Duration::from_secs(12);
    while Instant::now() < failover_deadline {
        sync_all_nodes(&nodes);
        let leader = find_leader(&nodes);
        let snap = leader.coordinator.catalog_snapshot();
        let still_owned_by_victim = snap
            .ranges_for(&coll_id)
            .any(|r| node_id_from_identity(r.owner()) == victim_id);
        if !still_owned_by_victim {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    sync_all_nodes(&nodes);
    let (_, post_failover_epoch, post_failover_owner, _) =
        route_memory_key(&nodes[0].coordinator, &outage_primary_key);
    assert_ne!(
        post_failover_owner, victim_id,
        "victim range {victim_range_id} must fail over off `{victim_id}`"
    );
    assert!(
        post_failover_epoch > victim_pre_kill_epoch,
        "failed-over range {victim_range_id} must advance ownership epoch: \
         before={victim_pre_kill_epoch}, after={post_failover_epoch}"
    );

    // Write outage memories including `outage_primary_key` on the failed-over range.
    let outage_primary_sql = insert_memory_sql(
        [0.0, 0.0, 0.0, 1.0],
        &outage_primary_key,
        "org-outage",
        "space-o",
    );
    let outage_write_resp = http_query_ok_with_retry(
        nodes[0].runtime.clone(),
        &outage_primary_sql,
        HttpQueryOpts::default(),
        &[],
    )
    .await;
    expected_memories.insert(outage_primary_key.clone());

    let (outage_bookmark, outage_rbm) =
        decode_required_rbm2_bookmark(&outage_write_resp, "agent_memory", victim_range_id);
    let outage_entry = outage_rbm
        .entry_for("agent_memory", victim_range_id)
        .expect("outage bookmark entry");
    assert!(
        outage_entry.ownership_epoch > victim_pre_kill_epoch,
        "post-failover bookmark epoch {} must exceed pre-kill epoch {victim_pre_kill_epoch}",
        outage_entry.ownership_epoch
    );

    for (extra_key, extra_emb) in [
        ("mem-outage-extra-1", [0.70, 0.70, 0.0, 0.0]),
        ("mem-outage-extra-2", [0.70, -0.70, 0.0, 0.0]),
    ] {
        let sql = insert_memory_sql(extra_emb, extra_key, "org-outage", "space-o");
        http_query_ok_with_retry(
            nodes[0].runtime.clone(),
            &sql,
            HttpQueryOpts::default(),
            &[],
        )
        .await;
        expected_memories.insert(extra_key.to_owned());
    }

    // Immediately verify post-failover bookmark read on the OTHER surviving node.
    let outage_vec_sql = "VECTOR SEARCH agent_memory SIMILAR TO [0.0, 0.0, 0.0, 1.0] LIMIT 3";
    let surv_vec_resp = http_query_ok_with_retry(
        nodes[1].runtime.clone(),
        outage_vec_sql,
        HttpQueryOpts {
            min_bookmark: Some(&outage_bookmark),
            bookmark_wait_timeout_ms: Some(5_000),
            causal_fallback: Some("wait_then_forward"),
        },
        &[],
    )
    .await;
    let surv_hits = extract_vector_hits_from_http(&surv_vec_resp);
    assert_eq!(surv_hits[0].0, outage_primary_key);
    assert!(surv_hits[0].1 > 0.99);

    // Restart the killed owner on its exact persistent disk and port.
    let listener = bind_tcp_with_retry(victim_port).await;
    let restarted = boot_single_node(NodeBootParams {
        cluster_id: "step6-causal-kill-cluster".to_owned(),
        node_id: victim_id.clone(),
        grpc_port: victim_port,
        listener,
        db_path: victim_path,
        peers,
        domains,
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

    let restarted_node = nodes
        .iter()
        .find(|n| n.node_id == victim_id)
        .expect("restarted node present");

    // Verify full SQL & vector search reads on the RESTARTED node with the post-failover
    // `rbm2` bookmark succeed with zero lost memories and exact top-K ranking.
    let full_sql_after = http_query_ok_with_retry(
        restarted_node.runtime.clone(),
        "SELECT content FROM agent_memory ORDER BY content",
        HttpQueryOpts {
            min_bookmark: Some(&outage_bookmark),
            bookmark_wait_timeout_ms: Some(5_000),
            causal_fallback: Some("fail_closed"),
        },
        &[],
    )
    .await;
    let got_after_list = extract_contents_from_http(&full_sql_after);
    assert_eq!(
        got_after_list.len(),
        expected_memories.len(),
        "post-restart memory count mismatch (possible loss or duplicate): {got_after_list:?}"
    );
    let got_after_set: BTreeSet<String> = got_after_list.into_iter().collect();
    assert_eq!(
        got_after_set, expected_memories,
        "post-restart memories must match all pre-kill + outage writes with zero loss"
    );

    let restarted_outage_vec = http_query_ok_with_retry(
        restarted_node.runtime.clone(),
        outage_vec_sql,
        HttpQueryOpts {
            min_bookmark: Some(&outage_bookmark),
            bookmark_wait_timeout_ms: Some(5_000),
            causal_fallback: Some("fail_closed"),
        },
        &[],
    )
    .await;
    let restarted_outage_hits = extract_vector_hits_from_http(&restarted_outage_vec);
    assert_eq!(
        restarted_outage_hits[0].0, outage_primary_key,
        "restarted node must retrieve outage memory at rank #1: {restarted_outage_hits:?}"
    );
    assert!(restarted_outage_hits[0].1 > 0.99);

    let restarted_prekill_vec = http_query_ok_with_retry(
        restarted_node.runtime.clone(),
        target_vec_sql,
        HttpQueryOpts {
            min_bookmark: Some(&real_bookmark),
            bookmark_wait_timeout_ms: Some(5_000),
            causal_fallback: Some("fail_closed"),
        },
        &[],
    )
    .await;
    let restarted_prekill_hits = extract_vector_hits_from_http(&restarted_prekill_vec);
    assert_eq!(
        restarted_prekill_hits[0].0, target_key,
        "restarted node must retain pre-kill memory at rank #1: {restarted_prekill_hits:?}"
    );
    assert!(restarted_prekill_hits[0].1 > 0.99);

    for node in nodes {
        node.kill_and_release().await;
    }
}
