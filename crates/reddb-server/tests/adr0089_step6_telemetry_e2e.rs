//! ADR 0089 Step 6 live multi-node E2E qualification suite — Workload 1 (Regional Telemetry):
//! 1. `step6_distributed_telemetry_time_bucket_and_histogram_match_reference_oracle`:
//!    3-node multi-region cluster (`us-east`, `eu-west`, `ap-south`) with a
//!    multi-range `metrics` table vs a standalone unpartitioned `RedDBRuntime`
//!    reference oracle. Seeds diverse out-of-order timestamps (including bucket
//!    boundary edges) and `latency_ms` observations (including `NULL`s and
//!    values spanning every explicit histogram bucket) across all ranges and
//!    regions; runs `TIME_BUCKET(5m)` + `COUNT(*)` + `HISTOGRAM_QUANTILE` /
//!    `HISTOGRAM_MEAN` / `HISTOGRAM_COUNT` over `HISTOGRAM_STATE` via HTTP
//!    `POST /query` from every region and asserts 100% bucket, count, quantile,
//!    and mean parity against the reference oracle.
//! 2. `step6_telemetry_region_kill_outage_fails_closed_by_default_and_serves_partial_freshness_when_opted_in`:
//!    3-node regional telemetry cluster (`RF=1`, regional ownership across
//!    `us-east`, `eu-west`, `ap-south`). Kills one region's owner with
//!    `kill_and_release`, verifies HTTP `POST /query` fails closed with HTTP
//!    `503` when `allow_partial_regions` is omitted or `false`, verifies
//!    `allow_partial_regions: true` (body and `X-RedDB-Allow-Partial-Regions`
//!    header) returns HTTP `200` with exact surviving-regions oracle parity and
//!    `freshness` metadata labeling `completeness: "partial"`,
//!    `omitted_partitions`, and the missing region, then restarts the killed
//!    node on its persistent disk and verifies full 3-region coverage returns.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use reddb_server::api::RedDBOptions;
use reddb_server::auth::{AuthConfig, AuthStore};
use reddb_server::cluster::failure_domain::{FailureDomainMap, SpreadLevel};
use reddb_server::cluster::live_coordinator::{node_id_from_identity, value_to_shard_key_bytes};
use reddb_server::cluster::{ClusterConfig, ClusterPeerInfo, CollectionId, LiveClusterCoordinator};
use reddb_server::grpc::{GrpcServerOptions, RedDBGrpcServer};
use reddb_server::replication::supervisor::{SupervisorConfig, SupervisorMode, SupervisorNode};
use reddb_server::replication::{CommitPolicy, FailoverProfile};
use reddb_server::runtime::query_request::{PreparedRegistry, QueryRequest, QueryRequestExecutor};
use reddb_server::runtime::RedDBRuntime;
use reddb_server::server::RedDBServer;
use reddb_types::Value;

const TEST_REGIONS: [&str; 3] = ["us-east", "eu-west", "ap-south"];
const FIVE_MIN_NS: u64 = 300_000_000_000;
const BASE_TS_NS: u64 = (1_700_000_000_000_000_000 / FIVE_MIN_NS) * FIVE_MIN_NS;
const FLOAT_EPSILON: f64 = 1e-9;

const CREATE_METRICS_SQL: &str =
    "CREATE TABLE metrics (id INT PRIMARY KEY, region TEXT, timestamp_ns BIGINT, latency_ms DOUBLE)";

const TELEMETRY_AGG_SQL: &str = "\
SELECT time_bucket(5m) AS bucket, \
       COUNT(*) AS sample_count, \
       HISTOGRAM_QUANTILE(HISTOGRAM_STATE(latency_ms, 10, 50, 100, 500), 0.50) AS p50_ms, \
       HISTOGRAM_QUANTILE(HISTOGRAM_STATE(latency_ms, 10, 50, 100, 500), 0.95) AS p95_ms, \
       HISTOGRAM_MEAN(HISTOGRAM_STATE(latency_ms, 10, 50, 100, 500)) AS mean_ms, \
       HISTOGRAM_COUNT(HISTOGRAM_STATE(latency_ms, 10, 50, 100, 500)) AS hist_count \
FROM metrics \
GROUP BY time_bucket(5m) \
ORDER BY bucket";

#[derive(Debug, Clone)]
struct TelemetryBucketRow {
    bucket_ns: u64,
    sample_count: i64,
    p50_ms: Option<f64>,
    p95_ms: Option<f64>,
    mean_ms: Option<f64>,
    hist_count: i64,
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

fn val_as_u64(val: Option<&Value>) -> Option<u64> {
    match val? {
        Value::UnsignedInteger(u) => Some(*u),
        Value::Integer(n) | Value::BigInt(n) => u64::try_from(*n).ok(),
        _ => None,
    }
}

fn val_as_i64(val: Option<&Value>) -> Option<i64> {
    match val? {
        Value::Integer(n) | Value::BigInt(n) => Some(*n),
        Value::UnsignedInteger(u) => i64::try_from(*u).ok(),
        _ => None,
    }
}

fn val_as_opt_f64(val: Option<&Value>) -> Option<f64> {
    match val? {
        Value::Null => None,
        Value::Float(f) => Some(*f),
        Value::Integer(n) | Value::BigInt(n) => Some(*n as f64),
        Value::UnsignedInteger(u) => Some(*u as f64),
        other => panic!("expected numeric or NULL value, got {other:?}"),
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

async fn http_post_query(
    runtime: RedDBRuntime,
    sql: &str,
    allow_partial_regions: Option<bool>,
    extra_headers: &[(&str, &str)],
) -> (u16, serde_json::Value) {
    let mut payload = serde_json::Map::new();
    payload.insert(
        "query".to_owned(),
        serde_json::Value::String(sql.to_owned()),
    );
    if let Some(flag) = allow_partial_regions {
        payload.insert(
            "allow_partial_regions".to_owned(),
            serde_json::Value::Bool(flag),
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

async fn http_query_json_with_retry(
    runtime: RedDBRuntime,
    sql: &str,
    allow_partial_regions: Option<bool>,
    extra_headers: &[(&str, &str)],
) -> serde_json::Value {
    for attempt in 0..25usize {
        let (status, parsed) =
            http_post_query(runtime.clone(), sql, allow_partial_regions, extra_headers).await;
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

fn build_telemetry_seed_rows() -> Vec<(i64, String)> {
    // Unequal bucket weights across 4 five-minute windows:
    // bucket 0: 30 rows, bucket 1: 20 rows, bucket 2: 40 rows, bucket 3: 30 rows.
    const BUCKET_WEIGHTS: [u64; 12] = [0, 0, 0, 1, 1, 2, 2, 2, 2, 3, 3, 3];
    // Latency table spans all explicit histogram intervals (<10, 10..=50, 50..=100, 100..=500, >500).
    const LATENCIES: [f64; 16] = [
        2.5, 6.0, 9.75, 10.0, 14.5, 28.0, 49.5, 50.0, 62.5, 88.0, 100.0, 145.0, 275.5, 499.0,
        500.0, 725.0,
    ];
    let mut rows = Vec::with_capacity(120);
    for id in 1..=120i64 {
        let idx = usize::try_from(id - 1).expect("positive seed index");
        // Interleave bucket order so inserts arrive out-of-order across windows.
        let bucket_offset = BUCKET_WEIGHTS[(idx * 5 + 3) % BUCKET_WEIGHTS.len()];
        let intra_bucket_ns = match idx % 5 {
            0 => 0,
            1 => 1,
            2 => 45_000_000_000,
            3 => FIVE_MIN_NS / 2,
            _ => FIVE_MIN_NS - 1,
        };
        let ts_ns = BASE_TS_NS + bucket_offset * FIVE_MIN_NS + intra_bucket_ns;
        let region = TEST_REGIONS[idx % TEST_REGIONS.len()];
        let latency_sql = if id % 19 == 0 {
            "NULL".to_owned()
        } else {
            let lat = LATENCIES[(idx * 13 + usize::try_from(bucket_offset).expect("bucket") * 5)
                % LATENCIES.len()];
            format!("{lat}")
        };
        let sql = format!(
            "INSERT INTO metrics (id, region, timestamp_ns, latency_ms) \
             VALUES ({id}, '{region}', {ts_ns}, {latency_sql})"
        );
        rows.push((id, sql));
    }
    rows
}

fn extract_telemetry_rows_from_runtime(
    runtime: &RedDBRuntime,
    sql: &str,
) -> Vec<TelemetryBucketRow> {
    let res = exec_sql(runtime, sql).expect("oracle telemetry query");
    let mut rows = Vec::with_capacity(res.result.records.len());
    for rec in &res.result.records {
        rows.push(TelemetryBucketRow {
            bucket_ns: val_as_u64(rec.get("bucket")).expect("oracle bucket u64"),
            sample_count: val_as_i64(rec.get("sample_count")).expect("oracle sample_count i64"),
            p50_ms: val_as_opt_f64(rec.get("p50_ms")),
            p95_ms: val_as_opt_f64(rec.get("p95_ms")),
            mean_ms: val_as_opt_f64(rec.get("mean_ms")),
            hist_count: val_as_i64(rec.get("hist_count")).expect("oracle hist_count i64"),
        });
    }
    rows
}

fn extract_telemetry_rows_from_http(payload: &serde_json::Value) -> Vec<TelemetryBucketRow> {
    let records = payload["result"]["records"]
        .as_array()
        .expect("result.records JSON array");
    let mut rows = Vec::with_capacity(records.len());
    for rec in records {
        let values = rec
            .get("values")
            .and_then(serde_json::Value::as_object)
            .expect("record.values JSON object");
        let opt_f64 = |field: &str| match values.get(field) {
            None | Some(serde_json::Value::Null) => None,
            Some(v) => Some(
                v.as_f64()
                    .unwrap_or_else(|| panic!("expected numeric `{field}`, got {v}")),
            ),
        };
        rows.push(TelemetryBucketRow {
            bucket_ns: values
                .get("bucket")
                .and_then(|v| {
                    v.as_u64()
                        .or_else(|| {
                            v.get("$uint")
                                .and_then(serde_json::Value::as_str)
                                .and_then(|s| s.parse::<u64>().ok())
                        })
                        .or_else(|| v.as_str().and_then(|s| s.parse::<u64>().ok()))
                })
                .unwrap_or_else(|| panic!("http bucket u64 missing/invalid in values={values:?}")),
            sample_count: values
                .get("sample_count")
                .and_then(serde_json::Value::as_i64)
                .expect("http sample_count i64"),
            p50_ms: opt_f64("p50_ms"),
            p95_ms: opt_f64("p95_ms"),
            mean_ms: opt_f64("mean_ms"),
            hist_count: values
                .get("hist_count")
                .and_then(serde_json::Value::as_i64)
                .expect("http hist_count i64"),
        });
    }
    rows
}

fn assert_opt_f64_parity(lhs: Option<f64>, rhs: Option<f64>, label: &str) {
    match (lhs, rhs) {
        (None, None) => {}
        (Some(a), Some(b)) => {
            assert!(
                (a - b).abs() <= FLOAT_EPSILON,
                "{label}: float mismatch lhs={a} rhs={b}"
            );
        }
        (left, right) => panic!("{label}: Option mismatch lhs={left:?} rhs={right:?}"),
    }
}

fn assert_telemetry_parity(
    actual: &[TelemetryBucketRow],
    expected: &[TelemetryBucketRow],
    context: &str,
) {
    assert_eq!(
        actual.len(),
        expected.len(),
        "{context}: bucket count mismatch (actual={actual:?}, expected={expected:?})"
    );
    for (idx, (got, exp)) in actual.iter().zip(expected.iter()).enumerate() {
        assert_eq!(
            got.bucket_ns, exp.bucket_ns,
            "{context}: bucket[{idx}] timestamp mismatch"
        );
        assert_eq!(
            got.sample_count, exp.sample_count,
            "{context}: bucket[{idx}] sample_count mismatch"
        );
        assert_eq!(
            got.hist_count, exp.hist_count,
            "{context}: bucket[{idx}] hist_count mismatch"
        );
        assert_opt_f64_parity(
            got.p50_ms,
            exp.p50_ms,
            &format!("{context}: bucket[{idx}] p50"),
        );
        assert_opt_f64_parity(
            got.p95_ms,
            exp.p95_ms,
            &format!("{context}: bucket[{idx}] p95"),
        );
        assert_opt_f64_parity(
            got.mean_ms,
            exp.mean_ms,
            &format!("{context}: bucket[{idx}] mean"),
        );
    }
}

fn node_region<'a>(domains: &'a BTreeMap<String, FailureDomainMap>, node_id: &str) -> &'a str {
    domains
        .get(node_id)
        .and_then(FailureDomainMap::region)
        .unwrap_or_else(|| panic!("missing region failure domain for node `{node_id}`"))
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

async fn boot_regional_cluster(
    dir: &Path,
    cluster_id: &str,
    node_specs: &[(&str, &str)],
    rf: usize,
    ranges_per_collection: usize,
    commit_policy: CommitPolicy,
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
            spread_key: Some(SpreadLevel::Region),
            replication_factor: rf,
            ranges_per_collection,
            commit_policy,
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
async fn step6_distributed_telemetry_time_bucket_and_histogram_match_reference_oracle() {
    let dir = tempfile::tempdir().expect("tempdir");
    let specs = [
        ("n1", "region=us-east,zone=us-east-a,host=h1,disk=d1"),
        ("n2", "region=eu-west,zone=eu-west-a,host=h2,disk=d2"),
        ("n3", "region=ap-south,zone=ap-south-a,host=h3,disk=d3"),
    ];
    let (nodes, _, domains) = boot_regional_cluster(
        dir.path(),
        "step6-telemetry-oracle-cluster",
        &specs,
        3,
        6,
        CommitPolicy::Quorum,
        10_000,
    )
    .await;

    let oracle = RedDBRuntime::in_memory().expect("standalone reference oracle");
    exec_sql(&oracle, CREATE_METRICS_SQL).expect("create oracle metrics");

    let rt0 = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || {
        exec_sql(&rt0, CREATE_METRICS_SQL).expect("create cluster metrics");
    })
    .await
    .expect("join create cluster metrics");
    sync_all_nodes(&nodes);

    let metrics_coll = CollectionId::new("metrics").expect("metrics coll");
    let range_owners: BTreeSet<String> = nodes[0]
        .coordinator
        .catalog_snapshot()
        .ranges_for(&metrics_coll)
        .map(|r| node_id_from_identity(r.owner()))
        .collect();
    let range_count = nodes[0]
        .coordinator
        .catalog_snapshot()
        .ranges_for(&metrics_coll)
        .count();
    assert_eq!(range_count, 6, "metrics must span 6 ranges");
    assert_eq!(
        range_owners.len(),
        3,
        "metrics range owners must span all 3 regional nodes: {range_owners:?}"
    );
    let owner_regions: BTreeSet<&str> = range_owners
        .iter()
        .map(|nid| node_region(&domains, nid))
        .collect();
    assert_eq!(
        owner_regions.len(),
        3,
        "metrics range owners must cover all 3 regions: {owner_regions:?}"
    );

    let seed_rows = build_telemetry_seed_rows();
    for (_, sql) in &seed_rows {
        exec_sql(&oracle, sql).expect("seed oracle metric row");
    }
    let cluster_sqls: Vec<String> = seed_rows.iter().map(|(_, sql)| sql.clone()).collect();
    let rt_seed = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || {
        for sql in &cluster_sqls {
            exec_sql_with_retry(&rt_seed, sql);
        }
    })
    .await
    .expect("join cluster seed writes");
    sync_all_nodes(&nodes);

    let oracle_rows = extract_telemetry_rows_from_runtime(&oracle, TELEMETRY_AGG_SQL);
    assert_eq!(
        oracle_rows.len(),
        4,
        "oracle must aggregate into 4 five-minute buckets"
    );
    assert_eq!(
        oracle_rows.iter().map(|r| r.sample_count).sum::<i64>(),
        120,
        "oracle COUNT(*) sum must match all 120 seeded rows"
    );
    assert!(
        oracle_rows.iter().any(|r| r.sample_count > r.hist_count),
        "NULL latency_ms rows must be counted by COUNT(*) and ignored by HISTOGRAM_COUNT"
    );
    assert!(
        oracle_rows.iter().all(|r| r.hist_count > 0
            && r.p50_ms.is_some()
            && r.p95_ms.is_some()
            && r.mean_ms.is_some()),
        "every bucket must emit valid histogram quantiles and mean"
    );

    // Run distributed telemetry aggregation via HTTP POST /query from every regional node
    // and assert 100% bucket, count, quantile, and mean parity with the standalone oracle.
    for node in &nodes {
        let region = node_region(&domains, &node.node_id);
        let resp =
            http_query_json_with_retry(node.runtime.clone(), TELEMETRY_AGG_SQL, None, &[]).await;
        let cluster_rows = extract_telemetry_rows_from_http(&resp);
        assert_telemetry_parity(
            &cluster_rows,
            &oracle_rows,
            &format!("full-cluster telemetry from {} ({region})", node.node_id),
        );
    }

    let _ = oracle.graceful_shutdown(false);
    for node in nodes {
        node.kill_and_release().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn step6_telemetry_region_kill_outage_fails_closed_by_default_and_serves_partial_freshness_when_opted_in(
) {
    let dir = tempfile::tempdir().expect("tempdir");
    let specs = [
        ("n1", "region=us-east,zone=us-east-a,host=h1,disk=d1"),
        ("n2", "region=eu-west,zone=eu-west-a,host=h2,disk=d2"),
        ("n3", "region=ap-south,zone=ap-south-a,host=h3,disk=d3"),
    ];
    // RF=1 regional telemetry keeps each region's ranges local to its regional owner so
    // killing one region makes its ranges genuinely unreachable while the 2 surviving voters
    // retain Supervisor Raft quorum.
    let (mut nodes, peers, domains) = boot_regional_cluster(
        dir.path(),
        "step6-telemetry-outage-cluster",
        &specs,
        1,
        6,
        CommitPolicy::Local,
        60_000,
    )
    .await;

    let full_oracle = RedDBRuntime::in_memory().expect("full reference oracle");
    let surviving_oracle = RedDBRuntime::in_memory().expect("surviving regions reference oracle");
    exec_sql(&full_oracle, CREATE_METRICS_SQL).expect("create full oracle metrics");
    exec_sql(&surviving_oracle, CREATE_METRICS_SQL).expect("create surviving oracle metrics");

    let rt0 = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || {
        exec_sql(&rt0, CREATE_METRICS_SQL).expect("create cluster metrics");
    })
    .await
    .expect("join create cluster metrics");
    sync_all_nodes(&nodes);

    // Pick a non-leader regional node that owns metrics ranges so killing it keeps the
    // control-plane leader immediately active and leaves its ranges unreachable.
    let metrics_coll = CollectionId::new("metrics").expect("metrics coll");
    let victim_idx = nodes
        .iter()
        .position(|n| {
            !n.supervisor.is_control_leader()
                && n.coordinator
                    .catalog_snapshot()
                    .ranges_for(&metrics_coll)
                    .any(|r| node_id_from_identity(r.owner()) == n.node_id)
        })
        .or_else(|| {
            nodes.iter().position(|n| {
                n.coordinator
                    .catalog_snapshot()
                    .ranges_for(&metrics_coll)
                    .any(|r| node_id_from_identity(r.owner()) == n.node_id)
            })
        })
        .expect("a regional node owns metrics ranges");

    let victim_id = nodes[victim_idx].node_id.clone();
    let victim_region = node_region(&domains, &victim_id).to_owned();
    let catalog_before = nodes[0].coordinator.catalog_snapshot();
    let victim_range_ids: BTreeSet<u64> = catalog_before
        .ranges_for(&metrics_coll)
        .filter(|r| node_id_from_identity(r.owner()) == victim_id)
        .map(|r| r.range_id().value())
        .collect();
    assert!(
        !victim_range_ids.is_empty(),
        "victim {victim_id} ({victim_region}) must own at least 1 metrics range"
    );
    let surviving_regions: BTreeSet<String> = TEST_REGIONS
        .iter()
        .filter(|&&r| r != victim_region)
        .map(|&r| r.to_owned())
        .collect();

    // Seed all 120 telemetry rows into cluster and full oracle, and seed ONLY rows mapped to
    // surviving ranges into `surviving_oracle`.
    let seed_rows = build_telemetry_seed_rows();
    let mut surviving_row_count = 0usize;
    for (id, sql) in &seed_rows {
        exec_sql(&full_oracle, sql).expect("seed full oracle");
        let shard_key = value_to_shard_key_bytes(&Value::Integer(*id));
        let owner_range = catalog_before
            .route_shard_key(&metrics_coll, &shard_key)
            .expect("route metric id to range");
        if node_id_from_identity(owner_range.owner()) != victim_id {
            exec_sql(&surviving_oracle, sql).expect("seed surviving oracle");
            surviving_row_count += 1;
        }
    }
    assert!(
        surviving_row_count > 0 && surviving_row_count < seed_rows.len(),
        "rows must split across victim and surviving regions: surviving={surviving_row_count}"
    );

    let cluster_sqls: Vec<String> = seed_rows.iter().map(|(_, sql)| sql.clone()).collect();
    let rt_seed = nodes[0].runtime.clone();
    tokio::task::spawn_blocking(move || {
        for sql in &cluster_sqls {
            exec_sql_with_retry(&rt_seed, sql);
        }
    })
    .await
    .expect("join cluster seed writes");
    sync_all_nodes(&nodes);

    let expected_full = extract_telemetry_rows_from_runtime(&full_oracle, TELEMETRY_AGG_SQL);
    let expected_surviving =
        extract_telemetry_rows_from_runtime(&surviving_oracle, TELEMETRY_AGG_SQL);

    // Baseline pre-outage check: full coverage matches full oracle.
    let pre_outage =
        http_query_json_with_retry(nodes[0].runtime.clone(), TELEMETRY_AGG_SQL, None, &[]).await;
    assert_telemetry_parity(
        &extract_telemetry_rows_from_http(&pre_outage),
        &expected_full,
        "pre-outage full cluster",
    );

    // Kill the victim regional owner and release all file/runtime handles cleanly.
    let victim = nodes.remove(victim_idx);
    let victim_port = victim.grpc_port;
    let victim_path = victim.db_path.clone();
    victim.kill_and_release().await;

    wait_for_cluster_ready(&nodes, 1).await;
    sync_all_nodes(&nodes);

    let survivor_rt = nodes[0].runtime.clone();

    // 1. Default (omitted allow_partial_regions) and explicit allow_partial_regions=false
    //    MUST fail closed with HTTP 503.
    let (default_status, default_body) =
        http_post_query(survivor_rt.clone(), TELEMETRY_AGG_SQL, None, &[]).await;
    assert_eq!(
        default_status, 503,
        "omitted allow_partial_regions must fail closed with 503 during region outage: {default_body}"
    );
    assert_eq!(default_body["ok"].as_bool(), Some(false));

    let (explicit_false_status, explicit_false_body) =
        http_post_query(survivor_rt.clone(), TELEMETRY_AGG_SQL, Some(false), &[]).await;
    assert_eq!(
        explicit_false_status, 503,
        "allow_partial_regions=false must fail closed with 503 during region outage: \
         {explicit_false_body}"
    );
    assert_eq!(explicit_false_body["ok"].as_bool(), Some(false));

    // 2. Opt-in allow_partial_regions=true returns HTTP 200 with exact surviving-regions
    //    aggregation parity AND explicit partial freshness metadata.
    let (partial_status, partial_body) =
        http_post_query(survivor_rt.clone(), TELEMETRY_AGG_SQL, Some(true), &[]).await;
    assert_eq!(
        partial_status, 200,
        "allow_partial_regions=true must return 200 during region outage: {partial_body}"
    );
    assert_eq!(partial_body["ok"].as_bool(), Some(true));
    let partial_rows = extract_telemetry_rows_from_http(&partial_body);
    assert_telemetry_parity(
        &partial_rows,
        &expected_surviving,
        "outage partial telemetry (body allow_partial_regions=true)",
    );

    let freshness = partial_body
        .get("freshness")
        .and_then(serde_json::Value::as_object)
        .unwrap_or_else(|| {
            panic!("expected `freshness` metadata in partial reply: {partial_body}")
        });
    assert_eq!(
        freshness
            .get("completeness")
            .and_then(serde_json::Value::as_str),
        Some("partial"),
        "freshness.completeness must be 'partial': {freshness:?}"
    );

    let omitted_partitions = freshness
        .get("omitted_partitions")
        .and_then(serde_json::Value::as_array)
        .expect("freshness.omitted_partitions array");
    assert!(
        !omitted_partitions.is_empty(),
        "freshness.omitted_partitions must list killed region's ranges: {freshness:?}"
    );
    let mut omitted_range_ids = BTreeSet::new();
    for entry in omitted_partitions {
        assert_eq!(
            entry.get("collection").and_then(serde_json::Value::as_str),
            Some("metrics"),
            "omitted partition collection mismatch: {entry}"
        );
        let rid = entry
            .get("range_id")
            .and_then(serde_json::Value::as_u64)
            .expect("omitted partition range_id u64");
        let reg = entry
            .get("region")
            .and_then(serde_json::Value::as_str)
            .expect("omitted partition region str");
        let reason = entry
            .get("reason")
            .and_then(serde_json::Value::as_str)
            .expect("omitted partition reason str");
        assert_eq!(reg, victim_region, "omitted partition region mismatch");
        assert!(!reason.is_empty(), "omitted partition reason must be set");
        omitted_range_ids.insert(rid);
    }
    assert_eq!(
        omitted_range_ids, victim_range_ids,
        "omitted_partitions must exactly match the killed node's owned ranges"
    );

    let regions_meta = freshness
        .get("regions")
        .and_then(serde_json::Value::as_object)
        .expect("freshness.regions object");
    let missing_entry = regions_meta
        .get(&victim_region)
        .and_then(serde_json::Value::as_object)
        .unwrap_or_else(|| {
            panic!(
                "freshness.regions must contain missing region `{victim_region}`: {regions_meta:?}"
            )
        });
    assert_eq!(
        missing_entry
            .get("status")
            .and_then(serde_json::Value::as_str),
        Some("missing"),
        "killed region `{victim_region}` must be marked missing: {missing_entry:?}"
    );
    for region in &surviving_regions {
        let present_entry = regions_meta
            .get(region)
            .and_then(serde_json::Value::as_object)
            .unwrap_or_else(|| {
                panic!(
                    "freshness.regions must contain surviving region `{region}`: {regions_meta:?}"
                )
            });
        assert_eq!(
            present_entry
                .get("status")
                .and_then(serde_json::Value::as_str),
            Some("present"),
            "surviving region `{region}` must be marked present: {present_entry:?}"
        );
    }

    // Also verify opt-in via HTTP header `X-RedDB-Allow-Partial-Regions: true`.
    let (hdr_status, hdr_body) = http_post_query(
        survivor_rt.clone(),
        TELEMETRY_AGG_SQL,
        None,
        &[("X-RedDB-Allow-Partial-Regions", "true")],
    )
    .await;
    assert_eq!(
        hdr_status, 200,
        "X-RedDB-Allow-Partial-Regions header must serve partial results: {hdr_body}"
    );
    assert_eq!(
        hdr_body["freshness"]["completeness"].as_str(),
        Some("partial")
    );
    assert_telemetry_parity(
        &extract_telemetry_rows_from_http(&hdr_body),
        &expected_surviving,
        "outage partial telemetry (X-RedDB-Allow-Partial-Regions header)",
    );

    // 3. Restart the killed regional owner on its exact persistent disk and port,
    //    then verify full 3-region coverage returns.
    let listener = bind_tcp_with_retry(victim_port).await;
    let restarted = boot_single_node(NodeBootParams {
        cluster_id: "step6-telemetry-outage-cluster".to_owned(),
        node_id: victim_id.clone(),
        grpc_port: victim_port,
        listener,
        db_path: victim_path,
        peers,
        domains,
        spread_key: Some(SpreadLevel::Region),
        replication_factor: 1,
        ranges_per_collection: 6,
        commit_policy: CommitPolicy::Local,
        failover_unreachable_ms: 60_000,
        lease_window_ms: 2_500,
        lease_safety_margin_ms: 2_200,
    })
    .await;
    nodes.push(restarted);

    wait_for_cluster_ready(&nodes, 2).await;
    wait_for_data_ready(&nodes).await;
    sync_all_nodes(&nodes);

    // Default (strict, allow_partial_regions=false) succeeds again with 100% full oracle parity.
    let recovered_strict =
        http_query_json_with_retry(survivor_rt.clone(), TELEMETRY_AGG_SQL, Some(false), &[]).await;
    assert_telemetry_parity(
        &extract_telemetry_rows_from_http(&recovered_strict),
        &expected_full,
        "post-restart strict telemetry",
    );

    // Opt-in partial flag also reports full results and complete freshness with zero omitted ranges.
    let recovered_opt_in =
        http_query_json_with_retry(survivor_rt, TELEMETRY_AGG_SQL, Some(true), &[]).await;
    assert_telemetry_parity(
        &extract_telemetry_rows_from_http(&recovered_opt_in),
        &expected_full,
        "post-restart allow_partial_regions=true telemetry",
    );
    if let Some(freshness_after) = recovered_opt_in
        .get("freshness")
        .and_then(serde_json::Value::as_object)
    {
        assert_eq!(
            freshness_after
                .get("completeness")
                .and_then(serde_json::Value::as_str),
            Some("complete"),
            "post-restart freshness.completeness must be 'complete': {freshness_after:?}"
        );
        let omitted_after = freshness_after
            .get("omitted_partitions")
            .and_then(serde_json::Value::as_array)
            .expect("post-restart omitted_partitions array");
        assert!(
            omitted_after.is_empty(),
            "post-restart omitted_partitions must be empty: {omitted_after:?}"
        );
    }

    let _ = full_oracle.graceful_shutdown(false);
    let _ = surviving_oracle.graceful_shutdown(false);
    for node in nodes {
        node.kill_and_release().await;
    }
}
