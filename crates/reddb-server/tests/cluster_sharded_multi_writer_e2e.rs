use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
extern crate reddb_server as reddb;
#[path = "../../../tests/support/prometheus.rs"]
mod prometheus;

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use reddb_grpc_proto::red_db_client::RedDbClient;
use reddb_grpc_proto::supervisor::red_db_supervisor_client::RedDbSupervisorClient;
use reddb_grpc_proto::supervisor::{ClusterRangeBatchRequest, ClusterTopologyRequest};
use reddb_grpc_proto::QueryRequest as GrpcQueryRequest;
use reddb_server::api::RedDBOptions;
use reddb_server::auth::{AuthConfig, AuthStore, Role};
use reddb_server::cluster::{
    ClusterConfig, ClusterPeerInfo, CollectionId, LiveClusterCoordinator, RangeId, RoutingPolicy,
};
use reddb_server::grpc::{GrpcServerOptions, RedDBGrpcServer};
use reddb_server::replication::supervisor::{SupervisorConfig, SupervisorMode, SupervisorNode};
use reddb_server::replication::{CommitPolicy, FailoverProfile};
use reddb_server::runtime::query_request::{
    ParamValue, PreparedRegistry, QueryRequest, QueryRequestExecutor,
};
use reddb_server::runtime::{OwnedQueryResult, RedDBRuntime};
use reddb_server::server::{RedDBServer, ServerOptions};
use reddb_types::Value;
use reddb_wire::legacy::WireValue;
use reddb_wire::redwire::{Frame, MessageKind};
use reddb_wire::replication::{ChangeOperation, ChangeRecord};
use serde_json::{json, Value as JsonValue};

fn bind_free_tcp() -> (TcpListener, u16) {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let p = l.local_addr().unwrap().port();
    (l, p)
}

fn exec_sql(
    rt: &RedDBRuntime,
    sql: &str,
) -> Result<OwnedQueryResult, reddb_server::api::RedDBError> {
    let prep = PreparedRegistry::new();
    QueryRequestExecutor::new(rt, &prep).execute(QueryRequest::sql(sql, Vec::new()))
}

fn must_sql(rt: &RedDBRuntime, sql: &str) -> OwnedQueryResult {
    exec_sql(rt, sql).unwrap_or_else(|e| panic!("{sql}: {e}"))
}

fn sql_err(rt: &RedDBRuntime, sql: &str) -> String {
    exec_sql(rt, sql).expect_err(sql).to_string()
}

fn sql_len(rt: &RedDBRuntime, sql: &str) -> usize {
    must_sql(rt, sql).result.records.len()
}

async fn on_rt<R: Send + 'static>(
    rt: &RedDBRuntime,
    f: impl FnOnce(&RedDBRuntime) -> R + Send + 'static,
) -> R {
    let rt = rt.clone();
    tokio::task::spawn_blocking(move || f(&rt)).await.unwrap()
}

async fn wait_until(secs: u64, poll_ms: u64, mut cond: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(secs);
    while !cond() {
        assert!(Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(poll_ms)).await;
    }
}

async fn wait_for(secs: u64, poll_ms: u64, mut cond: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(secs);
    while Instant::now() < deadline && !cond() {
        tokio::time::sleep(Duration::from_millis(poll_ms)).await;
    }
}

fn physical_rows(rt: &RedDBRuntime, table: &str) -> usize {
    rt.db()
        .store()
        .get_collection(table)
        .map(|c| {
            let mut n = 0usize;
            c.scan_for_each(None, |_| {
                n += 1;
                true
            });
            n
        })
        .unwrap_or(0)
}

fn http_request(port: u16, method: &str, path: &str, body: Option<&str>) -> (u16, String, String) {
    http_request_as(port, method, path, "application/json", body)
}

fn http_request_as(
    port: u16,
    method: &str,
    path: &str,
    content_type: &str,
    body: Option<&str>,
) -> (u16, String, String) {
    let mut s = TcpStream::connect(("127.0.0.1", port)).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    let payload = body.unwrap_or("");
    let req = format!(
        "{method} {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{payload}",
        payload.len()
    );
    s.write_all(req.as_bytes()).unwrap();
    let mut resp = String::new();
    s.read_to_string(&mut resp).unwrap();
    let (hdrs, body) = resp.split_once("\r\n\r\n").unwrap_or((&resp, ""));
    let status = hdrs
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|c| c.parse::<u16>().ok())
        .unwrap_or(0);
    (status, hdrs.to_string(), body.to_string())
}

async fn http_async(
    port: u16,
    method: &'static str,
    path: impl Into<String>,
    body: Option<String>,
) -> (u16, String, String) {
    let path = path.into();
    tokio::task::spawn_blocking(move || http_request(port, method, &path, body.as_deref()))
        .await
        .unwrap()
}

fn val_as_i64(val: Option<&Value>) -> Option<i64> {
    match val? {
        Value::Integer(n) | Value::BigInt(n) => Some(*n),
        Value::UnsignedInteger(u) => Some(*u as i64),
        _ => None,
    }
}

fn val_as_f64(val: Option<&Value>) -> f64 {
    match val {
        Some(Value::Float(f)) => *f,
        other => panic!("{other:?}"),
    }
}

fn query_i64(rt: &RedDBRuntime, sql: &str) -> i64 {
    let res = must_sql(rt, sql);
    res.result
        .records
        .first()
        .and_then(|r| r.iter_fields().find_map(|(_, v)| val_as_i64(Some(v))))
        .unwrap_or_else(|| panic!("{:?}", res.result.records))
}

fn read_count_star(rt: &RedDBRuntime, table: &str) -> i64 {
    query_i64(rt, &format!("SELECT COUNT(*) FROM {table}"))
}

async fn count_star(rt: &RedDBRuntime, table: &'static str) -> i64 {
    on_rt(rt, move |rt| read_count_star(rt, table)).await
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

#[derive(Clone, Copy)]
struct NodeTiming(u64, u64, u64, u64, u64, u64);

#[allow(clippy::too_many_arguments)]
async fn spawn_live_node(
    dir: &Path,
    node_id: String,
    grpc_l: TcpListener,
    grpc_port: u16,
    http_l: TcpListener,
    http_port: u16,
    peers: Vec<ClusterPeerInfo>,
    commit_policy: CommitPolicy,
    ranges: usize,
    t: NodeTiming,
    auth_enabled: bool,
) -> LiveClusterNode {
    let grpc_addr = format!("http://127.0.0.1:{grpc_port}");
    let http_addr = format!("http://127.0.0.1:{http_port}");
    let db_path = dir.join(&node_id).join("data.rdb");
    std::fs::create_dir_all(db_path.parent().unwrap()).unwrap();
    let rt = tokio::task::spawn_blocking(move || {
        RedDBRuntime::with_options(RedDBOptions::persistent(&db_path))
    })
    .await
    .unwrap()
    .unwrap();
    let sup_peers: Vec<_> = peers
        .iter()
        .map(ClusterPeerInfo::to_supervisor_peer)
        .collect();
    let mut sup_cfg = SupervisorConfig::from_failover_profile(
        node_id.clone(),
        grpc_addr.clone(),
        sup_peers,
        FailoverProfile::AGGRESSIVE,
    )
    .with_mode(SupervisorMode::ShardedCluster)
    .with_timings(t.0, t.1, t.2, t.3, t.4);
    if auth_enabled {
        sup_cfg = sup_cfg.with_shared_secret("b98-cluster-test-secret");
    }
    let sup = SupervisorNode::new_data(rt.clone(), sup_cfg);
    let cfg = ClusterConfig::new(
        "e2e-cluster",
        node_id.clone(),
        grpc_addr.clone(),
        http_addr,
        "",
        peers,
    )
    .with_replication_factor(3)
    .with_ranges_per_collection(ranges)
    .with_default_commit_policy(commit_policy)
    .with_failover_unreachable_ms(t.5);
    let coord = LiveClusterCoordinator::new(cfg, Arc::clone(&sup));
    coord
        .attach_runtime(rt.clone(), tokio::runtime::Handle::current())
        .unwrap();
    let auth = Arc::new(AuthStore::new(AuthConfig {
        enabled: auth_enabled,
        require_auth: auth_enabled,
        ..Default::default()
    }));
    if auth_enabled {
        auth.create_user("b98_reader", "b98-test-password", Role::Read)
            .unwrap();
        auth.create_user("b98_writer", "b98-test-password", Role::Write)
            .unwrap();
        auth.create_user_in_tenant(
            Some("acme"),
            "b98_tenant_writer",
            "b98-test-password",
            Role::Write,
        )
        .unwrap();
        rt.set_auth_store(Arc::clone(&auth));
    }
    let grpc_srv = RedDBGrpcServer::with_options(
        rt.clone(),
        GrpcServerOptions {
            bind_addr: format!("127.0.0.1:{grpc_port}"),
            tls: None,
        },
        auth,
    )
    .with_supervisor(Arc::clone(&sup));
    let grpc_task = tokio::spawn(async move {
        let _ = grpc_srv.serve_on(grpc_l).await;
    });
    let http_srv = RedDBServer::with_options(
        rt.clone(),
        ServerOptions {
            bind_addr: format!("127.0.0.1:{http_port}"),
            ..Default::default()
        },
    );
    LiveClusterNode {
        node_id,
        grpc_addr,
        http_port,
        runtime: rt,
        supervisor: sup,
        coordinator: coord,
        grpc_task,
        _http_thread: http_srv.serve_in_background_on(http_l),
    }
}

struct Cluster {
    nodes: Vec<LiveClusterNode>,
    _dir: tempfile::TempDir,
}

impl Drop for Cluster {
    fn drop(&mut self) {
        for n in self.nodes.drain(..) {
            n.kill();
        }
    }
}

impl Cluster {
    async fn boot(
        policy: CommitPolicy,
        ranges: usize,
        lease: u64,
        margin: u64,
        auth: bool,
    ) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let mut listeners = Vec::new();
        let mut peers = Vec::new();
        for idx in 1..=3 {
            let (gl, gp) = bind_free_tcp();
            let (hl, hp) = bind_free_tcp();
            let id = format!("node-{idx}");
            peers.push(ClusterPeerInfo::data(
                id.clone(),
                format!("http://127.0.0.1:{gp}"),
                format!("http://127.0.0.1:{hp}"),
                "",
            ));
            listeners.push((id, gl, gp, hl, hp));
        }
        let t = NodeTiming(40, 360, 80, lease, margin, 650);
        let mut nodes = Vec::with_capacity(3);
        for (id, gl, gp, hl, hp) in listeners {
            nodes.push(
                spawn_live_node(
                    dir.path(),
                    id,
                    gl,
                    gp,
                    hl,
                    hp,
                    peers.clone(),
                    policy,
                    ranges,
                    t,
                    auth,
                )
                .await,
            );
        }
        wait_until(15, 25, || {
            nodes.iter().any(|n| {
                n.supervisor.is_control_leader()
                    && n.supervisor.handle_status().peers_reachable >= 2
            }) && nodes.iter().all(|n| n.supervisor.has_valid_cluster_lease())
        })
        .await;
        Self { nodes, _dir: dir }
    }
    async fn quorum(ranges: usize) -> Self {
        Self::boot(CommitPolicy::Quorum, ranges, 2500, 2200, false).await
    }
    async fn auth(ranges: usize) -> Self {
        Self::boot(CommitPolicy::Quorum, ranges, 2500, 2200, true).await
    }
    async fn aggressive(ranges: usize) -> Self {
        let p = FailoverProfile::AGGRESSIVE;
        Self::boot(
            CommitPolicy::Quorum,
            ranges,
            p.lease_window_ms,
            p.lease_safety_margin_ms(),
            false,
        )
        .await
    }
    fn dir(&self) -> &Path {
        self._dir.path()
    }
    fn runtimes(&self) -> Vec<RedDBRuntime> {
        self.nodes.iter().map(|n| n.runtime.clone()).collect()
    }
    fn kill(&mut self, idx: usize) {
        self.nodes.remove(idx).kill();
    }
    async fn on<R: Send + 'static>(
        &self,
        idx: usize,
        f: impl FnOnce(&RedDBRuntime) -> R + Send + 'static,
    ) -> R {
        on_rt(&self.nodes[idx].runtime, f).await
    }
    async fn sql(&self, idx: usize, q: impl Into<String>) -> OwnedQueryResult {
        let q = q.into();
        self.on(idx, move |rt| must_sql(rt, &q)).await
    }
    async fn sqls(&self, idx: usize, qs: &'static [&'static str]) {
        self.on(idx, move |rt| {
            for q in qs {
                must_sql(rt, q);
            }
        })
        .await;
    }
    async fn count(&self, idx: usize, table: &'static str) -> i64 {
        count_star(&self.nodes[idx].runtime, table).await
    }
    async fn assert_counts(&self, table: &'static str, expected: i64) {
        for n in &self.nodes {
            assert_eq!(
                count_star(&n.runtime, table).await,
                expected,
                "{}",
                n.node_id
            );
        }
    }
    async fn wait_ranges(&self, expected: usize) {
        wait_until(5, 20, || {
            self.nodes
                .iter()
                .all(|n| n.coordinator.catalog_snapshot().range_count() == expected)
        })
        .await;
    }
    async fn wait_watermarks(&self, coll: &str, ranges: u64, expected_total: u64) {
        wait_until(5, 25, || {
            let wms: Vec<HashMap<u64, u64>> = self
                .nodes
                .iter()
                .map(|n| {
                    n.coordinator
                        .local_range_watermarks_proto()
                        .into_iter()
                        .filter(|w| w.collection == coll)
                        .map(|w| (w.range_id, w.applied_lsn))
                        .collect()
                })
                .collect();
            let total: u64 = (1..=ranges)
                .map(|r| {
                    wms.iter()
                        .filter_map(|m| m.get(&r).copied())
                        .max()
                        .unwrap_or(0)
                })
                .sum();
            total == expected_total
                && (1..=ranges).all(|r| {
                    let t = wms
                        .iter()
                        .filter_map(|m| m.get(&r).copied())
                        .max()
                        .unwrap_or(0);
                    t == 0 || wms.iter().all(|m| m.get(&r).copied().unwrap_or(0) == t)
                })
        })
        .await;
    }
    fn keys(&self, coll: &str, node: &str, start: i64, count: usize) -> Vec<i64> {
        let cat = self.nodes[0].coordinator.catalog_snapshot();
        let cid = CollectionId::new(coll).unwrap();
        let target = format!("CN={node}");
        let mut found = Vec::with_capacity(count);
        let mut k = start;
        while found.len() < count {
            if cat
                .route_shard_key(&cid, k.to_string().as_bytes())
                .is_some_and(|r| r.owner().as_str() == target)
            {
                found.push(k);
            }
            k += 1;
        }
        found
    }
    fn key(&self, coll: &str, node: &str, start: i64) -> i64 {
        self.keys(coll, node, start, 1)[0]
    }
    async fn post(&self, path: &'static str, body: JsonValue) -> (u16, String) {
        let (s, _, b) = http_async(
            self.nodes[0].http_port,
            "POST",
            path,
            Some(body.to_string()),
        )
        .await;
        (s, b)
    }
    async fn get(&self, path: &'static str) -> (u16, String) {
        let (s, _, b) = http_async(self.nodes[0].http_port, "GET", path, None).await;
        (s, b)
    }
    async fn set_rf(&self, tables: &[&str], rf: u16) {
        for t in tables {
            let body = json!({"collection": t, "replication_factor": rf});
            assert_eq!(self.post("/cluster/tiering/policy", body).await.0, 200);
        }
        wait_until(5, 20, || {
            self.nodes
                .iter()
                .all(|n| n.coordinator.tiering_policies().len() == tables.len())
        })
        .await;
    }
    async fn add_fourth(&mut self, ranges: usize, t: NodeTiming) -> (ClusterPeerInfo, u16) {
        let (gl, gp) = bind_free_tcp();
        let (hl, hp) = bind_free_tcp();
        let p4 = ClusterPeerInfo::data(
            "node-4",
            format!("http://127.0.0.1:{gp}"),
            format!("http://127.0.0.1:{hp}"),
            "",
        );
        let mut peers: Vec<_> = self
            .nodes
            .iter()
            .map(|n| {
                ClusterPeerInfo::data(
                    n.node_id.clone(),
                    n.grpc_addr.clone(),
                    format!("http://127.0.0.1:{}", n.http_port),
                    "",
                )
            })
            .collect();
        peers.push(p4.clone());
        let node = spawn_live_node(
            self._dir.path(),
            "node-4".into(),
            gl,
            gp,
            hl,
            hp,
            peers,
            CommitPolicy::Quorum,
            ranges,
            t,
            false,
        )
        .await;
        self.nodes.push(node);
        (p4, hp)
    }
    async fn setup_auth_tables(&self, prefix: &str) {
        let p = prefix.to_string();
        self.on(0, move |rt| {
            for q in [
                format!("CREATE TABLE {p}_events (id BIGINT PRIMARY KEY, v BIGINT) PARTITION BY HASH (id)"),
                format!("CREATE TABLE {p}_tenant_events (id BIGINT PRIMARY KEY, tenant_id TEXT, v BIGINT) PARTITION BY HASH (id) TENANT BY (tenant_id)"),
                format!("CREATE TABLE {p}_rls_events (id BIGINT PRIMARY KEY, v BIGINT) PARTITION BY HASH (id)"),
                format!("CREATE POLICY {p}_small_only ON {p}_rls_events FOR INSERT USING (v < 10)"),
                format!("ALTER TABLE {p}_rls_events ENABLE ROW LEVEL SECURITY"),
            ] {
                must_sql(rt, &q);
            }
        })
        .await;
        self.wait_ranges(18).await;
    }
    fn auth_tokens(&self) -> (String, String, String) {
        let a = self.nodes[0].runtime.auth_store().unwrap();
        (
            a.authenticate("b98_reader", "b98-test-password")
                .unwrap()
                .token,
            a.authenticate("b98_writer", "b98-test-password")
                .unwrap()
                .token,
            a.authenticate_in_tenant(Some("acme"), "b98_tenant_writer", "b98-test-password")
                .unwrap()
                .token,
        )
    }
}

async fn serve_redwire(rt: &RedDBRuntime) -> (SocketAddr, tokio::task::JoinHandle<()>) {
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    let rt = Arc::new(rt.clone());
    let task = tokio::spawn(async move {
        let _ = reddb_server::wire::redwire::start_redwire_listener_on(l, rt).await;
    });
    (addr, task)
}

struct RwConn(tokio::net::TcpStream);

impl RwConn {
    async fn connect(addr: SocketAddr, method: &str, name: &str, auth_payload: Vec<u8>) -> Self {
        use tokio::io::AsyncWriteExt;
        let mut s = tokio::net::TcpStream::connect(addr).await.unwrap();
        s.write_all(&[reddb_wire::redwire::REDWIRE_MAGIC, 1])
            .await
            .unwrap();
        let hello =
            reddb_wire::redwire::build_client_hello_frame(1, [method], 0, Some(name)).unwrap();
        reddb_wire::redwire::write_frame_async(&mut s, &hello)
            .await
            .unwrap();
        assert_eq!(
            reddb_wire::redwire::read_frame_async(&mut s)
                .await
                .unwrap()
                .kind,
            MessageKind::HelloAck
        );
        let auth = reddb_wire::redwire::build_auth_response_frame(2, auth_payload).unwrap();
        reddb_wire::redwire::write_frame_async(&mut s, &auth)
            .await
            .unwrap();
        assert_eq!(
            reddb_wire::redwire::read_frame_async(&mut s)
                .await
                .unwrap()
                .kind,
            MessageKind::AuthOk
        );
        Self(s)
    }
    async fn bearer(addr: SocketAddr, token: &str) -> Self {
        let p = reddb_wire::redwire::build_auth_response_bearer_payload(token);
        Self::connect(addr, "bearer", "b98", p).await
    }
    async fn anon(addr: SocketAddr) -> Self {
        Self::connect(addr, "anonymous", "cluster-e2e", b"{}".to_vec()).await
    }
    async fn rpc(&mut self, cid: u64, kind: MessageKind, payload: Vec<u8>) -> Frame {
        let f = reddb_wire::redwire::build_request_frame(cid, kind, payload).unwrap();
        reddb_wire::redwire::write_frame_async(&mut self.0, &f)
            .await
            .unwrap();
        reddb_wire::redwire::read_frame_async(&mut self.0)
            .await
            .unwrap()
    }
    async fn rpc_kind(&mut self, cid: u64, kind: MessageKind, payload: Vec<u8>, exp: MessageKind) {
        assert_eq!(self.rpc(cid, kind, payload).await.kind, exp);
    }
    async fn sql(&mut self, cid: u64, q: &str) -> Frame {
        self.rpc(cid, MessageKind::Query, q.as_bytes().to_vec())
            .await
    }
    async fn sql_kind(&mut self, cid: u64, q: &str, exp: MessageKind) {
        assert_eq!(self.sql(cid, q).await.kind, exp);
    }
    async fn bulk(
        &mut self,
        cid: u64,
        kind: MessageKind,
        coll: &str,
        cols: &[&str],
        rows: &[Vec<WireValue>],
    ) -> Frame {
        let p = reddb_wire::redwire::encode_bulk_binary_payload(coll, cols, rows).unwrap();
        self.rpc(cid, kind, p).await
    }
    async fn select_ids(&mut self, cid: u64, q: &str) -> Vec<i64> {
        let p = reddb_wire::query_with_params::encode_query_with_params(q, &[]).unwrap();
        let f = reddb_wire::redwire::build_query_with_params_frame(cid, p).unwrap();
        reddb_wire::redwire::write_frame_async(&mut self.0, &f)
            .await
            .unwrap();
        let reply = reddb_wire::redwire::read_frame_async(&mut self.0)
            .await
            .unwrap();
        let text = String::from_utf8_lossy(&reply.payload);
        assert_eq!(reply.kind, MessageKind::Result);
        let ans: JsonValue = serde_json::from_str(&text).unwrap();
        let mut ids: Vec<i64> = ans["result"]["records"]
            .as_array()
            .unwrap_or_else(|| panic!("{q} {text}"))
            .iter()
            .map(|r| {
                let id = &r["values"]["id"];
                id.as_i64()
                    .or_else(|| id.as_f64().map(|v| v as i64))
                    .unwrap_or_else(|| panic!("{q} {text}"))
            })
            .collect();
        ids.sort_unstable();
        ids
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn remote_write_quorum_survives_owner_loss_and_preserves_tenant() {
    use prometheus::get_with_headers;
    let mut c = Cluster::quorum(1).await;
    c.sql(0, "CREATE METRICS telemetry").await;
    let coll = CollectionId::new("telemetry").unwrap();
    let owner = |n: &LiveClusterNode| {
        let snap = n.coordinator.catalog_snapshot();
        let r = snap.route_shard_key(&coll, b"any")?;
        Some((r.owner().as_str().to_owned(), r.epoch().value()))
    };
    wait_until(5, 20, || c.nodes.iter().all(|n| owner(n).is_some())).await;
    let (first_owner, epoch) = owner(&c.nodes[0]).unwrap();
    let idx = c
        .nodes
        .iter()
        .position(|n| first_owner == format!("CN={}", n.node_id))
        .unwrap();
    fn write(rt: RedDBRuntime, ts: i64) -> (u16, String) {
        let req = prometheus::WriteRequest {
            timeseries: vec![prometheus::TimeSeries {
                labels: vec![
                    prometheus::label("__name__", "up"),
                    prometheus::label("database_id", "orders"),
                ],
                samples: vec![prometheus::sample(42.0, ts)],
            }],
        };
        prometheus::post_remote_write_with_headers(
            rt,
            "telemetry",
            &req,
            &[("X-RedDB-Tenant", "south")],
        )
    }
    assert_eq!(
        c.on(idx, move |rt| write(rt.clone(), 1_704_067_200_000).0)
            .await,
        204
    );
    c.kill(idx);
    wait_until(10, 25, || {
        c.nodes
            .iter()
            .all(|n| owner(n).is_some_and(|(id, cur)| id != first_owner && cur > epoch))
    })
    .await;
    let (promoted, _) = owner(&c.nodes[0]).unwrap();
    let idx = c
        .nodes
        .iter()
        .position(|n| promoted == format!("CN={}", n.node_id))
        .unwrap();
    c.on(idx, move |rt| {
        let sel = prometheus::encode_query_value(r#"up{database_id="orders"}"#);
        let path =
            format!("/api/v1/query_range?query={sel}&start=1704067200&end=1704067260&step=60");
        let read = |tenant: &str| {
            let (s, body) = get_with_headers(rt.clone(), &path, &[("X-RedDB-Tenant", tenant)]);
            assert_eq!(s, 200);
            serde_json::from_str::<JsonValue>(&body).unwrap()["data"]["result"].clone()
        };
        assert_eq!(read("north"), json!([]));
        let series = read("south");
        assert_eq!(series[0]["values"][0][1], "42");
        assert_eq!(series[0]["metric"]["database_id"], "orders");
        assert_eq!(read_count_star(rt, "telemetry"), 1);
        let (s, body) = prometheus::get(rt.clone(), &path);
        assert_eq!(s, 200);
        assert_eq!(
            serde_json::from_str::<JsonValue>(&body).unwrap()["data"]["result"],
            json!([])
        );
    })
    .await;
    c.kill(1 - idx);
    wait_until(6, 25, || !c.nodes[0].supervisor.has_valid_cluster_lease()).await;
    let status = c
        .on(0, move |rt| write(rt.clone(), 1_704_067_260_000).0)
        .await;
    assert!(!matches!(status, 200..=299));
    assert_eq!(
        c.nodes[0]
            .runtime
            .db()
            .store()
            .get_collection("telemetry")
            .unwrap()
            .count(),
        1
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn remote_write_forwards_whole_batch_across_ranges_without_truncation() {
    use prometheus::{label, post_remote_write_with_headers, sample};
    let c = Cluster::quorum(3).await;
    c.sql(0, "CREATE METRICS telemetry").await;
    c.wait_ranges(3).await;
    for index in 0..c.nodes.len() {
        c.on(index, move |rt| {
            let samples = if index == 0 { 4097 } else { 1 };
            let req = prometheus::WriteRequest {
                timeseries: vec![prometheus::TimeSeries {
                    labels: vec![
                        label("__name__", "up"),
                        label("instance", &index.to_string()),
                    ],
                    samples: (0..samples)
                        .map(|i| sample(1.0, 1_704_067_200_000 + i))
                        .collect(),
                }],
            };
            let hdrs = [("X-RedDB-Tenant", "south"), ("X-RedDB-Namespace", "prod")];
            assert_eq!(
                post_remote_write_with_headers(rt.clone(), "telemetry", &req, &hdrs).0,
                204
            );
            let mut bad = req;
            bad.timeseries[0].samples = vec![sample(2.0, 1_704_067_300_000), sample(1.0, -1)];
            let (s, body) = post_remote_write_with_headers(rt.clone(), "telemetry", &bad, &hdrs);
            assert_eq!(s, 400);
            assert!(body.contains("timestamp must be non-negative"));
            assert_eq!(
                prometheus::post_remote_write(rt.clone(), "telemetry", &bad).0,
                400
            );
        })
        .await;
    }
    wait_until(8, 30, || {
        c.nodes.iter().all(|n| {
            n.runtime
                .db()
                .store()
                .get_collection("telemetry")
                .unwrap()
                .count()
                == 4099
        })
    })
    .await;
    assert_eq!(c.count(0, "telemetry").await, 4099);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn a_cluster_read_returns_more_than_four_mebibytes_per_server() {
    let c = Cluster::quorum(3).await;
    let runtimes = c.runtimes();
    c.sqls(
        0,
        &[
            "CREATE TABLE pages (id INT, body TEXT)",
            "CREATE TABLE blobs (id INT, body TEXT)",
        ],
    )
    .await;
    c.wait_ranges(6).await;
    let blobs = c.keys("blobs", &c.nodes[1].node_id, 0, 49);
    tokio::task::spawn_blocking(move || {
        let first = &runtimes[0];
        let body = "x".repeat(12 * 1024);
        for start in (0..1500).step_by(50) {
            let rows: Vec<_> = (start..start + 50)
                .map(|id| format!("({id}, '{body}')"))
                .collect();
            must_sql(
                first,
                &format!("INSERT INTO pages (id, body) VALUES {}", rows.join(",")),
            );
        }
        for rt in &runtimes {
            let ids = |q: &str| -> BTreeSet<i64> {
                let ans = must_sql(rt, q);
                let recs = &ans.result.records;
                assert!(recs.iter().all(
                    |r| matches!(r.get("body"), Some(Value::Text(t)) if t.len() == body.len())
                ));
                let ids: BTreeSet<_> = recs
                    .iter()
                    .filter_map(|r| val_as_i64(r.get("id")))
                    .collect();
                assert_eq!(ids.len(), recs.len());
                ids
            };
            assert_eq!(ids("SELECT * FROM pages"), (0..1500).collect());
            assert_eq!(ids("SELECT * FROM pages LIMIT 1000").len(), 1000);
        }
        let body = "\u{1}".repeat(128 * 1024);
        for ids in blobs.chunks(7) {
            let rows: Vec<_> = ids.iter().map(|id| format!("({id}, '{body}')")).collect();
            must_sql(
                first,
                &format!("INSERT INTO blobs (id, body) VALUES {}", rows.join(",")),
            );
        }
        let started = Instant::now();
        assert!(sql_err(first, "SELECT * FROM blobs").contains("too large for one message"));
        assert!(started.elapsed() < Duration::from_secs(10));
        assert_eq!(read_count_star(first, "blobs"), 49);
        assert_eq!(sql_len(first, "SELECT id FROM blobs"), 49);
        let from = blobs.iter().copied().max().unwrap();
        for (rest, rows) in [
            ("LIMIT 5".to_owned(), 5),
            ("LIMIT 5 OFFSET 10".to_owned(), 5),
            (format!("WHERE id = {from} LIMIT 5"), 1),
            (format!("WHERE id < {from} LIMIT 3 OFFSET 2"), 3),
        ] {
            assert_eq!(sql_len(first, &format!("SELECT * FROM blobs {rest}")), rows);
        }
        assert!(sql_err(first, "SELECT * FROM blobs LIMIT 1 OFFSET 48")
            .contains("too large for one message"));
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn split_inserts_write_to_a_declared_keyword_column() {
    let c = Cluster::quorum(3).await;
    c.sql(
        0,
        r#"CREATE TABLE logs (id INT PRIMARY KEY, "level" TEXT, note TEXT)"#,
    )
    .await;
    wait_until(5, 20, || {
        c.nodes.iter().all(|n| {
            n.coordinator.catalog_snapshot().range_count() == 3
                && n.runtime.db().collection_contract("logs").is_some()
        })
    })
    .await;
    let mut keys = c.keys("logs", &c.nodes[1].node_id, 1, 2);
    keys.extend(c.keys("logs", &c.nodes[2].node_id, 1, 2));
    let single = c.key("logs", &c.nodes[1].node_id, 1_000);
    let rows: Vec<_> = keys.iter().map(|k| format!("('warn', {k})")).collect();
    keys.push(single);
    let stmts = [
        format!("INSERT INTO logs (level, id) VALUES {}", rows.join(", ")),
        format!("INSERT INTO logs (level, id) VALUES ('warn', {single})"),
    ];
    c.on(0, move |rt| {
        for q in &stmts {
            must_sql(rt, q);
        }
    })
    .await;
    let exp = keys.len();
    wait_until(8, 30, || {
        c.nodes.iter().all(|n| {
            n.runtime
                .db()
                .store()
                .get_collection("logs")
                .unwrap()
                .count()
                == exp
        })
    })
    .await;
    for i in 0..c.nodes.len() {
        c.on(i, move |rt| {
            let res = must_sql(rt, r#"SELECT id, "level", "LEVEL" FROM logs"#);
            assert_eq!(res.result.records.len(), exp);
            for rec in &res.result.records {
                assert_eq!(rec.get("level"), Some(&Value::text("warn")));
                assert!(matches!(rec.get("LEVEL"), None | Some(Value::Null)));
            }
        })
        .await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn former_owner_resumes_mirroring_after_each_range_transfer() {
    let c = Cluster::quorum(1).await;
    c.sql(
        0,
        "CREATE TABLE handoff (id BIGINT PRIMARY KEY, v TEXT) PARTITION BY HASH (id)",
    )
    .await;
    let coll = CollectionId::new("handoff").unwrap();
    let leader = c
        .nodes
        .iter()
        .find(|n| n.supervisor.is_control_leader())
        .unwrap();
    for (round, owner) in [0, 1, 2, 0].into_iter().enumerate() {
        let target = &c.nodes[owner];
        if round > 0 {
            leader
                .coordinator
                .rebalance_range_online("handoff", 1, &target.node_id)
                .await
                .unwrap();
        }
        let target_cn = format!("CN={}", target.node_id);
        wait_until(5, 20, || {
            c.nodes.iter().all(|n| {
                n.coordinator
                    .catalog_snapshot()
                    .route_shard_key(&coll, b"1")
                    .is_some_and(|r| r.owner().as_str() == target_cn)
            })
        })
        .await;
        c.sql(
            owner,
            format!("INSERT INTO handoff (id, v) VALUES ({round}, 'value')"),
        )
        .await;
        wait_until(3, 20, || {
            c.nodes
                .iter()
                .all(|n| n.coordinator.local_range_applied_lsn("handoff", 1) >= round as u64 + 1)
        })
        .await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn b103_authenticated_cluster_sql_enforces_roles_and_remote_row_policies() {
    let c = Cluster::auth(6).await;
    c.setup_auth_tables("b103").await;
    let local = c.keys("b103_events", "node-1", 1, 2);
    let remote = c.keys("b103_events", "node-2", 1000, 2);
    let t_local = c.key("b103_tenant_events", "node-1", 2000);
    let t_remote = c.keys("b103_tenant_events", "node-2", 3_000_000, 3);
    let rls_local = c.key("b103_rls_events", "node-1", 4000);
    let rls_remote = c.keys("b103_rls_events", "node-2", 5_000_000, 2);
    for n in &c.nodes {
        n.runtime
            .auth_store()
            .unwrap()
            .create_user_in_tenant(
                Some("globex"),
                "b103_other_tenant",
                "b98-test-password",
                Role::Read,
            )
            .unwrap();
    }
    let (r_tok, w_tok, t_tok) = c.auth_tokens();
    let other_tok = c.nodes[0]
        .runtime
        .auth_store()
        .unwrap()
        .authenticate_in_tenant(Some("globex"), "b103_other_tenant", "b98-test-password")
        .unwrap()
        .token;
    let (addr, rw_task) = serve_redwire(&c.nodes[0].runtime).await;
    let mut reader = RwConn::bearer(addr, &r_tok).await;
    let mut writer = RwConn::bearer(addr, &w_tok).await;
    let mut t_writer = RwConn::bearer(addr, &t_tok).await;
    let mut other = RwConn::bearer(addr, &other_tok).await;
    for (cid, k) in [
        (10, local[0]),
        (11, remote[0]),
        (12, local[1]),
        (13, remote[1]),
    ] {
        let q = format!("INSERT INTO b103_events (id, v) VALUES ({k}, 7)");
        writer.sql_kind(cid, &q, MessageKind::Result).await;
    }
    let mut cid = 20;
    for k in [local[0], remote[0]] {
        for q in [
            format!("INSERT INTO b103_events (id, v) VALUES ({k}, 99)"),
            format!("UPDATE b103_events SET v=99 WHERE id={k}"),
            format!("DELETE FROM b103_events WHERE id={k}"),
        ] {
            reader.sql_kind(cid, &q, MessageKind::Error).await;
            cid += 1;
        }
    }
    assert_eq!(c.count(0, "b103_events").await, 4);
    let q =
        format!("INSERT INTO b103_tenant_events (id, tenant_id, v) VALUES ({t_local}, 'acme', 7)");
    t_writer.sql_kind(30, &q, MessageKind::Result).await;
    let &[foreign, own, refused] = t_remote.as_slice() else {
        panic!()
    };
    let q = format!(
        "INSERT INTO b103_tenant_events (id, tenant_id, v) VALUES ({foreign}, 'globex', 7)"
    );
    c.sql(1, q).await;
    let q = format!(
        "INSERT INTO b103_tenant_events (id, tenant_id, v) VALUES ({refused}, 'globex', 7)"
    );
    let reply = t_writer.sql(31, &q).await;
    assert_eq!(reply.kind, MessageKind::Error);
    let msg = String::from_utf8_lossy(&reply.payload);
    assert!(msg.contains("INSERT tenant discriminator 'tenant_id' must match active tenant 'acme'"));
    let q = format!("INSERT INTO b103_tenant_events (id, tenant_id, v) VALUES ({own}, 'acme', 7)");
    t_writer.sql_kind(32, &q, MessageKind::Result).await;
    for (cid, filter, expected) in [
        (33, format!("WHERE id = {own}"), vec![own]),
        (34, format!("WHERE id = {foreign}"), vec![]),
        (35, String::new(), vec![t_local, own]),
        (36, "WHERE v = 7".into(), vec![t_local, own]),
        (37, "WHERE tenant_id = 'globex'".into(), vec![]),
    ] {
        let q = format!("SELECT id FROM b103_tenant_events {filter}");
        assert_eq!(t_writer.select_ids(cid, &q).await, expected);
    }
    t_writer
        .sql(
            38,
            &format!("UPDATE b103_tenant_events SET v = 99 WHERE id = {foreign}"),
        )
        .await;
    t_writer
        .sql(
            39,
            &format!("DELETE FROM b103_tenant_events WHERE id = {foreign}"),
        )
        .await;
    let q = format!("SELECT id FROM b103_tenant_events WHERE id = {foreign} AND v = 7");
    assert_eq!(other.select_ids(45, &q).await, [foreign]);
    let stored = |n: &LiveClusterNode, tbl: &str, key: i64| {
        let mut out = Vec::new();
        n.runtime
            .db()
            .store()
            .get_collection(tbl)
            .unwrap()
            .scan_for_each(None, |e| {
                if let Some(row) = e.data.as_row() {
                    if val_as_i64(row.get_field("id")) == Some(key) {
                        out.push(val_as_i64(row.get_field("v")));
                    }
                }
                true
            });
        out
    };
    assert_eq!(
        stored(&c.nodes[1], "b103_tenant_events", foreign),
        [Some(7)]
    );
    assert_eq!(stored(&c.nodes[1], "b103_tenant_events", own), [Some(7)]);
    for n in &c.nodes {
        assert!(stored(n, "b103_tenant_events", refused).is_empty());
    }
    let &[rls_refused, rls_other] = rls_remote.as_slice() else {
        panic!()
    };
    for (cid, k, v, allowed) in [
        (40, rls_local, 7, true),
        (41, rls_other, 7, true),
        (42, rls_refused, 99, false),
    ] {
        let q = format!("INSERT INTO b103_rls_events (id, v) VALUES ({k}, {v})");
        let r = writer.sql(cid, &q).await;
        if allowed {
            assert_eq!(r.kind, MessageKind::Result);
        } else {
            assert_eq!(r.kind, MessageKind::Error);
            assert!(String::from_utf8_lossy(&r.payload).contains("row-level security"));
        }
    }
    for n in &c.nodes {
        assert!(stored(n, "b103_rls_events", rls_refused).is_empty());
    }
    assert_eq!(stored(&c.nodes[1], "b103_rls_events", rls_other), [Some(7)]);
    for (cid, filter) in [
        (43, format!("WHERE id = {rls_local}")),
        (44, format!("WHERE id = {rls_other}")),
        (46, String::new()),
    ] {
        let q = format!("SELECT id FROM b103_rls_events {filter}");
        assert!(writer.select_ids(cid, &q).await.is_empty());
    }
    rw_task.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn b103_no_auth_cluster_remote_sql_still_works() {
    let c = Cluster::quorum(6).await;
    c.sql(
        0,
        "CREATE TABLE b103_open_events (id BIGINT PRIMARY KEY, v BIGINT) PARTITION BY HASH (id)",
    )
    .await;
    c.wait_ranges(6).await;
    let key = c.key("b103_open_events", "node-2", 1000);
    c.on(0, move |rt| {
        must_sql(
            rt,
            &format!("INSERT INTO b103_open_events (id, v) VALUES ({key}, 7)"),
        );
        assert_eq!(read_count_star(rt, "b103_open_events"), 1);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn b98_authenticated_cluster_binary_bulk_preserves_role_tenant_and_rls() {
    let c = Cluster::auth(6).await;
    c.setup_auth_tables("b98").await;
    let ord_l = c.keys("b98_events", "node-1", 1, 3);
    let ord_r = c.keys("b98_events", "node-2", 1000, 4);
    let t_local = c.key("b98_tenant_events", "node-1", 2000);
    let t_remote = c.key("b98_tenant_events", "node-2", 3000);
    let rls_local = c.key("b98_rls_events", "node-1", 4000);
    let rls_remote = c.key("b98_rls_events", "node-2", 5000);
    let (r_tok, w_tok, t_tok) = c.auth_tokens();
    let (addr, rw_task) = serve_redwire(&c.nodes[0].runtime).await;
    let mut reader = RwConn::bearer(addr, &r_tok).await;
    let mut writer = RwConn::bearer(addr, &w_tok).await;
    let mut t_writer = RwConn::bearer(addr, &t_tok).await;
    for (cid, kind, keys) in [
        (10, MessageKind::BulkInsertBinary, vec![ord_l[0]]),
        (11, MessageKind::BulkInsertBinary, vec![ord_r[0]]),
        (12, MessageKind::BulkInsertPrevalidated, vec![ord_r[1]]),
        (13, MessageKind::BulkInsertBinary, vec![ord_l[0], ord_r[0]]),
    ] {
        let rows: Vec<_> = keys
            .into_iter()
            .map(|k| vec![WireValue::I64(k), WireValue::I64(7)])
            .collect();
        let r = reader
            .bulk(cid, kind, "b98_events", &["id", "v"], &rows)
            .await;
        assert_eq!(r.kind, MessageKind::Error);
    }
    assert_eq!(c.count(0, "b98_events").await, 0);
    for (cid, kind, keys) in [
        (20, MessageKind::BulkInsertBinary, vec![ord_l[1]]),
        (21, MessageKind::BulkInsertBinary, vec![ord_r[2]]),
        (22, MessageKind::BulkInsertPrevalidated, vec![ord_r[3]]),
        (23, MessageKind::BulkInsertBinary, vec![ord_l[2], ord_r[1]]),
    ] {
        let rows: Vec<_> = keys
            .into_iter()
            .map(|k| vec![WireValue::I64(k), WireValue::I64(7)])
            .collect();
        let r = writer
            .bulk(cid, kind, "b98_events", &["id", "v"], &rows)
            .await;
        assert_eq!(r.kind, MessageKind::BulkOk);
    }
    for (cid, k, tenant, exp) in [
        (30, t_local, "acme", MessageKind::BulkOk),
        (31, t_remote, "globex", MessageKind::Error),
    ] {
        let rows = [vec![
            WireValue::I64(k),
            WireValue::Text(tenant.into()),
            WireValue::I64(7),
        ]];
        let r = t_writer
            .bulk(
                cid,
                MessageKind::BulkInsertBinary,
                "b98_tenant_events",
                &["id", "tenant_id", "v"],
                &rows,
            )
            .await;
        assert_eq!(r.kind, exp);
    }
    for (cid, kind, k, v, exp) in [
        (
            32,
            MessageKind::BulkInsertBinary,
            rls_local,
            7,
            MessageKind::BulkOk,
        ),
        (
            33,
            MessageKind::BulkInsertPrevalidated,
            rls_remote,
            99,
            MessageKind::Error,
        ),
    ] {
        let rows = [vec![WireValue::I64(k), WireValue::I64(v)]];
        let r = writer
            .bulk(cid, kind, "b98_rls_events", &["id", "v"], &rows)
            .await;
        assert_eq!(r.kind, exp);
    }
    rw_task.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn three_node_multi_writer_quorum_scaling_and_any_node_routing() {
    let c = Cluster::quorum(6).await;
    c.sql(0, "CREATE TABLE orders (id BIGINT PRIMARY KEY, tenant TEXT, amount BIGINT) PARTITION BY HASH (id)").await;
    c.wait_ranges(6).await;
    let (status, _, topo_body) =
        http_request(c.nodes[1].http_port, "GET", "/cluster/topology", None);
    assert_eq!(status, 200);
    let tj: JsonValue = serde_json::from_str(&topo_body).unwrap();
    assert_eq!(
        (
            tj["ranges"].as_array().unwrap().len(),
            tj["peers"].as_array().unwrap().len()
        ),
        (6, 3)
    );
    let mut sup = RedDbSupervisorClient::connect(c.nodes[2].grpc_addr.clone())
        .await
        .unwrap();
    let rpc = sup
        .get_cluster_topology(ClusterTopologyRequest {
            collection: "orders".into(),
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(rpc.ranges.len(), 6);
    let keys_by: Vec<_> = ["node-1", "node-2", "node-3"]
        .into_iter()
        .map(|n| c.keys("orders", n, 1, 40))
        .collect();
    let writers: Vec<_> = keys_by
        .iter()
        .enumerate()
        .map(|(i, keys)| {
            let (rt, tag, keys) = (
                c.nodes[i].runtime.clone(),
                c.nodes[i].node_id.clone(),
                keys.clone(),
            );
            tokio::task::spawn_blocking(move || {
                for k in keys {
                    must_sql(
                        &rt,
                        &format!(
                            "INSERT INTO orders (id, tenant, amount) VALUES ({k}, '{tag}', {})",
                            k * 10
                        ),
                    );
                }
            })
        })
        .collect();
    for w in writers {
        w.await.unwrap();
    }
    let extra_n2 = c.key("orders", "node-2", 50_000);
    let sample_n3 = keys_by[2][0];
    c.on(0, move |rt| {
        must_sql(
            rt,
            &format!(
                "INSERT INTO orders (id, tenant, amount) VALUES ({extra_n2}, 'forwarded', 999)"
            ),
        );
        for (k, exp) in [(extra_n2, 999), (sample_n3, sample_n3 * 10)] {
            let r = must_sql(
                rt,
                &format!("SELECT id, tenant, amount FROM orders WHERE id = {k}"),
            );
            assert_eq!(r.result.records.len(), 1);
            assert_eq!(val_as_i64(r.result.records[0].get("amount")), Some(exp));
        }
    })
    .await;
    assert!(c.nodes[0].coordinator.forward_metrics().succeeded() >= 3);
    c.assert_counts("orders", 121).await;
    c.nodes[0]
        .coordinator
        .set_routing_policy(RoutingPolicy::redirect_only());
    let redirect_sql = format!("SELECT * FROM orders WHERE id = {}", keys_by[1][0]);
    let exp_owner = format!("http://127.0.0.1:{}", c.nodes[1].http_port);
    let q_body = format!(r#"{{"query":"{redirect_sql}"}}"#);
    let (status, hdrs, body) = http_request(c.nodes[0].http_port, "POST", "/query", Some(&q_body));
    assert_eq!(status, 421);
    assert!(hdrs.to_ascii_lowercase().contains("x-reddb-moved:"));
    let env: JsonValue = serde_json::from_str(&body).unwrap();
    assert_eq!(
        (env["code"].as_str(), env["moved"]["owner_addr"].as_str()),
        (Some("MOVED"), Some(exp_owner.as_str()))
    );
    let exp_slot = env["moved"]["slot"].as_u64().unwrap() as u16;
    let mut grpc = RedDbClient::connect(c.nodes[0].grpc_addr.clone())
        .await
        .unwrap();
    let req = GrpcQueryRequest {
        query: redirect_sql.clone(),
        entity_types: Vec::new(),
        capabilities: Vec::new(),
        params: Vec::new(),
    };
    let err = grpc.query(req).await.unwrap_err();
    assert_eq!(err.code(), tonic::Code::FailedPrecondition);
    let gm: JsonValue = serde_json::from_str(
        err.metadata()
            .get("x-reddb-moved")
            .unwrap()
            .to_str()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(
        (gm["owner_addr"].as_str(), gm["slot"].as_u64()),
        (Some(exp_owner.as_str()), Some(u64::from(exp_slot)))
    );
    let (rw_addr, rw_task) = serve_redwire(&c.nodes[0].runtime).await;
    let mut s = RwConn::anon(rw_addr).await;
    let moved = s.sql(42, &redirect_sql).await;
    assert_eq!(
        (moved.kind, moved.correlation_id),
        (MessageKind::MovedRedirect, 42)
    );
    let dec = reddb_wire::decode_moved_redirect(&moved.payload).unwrap();
    assert_eq!(
        (dec.slot, dec.owner_addr),
        (Some(u64::from(exp_slot)), exp_owner)
    );
    rw_task.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn collection_replication_factor_is_checked_at_placement_and_survives_splits() {
    let c = Cluster::quorum(3).await;
    let pol = |coll: &str, rf: u16| json!({"collection": coll, "replication_factor": rf, "auto_split_rows": 1_000});
    for rf in [0, 4] {
        let (s, b) = c.post("/cluster/tiering/policy", pol("events", rf)).await;
        assert_eq!(s, 400);
        assert!(b.contains("replication_factor"));
    }
    let (s, b) = c.post("/cluster/tiering/policy", pol("events", 2)).await;
    assert_eq!(s, 200);
    assert_eq!(
        serde_json::from_str::<JsonValue>(&b).unwrap()["policy"]["replication_factor"],
        2
    );
    wait_until(5, 20, || {
        c.nodes.iter().all(|n| {
            let p = n.coordinator.tiering_policies();
            p.len() == 1 && p[0].replication_factor == Some(2)
        })
    })
    .await;
    let stale = json!({
        "type": "EstablishCollection", "collection": "events",
        "shard_column": "id", "shard_key_mode": "hash",
        "ranges": [{
            "collection": "events", "range_id": 1, "shard_key_mode": "hash",
            "slot_start": 0, "slot_end": 16384, "owner_id": "node-1",
            "hot_mirror_replicas": ["node-2", "node-3"], "replication_factor": 3,
            "ownership_epoch": 1, "catalog_version": 1
        }]
    });
    let reply = c.nodes[2]
        .supervisor
        .propose_to_leader(
            reddb_file::DurableControlPlaneKind::OwnershipTransition,
            stale.to_string().into_bytes(),
        )
        .await
        .unwrap();
    assert!(!reply.committed && reply.error.contains("replication_factor 2"));
    c.on(1, |rt| {
        for tbl in ["orders", "events"] {
            must_sql(
                rt,
                &format!("CREATE TABLE {tbl} (id BIGINT PRIMARY KEY) PARTITION BY HASH (id)"),
            );
            for id in 1..=12 {
                must_sql(rt, &format!("INSERT INTO {tbl} (id) VALUES ({id})"));
            }
        }
    })
    .await;
    let coord = &c.nodes[1].coordinator;
    let (left, right) = coord.split_range_online("events", 2, None).await.unwrap();
    assert_eq!(left.hot_mirror_replicas, right.hot_mirror_replicas);
    for (name, rf, count) in [("orders", 3, 3), ("events", 2, 4)] {
        let id = CollectionId::new(name).unwrap();
        let cat = coord.catalog_snapshot();
        assert_eq!(cat.ranges_for(&id).count(), count);
        for r in cat.ranges_for(&id) {
            assert_eq!(
                (
                    r.placement().replication_factor(),
                    r.hot_mirror_replicas().len() + 1
                ),
                (rf, rf)
            );
        }
        wait_until(5, 20, || {
            c.nodes
                .iter()
                .map(|n| physical_rows(&n.runtime, name))
                .sum::<usize>()
                == 12 * rf
        })
        .await;
    }
    for (name, rf) in [("events", 3), ("orders", 2)] {
        let (s, b) = c.post("/cluster/tiering/policy", pol(name, rf)).await;
        assert_eq!(s, 400);
        assert!(b.contains("already placed"));
    }
    assert_eq!(
        c.post("/cluster/tiering/policy", pol("events", 2)).await.0,
        200
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn multiple_collections_share_owners_before_and_after_a_node_loss() {
    let mut c = Cluster::quorum(4).await;
    for coll in ["orders", "events", "metrics"] {
        c.nodes[0]
            .coordinator
            .ensure_collection_placed(coll, "id")
            .await
            .unwrap();
    }
    async fn wait_owners(nodes: &[LiveClusterNode], expected: [usize; 3]) {
        wait_until(6, 25, || {
            let cat = nodes[0].coordinator.catalog_snapshot();
            let mut counts = [0; 3];
            for r in cat.entries() {
                match r.owner().as_str() {
                    "CN=node-1" => counts[0] += 1,
                    "CN=node-2" => counts[1] += 1,
                    "CN=node-3" => counts[2] += 1,
                    other => panic!("{other}"),
                }
            }
            counts == expected
                && nodes[1..]
                    .iter()
                    .all(|n| cat.entries().eq(n.coordinator.catalog_snapshot().entries()))
        })
        .await;
    }
    wait_owners(&c.nodes, [4, 4, 4]).await;
    c.kill(1);
    wait_owners(&c.nodes, [6, 0, 6]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn compressed_third_replica_can_take_over_and_accept_quorum_writes() {
    let mut c = Cluster::quorum(3).await;
    let body =
        json!({"collection": "logs", "replication_factor": 3, "compress_third_replica": true});
    assert_eq!(c.post("/cluster/tiering/policy", body).await.0, 200);
    c.sql(
        0,
        "CREATE TABLE logs (id BIGINT PRIMARY KEY, payload TEXT) PARTITION BY HASH (id)",
    )
    .await;
    let (coll, rid) = (CollectionId::new("logs").unwrap(), RangeId::new(2));
    wait_until(5, 20, || {
        c.nodes.iter().all(|n| {
            n.coordinator.tiering_policies().iter().any(|p| {
                p.collection == "logs"
                    && p.replication_factor == Some(3)
                    && p.compress_third_replica
            }) && n
                .coordinator
                .catalog_snapshot()
                .range(&coll, rid)
                .is_some_and(|r| {
                    r.owner().as_str() == "CN=node-2"
                        && r.hot_mirror_replicas().get(1)
                            == Some(c.nodes[0].coordinator.local_identity())
                })
        })
    })
    .await;
    let id = c.key("logs", "node-2", 1);
    let payload = "sensor-reading:".repeat(80);
    c.sql(
        1,
        format!("INSERT INTO logs (id, payload) VALUES ({id}, '{payload}')"),
    )
    .await;
    wait_until(5, 20, || {
        c.nodes
            .iter()
            .all(|n| n.coordinator.local_range_applied_lsn("logs", 2) > 0)
    })
    .await;
    c.on(0, |rt| rt.flush().unwrap()).await;
    c.kill(1);
    wait_until(10, 25, || {
        c.nodes.iter().all(|n| {
            n.supervisor.has_valid_cluster_lease()
                && n.coordinator
                    .catalog_snapshot()
                    .range(&coll, rid)
                    .is_some_and(|r| r.owner().as_str() == "CN=node-1" && r.epoch().value() > 1)
        })
    })
    .await;
    c.on(0, move |rt| {
        let q = format!("SELECT payload FROM logs WHERE id = {id}");
        let read = || must_sql(rt, &q).result.records[0].get("payload").cloned();
        assert_eq!(read(), Some(Value::text(payload)));
        must_sql(
            rt,
            &format!("UPDATE logs SET payload = 'ok' WHERE id = {id}"),
        );
        assert_eq!(read(), Some(Value::text("ok")));
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn three_node_automatic_hot_mirror_failover_zero_loss_and_stale_epoch_fencing() {
    let mut c = Cluster::quorum(3).await;
    c.sql(
        0,
        "CREATE TABLE accounts (id BIGINT PRIMARY KEY, balance BIGINT) PARTITION BY HASH (id)",
    )
    .await;
    c.wait_ranges(3).await;
    let keys_by: Vec<_> = ["node-1", "node-2", "node-3"]
        .into_iter()
        .map(|n| c.keys("accounts", n, 1, 30))
        .collect();
    for (i, keys) in keys_by.iter().enumerate() {
        let keys = keys.clone();
        c.on(i, move |rt| {
            for k in keys {
                must_sql(
                    rt,
                    &format!(
                        "INSERT INTO accounts (id, balance) VALUES ({k}, {})",
                        k * 100
                    ),
                );
            }
        })
        .await;
    }
    tokio::time::sleep(Duration::from_millis(80)).await;
    let keys_n2 = keys_by[1].clone();
    let coll_id = CollectionId::new("accounts").unwrap();
    let n2_rid = c.nodes[0]
        .coordinator
        .catalog_snapshot()
        .route_shard_key(&coll_id, keys_n2[0].to_string().as_bytes())
        .unwrap()
        .range_id()
        .value();
    let kill_started = Instant::now();
    c.kill(1);
    let key = keys_n2[0];
    let (point_rt, scan_rt) = (c.nodes[0].runtime.clone(), c.nodes[1].runtime.clone());
    let point = tokio::task::spawn_blocking(move || {
        sql_len(
            &point_rt,
            &format!("SELECT id, balance FROM accounts WHERE id = {key}"),
        )
    });
    let scan = tokio::task::spawn_blocking(move || read_count_star(&scan_rt, "accounts"));
    let (mut promoted, mut new_epoch) = (String::new(), 0u64);
    wait_until(6, 25, || {
        if let Some(r) = c.nodes[0]
            .coordinator
            .catalog_snapshot()
            .range(&coll_id, RangeId::new(n2_rid))
        {
            if r.owner().as_str() != "CN=node-2" && r.epoch().value() >= 2 {
                promoted = r.owner().as_str().to_string();
                new_epoch = r.epoch().value();
                return true;
            }
        }
        false
    })
    .await;
    assert!(!promoted.is_empty() && new_epoch >= 2);
    eprintln!(
        "[phase-c-e2e] node-2 range {n2_rid} auto-failed over to {promoted} at epoch={new_epoch} in {} ms",
        kill_started.elapsed().as_millis()
    );
    let sync_dl = Instant::now() + Duration::from_secs(2);
    while Instant::now() < sync_dl
        && !c.nodes[1]
            .coordinator
            .catalog_snapshot()
            .range(&coll_id, RangeId::new(n2_rid))
            .is_some_and(|r| r.epoch().value() >= 2)
    {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let (found, total) = tokio::join!(point, scan);
    assert_eq!((found.unwrap(), total.unwrap()), (1, 90));
    c.on(0, move |rt| {
        for k in &keys_n2 {
            let r = must_sql(
                rt,
                &format!("SELECT id, balance FROM accounts WHERE id = {k}"),
            );
            assert_eq!(r.result.records.len(), 1);
            assert_eq!(
                val_as_i64(r.result.records[0].get("balance")),
                Some(*k * 100)
            );
        }
        assert_eq!(read_count_star(rt, "accounts"), 90);
        let pk = keys_n2[0];
        must_sql(
            rt,
            &format!("UPDATE accounts SET balance = 777777 WHERE id = {pk}"),
        );
        let after = must_sql(rt, &format!("SELECT balance FROM accounts WHERE id = {pk}"));
        assert_eq!(
            val_as_i64(after.result.records[0].get("balance")),
            Some(777777)
        );
    })
    .await;
    let stale = ChangeRecord {
        term: 1,
        lsn: 9999,
        operation: ChangeOperation::Delete,
        collection: "accounts".into(),
        entity_id: 42,
        entity_kind: "table".into(),
        range_id: Some(n2_rid),
        ownership_epoch: Some(1),
        ..Default::default()
    };
    let mut client = RedDbSupervisorClient::connect(c.nodes[1].grpc_addr.clone())
        .await
        .unwrap();
    let req = ClusterRangeBatchRequest {
        collection: "accounts".into(),
        range_id: n2_rid,
        term: 1,
        ownership_epoch: 1,
        owner_id: "node-2".into(),
        change_records_json: vec![stale.encode()],
        ..Default::default()
    };
    let fence = client
        .replicate_range_batch(req)
        .await
        .unwrap()
        .into_inner();
    assert!(!fence.accepted && fence.fenced);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn an_upsert_by_another_column_is_refused_and_changes_nothing() {
    let c = Cluster::quorum(3).await;
    c.sql(
        0,
        "CREATE TABLE people (id BIGINT PRIMARY KEY, email TEXT UNIQUE, visits BIGINT)",
    )
    .await;
    wait_until(5, 20, || {
        c.nodes.iter().all(|n| {
            n.coordinator.catalog_snapshot().range_count() == 3
                && n.runtime.db().collection_contract("people").is_some()
        })
    })
    .await;
    let first = c.keys("people", &c.nodes[0].node_id, 1, 2);
    let second = c.keys("people", &c.nodes[1].node_id, 1, 2);
    let runtimes = c.runtimes();
    tokio::task::spawn_blocking(move || {
        let rows = |rt: &RedDBRuntime| -> Vec<(i64, i64)> {
            let mut r: Vec<_> = must_sql(rt, "SELECT id, visits FROM people")
                .result
                .records
                .iter()
                .map(|r| (val_as_i64(r.get("id")).unwrap(), val_as_i64(r.get("visits")).unwrap()))
                .collect();
            r.sort();
            r
        };
        let upsert = |id: i64, target: &str| {
            format!("INSERT INTO people (id, email, visits) VALUES ({id}, 'a@x', 5) ON CONFLICT ({target}) DO UPDATE SET visits = 5")
        };
        must_sql(&runtimes[0], &format!("INSERT INTO people (id, email, visits) VALUES ({}, 'a@x', 1)", first[0]));
        let until_eq = |expected: &[(i64, i64)]| {
            let deadline = Instant::now() + Duration::from_secs(8);
            for rt in &runtimes {
                while rows(rt) != expected {
                    assert!(Instant::now() < deadline, "{:?}", rows(rt));
                    std::thread::sleep(Duration::from_millis(30));
                }
            }
        };
        until_eq(&[(first[0], 1)]);
        for rt in &runtimes {
            for id in [first[0], first[1], second[0]] {
                for q in [upsert(id, "email"), upsert(id, "email").replace("a@x", "new@x")] {
                    assert!(sql_err(rt, &q).contains("must name the column `id`"));
                }
            }
            let text = "INSERT INTO people (id, email, visits) VALUES ($1, $2, $3) ON CONFLICT (email) DO UPDATE SET visits = EXCLUDED.visits";
            let vals = || vec![ParamValue::Int64(second[0]), ParamValue::Text("a@x".into()), ParamValue::Int64(5)];
            let reg = PreparedRegistry::new();
            let prep = reg.prepare(rt, text).unwrap().id;
            for req in [
                QueryRequest::sql(text, vals()),
                QueryRequest::prepared(prep, vals()),
                QueryRequest::sql(format!("WITH one AS (SELECT 1 AS n) {}", upsert(second[0], "email")), Vec::new()),
            ] {
                let err = QueryRequestExecutor::new(rt, &reg).execute(req).unwrap_err().to_string();
                assert!(err.contains("must name the column `id`"));
            }
            let with_q = format!("WITH one AS ({} RETURNING id) SELECT id FROM one", upsert(second[0], "email"));
            assert!(exec_sql(rt, &with_q).is_err());
            must_sql(rt, "BEGIN");
            assert!(exec_sql(rt, &upsert(second[0], "email")).is_err());
            assert!(exec_sql(rt, "COMMIT").is_err());
            must_sql(rt, "ROLLBACK");
        }
        until_eq(&[(first[0], 1)]);
        for rt in &runtimes {
            must_sql(rt, &upsert(first[0], "id"));
        }
        until_eq(&[(first[0], 5)]);
        let q = format!("INSERT INTO people (id, email, visits) VALUES ({}, 'b@x', 2) ON CONFLICT (email) DO NOTHING", second[0]);
        must_sql(&runtimes[2], &q);
        let mut expected = vec![(first[0], 5), (second[0], 2)];
        expected.sort();
        until_eq(&expected);
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn cross_range_write_transaction_rejected_explicitly() {
    let c = Cluster::boot(CommitPolicy::Local, 3, 2500, 2200, false).await;
    c.sql(
        0,
        "CREATE TABLE ledger (id BIGINT PRIMARY KEY, delta BIGINT) PARTITION BY HASH (id)",
    )
    .await;
    let (k1, k2) = (c.key("ledger", "node-1", 1), c.key("ledger", "node-2", 1));
    c.on(0, move |rt| {
        must_sql(rt, "BEGIN");
        must_sql(
            rt,
            &format!("INSERT INTO ledger (id, delta) VALUES ({k1}, 10)"),
        );
        let second = sql_err(
            rt,
            &format!("INSERT INTO ledger (id, delta) VALUES ({k2}, -10)"),
        )
        .to_ascii_lowercase();
        assert!(second.contains("cross-range") || second.contains("rejected"));
        assert!(sql_err(rt, "COMMIT")
            .to_ascii_lowercase()
            .contains("aborted"));
        must_sql(rt, "ROLLBACK");
        must_sql(rt, "BEGIN");
        let m = sql_err(
            rt,
            &format!("INSERT INTO ledger (id, delta) VALUES ({k1}, 10), ({k2}, -10)"),
        )
        .to_ascii_lowercase();
        assert!(m.contains("cross-range") && m.contains("spans 2 ranges"));
        must_sql(rt, "ROLLBACK");
        assert_eq!(read_count_star(rt, "ledger"), 0);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn rf3_quorum_and_async_one_converge_all_three_mirrors_without_lsn_gaps() {
    let c = Cluster::aggressive(12).await;
    c.sql(
        0,
        "CREATE TABLE events (id BIGINT PRIMARY KEY, payload TEXT) PARTITION BY HASH (id)",
    )
    .await;
    wait_until(15, 20, || {
        c.nodes.iter().all(|n| {
            n.coordinator.catalog_snapshot().range_count() == 12
                && n.supervisor.has_valid_cluster_lease()
        })
    })
    .await;
    let hs: Vec<_> = (0..3)
        .map(|i| {
            let (rt, start) = (c.nodes[i].runtime.clone(), (i as i64) * 40 + 1);
            tokio::task::spawn_blocking(move || {
                for id in start..(start + 40) {
                    must_sql(
                        &rt,
                        &format!("INSERT INTO events (id, payload) VALUES ({id}, 'q-{id}')"),
                    );
                }
            })
        })
        .collect();
    for h in hs {
        h.await.unwrap();
    }
    let hs: Vec<_> = (0..3)
        .map(|i| {
            let (rt, start) = (c.nodes[i].runtime.clone(), 1000 + (i as i64) * 40);
            tokio::task::spawn_blocking(move || {
                let prep = PreparedRegistry::new();
                let exec = QueryRequestExecutor::new(&rt, &prep);
                for id in start..(start + 40) {
                    let q = format!("INSERT INTO events (id, payload) VALUES ({id}, 'one-{id}')");
                    exec.execute(
                        QueryRequest::sql(q, Vec::new()).with_commit_policy(CommitPolicy::Local),
                    )
                    .unwrap();
                }
            })
        })
        .collect();
    for h in hs {
        h.await.unwrap();
    }
    c.wait_watermarks("events", 12, 240).await;
    c.assert_counts("events", 240).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn parallel_multi_owner_batch_ingest_uses_fenced_batch_apply() {
    let c = Cluster::quorum(12).await;
    c.sql(
        0,
        "CREATE TABLE bulk_items (id BIGINT PRIMARY KEY, val BIGINT) PARTITION BY HASH (id)",
    )
    .await;
    c.wait_ranges(12).await;
    let values = (1..=60i64)
        .map(|id| format!("({id}, {})", id * 11))
        .collect::<Vec<_>>()
        .join(",");
    let q = format!("INSERT INTO bulk_items (id, val) VALUES {values}");
    assert_eq!(c.sql(0, q).await.affected_rows, 60);
    c.wait_watermarks("bulk_items", 12, 60).await;
    c.assert_counts("bulk_items", 60).await;
    let retry = format!("INSERT INTO bulk_items (id, val) VALUES {values}, (61, 671), (62, 682) ON CONFLICT (id) DO NOTHING");
    for (ingress, exp) in [(1, 2), (2, 0)] {
        assert_eq!(c.sql(ingress, retry.clone()).await.affected_rows, exp);
    }
    let replayer = c.nodes[2].runtime.clone();
    c.on(0, move |w| {
        must_sql(w, "UPDATE bulk_items SET val = 99 WHERE id = 7");
        assert_eq!(must_sql(&replayer, &retry).affected_rows, 0);
        let r = must_sql(w, "SELECT val FROM bulk_items WHERE id = 7");
        assert_eq!((r.result.records.len(), val_as_i64(r.result.records[0].get("val"))), (1, Some(99)));
        assert!(exec_sql(w, "INSERT INTO bulk_items (id, val) VALUES (7, 99)").is_err());
        let inv = format!("INSERT INTO bulk_items (id, val) VALUES {values}, (NULL, 999) ON CONFLICT (id) DO NOTHING");
        assert!(sql_err(w, &inv).contains("non-null shard key"));
        assert!(sql_err(w, &retry.replace("CONFLICT (id)", "CONFLICT (val)")).contains("DO NOTHING on the shard key"));
        assert!(sql_err(w, &retry.replace("DO NOTHING", "DO UPDATE SET val = 1")).contains("DO NOTHING on the shard key"));
    })
    .await;
    let mut pos = BTreeMap::<u64, Vec<u64>>::new();
    for n in &c.nodes {
        for w in n.coordinator.local_range_watermarks_proto() {
            if w.collection == "bulk_items" {
                pos.entry(w.range_id).or_default().push(w.applied_lsn);
            }
        }
    }
    let quorum_rows: u64 = pos
        .values_mut()
        .map(|lsns| {
            assert!(lsns.len() >= 2);
            lsns.sort_unstable_by(|a, b| b.cmp(a));
            lsns[1]
        })
        .sum();
    assert!(quorum_rows >= 60 + 3 * 62);
    c.assert_counts("bulk_items", 62).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn redwire_prepared_statements_route_and_emit_moved_on_sharded_cluster() {
    let c = Cluster::quorum(6).await;
    c.sql(
        0,
        "CREATE TABLE prep_tbl (id BIGINT PRIMARY KEY, val BIGINT) PARTITION BY HASH (id)",
    )
    .await;
    c.wait_ranges(6).await;
    let (k1, k2) = (
        c.key("prep_tbl", "node-1", 1),
        c.key("prep_tbl", "node-2", 1),
    );
    let (addr, rw_task) = serve_redwire(&c.nodes[0].runtime).await;
    let mut s = RwConn::anon(addr).await;
    s.0.set_nodelay(true).unwrap();
    for (cid, sid, q) in [
        (10, 1, "INSERT INTO prep_tbl (id, val) VALUES ($1, $2)"),
        (11, 2, "SELECT id, val FROM prep_tbl WHERE id = $1"),
    ] {
        let p = reddb_wire::redwire::encode_prepare_payload(sid, q).unwrap();
        s.rpc_kind(cid, MessageKind::Prepare, p, MessageKind::PreparedOk)
            .await;
    }
    for (cid, k, v) in [(20, k1, 111i64), (21, k2, 222i64)] {
        let p = reddb_wire::redwire::encode_execute_prepared_payload(
            1,
            &[WireValue::I64(k), WireValue::I64(v)],
        )
        .unwrap();
        s.rpc_kind(cid, MessageKind::ExecutePrepared, p, MessageKind::Result)
            .await;
    }
    c.nodes[0]
        .coordinator
        .set_routing_policy(RoutingPolicy::redirect_only());
    let p = reddb_wire::redwire::encode_execute_prepared_payload(2, &[WireValue::I64(k2)]).unwrap();
    let moved = s.rpc(30, MessageKind::ExecutePrepared, p).await;
    assert_eq!(moved.kind, MessageKind::MovedRedirect);
    let dec = reddb_wire::decode_moved_redirect(&moved.payload).unwrap();
    assert_eq!(
        dec.owner_addr,
        format!("http://127.0.0.1:{}", c.nodes[1].http_port)
    );
    rw_task.abort();
    assert_eq!(c.count(1, "prep_tbl").await, 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn cluster_bulk_insert_binary_multi_owner_quorum_converges_all_three_nodes() {
    let c = Cluster::quorum(12).await;
    c.sql(0, "CREATE TABLE bulk_events (id BIGINT PRIMARY KEY, host TEXT, v BIGINT) PARTITION BY HASH (id)").await;
    c.wait_ranges(12).await;
    let (addr, rw_task) = serve_redwire(&c.nodes[0].runtime).await;
    let mut s = RwConn::anon(addr).await;
    for (cid, kind, range, exp) in [
        (10, MessageKind::BulkInsertBinary, 1..=120i64, 120),
        (11, MessageKind::BulkInsertPrevalidated, 121..=180i64, 60),
    ] {
        let rows: Vec<_> = range
            .map(|id| {
                vec![
                    WireValue::I64(id),
                    WireValue::Text(format!("srv-{:02}", id % 12)),
                    WireValue::I64(id * 7),
                ]
            })
            .collect();
        let r = s
            .bulk(cid, kind, "bulk_events", &["id", "host", "v"], &rows)
            .await;
        assert_eq!(r.kind, MessageKind::BulkOk);
        assert_eq!(
            reddb_wire::redwire::decode_bulk_ok_count_payload(&r.payload).unwrap(),
            exp
        );
    }
    rw_task.abort();
    for i in 0..c.nodes.len() {
        let nid = c.nodes[i].node_id.clone();
        let total = c
            .on(i, move |rt| {
                for p in [1i64, 42, 99, 120, 150, 180] {
                    let r = must_sql(rt, &format!("SELECT v FROM bulk_events WHERE id = {p}"));
                    assert_eq!(r.result.records.len(), 1, "{p} {nid}");
                    assert_eq!(val_as_i64(r.result.records[0].get("v")), Some(p * 7));
                }
                read_count_star(rt, "bulk_events")
            })
            .await;
        assert_eq!(total, 180);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn live_scale_out_join_fourth_node_split_range_and_rebalance_zero_loss() {
    let mut c = Cluster::quorum(3).await;
    c.sql(
        0,
        "CREATE TABLE scale_tbl (id BIGINT PRIMARY KEY, payload TEXT) PARTITION BY HASH (id)",
    )
    .await;
    c.wait_ranges(3).await;
    c.on(0, |rt| {
        for k in 1..=90i64 {
            must_sql(
                rt,
                &format!("INSERT INTO scale_tbl (id, payload) VALUES ({k}, 'v-{k}')"),
            );
        }
    })
    .await;
    tokio::time::sleep(Duration::from_millis(80)).await;
    let (peer4, hp4) = c
        .add_fourth(3, NodeTiming(35, 240, 60, 1600, 1200, 320))
        .await;
    assert_eq!(
        c.nodes[0]
            .coordinator
            .join_member(peer4)
            .await
            .unwrap()
            .peers
            .len(),
        4
    );
    let moved = c.nodes[0]
        .coordinator
        .rebalance_cluster_online(Some("scale_tbl"))
        .await
        .unwrap();
    assert!(!moved.is_empty() && moved.iter().any(|r| r.owner_id == "node-4"));
    wait_until(4, 25, || {
        c.nodes.iter().all(|n| {
            let s = n.coordinator.catalog_snapshot();
            s.range_count() == 4 && s.entries().any(|r| r.owner().as_str() == "CN=node-4")
        })
    })
    .await;
    c.assert_counts("scale_tbl", 90).await;
    c.on(3, |rt| {
        for k in 1..=90i64 {
            let r = must_sql(rt, &format!("SELECT payload FROM scale_tbl WHERE id = {k}"));
            assert_eq!(r.result.records.len(), 1);
            assert_eq!(
                r.result.records[0].get("payload"),
                Some(&Value::text(format!("v-{k}")))
            );
        }
    })
    .await;
    let keys_n4 = c.keys("scale_tbl", "node-4", 10_000, 10);
    let probe = keys_n4[0];
    c.on(0, move |rt| {
        for k in keys_n4 {
            must_sql(
                rt,
                &format!("INSERT INTO scale_tbl (id, payload) VALUES ({k}, 'post-{k}')"),
            );
        }
    })
    .await;
    assert_eq!(c.count(3, "scale_tbl").await, 100);
    c.nodes[0]
        .coordinator
        .set_routing_policy(RoutingPolicy::redirect_only());
    let q = format!(r#"{{"query":"SELECT * FROM scale_tbl WHERE id = {probe}"}}"#);
    let (s, _, b) = http_request(c.nodes[0].http_port, "POST", "/query", Some(&q));
    assert_eq!(s, 421);
    assert_eq!(
        serde_json::from_str::<JsonValue>(&b).unwrap()["moved"]["owner_addr"],
        format!("http://127.0.0.1:{hp4}")
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn distributed_2d_hypertable_and_timeseries_multi_writer_chunk_pruning_sealing_and_failover()
{
    let mut c = Cluster::quorum(6).await;
    const HOUR_NS: i64 = 3_600_000_000_000;
    let h0 = 1_700_000_000_000_000_000i64 - (1_700_000_000_000_000_000i64 % HOUR_NS);
    let (h1, h2, h3) = (h0 + HOUR_NS, h0 + 2 * HOUR_NS, h0 + 3 * HOUR_NS);
    c.sqls(
        0,
        &[
            "CREATE HYPERTABLE metrics TIME_COLUMN ts CHUNK_INTERVAL '1h' PARTITION BY HASH (host)",
            "CREATE HYPERTABLE bucket_metrics TIME_COLUMN ts CHUNK_INTERVAL '1h'",
            "CREATE TIMESERIES cpu_series",
        ],
    )
    .await;
    wait_until(3, 20, || {
        c.nodes.iter().all(|n| {
            n.coordinator.shard_column_for("metrics") == "host"
                && n.coordinator.time_bucket_ns_for("bucket_metrics") == Some(HOUR_NS as u64)
                && n.runtime.db().hypertables().get("metrics").is_some()
        })
    })
    .await;
    let writers: Vec<_> = (0..3)
        .map(|ni| {
            let rt = c.nodes[ni].runtime.clone();
            tokio::task::spawn_blocking(move || {
                for hi in (ni * 4)..((ni + 1) * 4) {
                    let host = format!("srv-{hi:02}");
                    for s in 0..3i64 {
                        let ts = h0 + (s + 1) * 60_000_000_000;
                        let q = format!(
                            "INSERT INTO metrics (host, ts, cpu) VALUES ('{host}', {ts}, {})",
                            20 + hi as i64 + s
                        );
                        must_sql(&rt, &q);
                    }
                }
            })
        })
        .collect();
    for w in writers {
        w.await.unwrap();
    }
    let (addr, rw_task) = serve_redwire(&c.nodes[1].runtime).await;
    let mut s = RwConn::anon(addr).await;
    let mut rows = Vec::with_capacity(72);
    for hb in [h1, h2] {
        for hi in 0..12usize {
            let host = format!("srv-{hi:02}");
            for sm in 0..3i64 {
                rows.push(vec![
                    WireValue::Text(host.clone()),
                    WireValue::I64(hb + (sm + 1) * 60_000_000_000),
                    WireValue::I64(50 + hi as i64 + sm),
                ]);
            }
        }
    }
    let r = s
        .bulk(
            7,
            MessageKind::BulkInsertBinary,
            "metrics",
            &["host", "ts", "cpu"],
            &rows,
        )
        .await;
    assert_eq!(r.kind, MessageKind::BulkOk);
    assert_eq!(
        reddb_wire::redwire::decode_bulk_ok_count_payload(&r.payload).unwrap(),
        72
    );
    rw_task.abort();
    tokio::time::sleep(Duration::from_millis(80)).await;
    for i in 0..c.nodes.len() {
        assert_eq!(
            c.nodes[i]
                .runtime
                .db()
                .hypertables()
                .show_chunks("metrics")
                .len(),
            3
        );
        c.on(i, move |rt| {
            assert_eq!(read_count_star(rt, "metrics"), 108);
            assert_eq!(query_i64(rt, &format!("SELECT COUNT(*) FROM metrics WHERE ts >= {h1} AND ts < {h2}")), 36);
            let q = format!("SELECT host, ts, cpu FROM metrics WHERE host = 'srv-05' AND ts >= {h1} AND ts < {h2}");
            assert_eq!(sql_len(rt, &q), 3);
        })
        .await;
    }
    for i in 0..c.nodes.len() {
        c.on(i, |rt| {
            let _ = rt.seal_hypertable_chunks("metrics").unwrap();
        })
        .await;
    }
    c.on(0, move |rt| {
        assert_eq!(
            query_i64(
                rt,
                &format!("SELECT COUNT(*) FROM metrics WHERE ts >= {h1} AND ts < {h2}")
            ),
            36
        );
        for i in 0..6i64 {
            let ts = h2 + (i + 1) * 10_000_000_000;
            must_sql(
                rt,
                &format!("INSERT INTO bucket_metrics (ts, val) VALUES ({ts}, {i})"),
            );
        }
        assert_eq!(
            sql_len(
                rt,
                &format!("SELECT ts, val FROM bucket_metrics WHERE ts >= {h2} AND ts < {h3}")
            ),
            6
        );
        must_sql(
            rt,
            &format!("SELECT HYPERTABLE_DROP_CHUNKS_BEFORE('metrics', {h1})"),
        );
    })
    .await;
    for n in &c.nodes {
        assert_eq!(n.runtime.db().hypertables().show_chunks("metrics").len(), 2);
    }
    c.kill(1);
    let cid = CollectionId::new("metrics").unwrap();
    wait_until(6, 25, || {
        c.nodes[0]
            .coordinator
            .catalog_snapshot()
            .ranges_for(&cid)
            .all(|r| r.owner().as_str() != "CN=node-2")
    })
    .await;
    c.on(0, move |rt| {
        assert_eq!(
            query_i64(
                rt,
                &format!("SELECT COUNT(*) FROM metrics WHERE ts >= {h2} AND ts < {h3}")
            ),
            36
        );
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn distributed_metrics_aggregations_sum_avg_min_max_group_by_and_order_limit() {
    let c = Cluster::quorum(6).await;
    const HOUR_NS: i64 = 3_600_000_000_000;
    let h0 = 1_700_000_000_000_000_000i64 - (1_700_000_000_000_000_000i64 % HOUR_NS);
    let (h1, h2, h3) = (h0 + HOUR_NS, h0 + 2 * HOUR_NS, h0 + 3 * HOUR_NS);
    c.sql(0, "CREATE HYPERTABLE customer_metrics TIME_COLUMN ts CHUNK_INTERVAL '1h' PARTITION BY HASH (db_id)").await;
    wait_until(3, 20, || {
        c.nodes
            .iter()
            .all(|n| n.coordinator.catalog_snapshot().range_count() >= 6)
    })
    .await;
    let (mut exp_cnt, mut exp_reqs, mut exp_sum) = (0i64, 0i64, 0.0f64);
    let (mut exp_min, mut exp_max) = (f64::INFINITY, f64::NEG_INFINITY);
    let mut per_db: BTreeMap<String, (i64, i64, f64, f64, f64)> = BTreeMap::new();
    for hi in 0..3i64 {
        let base_ts = h0 + hi * HOUR_NS;
        let mut rows = Vec::new();
        for di in 0..10i64 {
            let db_id = format!("db-{di:02}");
            for p in 0..=di {
                let ts = base_ts + (di * 100 + p + 1) * 1_000_000_000;
                let cpu = 10.0 + (di as f64) * 7.5 + (hi as f64) * 2.0 + (p as f64) * 0.5;
                let reqs = (di + 1) * 100 + hi * 10 + p;
                rows.push((ts, db_id.clone(), cpu, reqs));
                if hi == 1 {
                    exp_cnt += 1;
                    exp_reqs += reqs;
                    exp_sum += cpu;
                    exp_min = exp_min.min(cpu);
                    exp_max = exp_max.max(cpu);
                }
                let e = per_db.entry(db_id.clone()).or_insert((
                    0,
                    0,
                    0.0,
                    f64::INFINITY,
                    f64::NEG_INFINITY,
                ));
                e.0 += 1;
                e.1 += reqs;
                e.2 += cpu;
                e.3 = e.3.min(cpu);
                e.4 = e.4.max(cpu);
            }
        }
        c.on((hi as usize) % 3, move |rt| {
            for (ts, db_id, cpu, reqs) in rows {
                let q = format!("INSERT INTO customer_metrics (ts, db_id, cpu, reqs) VALUES ({ts}, '{db_id}', {cpu:.4}, {reqs})");
                must_sql(rt, &q);
            }
        })
        .await;
    }
    tokio::time::sleep(Duration::from_millis(80)).await;
    let exp_avg = exp_sum / (exp_cnt as f64);
    let mut ranked: Vec<_> = per_db
        .iter()
        .map(|(k, &(cnt, reqs, sum, mn, mx))| (k.clone(), cnt, reqs, sum / (cnt as f64), mn, mx))
        .collect();
    ranked.sort_by(|a, b| b.3.total_cmp(&a.3));
    let expected_slice = ranked[1..5].to_vec();
    for i in 0..c.nodes.len() {
        let exp_slice = expected_slice.clone();
        c.on(i, move |rt| {
            let q = format!(
                "SELECT COUNT(*) AS cnt, SUM(reqs) AS total_reqs, AVG(cpu) AS mean_cpu, MIN(cpu) AS min_cpu, MAX(cpu) AS max_cpu FROM customer_metrics WHERE ts >= {h1} AND ts < {h2}"
            );
            let global = must_sql(rt, &q);
            assert_eq!(global.result.records.len(), 1);
            let r = &global.result.records[0];
            assert_eq!((val_as_i64(r.get("cnt")), val_as_i64(r.get("total_reqs"))), (Some(exp_cnt), Some(exp_reqs)));
            assert!((val_as_f64(r.get("mean_cpu")) - exp_avg).abs() < 1e-6);
            assert!((val_as_f64(r.get("min_cpu")) - exp_min).abs() < 1e-6);
            assert!((val_as_f64(r.get("max_cpu")) - exp_max).abs() < 1e-6);
            let grouped = must_sql(
                rt,
                "SELECT db_id, COUNT(*) AS pts, SUM(reqs) AS total_reqs, AVG(cpu) AS avg_cpu, MIN(cpu) AS min_cpu, MAX(cpu) AS max_cpu FROM customer_metrics GROUP BY db_id ORDER BY avg_cpu DESC LIMIT 4 OFFSET 1",
            );
            assert_eq!(grouped.result.records.len(), 4);
            for (idx, exp) in exp_slice.iter().enumerate() {
                let row = &grouped.result.records[idx];
                let got_db = match row.get("db_id") {
                    Some(Value::Text(s)) => s.as_ref(),
                    other => panic!("{other:?}"),
                };
                assert_eq!(got_db, exp.0.as_str());
                assert_eq!((val_as_i64(row.get("pts")), val_as_i64(row.get("total_reqs"))), (Some(exp.1), Some(exp.2)));
                assert!((val_as_f64(row.get("avg_cpu")) - exp.3).abs() < 1e-6);
            }
            let q = format!(
                "SELECT COUNT(*) AS cnt, AVG(cpu) AS mean_cpu, SUM(reqs) AS total_reqs FROM customer_metrics WHERE ts >= {}",
                h3 + 36_000_000_000_000
            );
            let empty = must_sql(rt, &q);
            assert_eq!(empty.result.records.len(), 1);
            let r = &empty.result.records[0];
            assert_eq!(val_as_i64(r.get("cnt")), Some(0));
            assert_eq!((r.get("mean_cpu"), r.get("total_reqs")), (Some(&Value::Null), Some(&Value::Null)));
        })
        .await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn auto_rebalance_on_join_eviction_and_four_node_rf3_self_healing() {
    let mut c = Cluster::quorum(6).await;
    c.sql(
        0,
        "CREATE TABLE telemetry (id BIGINT PRIMARY KEY, val TEXT) PARTITION BY HASH (id)",
    )
    .await;
    c.wait_ranges(6).await;
    c.on(0, |rt| {
        for k in 1..=96i64 {
            must_sql(
                rt,
                &format!("INSERT INTO telemetry (id, val) VALUES ({k}, 'row-{k}')"),
            );
        }
    })
    .await;
    tokio::time::sleep(Duration::from_millis(120)).await;
    let (peer4, _) = c
        .add_fourth(6, NodeTiming(40, 360, 80, 2000, 1400, 650))
        .await;
    let topo = c.nodes[0]
        .coordinator
        .join_member_with_options(peer4, true)
        .await
        .unwrap();
    assert!(topo.ranges.iter().any(|r| r.owner_id == "node-4"));
    let mut copies: Vec<_> = c
        .nodes
        .iter()
        .map(|n| {
            topo.ranges
                .iter()
                .filter(|r| r.owner_id == n.node_id || r.hot_mirror_replicas.contains(&n.node_id))
                .count()
        })
        .collect();
    copies.sort_unstable();
    assert_eq!(copies, [4, 4, 5, 5]);
    assert!(c.nodes[0]
        .coordinator
        .rebalance_cluster_online(None)
        .await
        .unwrap()
        .is_empty());
    wait_until(4, 30, || {
        for n in &c.nodes {
            n.coordinator.sync_from_supervisor_log();
        }
        let evicted: u64 = c
            .nodes
            .iter()
            .map(|n| n.coordinator.evicted_range_rows_total())
            .sum();
        let phys: usize = c
            .nodes
            .iter()
            .map(|n| physical_rows(&n.runtime, "telemetry"))
            .sum();
        evicted > 0 && phys == 96 * 3
    })
    .await;
    c.assert_counts("telemetry", 96).await;
    c.kill(1);
    wait_until(18, 50, || {
        let t = c.nodes[0].coordinator.build_topology_reply("telemetry");
        !t.ranges.is_empty()
            && t.ranges.iter().all(|r| {
                r.owner_id != "node-2"
                    && r.hot_mirror_replicas.len() == 2
                    && !r.hot_mirror_replicas.iter().any(|m| m == "node-2")
            })
    })
    .await;
    assert!(
        c.nodes
            .iter()
            .map(|n| n.coordinator.healed_ranges_total())
            .sum::<u64>()
            > 0
    );
    c.on(0, |rt| {
        for k in 97..=120i64 {
            must_sql(
                rt,
                &format!("INSERT INTO telemetry (id, val) VALUES ({k}, 'post-heal-{k}')"),
            );
        }
    })
    .await;
    tokio::time::sleep(Duration::from_millis(80)).await;
    c.assert_counts("telemetry", 120).await;
}

struct GrpcOnlyNode {
    stop: tokio::sync::oneshot::Sender<()>,
    grpc_port: u16,
    db_path: std::path::PathBuf,
    runtime: RedDBRuntime,
    supervisor: Arc<SupervisorNode>,
    coordinator: Arc<LiveClusterCoordinator>,
    grpc_task: tokio::task::JoinHandle<()>,
}

impl GrpcOnlyNode {
    async fn shutdown(self) {
        self.supervisor.stop();
        let _ = self.stop.send(());
        self.grpc_task.await.unwrap();
        drop(self.coordinator);
        drop(self.supervisor);
        drop(self.runtime);
        tokio::time::sleep(Duration::from_millis(120)).await;
    }
}

async fn spawn_node(
    node_id: &str,
    grpc_port: u16,
    grpc_listener: TcpListener,
    db_path: std::path::PathBuf,
    peers: Vec<ClusterPeerInfo>,
) -> GrpcOnlyNode {
    let grpc_addr = format!("http://127.0.0.1:{grpc_port}");
    std::fs::create_dir_all(db_path.parent().unwrap()).unwrap();
    let db_open = db_path.clone();
    let rt = tokio::task::spawn_blocking(move || {
        RedDBRuntime::with_options(RedDBOptions::persistent(&db_open))
    })
    .await
    .unwrap()
    .unwrap();
    let sup_peers: Vec<_> = peers
        .iter()
        .map(ClusterPeerInfo::to_supervisor_peer)
        .collect();
    let sup_cfg = SupervisorConfig::from_failover_profile(
        node_id,
        grpc_addr.clone(),
        sup_peers,
        FailoverProfile::AGGRESSIVE,
    )
    .with_mode(SupervisorMode::ShardedCluster)
    .with_timings(40, 320, 60, 1800, 1300);
    let sup = SupervisorNode::new_data(rt.clone(), sup_cfg);
    let cfg = ClusterConfig::new("chaos-cluster", node_id, grpc_addr, "", "", peers)
        .with_replication_factor(3)
        .with_ranges_per_collection(6)
        .with_default_commit_policy(CommitPolicy::Quorum)
        .with_failover_unreachable_ms(450);
    let coord = LiveClusterCoordinator::new(cfg, Arc::clone(&sup));
    coord
        .attach_runtime(rt.clone(), tokio::runtime::Handle::current())
        .unwrap();
    let auth = Arc::new(AuthStore::new(AuthConfig {
        require_auth: false,
        ..Default::default()
    }));
    let srv = RedDBGrpcServer::with_options(
        rt.clone(),
        GrpcServerOptions {
            bind_addr: format!("127.0.0.1:{grpc_port}"),
            tls: None,
        },
        auth,
    )
    .with_supervisor(Arc::clone(&sup));
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let grpc_task = tokio::task::spawn_blocking(move || {
        let s = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        s.block_on(async move {
            tokio::select! {
                result = srv.serve_on(grpc_listener) => result.unwrap(),
                _ = stopped => {}
            }
        });
    });
    GrpcOnlyNode {
        stop,
        grpc_port,
        db_path,
        runtime: rt,
        supervisor: sup,
        coordinator: coord,
        grpc_task,
    }
}

async fn boot_grpc_cluster(dir: &Path, count: usize) -> (Vec<GrpcOnlyNode>, Vec<ClusterPeerInfo>) {
    let listeners: Vec<_> = (0..count).map(|_| bind_free_tcp()).collect();
    let peers: Vec<_> = listeners
        .iter()
        .enumerate()
        .map(|(i, (_, p))| {
            ClusterPeerInfo::data(
                format!("node-{}", i + 1),
                format!("http://127.0.0.1:{p}"),
                "",
                "",
            )
        })
        .collect();
    let mut nodes = Vec::with_capacity(count);
    for ((l, port), peer) in listeners.into_iter().zip(&peers) {
        nodes.push(
            spawn_node(
                &peer.node_id,
                port,
                l,
                dir.join(&peer.node_id).join("data.rdb"),
                peers.clone(),
            )
            .await,
        );
    }
    wait_until(8, 25, || {
        nodes.iter().any(|n| {
            n.supervisor.is_control_leader()
                && n.supervisor.handle_status().peers_reachable >= (count - 1) as u32
        })
    })
    .await;
    (nodes, peers)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn restored_rf3_rebalances_after_displaced_member_returns() {
    check_return_balance(&["events"]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn restored_rf3_finishes_owner_moves_before_balancing_mirrors_across_collections() {
    check_return_balance(&["events", "logs", "orders", "receipts"]).await;
}

async fn check_return_balance(tables: &'static [&'static str]) {
    let dir = tempfile::tempdir().unwrap();
    let (mut nodes, peers) = boot_grpc_cluster(dir.path(), 4).await;
    on_rt(&nodes[0].runtime, move |rt| {
        for tbl in tables {
            must_sql(
                rt,
                &format!(
                    "CREATE TABLE {tbl} (id BIGINT PRIMARY KEY, body TEXT) PARTITION BY HASH (id)"
                ),
            );
        }
        for id in 1..=60 {
            must_sql(
                rt,
                &format!("INSERT INTO events (id, body) VALUES ({id}, 'initial')"),
            );
        }
    })
    .await;
    let old = nodes.pop().unwrap();
    let (port, path) = (old.grpc_port, old.db_path.clone());
    assert!(old
        .coordinator
        .build_topology_reply("events")
        .ranges
        .iter()
        .any(|r| r.owner_id == "node-4"));
    old.shutdown().await;
    wait_until(15, 50, || {
        let p = nodes[0].coordinator.build_topology_reply("");
        p.ranges.len() == 6 * tables.len()
            && p.ranges.iter().all(|r| {
                r.owner_id != "node-4"
                    && r.hot_mirror_replicas.len() == 2
                    && !r.hot_mirror_replicas.iter().any(|m| m == "node-4")
            })
    })
    .await;
    on_rt(&nodes[0].runtime, |rt| {
        must_sql(rt, "INSERT INTO events (id, body) VALUES (61, 'down')");
        must_sql(rt, "DELETE FROM events WHERE id = 1");
    })
    .await;
    let l = TcpListener::bind(("127.0.0.1", port)).unwrap();
    nodes.push(spawn_node("node-4", port, l, path, peers).await);
    wait_until(15, 50, || {
        nodes.iter().all(|n| {
            let mut copies = [0usize; 4];
            for tbl in tables {
                let mut owners = [0usize; 4];
                for r in &n.coordinator.build_topology_reply(tbl).ranges {
                    if r.hot_mirror_replicas.len() != 2 {
                        return false;
                    }
                    for (i, peer) in n.coordinator.config().peers.iter().enumerate() {
                        let owns = r.owner_id == peer.node_id;
                        owners[i] += usize::from(owns);
                        copies[i] +=
                            usize::from(owns || r.hot_mirror_replicas.contains(&peer.node_id));
                    }
                }
                owners.sort_unstable();
                if owners != [1, 1, 2, 2] {
                    return false;
                }
            }
            copies.sort_unstable();
            copies[3] - copies[0] <= 1
        })
    })
    .await;
    for node in &nodes {
        on_rt(&node.runtime, |rt| {
            assert_eq!(read_count_star(rt, "events"), 60);
            assert_eq!(sql_len(rt, "SELECT id FROM events WHERE id = 1"), 0);
            assert_eq!(sql_len(rt, "SELECT id FROM events WHERE id = 61"), 1);
        })
        .await;
    }
    for n in nodes {
        n.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn chaos_kill_write_while_down_restart_and_auto_rejoin_catchup() {
    let dir = tempfile::tempdir().unwrap();
    let (mut nodes, peers) = boot_grpc_cluster(dir.path(), 3).await;
    on_rt(&nodes[0].runtime, |rt| {
        must_sql(
            rt,
            "CREATE TABLE events (id BIGINT PRIMARY KEY, body TEXT) PARTITION BY HASH (id)",
        );
    })
    .await;
    wait_until(3, 20, || {
        nodes
            .iter()
            .all(|n| n.coordinator.catalog_snapshot().range_count() == 6)
    })
    .await;
    on_rt(&nodes[0].runtime, |rt| {
        for k in 1..=60i64 {
            must_sql(
                rt,
                &format!("INSERT INTO events (id, body) VALUES ({k}, 'init-{k}')"),
            );
        }
    })
    .await;
    tokio::time::sleep(Duration::from_millis(120)).await;
    let killed = nodes.remove(1);
    let (n2_port, n2_path) = (killed.grpc_port, killed.db_path.clone());
    killed.shutdown().await;
    wait_until(6, 25, || {
        let t = nodes[0].coordinator.build_topology_reply("events");
        t.ranges.len() == 6 && t.ranges.iter().all(|r| r.owner_id != "node-2")
    })
    .await;
    on_rt(&nodes[0].runtime, |rt| {
        for k in 61..=100i64 {
            must_sql(
                rt,
                &format!("INSERT INTO events (id, body) VALUES ({k}, 'while-down-{k}')"),
            );
        }
        for k in 1..=10i64 {
            must_sql(rt, &format!("DELETE FROM events WHERE id = {k}"));
        }
    })
    .await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(count_star(&nodes[0].runtime, "events").await, 90);
    let rebind = TcpListener::bind(("127.0.0.1", n2_port)).unwrap();
    nodes.insert(
        1,
        spawn_node("node-2", n2_port, rebind, n2_path, peers.clone()).await,
    );
    wait_until(10, 50, || {
        let t = nodes[0].coordinator.build_topology_reply("events");
        t.ranges.len() == 6
            && t.ranges.iter().all(|r| r.hot_mirror_replicas.len() == 2)
            && physical_rows(&nodes[1].runtime, "events") == 90
            && peers
                .iter()
                .all(|p| t.ranges.iter().filter(|r| r.owner_id == p.node_id).count() == 2)
    })
    .await;
    on_rt(&nodes[0].runtime, |rt| {
        for k in 101..=120i64 {
            must_sql(
                rt,
                &format!("INSERT INTO events (id, body) VALUES ({k}, 'post-rejoin-{k}')"),
            );
        }
    })
    .await;
    tokio::time::sleep(Duration::from_millis(120)).await;
    nodes.remove(2).shutdown().await;
    wait_until(6, 25, || {
        nodes.iter().all(|n| {
            let t = n.coordinator.build_topology_reply("events");
            t.ranges.len() == 6 && t.ranges.iter().all(|r| r.owner_id != "node-3")
        })
    })
    .await;
    on_rt(&nodes[1].runtime, |rt| {
        assert_eq!(read_count_star(rt, "events"), 110);
        assert_eq!(sql_len(rt, "SELECT id FROM events WHERE id = 5"), 0);
        assert_eq!(sql_len(rt, "SELECT body FROM events WHERE id = 88"), 1);
        assert_eq!(sql_len(rt, "SELECT body FROM events WHERE id = 115"), 1);
    })
    .await;
    for n in nodes {
        n.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn cold_tier_erasure_2_plus_1_survival_bitrot_and_archive_recovery() {
    let mut c = Cluster::quorum(6).await;
    c.sql(0, "CREATE HYPERTABLE telemetry_cold TIME_COLUMN ts CHUNK_INTERVAL '1h' PARTITION BY HASH (db_id)").await;
    c.wait_ranges(6).await;
    c.on(0, |rt| {
        let base_ts = 1_735_689_600_000_000_000i64;
        for db in 1..=30i64 {
            for s in 0..6i64 {
                let (ts, cpu, mem) = (base_ts + s * 60_000_000_000, 10.0 + (db as f64) * 1.5 + (s as f64) * 0.25, 128.0 + (db as f64) * 8.0 + (s as f64) * 2.0);
                let q = format!("INSERT INTO telemetry_cold (db_id, ts, cpu, mem) VALUES ({db}, {ts}, {cpu}, {mem})");
                must_sql(rt, &q);
            }
        }
    })
    .await;
    tokio::time::sleep(Duration::from_millis(120)).await;
    assert_eq!(c.count(0, "telemetry_cold").await, 180);
    let mut chosen = None;
    for r in &c.nodes[0]
        .coordinator
        .build_topology_reply("telemetry_cold")
        .ranges
    {
        let aid = Some(format!("cold-rs21-r{}", r.range_id));
        let m = c.nodes[0]
            .coordinator
            .seal_range_to_erasure_archive("telemetry_cold", r.range_id, 2, 1, aid)
            .await
            .unwrap();
        if m.records_count > 0 {
            chosen = Some((r.clone(), m));
            break;
        }
    }
    let (target, m) = chosen.unwrap();
    let (rid, exp_rows) = (target.range_id, m.records_count);
    assert_eq!(
        (m.data_shards, m.parity_shards, m.shard_nodes.len()),
        (2, 1, 3)
    );
    assert_eq!(
        m.shard_nodes
            .iter()
            .map(String::as_str)
            .collect::<BTreeSet<_>>()
            .len(),
        3
    );
    let ratio = m.total_erasure_bytes as f64 / m.compressed_bytes_len.max(1) as f64;
    assert!(ratio <= 1.55 && m.total_erasure_bytes < m.compressed_bytes_len * 3);
    wait_for(3, 25, || {
        c.nodes.iter().all(|n| {
            n.coordinator
                .list_range_archives(Some("telemetry_cold"))
                .iter()
                .any(|a| a.archive_id == m.archive_id)
        })
    })
    .await;
    for (si, nid) in m.shard_nodes.iter().enumerate() {
        let n = c.nodes.iter().find(|n| n.node_id == *nid).unwrap();
        let p = n
            .coordinator
            .archive_shard_file_path("telemetry_cold", rid, &m.archive_id, si as u32)
            .unwrap();
        assert!(p.exists());
    }
    let s0_node = c
        .nodes
        .iter()
        .find(|n| n.node_id == m.shard_nodes[0])
        .unwrap();
    let s0_path = s0_node
        .coordinator
        .archive_shard_file_path("telemetry_cold", rid, &m.archive_id, 0)
        .unwrap();
    let mut corrupt = std::fs::read(&s0_path).unwrap();
    *corrupt.last_mut().unwrap() ^= 0x5a;
    std::fs::write(&s0_path, &corrupt).unwrap();
    let owner = c
        .nodes
        .iter()
        .find(|n| n.node_id == target.owner_id)
        .unwrap();
    assert_eq!(
        owner
            .coordinator
            .quarantine_local_range_rows("telemetry_cold", rid) as u64,
        exp_rows
    );
    assert_eq!(c.count(0, "telemetry_cold").await, 180 - exp_rows as i64);
    let bitrot = c.nodes[0]
        .coordinator
        .restore_range_from_erasure_archive(
            &m.archive_id,
            Some(&target.owner_id),
            false,
            false,
            false,
            Some("heal corrupt owner range despite shard-0 bitrot"),
        )
        .await
        .unwrap();
    assert_eq!(
        (
            bitrot.records_restored,
            bitrot.corrupt_shards_rejected,
            bitrot.parity_shards_used
        ),
        (exp_rows, 1, 1)
    );
    assert!(bitrot.is_zero_rpo && bitrot.rpo_lsn == 0);
    assert_eq!(c.count(0, "telemetry_cold").await, 180);
    let fresh = c.nodes[0]
        .coordinator
        .seal_range_to_erasure_archive(
            "telemetry_cold",
            rid,
            2,
            1,
            Some("cold-rs21-nodekill".into()),
        )
        .await
        .unwrap();
    let kill_id = fresh.shard_nodes[0].clone();
    let kill_pos = c.nodes.iter().position(|n| n.node_id == kill_id).unwrap();
    c.kill(kill_pos);
    wait_for(6, 30, || {
        c.nodes.iter().any(|n| {
            n.supervisor.is_control_leader() && n.supervisor.handle_status().peers_reachable >= 1
        })
    })
    .await;
    let si = c
        .nodes
        .iter()
        .position(|n| n.supervisor.is_control_leader())
        .unwrap_or(0);
    let sid = c.nodes[si].node_id.clone();
    let prev_epoch = c.nodes[si]
        .coordinator
        .build_topology_reply("telemetry_cold")
        .ranges
        .into_iter()
        .find(|r| r.range_id == rid)
        .map_or(1, |r| r.ownership_epoch);
    let _ = c.nodes[si]
        .coordinator
        .quarantine_local_range_rows("telemetry_cold", rid);
    let dr = c.nodes[si]
        .coordinator
        .restore_range_from_erasure_archive(
            &fresh.archive_id,
            Some(&sid),
            false,
            true,
            false,
            Some("disaster recovery after data-shard node loss"),
        )
        .await
        .unwrap();
    assert_eq!(
        (
            dr.records_restored,
            dr.parity_shards_used,
            dr.data_shards_used
        ),
        (exp_rows, 1, 1)
    );
    assert_eq!(dr.ownership_promoted_to.as_deref(), Some(sid.as_str()));
    assert!(dr.new_ownership_epoch > prev_epoch && dr.is_zero_rpo);
    wait_for(10, 30, || {
        c.nodes.iter().all(|n| {
            let t = n.coordinator.build_topology_reply("telemetry_cold");
            t.ranges.len() == 6 && t.ranges.iter().all(|r| r.owner_id != kill_id)
        })
    })
    .await;
    assert_eq!(c.count(si, "telemetry_cold").await, 180);
    assert_eq!(
        c.nodes[si]
            .coordinator
            .delete_erasure_archive(&fresh.archive_id)
            .await
            .unwrap(),
        2
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn range_level_physical_backup_and_isolated_corrupt_range_repair() {
    let c = Cluster::aggressive(6).await;
    c.sqls(
        0,
        &[
            "CREATE TABLE metrics_a (id BIGINT PRIMARY KEY, val BIGINT, tag TEXT) PARTITION BY HASH (id)",
            "CREATE TABLE metrics_b (id BIGINT PRIMARY KEY, note TEXT) PARTITION BY HASH (id)",
        ],
    )
    .await;
    wait_until(30, 20, || {
        c.nodes.iter().all(|n| {
            n.coordinator.catalog_snapshot().range_count() == 12
                && n.supervisor.has_valid_cluster_lease()
        })
    })
    .await;
    c.on(0, |rt| {
        for id in 1..=120i64 {
            must_sql(
                rt,
                &format!(
                    "INSERT INTO metrics_a (id, val, tag) VALUES ({id}, {}, 'row-{id}')",
                    id * 10
                ),
            );
        }
        for id in 1..=40i64 {
            must_sql(
                rt,
                &format!("INSERT INTO metrics_b (id, note) VALUES ({id}, 'b-{id}')"),
            );
        }
    })
    .await;
    tokio::time::sleep(Duration::from_millis(120)).await;
    let backup_file = c.dir().join("range_backup_isolated.redarc");
    let bpath = backup_file.to_string_lossy().into_owned();
    let mut backed_up = None;
    for r in &c.nodes[0]
        .coordinator
        .build_topology_reply("metrics_a")
        .ranges
    {
        let req = json!({"collection": "metrics_a", "range_id": r.range_id, "mode": "file", "path": bpath});
        let (s, body) = c.post("/cluster/range/backup", req).await;
        assert_eq!(s, 200);
        let cnt = serde_json::from_str::<JsonValue>(&body).unwrap()["backup"]["records_count"]
            .as_u64()
            .unwrap_or(0);
        if cnt > 0 {
            backed_up = Some((r.clone(), cnt));
            break;
        }
    }
    let (target, range_rows) = backed_up.unwrap();
    let rid = target.range_id;
    assert!(backup_file.exists());
    c.sql(
        0,
        "INSERT INTO metrics_b (id, note) VALUES (999, 'post-backup-sentinel')",
    )
    .await;
    let owner = c
        .nodes
        .iter()
        .find(|n| n.node_id == target.owner_id)
        .unwrap();
    assert_eq!(
        owner
            .coordinator
            .quarantine_local_range_rows("metrics_a", rid) as u64,
        range_rows
    );
    assert_eq!(
        (c.count(0, "metrics_a").await, c.count(0, "metrics_b").await),
        (120 - range_rows as i64, 41)
    );
    let req =
        json!({"path": bpath, "target_node_id": target.owner_id, "repair_all_replicas": false});
    let (s, body) = c.post("/cluster/range/restore", req).await;
    assert_eq!(s, 200);
    let p: JsonValue = serde_json::from_str(&body).unwrap();
    assert_eq!(p["restore"]["records_restored"].as_u64(), Some(range_rows));
    assert_eq!(
        (
            p["restore"]["is_zero_rpo"].as_bool(),
            p["restore"]["rpo_lsn"].as_u64()
        ),
        (Some(true), Some(0))
    );
    assert_eq!(
        (c.count(0, "metrics_a").await, c.count(0, "metrics_b").await),
        (120, 41)
    );
    let keys_in_r: Vec<i64> = (500..2000i64)
        .filter(|id| {
            let slot =
                reddb_server::cluster::hash_shard_key_to_slot(id.to_string().as_bytes()).value();
            slot >= target.slot_start as u16 && slot < target.slot_end as u16
        })
        .take(5)
        .collect();
    assert_eq!(keys_in_r.len(), 5);
    c.on(0, move |rt| {
        for id in keys_in_r {
            must_sql(
                rt,
                &format!("INSERT INTO metrics_a (id, val, tag) VALUES ({id}, 777, 'post-{id}')"),
            );
        }
    })
    .await;
    tokio::time::sleep(Duration::from_millis(120)).await;
    let req = json!({"path": bpath, "force_with_rpo_evidence": false});
    assert_eq!(c.post("/cluster/range/restore", req).await.0, 400);
    let req = json!({"path": bpath, "repair_all_replicas": true, "force_with_rpo_evidence": true});
    let (s, resp) = c.post("/cluster/range/restore", req).await;
    assert_eq!(s, 200);
    let fj: JsonValue = serde_json::from_str(&resp).unwrap();
    assert_eq!(fj["restore"]["is_zero_rpo"].as_bool(), Some(false));
    assert!(fj["restore"]["rpo_lsn"].as_u64().unwrap_or(0) >= 5);
    let ec = json!({"collection": "metrics_a", "range_id": rid, "mode": "erasure", "data_shards": 2, "parity_shards": 1, "archive_id": "http-ec-metrics-a"});
    assert_eq!(c.post("/cluster/range/backup", ec).await.0, 200);
    let (s, body) = c.get("/cluster/topology?collection=metrics_a").await;
    assert_eq!(s, 200);
    let tj: JsonValue = serde_json::from_str(&body).unwrap();
    assert!(tj["archives"]
        .as_array()
        .unwrap()
        .iter()
        .any(|a| a["archive_id"].as_str() == Some("http-ec-metrics-a")));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn automated_cold_tiering_policy_seals_rotates_and_auto_splits_hot_ranges() {
    let c = Cluster::quorum(3).await;
    const HOUR_NS: i64 = 3_600_000_000_000;
    let base_ts = 1_700_000_000_000_000_000i64 - (1_700_000_000_000_000_000i64 % HOUR_NS);
    c.sql(0, "CREATE HYPERTABLE telemetry_auto TIME_COLUMN ts CHUNK_INTERVAL '1h' PARTITION BY HASH (host)").await;
    wait_until(4, 20, || {
        c.nodes.iter().all(|n| {
            n.coordinator
                .build_topology_reply("telemetry_auto")
                .ranges
                .len()
                == 3
        })
    })
    .await;
    let bad = json!({"collection": "telemetry_auto", "enabled": true, "data_shards": 2, "parity_shards": 0, "seal_interval_ms": 150});
    assert_eq!(c.post("/cluster/tiering/policy", bad).await.0, 400);
    let pol = json!({"collection": "telemetry_auto", "enabled": true, "data_shards": 2, "parity_shards": 1, "seal_interval_ms": 150, "min_rows": 5, "retain_archives_max": 1, "auto_split_rows": 25});
    assert_eq!(c.post("/cluster/tiering/policy", pol).await.0, 200);
    wait_until(4, 30, || {
        c.nodes.iter().all(|n| {
            n.coordinator.tiering_policies().iter().any(|p| {
                p.collection == "telemetry_auto"
                    && p.auto_split_rows == 25
                    && p.retain_archives_max == 1
            })
        })
    })
    .await;
    c.on(0, move |rt| {
        for h in 0..30i64 {
            for s in 0..3i64 {
                let ts = base_ts + (s + 1) * 60_000_000_000;
                must_sql(rt, &format!("INSERT INTO telemetry_auto (host, ts, cpu) VALUES ('node-host-{h:02}', {ts}, {})", 10 + h + s));
            }
        }
    })
    .await;
    wait_until(18, 120, || {
        c.nodes[0]
            .coordinator
            .build_topology_reply("telemetry_auto")
            .ranges
            .len()
            > 3
            && c.nodes
                .iter()
                .map(|n| n.coordinator.auto_splits_total())
                .sum::<u64>()
                >= 1
            && c.nodes
                .iter()
                .map(|n| n.coordinator.auto_sealed_archives_total())
                .sum::<u64>()
                >= 1
    })
    .await;
    let (s, body) = c.get("/cluster/topology?collection=telemetry_auto").await;
    assert_eq!(s, 200);
    let t1: JsonValue = serde_json::from_str(&body).unwrap();
    let (r1, a1) = (
        t1["ranges"].as_array().unwrap(),
        t1["archives"].as_array().unwrap(),
    );
    assert_eq!(t1["tiering_policies"].as_array().unwrap().len(), 1);
    assert!(r1.len() > 3 && r1.iter().all(|r| r["ownership_epoch"] == 1) && !a1.is_empty());
    for a in a1 {
        assert_eq!(
            (a["data_shards"].as_u64(), a["parity_shards"].as_u64()),
            (Some(2), Some(1))
        );
        let comp = a["compressed_bytes_len"].as_u64().unwrap_or(1).max(1) as f64;
        assert!(a["total_erasure_bytes"].as_u64().unwrap_or(0) as f64 / comp <= 1.75);
    }
    assert_eq!(c.count(0, "telemetry_auto").await, 90);
    let first_gen: HashSet<String> = a1
        .iter()
        .filter_map(|a| a["archive_id"].as_str().map(str::to_string))
        .collect();
    let seals_before: u64 = c
        .nodes
        .iter()
        .map(|n| n.coordinator.auto_sealed_archives_total())
        .sum();
    tokio::time::sleep(Duration::from_millis(220)).await;
    c.on(0, move |rt| {
        for h in 0..30i64 {
            let ts = base_ts + 4 * 60_000_000_000;
            must_sql(rt, &format!("INSERT INTO telemetry_auto (host, ts, cpu) VALUES ('node-host-{h:02}', {ts}, {})", 50 + h));
        }
    })
    .await;
    wait_until(18, 120, || {
        let seals: u64 = c
            .nodes
            .iter()
            .map(|n| n.coordinator.auto_sealed_archives_total())
            .sum();
        let parsed: JsonValue = serde_json::from_str(
            &c.nodes[0]
                .coordinator
                .topology_json("telemetry_auto")
                .to_string(),
        )
        .unwrap();
        let new_gen = parsed["archives"].as_array().is_some_and(|arr| {
            arr.iter().any(|a| {
                a["archive_id"]
                    .as_str()
                    .is_some_and(|id| !first_gen.contains(id))
            })
        });
        seals > seals_before && new_gen
    })
    .await;
    let (s, body) = c.get("/cluster/topology?collection=telemetry_auto").await;
    assert_eq!(s, 200);
    let t2: JsonValue = serde_json::from_str(&body).unwrap();
    let a2 = t2["archives"].as_array().unwrap();
    assert!(a2.iter().any(|a| a["archive_id"]
        .as_str()
        .is_some_and(|id| !first_gen.contains(id))));
    let mut per_range: HashMap<u64, usize> = HashMap::new();
    for a in a2 {
        *per_range
            .entry(a["range_id"].as_u64().unwrap())
            .or_insert(0) += 1;
    }
    assert!(per_range.values().all(|&cnt| cnt <= 1));
    assert_eq!(c.count(0, "telemetry_auto").await, 120);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn cluster_replicates_and_fails_over_all_five_aux_models() {
    let mut c = Cluster::quorum(3).await;
    c.sqls(
        0,
        &[
            "PUT CONFIG preferencias moeda = 'BRL'",
            "PUT CONFIG preferencias idioma = 'pt-BR'",
            "ROTATE CONFIG preferencias moeda = 'USD'",
            "CREATE QUEUE expedicao",
            "QUEUE PUSH expedicao '{\"order\":1}'",
            "QUEUE PUSH expedicao '{\"order\":2}'",
            "QUEUE PUSH expedicao '{\"order\":3}'",
            "CREATE HLL clientes_unicos",
            "HLL ADD clientes_unicos 'c1' 'c2' 'c3' 'c4' 'c5'",
            "CREATE SKETCH popularidade",
            "SKETCH ADD popularidade 'racao' 7",
            "SKETCH ADD popularidade 'petisco' 3",
            "CREATE FILTER processados CAPACITY 1000",
            "FILTER ADD processados 'pedido-42'",
            "FILTER ADD processados 'pedido-99'",
        ],
    )
    .await;
    fn check_five(rt: &RedDBRuntime, moeda: &str, qlen: &str, hll: &str, sketch: &str, p99: &str) {
        let field = |q, col| {
            must_sql(rt, q).result.records[0]
                .get(col)
                .unwrap()
                .display_string()
        };
        assert_eq!(
            field("GET CONFIG preferencias moeda", "value").trim_matches('\''),
            moeda
        );
        assert_eq!(field("QUEUE LEN expedicao", "len"), qlen);
        assert_eq!(read_count_star(rt, "expedicao").to_string(), qlen);
        assert_eq!(field("HLL COUNT clientes_unicos", "count"), hll);
        assert_eq!(
            field("SKETCH COUNT popularidade 'racao'", "estimate"),
            sketch
        );
        assert_eq!(
            field("FILTER CHECK processados 'pedido-42'", "exists"),
            "true"
        );
        assert_eq!(field("FILTER CHECK processados 'pedido-99'", "exists"), p99);
    }
    for i in 0..c.nodes.len() {
        c.on(i, move |rt| check_five(rt, "USD", "3", "5", "7", "true"))
            .await;
    }
    let dead_id = c.nodes[0].node_id.clone();
    c.kill(0);
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let ok = c
            .on(0, |rt| {
                [
                    "GET CONFIG preferencias moeda",
                    "QUEUE LEN expedicao",
                    "HLL COUNT clientes_unicos",
                    "SKETCH COUNT popularidade 'racao'",
                    "FILTER CHECK processados 'pedido-42'",
                ]
                .iter()
                .all(|q| exec_sql(rt, q).is_ok())
            })
            .await;
        let cat = c.nodes[0].coordinator.catalog_snapshot();
        let still = [
            "preferencias",
            "expedicao",
            "clientes_unicos",
            "popularidade",
            "processados",
        ]
        .iter()
        .any(|cl| {
            cat.ranges_for(&CollectionId::new(cl).unwrap())
                .any(|r| r.owner().as_str().contains(&dead_id))
        });
        if ok && !still {
            break;
        }
        assert!(Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    c.sqls(
        0,
        &[
            "PUT CONFIG preferencias moeda = 'EUR'",
            "QUEUE POP expedicao",
            "HLL ADD clientes_unicos 'c6'",
            "SKETCH ADD popularidade 'racao' 5",
            "FILTER DELETE processados 'pedido-99'",
        ],
    )
    .await;
    for i in 0..c.nodes.len() {
        c.on(i, move |rt| check_five(rt, "EUR", "2", "6", "12", "false"))
            .await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn cluster_scatter_executes_tier_b_approx_aggregates_across_shards() {
    let c = Cluster::quorum(3).await;
    c.on(0, |rt| {
        must_sql(
            rt,
            "CREATE TABLE kpis (id INTEGER PRIMARY KEY, tenant TEXT, revenue_cents INTEGER)",
        );
        for i in 1..=120i64 {
            must_sql(
                rt,
                &format!(
                    "INSERT INTO kpis (id, tenant, revenue_cents) VALUES ({i}, 't-{:02}', {})",
                    i % 10,
                    i * 100
                ),
            );
        }
    })
    .await;
    for i in 0..c.nodes.len() {
        c.on(i, |rt| {
            let res = must_sql(
                rt,
                "SELECT APPROX_COUNT_DISTINCT(tenant) AS approx_tenants, APPROX_PERCENTILE(revenue_cents, 0.99) AS p99_rev, APPROX_TOP_K(tenant, 3) AS top_tenants FROM kpis",
            );
            assert_eq!(res.result.records.len(), 1);
            let row = &res.result.records[0];
            assert!((9..=11).contains(&val_as_i64(row.get("approx_tenants")).unwrap()));
            assert!((11_000.0..=12_000.0).contains(&val_as_f64(row.get("p99_rev"))));
            let top = match row.get("top_tenants") {
                Some(Value::Array(arr)) => arr.len(),
                other => panic!("{other:?}"),
            };
            assert_eq!(top, 3);
            assert_eq!(sql_len(rt, "SELECT tenant, APPROX_PERCENTILE(revenue_cents, 0.5) AS p50_rev FROM kpis GROUP BY tenant"), 10);
        })
        .await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn cluster_singleflight_coalesces_hot_key_reads_without_stale_reads() {
    let c = Cluster::quorum(3).await;
    c.sqls(
        0,
        &[
            "CREATE TABLE hot_accounts (id INTEGER PRIMARY KEY, balance INTEGER)",
            "INSERT INTO hot_accounts (id, balance) VALUES (42, 100)",
        ],
    )
    .await;
    for round in 0..3usize {
        let exp = 100 + (round as i64) * 50;
        if round > 0 {
            c.sql(
                round % c.nodes.len(),
                format!("UPDATE hot_accounts SET balance = {exp} WHERE id = 42"),
            )
            .await;
        }
        let target_rt = c.nodes[(round + 1) % c.nodes.len()].runtime.clone();
        let barrier = Arc::new(std::sync::Barrier::new(24));
        let hs: Vec<_> = (0..24)
            .map(|_| {
                let (rt, b) = (target_rt.clone(), Arc::clone(&barrier));
                std::thread::spawn(move || {
                    b.wait();
                    let r = must_sql(&rt, "SELECT balance FROM hot_accounts WHERE id = 42");
                    assert_eq!(
                        (r.result.records.len(), r.result.records[0].get("balance")),
                        (1, Some(&Value::Integer(exp)))
                    );
                })
            })
            .collect();
        for h in hs {
            h.join().unwrap();
        }
    }
    assert!(
        c.nodes
            .iter()
            .map(|n| n.coordinator.singleflight_read_metrics().1)
            .sum::<u64>()
            > 0
    );
}

struct PlainPg(TcpStream);

impl PlainPg {
    fn connect(port: u16, user: &str, tenant: Option<&str>) -> Self {
        let s = TcpStream::connect(("127.0.0.1", port)).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
        let mut client = Self(s);
        let mut startup = (3u32 << 16).to_be_bytes().to_vec();
        startup.extend_from_slice(format!("user\0{user}\0database\0reddb\0").as_bytes());
        if let Some(t) = tenant {
            startup.extend_from_slice(format!("tenant\0{t}\0").as_bytes());
        }
        startup.push(0);
        client
            .0
            .write_all(&(startup.len() as u32 + 4).to_be_bytes())
            .unwrap();
        client.0.write_all(&startup).unwrap();
        loop {
            match client.read() {
                (b'R', body) if body == 3u32.to_be_bytes() => {
                    client.send(b'p', b"b98-test-password\0")
                }
                (b'E', body) => panic!("{user} {}", String::from_utf8_lossy(&body)),
                (b'Z', _) => return client,
                _ => {}
            }
        }
    }
    fn send(&mut self, tag: u8, body: &[u8]) {
        let mut frame = vec![tag];
        frame.extend_from_slice(&(body.len() as u32 + 4).to_be_bytes());
        frame.extend_from_slice(body);
        self.0.write_all(&frame).unwrap();
    }
    fn read(&mut self) -> (u8, Vec<u8>) {
        let mut head = [0u8; 5];
        self.0.read_exact(&mut head).unwrap();
        let len = u32::from_be_bytes([head[1], head[2], head[3], head[4]]) as usize;
        let mut body = vec![0; len - 4];
        self.0.read_exact(&mut body).unwrap();
        (head[0], body)
    }
    fn copy(&mut self, sql: &str, rows: &str) -> Result<String, String> {
        self.send(b'Q', format!("{sql}\0").as_bytes());
        let mut ans = Err("no answer".to_string());
        loop {
            match self.read() {
                (b'G', _) => {
                    self.send(b'd', rows.as_bytes());
                    self.send(b'c', b"");
                }
                (b'C', b) => {
                    ans = Ok(String::from_utf8_lossy(&b)
                        .trim_end_matches('\0')
                        .to_string())
                }
                (b'E', b) => ans = Err(String::from_utf8_lossy(&b).replace('\0', " ")),
                (b'Z', _) => return ans,
                _ => {}
            }
        }
    }
    fn run(&mut self, sql: &str) -> Result<String, String> {
        self.copy(sql, "")
    }
    fn ok(&mut self, sql: &str) {
        self.run(sql).expect(sql);
    }
    fn prepared(&mut self, sql: &str, values: &[i64]) -> Result<Vec<String>, String> {
        let count = (values.len() as u16).to_be_bytes();
        let mut parse = format!("\0{sql}\0").into_bytes();
        parse.extend_from_slice(&count);
        let mut bind = vec![0, 0, 0, 0];
        bind.extend_from_slice(&count);
        for v in values {
            parse.extend_from_slice(&20u32.to_be_bytes());
            let t = v.to_string();
            bind.extend_from_slice(&(t.len() as u32).to_be_bytes());
            bind.extend_from_slice(t.as_bytes());
        }
        bind.extend_from_slice(&[0, 0]);
        self.send(b'P', &parse);
        self.send(b'B', &bind);
        self.send(b'E', &[0; 5]);
        self.send(b'S', b"");
        let mut ans = Ok(Vec::new());
        loop {
            match self.read() {
                (b'D', b) => {
                    let len = u32::from_be_bytes([b[2], b[3], b[4], b[5]]) as usize;
                    if let Ok(rows) = &mut ans {
                        rows.push(String::from_utf8_lossy(&b[6..6 + len]).to_string());
                    }
                }
                (b'E', b) => ans = Err(String::from_utf8_lossy(&b).replace('\0', " ")),
                (b'Z', _) => return ans,
                _ => {}
            }
        }
    }
}

async fn serve_postgres(rt: &RedDBRuntime) -> (u16, tokio::task::JoinHandle<()>) {
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    let rt = Arc::new(rt.clone());
    let cfg = reddb_server::wire::postgres::PgWireConfig {
        bind_addr: addr.to_string(),
        ..Default::default()
    };
    let task = tokio::spawn(async move {
        let _ = reddb_server::wire::postgres::start_pg_wire_listener_on(l, cfg, rt).await;
    });
    (addr.port(), task)
}

fn ids_and_values(rt: &RedDBRuntime, table: &str) -> Vec<String> {
    let mut rows: Vec<(i64, String)> = must_sql(rt, &format!("SELECT id, v FROM {table}"))
        .result
        .records
        .iter()
        .map(|row| {
            let text = match row.get("v") {
                Some(Value::Text(t)) => t.to_string(),
                other => format!("{other:?}"),
            };
            (val_as_i64(row.get("id")).unwrap(), text)
        })
        .collect();
    rows.sort();
    rows.iter().map(|(id, v)| format!("{id}={v}")).collect()
}

fn assert_stored(rt: &RedDBRuntime, table: &str, wanted: &[String]) {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let mut rows = Vec::new();
        rt.db()
            .store()
            .get_collection(table)
            .unwrap()
            .scan_for_each(None, |e| {
                if let Some(row) = e.data.as_row() {
                    let id = val_as_i64(row.get_field("id")).unwrap();
                    let text = match row.get_field("v") {
                        Some(Value::Text(t)) => t.to_string(),
                        other => val_as_i64(other).unwrap().to_string(),
                    };
                    rows.push((id, text));
                }
                true
            });
        rows.sort();
        if rows
            .iter()
            .map(|(id, v)| format!("{id}={v}"))
            .collect::<Vec<_>>()
            == wanted
        {
            return;
        }
        assert!(Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(50));
    }
}

fn direct_http_writes(table: &str, rid: u64) -> Vec<(&'static str, String, &'static str)> {
    let p = |rest: &str| format!("/collections/{table}{rest}");
    vec![
        ("POST", p("/rows"), r#"{"fields":{"id":900,"v":"x"}}"#),
        (
            "POST",
            p("/bulk/rows"),
            r#"{"items":[{"fields":{"id":901,"v":"x"}}]}"#,
        ),
        ("POST", p("/batch"), r#"[{"fields":{"id":902,"v":"x"}}]"#),
        ("POST", p("/documents"), r#"{"body":{"a":1}}"#),
        ("POST", p("/nodes"), r#"{"label":"a","node_type":"x"}"#),
        ("POST", p("/vectors"), r#"{"dense":[1,2,3],"content":"c"}"#),
        ("PUT", p("/kvs/k"), r#"{"value":"x"}"#),
        ("DELETE", p("/kvs/k"), ""),
        ("POST", p("/kvs/invalidate_tags"), r#"{"tags":["x"]}"#),
        (
            "PATCH",
            p(&format!("/entities/{rid}")),
            r#"{"fields":{"v":"patched"}}"#,
        ),
        ("DELETE", p(&format!("/entities/{rid}")), ""),
        ("POST", "/collections".into(), r#"{"name":"b635_made"}"#),
    ]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn every_write_reaches_all_rows_or_is_refused() {
    let c = Cluster::quorum(6).await;
    for index in 0..c.nodes.len() {
        let table = format!("w{index}");
        let (pg_port, pg_task) = serve_postgres(&c.nodes[index].runtime).await;
        let t = table.clone();
        let mut pg = c
            .on(index, move |rt| {
                let mut pg = PlainPg::connect(pg_port, "reddb", None);
                pg.ok(&format!("CREATE TABLE {t} (id BIGINT PRIMARY KEY, v TEXT)"));
                pg.ok(&format!(
                    "INSERT INTO {t} (id, v) VALUES (1,'a'),(2,'a'),(3,'a'),(4,'a'),(5,'a'),(6,'a'),(7,'a'),(8,'a')"
                ));
                for id in 9..=16 {
                    pg.ok(&format!("INSERT INTO {t} (id, v) VALUES ({id}, 'a')"));
                }
                assert_eq!(pg.run(&format!("UPDATE {t} SET v = 'b' WHERE id > 8")), Ok("UPDATE 8".into()));
                assert_eq!(pg.run(&format!("DELETE FROM {t} WHERE id <= 4")), Ok("DELETE 4".into()));
                let wanted: Vec<_> = (5..=8).map(|i| format!("{i}=a")).chain((9..=16).map(|i| format!("{i}=b"))).collect();
                assert_eq!(ids_and_values(rt, &t), wanted);
                pg
            })
            .await;
        for other in &c.nodes {
            assert!(other.runtime.db().store().get_collection(&table).is_some());
        }
        let (addr, wire_task) = serve_redwire(&c.nodes[index].runtime).await;
        let mut wire = RwConn::anon(addr).await;
        let mut cid = 10u64;
        let many: Vec<_> = (17..=28)
            .map(|i| format!(r#"{{"id":{i},"v":"c"}}"#))
            .collect();
        for body in [
            format!(r#"{{"collection":"{table}","payload":{{"id":29,"v":"c"}}}}"#),
            format!(
                r#"{{"collection":"{table}","payloads":[{}]}}"#,
                many.join(",")
            ),
        ] {
            cid += 1;
            wire.rpc_kind(
                cid,
                MessageKind::BulkInsert,
                body.into_bytes(),
                MessageKind::BulkOk,
            )
            .await;
        }
        let t = table.clone();
        let rids: Vec<u64> = c
            .on(index, move |rt| {
                must_sql(rt, &format!("SELECT rid FROM {t} WHERE id > 24"))
                    .result
                    .records
                    .iter()
                    .map(|r| val_as_i64(r.get("rid")).unwrap() as u64)
                    .collect()
            })
            .await;
        assert_eq!(rids.len(), 5);
        for rid in &rids[..4] {
            cid += 1;
            let body = format!(r#"{{"collection":"{table}","id":"{rid}"}}"#).into_bytes();
            wire.rpc_kind(cid, MessageKind::Delete, body, MessageKind::DeleteOk)
                .await;
        }
        let typed =
            reddb_wire::redwire::encode_typed_insert(&reddb_wire::redwire::TypedInsertRequest {
                collection: table.clone(),
                fields: vec![reddb_wire::redwire::TypedInsertField {
                    name: "id".into(),
                    value: reddb_wire::query_with_params::ParamValue::Int(903),
                }],
            })
            .unwrap();
        cid += 1;
        let reply = wire.rpc(cid, MessageKind::TypedInsert, typed).await;
        assert_eq!(reply.kind, MessageKind::Error);
        assert!(String::from_utf8_lossy(&reply.payload).contains("query()"));
        let start =
            reddb_wire::redwire::encode_bulk_stream_start_payload(&table, &["id", "v"]).unwrap();
        cid += 1;
        wire.rpc_kind(
            cid,
            MessageKind::BulkStreamStart,
            start,
            MessageKind::BulkStreamAck,
        )
        .await;
        let rows = reddb_wire::redwire::encode_bulk_stream_rows_payload(
            &[vec![WireValue::I64(904), WireValue::Text("x".into())]],
            2,
        )
        .unwrap();
        let f_rows =
            reddb_wire::redwire::build_request_frame(5, MessageKind::BulkStreamRows, rows).unwrap();
        reddb_wire::redwire::write_frame_async(&mut wire.0, &f_rows)
            .await
            .unwrap();
        wire.rpc_kind(
            6,
            MessageKind::BulkStreamCommit,
            Vec::new(),
            MessageKind::Error,
        )
        .await;
        let (port, name, kept) = (c.nodes[index].http_port, table.clone(), rids[4]);
        let (cross_k1, cross_k2) = (c.key(&table, "node-1", 906), c.key(&table, "node-2", 906));
        c.on(index, move |rt| {
            for (method, path, body) in direct_http_writes(&name, kept) {
                let (s, _, txt) = http_request(port, method, &path, Some(body));
                assert_eq!(s, 400);
                assert!(txt.contains("POST /query"));
            }
            let r = pg.copy(&format!("COPY {name} (id, v) FROM STDIN"), "905\tx\n");
            assert!(r.is_err_and(|e| e.contains("POST /query")));
            pg.ok("BEGIN");
            assert!(pg
                .run(&format!(
                    "INSERT INTO {name} (id, v) VALUES ({cross_k1}, 'x'), ({cross_k2}, 'x')"
                ))
                .is_err());
            pg.ok("ROLLBACK");
            pg.ok(&format!("INSERT INTO {name} (id, v) VALUES (30, 'd')"));
            let rows = ids_and_values(rt, &name);
            assert_eq!(rows.len(), 12 + 13 - 4 + 1);
            assert!(rows
                .iter()
                .all(|r| r.split('=').next().unwrap().parse::<i64>().unwrap() <= 30));
            let lines: String = (31..=42)
                .map(|id| format!("{{\"row\":{{\"id\":{id},\"v\":\"e\"}}}}\n"))
                .collect();
            let body = format!(
                "{{\"open\":{{\"target\":\"{name}\",\"columns\":[\"id\",\"v\"]}}}}\n{lines}"
            );
            assert_eq!(
                http_request_as(
                    port,
                    "POST",
                    "/streams/input",
                    "application/x-ndjson",
                    Some(&body)
                )
                .0,
                200
            );
            assert_eq!(ids_and_values(rt, &name).len(), rows.len() + 12);
            pg.ok(&format!("ALTER TABLE {name} ADD COLUMN extra TEXT"));
        })
        .await;
        for other in &c.nodes {
            assert_eq!(
                other
                    .runtime
                    .db()
                    .collection_contract(&table)
                    .unwrap()
                    .declared_columns
                    .len(),
                3
            );
        }
        let name = table.clone();
        tokio::task::spawn_blocking(move || {
            PlainPg::connect(pg_port, "reddb", None).ok(&format!("DROP TABLE {name}"))
        })
        .await
        .unwrap();
        for other in &c.nodes {
            assert!(other.runtime.db().store().get_collection(&table).is_none());
        }
        pg_task.abort();
        wire_task.abort();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn reads_by_key_find_the_rows_of_other_servers() {
    const ROWS: i64 = 60;
    let c = Cluster::quorum(6).await;
    let port = c.nodes[0].http_port;
    c.on(0, move |rt| {
        let pol = r#"{"collection":"part","replication_factor":1}"#;
        assert_eq!(
            http_request(port, "POST", "/cluster/tiering/policy", Some(pol)).0,
            200
        );
        must_sql(
            rt,
            "CREATE TABLE part (id BIGINT PRIMARY KEY, grp BIGINT NOT NULL, n BIGINT NOT NULL)",
        );
        must_sql(rt, "CREATE INDEX part_grp ON part (grp, n)");
        for id in 1..=ROWS {
            must_sql(
                rt,
                &format!("INSERT INTO part (id, grp, n) VALUES ({id}, 7, {id})"),
            );
        }
    })
    .await;
    assert!(
        c.nodes
            .iter()
            .filter(|n| n
                .runtime
                .db()
                .store()
                .get_collection("part")
                .unwrap()
                .count()
                < ROWS as usize)
            .count()
            >= 2
    );
    for node in &c.nodes {
        let (pg_port, pg_task) = serve_postgres(&node.runtime).await;
        let hp = node.http_port;
        tokio::task::spawn_blocking(move || {
            let mut pg = PlainPg::connect(pg_port, "reddb", None);
            for id in 1..=ROWS {
                assert_eq!(pg.prepared("SELECT n FROM part WHERE id = $1", &[id]), Ok(vec![id.to_string()]));
                assert_eq!(pg.run(&format!("SELECT n FROM part WHERE id = {id}")), Ok("SELECT 1".into()));
                let b = format!(r#"{{"query":"SELECT n AS found FROM part WHERE id = $1","params":[{id}]}}"#);
                let (s, _, resp) = http_request(hp, "POST", "/query", Some(&b));
                assert_eq!(s, 200);
                assert!(resp.contains(&format!(r#""found":{id}"#)));
            }
            let wanted: Vec<_> = (11..=50).map(|n| n.to_string()).collect();
            let q = "SELECT n FROM part WHERE grp = $1 AND n BETWEEN $2 AND $3 ORDER BY n ASC LIMIT 100";
            assert_eq!(pg.prepared(q, &[7, 11, 50]), Ok(wanted));
        })
        .await
        .unwrap();
        pg_task.abort();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn plain_postgres_statements_keep_the_rights_of_the_connection() {
    let c = Cluster::auth(6).await;
    c.sqls(
        0,
        &[
            "CREATE TABLE plain (id BIGINT PRIMARY KEY, v TEXT)",
            "CREATE TABLE owned (id BIGINT PRIMARY KEY, tenant_id TEXT, v TEXT) TENANT BY (tenant_id)",
            "CREATE TABLE small (id BIGINT PRIMARY KEY, v BIGINT)",
            "CREATE POLICY small_only ON small FOR INSERT USING (v < 10)",
            "ALTER TABLE small ENABLE ROW LEVEL SECURITY",
        ],
    )
    .await;
    for n in &c.nodes {
        n.runtime
            .auth_store()
            .unwrap()
            .create_user_in_tenant(
                Some("globex"),
                "b635_other_tenant",
                "b98-test-password",
                Role::Write,
            )
            .unwrap();
    }
    let (port, task) = serve_postgres(&c.nodes[0].runtime).await;
    c.on(0, move |rt| {
        let mut writer = PlainPg::connect(port, "b98_writer", None);
        let mut reader = PlainPg::connect(port, "b98_reader", None);
        let mut acme = PlainPg::connect(port, "b98_tenant_writer", Some("acme"));
        let mut globex = PlainPg::connect(port, "b635_other_tenant", Some("globex"));
        for id in 1..=12 {
            globex.ok(&format!(
                "INSERT INTO owned (id, tenant_id, v) VALUES ({id}, 'globex', 'theirs')"
            ));
        }
        for id in 1..=12 {
            writer.ok(&format!("INSERT INTO plain (id, v) VALUES ({id}, 'a')"));
            for q in [
                format!("INSERT INTO plain (id, v) VALUES ({}, 'x')", id + 100),
                format!("UPDATE plain SET v = 'x' WHERE id = {id}"),
                format!("DELETE FROM plain WHERE id = {id}"),
            ] {
                assert!(reader.run(&q).is_err());
            }
            acme.ok(&format!(
                "INSERT INTO owned (id, tenant_id, v) VALUES ({}, 'acme', 'ours')",
                id + 100
            ));
            let foreign = format!(
                "INSERT INTO owned (id, tenant_id, v) VALUES ({}, 'globex', 'x')",
                id + 200
            );
            assert!(acme.run(&foreign).is_err());
            let _ = acme.run(&format!("UPDATE owned SET v = 'x' WHERE id = {id}"));
            let _ = acme.run(&format!("DELETE FROM owned WHERE id = {id}"));
            writer.ok(&format!("INSERT INTO small (id, v) VALUES ({id}, 7)"));
            assert!(writer
                .run(&format!(
                    "INSERT INTO small (id, v) VALUES ({}, 70)",
                    id + 100
                ))
                .is_err());
        }
        assert_eq!(
            acme.run("UPDATE owned SET v = 'changed'"),
            Ok("UPDATE 12".into())
        );
        let _ = acme.run("DELETE FROM owned WHERE v = 'theirs'");
        let plain: Vec<_> = (1..=12).map(|i| format!("{i}=a")).collect();
        assert_eq!(ids_and_values(rt, "plain"), plain);
        let owned: Vec<_> = (1..=12)
            .map(|i| format!("{i}=theirs"))
            .chain((101..=112).map(|i| format!("{i}=changed")))
            .collect();
        assert_stored(rt, "owned", &owned);
        assert_stored(
            rt,
            "small",
            &(1..=12).map(|i| format!("{i}=7")).collect::<Vec<_>>(),
        );
    })
    .await;
    task.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn postgres_reads_give_every_row_or_an_error() {
    let c = Cluster::quorum(6).await;
    c.set_rf(&["two"], 2).await;
    let rts = c.runtimes();
    tokio::task::spawn_blocking(move || {
        for tbl in ["three", "two"] {
            must_sql(
                &rts[0],
                &format!("CREATE TABLE {tbl} (id BIGINT PRIMARY KEY, v TEXT)"),
            );
            for id in 1..=30 {
                must_sql(
                    &rts[0],
                    &format!("INSERT INTO {tbl} (id, v) VALUES ({id}, 'a')"),
                );
            }
        }
        let wanted: Vec<_> = (1..=30).map(|i| format!("{i}=a")).collect();
        for rt in &rts {
            assert_stored(rt, "three", &wanted);
        }
    })
    .await
    .unwrap();
    for server in 0..c.nodes.len() {
        let (pg_port, task) = serve_postgres(&c.nodes[server].runtime).await;
        let writer = c.nodes[(server + 1) % 3].runtime.clone();
        c.on(server, move |own| {
            let mut pg = PlainPg::connect(pg_port, "reddb", None);
            let rows = 30 + server;
            for begin in [None, Some("BEGIN ISOLATION LEVEL READ COMMITTED")] {
                if let Some(b) = begin {
                    pg.ok(b);
                }
                for (tbl, cnt) in [("three", rows), ("two", 30)] {
                    assert_eq!(
                        pg.run(&format!("SELECT id, v FROM {tbl}")),
                        Ok(format!("SELECT {cnt}"))
                    );
                }
                for tbl in ["three", "two"] {
                    for id in 1..=6 {
                        assert_eq!(
                            pg.run(&format!("SELECT id, v FROM {tbl} WHERE id = {id}")),
                            Ok("SELECT 1".into())
                        );
                    }
                }
                if begin.is_some() {
                    pg.ok("COMMIT");
                }
            }
            for level in ["", "REPEATABLE READ", "SERIALIZABLE"] {
                let begin = if level.is_empty() {
                    "BEGIN".into()
                } else {
                    format!("BEGIN ISOLATION LEVEL {level}")
                };
                pg.ok(&begin);
                for q in [
                    "SELECT id, v FROM three",
                    "SELECT id FROM three WHERE id IN (SELECT id FROM three)",
                    "WITH all_rows AS (SELECT id FROM three) SELECT id FROM all_rows",
                ] {
                    assert_eq!(pg.run(q), Ok(format!("SELECT {rows}")));
                }
                for id in 1..=6 {
                    assert_eq!(
                        pg.run(&format!("SELECT id, v FROM three WHERE id = {id}")),
                        Ok("SELECT 1".into())
                    );
                }
                if level == "SERIALIZABLE" {
                    let id = 101 + server;
                    must_sql(
                        &writer,
                        &format!("INSERT INTO three (id, v) VALUES ({id}, 'a')"),
                    );
                    let now: Vec<_> = (1..=30).chain(101..=id).map(|i| format!("{i}=a")).collect();
                    assert_stored(own, "three", &now);
                    assert_eq!(
                        pg.run("SELECT id, v FROM three"),
                        Ok(format!("SELECT {rows}"))
                    );
                }
                pg.ok("COMMIT");
                for q in [
                    "SELECT id, v FROM two",
                    "SELECT id FROM three WHERE id IN (SELECT id FROM two)",
                    "SELECT id FROM three WHERE id NOT IN (SELECT id FROM two)",
                ] {
                    pg.ok(&begin);
                    assert!(pg.run(q).expect_err(q).contains("READ COMMITTED"));
                    pg.ok("ROLLBACK");
                }
                let mut refusals = 0;
                for id in 1..=30 {
                    pg.ok(&begin);
                    match pg.run(&format!("SELECT id, v FROM two WHERE id = {id}")) {
                        Ok(read) => assert_eq!(read, "SELECT 1"),
                        Err(refused) => {
                            assert!(refused.contains("READ COMMITTED"));
                            refusals += 1;
                        }
                    }
                    pg.ok("ROLLBACK");
                }
                assert!((1..30).contains(&refusals));
            }
        })
        .await;
        task.abort();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn no_statement_takes_a_part_of_a_table_for_the_whole() {
    let c = Cluster::quorum(6).await;
    c.set_rf(&["part", "other_part"], 2).await;
    let rts = c.runtimes();
    tokio::task::spawn_blocking(move || {
        let first = &rts[0];
        for tbl in ["whole", "other_whole", "part", "other_part"] {
            must_sql(first, &format!("CREATE TABLE {tbl} (id BIGINT PRIMARY KEY, n BIGINT, v TEXT)"));
            for id in 1..=30 {
                must_sql(first, &format!("INSERT INTO {tbl} (id, n, v) VALUES ({id}, {}, 'a')", 31 - id));
            }
        }
        must_sql(first, "CREATE VIEW seen AS SELECT id FROM part");
        let rows: Vec<_> = (1..=30).map(|i| format!("{i}=a")).collect();
        for rt in &rts {
            assert_stored(rt, "whole", &rows);
            assert_stored(rt, "other_whole", &rows);
        }
        for rt in &rts {
            for q in [
                "SELECT a.id FROM whole a JOIN part b ON a.id = b.id",
                "SELECT a.id FROM part a LEFT JOIN whole b ON a.id = b.id",
                "SELECT a.id FROM part a JOIN other_part b ON a.id = b.id",
                "WITH w AS (SELECT id FROM part) SELECT id FROM w",
                "SELECT id FROM (SELECT id FROM part) d",
                "SELECT id FROM whole UNION ALL SELECT id FROM part",
                "SELECT id FROM seen",
                "SELECT id FROM whole WHERE 30 = (SELECT COUNT(*) FROM part)",
                "SELECT id, (SELECT COUNT(*) FROM part) AS c FROM whole",
                "SELECT id FROM whole WHERE id IN (SELECT n FROM part)",
                "SELECT id FROM part WHERE id NOT IN (SELECT n FROM other_part)",
                "SELECT id FROM part WHERE EXISTS (SELECT 1 FROM other_part)",
                "DELETE FROM whole WHERE id = 3 AND 30 > (SELECT COUNT(*) FROM part)",
                "DELETE FROM part WHERE id = 3 AND id NOT IN (SELECT n FROM other_part)",
            ] {
                assert!(sql_err(rt, q).contains("part` on one server"));
            }
            for (q, cnt) in [
                ("SELECT id FROM part", 30),
                ("SELECT a.id FROM whole a JOIN other_whole b ON a.id = b.id", 30),
                ("WITH w AS (SELECT id FROM whole) SELECT id FROM w", 30),
                ("SELECT id FROM part WHERE id IN (SELECT n FROM whole) AND n > 5", 25),
                ("SELECT id FROM part WHERE id IN (SELECT id FROM other_part WHERE n > 5)", 25),
                ("SELECT id FROM part WHERE id NOT IN (SELECT id FROM other_part WHERE n > 5)", 5),
                ("SELECT id FROM part a WHERE EXISTS (SELECT 1 FROM other_part b WHERE b.id = a.id AND b.n > 5)", 25),
                ("SELECT id FROM part a WHERE NOT EXISTS (SELECT 1 FROM other_part b WHERE b.id = a.id AND b.n > 5)", 5),
                ("SELECT id FROM part WHERE id = 3 AND id IN (SELECT id FROM other_part)", 1),
            ] {
                assert_eq!(sql_len(rt, q), cnt);
            }
        }
        for tbl in ["whole", "part"] {
            assert_eq!(sql_len(first, &format!("SELECT id FROM {tbl}")), 30);
        }
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn a_window_function_sees_the_rows_of_every_server() {
    let c = Cluster::quorum(6).await;
    c.set_rf(&["part"], 2).await;
    let rts = c.runtimes();
    tokio::task::spawn_blocking(move || {
        let first = &rts[0];
        for tbl in ["whole", "part"] {
            must_sql(
                first,
                &format!("CREATE TABLE {tbl} (id BIGINT PRIMARY KEY, n BIGINT, v TEXT)"),
            );
            for id in 1..=30 {
                must_sql(
                    first,
                    &format!(
                        "INSERT INTO {tbl} (id, n, v) VALUES ({id}, {}, 'a')",
                        id % 3
                    ),
                );
            }
        }
        let rows: Vec<_> = (1..=30).map(|i| format!("{i}=a")).collect();
        for rt in &rts {
            assert_stored(rt, "whole", &rows);
        }
        let read = |rt: &RedDBRuntime, q: &str| -> Vec<(i64, i64)> {
            let mut r: Vec<_> = must_sql(rt, q)
                .result
                .records
                .iter()
                .map(|row| {
                    (
                        val_as_i64(row.get("id")).unwrap_or(-1),
                        val_as_i64(row.get("w")).unwrap_or(-1),
                    )
                })
                .collect();
            r.sort_unstable();
            r
        };
        let exp = |w: &dyn Fn(i64) -> i64| -> Vec<(i64, i64)> {
            (1..=30).map(|id| (id, w(id))).collect()
        };
        for rt in &rts {
            for (q, wanted) in [
                (
                    "SELECT id, ROW_NUMBER() OVER (ORDER BY id) AS w FROM whole",
                    exp(&|id| id),
                ),
                (
                    "SELECT id, ROW_NUMBER() OVER (PARTITION BY n ORDER BY id) AS w FROM whole",
                    exp(&|id| (id + 2) / 3),
                ),
                (
                    "SELECT id, COUNT(*) OVER () AS w FROM whole WHERE id > 0",
                    exp(&|_| 30),
                ),
                (
                    "SELECT id, LAG(id) OVER (ORDER BY id) AS w FROM whole WHERE id > 1",
                    (2..=30)
                        .map(|i| (i, if i == 2 { -1 } else { i - 1 }))
                        .collect(),
                ),
            ] {
                assert_eq!(read(rt, q), wanted);
            }
            for (q, cnt) in [
                ("SELECT DISTINCT n FROM whole", 3),
                ("SELECT DISTINCT n, v FROM whole WHERE n > 0", 2),
                ("SELECT DISTINCT ON (n) n, id FROM whole ORDER BY n, id", 3),
                ("SELECT DISTINCT id, n FROM part", 30),
                ("SELECT DISTINCT * FROM part", 30),
                (
                    "SELECT id, ROW_NUMBER() OVER (PARTITION BY id ORDER BY n) AS w FROM part",
                    30,
                ),
                (
                    "SELECT id, ROW_NUMBER() OVER (ORDER BY id) AS w FROM part WHERE id = 7",
                    1,
                ),
            ] {
                assert_eq!(sql_len(rt, q), cnt);
            }
            for q in [
                "SELECT id, ROW_NUMBER() OVER (ORDER BY id) AS w FROM part",
                "SELECT id, COUNT(*) OVER (PARTITION BY n) AS w FROM part",
                "SELECT DISTINCT n FROM part",
                "SELECT DISTINCT ON (n) n, id FROM part ORDER BY n, id",
            ] {
                assert!(sql_err(rt, q).contains("every row of `part` on one server"));
            }
        }
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn writes_without_sql_work_outside_a_cluster() {
    use reddb_server::replication::ReplicationConfig;
    let dir = tempfile::tempdir().unwrap();
    for (name, primary) in [("single", false), ("primary", true)] {
        std::fs::create_dir_all(dir.path().join(name)).unwrap();
        let mut opts = RedDBOptions::persistent(dir.path().join(name).join("data.rdb"));
        if primary {
            opts = opts.with_replication(ReplicationConfig::primary());
        }
        let rt = tokio::task::spawn_blocking(move || RedDBRuntime::with_options(opts))
            .await
            .unwrap()
            .unwrap();
        let (l, port) = bind_free_tcp();
        let _http = RedDBServer::with_options(
            rt.clone(),
            ServerOptions {
                bind_addr: format!("127.0.0.1:{port}"),
                ..Default::default()
            },
        )
        .serve_in_background_on(l);
        let (pg_port, task) = serve_postgres(&rt).await;
        on_rt(&rt, move |rt| {
            let mut pg = PlainPg::connect(pg_port, "reddb", None);
            pg.ok("CREATE TABLE t (id BIGINT PRIMARY KEY, v TEXT)");
            pg.ok("INSERT INTO t (id, v) VALUES (1, 'a'), (2, 'a')");
            pg.copy("COPY t (id, v) FROM STDIN", "3\ta\n4\ta\n")
                .unwrap();
            for q in ["BEGIN", "INSERT INTO t (id, v) VALUES (5, 'a')", "COMMIT"] {
                pg.ok(q);
            }
            for (path, body) in [
                ("/collections/t/rows", r#"{"fields":{"id":6,"v":"a"}}"#),
                (
                    "/collections/t/bulk/rows",
                    r#"{"items":[{"fields":{"id":7,"v":"a"}}]}"#,
                ),
                ("/collections", r#"{"name":"made"}"#),
            ] {
                assert_eq!(http_request(port, "POST", path, Some(body)).0, 200);
            }
            let wanted: Vec<_> = (1..=7).map(|i| format!("{i}=a")).collect();
            assert_eq!(ids_and_values(rt, "t"), wanted);
        })
        .await;
        task.abort();
    }
}
