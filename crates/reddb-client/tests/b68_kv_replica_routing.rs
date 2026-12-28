#![cfg(all(feature = "http", feature = "grpc"))]

use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use reddb_client::{CausalFallback, CausalReadOptions, ErrorCode, QueryOptions, Reddb, ValueOut};
use reddb_grpc_proto::red_db_server::{RedDb, RedDbServer};
use reddb_grpc_proto::*;
use reddb_wire::redwire::{self, Frame, MessageKind};
use reddb_wire::replication::CausalBookmark;
use reddb_wire::topology::{encode_topology, Endpoint, ReplicaInfo, Topology};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::{oneshot, RwLock};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{transport::Server, Request, Response, Status};

type Membership = Arc<RwLock<Topology>>;

fn wire_reply(frame: Frame, node: &str, topology: &Topology) -> Frame {
    let features =
        reddb_wire::query_with_params::FEATURE_PARAMS | reddb_wire::routing::FEATURE_TOPOLOGY;
    let (kind, payload) = match frame.kind {
        MessageKind::Hello => (
            MessageKind::HelloAck,
            redwire::build_hello_ack(1, "bearer", features, None),
        ),
        MessageKind::AuthResponse => (
            MessageKind::AuthOk,
            redwire::build_auth_ok_payload("b68-session", "reader", "read", features),
        ),
        MessageKind::Topology => (MessageKind::Result, encode_topology(topology)),
        MessageKind::Query | MessageKind::QueryWithParams => (
            MessageKind::Result,
            serde_json::to_vec(&serde_json::json!({
                "statement": "kv",
                "columns": ["node"],
                "records": [{ "node": node }],
                "affected": 0,
            }))
            .expect("query result JSON"),
        ),
        MessageKind::Bye => (MessageKind::Bye, Vec::new()),
        other => panic!("unexpected mock RedWire request {other:?}"),
    };
    redwire::build_reply_frame(frame.correlation_id, kind, payload).expect("mock frame")
}

async fn serve_wire<S>(
    mut stream: S,
    node: &str,
    topology: Membership,
    queries: Arc<AtomicU64>,
    drop_kv_put: bool,
) where
    S: AsyncRead + AsyncWrite + Unpin + Send,
{
    let mut preface = [0; 2];
    if stream.read_exact(&mut preface).await.is_err() {
        return;
    }
    while let Ok(frame) = redwire::read_frame_async(&mut stream).await {
        let bye = frame.kind == MessageKind::Bye;
        if matches!(
            frame.kind,
            MessageKind::Query | MessageKind::QueryWithParams
        ) {
            queries.fetch_add(1, Ordering::SeqCst);
            if drop_kv_put {
                let text = String::from_utf8_lossy(&frame.payload);
                if text.to_ascii_uppercase().contains("KV PUT") {
                    return;
                }
            }
        }
        let response = wire_reply(frame, node, &*topology.read().await);
        if redwire::write_frame_async(&mut stream, &response)
            .await
            .is_err()
            || bye
        {
            break;
        }
    }
}

async fn serve_http<S>(
    mut stream: S,
    node: &str,
    topology: Membership,
    queries: Arc<AtomicU64>,
    drop_kv_put: bool,
) where
    S: AsyncRead + AsyncWrite + Unpin + Send,
{
    let mut request = Vec::new();
    let mut byte = [0];
    while !request.ends_with(b"\r\n\r\n") {
        if stream.read_exact(&mut byte).await.is_err() {
            return;
        }
        request.push(byte[0]);
    }
    let headers = String::from_utf8(request).expect("HTTP headers");
    let length = headers
        .lines()
        .find_map(|line| {
            line.split_once(':')
                .filter(|(name, _)| name.eq_ignore_ascii_case("content-length"))
                .and_then(|(_, value)| value.trim().parse::<usize>().ok())
        })
        .unwrap_or(0);
    let mut body = vec![0; length];
    if stream.read_exact(&mut body).await.is_err() {
        return;
    }
    let value = if headers.starts_with("GET /v1/topology") {
        reddb_wire::routing::topology_json(&*topology.read().await)
    } else if headers.starts_with("GET /health") {
        serde_json::json!({"ok": true})
    } else {
        queries.fetch_add(1, Ordering::SeqCst);
        if drop_kv_put
            && String::from_utf8_lossy(&body)
                .to_ascii_uppercase()
                .contains("KV PUT")
        {
            return;
        }
        serde_json::json!({
            "statement": "kv",
            "columns": ["node"],
            "records": [{"node": node}]
        })
    };
    let body = value.to_string();
    let response = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    let _ = stream.write_all(response.as_bytes()).await;
}

async fn start_counted_node(
    protocol: &str,
    node: &'static str,
    topology: Membership,
    drop_kv_put: bool,
) -> (String, Arc<AtomicU64>, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("test listener");
    let address = format!(
        "{protocol}://{}",
        listener.local_addr().expect("listener address")
    );
    let protocol = protocol.to_string();
    let queries = Arc::new(AtomicU64::new(0));
    let counter = Arc::clone(&queries);
    let task = tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let protocol = protocol.clone();
            let topology = Arc::clone(&topology);
            let counter = Arc::clone(&counter);
            tokio::spawn(async move {
                match protocol.as_str() {
                    "http" => serve_http(stream, node, topology, counter, drop_kv_put).await,
                    _ => serve_wire(stream, node, topology, counter, drop_kv_put).await,
                }
            });
        }
    });
    (address, queries, task)
}

fn node_label(result: &reddb_client::QueryResult) -> String {
    match &result.rows[0][0].1 {
        ValueOut::String(s) => s.clone(),
        other => panic!("unexpected node column value: {other:?}"),
    }
}

#[tokio::test]
async fn b68_kv_get_and_list_route_to_replicas_with_smooth_rr_and_fail_closed_controls() {
    for protocol in ["red", "http"] {
        let topology = Arc::new(RwLock::new(Topology {
            epoch: 1,
            primary: Endpoint {
                addr: String::new(),
                region: "us-east".into(),
            },
            replicas: Vec::new(),
        }));
        let (primary, primary_q, primary_task) =
            start_counted_node(protocol, "primary", Arc::clone(&topology), false).await;
        let (r1, r1_q, r1_task) =
            start_counted_node(protocol, "r1", Arc::clone(&topology), false).await;
        let (r2, r2_q, r2_task) =
            start_counted_node(protocol, "r2", Arc::clone(&topology), false).await;
        let (r3_lagging, r3_q, r3_task) =
            start_counted_node(protocol, "r3", Arc::clone(&topology), false).await;
        let (r4_rebootstrap, r4_q, r4_task) =
            start_counted_node(protocol, "r4", Arc::clone(&topology), false).await;

        {
            let mut membership = topology.write().await;
            membership.primary.addr = primary.clone();
            membership.replicas.push(ReplicaInfo {
                addr: r1.clone(),
                region: "us-east".into(),
                healthy: true,
                lag_ms: 5,
                last_applied_lsn: 100,
                rebootstrapping: false,
            });
            membership.replicas.push(ReplicaInfo {
                addr: r2.clone(),
                region: "us-east".into(),
                healthy: true,
                lag_ms: 5,
                last_applied_lsn: 100,
                rebootstrapping: false,
            });
            membership.replicas.push(ReplicaInfo {
                addr: r3_lagging.clone(),
                region: "eu-west".into(),
                healthy: true,
                lag_ms: 500,
                last_applied_lsn: 80,
                rebootstrapping: false,
            });
            membership.replicas.push(ReplicaInfo {
                addr: r4_rebootstrap.clone(),
                region: "us-west".into(),
                healthy: true,
                lag_ms: 0,
                last_applied_lsn: 100,
                rebootstrapping: true,
            });
        }

        let mut uri = url::Url::parse(&primary).expect("test URI");
        uri.query_pairs_mut().append_pair("token", "test-token");
        let db = Reddb::connect(uri.as_str()).await.expect(protocol);

        // 1. Valid read-only KV GET & KV LIST with BoundedStaleness(50ms) route
        //    smoothly across eligible replicas r1 & r2 (skipping primary, lagging r3,
        //    and rebootstrapping r4).
        let bounded = QueryOptions::bounded_staleness(Duration::from_millis(50));
        let valid_kv_reads = [
            "KV GET bench_kv.k000001",
            "KV GET bench_kv.'user:42'",
            "KV GET bare_key",
            "KV GET \"bench_kv\".'k:99';",
            "KV LIST bench_kv PREFIX 'k_' LIMIT 25 OFFSET 0",
            "KV LIST bench_kv PREFIX 'k:' LIMIT 10 OFFSET 5 AS JSON",
            "KV LIST bench_kv FORMAT JSON",
        ];
        let mut seq = Vec::with_capacity(84);
        for round in 0..12 {
            for sql in valid_kv_reads {
                let res = db
                    .query_with_options(sql, bounded.clone())
                    .await
                    .unwrap_or_else(|e| panic!("{protocol} round {round} failed for {sql}: {e}"));
                let node = node_label(&res);
                assert!(
                    node == "r1" || node == "r2",
                    "{protocol}: expected eligible replica r1/r2 for `{sql}`, got {node}"
                );
                seq.push(node);
            }
        }
        assert_eq!(primary_q.load(Ordering::SeqCst), 0, "{protocol}");
        assert_eq!(r3_q.load(Ordering::SeqCst), 0, "{protocol}");
        assert_eq!(r4_q.load(Ordering::SeqCst), 0, "{protocol}");
        let c1 = r1_q.load(Ordering::SeqCst);
        let c2 = r2_q.load(Ordering::SeqCst);
        assert_eq!(c1 + c2, 84, "{protocol}");
        // The faster of the two gets more, at most ten times as much.
        assert!(
            c1 >= 6 && c2 >= 6,
            "{protocol}: B-61 smooth weighted RR must spread KV reads across r1 & r2 (r1={c1}, r2={c2})"
        );
        let mut last = String::new();
        let mut run = 0usize;
        let mut max_run = 0usize;
        for node in &seq {
            run = if *node == last { run + 1 } else { 1 };
            last = node.clone();
            max_run = max_run.max(run);
        }
        assert!(
            max_run <= 20,
            "{protocol}: smooth RR must avoid long burst runs (max_run={max_run}, r1={c1}, r2={c2})"
        );

        // 2. Eventual (`QueryOptions::local()`) also routes KV GET/LIST to replicas
        //    while skipping rebootstrapping r4.
        let before_primary = primary_q.load(Ordering::SeqCst);
        for sql in ["KV GET bench_kv.k1", "KV LIST bench_kv LIMIT 5"] {
            let res = db
                .query_with_options(sql, QueryOptions::local())
                .await
                .expect("eventual kv read");
            let node = node_label(&res);
            assert!(
                matches!(node.as_str(), "r1" | "r2" | "r3"),
                "{protocol}: eventual KV read must hit healthy non-rebootstrapping replica, got {node}"
            );
        }
        assert_eq!(primary_q.load(Ordering::SeqCst), before_primary);
        assert_eq!(r4_q.load(Ordering::SeqCst), 0);

        // 3. Default (`None` options) AND explicit `ReadConsistency::Strong` stay
        //    strictly on Primary.
        let r1_before = r1_q.load(Ordering::SeqCst);
        let r2_before = r2_q.load(Ordering::SeqCst);
        let r3_before = r3_q.load(Ordering::SeqCst);
        for sql in ["KV GET bench_kv.k1", "KV LIST bench_kv LIMIT 5"] {
            let default_res = db.query(sql).await.expect("default query");
            assert_eq!(
                node_label(&default_res),
                "primary",
                "{protocol} default `{sql}`"
            );
            let strong_res = db
                .query_with_options(sql, QueryOptions::strong())
                .await
                .expect("strong query");
            assert_eq!(
                node_label(&strong_res),
                "primary",
                "{protocol} strong `{sql}`"
            );
        }
        assert_eq!(r1_q.load(Ordering::SeqCst), r1_before);
        assert_eq!(r2_q.load(Ordering::SeqCst), r2_before);
        assert_eq!(r3_q.load(Ordering::SeqCst), r3_before);

        // 4. All mutations, WATCH, VAULT, CONFIG, reserved red.*, and adversarial
        //    KV strings fail closed to Primary even under `QueryOptions::local()`.
        let must_stay_primary = [
            "KV PUT bench_kv.k1 = 'v1'",
            "KV SET bench_kv.k1 = 'v1'",
            "KV DEL bench_kv.k1",
            "KV DELETE bench_kv.k1",
            "KV INCR bench_kv.counter BY 1",
            "KV DECR bench_kv.counter BY 1",
            "KV CAS bench_kv.k1 EXPECT 'a' SET 'b'",
            "KV TTL bench_kv.k1",
            "KV MGET bench_kv.k1 bench_kv.k2",
            "KV EXISTS bench_kv.k1",
            "KV COUNT bench_kv",
            "KV WATCH bench_kv.k1",
            "WATCH bench_kv.k1",
            "VAULT GET secrets.api_key",
            "VAULT LIST secrets PREFIX api LIMIT 10",
            "CONFIG GET app.flag",
            "KV GET red.config.ai",
            "KV LIST red.config",
            "KV GET bench_kv.k1 TOUCH",
            "KV GET bench_kv.k1 EXPIRE 60",
            "KV GET bench_kv k1",
            "KV GET bench_kv.$1",
            "/* comment */ KV GET bench_kv.k1",
            "KV GET bench_kv.k1 -- comment",
            "KV LIST bench_kv LIMIT -1",
            "KV LIST bench_kv EXTRA",
            "SEARCH VECTOR docs [0.1, 0.2] LIMIT 5",
            "MATCH (n:User) RETURN n",
        ];
        for sql in must_stay_primary {
            let res = db
                .query_with_options(sql, QueryOptions::local())
                .await
                .unwrap_or_else(|e| panic!("{protocol} fail-closed `{sql}` error: {e}"));
            assert_eq!(
                node_label(&res),
                "primary",
                "{protocol}: `{sql}` must fail closed to primary even under Eventual"
            );
        }
        assert_eq!(r1_q.load(Ordering::SeqCst), r1_before);
        assert_eq!(r2_q.load(Ordering::SeqCst), r2_before);
        assert_eq!(r3_q.load(Ordering::SeqCst), r3_before);

        // 5. Explicit transaction pins KV GET/LIST to Primary even under Eventual.
        db.query("BEGIN").await.expect("begin");
        for sql in ["KV GET bench_kv.k1", "KV LIST bench_kv LIMIT 5"] {
            let res = db
                .query_with_options(sql, QueryOptions::local())
                .await
                .expect("in-txn kv read");
            assert_eq!(node_label(&res), "primary", "{protocol} in-txn `{sql}`");
        }
        db.query("ROLLBACK").await.expect("rollback");
        assert_eq!(r1_q.load(Ordering::SeqCst), r1_before);
        assert_eq!(r2_q.load(Ordering::SeqCst), r2_before);
        assert_eq!(r3_q.load(Ordering::SeqCst), r3_before);

        // 6. Non-gRPC transports reject Causal KV reads fail-closed (B-60).
        for sql in ["KV GET bench_kv.k1", "KV LIST bench_kv LIMIT 5"] {
            let err = db
                .query_with_options(
                    sql,
                    QueryOptions::causal(
                        CausalBookmark::new(1, 100),
                        CausalReadOptions::with_deadline(Duration::from_millis(200)),
                    ),
                )
                .await
                .expect_err("non-grpc causal must fail closed");
            assert_eq!(
                err.code,
                ErrorCode::ConsistencyUnsupported,
                "{protocol} `{sql}`"
            );
        }

        // 7. `?route=primary` forces KV GET/LIST onto Primary even under Eventual.
        let mut force_uri = url::Url::parse(&primary).expect("force URI");
        force_uri
            .query_pairs_mut()
            .append_pair("token", "test-token");
        force_uri.query_pairs_mut().append_pair("route", "primary");
        let pinned = Reddb::connect(force_uri.as_str())
            .await
            .expect("connect force primary");
        for sql in ["KV GET bench_kv.k1", "KV LIST bench_kv LIMIT 5"] {
            let res = pinned
                .query_with_options(sql, QueryOptions::local())
                .await
                .expect("force-primary kv read");
            assert_eq!(
                node_label(&res),
                "primary",
                "{protocol} route=primary `{sql}`"
            );
        }
        assert_eq!(r1_q.load(Ordering::SeqCst), r1_before);
        assert_eq!(r2_q.load(Ordering::SeqCst), r2_before);
        assert_eq!(r3_q.load(Ordering::SeqCst), r3_before);

        // 8. Multi-statement SQL containing KV GET never routes to replicas.
        let multi = db
            .query_with_options(
                "KV GET bench_kv.k1; DROP TABLE users",
                QueryOptions::local(),
            )
            .await
            .expect("multi-statement stays on primary");
        assert_eq!(node_label(&multi), "primary", "{protocol} multi-statement");
        assert_eq!(r1_q.load(Ordering::SeqCst), r1_before);
        assert_eq!(r2_q.load(Ordering::SeqCst), r2_before);
        assert_eq!(r3_q.load(Ordering::SeqCst), r3_before);

        pinned.close().await.expect("close pinned");
        db.close().await.expect("close db");

        // 9. Zero write retries: dropping connection on `KV PUT` fails after 1 attempt.
        let drop_topo = Arc::new(RwLock::new(Topology {
            epoch: 1,
            primary: Endpoint {
                addr: String::new(),
                region: "us-east".into(),
            },
            replicas: Vec::new(),
        }));
        let (drop_primary, drop_primary_q, drop_primary_task) =
            start_counted_node(protocol, "primary", Arc::clone(&drop_topo), true).await;
        let (drop_replica, drop_replica_q, drop_replica_task) =
            start_counted_node(protocol, "replica", Arc::clone(&drop_topo), false).await;
        {
            let mut m = drop_topo.write().await;
            m.primary.addr = drop_primary.clone();
            m.replicas.push(ReplicaInfo {
                addr: drop_replica,
                region: "us-east".into(),
                healthy: true,
                lag_ms: 0,
                last_applied_lsn: 100,
                rebootstrapping: false,
            });
        }
        let mut drop_uri = url::Url::parse(&drop_primary).expect("drop URI");
        drop_uri
            .query_pairs_mut()
            .append_pair("token", "test-token");
        let drop_db = Reddb::connect(drop_uri.as_str())
            .await
            .expect("connect drop");
        let err = drop_db
            .query_with_options("KV PUT bench_kv.k1 = 'v1'", QueryOptions::local())
            .await
            .expect_err("dropped KV PUT must return error without retry");
        assert!(
            matches!(err.code, ErrorCode::Network | ErrorCode::IoError),
            "{protocol}: expected Network/IoError, got {err:?}"
        );
        assert_eq!(
            drop_primary_q.load(Ordering::SeqCst),
            1,
            "{protocol}: KV PUT must never be retried"
        );
        assert_eq!(drop_replica_q.load(Ordering::SeqCst), 0, "{protocol}");
        drop_db.close().await.expect("close drop_db");

        drop_primary_task.abort();
        drop_replica_task.abort();
        primary_task.abort();
        r1_task.abort();
        r2_task.abort();
        r3_task.abort();
        r4_task.abort();
    }
}

struct GrpcNodeState {
    label: &'static str,
    is_primary: bool,
    term: AtomicU64,
    applied_lsn: AtomicU64,
    rebootstrapping: AtomicBool,
    plain_queries: AtomicU64,
    causal_queries: AtomicU64,
    last_sql: Mutex<Option<String>>,
    last_bookmark: Mutex<Option<String>>,
    topology_bytes: Mutex<Vec<u8>>,
}

impl GrpcNodeState {
    fn new(label: &'static str, is_primary: bool, term: u64, applied_lsn: u64) -> Arc<Self> {
        Arc::new(Self {
            label,
            is_primary,
            term: AtomicU64::new(term),
            applied_lsn: AtomicU64::new(applied_lsn),
            rebootstrapping: AtomicBool::new(false),
            plain_queries: AtomicU64::new(0),
            causal_queries: AtomicU64::new(0),
            last_sql: Mutex::new(None),
            last_bookmark: Mutex::new(None),
            topology_bytes: Mutex::new(Vec::new()),
        })
    }

    fn set_topology(&self, topo: &Topology) {
        *self.topology_bytes.lock().unwrap() = encode_topology(topo);
    }
}

struct B68GrpcMock {
    state: Arc<GrpcNodeState>,
}

macro_rules! stub_grpc {
    ($name:ident, $req:ty, $resp:ty) => {
        fn $name<'life0, 'async_trait>(
            &'life0 self,
            _request: Request<$req>,
        ) -> ::core::pin::Pin<
            Box<
                dyn ::core::future::Future<Output = Result<Response<$resp>, Status>>
                    + ::core::marker::Send
                    + 'async_trait,
            >,
        >
        where
            'life0: 'async_trait,
            Self: 'async_trait,
        {
            Box::pin(async move { Ok(Response::new(<$resp>::default())) })
        }
    };
}

#[tonic::async_trait]
impl RedDb for B68GrpcMock {
    type KvWatchStream = ::core::pin::Pin<
        Box<dyn tokio_stream::Stream<Item = Result<KvWatchEvent, Status>> + Send + 'static>,
    >;
    type AskStreamStream = ::core::pin::Pin<
        Box<dyn tokio_stream::Stream<Item = Result<AskStreamEvent, Status>> + Send + 'static>,
    >;
    type StreamWalRecordsStream = ::core::pin::Pin<
        Box<dyn tokio_stream::Stream<Item = Result<WalStreamChunk, Status>> + Send + 'static>,
    >;
    type StreamWalBidiStream = ::core::pin::Pin<
        Box<dyn tokio_stream::Stream<Item = Result<WalStreamChunk, Status>> + Send + 'static>,
    >;

    async fn kv_watch(
        &self,
        _request: Request<KvWatchRequest>,
    ) -> Result<Response<Self::KvWatchStream>, Status> {
        Ok(Response::new(Box::pin(tokio_stream::iter(
            std::iter::empty::<Result<KvWatchEvent, Status>>(),
        ))))
    }

    async fn ask_stream(
        &self,
        _request: Request<AskRequest>,
    ) -> Result<Response<Self::AskStreamStream>, Status> {
        Ok(Response::new(Box::pin(tokio_stream::iter(
            std::iter::empty::<Result<AskStreamEvent, Status>>(),
        ))))
    }

    async fn stream_wal_records(
        &self,
        _request: Request<WalStreamRequest>,
    ) -> Result<Response<Self::StreamWalRecordsStream>, Status> {
        Err(Status::unimplemented("mock"))
    }

    async fn stream_wal_bidi(
        &self,
        _request: Request<tonic::Streaming<WalStreamBidiRequest>>,
    ) -> Result<Response<Self::StreamWalBidiStream>, Status> {
        Err(Status::unimplemented("mock"))
    }

    async fn query(&self, request: Request<QueryRequest>) -> Result<Response<QueryReply>, Status> {
        let req = request.into_inner();
        self.state.plain_queries.fetch_add(1, Ordering::SeqCst);
        *self.state.last_sql.lock().unwrap() = Some(req.query);
        Ok(Response::new(QueryReply {
            ok: true,
            mode: "kv".into(),
            statement: "kv".into(),
            engine: "mock".into(),
            columns: vec!["node".into()],
            record_count: 1,
            result_json: serde_json::json!({
                "statement": "kv",
                "affected": 0,
                "columns": ["node"],
                "rows": [{ "node": self.state.label }]
            })
            .to_string(),
            affected_rows: 0,
        }))
    }

    async fn query_causal(
        &self,
        request: Request<CausalQueryRequest>,
    ) -> Result<Response<CausalQueryReply>, Status> {
        self.state.causal_queries.fetch_add(1, Ordering::SeqCst);
        let req = request.into_inner();
        let query = req
            .query
            .ok_or_else(|| Status::invalid_argument("missing query"))?;
        let bookmark = CausalBookmark::decode(&req.bookmark)
            .map_err(|e| Status::invalid_argument(e.to_string()))?;
        *self.state.last_sql.lock().unwrap() = Some(query.query);
        *self.state.last_bookmark.lock().unwrap() = Some(req.bookmark.clone());

        if self.state.rebootstrapping.load(Ordering::SeqCst) {
            return Err(Status::internal("node is re-bootstrapping"));
        }
        let current_term = self.state.term.load(Ordering::SeqCst);
        let applied = self.state.applied_lsn.load(Ordering::SeqCst);
        if current_term > bookmark.term()
            || (self.state.is_primary && current_term != bookmark.term())
        {
            return Err(Status::failed_precondition(format!(
                "term mismatch: target term {}, applied term {}",
                bookmark.term(),
                current_term
            )));
        }
        if current_term != bookmark.term() || applied < bookmark.commit_lsn() {
            return Err(Status::deadline_exceeded(format!(
                "causal replay timed out: target lsn {}, applied lsn {}",
                bookmark.commit_lsn(),
                applied
            )));
        }

        Ok(Response::new(CausalQueryReply {
            query: Some(QueryReply {
                ok: true,
                mode: "kv".into(),
                statement: "kv".into(),
                engine: "mock".into(),
                columns: vec!["node".into()],
                record_count: 1,
                result_json: serde_json::json!({
                    "statement": "kv",
                    "affected": 0,
                    "columns": ["node"],
                    "rows": [{ "node": self.state.label }]
                })
                .to_string(),
                affected_rows: 0,
            }),
            bookmark_wait_us: 0,
            execution_us: 1,
        }))
    }

    async fn batch_insert(
        &self,
        _request: Request<tonic::Streaming<BatchInsertChunk>>,
    ) -> Result<Response<BatchInsertReply>, Status> {
        Ok(Response::new(BatchInsertReply { ok: true, count: 0 }))
    }

    async fn topology(
        &self,
        _request: Request<TopologyRequest>,
    ) -> Result<Response<TopologyReply>, Status> {
        let bytes = self.state.topology_bytes.lock().unwrap().clone();
        if bytes.is_empty() {
            return Err(Status::failed_precondition("topology not configured"));
        }
        Ok(Response::new(TopologyReply {
            topology_bytes: bytes,
        }))
    }

    stub_grpc!(create_row, JsonCreateRequest, EntityReply);
    stub_grpc!(create_row_typed, TypedCreateRowRequest, EntityReply);
    stub_grpc!(bulk_create_rows, JsonBulkCreateRequest, BulkEntityReply);
    stub_grpc!(health, Empty, HealthReply);
    stub_grpc!(submit_ask_side_effects, JsonPayloadRequest, PayloadReply);
    stub_grpc!(ready, Empty, HealthReply);
    stub_grpc!(stats, Empty, StatsReply);
    stub_grpc!(collections, Empty, CollectionsReply);
    stub_grpc!(catalog_readiness, Empty, PayloadReply);
    stub_grpc!(deployment_profiles, DeploymentProfileRequest, PayloadReply);
    stub_grpc!(collection_readiness, Empty, PayloadReply);
    stub_grpc!(collection_attention, Empty, PayloadReply);
    stub_grpc!(catalog_attention_summary, Empty, PayloadReply);
    stub_grpc!(catalog_consistency, Empty, PayloadReply);
    stub_grpc!(serverless_attach, JsonPayloadRequest, PayloadReply);
    stub_grpc!(serverless_warmup, JsonPayloadRequest, PayloadReply);
    stub_grpc!(serverless_reclaim, JsonPayloadRequest, PayloadReply);
    stub_grpc!(declared_indexes, CollectionRequest, PayloadReply);
    stub_grpc!(operational_indexes, CollectionRequest, PayloadReply);
    stub_grpc!(index_statuses, Empty, PayloadReply);
    stub_grpc!(index_attention, Empty, PayloadReply);
    stub_grpc!(declared_graph_projections, Empty, PayloadReply);
    stub_grpc!(operational_graph_projections, Empty, PayloadReply);
    stub_grpc!(graph_projection_statuses, Empty, PayloadReply);
    stub_grpc!(graph_projection_attention, Empty, PayloadReply);
    stub_grpc!(declared_analytics_jobs, Empty, PayloadReply);
    stub_grpc!(operational_analytics_jobs, Empty, PayloadReply);
    stub_grpc!(analytics_job_statuses, Empty, PayloadReply);
    stub_grpc!(analytics_job_attention, Empty, PayloadReply);
    stub_grpc!(physical_metadata, Empty, PayloadReply);
    stub_grpc!(native_header, Empty, PayloadReply);
    stub_grpc!(native_collection_roots, Empty, PayloadReply);
    stub_grpc!(native_manifest_summary, Empty, PayloadReply);
    stub_grpc!(native_registry_summary, Empty, PayloadReply);
    stub_grpc!(native_recovery_summary, Empty, PayloadReply);
    stub_grpc!(native_catalog_summary, Empty, PayloadReply);
    stub_grpc!(native_metadata_state_summary, Empty, PayloadReply);
    stub_grpc!(physical_authority, Empty, PayloadReply);
    stub_grpc!(native_physical_state, Empty, PayloadReply);
    stub_grpc!(native_vector_artifacts, Empty, PayloadReply);
    stub_grpc!(inspect_native_vector_artifacts, Empty, PayloadReply);
    stub_grpc!(
        inspect_native_vector_artifact,
        CollectionRequest,
        PayloadReply
    );
    stub_grpc!(native_header_repair_policy, Empty, PayloadReply);
    stub_grpc!(repair_native_header, Empty, OperationReply);
    stub_grpc!(warmup_native_vector_artifacts, Empty, PayloadReply);
    stub_grpc!(
        warmup_native_vector_artifact,
        CollectionRequest,
        PayloadReply
    );
    stub_grpc!(repair_native_physical_state, Empty, OperationReply);
    stub_grpc!(rebuild_physical_metadata, Empty, OperationReply);
    stub_grpc!(manifest, ManifestRequest, PayloadReply);
    stub_grpc!(roots, Empty, PayloadReply);
    stub_grpc!(snapshots, Empty, PayloadReply);
    stub_grpc!(exports, Empty, PayloadReply);
    stub_grpc!(indexes, CollectionRequest, PayloadReply);
    stub_grpc!(set_index_enabled, IndexToggleRequest, PayloadReply);
    stub_grpc!(mark_index_building, IndexNameRequest, PayloadReply);
    stub_grpc!(mark_index_ready, IndexNameRequest, PayloadReply);
    stub_grpc!(fail_index, IndexNameRequest, PayloadReply);
    stub_grpc!(mark_index_stale, IndexNameRequest, PayloadReply);
    stub_grpc!(warmup_index, IndexNameRequest, PayloadReply);
    stub_grpc!(rebuild_indexes, CollectionRequest, PayloadReply);
    stub_grpc!(graph_projections, Empty, PayloadReply);
    stub_grpc!(
        save_graph_projection,
        GraphProjectionUpsertRequest,
        PayloadReply
    );
    stub_grpc!(save_analytics_job, JsonPayloadRequest, PayloadReply);
    stub_grpc!(queue_analytics_job, JsonPayloadRequest, PayloadReply);
    stub_grpc!(start_analytics_job, JsonPayloadRequest, PayloadReply);
    stub_grpc!(complete_analytics_job, JsonPayloadRequest, PayloadReply);
    stub_grpc!(mark_analytics_job_stale, JsonPayloadRequest, PayloadReply);
    stub_grpc!(fail_analytics_job, JsonPayloadRequest, PayloadReply);
    stub_grpc!(materialize_graph_projection, IndexNameRequest, PayloadReply);
    stub_grpc!(
        mark_graph_projection_materializing,
        IndexNameRequest,
        PayloadReply
    );
    stub_grpc!(mark_graph_projection_stale, IndexNameRequest, PayloadReply);
    stub_grpc!(fail_graph_projection, IndexNameRequest, PayloadReply);
    stub_grpc!(analytics_jobs, Empty, PayloadReply);
    stub_grpc!(scan, ScanRequest, ScanReply);
    stub_grpc!(explain_query, QueryRequest, PayloadReply);
    stub_grpc!(batch_query, BatchQueryRequest, BatchQueryReply);
    stub_grpc!(prepare_query, PrepareQueryRequest, PrepareQueryReply);
    stub_grpc!(execute_prepared, ExecutePreparedRequest, QueryReply);
    stub_grpc!(search, JsonPayloadRequest, PayloadReply);
    stub_grpc!(text_search, JsonPayloadRequest, PayloadReply);
    stub_grpc!(multimodal_search, JsonPayloadRequest, PayloadReply);
    stub_grpc!(hybrid_search, JsonPayloadRequest, PayloadReply);
    stub_grpc!(context_search, JsonPayloadRequest, PayloadReply);
    stub_grpc!(similar, JsonCreateRequest, PayloadReply);
    stub_grpc!(ivf_search, JsonCreateRequest, PayloadReply);
    stub_grpc!(graph_neighborhood, JsonPayloadRequest, PayloadReply);
    stub_grpc!(graph_traverse, JsonPayloadRequest, PayloadReply);
    stub_grpc!(graph_shortest_path, JsonPayloadRequest, PayloadReply);
    stub_grpc!(graph_components, JsonPayloadRequest, PayloadReply);
    stub_grpc!(graph_centrality, JsonPayloadRequest, PayloadReply);
    stub_grpc!(graph_community, JsonPayloadRequest, PayloadReply);
    stub_grpc!(graph_clustering, JsonPayloadRequest, PayloadReply);
    stub_grpc!(
        graph_personalized_pagerank,
        JsonPayloadRequest,
        PayloadReply
    );
    stub_grpc!(graph_hits, JsonPayloadRequest, PayloadReply);
    stub_grpc!(graph_cycles, JsonPayloadRequest, PayloadReply);
    stub_grpc!(graph_topological_sort, JsonPayloadRequest, PayloadReply);
    stub_grpc!(create_node, JsonCreateRequest, EntityReply);
    stub_grpc!(create_edge, JsonCreateRequest, EntityReply);
    stub_grpc!(create_vector, JsonCreateRequest, EntityReply);
    stub_grpc!(create_document, JsonCreateRequest, EntityReply);
    stub_grpc!(create_kv, JsonCreateRequest, EntityReply);
    stub_grpc!(bulk_insert_binary, BinaryBulkInsertRequest, BulkInsertReply);
    stub_grpc!(bulk_create_nodes, JsonBulkCreateRequest, BulkEntityReply);
    stub_grpc!(bulk_create_edges, JsonBulkCreateRequest, BulkEntityReply);
    stub_grpc!(bulk_create_vectors, JsonBulkCreateRequest, BulkEntityReply);
    stub_grpc!(
        bulk_create_documents,
        JsonBulkCreateRequest,
        BulkEntityReply
    );
    stub_grpc!(ask, AskRequest, AskReply);
    stub_grpc!(embeddings, JsonPayloadRequest, PayloadReply);
    stub_grpc!(ai_prompt, JsonPayloadRequest, PayloadReply);
    stub_grpc!(ai_credentials, JsonPayloadRequest, PayloadReply);
    stub_grpc!(patch_entity, UpdateEntityRequest, EntityReply);
    stub_grpc!(create_snapshot, Empty, PayloadReply);
    stub_grpc!(create_export, ExportRequest, PayloadReply);
    stub_grpc!(apply_retention, Empty, OperationReply);
    stub_grpc!(delete_entity, DeleteEntityRequest, OperationReply);
    stub_grpc!(checkpoint, Empty, OperationReply);
    stub_grpc!(replication_status, Empty, PayloadReply);
    stub_grpc!(exchange_replica_volumes, ReplicaVolume, ReplicaVolumes);
    stub_grpc!(pull_wal_records, JsonPayloadRequest, PayloadReply);
    stub_grpc!(replication_snapshot, Empty, PayloadReply);
    stub_grpc!(ack_replica_lsn, JsonPayloadRequest, PayloadReply);
    stub_grpc!(create_collection, JsonPayloadRequest, PayloadReply);
    stub_grpc!(drop_collection, JsonPayloadRequest, OperationReply);
    stub_grpc!(describe_collection, CollectionRequest, PayloadReply);
    stub_grpc!(auth_bootstrap, JsonPayloadRequest, PayloadReply);
    stub_grpc!(auth_login, JsonPayloadRequest, PayloadReply);
    stub_grpc!(auth_create_user, JsonPayloadRequest, PayloadReply);
    stub_grpc!(auth_delete_user, JsonPayloadRequest, PayloadReply);
    stub_grpc!(auth_list_users, Empty, PayloadReply);
    stub_grpc!(auth_create_api_key, JsonPayloadRequest, PayloadReply);
    stub_grpc!(auth_revoke_api_key, JsonPayloadRequest, PayloadReply);
    stub_grpc!(auth_change_password, JsonPayloadRequest, PayloadReply);
    stub_grpc!(auth_who_am_i, Empty, PayloadReply);
}

async fn spawn_grpc_mock(
    state: Arc<GrpcNodeState>,
) -> (SocketAddr, oneshot::Sender<()>, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind grpc listener");
    let addr = listener.local_addr().expect("grpc local addr");
    let incoming = TcpListenerStream::new(listener);
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let handle = tokio::spawn(async move {
        let _ = Server::builder()
            .add_service(RedDbServer::new(B68GrpcMock { state }))
            .serve_with_incoming_shutdown(incoming, async move {
                let _ = shutdown_rx.await;
            })
            .await;
    });
    tokio::time::sleep(Duration::from_millis(15)).await;
    (addr, shutdown_tx, handle)
}

#[tokio::test]
async fn b68_kv_get_and_list_causal_enforces_b60_term_and_lsn_fail_closed() {
    let primary = GrpcNodeState::new("primary", true, 3, 150);
    let r1 = GrpcNodeState::new("r1", false, 3, 120);
    let r2_lagging = GrpcNodeState::new("r2", false, 3, 50);

    let (p_addr, p_stop, p_handle) = spawn_grpc_mock(Arc::clone(&primary)).await;
    let (r1_addr, r1_stop, r1_handle) = spawn_grpc_mock(Arc::clone(&r1)).await;
    let (r2_addr, r2_stop, r2_handle) = spawn_grpc_mock(Arc::clone(&r2_lagging)).await;

    let topo = Topology {
        epoch: 3,
        primary: Endpoint {
            addr: format!("grpc://{p_addr}"),
            region: "us-east".into(),
        },
        replicas: vec![
            ReplicaInfo {
                addr: format!("grpc://{r1_addr}"),
                region: "us-east".into(),
                healthy: true,
                lag_ms: 2,
                last_applied_lsn: 120,
                rebootstrapping: false,
            },
            ReplicaInfo {
                addr: format!("grpc://{r2_addr}"),
                region: "us-east".into(),
                healthy: true,
                lag_ms: 40,
                last_applied_lsn: 50,
                rebootstrapping: false,
            },
        ],
    };
    primary.set_topology(&topo);
    r1.set_topology(&topo);
    r2_lagging.set_topology(&topo);

    let db = Reddb::connect(&format!("grpc://{p_addr}"))
        .await
        .expect("connect grpc");

    // 1. Causal KV GET & KV LIST with satisfied bookmark (term=3, lsn=100) route
    //    to caught-up replica r1 via QueryCausal RPC (never plain Query).
    let bookmark = CausalBookmark::new(3, 100);
    let causal_opts = QueryOptions::causal(
        bookmark,
        CausalReadOptions::with_deadline(Duration::from_millis(200))
            .with_fallback(CausalFallback::FailClosed),
    );
    for sql in [
        "KV GET bench_kv.k000001",
        "KV LIST bench_kv PREFIX 'k' LIMIT 10",
    ] {
        let res = db
            .query_with_options(sql, causal_opts.clone())
            .await
            .unwrap_or_else(|e| panic!("causal `{sql}` failed: {e}"));
        assert_eq!(node_label(&res), "r1", "expected caught-up r1 for `{sql}`");
        assert_eq!(
            r1.last_bookmark.lock().unwrap().as_deref(),
            Some(bookmark.encode().as_str())
        );
    }
    assert_eq!(r1.causal_queries.load(Ordering::SeqCst), 2);
    assert_eq!(r1.plain_queries.load(Ordering::SeqCst), 0);
    assert_eq!(primary.causal_queries.load(Ordering::SeqCst), 0);
    assert_eq!(r2_lagging.causal_queries.load(Ordering::SeqCst), 0);

    // 2. Fail-closed B-60: stale bookmark term (term=2 vs node term=3) MUST error
    //    even though applied_lsn (120) > bookmark_lsn (100).
    let stale_term_opts = QueryOptions::causal(
        CausalBookmark::new(2, 100),
        CausalReadOptions::with_deadline(Duration::from_millis(100))
            .with_fallback(CausalFallback::FailClosed),
    );
    let err = db
        .query_with_options("KV GET bench_kv.k000001", stale_term_opts)
        .await
        .expect_err("stale term causal KV GET must fail closed");
    assert!(
        err.message.contains("term mismatch"),
        "expected term mismatch error, got {err:?}"
    );

    // 3. Fail-closed B-60: unreached LSN (lsn=200 > primary/replica LSN) MUST error
    //    without silently serving stale data.
    let future_lsn_opts = QueryOptions::causal(
        CausalBookmark::new(3, 200),
        CausalReadOptions::with_deadline(Duration::from_millis(100))
            .with_fallback(CausalFallback::FailClosed),
    );
    let err = db
        .query_with_options("KV LIST bench_kv LIMIT 10", future_lsn_opts)
        .await
        .expect_err("future LSN causal KV LIST must fail closed");
    assert!(
        err.message.contains("timed out") || err.message.contains("target lsn"),
        "expected causal deadline error, got {err:?}"
    );

    // 4. Adversarial/mutation KV commands still route to Primary even with Causal options.
    let primary_before = primary.causal_queries.load(Ordering::SeqCst);
    let res = db
        .query_with_options("KV PUT bench_kv.k1 = 'v1'", causal_opts)
        .await
        .expect("KV PUT stays on primary");
    assert_eq!(node_label(&res), "primary");
    assert_eq!(
        primary.causal_queries.load(Ordering::SeqCst),
        primary_before + 1
    );

    db.close().await.expect("close grpc db");
    let _ = p_stop.send(());
    let _ = r1_stop.send(());
    let _ = r2_stop.send(());
    let _ = p_handle.await;
    let _ = r1_handle.await;
    let _ = r2_handle.await;
}
