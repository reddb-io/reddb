#![cfg(feature = "grpc")]

use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use reddb_client::grpc::GrpcClient;
use reddb_client::topology::ClusterMembership;
use reddb_client::{
    CausalFallback, CausalReadOptions, ErrorCode, QueryOptions, Reddb, Value, ValueOut,
};
use reddb_grpc_proto::query_value::Kind;
use reddb_grpc_proto::red_db_server::{RedDb, RedDbServer};
use reddb_grpc_proto::*;
use reddb_wire::replication::CausalBookmark;
use reddb_wire::topology::{encode_topology, Endpoint, ReplicaInfo, Topology};
use tokio::sync::oneshot;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{transport::Server, Request, Response, Status};

#[derive(Debug, Default)]
struct ObservedCausalCall {
    bookmark: String,
    wait_timeout_ms: u64,
    int_param: Option<i64>,
    text_param: Option<String>,
}

struct NodeState {
    label: &'static str,
    is_primary: bool,
    term: AtomicU64,
    applied_lsn: AtomicU64,
    rebootstrapping: AtomicBool,
    unavailable: AtomicBool,
    plain_queries: AtomicU64,
    causal_queries: AtomicU64,
    topology_bytes: Mutex<Vec<u8>>,
    last_causal: Mutex<Option<ObservedCausalCall>>,
}

impl NodeState {
    fn new(label: &'static str, is_primary: bool, term: u64, applied_lsn: u64) -> Arc<Self> {
        Arc::new(Self {
            label,
            is_primary,
            term: AtomicU64::new(term),
            applied_lsn: AtomicU64::new(applied_lsn),
            rebootstrapping: AtomicBool::new(false),
            unavailable: AtomicBool::new(false),
            plain_queries: AtomicU64::new(0),
            causal_queries: AtomicU64::new(0),
            topology_bytes: Mutex::new(Vec::new()),
            last_causal: Mutex::new(None),
        })
    }

    fn set_topology(&self, topo: &Topology) {
        *self.topology_bytes.lock().expect("topology lock") = encode_topology(topo);
    }
}

struct CausalMockServer {
    state: Arc<NodeState>,
}

macro_rules! stub_rpc {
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
impl RedDb for CausalMockServer {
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
        Err(Status::unimplemented("mock does not stream WAL"))
    }

    async fn stream_wal_bidi(
        &self,
        _request: Request<tonic::Streaming<WalStreamBidiRequest>>,
    ) -> Result<Response<Self::StreamWalBidiStream>, Status> {
        Err(Status::unimplemented("mock does not stream bidi WAL"))
    }

    async fn query(&self, _request: Request<QueryRequest>) -> Result<Response<QueryReply>, Status> {
        self.state.plain_queries.fetch_add(1, Ordering::SeqCst);
        Ok(Response::new(QueryReply {
            ok: true,
            mode: "select".into(),
            statement: "select".into(),
            engine: "mock".into(),
            columns: vec!["node".into()],
            record_count: 1,
            result_json: serde_json::json!({
                "statement": "select",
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
        if self.state.unavailable.load(Ordering::SeqCst) {
            return Err(Status::unavailable("mock node unavailable"));
        }
        let req = request.into_inner();
        let query = req
            .query
            .ok_or_else(|| Status::invalid_argument("missing query"))?;
        let bookmark = CausalBookmark::decode(&req.bookmark)
            .map_err(|e| Status::invalid_argument(e.to_string()))?;

        let int_param = query.params.first().and_then(|v| match &v.kind {
            Some(Kind::IntValue(i)) => Some(*i),
            _ => None,
        });
        let text_param = query.params.get(1).and_then(|v| match &v.kind {
            Some(Kind::TextValue(s)) => Some(s.clone()),
            _ => None,
        });
        *self
            .state
            .last_causal
            .lock()
            .expect("causal observation lock") = Some(ObservedCausalCall {
            bookmark: req.bookmark.clone(),
            wait_timeout_ms: req.wait_timeout_ms,
            int_param,
            text_param: text_param.clone(),
        });

        if self.state.rebootstrapping.load(Ordering::SeqCst) {
            return Err(Status::internal(
                "node is re-bootstrapping; causal read must route to a caught-up peer",
            ));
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

        let row = serde_json::json!({
            "node": self.state.label,
            "bookmark": req.bookmark,
            "p1": int_param,
            "p2": text_param,
        });
        Ok(Response::new(CausalQueryReply {
            query: Some(QueryReply {
                ok: true,
                mode: "select".into(),
                statement: "select".into(),
                engine: "mock".into(),
                columns: vec!["node".into(), "bookmark".into(), "p1".into(), "p2".into()],
                record_count: 1,
                result_json: serde_json::json!({
                    "statement": "select",
                    "affected": 0,
                    "columns": ["node", "bookmark", "p1", "p2"],
                    "rows": [row]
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
        let bytes = self
            .state
            .topology_bytes
            .lock()
            .expect("topology lock")
            .clone();
        if bytes.is_empty() {
            return Err(Status::failed_precondition("topology not configured"));
        }
        Ok(Response::new(TopologyReply {
            topology_bytes: bytes,
        }))
    }

    stub_rpc!(create_row, JsonCreateRequest, EntityReply);
    stub_rpc!(create_row_typed, TypedCreateRowRequest, EntityReply);
    stub_rpc!(bulk_create_rows, JsonBulkCreateRequest, BulkEntityReply);
    stub_rpc!(health, Empty, HealthReply);
    stub_rpc!(submit_ask_side_effects, JsonPayloadRequest, PayloadReply);
    stub_rpc!(ready, Empty, HealthReply);
    stub_rpc!(stats, Empty, StatsReply);
    stub_rpc!(collections, Empty, CollectionsReply);
    stub_rpc!(catalog_readiness, Empty, PayloadReply);
    stub_rpc!(deployment_profiles, DeploymentProfileRequest, PayloadReply);
    stub_rpc!(collection_readiness, Empty, PayloadReply);
    stub_rpc!(collection_attention, Empty, PayloadReply);
    stub_rpc!(catalog_attention_summary, Empty, PayloadReply);
    stub_rpc!(catalog_consistency, Empty, PayloadReply);
    stub_rpc!(serverless_attach, JsonPayloadRequest, PayloadReply);
    stub_rpc!(serverless_warmup, JsonPayloadRequest, PayloadReply);
    stub_rpc!(serverless_reclaim, JsonPayloadRequest, PayloadReply);
    stub_rpc!(declared_indexes, CollectionRequest, PayloadReply);
    stub_rpc!(operational_indexes, CollectionRequest, PayloadReply);
    stub_rpc!(index_statuses, Empty, PayloadReply);
    stub_rpc!(index_attention, Empty, PayloadReply);
    stub_rpc!(declared_graph_projections, Empty, PayloadReply);
    stub_rpc!(operational_graph_projections, Empty, PayloadReply);
    stub_rpc!(graph_projection_statuses, Empty, PayloadReply);
    stub_rpc!(graph_projection_attention, Empty, PayloadReply);
    stub_rpc!(declared_analytics_jobs, Empty, PayloadReply);
    stub_rpc!(operational_analytics_jobs, Empty, PayloadReply);
    stub_rpc!(analytics_job_statuses, Empty, PayloadReply);
    stub_rpc!(analytics_job_attention, Empty, PayloadReply);
    stub_rpc!(physical_metadata, Empty, PayloadReply);
    stub_rpc!(native_header, Empty, PayloadReply);
    stub_rpc!(native_collection_roots, Empty, PayloadReply);
    stub_rpc!(native_manifest_summary, Empty, PayloadReply);
    stub_rpc!(native_registry_summary, Empty, PayloadReply);
    stub_rpc!(native_recovery_summary, Empty, PayloadReply);
    stub_rpc!(native_catalog_summary, Empty, PayloadReply);
    stub_rpc!(native_metadata_state_summary, Empty, PayloadReply);
    stub_rpc!(physical_authority, Empty, PayloadReply);
    stub_rpc!(native_physical_state, Empty, PayloadReply);
    stub_rpc!(native_vector_artifacts, Empty, PayloadReply);
    stub_rpc!(inspect_native_vector_artifacts, Empty, PayloadReply);
    stub_rpc!(
        inspect_native_vector_artifact,
        CollectionRequest,
        PayloadReply
    );
    stub_rpc!(native_header_repair_policy, Empty, PayloadReply);
    stub_rpc!(repair_native_header, Empty, OperationReply);
    stub_rpc!(warmup_native_vector_artifacts, Empty, PayloadReply);
    stub_rpc!(
        warmup_native_vector_artifact,
        CollectionRequest,
        PayloadReply
    );
    stub_rpc!(repair_native_physical_state, Empty, OperationReply);
    stub_rpc!(rebuild_physical_metadata, Empty, OperationReply);
    stub_rpc!(manifest, ManifestRequest, PayloadReply);
    stub_rpc!(roots, Empty, PayloadReply);
    stub_rpc!(snapshots, Empty, PayloadReply);
    stub_rpc!(exports, Empty, PayloadReply);
    stub_rpc!(indexes, CollectionRequest, PayloadReply);
    stub_rpc!(set_index_enabled, IndexToggleRequest, PayloadReply);
    stub_rpc!(mark_index_building, IndexNameRequest, PayloadReply);
    stub_rpc!(mark_index_ready, IndexNameRequest, PayloadReply);
    stub_rpc!(fail_index, IndexNameRequest, PayloadReply);
    stub_rpc!(mark_index_stale, IndexNameRequest, PayloadReply);
    stub_rpc!(warmup_index, IndexNameRequest, PayloadReply);
    stub_rpc!(rebuild_indexes, CollectionRequest, PayloadReply);
    stub_rpc!(graph_projections, Empty, PayloadReply);
    stub_rpc!(
        save_graph_projection,
        GraphProjectionUpsertRequest,
        PayloadReply
    );
    stub_rpc!(save_analytics_job, JsonPayloadRequest, PayloadReply);
    stub_rpc!(queue_analytics_job, JsonPayloadRequest, PayloadReply);
    stub_rpc!(start_analytics_job, JsonPayloadRequest, PayloadReply);
    stub_rpc!(complete_analytics_job, JsonPayloadRequest, PayloadReply);
    stub_rpc!(mark_analytics_job_stale, JsonPayloadRequest, PayloadReply);
    stub_rpc!(fail_analytics_job, JsonPayloadRequest, PayloadReply);
    stub_rpc!(materialize_graph_projection, IndexNameRequest, PayloadReply);
    stub_rpc!(
        mark_graph_projection_materializing,
        IndexNameRequest,
        PayloadReply
    );
    stub_rpc!(mark_graph_projection_stale, IndexNameRequest, PayloadReply);
    stub_rpc!(fail_graph_projection, IndexNameRequest, PayloadReply);
    stub_rpc!(analytics_jobs, Empty, PayloadReply);
    stub_rpc!(scan, ScanRequest, ScanReply);
    stub_rpc!(explain_query, QueryRequest, PayloadReply);
    stub_rpc!(batch_query, BatchQueryRequest, BatchQueryReply);
    stub_rpc!(prepare_query, PrepareQueryRequest, PrepareQueryReply);
    stub_rpc!(execute_prepared, ExecutePreparedRequest, QueryReply);
    stub_rpc!(search, JsonPayloadRequest, PayloadReply);
    stub_rpc!(text_search, JsonPayloadRequest, PayloadReply);
    stub_rpc!(multimodal_search, JsonPayloadRequest, PayloadReply);
    stub_rpc!(hybrid_search, JsonPayloadRequest, PayloadReply);
    stub_rpc!(context_search, JsonPayloadRequest, PayloadReply);
    stub_rpc!(similar, JsonCreateRequest, PayloadReply);
    stub_rpc!(ivf_search, JsonCreateRequest, PayloadReply);
    stub_rpc!(graph_neighborhood, JsonPayloadRequest, PayloadReply);
    stub_rpc!(graph_traverse, JsonPayloadRequest, PayloadReply);
    stub_rpc!(graph_shortest_path, JsonPayloadRequest, PayloadReply);
    stub_rpc!(graph_components, JsonPayloadRequest, PayloadReply);
    stub_rpc!(graph_centrality, JsonPayloadRequest, PayloadReply);
    stub_rpc!(graph_community, JsonPayloadRequest, PayloadReply);
    stub_rpc!(graph_clustering, JsonPayloadRequest, PayloadReply);
    stub_rpc!(
        graph_personalized_pagerank,
        JsonPayloadRequest,
        PayloadReply
    );
    stub_rpc!(graph_hits, JsonPayloadRequest, PayloadReply);
    stub_rpc!(graph_cycles, JsonPayloadRequest, PayloadReply);
    stub_rpc!(graph_topological_sort, JsonPayloadRequest, PayloadReply);
    stub_rpc!(create_node, JsonCreateRequest, EntityReply);
    stub_rpc!(create_edge, JsonCreateRequest, EntityReply);
    stub_rpc!(create_vector, JsonCreateRequest, EntityReply);
    stub_rpc!(create_document, JsonCreateRequest, EntityReply);
    stub_rpc!(create_kv, JsonCreateRequest, EntityReply);
    stub_rpc!(bulk_insert_binary, BinaryBulkInsertRequest, BulkInsertReply);
    stub_rpc!(bulk_create_nodes, JsonBulkCreateRequest, BulkEntityReply);
    stub_rpc!(bulk_create_edges, JsonBulkCreateRequest, BulkEntityReply);
    stub_rpc!(bulk_create_vectors, JsonBulkCreateRequest, BulkEntityReply);
    stub_rpc!(
        bulk_create_documents,
        JsonBulkCreateRequest,
        BulkEntityReply
    );
    stub_rpc!(ask, AskRequest, AskReply);
    stub_rpc!(embeddings, JsonPayloadRequest, PayloadReply);
    stub_rpc!(ai_prompt, JsonPayloadRequest, PayloadReply);
    stub_rpc!(ai_credentials, JsonPayloadRequest, PayloadReply);
    stub_rpc!(patch_entity, UpdateEntityRequest, EntityReply);
    stub_rpc!(create_snapshot, Empty, PayloadReply);
    stub_rpc!(create_export, ExportRequest, PayloadReply);
    stub_rpc!(apply_retention, Empty, OperationReply);
    stub_rpc!(delete_entity, DeleteEntityRequest, OperationReply);
    stub_rpc!(checkpoint, Empty, OperationReply);
    stub_rpc!(replication_status, Empty, PayloadReply);
    stub_rpc!(exchange_replica_volumes, ReplicaVolume, ReplicaVolumes);
    stub_rpc!(pull_wal_records, JsonPayloadRequest, PayloadReply);
    stub_rpc!(replication_snapshot, Empty, PayloadReply);
    stub_rpc!(ack_replica_lsn, JsonPayloadRequest, PayloadReply);
    stub_rpc!(create_collection, JsonPayloadRequest, PayloadReply);
    stub_rpc!(drop_collection, JsonPayloadRequest, OperationReply);
    stub_rpc!(describe_collection, CollectionRequest, PayloadReply);
    stub_rpc!(auth_bootstrap, JsonPayloadRequest, PayloadReply);
    stub_rpc!(auth_login, JsonPayloadRequest, PayloadReply);
    stub_rpc!(auth_create_user, JsonPayloadRequest, PayloadReply);
    stub_rpc!(auth_delete_user, JsonPayloadRequest, PayloadReply);
    stub_rpc!(auth_list_users, Empty, PayloadReply);
    stub_rpc!(auth_create_api_key, JsonPayloadRequest, PayloadReply);
    stub_rpc!(auth_revoke_api_key, JsonPayloadRequest, PayloadReply);
    stub_rpc!(auth_change_password, JsonPayloadRequest, PayloadReply);
    stub_rpc!(auth_who_am_i, Empty, PayloadReply);
}

async fn spawn_node(state: Arc<NodeState>) -> (SocketAddr, oneshot::Sender<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock gRPC server");
    let addr = listener.local_addr().expect("mock server address");
    let incoming = TcpListenerStream::new(listener);
    let (tx, rx) = oneshot::channel::<()>();
    tokio::spawn(async move {
        Server::builder()
            .add_service(RedDbServer::new(CausalMockServer { state }))
            .serve_with_incoming_shutdown(incoming, async {
                let _ = rx.await;
            })
            .await
            .ok();
    });
    tokio::time::sleep(Duration::from_millis(15)).await;
    (addr, tx)
}

fn col<'a>(row: &'a [(String, ValueOut)], name: &str) -> &'a ValueOut {
    row.iter()
        .find(|(k, _)| k == name)
        .map(|(_, v)| v)
        .unwrap_or_else(|| panic!("missing column {name} in {row:?}"))
}

#[tokio::test]
async fn b60_b_stale_topology_while_rebootstrap_starts() {
    let primary_state = NodeState::new("primary", true, 7, 200);
    let replica_state = NodeState::new("replica", false, 7, 200);
    let (primary_addr, primary_stop) = spawn_node(Arc::clone(&primary_state)).await;
    let (replica_addr, replica_stop) = spawn_node(Arc::clone(&replica_state)).await;

    let topo = Topology {
        epoch: 1,
        primary: Endpoint {
            addr: format!("grpc://{primary_addr}"),
            region: "us-east-1".into(),
        },
        replicas: vec![ReplicaInfo {
            addr: format!("grpc://{replica_addr}"),
            region: "us-east-1".into(),
            healthy: true,
            lag_ms: 0,
            last_applied_lsn: 200,
            rebootstrapping: false,
        }],
    };
    primary_state.set_topology(&topo);

    let db = Reddb::connect(&format!("grpc://{primary_addr}"))
        .await
        .expect("connect routed gRPC");

    // Flip replica into re-bootstrap WITHOUT refreshing the client's cached
    // topology (which still advertises rebootstrapping = false, lsn = 200).
    replica_state.rebootstrapping.store(true, Ordering::SeqCst);

    let bookmark = CausalBookmark::new(7, 200);

    // 1. FailClosed policy refuses without touching primary or issuing plain SQL.
    let err = db
        .query_with_options(
            "SELECT node FROM users",
            QueryOptions::causal(
                bookmark,
                CausalReadOptions::with_deadline(Duration::from_millis(200))
                    .fail_closed_on_deadline(),
            ),
        )
        .await
        .expect_err("stale topology hitting rebootstrapping replica must fail closed");
    assert!(
        err.message
            .to_ascii_lowercase()
            .contains("re-bootstrapping"),
        "unexpected error: {err}"
    );
    assert_eq!(primary_state.causal_queries.load(Ordering::SeqCst), 0);
    assert_eq!(primary_state.plain_queries.load(Ordering::SeqCst), 0);
    assert_eq!(replica_state.plain_queries.load(Ordering::SeqCst), 0);

    // 2. Explicit Primary fallback refreshes topology and verifies the bookmark
    //    server-side on primary via QueryCausal(..., wait_timeout_ms = 0).
    let res = db
        .query_with_options(
            "SELECT node FROM users",
            QueryOptions::causal(
                bookmark,
                CausalReadOptions::with_deadline(Duration::from_millis(200))
                    .with_fallback(CausalFallback::Primary),
            ),
        )
        .await
        .expect("fallback policy must verify bookmark on primary");
    assert_eq!(
        col(&res.rows[0], "node"),
        &ValueOut::String("primary".into())
    );
    assert_eq!(primary_state.causal_queries.load(Ordering::SeqCst), 1);
    assert_eq!(primary_state.plain_queries.load(Ordering::SeqCst), 0);
    assert_eq!(replica_state.plain_queries.load(Ordering::SeqCst), 0);
    assert_eq!(
        primary_state
            .last_causal
            .lock()
            .expect("causal observation lock")
            .as_ref()
            .expect("primary observed causal")
            .wait_timeout_ms,
        0
    );

    let _ = primary_stop.send(());
    let _ = replica_stop.send(());
}

#[tokio::test]
async fn b60_c_fallback_to_promoted_primary_behind_token_or_wrong_term_fails_closed() {
    // Subcase 1: Replica fails/lags and promoted primary is BEHIND the bookmark LSN.
    let primary_state = NodeState::new("promoted_behind", true, 7, 50);
    let replica_state = NodeState::new("replica_down", false, 7, 50);
    let (primary_addr, primary_stop) = spawn_node(Arc::clone(&primary_state)).await;
    let (replica_addr, replica_stop) = spawn_node(Arc::clone(&replica_state)).await;

    primary_state.set_topology(&Topology {
        epoch: 1,
        primary: Endpoint {
            addr: format!("grpc://{primary_addr}"),
            region: "us-east-1".into(),
        },
        replicas: vec![ReplicaInfo {
            addr: format!("grpc://{replica_addr}"),
            region: "us-east-1".into(),
            healthy: true,
            lag_ms: 0,
            last_applied_lsn: 50,
            rebootstrapping: false,
        }],
    });

    let db = Reddb::connect(&format!("grpc://{primary_addr}"))
        .await
        .expect("connect");
    replica_state.unavailable.store(true, Ordering::SeqCst);

    let bookmark = CausalBookmark::new(7, 100);
    let err = db
        .query_with_options(
            "SELECT node FROM users",
            QueryOptions::causal(
                bookmark,
                CausalReadOptions::with_deadline(Duration::from_millis(50))
                    .with_fallback(CausalFallback::Primary),
            ),
        )
        .await
        .expect_err("fallback to primary behind bookmark must fail closed");
    assert_eq!(
        err.code,
        ErrorCode::Network,
        "expected deadline error: {err}"
    );
    assert!(
        err.message.contains("timed out") || err.message.contains("DeadlineExceeded"),
        "{err}"
    );
    assert_eq!(primary_state.causal_queries.load(Ordering::SeqCst), 1);
    assert_eq!(primary_state.plain_queries.load(Ordering::SeqCst), 0);
    assert_eq!(replica_state.plain_queries.load(Ordering::SeqCst), 0);

    // Calling again directly against the primary behind the token must not
    // double-retry on the exact same primary.
    let before = primary_state.causal_queries.load(Ordering::SeqCst);
    let err2 = db
        .query_with_options(
            "SELECT node FROM users",
            QueryOptions::causal(
                bookmark,
                CausalReadOptions::with_deadline(Duration::from_millis(20))
                    .with_fallback(CausalFallback::Primary),
            ),
        )
        .await
        .expect_err("primary behind bookmark must still fail closed");
    assert_eq!(err2.code, ErrorCode::Network);
    assert_eq!(
        primary_state.causal_queries.load(Ordering::SeqCst) - before,
        1,
        "must not blindly retry the exact same lagging primary"
    );
    assert_eq!(primary_state.plain_queries.load(Ordering::SeqCst), 0);

    // Subcase 2: Promoted primary on term 8 with coincidentally HIGHER LSN 500
    // rejects old term-7 bookmark with term mismatch.
    primary_state.term.store(8, Ordering::SeqCst);
    primary_state.applied_lsn.store(500, Ordering::SeqCst);
    let err_term = db
        .query_with_options(
            "SELECT node FROM users",
            QueryOptions::causal(
                bookmark,
                CausalReadOptions::with_deadline(Duration::from_millis(50))
                    .with_fallback(CausalFallback::Primary),
            ),
        )
        .await
        .expect_err("promoted primary on newer term must fence old-term bookmark");
    assert_eq!(err_term.code, ErrorCode::QueryError);
    assert!(
        err_term.message.contains("term mismatch"),
        "expected term mismatch error, got {err_term}"
    );
    assert_eq!(primary_state.plain_queries.load(Ordering::SeqCst), 0);

    let _ = primary_stop.send(());
    let _ = replica_stop.send(());
}

#[tokio::test]
async fn b60_d_deadline_expiry_fail_closed_vs_explicit_fallback_policy() {
    let primary_state = NodeState::new("primary", true, 7, 200);
    let replica_state = NodeState::new("lagging_replica", false, 7, 50);
    let (primary_addr, primary_stop) = spawn_node(Arc::clone(&primary_state)).await;
    let (replica_addr, replica_stop) = spawn_node(Arc::clone(&replica_state)).await;

    let topo = Topology {
        epoch: 1,
        primary: Endpoint {
            addr: format!("grpc://{primary_addr}"),
            region: "us-east-1".into(),
        },
        replicas: vec![ReplicaInfo {
            addr: format!("grpc://{replica_addr}"),
            region: "us-east-1".into(),
            healthy: true,
            lag_ms: 5,
            last_applied_lsn: 50,
            rebootstrapping: false,
        }],
    };
    primary_state.set_topology(&topo);

    let bookmark = CausalBookmark::new(7, 100);

    // 1. Public routed SDK (`Reddb::connect("grpc://...")`):
    let db = Reddb::connect(&format!("grpc://{primary_addr}"))
        .await
        .expect("connect routed gRPC");

    let err = db
        .query_with_options(
            "SELECT node FROM users",
            QueryOptions::causal(
                bookmark,
                CausalReadOptions::with_deadline(Duration::from_millis(20))
                    .fail_closed_on_deadline(),
            ),
        )
        .await
        .expect_err("FailClosed policy must not hop to primary on deadline expiry");
    assert_eq!(err.code, ErrorCode::Network);
    assert_eq!(
        primary_state.causal_queries.load(Ordering::SeqCst),
        0,
        "FailClosed must never contact primary"
    );
    assert_eq!(primary_state.plain_queries.load(Ordering::SeqCst), 0);
    assert_eq!(replica_state.plain_queries.load(Ordering::SeqCst), 0);

    let ok = db
        .query_with_options(
            "SELECT node FROM users",
            QueryOptions::causal(
                bookmark,
                CausalReadOptions::with_deadline(Duration::from_millis(20))
                    .with_fallback(CausalFallback::Primary),
            ),
        )
        .await
        .expect("explicit Primary fallback must succeed against caught-up primary");
    assert_eq!(
        col(&ok.rows[0], "node"),
        &ValueOut::String("primary".into())
    );
    assert_eq!(primary_state.causal_queries.load(Ordering::SeqCst), 1);
    assert_eq!(primary_state.plain_queries.load(Ordering::SeqCst), 0);

    // 2. Direct `GrpcClient::connect_cluster`:
    let primary_http = format!("http://{primary_addr}");
    let replica_http = format!("http://{replica_addr}");
    let direct =
        GrpcClient::connect_cluster(primary_http.clone(), vec![replica_http.clone()], false)
            .await
            .expect("connect direct GrpcClient");
    direct.update_membership(ClusterMembership {
        primary: Endpoint {
            addr: primary_http,
            region: "us-east-1".into(),
        },
        replicas: vec![ReplicaInfo {
            addr: replica_http,
            region: "us-east-1".into(),
            healthy: true,
            lag_ms: 5,
            last_applied_lsn: 50,
            rebootstrapping: false,
        }],
        epoch: 1,
    });

    let before_primary = primary_state.causal_queries.load(Ordering::SeqCst);
    let direct_err = direct
        .query_with_options(
            "SELECT node FROM users",
            QueryOptions::causal(
                bookmark,
                CausalReadOptions::with_deadline(Duration::from_millis(20))
                    .fail_closed_on_deadline(),
            ),
        )
        .await
        .expect_err("GrpcClient FailClosed must not fall back on deadline expiry");
    assert_eq!(direct_err.code, ErrorCode::Network);
    assert_eq!(
        primary_state.causal_queries.load(Ordering::SeqCst),
        before_primary,
        "GrpcClient FailClosed must not touch primary"
    );

    let direct_ok = direct
        .query_with_options(
            "SELECT node FROM users",
            QueryOptions::causal(
                bookmark,
                CausalReadOptions::with_deadline(Duration::from_millis(20))
                    .with_fallback(CausalFallback::Primary),
            ),
        )
        .await
        .expect("GrpcClient explicit Primary fallback must succeed");
    assert_eq!(
        col(&direct_ok.rows[0], "node"),
        &ValueOut::String("primary".into())
    );
    assert_eq!(
        primary_state.causal_queries.load(Ordering::SeqCst),
        before_primary + 1
    );
    assert_eq!(primary_state.plain_queries.load(Ordering::SeqCst), 0);

    let _ = primary_stop.send(());
    let _ = replica_stop.send(());
}

#[tokio::test]
async fn b60_e_query_routed_parameterized_causal_parity_with_query_json() {
    let primary_state = NodeState::new("primary", true, 7, 250);
    let replica_state = NodeState::new("replica", false, 7, 250);
    let (primary_addr, primary_stop) = spawn_node(Arc::clone(&primary_state)).await;
    let (replica_addr, replica_stop) = spawn_node(Arc::clone(&replica_state)).await;

    primary_state.set_topology(&Topology {
        epoch: 1,
        primary: Endpoint {
            addr: format!("grpc://{primary_addr}"),
            region: "us-east-1".into(),
        },
        replicas: vec![ReplicaInfo {
            addr: format!("grpc://{replica_addr}"),
            region: "us-east-1".into(),
            healthy: true,
            lag_ms: 0,
            last_applied_lsn: 250,
            rebootstrapping: false,
        }],
    });

    let db = Reddb::connect(&format!("grpc://{primary_addr}"))
        .await
        .expect("connect routed gRPC");

    let bookmark = CausalBookmark::new(7, 250);
    let encoded_token = bookmark.encode();
    let opts = QueryOptions::causal(
        bookmark,
        CausalReadOptions::with_deadline(Duration::from_millis(100))
            .with_fallback(CausalFallback::Primary),
    );
    let sql = "SELECT node, bookmark, $1 AS p1, $2 AS p2 FROM items";
    let params = [Value::Int(42), Value::Text("causal-ok".into())];

    // 1. Parameterized causal read via `query_with_params_and_options` (`query_routed`).
    let routed = db
        .query_with_params_and_options(sql, params.to_vec(), opts.clone())
        .await
        .expect("query_with_params_and_options causal");
    assert_eq!(
        col(&routed.rows[0], "node"),
        &ValueOut::String("replica".into())
    );
    assert_eq!(
        col(&routed.rows[0], "bookmark"),
        &ValueOut::String(encoded_token.clone())
    );
    assert_eq!(col(&routed.rows[0], "p1"), &ValueOut::Integer(42));
    assert_eq!(
        col(&routed.rows[0], "p2"),
        &ValueOut::String("causal-ok".into())
    );

    // 2. Same query via `query_json` — must have 100% parity on params & bookmark.
    let json = db
        .query_json(sql, &params, Some(opts.clone()))
        .await
        .expect("query_json causal");
    let json_row = &json["rows"][0];
    assert_eq!(json_row["node"], "replica");
    assert_eq!(json_row["bookmark"], encoded_token);
    assert_eq!(json_row["p1"], 42);
    assert_eq!(json_row["p2"], "causal-ok");

    // 3. Fallback parity: replica falls behind -> both paths fall back to primary
    //    preserving BOTH parameters and the bookmark token (0 plain queries).
    replica_state.applied_lsn.store(100, Ordering::SeqCst);
    let routed_fb = db
        .query_with_params_and_options(sql, params.to_vec(), opts.clone())
        .await
        .expect("routed causal fallback preserves params");
    assert_eq!(
        col(&routed_fb.rows[0], "node"),
        &ValueOut::String("primary".into())
    );
    assert_eq!(col(&routed_fb.rows[0], "p1"), &ValueOut::Integer(42));
    assert_eq!(
        col(&routed_fb.rows[0], "p2"),
        &ValueOut::String("causal-ok".into())
    );

    let json_fb = db
        .query_json(sql, &params, Some(opts))
        .await
        .expect("query_json causal fallback preserves params");
    assert_eq!(json_fb["rows"][0]["node"], "primary");
    assert_eq!(json_fb["rows"][0]["p1"], 42);
    assert_eq!(json_fb["rows"][0]["p2"], "causal-ok");

    assert_eq!(primary_state.plain_queries.load(Ordering::SeqCst), 0);
    assert_eq!(replica_state.plain_queries.load(Ordering::SeqCst), 0);
    let observed = primary_state
        .last_causal
        .lock()
        .expect("causal observation lock");
    let observed = observed.as_ref().expect("primary observed causal params");
    assert_eq!(observed.bookmark, encoded_token);
    assert_eq!(observed.wait_timeout_ms, 0);
    assert_eq!(observed.int_param, Some(42));
    assert_eq!(observed.text_param.as_deref(), Some("causal-ok"));

    let _ = primary_stop.send(());
    let _ = replica_stop.send(());
}

#[tokio::test]
async fn b61_grpc_causal_preferred_region_two_of_three_and_fail_closed() {
    let primary_state = NodeState::new("primary", true, 7, 300);
    let r1_state = NodeState::new("r1_east", false, 7, 300);
    let r2_state = NodeState::new("r2_east", false, 7, 300);
    let r3_state = NodeState::new("r3_west", false, 7, 300);

    let (primary_addr, primary_stop) = spawn_node(Arc::clone(&primary_state)).await;
    let (r1_addr, r1_stop) = spawn_node(Arc::clone(&r1_state)).await;
    let (r2_addr, r2_stop) = spawn_node(Arc::clone(&r2_state)).await;
    let (r3_addr, r3_stop) = spawn_node(Arc::clone(&r3_state)).await;

    primary_state.set_topology(&Topology {
        epoch: 1,
        primary: Endpoint {
            addr: format!("grpc://{primary_addr}"),
            region: "us-east".into(),
        },
        replicas: vec![
            ReplicaInfo {
                addr: format!("grpc://{r1_addr}"),
                region: "us-east".into(),
                healthy: true,
                lag_ms: 0,
                last_applied_lsn: 300,
                rebootstrapping: false,
            },
            ReplicaInfo {
                addr: format!("grpc://{r2_addr}"),
                region: "us-east".into(),
                healthy: true,
                lag_ms: 0,
                last_applied_lsn: 300,
                rebootstrapping: false,
            },
            ReplicaInfo {
                addr: format!("grpc://{r3_addr}"),
                region: "eu-west".into(),
                healthy: true,
                lag_ms: 0,
                last_applied_lsn: 300,
                rebootstrapping: false,
            },
        ],
    });

    let db = Reddb::connect(&format!("grpc://{primary_addr}"))
        .await
        .expect("connect routed gRPC");

    let bookmark = CausalBookmark::new(7, 300);
    let opts = QueryOptions::causal(
        bookmark,
        CausalReadOptions::with_deadline(Duration::from_millis(100))
            .prefer_region("us-east")
            .with_fallback(CausalFallback::FailClosed),
    );

    let mut seq = Vec::with_capacity(60);
    for _ in 0..60 {
        let res = db
            .query_with_options("SELECT node FROM items", opts.clone())
            .await
            .expect("causal read in preferred region");
        let node = match col(&res.rows[0], "node") {
            ValueOut::String(s) => s.clone(),
            other => panic!("unexpected node: {other:?}"),
        };
        assert!(
            node == "r1_east" || node == "r2_east",
            "only us-east replicas should serve preferred_region causal reads: {node}"
        );
        seq.push(node);
    }

    assert_eq!(primary_state.plain_queries.load(Ordering::SeqCst), 0);
    assert_eq!(primary_state.causal_queries.load(Ordering::SeqCst), 0);
    assert_eq!(r3_state.plain_queries.load(Ordering::SeqCst), 0);
    assert_eq!(r3_state.causal_queries.load(Ordering::SeqCst), 0);
    assert_eq!(r1_state.plain_queries.load(Ordering::SeqCst), 0);
    assert_eq!(r2_state.plain_queries.load(Ordering::SeqCst), 0);

    let c1 = r1_state.causal_queries.load(Ordering::SeqCst);
    let c2 = r2_state.causal_queries.load(Ordering::SeqCst);
    assert_eq!(c1 + c2, 60);
    assert!(
        c1 > 0 && c2 > 0,
        "starved preferred replica (r1={c1}, r2={c2})"
    );
    assert_eq!(
        usize::try_from(c1).expect("at most 60 reads"),
        seq.iter().filter(|node| *node == "r1_east").count()
    );
    assert_eq!(
        usize::try_from(c2).expect("at most 60 reads"),
        seq.iter().filter(|node| *node == "r2_east").count()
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
        max_run <= 16,
        "smooth causal routing must avoid burst runs (got max_run={max_run}, r1={c1}, r2={c2})"
    );

    // Preserve B-60 fail-closed invariant: if both us-east replicas are rebootstrapping,
    // CausalFallback::FailClosed MUST fail closed with zero fallback to primary or plain query.
    r1_state.rebootstrapping.store(true, Ordering::SeqCst);
    r2_state.rebootstrapping.store(true, Ordering::SeqCst);
    let err = db
        .query_with_options("SELECT node FROM items", opts)
        .await
        .expect_err("rebootstrapping preferred replica must fail closed");
    assert_ne!(err.code, ErrorCode::ClientClosed);
    assert_eq!(primary_state.causal_queries.load(Ordering::SeqCst), 0);
    assert_eq!(primary_state.plain_queries.load(Ordering::SeqCst), 0);
    assert_eq!(r3_state.causal_queries.load(Ordering::SeqCst), 0);
    assert_eq!(r3_state.plain_queries.load(Ordering::SeqCst), 0);
    assert_eq!(r1_state.plain_queries.load(Ordering::SeqCst), 0);
    assert_eq!(r2_state.plain_queries.load(Ordering::SeqCst), 0);
    assert!(
        r1_state.causal_queries.load(Ordering::SeqCst) > c1
            || r2_state.causal_queries.load(Ordering::SeqCst) > c2
    );

    db.close().await.expect("close");
    let _ = primary_stop.send(());
    let _ = r1_stop.send(());
    let _ = r2_stop.send(());
    let _ = r3_stop.send(());
}
