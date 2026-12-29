#![cfg(feature = "grpc")]

use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use reddb_client::grpc::GrpcClient;
use reddb_client::topology::{Clock, RefreshScheduler};
use reddb_client::QueryOptions;
use reddb_grpc_proto::red_db_server::{RedDb, RedDbServer};
use reddb_grpc_proto::*;
use reddb_wire::topology::{encode_topology, Endpoint, ReplicaInfo, Topology};
use tokio::sync::oneshot;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{transport::Server, Request, Response, Status};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Role {
    Primary,
    Replica,
}

type TopologyBytes = Arc<Mutex<Vec<u8>>>;

#[derive(Debug, Default)]
struct Counters {
    query: AtomicU64,
    authenticated_queries: AtomicU64,
    insert: AtomicU64,
    topology: AtomicU64,
}

struct MockServer {
    role: Role,
    counters: Arc<Counters>,
    topology_bytes: TopologyBytes,
}

fn ok_entity_reply(id: u64) -> EntityReply {
    EntityReply {
        ok: true,
        id,
        entity_json: format!(r#"{{"id":{id}}}"#),
    }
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
impl RedDb for MockServer {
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
        Err(Status::unimplemented(
            "topology mock does not serve WAL records",
        ))
    }

    async fn stream_wal_bidi(
        &self,
        _request: Request<tonic::Streaming<WalStreamBidiRequest>>,
    ) -> Result<Response<Self::StreamWalBidiStream>, Status> {
        Err(Status::unimplemented(
            "topology mock does not serve bidi WAL records",
        ))
    }

    async fn query(&self, request: Request<QueryRequest>) -> Result<Response<QueryReply>, Status> {
        if request
            .metadata()
            .get("authorization")
            .is_some_and(|value| value == "Bearer test-token")
        {
            self.counters
                .authenticated_queries
                .fetch_add(1, Ordering::Relaxed);
        }
        self.counters.query.fetch_add(1, Ordering::Relaxed);
        if request.get_ref().query == "UPDATE raw_metadata" {
            return Ok(Response::new(QueryReply {
                ok: true,
                result_json: "{}".into(),
                affected_rows: 7,
                statement: "update".into(),
                ..Default::default()
            }));
        }
        Ok(Response::new(QueryReply {
            ok: true,
            mode: "select".into(),
            statement: "select".into(),
            engine: "mock".into(),
            columns: vec![],
            record_count: 0,
            result_json: r#"{"statement":"select","affected":0,"columns":[],"rows":[]}"#.into(),
            affected_rows: 0,
        }))
    }

    async fn query_causal(
        &self,
        _request: Request<CausalQueryRequest>,
    ) -> Result<Response<CausalQueryReply>, Status> {
        Err(Status::unimplemented("mock legacy gRPC server"))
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
        self.counters.topology.fetch_add(1, Ordering::Relaxed);
        if self.role != Role::Primary {
            return Err(Status::failed_precondition(
                "replica mock should never serve a topology RPC in this test",
            ));
        }
        let bytes = self.topology_bytes.lock().unwrap().clone();
        Ok(Response::new(TopologyReply {
            topology_bytes: bytes,
        }))
    }

    async fn create_row(
        &self,
        _request: Request<JsonCreateRequest>,
    ) -> Result<Response<EntityReply>, Status> {
        self.counters.insert.fetch_add(1, Ordering::Relaxed);
        Ok(Response::new(ok_entity_reply(1)))
    }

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

async fn spawn_mock(
    role: Role,
    topology_bytes: TopologyBytes,
) -> (SocketAddr, Arc<Counters>, oneshot::Sender<()>) {
    spawn_mock_with_tls(role, topology_bytes, None).await
}

#[tokio::test]
async fn legacy_grpc_server_rejects_causal_queries_without_executing_plain_sql() {
    let topology = Arc::new(Mutex::new(Vec::new()));
    let (address, counters, shutdown) = spawn_mock(Role::Primary, topology).await;
    let client = GrpcClient::connect(format!("http://{address}"))
        .await
        .expect("legacy mock");
    let error = client
        .query_causal(
            "SELECT 1",
            reddb_wire::replication::CausalBookmark::new(7, 1),
            reddb_client::CausalReadOptions::with_deadline(Duration::ZERO),
        )
        .await
        .expect_err("legacy server cannot verify the bookmark");
    assert_eq!(error.code, reddb_client::ErrorCode::ConsistencyUnsupported);
    assert_eq!(counters.query.load(Ordering::Relaxed), 0);
    let _ = shutdown.send(());
}

async fn spawn_mock_with_tls(
    role: Role,
    topology_bytes: TopologyBytes,
    tls: Option<tonic::transport::ServerTlsConfig>,
) -> (SocketAddr, Arc<Counters>, oneshot::Sender<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let incoming = TcpListenerStream::new(listener);
    let counters = Arc::new(Counters::default());
    let mock = MockServer {
        role,
        counters: counters.clone(),
        topology_bytes,
    };
    let (tx, rx) = oneshot::channel::<()>();
    tokio::spawn(async move {
        let mut server = Server::builder();
        if let Some(tls) = tls {
            server = server.tls_config(tls).expect("mock TLS");
        }
        server
            .add_service(RedDbServer::new(mock))
            .serve_with_incoming_shutdown(incoming, async {
                let _ = rx.await;
            })
            .await
            .ok();
    });
    tokio::time::sleep(Duration::from_millis(20)).await;
    (addr, counters, tx)
}

fn make_topology_bytes(primary: &SocketAddr, replicas: &[SocketAddr]) -> Vec<u8> {
    let topo = Topology {
        epoch: 1,
        primary: Endpoint {
            addr: format!("http://{primary}"),
            region: "us-east-1".into(),
        },
        replicas: replicas
            .iter()
            .enumerate()
            .map(|(i, a)| ReplicaInfo {
                addr: format!("http://{a}"),
                region: "us-east-1".into(),
                healthy: true,
                lag_ms: 0,
                last_applied_lsn: 100 + i as u64,
                rebootstrapping: false,
            })
            .collect(),
    };
    encode_topology(&topo)
}

const N_READS: usize = 300;

#[tokio::test]
async fn high_level_grpc_and_enabled_grpcs_discover_without_manual_refresh() {
    let rcgen::CertifiedKey { cert, signing_key } =
        rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()]).expect("test certificate");
    let directory = tempfile::tempdir().expect("certificate directory");
    let certificate = directory.path().join("ca.pem");
    std::fs::write(&certificate, cert.pem()).expect("test CA");
    let protocols = if cfg!(feature = "redwire-tls") {
        &["grpc", "grpcs"][..]
    } else {
        &["grpc"][..]
    };
    for &protocol in protocols {
        let tls = || {
            if protocol == "grpcs" {
                Some(tonic::transport::ServerTlsConfig::new().identity(
                    tonic::transport::Identity::from_pem(cert.pem(), signing_key.serialize_pem()),
                ))
            } else {
                None
            }
        };
        let bytes: TopologyBytes = Arc::new(Mutex::new(Vec::new()));
        let (primary, primary_count, primary_shutdown) =
            spawn_mock_with_tls(Role::Primary, Arc::clone(&bytes), tls()).await;
        let (replica, replica_count, replica_shutdown) =
            spawn_mock_with_tls(Role::Replica, Arc::clone(&bytes), tls()).await;
        let topology = Topology {
            epoch: 1,
            primary: Endpoint {
                addr: format!("{protocol}://{primary}"),
                region: String::new(),
            },
            replicas: vec![ReplicaInfo {
                addr: format!("{protocol}://{replica}"),
                region: String::new(),
                healthy: true,
                lag_ms: 0,
                last_applied_lsn: 100,
                rebootstrapping: false,
            }],
        };
        *bytes.lock().expect("topology bytes") = encode_topology(&topology);
        let mut uri = url::Url::parse(&format!("{protocol}://{primary}")).expect("test URI");
        if protocol == "grpcs" {
            uri.query_pairs_mut()
                .append_pair("ca", &certificate.to_string_lossy());
        }
        uri.query_pairs_mut().append_pair("token", "test-token");
        let db = reddb_client::Reddb::connect(uri.as_str())
            .await
            .expect(protocol);
        db.query_with_options("SELECT * FROM users", QueryOptions::local())
            .await
            .expect("replica read");
        assert_eq!(replica_count.query.load(Ordering::Relaxed), 1, "{protocol}");
        assert_eq!(primary_count.query.load(Ordering::Relaxed), 0, "{protocol}");
        db.query("UPDATE users SET name = 'updated'")
            .await
            .expect("SQL mutation");
        db.query("/* pin */ BEGIN").await.expect("begin");
        db.query("SELECT * FROM users")
            .await
            .expect("transaction read");
        db.query("ROLLBACK").await.expect("rollback");
        assert_eq!(primary_count.query.load(Ordering::Relaxed), 4, "{protocol}");
        db.query_with_options("SELECT * FROM users", reddb_client::QueryOptions::strong())
            .await
            .expect("strong read");
        assert_eq!(primary_count.query.load(Ordering::Relaxed), 5, "{protocol}");
        assert_eq!(
            primary_count.authenticated_queries.load(Ordering::Relaxed),
            5,
            "{protocol}"
        );
        assert_eq!(
            replica_count.authenticated_queries.load(Ordering::Relaxed),
            1,
            "{protocol}"
        );
        let raw = db
            .query_json("UPDATE raw_metadata", &[], None)
            .await
            .expect("raw binding envelope");
        assert_eq!(raw["affected"], 7, "{protocol}");
        assert_eq!(raw["statement"], "update", "{protocol}");
        assert_eq!(primary_count.query.load(Ordering::Relaxed), 6, "{protocol}");
        db.close().await.expect("close");
        let query = uri.query().expect("test query parameters");
        let bootstrap = format!("{protocol}://{primary},{replica}?{query}");
        let db = reddb_client::Reddb::connect(&bootstrap)
            .await
            .expect("multi-host seed with distinct ports");
        db.query_with_options("SELECT * FROM users", QueryOptions::local())
            .await
            .expect("multi-host read");
        assert_eq!(
            replica_count.authenticated_queries.load(Ordering::Relaxed),
            2,
            "{protocol}"
        );
        db.close().await.expect("close multi-host");
        let _ = primary_shutdown.send(());
        let _ = replica_shutdown.send(());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn topology_e2e_distributes_reads_across_discovered_replicas() {
    let topology_bytes: TopologyBytes = Arc::new(Mutex::new(Vec::new()));
    let (primary_addr, primary_counters, primary_shutdown) =
        spawn_mock(Role::Primary, topology_bytes.clone()).await;
    let (replica_a_addr, replica_a_counters, replica_a_shutdown) =
        spawn_mock(Role::Replica, topology_bytes.clone()).await;
    let (replica_b_addr, replica_b_counters, replica_b_shutdown) =
        spawn_mock(Role::Replica, topology_bytes.clone()).await;

    *topology_bytes.lock().unwrap() =
        make_topology_bytes(&primary_addr, &[replica_a_addr, replica_b_addr]);

    let primary_url = format!("http://{primary_addr}");
    let client = GrpcClient::connect_cluster(primary_url.clone(), Vec::new(), false)
        .await
        .expect("connect primary-only");

    client.refresh_topology().await.expect("refresh_topology");

    assert_eq!(
        primary_counters.topology.load(Ordering::Relaxed),
        1,
        "topology RPC must hit the primary exactly once"
    );
    let reps = client.replica_endpoints();
    assert_eq!(reps.len(), 2, "client must dial both advertised replicas");

    for _ in 0..N_READS {
        client
            .query_with_options("select 1", QueryOptions::local())
            .await
            .expect("query");
    }
    let p = primary_counters.query.load(Ordering::Relaxed);
    let a = replica_a_counters.query.load(Ordering::Relaxed);
    let b = replica_b_counters.query.load(Ordering::Relaxed);
    eprintln!(
        "distribution: primary={p} replica_a={a} replica_b={b} (total={})",
        p + a + b
    );
    assert_eq!(
        p + a + b,
        N_READS as u64,
        "every read must land on exactly one mock"
    );
    assert_eq!(
        p, 0,
        "primary must receive zero reads with discovery on; got {p}"
    );
    assert_eq!(a + b, N_READS as u64);
    eprintln!("inter-replica spread (informational): a={a} b={b}");

    let pre_writes_primary = primary_counters.insert.load(Ordering::Relaxed);
    let pre_writes_a = replica_a_counters.insert.load(Ordering::Relaxed);
    let pre_writes_b = replica_b_counters.insert.load(Ordering::Relaxed);
    assert_eq!(pre_writes_primary, 0);
    assert_eq!(pre_writes_a, 0);
    assert_eq!(pre_writes_b, 0);

    for i in 0..10u64 {
        let v =
            reddb_client::JsonValue::object(vec![("v", reddb_client::JsonValue::number(i as f64))]);
        client.insert("widgets", &v).await.expect("insert");
    }
    assert_eq!(
        primary_counters.insert.load(Ordering::Relaxed),
        10,
        "all 10 writes must land on the primary"
    );
    assert_eq!(
        replica_a_counters.insert.load(Ordering::Relaxed),
        0,
        "writes must never reach replica_a"
    );
    assert_eq!(
        replica_b_counters.insert.load(Ordering::Relaxed),
        0,
        "writes must never reach replica_b"
    );

    let _ = primary_shutdown.send(());
    let _ = replica_a_shutdown.send(());
    let _ = replica_b_shutdown.send(());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn topology_e2e_deregister_reflected_within_refresh_interval() {
    let topology_bytes: TopologyBytes = Arc::new(Mutex::new(Vec::new()));
    let (primary_addr, _primary_counters, primary_shutdown) =
        spawn_mock(Role::Primary, topology_bytes.clone()).await;
    let (replica_a_addr, replica_a_counters, replica_a_shutdown) =
        spawn_mock(Role::Replica, topology_bytes.clone()).await;
    let (replica_b_addr, replica_b_counters, replica_b_shutdown) =
        spawn_mock(Role::Replica, topology_bytes.clone()).await;

    *topology_bytes.lock().unwrap() =
        make_topology_bytes(&primary_addr, &[replica_a_addr, replica_b_addr]);

    let primary_url = format!("http://{primary_addr}");
    let client = GrpcClient::connect_cluster(primary_url, Vec::new(), false)
        .await
        .expect("connect");
    client.refresh_topology().await.expect("refresh");

    #[derive(Debug)]
    struct FakeClock {
        ms: Mutex<u64>,
    }
    impl FakeClock {
        fn new() -> Self {
            Self { ms: Mutex::new(0) }
        }
        fn advance_ms(&self, by: u64) {
            *self.ms.lock().unwrap() += by;
        }
    }
    impl Clock for FakeClock {
        fn now_monotonic_ms(&self) -> u64 {
            *self.ms.lock().unwrap()
        }
    }
    #[derive(Debug)]
    struct FakeClockHandle(Arc<FakeClock>);
    impl Clock for FakeClockHandle {
        fn now_monotonic_ms(&self) -> u64 {
            self.0.now_monotonic_ms()
        }
    }
    let clock = Arc::new(FakeClock::new());
    let mut scheduler = RefreshScheduler::with_interval_and_clock(
        Duration::from_secs(30),
        Box::new(FakeClockHandle(clock.clone())),
    );

    assert!(scheduler.should_refresh_now());
    scheduler.mark_refreshed();

    *topology_bytes.lock().unwrap() = make_topology_bytes(&primary_addr, &[replica_a_addr]);

    clock.advance_ms(29_999);
    assert!(
        !scheduler.should_refresh_now(),
        "must not refresh before 30s elapses"
    );
    let _ = replica_a_counters.query.swap(0, Ordering::Relaxed);
    let _ = replica_b_counters.query.swap(0, Ordering::Relaxed);

    clock.advance_ms(2);
    assert!(
        scheduler.should_refresh_now(),
        "must refresh once 30s elapses"
    );
    client.refresh_topology().await.expect("refresh");
    scheduler.mark_refreshed();

    let reps = client.replica_endpoints();
    assert_eq!(reps.len(), 1, "deregistered replica must drop from pool");
    assert!(
        reps[0].contains(&format!("{}", replica_a_addr)),
        "surviving replica should be replica_a, got {reps:?}"
    );

    for _ in 0..200 {
        client
            .query_with_options("select 1", QueryOptions::local())
            .await
            .expect("query");
    }
    let post_b = replica_b_counters.query.load(Ordering::Relaxed);
    assert_eq!(
        post_b, 0,
        "deregistered replica_b must receive zero reads after the refresh"
    );

    let _ = primary_shutdown.send(());
    let _ = replica_a_shutdown.send(());
    let _ = replica_b_shutdown.send(());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn topology_e2e_force_primary_preserves_pre_prd_baseline() {
    let topology_bytes: TopologyBytes = Arc::new(Mutex::new(Vec::new()));
    let (primary_addr, primary_counters, primary_shutdown) =
        spawn_mock(Role::Primary, topology_bytes.clone()).await;
    let (replica_a_addr, replica_a_counters, replica_a_shutdown) =
        spawn_mock(Role::Replica, topology_bytes.clone()).await;
    let (replica_b_addr, replica_b_counters, replica_b_shutdown) =
        spawn_mock(Role::Replica, topology_bytes.clone()).await;
    *topology_bytes.lock().unwrap() =
        make_topology_bytes(&primary_addr, &[replica_a_addr, replica_b_addr]);

    let primary_url = format!("http://{primary_addr}");
    let client = GrpcClient::connect_cluster(primary_url, Vec::new(), true)
        .await
        .expect("connect force_primary");
    client.refresh_topology().await.expect("refresh");

    for _ in 0..N_READS {
        client
            .query_with_options("select 1", QueryOptions::local())
            .await
            .expect("query");
    }
    assert_eq!(
        primary_counters.query.load(Ordering::Relaxed),
        N_READS as u64,
        "force_primary=true must pin every read to the primary"
    );
    assert_eq!(replica_a_counters.query.load(Ordering::Relaxed), 0);
    assert_eq!(replica_b_counters.query.load(Ordering::Relaxed), 0);

    let _ = primary_shutdown.send(());
    let _ = replica_a_shutdown.send(());
    let _ = replica_b_shutdown.send(());
}
