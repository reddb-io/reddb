pub(crate) use crate::application::json_input::{
    json_bool_field, json_f32_field, json_string_field, json_usize_field,
};
pub(crate) use crate::server_ports::RedDBRuntimeServerExt;
pub(crate) use crate::application::{
    AdminUseCases, CreateDocumentInput, CreateEdgeInput, CreateEntityOutput, CreateKvInput,
    CreateNodeEmbeddingInput, CreateNodeGraphLinkInput, CreateNodeInput, CreateNodeTableLinkInput,
    CreateRowInput, CreateVectorInput, DeleteEntityInput, EntityUseCases, ExecuteQueryInput,
    ExplainQueryInput, GraphCentralityInput, GraphClusteringInput, GraphCommunitiesInput,
    GraphComponentsInput, GraphCyclesInput, GraphHitsInput, GraphNeighborhoodInput,
    GraphPersonalizedPageRankInput, GraphShortestPathInput, GraphTopologicalSortInput,
    GraphTraversalInput, GraphUseCases, InspectNativeArtifactInput, NativeUseCases,
    PatchEntityInput, PatchEntityOperation, PatchEntityOperationType, SearchHybridInput,
    SearchIvfInput, SearchMultimodalInput, SearchSimilarInput, SearchTextInput, TreeUseCases,
};
use std::collections::{BTreeMap, HashMap};
use std::io::{self, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, Instant, SystemTime};

use std::sync::Arc;

use crate::api::{RedDBError, RedDBOptions, RedDBResult};
use crate::auth::store::AuthStore;
use crate::catalog::CollectionModel;
use crate::health::{HealthProvider, HealthReport};
use crate::json::{parse_json, to_vec as json_to_vec, Map, Value as JsonValue};
use crate::runtime::{
    RedDBRuntime, RuntimeFilter, RuntimeFilterValue, RuntimeGraphCentralityAlgorithm,
    RuntimeGraphCentralityResult, RuntimeGraphClusteringResult, RuntimeGraphCommunityAlgorithm,
    RuntimeGraphCommunityResult, RuntimeGraphComponentsMode, RuntimeGraphComponentsResult,
    RuntimeGraphCyclesResult, RuntimeGraphDirection, RuntimeGraphHitsResult,
    RuntimeGraphNeighborhoodResult, RuntimeGraphPathAlgorithm, RuntimeGraphPathResult,
    RuntimeGraphPattern, RuntimeGraphProjection, RuntimeGraphTopologicalSortResult,
    RuntimeGraphTraversalResult, RuntimeGraphTraversalStrategy, RuntimeIvfSearchResult,
    RuntimeQueryWeights, RuntimeStats, ScanCursor, ScanPage,
};
use crate::storage::unified::devx::refs::TableRef;
use crate::storage::unified::MetadataValue;
use crate::storage::{EntityData, EntityId, EntityKind, UnifiedEntity};
use crate::transport::execution_admission::ExecutionAdmission;
use reddb_types::Value;

fn analytics_job_json(job: &crate::PhysicalAnalyticsJob) -> JsonValue {
    crate::presentation::admin_json::analytics_job_json(job)
}

#[cfg(test)]
pub(crate) static RED_ADMIN_TOKEN_ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::RedDBOptions;
    use crate::health::HealthReport;
    use crate::transport::{TransportListenerFailure, TransportListenerState, TransportReadiness};
    #[test]
    fn server_options_default_http_body_limit_is_32_mib() {
        assert_eq!(ServerOptions::default().max_body_bytes, 32 * 1024 * 1024);
    }
    #[test]
    fn health_json_reports_transport_listeners() {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        let mut options = ServerOptions::default();
        options.transport_readiness = TransportReadiness {
            active: vec![TransportListenerState {
                transport: "grpc".to_string(),
                bind_addr: "127.0.0.1:5000".to_string(),
                explicit: true,
            }],
            failed: vec![TransportListenerFailure {
                transport: "http".to_string(),
                bind_addr: "127.0.0.1:5000".to_string(),
                explicit: false,
                reason: "http listener bind 127.0.0.1:5000: address in use".to_string(),
            }],
        };
        let server = RedDBServer::with_options(runtime, options);
        let payload = server.health_json_with_transport(&HealthReport::healthy());
        let JsonValue::Object(root) = payload else {
            panic!("health payload should be an object");
        };
        let Some(JsonValue::Object(listeners)) = root.get("transport_listeners") else {
            panic!("health payload should include transport_listeners");
        };
        let Some(JsonValue::Array(active)) = listeners.get("active") else {
            panic!("transport_listeners.active should be an array");
        };
        let Some(JsonValue::Array(failed)) = listeners.get("failed") else {
            panic!("transport_listeners.failed should be an array");
        };
        assert_eq!(active.len(), 1);
        assert_eq!(failed.len(), 1);
    }
}

fn graph_projection_json(projection: &crate::PhysicalGraphProjection) -> JsonValue {
    crate::presentation::admin_json::graph_projection_json(projection)
}

mod axum_edge;
pub mod handlers_admin;
mod handlers_admin_metrics;
mod handlers_admin_status;
mod handlers_ai;
mod handlers_ai_model_cache;
pub(crate) mod handlers_auth;
mod handlers_backup;
mod handlers_browser_auth;
mod handlers_cache;
mod handlers_capabilities;
mod handlers_collection_policy;
mod handlers_ec;
mod handlers_edge_sync;
mod handlers_entity;
mod handlers_failover;
mod handlers_geo;
mod handlers_graph;
mod handlers_iam_policy;
mod handlers_keyed;
mod handlers_log;
#[cfg(test)]
pub(crate) use handlers_log::handle_log_query;
pub(crate) mod handlers_metrics;
mod handlers_ops;
mod handlers_ops_policy;
pub mod ui_auth;
pub mod ui_bridge;
pub mod ui_bundle_resolver;
pub mod ui_deeplink;
mod ui_static;
mod ws_edge;

pub(crate) mod handlers_query;
mod handlers_replication;
mod handlers_topology;
mod handlers_vector;
pub mod header_escape_guard;
pub mod http_connection_limiter;
pub mod http_handler_metrics;
pub mod http_limits;
pub mod http_principal_limiter;
pub mod http_request_metrics;
pub mod ingest_pipeline;
pub mod output_stream;
mod patch_support;
pub mod query_envelope;
mod request_body;
mod request_context;
mod request_identity;
mod resource_metrics;
mod rest;
pub(crate) mod route_catalog;
mod routes;
pub(crate) use routes::discovered_route_catalog;
mod routing;
mod serverless_support;
pub mod tls;
pub mod tls_reload;
mod transport;
mod transport_surface;

#[doc(hidden)]
pub fn command_coverage_matrix() -> String {
    route_catalog::render_command_coverage_matrix(routes::discovered_route_catalog())
}

use self::handlers_query::*;
use self::http_connection_limiter::{
    HandlerDeadline, HttpConnectionLimiter, MonotonicClock, SystemMonotonicClock,
};
use self::http_handler_metrics::{HttpHandlerMetrics, HttpRejectReason, HttpTransport};
pub use self::http_limits::{
    HttpLimitsCliInput, HttpLimitsResolved, DEFAULT_HANDLER_TIMEOUT_MS, DEFAULT_RETRY_AFTER_SECS,
};
use self::http_principal_limiter::PrincipalConnectionLimiter;
use self::http_request_metrics::HttpRequestMetrics;
use self::patch_support::*;
pub(crate) use self::request_body::is_trivial_scalar_sql;
use self::request_body::*;
use self::routing::*;
use self::serverless_support::*;
use self::transport::*;

pub(crate) fn command_catalog() -> &'static route_catalog::CommandCatalog {
    routes::discovered_route_catalog()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ServerSurface {
    Public,
    AdminOnly,
    MetricsOnly,
}

#[derive(Debug, Clone)]
pub struct ServerOptions {
    pub bind_addr: String,
    pub max_body_bytes: usize,
    pub read_timeout_ms: u64,
    pub write_timeout_ms: u64,
    pub max_scan_limit: usize,
    pub surface: ServerSurface,
    pub transport_readiness: crate::transport::TransportReadiness,
    pub websocket_allowed_origins: Vec<String>,
    pub ui_dir: Option<std::path::PathBuf>,
}

pub const DEFAULT_HTTP_MAX_BODY_BYTES: usize = 32 * 1024 * 1024;

impl Default for ServerOptions {
    fn default() -> Self {
        Self {
            bind_addr: "127.0.0.1:5000".to_string(),
            max_body_bytes: DEFAULT_HTTP_MAX_BODY_BYTES,
            read_timeout_ms: 5_000,
            write_timeout_ms: 5_000,
            max_scan_limit: 1_000,
            surface: ServerSurface::Public,
            transport_readiness: crate::transport::TransportReadiness::default(),
            websocket_allowed_origins: Vec::new(),
            ui_dir: None,
        }
    }
}

pub struct ServerReplicationState {
    pub config: crate::replication::ReplicationConfig,
    pub primary: Option<crate::replication::primary::PrimaryReplication>,
}

#[derive(Clone)]
pub struct RedDBServer {
    runtime: RedDBRuntime,
    options: ServerOptions,
    auth_store: Option<Arc<AuthStore>>,
    replication: Option<Arc<ServerReplicationState>>,
    http_limiter: HttpConnectionLimiter,
    rest_publications: Arc<rest::Publications>,
    rest_meter: Arc<std::sync::Mutex<Option<RedDBRuntime>>>,
    execution_admission: ExecutionAdmission,
    buffered_workers: usize,
    buffered_pool: Arc<axum_edge::BufferedPool>,
    kept_metrics: Arc<handlers_admin_metrics::KeptMetrics>,
    health_limiter: HttpConnectionLimiter,
    handler_timeout: Duration,
    handler_clock: Arc<dyn MonotonicClock>,
    slow_inject_ms: Arc<AtomicU64>,
    http_metrics: HttpHandlerMetrics,
    http_request_metrics: HttpRequestMetrics,
    retry_after_secs: u64,
    principal_limiter: PrincipalConnectionLimiter,
    pub(crate) stream_capacity: Arc<output_stream::StreamCapacityRegistry>,
    pub(crate) lease_registry: Arc<output_stream::LeaseRegistry>,
    pub(crate) cursor_registry: Arc<output_stream::CursorRegistry>,
    pub(crate) http_prepared_cache: Arc<handlers_query::HttpPreparedPlanCache>,
    edge_sync_config: crate::edge_sync::EdgeSyncServerConfig,
    pub(crate) sensor: Option<crate::edge_sync::sensor::SensorServer>,
    edge_sync_service: Arc<std::sync::Mutex<Option<crate::edge_sync::EdgeSyncService>>>,
}

#[doc(hidden)]
pub struct StoppableHttpServer {
    shutdown: Option<tokio::sync::oneshot::Sender<()>>,
    join: Option<thread::JoinHandle<io::Result<()>>>,
}

impl StoppableHttpServer {
    pub fn stop(mut self) -> io::Result<()> {
        self.stop_inner()
    }
    fn stop_inner(&mut self) -> io::Result<()> {
        if let Some(tx) = self.shutdown.take() {
            let _ = tx.send(());
        }
        if let Some(join) = self.join.take() {
            match join.join() {
                Ok(result) => result,
                Err(_) => Err(io::Error::other("stoppable HTTP server thread panicked")),
            }
        } else {
            Ok(())
        }
    }
}

impl Drop for StoppableHttpServer {
    fn drop(&mut self) {
        let _ = self.stop_inner();
    }
}

const DEFAULT_HANDLER_TIMEOUT: Duration = Duration::from_millis(30_000);

const HEALTH_HANDLER_CAP: usize = 4;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ServerlessWarmupScope {
    Indexes,
    GraphProjections,
    AnalyticsJobs,
    NativeArtifacts,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DeploymentProfile {
    Embedded,
    Server,
    Serverless,
}

mod path_segment;
mod response;
use path_segment::percent_decode_path_segment;

#[derive(Debug, Clone)]
struct ParsedQueryRequest {
    query: String,
    entity_types: Option<Vec<String>>,
    capabilities: Option<Vec<String>>,
    commit_policy: Option<crate::replication::CommitPolicy>,
    params: Option<Vec<crate::runtime::query_request::ParamValue>>,
    pub operation_id: Option<String>,
    pub operation_created_at_ms: Option<u64>,
    pub allow_partial_regions: bool,
    pub range_trace: bool,
    pub min_bookmark: Option<String>,
    pub bookmark_wait_timeout_ms: Option<u64>,
    pub causal_fallback: Option<String>,
}

#[derive(Debug, Clone, Copy)]
enum PatchOperationType {
    Set,
    Replace,
    Unset,
}

#[derive(Debug, Clone)]
struct PatchOperation {
    op: PatchOperationType,
    path: Vec<String>,
    value: Option<JsonValue>,
}

impl RedDBServer {
    pub fn new(runtime: RedDBRuntime) -> Self {
        Self::with_options(runtime, ServerOptions::default())
    }
    pub fn from_database_options(
        db_options: RedDBOptions,
        server_options: ServerOptions,
    ) -> RedDBResult<Self> {
        let runtime = RedDBRuntime::with_options(db_options)?;
        Ok(Self::with_options(runtime, server_options))
    }
    pub fn with_options(runtime: RedDBRuntime, options: ServerOptions) -> Self {
        let http_limits = HttpLimitsResolved::from_tuning_plan(&runtime.auto_tuning_plan());
        let execution_admission = runtime.execution_admission();
        Self {
            runtime,
            options,
            auth_store: None,
            replication: None,
            http_limiter: HttpConnectionLimiter::new(http_limits.max_handlers),
            buffered_workers: execution_admission.active_max(),
            execution_admission,
            buffered_pool: Arc::default(),
            kept_metrics: Arc::default(),
            rest_meter: Arc::default(),
            rest_publications: Arc::default(),
            health_limiter: HttpConnectionLimiter::new(HEALTH_HANDLER_CAP),
            handler_timeout: DEFAULT_HANDLER_TIMEOUT,
            handler_clock: Arc::new(SystemMonotonicClock::new()),
            slow_inject_ms: Arc::new(AtomicU64::new(0)),
            http_metrics: HttpHandlerMetrics::new(),
            http_request_metrics: HttpRequestMetrics::new(),
            retry_after_secs: DEFAULT_RETRY_AFTER_SECS,
            principal_limiter: PrincipalConnectionLimiter::new(
                http_limits.max_inflight_per_principal,
            ),
            stream_capacity: output_stream::StreamCapacityRegistry::new(),
            lease_registry: output_stream::LeaseRegistry::new(),
            cursor_registry: output_stream::CursorRegistry::new(),
            http_prepared_cache: handlers_query::HttpPreparedPlanCache::new(),
            edge_sync_config: crate::edge_sync::EdgeSyncServerConfig::default(),
            sensor: None,
            edge_sync_service: Arc::new(std::sync::Mutex::new(None)),
        }
    }
    #[doc(hidden)]
    pub fn stream_capacity(&self) -> &Arc<output_stream::StreamCapacityRegistry> {
        &self.stream_capacity
    }
    #[doc(hidden)]
    pub fn lease_registry(&self) -> &Arc<output_stream::LeaseRegistry> {
        &self.lease_registry
    }
    #[doc(hidden)]
    pub fn cursor_registry(&self) -> &Arc<output_stream::CursorRegistry> {
        &self.cursor_registry
    }
    #[doc(hidden)]
    pub fn http_metrics(&self) -> &HttpHandlerMetrics {
        &self.http_metrics
    }
    #[doc(hidden)]
    pub fn http_request_metrics(&self) -> &HttpRequestMetrics {
        &self.http_request_metrics
    }
    #[doc(hidden)]
    pub fn with_http_limiter_cap(mut self, cap: usize) -> Self {
        self.http_limiter = HttpConnectionLimiter::new(cap);
        let workers = self.buffered_workers.min(cap);
        self.with_http_execution_workers(workers)
    }
    pub fn with_http_limits(self, limits: HttpLimitsResolved) -> Self {
        self.with_listener_limits(limits)
            .configure_execution_budget()
    }
    pub(crate) fn with_listener_limits(mut self, limits: HttpLimitsResolved) -> Self {
        self.http_limiter = HttpConnectionLimiter::new(limits.max_handlers);
        self.buffered_workers = limits.execution_workers;
        self.buffered_pool = Arc::default();
        self.handler_timeout = Duration::from_millis(limits.handler_timeout_ms);
        self.retry_after_secs = limits.retry_after_secs;
        self.principal_limiter = PrincipalConnectionLimiter::new(limits.max_inflight_per_principal);
        self
    }
    #[doc(hidden)]
    pub fn with_principal_inflight_cap(mut self, cap: usize) -> Self {
        self.principal_limiter = PrincipalConnectionLimiter::new(cap);
        self
    }
    #[doc(hidden)]
    pub fn principal_limiter(&self) -> &PrincipalConnectionLimiter {
        &self.principal_limiter
    }
    #[doc(hidden)]
    pub fn retry_after_secs(&self) -> u64 {
        self.retry_after_secs
    }
    #[doc(hidden)]
    pub fn http_limiter(&self) -> &HttpConnectionLimiter {
        &self.http_limiter
    }
    pub(crate) fn execution_admission(&self) -> &ExecutionAdmission {
        &self.execution_admission
    }
    #[doc(hidden)]
    pub fn http_execution_active(&self) -> usize {
        self.execution_admission.active()
    }
    #[doc(hidden)]
    pub fn http_execution_queued(&self) -> usize {
        self.execution_admission.queued()
    }
    #[doc(hidden)]
    pub fn http_execution_workers(&self) -> usize {
        self.buffered_workers
    }
    #[doc(hidden)]
    pub fn with_http_execution_workers(mut self, workers: usize) -> Self {
        assert!(workers > 0, "HTTP execution workers must be positive");
        let workers = workers.min(self.http_limiter.cap());
        self.buffered_workers = workers;
        self.buffered_pool = Arc::default();
        self.configure_execution_budget()
    }
    fn configure_execution_budget(mut self) -> Self {
        drop(self.execution_admission);
        self.execution_admission = self.runtime.configure_execution_admission(
            self.buffered_workers,
            self.http_limiter
                .cap()
                .saturating_sub(self.buffered_workers),
            self.handler_timeout.as_millis().min(u64::MAX as u128) as u64,
        );
        self
    }
    #[doc(hidden)]
    pub fn health_limiter(&self) -> &HttpConnectionLimiter {
        &self.health_limiter
    }
    #[doc(hidden)]
    pub fn with_health_limiter_cap(mut self, cap: usize) -> Self {
        self.health_limiter = HttpConnectionLimiter::new(cap);
        self
    }
    #[doc(hidden)]
    pub fn with_handler_timeout(mut self, timeout: Duration) -> Self {
        self.handler_timeout = timeout;
        self
    }
    #[doc(hidden)]
    pub fn handler_timeout(&self) -> Duration {
        self.handler_timeout
    }
    #[doc(hidden)]
    pub fn with_handler_clock(mut self, clock: Arc<dyn MonotonicClock>) -> Self {
        self.handler_clock = clock;
        self
    }
    #[doc(hidden)]
    pub fn set_test_slow_inject_ms(&self, ms: u64) {
        self.slow_inject_ms.store(ms, Ordering::Release);
    }
    fn apply_test_slow_inject(&self) {
        let inject_ms = self.slow_inject_ms.load(Ordering::Acquire);
        if inject_ms == 0 {
            return;
        }
        if inject_ms != u64::MAX {
            thread::sleep(Duration::from_millis(inject_ms));
            return;
        }
        while self.slow_inject_ms.load(Ordering::Acquire) == u64::MAX {
            thread::park_timeout(Duration::from_millis(1));
        }
    }
    fn test_slow_inject_is_blocking_gate(&self) -> bool {
        self.slow_inject_ms.load(Ordering::Acquire) == u64::MAX
    }
    pub fn with_auth(mut self, auth_store: Arc<AuthStore>) -> Self {
        self.runtime.set_auth_store(Arc::clone(&auth_store));
        self.auth_store = Some(auth_store);
        self
    }
    pub fn with_replication(mut self, state: Arc<ServerReplicationState>) -> Self {
        self.replication = Some(state);
        self
    }
    pub fn with_websocket_allowed_origins(mut self, origins: Vec<String>) -> Self {
        self.options.websocket_allowed_origins = origins;
        self
    }
    pub(crate) fn websocket_allowed_origins(&self) -> &[String] {
        &self.options.websocket_allowed_origins
    }
    pub fn with_ui_dir(mut self, dir: std::path::PathBuf) -> Self {
        self.options.ui_dir = Some(dir);
        self
    }
    pub(crate) fn ui_dir(&self) -> Option<&std::path::Path> {
        self.options.ui_dir.as_deref()
    }
    pub fn with_browser_token_authority(
        self,
        authority: Arc<crate::auth::browser_token::BrowserTokenAuthority>,
    ) -> Self {
        self.runtime.set_browser_token_authority(Some(authority));
        self
    }
    pub fn runtime(&self) -> &RedDBRuntime {
        &self.runtime
    }
    pub fn options(&self) -> &ServerOptions {
        &self.options
    }
    pub(crate) fn auth_store(&self) -> Option<&Arc<AuthStore>> {
        self.auth_store.as_ref()
    }
    pub fn with_edge_sync_config(mut self, config: crate::edge_sync::EdgeSyncServerConfig) -> Self {
        self.set_edge_sync_config(config);
        self
    }
    pub(crate) fn set_edge_sync_config(&mut self, config: crate::edge_sync::EdgeSyncServerConfig) {
        self.edge_sync_config = config;
        self.edge_sync_service = Arc::new(std::sync::Mutex::new(None));
    }
    pub(crate) fn edge_sync_service(
        &self,
    ) -> Result<crate::edge_sync::EdgeSyncService, crate::edge_sync::EdgeCoordinatorError> {
        let mut guard = self.edge_sync_service.lock().map_err(|_| {
            crate::edge_sync::EdgeCoordinatorError::Receiver(
                crate::edge_sync::EdgeReceiverError::StoreUnavailable {
                    reason: "edge sync service mutex poisoned".to_string(),
                },
            )
        })?;
        if let Some(service) = guard.as_ref() {
            return Ok(service.clone());
        }
        let service =
            crate::edge_sync::EdgeSyncService::init(&self.runtime, &self.edge_sync_config)?;
        *guard = Some(service.clone());
        Ok(service)
    }
    fn admin_use_cases(&self) -> AdminUseCases<'_, RedDBRuntime> {
        AdminUseCases::new(&self.runtime)
    }
    fn entity_use_cases(&self) -> EntityUseCases<'_, RedDBRuntime> {
        EntityUseCases::new(&self.runtime)
    }
    fn graph_use_cases(&self) -> GraphUseCases<'_, RedDBRuntime> {
        GraphUseCases::new(&self.runtime)
    }
    fn native_use_cases(&self) -> NativeUseCases<'_, RedDBRuntime> {
        NativeUseCases::new(&self.runtime)
    }
    fn tree_use_cases(&self) -> TreeUseCases<'_, RedDBRuntime> {
        TreeUseCases::new(&self.runtime)
    }
    fn transport_readiness_json(&self) -> JsonValue {
        let active = self
            .options
            .transport_readiness
            .active
            .iter()
            .map(|listener| {
                let mut object = Map::new();
                object.insert(
                    "transport".to_string(),
                    JsonValue::String(listener.transport.clone()),
                );
                object.insert(
                    "bind_addr".to_string(),
                    JsonValue::String(listener.bind_addr.clone()),
                );
                object.insert("explicit".to_string(), JsonValue::Bool(listener.explicit));
                JsonValue::Object(object)
            })
            .collect();
        let failed = self
            .options
            .transport_readiness
            .failed
            .iter()
            .map(|listener| {
                let mut object = Map::new();
                object.insert(
                    "transport".to_string(),
                    JsonValue::String(listener.transport.clone()),
                );
                object.insert(
                    "bind_addr".to_string(),
                    JsonValue::String(listener.bind_addr.clone()),
                );
                object.insert("explicit".to_string(), JsonValue::Bool(listener.explicit));
                object.insert(
                    "reason".to_string(),
                    JsonValue::String(listener.reason.clone()),
                );
                JsonValue::Object(object)
            })
            .collect();
        let mut object = Map::new();
        object.insert("active".to_string(), JsonValue::Array(active));
        object.insert("failed".to_string(), JsonValue::Array(failed));
        JsonValue::Object(object)
    }
    fn handle_grpc_discovery(&self) -> HttpResponse {
        let mut methods = Map::new();
        methods.insert(
            "query".to_string(),
            JsonValue::String("reddb.v1.RedDB/Query".to_string()),
        );
        methods.insert(
            "batch_query".to_string(),
            JsonValue::String("reddb.v1.RedDB/BatchQuery".to_string()),
        );
        methods.insert(
            "health".to_string(),
            JsonValue::String("reddb.v1.RedDB/Health".to_string()),
        );
        methods.insert(
            "prepare".to_string(),
            JsonValue::String("reddb.v1.RedDB/Prepare".to_string()),
        );
        methods.insert(
            "execute_prepared".to_string(),
            JsonValue::String("reddb.v1.RedDB/ExecutePrepared".to_string()),
        );
        let mut examples = Map::new();
        examples.insert(
            "query".to_string(),
            JsonValue::String(
                "grpcurl -plaintext -d '{\"query\":\"SELECT 1\"}' 127.0.0.1:5000 reddb.v1.RedDB/Query"
                    .to_string(),
            ),
        );
        examples.insert(
            "query_with_params".to_string(),
            JsonValue::String(
                "grpcurl -plaintext -d '{\"query\":\"SELECT $1 AS value\",\"params\":[{\"intValue\":42}]}' 127.0.0.1:5000 reddb.v1.RedDB/Query"
                    .to_string(),
            ),
        );
        examples.insert(
            "health".to_string(),
            JsonValue::String(
                "grpcurl -plaintext -d '{}' 127.0.0.1:5000 reddb.v1.RedDB/Health".to_string(),
            ),
        );
        let mut object = Map::new();
        object.insert("ok".to_string(), JsonValue::Bool(true));
        object.insert(
            "service".to_string(),
            JsonValue::String("reddb.v1.RedDB".to_string()),
        );
        object.insert(
            "package".to_string(),
            JsonValue::String("reddb.v1".to_string()),
        );
        object.insert(
            "proto".to_string(),
            JsonValue::String("crates/reddb-grpc-proto/proto/reddb.proto".to_string()),
        );
        object.insert("methods".to_string(), JsonValue::Object(methods));
        object.insert("examples".to_string(), JsonValue::Object(examples));
        object.insert(
            "transport_listeners".to_string(),
            self.transport_readiness_json(),
        );
        object.insert(
            "hint".to_string(),
            JsonValue::String(
                "If grpcurl cannot list services, pass the proto file with -import-path crates/reddb-grpc-proto/proto -proto reddb.proto."
                    .to_string(),
            ),
        );
        json_response(200, JsonValue::Object(object))
    }
    fn handle_query_contract(&self) -> HttpResponse {
        let mut examples = Map::new();
        examples.insert(
            "raw_sql".to_string(),
            JsonValue::String("curl -sS http://127.0.0.1:5000/query -d 'SELECT 1'".to_string()),
        );
        examples.insert(
            "json_query".to_string(),
            JsonValue::String(
                "curl -sS http://127.0.0.1:5000/query -H 'content-type: application/json' -d '{\"query\":\"SELECT 1\"}'"
                    .to_string(),
            ),
        );
        examples.insert(
            "json_query_with_params".to_string(),
            JsonValue::String(
                "curl -sS http://127.0.0.1:5000/query -H 'content-type: application/json' -d '{\"query\":\"SELECT $1 AS value\",\"params\":[42]}'"
                    .to_string(),
            ),
        );
        let mut request_body = Map::new();
        request_body.insert(
            "query".to_string(),
            JsonValue::String("required string".to_string()),
        );
        request_body.insert(
            "params".to_string(),
            JsonValue::String("optional array".to_string()),
        );
        let mut response_shape = Map::new();
        response_shape.insert(
            "columns".to_string(),
            JsonValue::String("projected column names".to_string()),
        );
        response_shape.insert(
            "records[].values".to_string(),
            JsonValue::String("only projected values".to_string()),
        );
        response_shape.insert(
            "records[].meta".to_string(),
            JsonValue::String("internal metadata when present".to_string()),
        );
        let mut object = Map::new();
        object.insert("ok".to_string(), JsonValue::Bool(false));
        object.insert(
            "code".to_string(),
            JsonValue::String("method_not_allowed".to_string()),
        );
        object.insert(
            "message".to_string(),
            JsonValue::String("/query accepts POST requests".to_string()),
        );
        object.insert(
            "hint".to_string(),
            JsonValue::String(
                "Send raw SQL in the body, or JSON with a string 'query' field.".to_string(),
            ),
        );
        object.insert("method".to_string(), JsonValue::String("POST".to_string()));
        object.insert("path".to_string(), JsonValue::String("/query".to_string()));
        object.insert("request_body".to_string(), JsonValue::Object(request_body));
        object.insert(
            "response_shape".to_string(),
            JsonValue::Object(response_shape),
        );
        object.insert("examples".to_string(), JsonValue::Object(examples));
        object.insert(
            "docs".to_string(),
            JsonValue::String("https://reddb.io/docs/query".to_string()),
        );
        json_response(405, JsonValue::Object(object))
            .with_header("Allow", http::HeaderValue::from_static("POST"))
    }
    fn handle_root_discovery(&self) -> HttpResponse {
        let mut endpoints = Map::new();
        endpoints.insert(
            "health".to_string(),
            JsonValue::String("GET /health".to_string()),
        );
        endpoints.insert(
            "ready".to_string(),
            JsonValue::String("GET /ready".to_string()),
        );
        endpoints.insert(
            "query".to_string(),
            JsonValue::String("POST /query".to_string()),
        );
        endpoints.insert(
            "query_readiness".to_string(),
            JsonValue::String("GET /ready/query".to_string()),
        );
        endpoints.insert(
            "catalog".to_string(),
            JsonValue::String("GET /catalog".to_string()),
        );
        endpoints.insert(
            "deployment_profiles".to_string(),
            JsonValue::String("GET /deployment/profiles".to_string()),
        );
        let mut examples = Map::new();
        examples.insert(
            "http_raw_sql".to_string(),
            JsonValue::String("curl -sS http://127.0.0.1:5000/query -d 'SELECT 1'".to_string()),
        );
        examples.insert(
            "http_json_query".to_string(),
            JsonValue::String(
                "curl -sS http://127.0.0.1:5000/query -H 'content-type: application/json' -d '{\"query\":\"SELECT 1\"}'"
                    .to_string(),
            ),
        );
        examples.insert(
            "http_json_query_with_params".to_string(),
            JsonValue::String(
                "curl -sS http://127.0.0.1:5000/query -H 'content-type: application/json' -d '{\"query\":\"SELECT $1 AS value\",\"params\":[42]}'"
                    .to_string(),
            ),
        );
        let mut object = Map::new();
        object.insert("ok".to_string(), JsonValue::Bool(true));
        object.insert(
            "service".to_string(),
            JsonValue::String("reddb".to_string()),
        );
        object.insert(
            "version".to_string(),
            JsonValue::String(env!("CARGO_PKG_VERSION").to_string()),
        );
        object.insert("endpoints".to_string(), JsonValue::Object(endpoints));
        object.insert("examples".to_string(), JsonValue::Object(examples));
        object.insert(
            "docs".to_string(),
            JsonValue::String("https://reddb.io/docs".to_string()),
        );
        object.insert(
            "transport_listeners".to_string(),
            self.transport_readiness_json(),
        );
        json_response(200, JsonValue::Object(object))
    }
    fn health_json_with_transport(&self, report: &HealthReport) -> JsonValue {
        let mut value = crate::presentation::ops_json::health_json(report);
        if let JsonValue::Object(ref mut object) = value {
            object.insert(
                "transport_listeners".to_string(),
                self.transport_readiness_json(),
            );
        }
        value
    }
    pub fn serve(&self) -> io::Result<()> {
        let listener = TcpListener::bind(&self.options.bind_addr)?;
        self.serve_on(listener)
    }
    pub fn serve_on(&self, listener: TcpListener) -> io::Result<()> {
        let runtime = axum_edge::build_edge_runtime()?;
        runtime.block_on(
            self.clone()
                .serve_edge_on_std(listener, HttpTransport::Http),
        )
    }
    pub fn serve_one_on(&self, listener: TcpListener) -> io::Result<()> {
        let runtime = axum_edge::build_background_edge_runtime()?;
        let server = self.clone();
        runtime.block_on(async move {
            listener.set_nonblocking(true)?;
            let listener = tokio::net::TcpListener::from_std(listener)?;
            let (stream, _peer) = listener.accept().await?;
            server.serve_edge_one(stream).await;
            Ok(())
        })
    }
    pub fn serve_in_background(&self) -> thread::JoinHandle<io::Result<()>> {
        let server = self.clone();
        thread::spawn(move || server.serve())
    }
    pub fn serve_in_background_on(
        &self,
        listener: TcpListener,
    ) -> thread::JoinHandle<io::Result<()>> {
        let server = self.clone();
        thread::spawn(move || {
            let runtime = axum_edge::build_background_edge_runtime()?;
            runtime.block_on(server.serve_edge_on_std(listener, HttpTransport::Http))
        })
    }
    #[doc(hidden)]
    pub fn serve_in_background_stoppable_on(&self, listener: TcpListener) -> StoppableHttpServer {
        let server = self.clone();
        let buffered_pool = Arc::clone(&server.buffered_pool);
        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
        let join = thread::spawn(move || {
            let runtime = axum_edge::build_background_edge_runtime()?;
            let result = runtime.block_on(server.serve_edge_until_shutdown_on_std(
                listener,
                HttpTransport::Http,
                shutdown_rx,
            ));
            runtime.shutdown_timeout(Duration::from_secs(2));
            let deadline = Instant::now() + Duration::from_secs(2);
            let mut pool = buffered_pool;
            loop {
                match Arc::try_unwrap(pool) {
                    Ok(owned) => {
                        owned.shutdown_timeout(Duration::from_secs(2));
                        break;
                    }
                    Err(shared) if Instant::now() < deadline => {
                        pool = shared;
                        thread::sleep(Duration::from_millis(5));
                    }
                    Err(shared) => {
                        drop(shared);
                        break;
                    }
                }
            }
            result
        });
        StoppableHttpServer {
            shutdown: Some(shutdown_tx),
            join: Some(join),
        }
    }
    pub fn serve_tls(&self, tls_config: std::sync::Arc<rustls::ServerConfig>) -> io::Result<()> {
        let listener = TcpListener::bind(&self.options.bind_addr)?;
        self.serve_tls_on(listener, tls_config)
    }
    pub fn serve_tls_on(
        &self,
        listener: TcpListener,
        tls_config: std::sync::Arc<rustls::ServerConfig>,
    ) -> io::Result<()> {
        let runtime = axum_edge::build_edge_runtime()?;
        let acceptor = axum_edge::tls_acceptor(tls_config);
        runtime.block_on(self.clone().serve_edge_tls_on_std(
            listener,
            acceptor,
            HttpTransport::Https,
        ))
    }
    pub fn serve_tls_in_background(
        &self,
        tls_config: std::sync::Arc<rustls::ServerConfig>,
    ) -> thread::JoinHandle<io::Result<()>> {
        let server = self.clone();
        thread::spawn(move || server.serve_tls(tls_config))
    }
    pub fn serve_tls_in_background_on(
        &self,
        listener: TcpListener,
        tls_config: std::sync::Arc<rustls::ServerConfig>,
    ) -> thread::JoinHandle<io::Result<()>> {
        let server = self.clone();
        thread::spawn(move || {
            let runtime = axum_edge::build_background_edge_runtime()?;
            let acceptor = axum_edge::tls_acceptor(tls_config);
            runtime.block_on(server.serve_edge_tls_on_std(listener, acceptor, HttpTransport::Https))
        })
    }
    fn handle_connection(&self, stream: TcpStream) -> io::Result<()> {
        let started = Instant::now();
        let result = self.handle_connection_inner(stream);
        let elapsed = started.elapsed().as_secs_f64();
        self.http_metrics
            .record_duration(HttpTransport::Http, elapsed);
        result
    }
    fn handle_connection_inner(&self, mut stream: TcpStream) -> io::Result<()> {
        stream.set_read_timeout(Some(Duration::from_millis(self.options.read_timeout_ms)))?;
        stream.set_write_timeout(Some(Duration::from_millis(self.options.write_timeout_ms)))?;
        let deadline = HandlerDeadline::arm(Arc::clone(&self.handler_clock), self.handler_timeout);
        let request = HttpRequest::read_from(&mut stream, self.options.max_body_bytes)?;
        if deadline.expired() {
            self.http_metrics
                .record_reject(HttpTransport::Http, HttpRejectReason::HandlerTimeout);
            Self::write_handler_timeout_503(&mut stream);
            return Ok(());
        }
        if self.try_route_streaming(&request, &mut stream)? {
            return Ok(());
        }
        let response = self.route(request);
        self.apply_test_slow_inject();
        if deadline.expired() {
            self.http_metrics
                .record_reject(HttpTransport::Http, HttpRejectReason::HandlerTimeout);
            Self::write_handler_timeout_503(&mut stream);
            return Ok(());
        }
        response.write_to(&mut stream)?;
        stream.flush()?;
        Ok(())
    }
    fn write_handler_timeout_503<S: Write>(stream: &mut S) {
        const RESPONSE: &[u8] = b"HTTP/1.1 503 Service Unavailable\r\n\
            Connection: close\r\n\
            Content-Length: 0\r\n\
            \r\n";
        let _ = stream.write_all(RESPONSE);
        let _ = stream.flush();
    }
}

#[cfg(test)]
mod shared_execution_budget_tests {
    use super::*;

    #[test]
    fn default_http_limits_keep_the_runtime_budget_in_use() {
        let runtime = RedDBRuntime::in_memory().unwrap();
        let gate = runtime.execution_admission();
        let permit = gate.try_acquire_classified(true).unwrap();
        let mut limits = HttpLimitsResolved::from_tuning_plan(&runtime.auto_tuning_plan());
        limits.handler_timeout_ms = 500;
        let http = RedDBServer::new(runtime.clone()).with_http_limits(limits);
        assert_eq!(
            runtime.execution_queue_timeout(),
            Duration::from_millis(500)
        );
        assert_eq!(http.http_execution_active(), 1);
        assert_eq!(runtime.execution_admission().active(), 1);
        drop(permit);
        assert_eq!(http.http_execution_active(), 0);
    }

    #[test]
    fn additional_listeners_share_the_configured_execution_limit() {
        let runtime = RedDBRuntime::in_memory().unwrap();
        let mut limits = HttpLimitsResolved::from_tuning_plan(&runtime.auto_tuning_plan());
        limits.execution_workers = 1;
        limits.max_handlers = 3;
        limits.handler_timeout_ms = 500;
        let http = RedDBServer::new(runtime.clone()).with_http_limits(limits);
        let permit = http
            .execution_admission()
            .try_acquire_classified(true)
            .unwrap();
        limits.execution_workers = 4;
        limits.max_handlers = 10;
        limits.handler_timeout_ms = 750;
        let https = RedDBServer::new(runtime.clone()).with_http_limits(limits);
        assert_eq!(https.http_execution_workers(), 4);
        assert_eq!(https.execution_admission().active_max(), 1);
        assert!(https
            .execution_admission()
            .try_acquire_classified(true)
            .is_none());
        for surface in [ServerSurface::AdminOnly, ServerSurface::MetricsOnly] {
            let listener = RedDBServer::with_options(
                runtime.clone(),
                ServerOptions {
                    surface,
                    ..ServerOptions::default()
                },
            );
            assert_eq!(listener.http_execution_workers(), 1);
            assert_eq!(listener.http_execution_active(), 1);
        }
        let gate = runtime.execution_admission();
        assert_eq!(gate.queued_max(), 2);
        assert_eq!(
            runtime.execution_queue_timeout(),
            Duration::from_millis(500)
        );
        assert!(gate.try_acquire_classified(true).is_none());
        drop(permit);
        assert!(gate.try_acquire_classified(true).is_some());
    }

    #[test]
    fn transaction_and_pre_auth_permits_prevent_execution_budget_resize() {
        let runtime = RedDBRuntime::in_memory().unwrap();
        let http = RedDBServer::new(runtime.clone()).with_http_execution_workers(1);
        let transaction = runtime
            .execution_admission()
            .transaction_gate()
            .try_acquire()
            .unwrap();
        let http = http.with_http_execution_workers(2);
        assert_eq!(runtime.execution_admission().active_max(), 1);
        drop(transaction);

        let login = runtime
            .execution_admission()
            .pre_auth()
            .try_acquire()
            .unwrap();
        let http = http.with_http_execution_workers(2);
        assert_eq!(runtime.execution_admission().active_max(), 1);
        drop(login);
        let http = http.with_http_execution_workers(2);
        assert_eq!(http.execution_admission().active_max(), 2);
    }

    #[test]
    fn a_single_builder_can_resize_until_the_budget_is_shared() {
        let runtime = RedDBRuntime::in_memory().unwrap();
        let http = RedDBServer::new(runtime.clone())
            .with_http_execution_workers(3)
            .with_http_execution_workers(1);
        assert_eq!(runtime.execution_admission().active_max(), 1);
        let peer = http.clone().with_http_execution_workers(2);
        assert_eq!(peer.execution_admission().active_max(), 1);
        drop(peer);
        let permit = http
            .execution_admission()
            .try_acquire_classified(true)
            .unwrap();
        let http = http.with_http_execution_workers(2);
        assert_eq!(http.execution_admission().active(), 1);
        assert_eq!(runtime.execution_admission().active_max(), 1);
        drop(permit);
        let http = http.with_http_execution_workers(2);
        assert_eq!(http.execution_admission().active_max(), 2);
        assert_eq!(runtime.execution_admission().active_max(), 2);
    }
}

#[cfg(test)]
mod b84_server_tests {
    use super::*;
    use crate::runtime::query_exec::dashboard_dedupe::DASHBOARD_DEDUPE_MODE_CONFIG_KEY;
    use crate::transport::execution_admission::{
        ANALYTICS_MAX_CONCURRENCY_CONFIG_KEY, OLTP_RESERVED_SLOTS_CONFIG_KEY,
    };
    fn metrics_text(server: &RedDBServer) -> String {
        let resp = server.handle_metrics();
        assert_eq!(resp.status, 200);
        String::from_utf8(resp.body.to_vec()).expect("utf8 metrics")
    }
    fn parse_prom_u64(metrics: &str, name: &str) -> u64 {
        metrics
            .lines()
            .find_map(|line| {
                let rest = line.strip_prefix(name)?;
                let val = rest.strip_prefix(' ')?;
                val.trim().parse::<u64>().ok()
            })
            .unwrap_or_else(|| panic!("metric '{name}' not found in /metrics output"))
    }
    #[test]
    fn b84_server_restart_preserves_admission_reserve_and_dashboard_dedupe_in_metrics() {
        let dir = tempfile::tempdir().expect("tempdir");
        let db_path = dir.path().join("b84_server_restart.rdb");
        let make_opts = || RedDBOptions::persistent(&db_path).with_memory_budget(64 * 1024 * 1024);
        {
            let rt = RedDBRuntime::with_options(make_opts()).expect("open runtime");
            let server = RedDBServer::with_options(rt, ServerOptions::default())
                .with_http_limiter_cap(32)
                .with_http_execution_workers(8);
            server.runtime.exec(&format!(
                "SET CONFIG {ANALYTICS_MAX_CONCURRENCY_CONFIG_KEY} = 2"
            ));
            server
                .runtime
                .exec(&format!("SET CONFIG {OLTP_RESERVED_SLOTS_CONFIG_KEY} = 1"));
            server.runtime.exec(&format!(
                "SET CONFIG {DASHBOARD_DEDUPE_MODE_CONFIG_KEY} = 'enabled'"
            ));
            let body = metrics_text(&server);
            assert_eq!(
                parse_prom_u64(&body, "reddb_execution_admission_analytics_reserve_enabled"),
                1
            );
            assert_eq!(
                parse_prom_u64(
                    &body,
                    "reddb_execution_admission_analytics_max_concurrency_config"
                ),
                2
            );
            assert_eq!(
                parse_prom_u64(
                    &body,
                    "reddb_execution_admission_oltp_reserved_slots_config"
                ),
                1
            );
            assert_eq!(parse_prom_u64(&body, "reddb_dashboard_dedupe_mode"), 2);
            server.runtime.checkpoint().expect("checkpoint");
        }
        let rt = RedDBRuntime::with_options(make_opts()).expect("reopen runtime");
        let server = RedDBServer::with_options(rt, ServerOptions::default());
        let body_after_with_options = metrics_text(&server);
        assert_eq!(
            parse_prom_u64(&body_after_with_options, "reddb_dashboard_dedupe_mode"),
            2,
            "RedDBServer::with_options must preserve persisted dashboard_dedupe mode"
        );
        if server.http_execution_workers() >= 2 {
            assert_eq!(
                parse_prom_u64(
                    &body_after_with_options,
                    "reddb_execution_admission_analytics_max_concurrency_config"
                ),
                2,
                "RedDBServer::with_options must preserve persisted analytics_max_concurrency"
            );
            assert_eq!(
                parse_prom_u64(
                    &body_after_with_options,
                    "reddb_execution_admission_oltp_reserved_slots_config"
                ),
                1,
                "RedDBServer::with_options must preserve persisted oltp_reserved_slots"
            );
        }
        let mut limits = HttpLimitsResolved::from_tuning_plan(&server.runtime.auto_tuning_plan());
        limits.max_handlers = 32;
        limits.execution_workers = 8;
        let server = server
            .with_http_limits(limits)
            .with_http_limiter_cap(24)
            .with_http_execution_workers(6);
        let body_after_builders = metrics_text(&server);
        assert_eq!(
            parse_prom_u64(
                &body_after_builders,
                "reddb_execution_admission_analytics_reserve_enabled"
            ),
            1
        );
        assert_eq!(
            parse_prom_u64(
                &body_after_builders,
                "reddb_execution_admission_analytics_max_concurrency_config"
            ),
            2
        );
        assert_eq!(
            parse_prom_u64(
                &body_after_builders,
                "reddb_execution_admission_oltp_reserved_slots_config"
            ),
            1
        );
        assert_eq!(
            parse_prom_u64(&body_after_builders, "reddb_dashboard_dedupe_mode"),
            2
        );
        server.runtime.exec(&format!(
            "SET CONFIG {ANALYTICS_MAX_CONCURRENCY_CONFIG_KEY} = 3"
        ));
        server
            .runtime
            .exec(&format!("SET CONFIG {OLTP_RESERVED_SLOTS_CONFIG_KEY} = 2"));
        server.runtime.exec(&format!(
            "SET CONFIG {DASHBOARD_DEDUPE_MODE_CONFIG_KEY} = 'shadow'"
        ));
        let body_live = metrics_text(&server);
        assert_eq!(
            parse_prom_u64(
                &body_live,
                "reddb_execution_admission_analytics_max_concurrency_config"
            ),
            3
        );
        assert_eq!(
            parse_prom_u64(
                &body_live,
                "reddb_execution_admission_oltp_reserved_slots_config"
            ),
            2
        );
        assert_eq!(parse_prom_u64(&body_live, "reddb_dashboard_dedupe_mode"), 1);
    }
    #[test]
    fn b84_server_builder_clamps_policy_on_shrink_and_preserves_dedupe() {
        let rt = RedDBRuntime::in_memory().expect("in-memory runtime");
        let server = RedDBServer::with_options(rt, ServerOptions::default())
            .with_http_limiter_cap(16)
            .with_http_execution_workers(6);
        server.runtime.exec(&format!(
            "SET CONFIG {ANALYTICS_MAX_CONCURRENCY_CONFIG_KEY} = 4"
        ));
        server
            .runtime
            .exec(&format!("SET CONFIG {OLTP_RESERVED_SLOTS_CONFIG_KEY} = 3"));
        server.runtime.exec(&format!(
            "SET CONFIG {DASHBOARD_DEDUPE_MODE_CONFIG_KEY} = 'enabled'"
        ));
        let server = server.with_http_execution_workers(2);
        let body = metrics_text(&server);
        assert_eq!(
            parse_prom_u64(
                &body,
                "reddb_execution_admission_analytics_max_concurrency_config"
            ),
            2
        );
        assert_eq!(
            parse_prom_u64(
                &body,
                "reddb_execution_admission_oltp_reserved_slots_config"
            ),
            1
        );
        assert_eq!(parse_prom_u64(&body, "reddb_dashboard_dedupe_mode"), 2);
    }
}
