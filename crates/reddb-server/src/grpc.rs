pub(crate) use crate::application::json_input::{
    json_bool_field, json_f32_field, json_string_field, json_usize_field,
};
pub(crate) use crate::application::{
    AdminUseCases, CreateEdgeInput, CreateEntityOutput, CreateNodeGraphLinkInput, CreateNodeInput,
    CreateNodeTableLinkInput, CreateRowInput, CreateVectorInput, DeleteEntityInput, EntityUseCases,
    ExplainQueryInput, GraphCentralityInput, GraphClusteringInput, GraphCommunitiesInput,
    GraphComponentsInput, GraphCyclesInput, GraphHitsInput, GraphNeighborhoodInput,
    GraphPersonalizedPageRankInput, GraphShortestPathInput, GraphTopologicalSortInput,
    GraphTraversalInput, GraphUseCases, InspectNativeArtifactInput, NativeUseCases,
    PatchEntityInput, SearchHybridInput, SearchIvfInput, SearchSimilarInput, SearchTextInput,
};
use std::collections::BTreeMap;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use crate::api::{RedDBOptions, RedDBResult};
use crate::auth::middleware::{check_permission, AuthResult, AuthSource};
use crate::auth::store::AuthStore;
use crate::auth::Role;
use crate::health::{HealthProvider, HealthState};
use crate::json::{
    from_str as json_from_str, to_string as json_to_string, Map, Value as JsonValue,
};
use crate::runtime::query_request::{
    ParamValue, PreparedId, PreparedRegistry, QueryRequest as RuntimeQueryRequest,
    QueryRequestExecutor,
};
use crate::runtime::{
    RedDBRuntime, RuntimeFilter, RuntimeFilterValue, RuntimeGraphCentralityAlgorithm,
    RuntimeGraphCentralityResult, RuntimeGraphClusteringResult, RuntimeGraphCommunityAlgorithm,
    RuntimeGraphCommunityResult, RuntimeGraphComponentsMode, RuntimeGraphComponentsResult,
    RuntimeGraphCyclesResult, RuntimeGraphDirection, RuntimeGraphHitsResult,
    RuntimeGraphNeighborhoodResult, RuntimeGraphPathAlgorithm, RuntimeGraphPathResult,
    RuntimeGraphPattern, RuntimeGraphProjection, RuntimeGraphTopologicalSortResult,
    RuntimeGraphTraversalResult, RuntimeGraphTraversalStrategy, RuntimeIvfSearchResult,
    RuntimeQueryResult, RuntimeQueryWeights, RuntimeStats, ScanPage,
};
use crate::server::handlers_auth::{
    api_key_deadline, create_api_key_for, create_user_for, delete_user_for, revoke_api_key_for,
    AccountCaller, AuthCaller,
};
use crate::storage::unified::devx::refs::{NodeRef, TableRef};
use crate::storage::unified::{Metadata, MetadataValue};
use crate::storage::{EntityData, EntityId, UnifiedEntity};
use crate::transport::ingress_connection::IngressConnection;
use prost::Message;
use reddb_types::Value;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::metadata::MetadataMap;
use tonic::transport::server::{Connected, TcpConnectInfo};
use tonic::{Request, Response, Status};

// gRPC protobuf types and tonic stubs live in the standalone
// `reddb-grpc-proto` crate so `reddb-server` and `reddb-client`
// can both consume them without a dependency cycle. We expose
// them under the legacy `proto` module path so existing
// `crate::grpc::proto::…` imports keep resolving.
pub use reddb_grpc_proto as proto;

/// The CLI asks only whether this listener can process a request. Ordinary
/// Health and Ready calls still report the state of the database.
pub(crate) const HEALTH_PROBE: &str = "x-reddb-health-probe";

use proto::red_db_server::{RedDb, RedDbServer};
use proto::{
    ask_stream_event, AskAnswerToken, AskReply, AskRequest, AskSources, AskStreamEvent,
    BatchInsertChunk, BatchInsertReply, BatchQueryReply, BatchQueryRequest, BulkEntityReply,
    CausalQueryReply, CausalQueryRequest, Citation, CollectionRequest, CollectionsReply,
    DeleteEntityRequest, DeploymentProfileRequest, Empty, EntityReply, ExecutePreparedRequest,
    ExportRequest, GraphProjectionUpsertRequest, HealthReply, IndexNameRequest, IndexToggleRequest,
    JsonBulkCreateRequest, JsonCreateRequest, JsonPayloadRequest, KvWatchEvent, KvWatchRequest,
    ManifestRequest, OperationReply, PayloadReply, PrepareQueryReply, PrepareQueryRequest,
    QueryReply, QueryRequest, QueryValue, ScanEntity, ScanReply, ScanRequest, StatsReply,
    TopologyReply, TopologyRequest, TypedCreateRowRequest, UpdateEntityRequest, Validation,
    ValidationItem, WalCatchup as GrpcWalCatchup, WalStreamChunk as GrpcWalStreamChunk,
    WalStreamRecord as GrpcWalStreamRecord, WalStreamRequest as GrpcWalStreamRequest,
};

pub(crate) mod catalog_dispatch;
pub(crate) mod control_support;
mod entity_ops;
mod input_support;
pub(crate) mod scan_json;
pub mod supervisor_service;

pub use supervisor_service::{GrpcSupervisorService, WitnessGrpcServer};

use self::catalog_dispatch::*;
use self::control_support::*;
use self::entity_ops::*;
use self::input_support::*;
use self::scan_json::*;

impl Connected for IngressConnection {
    type ConnectInfo = TcpConnectInfo;

    fn connect_info(&self) -> Self::ConnectInfo {
        self.stream.connect_info()
    }
}

#[derive(Debug, Clone)]
pub struct GrpcServerOptions {
    pub bind_addr: String,
    /// Optional TLS configuration. When set the server terminates
    /// TLS for inbound gRPC traffic via `tonic::transport::ServerTlsConfig`.
    /// When `None`, the listener stays plaintext (back-compat for
    /// loopback / sidecar deployments where a sidecar terminates TLS).
    pub tls: Option<GrpcTlsOptions>,
}

/// PEM-encoded TLS material for gRPC's tonic-rustls server.
///
/// The server identity is required (cert + key); the optional
/// client-CA enables mTLS — when present, tonic verifies and
/// requires a client cert chain that anchors at this CA bundle.
#[derive(Debug, Clone)]
pub struct GrpcTlsOptions {
    /// PEM bytes for the server certificate chain (leaf first).
    pub cert_pem: Vec<u8>,
    /// PEM bytes for the server private key (PKCS#8 / SEC1 / RSA).
    pub key_pem: Vec<u8>,
    /// Optional PEM bytes for the trust anchor used to verify
    /// client certificates. When `Some(_)`, the server requires
    /// every client to present a cert that chains to this CA;
    /// when `None`, the server runs one-way TLS only.
    pub client_ca_pem: Option<Vec<u8>>,
}

impl GrpcTlsOptions {
    /// Build a `tonic` `ServerTlsConfig` from PEM bytes, applying
    /// rustls defaults (TLS 1.2 + 1.3 — older versions are not
    /// negotiable on tokio-rustls 0.26).
    pub fn to_tonic_config(
        &self,
    ) -> Result<tonic::transport::ServerTlsConfig, Box<dyn std::error::Error>> {
        // With both providers linked, tonic cannot infer a default for a
        // gRPC-only process. Keep its existing ring default unless an embedder
        // already installed a provider.
        #[cfg(feature = "http-tls-pq")]
        let _ = rustls::crypto::ring::default_provider().install_default();

        let identity = tonic::transport::Identity::from_pem(&self.cert_pem, &self.key_pem);
        let mut cfg = tonic::transport::ServerTlsConfig::new().identity(identity);
        if let Some(ca_pem) = &self.client_ca_pem {
            cfg = cfg.client_ca_root(tonic::transport::Certificate::from_pem(ca_pem));
        }
        Ok(cfg)
    }
}

/// Per-connection ceiling on concurrent HTTP/2 streams. tonic's default is
/// unbounded, so one connection could open arbitrarily many RPCs.
const GRPC_MAX_CONCURRENT_STREAMS: u32 = 256;

/// Ceiling on concurrent in-flight requests per connection, mirroring the
/// HTTP edge's in-flight cap.
const GRPC_CONCURRENCY_LIMIT_PER_CONNECTION: usize = 256;

/// Keepalive ping cadence and reply grace. Without these a half-open
/// connection is only reclaimed when the OS notices.
const GRPC_KEEPALIVE_INTERVAL: std::time::Duration = std::time::Duration::from_secs(60);
const GRPC_KEEPALIVE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(20);

/// The gRPC listener had no timeouts and no concurrency ceiling: a peer could
/// open a connection, never finish a request, and hold server resources
/// indefinitely, or open unbounded concurrent streams on one connection.
/// Every `serve*` entry point builds through here so the three of them cannot
/// drift apart.
fn configured_transport_builder() -> tonic::transport::Server {
    tonic::transport::Server::builder()
        .max_concurrent_streams(Some(GRPC_MAX_CONCURRENT_STREAMS))
        .concurrency_limit_per_connection(GRPC_CONCURRENCY_LIMIT_PER_CONNECTION)
        .initial_connection_window_size(Some(16 * 1024 * 1024))
        .initial_stream_window_size(Some(4 * 1024 * 1024))
        .tcp_nodelay(true)
        .http2_keepalive_interval(Some(GRPC_KEEPALIVE_INTERVAL))
        .http2_keepalive_timeout(Some(GRPC_KEEPALIVE_TIMEOUT))
}

impl Default for GrpcServerOptions {
    fn default() -> Self {
        Self {
            bind_addr: "127.0.0.1:55055".to_string(),
            tls: None,
        }
    }
}

#[derive(Clone)]
pub struct RedDBGrpcServer {
    runtime: RedDBRuntime,
    options: GrpcServerOptions,
    auth_store: Arc<AuthStore>,
    prepared_registry: Arc<PreparedRegistry>,
    /// Optional OAuth/OIDC JWT validator. When set, the gRPC
    /// interceptor validates JWT-shaped bearers against the issuer's
    /// JWKS *before* attempting `AuthStore` session/api-key lookups.
    /// Build externally via `crate::auth::OAuthValidator::with_verifier`
    /// and attach with [`Self::with_oauth_validator`].
    oauth_validator: Option<Arc<crate::auth::OAuthValidator>>,
    /// Optional control-plane supervisor mounted alongside `RedDbServer` on
    /// the same gRPC listener (`reddb.supervisor.v1.RedDbSupervisor`).
    supervisor: Option<Arc<crate::replication::supervisor::SupervisorNode>>,
}

impl RedDBGrpcServer {
    pub fn new(runtime: RedDBRuntime) -> Self {
        let auth_config = crate::auth::AuthConfig::default();
        let auth_store = Arc::new(AuthStore::new(auth_config));
        Self::with_options(runtime, GrpcServerOptions::default(), auth_store)
    }

    pub fn from_database_options(
        db_options: RedDBOptions,
        options: GrpcServerOptions,
    ) -> RedDBResult<Self> {
        // Create runtime first so we can access the pager for vault pages.
        let runtime = RedDBRuntime::with_options(db_options.clone())?;

        let auth_store = if db_options.auth.vault_enabled {
            // The vault stores its encrypted state in reserved pages inside
            // the main .rdb file.  Extract the pager reference from the
            // runtime's underlying store.
            let pager = runtime.db().store().pager().cloned().ok_or_else(|| {
                crate::api::RedDBError::Internal(
                    "vault requires a paged database (persistent mode)".into(),
                )
            })?;
            let store = AuthStore::with_vault(db_options.auth.clone(), pager)
                .map_err(|e| crate::api::RedDBError::Internal(e.to_string()))?;
            Arc::new(store)
        } else {
            Arc::new(AuthStore::new(db_options.auth.clone()))
        };
        auth_store.bootstrap_from_env();
        Ok(Self::with_options(runtime, options, auth_store))
    }

    pub fn with_options(
        runtime: RedDBRuntime,
        options: GrpcServerOptions,
        auth_store: Arc<AuthStore>,
    ) -> Self {
        // Inject the auth store into the runtime so that Value::Secret
        // auto-encrypt/decrypt can read the vault AES key.
        runtime.set_auth_store(Arc::clone(&auth_store));
        Self {
            runtime,
            options,
            auth_store,
            prepared_registry: Arc::new(PreparedRegistry::new()),
            oauth_validator: None,
            supervisor: None,
        }
    }

    /// Attach a live [`crate::replication::supervisor::SupervisorNode`] so this
    /// gRPC listener also mounts `reddb.supervisor.v1.RedDbSupervisor` and runs
    /// the background heartbeat/election/lease loop.
    pub fn with_supervisor(
        mut self,
        supervisor: Arc<crate::replication::supervisor::SupervisorNode>,
    ) -> Self {
        self.supervisor = Some(supervisor);
        self
    }

    pub fn supervisor(&self) -> Option<&Arc<crate::replication::supervisor::SupervisorNode>> {
        self.supervisor.as_ref()
    }

    /// Attach an externally-constructed OAuth/OIDC JWT validator. Once
    /// set, JWT-shaped bearer tokens (3-segment) on the
    /// `authorization` metadata are validated against the issuer's
    /// JWKS, expiry, audience, etc. Non-JWT bearers fall back to the
    /// `AuthStore` session/API-key path.
    pub fn with_oauth_validator(mut self, validator: Arc<crate::auth::OAuthValidator>) -> Self {
        self.oauth_validator = Some(validator);
        self
    }

    /// Inspect the active OAuth validator, when one is configured.
    pub fn oauth_validator(&self) -> Option<&Arc<crate::auth::OAuthValidator>> {
        self.oauth_validator.as_ref()
    }

    pub fn runtime(&self) -> &RedDBRuntime {
        &self.runtime
    }

    pub fn options(&self) -> &GrpcServerOptions {
        &self.options
    }

    pub fn auth_store(&self) -> &Arc<AuthStore> {
        &self.auth_store
    }

    pub(crate) fn with_listener_options(mut self, options: GrpcServerOptions) -> Self {
        self.options = options;
        self
    }

    fn grpc_runtime(&self) -> GrpcRuntime {
        GrpcRuntime {
            runtime: self.runtime.clone(),
            auth_store: self.auth_store.clone(),
            prepared_registry: Arc::clone(&self.prepared_registry),
            oauth_validator: self.oauth_validator.clone(),
        }
    }

    pub async fn serve(&self) -> Result<(), Box<dyn std::error::Error>> {
        let addr = self.options.bind_addr.parse()?;
        // Keep the socket options previously applied by tonic::Router::serve.
        let incoming = tonic::transport::server::TcpIncoming::bind(addr)?.with_nodelay(Some(true));
        self.serve_incoming(incoming).await
    }

    pub async fn serve_on(
        &self,
        listener: std::net::TcpListener,
    ) -> Result<(), Box<dyn std::error::Error>> {
        self.serve_on_with(listener, Vec::new()).await
    }

    /// Serve the connections in `kept` too. They were accepted earlier.
    pub(crate) async fn serve_on_with(
        &self,
        listener: std::net::TcpListener,
        kept: Vec<std::net::TcpStream>,
    ) -> Result<(), Box<dyn std::error::Error>> {
        use tokio_stream::StreamExt;

        listener.set_nonblocking(true)?;
        let listener = tokio::net::TcpListener::from_std(listener)?;
        let kept: Vec<_> = kept
            .into_iter()
            .filter_map(|stream| tokio::net::TcpStream::from_std(stream).ok())
            .map(Ok)
            .collect();
        self.serve_incoming(tokio_stream::iter(kept).chain(TcpListenerStream::new(listener)))
            .await
    }

    /// Serve the already-classified sockets delivered by the shared port.
    pub(crate) async fn serve_router_demux(
        &self,
        rx: tokio::sync::mpsc::Receiver<tokio::net::TcpStream>,
    ) -> Result<(), Box<dyn std::error::Error>> {
        use tokio_stream::StreamExt;
        self.serve_incoming(tokio_stream::wrappers::ReceiverStream::new(rx).map(Ok))
            .await
    }

    async fn serve_incoming(
        &self,
        incoming: impl tokio_stream::Stream<Item = std::io::Result<tokio::net::TcpStream>> + Send,
    ) -> Result<(), Box<dyn std::error::Error>> {
        use crate::runtime::node_load_telemetry::ConnectionTransport;
        use tokio_stream::StreamExt;

        let mut builder = configured_transport_builder();
        if let Some(tls) = &self.options.tls {
            log_grpc_tls_identity(tls);
            builder = builder.tls_config(tls.to_tonic_config()?)?;
        }
        let telemetry = Arc::clone(self.runtime.node_load_telemetry());
        telemetry.listen(ConnectionTransport::Grpc);
        let incoming = incoming.map(move |item| {
            item.map(|stream| {
                let _ = stream.set_nodelay(true);
                IngressConnection {
                    stream,
                    _connection: telemetry.accept(ConnectionTransport::Grpc),
                }
            })
        });
        if let Some(supervisor) = &self.supervisor {
            supervisor.start_background_loop(&tokio::runtime::Handle::current());
            builder
                .add_service(Self::configured_service(self.grpc_runtime()))
                .add_service(GrpcSupervisorService::new(Arc::clone(supervisor)).into_server())
                .serve_with_incoming(incoming)
                .await?;
        } else {
            builder
                .add_service(Self::configured_service(self.grpc_runtime()))
                .serve_with_incoming(incoming)
                .await?;
        }
        Ok(())
    }

    fn configured_service(runtime: GrpcRuntime) -> GrpcCatalogService {
        // Explicitly enable both reply codecs to preserve negotiation with
        // gzip-only clients as well as clients that advertise zstd.
        use tonic::codec::CompressionEncoding;
        let max_message = crate::transport::grpc_max_message_bytes();
        let service = RedDbServer::new(runtime.clone())
            .max_decoding_message_size(max_message)
            .max_encoding_message_size(max_message)
            .accept_compressed(CompressionEncoding::Zstd)
            .accept_compressed(CompressionEncoding::Gzip)
            .send_compressed(CompressionEncoding::Zstd)
            .send_compressed(CompressionEncoding::Gzip);
        GrpcCatalogService::new(service, runtime)
    }
}

#[derive(Clone)]
struct GrpcRuntime {
    runtime: RedDBRuntime,
    auth_store: Arc<AuthStore>,
    prepared_registry: Arc<PreparedRegistry>,
    /// OAuth/OIDC JWT validator built once from `auth_store.config().oauth`
    /// when the operator enables OAuth. `None` means JWT bearers fall
    /// back to the AuthStore lookup path.
    oauth_validator: Option<Arc<crate::auth::OAuthValidator>>,
}

#[derive(Clone)]
struct ResolvedGrpcAuth {
    result: AuthResult,
    identity: Option<(crate::auth::UserId, Role)>,
}

impl GrpcRuntime {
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
}

fn grpc_query_value_to_param_value(value: QueryValue) -> Result<ParamValue, Status> {
    use proto::query_value::Kind;

    match value
        .kind
        .ok_or_else(|| Status::invalid_argument("missing query param value"))?
    {
        Kind::NullValue(_) => Ok(ParamValue::Null),
        Kind::BoolValue(value) => Ok(ParamValue::Bool(value)),
        Kind::IntValue(value) => Ok(ParamValue::Int64(value)),
        Kind::FloatValue(value) => Ok(ParamValue::Float64(value)),
        Kind::TextValue(value) => Ok(ParamValue::Text(value)),
        Kind::BytesValue(value) => Ok(ParamValue::Bytes(value)),
        Kind::VectorValue(value) => Ok(ParamValue::Vector(value.values)),
        Kind::JsonValue(value) => crate::json::canonicalize_v1_owned(value.into_bytes())
            .map(ParamValue::Json)
            .map_err(|e| Status::invalid_argument(format!("json param parse error: {e}"))),
        Kind::TimestampValue(value) => Ok(ParamValue::Timestamp(value)),
        Kind::UuidValue(value) => {
            let bytes: [u8; 16] = value.try_into().map_err(|value: Vec<u8>| {
                Status::invalid_argument(format!(
                    "uuid param must be 16 bytes, got {}",
                    value.len()
                ))
            })?;
            Ok(ParamValue::Uuid(bytes))
        }
    }
}

/// RAII guard scoping the runtime's thread-local identity to one gRPC SQL
/// call. The catalog interceptor resolves the principal (`tenant/user` or
/// `user`) but the runtime gates read a thread-local; without installing it
/// every `Query`/`BatchQuery`/`ExecutePrepared` ran with enforcement off.
/// The executor is synchronous, so the thread-local holds for the call.
struct GrpcIdentityGuard {
    previous_identity: Option<(String, crate::auth::Role)>,
    previous_principal: Option<crate::auth::UserId>,
    previous_tenant: Option<String>,
    previous_anonymous: bool,
}

impl GrpcIdentityGuard {
    /// `auth_enabled`: a call without identity on a server whose auth store
    /// is enabled is an anonymous request, never trusted like an embedded
    /// call.
    fn install(
        identity: Option<(crate::auth::UserId, crate::auth::Role)>,
        auth_enabled: bool,
    ) -> Self {
        use crate::runtime::execution_context as ctx;
        let previous_anonymous = ctx::set_anonymous_request(identity.is_none() && auth_enabled);
        let previous_identity = ctx::current_auth_identity_for_audit();
        let previous_principal = ctx::current_auth_principal();
        let previous_tenant = ctx::current_tenant();
        match identity {
            Some((id, role)) => {
                match &id.tenant {
                    Some(tenant) => ctx::set_current_tenant(tenant.clone()),
                    None => ctx::clear_current_tenant(),
                }
                ctx::set_current_auth_principal(id, role);
            }
            None => {
                ctx::clear_current_auth_identity();
                ctx::clear_current_tenant();
            }
        }
        Self {
            previous_identity,
            previous_principal,
            previous_tenant,
            previous_anonymous,
        }
    }
}

impl Drop for GrpcIdentityGuard {
    fn drop(&mut self) {
        use crate::runtime::execution_context as ctx;
        ctx::set_anonymous_request(self.previous_anonymous);
        match (
            self.previous_principal.take(),
            self.previous_identity.take(),
        ) {
            (Some(principal), Some((_, role))) => ctx::set_current_auth_principal(principal, role),
            _ => ctx::clear_current_auth_identity(),
        }
        match self.previous_tenant.take() {
            Some(tenant) => ctx::set_current_tenant(tenant),
            None => ctx::clear_current_tenant(),
        }
    }
}

/// Resolve the `(UserId, Role)` a gRPC request executes as from the typed
/// dispatch context installed by the catalog interceptor.
fn grpc_request_identity<T>(
    request: &Request<T>,
) -> Option<(crate::auth::UserId, crate::auth::Role)> {
    request
        .extensions()
        .get::<catalog_dispatch::GrpcDispatchContext>()
        .and_then(|context| context.identity.clone())
}

async fn grpc_spawn_blocking<F, R>(runtime: &RedDBRuntime, f: F) -> Result<R, Status>
where
    F: FnOnce() -> R + Send + 'static,
    R: Send + 'static,
{
    grpc_spawn_blocking_admitted(runtime, &runtime.execution_admission(), f).await
}

async fn grpc_spawn_blocking_admitted<F, R>(
    runtime: &RedDBRuntime,
    admission: &crate::transport::execution_admission::ExecutionAdmission,
    f: F,
) -> Result<R, Status>
where
    F: FnOnce() -> R + Send + 'static,
    R: Send + 'static,
{
    use crate::transport::execution_admission::ExecutionAdmissionError;

    let permit =
        match tokio::time::timeout(runtime.execution_queue_timeout(), admission.acquire()).await {
            Ok(Ok(permit)) => permit,
            Ok(Err(ExecutionAdmissionError::QueueFull)) => {
                return Err(Status::resource_exhausted(
                    "execution_queue_full: engine execution queue is full",
                ))
            }
            Ok(Err(ExecutionAdmissionError::Closed)) => {
                return Err(Status::unavailable(
                    "execution_admission_closed: engine execution admission is unavailable",
                ))
            }
            Err(_) => {
                return Err(Status::deadline_exceeded(
                    "execution_queue_timeout: deadline expired while waiting to execute",
                ))
            }
        };
    let bundle = crate::runtime::execution_context::snapshot_bundle();
    let runtime = runtime.clone();
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        let _connection = crate::runtime::request_connection::RequestConnection::enter(&runtime);
        crate::runtime::execution_context::with_snapshot_bundle(&bundle, f)
    })
    .await
    .map_err(|error| Status::internal(format!("engine execution task failed: {error}")))
}

/// Call this after the last statement of a gRPC call, inside
/// [`grpc_spawn_blocking`].
fn refuse_open_transaction(runtime: &RedDBRuntime) -> Result<(), Status> {
    runtime
        .refuse_open_transaction()
        .map_err(|error| Status::failed_precondition(error.to_string()))
}

fn execute_grpc_query_request(
    runtime: &RedDBRuntime,
    prepared: &PreparedRegistry,
    identity: Option<(crate::auth::UserId, crate::auth::Role)>,
    query: String,
    params: Vec<QueryValue>,
    commit_policy: Option<crate::replication::CommitPolicy>,
) -> Result<crate::runtime::OwnedQueryResult, Status> {
    if query.trim().is_empty() {
        return Err(Status::invalid_argument("query field cannot be empty"));
    }
    let auth_enabled = runtime.auth_store().is_some_and(|store| store.is_enabled());
    let _identity = GrpcIdentityGuard::install(identity, auth_enabled);

    let params = params
        .into_iter()
        .map(grpc_query_value_to_param_value)
        .collect::<Result<Vec<_>, _>>()?;
    let mut request = RuntimeQueryRequest::sql(query, params);
    if let Some(commit_policy) = commit_policy {
        request = request.with_commit_policy(commit_policy);
    }
    QueryRequestExecutor::new(runtime, prepared)
        .execute(request)
        .map_err(grpc_query_request_error)
}

fn grpc_commit_policy_from_metadata(
    metadata: &MetadataMap,
) -> Result<Option<crate::replication::CommitPolicy>, Status> {
    let Some(value) = metadata.get("x-reddb-commit-policy") else {
        return Ok(None);
    };
    let value = value
        .to_str()
        .map_err(|_| Status::invalid_argument("x-reddb-commit-policy must be ascii"))?;
    crate::replication::CommitPolicy::parse_strict(value)
        .map(Some)
        .ok_or_else(|| Status::invalid_argument(format!("invalid commit policy '{value}'")))
}

fn grpc_json_bind_to_param_value(value: &str) -> Result<ParamValue, Status> {
    let value = json_from_str::<JsonValue>(value)
        .map_err(|error| Status::invalid_argument(format!("bind parse error: {error}")))?;
    Ok(match value {
        JsonValue::Null => ParamValue::Null,
        JsonValue::Bool(value) => ParamValue::Bool(value),
        JsonValue::Integer(value) => ParamValue::Int64(value),
        JsonValue::Number(value) => ParamValue::Float64(value),
        JsonValue::String(value) => ParamValue::Text(value),
        other => ParamValue::Text(json_to_string(&other).unwrap_or_default()),
    })
}

fn grpc_query_request_error(error: crate::api::RedDBError) -> Status {
    match error {
        crate::api::RedDBError::Query(message) if message.contains("not found or expired") => {
            Status::not_found(message)
        }
        crate::api::RedDBError::Query(message)
            if message == "prepared_needs_replan" || message == "prepared statements disabled" =>
        {
            Status::failed_precondition(message)
        }
        // Client-shaped request errors stay INVALID_ARGUMENT: seam bind
        // failures and commit-policy floor violations.
        crate::api::RedDBError::Query(message)
            if message.contains("prepared bind failed")
                || message.contains("weaker than resolved floor") =>
        {
            Status::invalid_argument(message)
        }
        crate::api::RedDBError::Validation { message, .. } => Status::invalid_argument(message),
        // Everything else keeps the pre-migration status surface: to_status
        // routes the ask_primary_sync_unavailable prefix to UNAVAILABLE and
        // generic Query errors to INTERNAL.
        other => to_status(other),
    }
}

#[cfg(test)]
mod grpc_query_value_tests {
    use super::*;
    use proto::query_value::Kind;

    #[test]
    fn a_refused_statement_is_no_internal_error() {
        let code =
            |message: &str| to_status(crate::api::RedDBError::Query(message.to_string())).code();
        let refusal = "permission denied: principal=`alice` cannot select table `t`";
        assert_eq!(code(refusal), tonic::Code::PermissionDenied);
        assert_eq!(code("column `n` not found"), tonic::Code::Internal);
    }

    fn mutation_field(name: &str, kind: Kind) -> proto::MutationField {
        proto::MutationField {
            name: name.to_string(),
            value: Some(QueryValue { kind: Some(kind) }),
        }
    }

    #[tokio::test]
    async fn grpc_execution_refuses_when_shared_runtime_queue_is_full() {
        let runtime =
            RedDBRuntime::with_options(crate::api::RedDBOptions::in_memory()).expect("runtime");
        runtime.configure_execution_admission(1, 0, 100);
        let admission = runtime.execution_admission();
        let active = admission.acquire().await.expect("active slot");

        let status = grpc_spawn_blocking(&runtime, || ()).await.unwrap_err();
        assert_eq!(status.code(), tonic::Code::ResourceExhausted);
        assert!(status.message().contains("execution_queue_full"));
        drop(active);
    }

    #[tokio::test]
    async fn grpc_execution_reports_queue_deadline_separately() {
        let runtime =
            RedDBRuntime::with_options(crate::api::RedDBOptions::in_memory()).expect("runtime");
        runtime.configure_execution_admission(1, 1, 1);
        let admission = runtime.execution_admission();
        let active = admission.acquire().await.expect("active slot");

        let status = grpc_spawn_blocking(&runtime, || ()).await.unwrap_err();
        assert_eq!(status.code(), tonic::Code::DeadlineExceeded);
        assert!(status.message().contains("execution_queue_timeout"));
        drop(active);
    }

    #[test]
    fn grpc_query_value_maps_to_request_param_variants() {
        let cases = vec![
            (
                QueryValue {
                    kind: Some(Kind::NullValue(proto::QueryNull {})),
                },
                ParamValue::Null,
            ),
            (
                QueryValue {
                    kind: Some(Kind::BoolValue(true)),
                },
                ParamValue::Bool(true),
            ),
            (
                QueryValue {
                    kind: Some(Kind::IntValue(42)),
                },
                ParamValue::Int64(42),
            ),
            (
                QueryValue {
                    kind: Some(Kind::FloatValue(1.5)),
                },
                ParamValue::Float64(1.5),
            ),
            (
                QueryValue {
                    kind: Some(Kind::BytesValue(vec![0, 1, 2])),
                },
                ParamValue::Bytes(vec![0, 1, 2]),
            ),
            (
                QueryValue {
                    kind: Some(Kind::VectorValue(proto::QueryVector {
                        values: vec![0.25, 0.5],
                    })),
                },
                ParamValue::Vector(vec![0.25, 0.5]),
            ),
            (
                QueryValue {
                    kind: Some(Kind::TimestampValue(1_779_999_000)),
                },
                ParamValue::Timestamp(1_779_999_000),
            ),
            (
                QueryValue {
                    kind: Some(Kind::UuidValue(vec![0x11; 16])),
                },
                ParamValue::Uuid([0x11; 16]),
            ),
        ];

        for (input, expected) in cases {
            assert_eq!(grpc_query_value_to_param_value(input).unwrap(), expected);
        }

        assert_eq!(
            grpc_query_value_to_param_value(QueryValue {
                kind: Some(Kind::TextValue("alice".into())),
            })
            .unwrap(),
            ParamValue::Text("alice".to_string())
        );
        assert_eq!(
            grpc_query_value_to_param_value(QueryValue {
                kind: Some(Kind::JsonValue("{\"role\":\"admin\"}".into())),
            })
            .unwrap(),
            ParamValue::Json(b"{\"role\":\"admin\"}".to_vec())
        );
    }

    #[test]
    fn grpc_json_v1_uses_the_same_bytes_as_http_parameters() {
        let grpc = |text: &str| {
            grpc_query_value_to_param_value(QueryValue {
                kind: Some(Kind::JsonValue(text.into())),
            })
        };
        let raw = r#"{"😀": 2, "Ａ": {"z": 1, "a": 9007199254740993}}"#;
        let expected =
            ParamValue::Json(r#"{"Ａ":{"a":9007199254740993,"z":1},"😀":2}"#.as_bytes().to_vec());
        assert_eq!(grpc(raw).unwrap(), expected);
        assert_eq!(
            ParamValue::decode_json(&json_from_str(raw).unwrap()).unwrap(),
            expected
        );
        assert!(grpc(r#"{"a":1,"\u0061":2}"#).is_err());
    }

    #[test]
    fn grpc_query_value_rejects_missing_kind_and_bad_uuid() {
        assert!(grpc_query_value_to_param_value(QueryValue { kind: None }).is_err());
        assert!(grpc_query_value_to_param_value(QueryValue {
            kind: Some(Kind::UuidValue(vec![0; 15])),
        })
        .is_err());
    }

    #[test]
    fn grpc_query_rejects_empty_query_before_runtime_parse() {
        let runtime =
            RedDBRuntime::with_options(crate::api::RedDBOptions::in_memory()).expect("runtime");
        let prepared = PreparedRegistry::new();
        let err = execute_grpc_query_request(
            &runtime,
            &prepared,
            None,
            "  ".to_string(),
            Vec::new(),
            None,
        )
        .expect_err("empty query should fail");

        assert_eq!(err.code(), tonic::Code::InvalidArgument);
        assert_eq!(err.message(), "query field cannot be empty");
    }

    #[test]
    fn grpc_query_params_are_bound_before_execution() {
        let runtime =
            RedDBRuntime::with_options(crate::api::RedDBOptions::in_memory()).expect("runtime");
        seed_grpc_param_table(&runtime);
        let prepared = PreparedRegistry::new();

        let result = execute_grpc_query_request(
            &runtime,
            &prepared,
            None,
            "SELECT id, name FROM p WHERE id = $1 AND name = $2".to_string(),
            grpc_param_values(),
            None,
        )
        .expect("parameterized query");

        assert_eq!(result.result.records.len(), 1);
    }

    #[test]
    fn grpc_query_enforces_ack_n_commit_policy_fail_closed() {
        if crate::ran_with_test_env(&[
            ("RED_PRIMARY_COMMIT_POLICY", "ack_n=1"),
            ("RED_REPLICATION_ACK_TIMEOUT_MS", "20"),
            ("RED_COMMIT_FAIL_ON_TIMEOUT", "false"),
        ]) {
            return;
        }
        let data_path = temp_data_path("grpc_ack_n_timeout");
        cleanup(&data_path);

        let runtime = RedDBRuntime::with_options(
            crate::api::RedDBOptions::persistent(&data_path)
                .with_replication(crate::replication::ReplicationConfig::primary()),
        )
        .expect("runtime");
        let prepared = PreparedRegistry::new();

        let err = execute_grpc_query_request(
            &runtime,
            &prepared,
            None,
            "INSERT INTO grpc_ack_items (id, name) VALUES (1, 'alpha')".to_string(),
            Vec::new(),
            None,
        )
        .expect_err("ack_n without replica ack must fail closed");

        assert_eq!(err.code(), tonic::Code::DeadlineExceeded);
        assert!(
            err.message().starts_with("commit_uncertain: ")
                && err.message().contains("is stored on this server"),
            "error should identify commit policy timeout, got {err:?}"
        );
        assert!(
            runtime.cdc_current_lsn() > 0,
            "local mutation should advance CDC before gRPC response fails"
        );

        cleanup(&data_path);
    }

    #[tokio::test]
    async fn grpc_query_rpc_binds_query_request_params() {
        let runtime =
            RedDBRuntime::with_options(crate::api::RedDBOptions::in_memory()).expect("runtime");
        seed_grpc_param_table(&runtime);
        let service = GrpcRuntime {
            runtime,
            auth_store: Arc::new(AuthStore::new(crate::auth::AuthConfig::default())),
            prepared_registry: Arc::new(PreparedRegistry::new()),
            oauth_validator: None,
        };

        let reply = RedDb::query(
            &service,
            Request::new(QueryRequest {
                query: "SELECT id, name FROM p WHERE id = $1 AND name = $2".to_string(),
                entity_types: Vec::new(),
                capabilities: Vec::new(),
                params: grpc_param_values(),
            }),
        )
        .await
        .expect("query rpc")
        .into_inner();

        assert_eq!(reply.record_count, 1);
        assert!(reply.result_json.contains("Alice"), "{}", reply.result_json);
        assert!(!reply.result_json.contains("Bob"), "{}", reply.result_json);
    }

    /// Linux and Windows answer on all of 127.0.0.0/8, so a client can pick
    /// its source address.
    #[cfg(any(target_os = "linux", windows))]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn b172_grpc_policies_use_the_socket_address() {
        let auth = Arc::new(crate::auth::AuthStore::new(crate::auth::AuthConfig {
            enabled: true,
            require_auth: true,
            ..crate::auth::AuthConfig::default()
        }));
        let runtime = crate::runtime::RedDBRuntime::in_memory().expect("runtime");
        runtime
            .execute_query("CREATE TABLE b172 (id INT, note TEXT)")
            .expect("table");
        runtime
            .execute_query("INSERT INTO b172 (id, note) VALUES (1, 'canary')")
            .expect("row");
        auth.create_user("alice", "secret", crate::auth::Role::Write)
            .expect("user");
        auth.put_policy(
            crate::auth::policies::Policy::from_json_str(
                r#"{"id":"net","version":1,"statements":[
                {"effect":"allow","actions":["*"],"resources":["*"]},
                {"effect":"deny","actions":["select"],"resources":["table:b172","command:*"],
                 "condition":{"source_ip":["127.0.0.2"]}}]}"#,
            )
            .expect("policy"),
        )
        .expect("install policy");
        auth.attach_policy(
            crate::auth::store::PrincipalRef::User(crate::auth::UserId::platform("alice")),
            "net",
        )
        .expect("attach policy");
        runtime.set_auth_store(Arc::clone(&auth));
        let token = auth.authenticate("alice", "secret").expect("login").token;
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
        let addr = listener.local_addr().expect("address");
        let server = RedDBGrpcServer::with_options(
            runtime,
            GrpcServerOptions {
                bind_addr: addr.to_string(),
                tls: None,
            },
            auth,
        );
        let server = tokio::spawn(async move {
            let _ = server.serve_on(listener).await;
        });
        for (peer, allowed) in [
            ("127.0.0.1", true),
            ("127.0.0.2", false),
            ("127.0.0.1", true),
        ] {
            let channel = tonic::transport::Endpoint::from_shared(format!("http://{addr}"))
                .expect("endpoint")
                .local_address(Some(peer.parse().expect("ip")))
                .connect()
                .await
                .expect("connect");
            let mut client = proto::red_db_client::RedDbClient::new(channel);
            let authorized = |message| {
                let mut request = Request::new(message);
                let bearer = format!("Bearer {token}").parse().expect("metadata");
                request.metadata_mut().insert("authorization", bearer);
                let forged = "127.0.0.1".parse().expect("metadata");
                request.metadata_mut().insert("x-forwarded-for", forged);
                request
            };
            let query = client
                .query(authorized(QueryRequest {
                    query: "SELECT note FROM b172".to_string(),
                    ..Default::default()
                }))
                .await;
            let seen = query.is_ok_and(|reply| reply.into_inner().result_json.contains("canary"));
            assert_eq!(seen, allowed, "{peer}");
        }
        server.abort();
    }

    #[tokio::test]
    async fn grpc_typed_create_row_preserves_types_and_uses_contract_defaults() {
        let runtime =
            RedDBRuntime::with_options(crate::api::RedDBOptions::in_memory()).expect("runtime");
        runtime
            .execute_query(
                "CREATE TABLE typed_users (id INTEGER PRIMARY KEY, name TEXT NOT NULL, active BOOLEAN DEFAULT = true)",
            )
            .expect("create typed table");
        let service = RedDBGrpcServer::new(runtime.clone()).grpc_runtime();

        let reply = RedDb::create_row_typed(
            &service,
            Request::new(TypedCreateRowRequest {
                collection: "typed_users".to_string(),
                fields: vec![
                    mutation_field("id", Kind::IntValue(7)),
                    mutation_field("name", Kind::TextValue("Ada".to_string())),
                ],
            }),
        )
        .await
        .expect("typed insert")
        .into_inner();

        assert!(reply.ok);
        let selected = runtime
            .execute_query("SELECT id, name, active FROM typed_users WHERE id = 7")
            .expect("select typed row");
        assert_eq!(selected.result.records.len(), 1);
        assert_eq!(
            selected.result.records[0].get("id"),
            Some(&Value::Integer(7))
        );
        assert_eq!(
            selected.result.records[0].get("name"),
            Some(&Value::text("Ada"))
        );
        assert_eq!(
            selected.result.records[0].get("active"),
            Some(&Value::Boolean(true))
        );
    }

    #[tokio::test]
    async fn grpc_typed_create_row_rejects_ambiguous_or_invalid_fields_before_write() {
        let runtime =
            RedDBRuntime::with_options(crate::api::RedDBOptions::in_memory()).expect("runtime");
        runtime
            .execute_query(
                "CREATE TABLE typed_rejects (id INTEGER PRIMARY KEY, name TEXT NOT NULL)",
            )
            .expect("create typed table");
        let service = RedDBGrpcServer::new(runtime.clone()).grpc_runtime();

        let duplicate = RedDb::create_row_typed(
            &service,
            Request::new(TypedCreateRowRequest {
                collection: "typed_rejects".to_string(),
                fields: vec![
                    mutation_field("id", Kind::IntValue(1)),
                    mutation_field("id", Kind::IntValue(2)),
                    mutation_field("name", Kind::TextValue("Ada".to_string())),
                ],
            }),
        )
        .await
        .expect_err("duplicate field must fail");
        assert_eq!(duplicate.code(), tonic::Code::InvalidArgument);
        assert!(duplicate.message().contains("duplicate field 'id'"));

        let missing_kind = RedDb::create_row_typed(
            &service,
            Request::new(TypedCreateRowRequest {
                collection: "typed_rejects".to_string(),
                fields: vec![proto::MutationField {
                    name: "id".to_string(),
                    value: Some(QueryValue { kind: None }),
                }],
            }),
        )
        .await
        .expect_err("missing value kind must fail");
        assert_eq!(missing_kind.code(), tonic::Code::InvalidArgument);

        let selected = runtime
            .execute_query("SELECT id FROM typed_rejects")
            .expect("select after rejected inserts");
        assert!(selected.result.records.is_empty());
    }

    #[tokio::test]
    async fn grpc_prepared_id_is_shared_by_connection_listeners_only() {
        let runtime =
            RedDBRuntime::with_options(crate::api::RedDBOptions::in_memory()).expect("runtime");
        let server = RedDBGrpcServer::new(runtime.clone());
        let plain_listener = server.grpc_runtime();
        let tls_listener = server.grpc_runtime();
        let second_connection = RedDBGrpcServer::new(runtime).grpc_runtime();

        let prepared = RedDb::prepare_query(
            &plain_listener,
            Request::new(PrepareQueryRequest {
                query: "SELECT 7 AS value".to_string(),
            }),
        )
        .await
        .expect("prepare on plaintext listener")
        .into_inner();

        let reply = RedDb::execute_prepared(
            &tls_listener,
            Request::new(ExecutePreparedRequest {
                prepared_id: prepared.prepared_id,
                bind_json: vec!["42".to_string()],
            }),
        )
        .await
        .expect("execute on TLS listener of the same connection")
        .into_inner();
        assert!(reply.result_json.contains("42"), "{}", reply.result_json);

        let error = RedDb::execute_prepared(
            &second_connection,
            Request::new(ExecutePreparedRequest {
                prepared_id: prepared.prepared_id,
                bind_json: vec!["42".to_string()],
            }),
        )
        .await
        .expect_err("another connection must not resolve the prepared ID");
        assert_eq!(error.code(), tonic::Code::NotFound);
    }

    #[tokio::test]
    async fn grpc_execute_prepared_runs_after_a_definition_changed() {
        let runtime =
            RedDBRuntime::with_options(crate::api::RedDBOptions::in_memory()).expect("runtime");
        let service = RedDBGrpcServer::new(runtime.clone()).grpc_runtime();
        let prepared = RedDb::prepare_query(
            &service,
            Request::new(PrepareQueryRequest {
                query: "SELECT 7 AS value".to_string(),
            }),
        )
        .await
        .expect("prepare query")
        .into_inner();

        runtime
            .execute_query("CREATE TABLE grpc_prepared_epoch (id INTEGER)")
            .expect("execute DDL");

        RedDb::execute_prepared(
            &service,
            Request::new(ExecutePreparedRequest {
                prepared_id: prepared.prepared_id,
                bind_json: vec!["42".to_string()],
            }),
        )
        .await
        .expect("the server plans the statement again");
    }

    #[tokio::test]
    async fn grpc_prepared_kill_switch_rejects_prepare_and_execute() {
        let runtime =
            RedDBRuntime::with_options(crate::api::RedDBOptions::in_memory()).expect("runtime");
        let service = RedDBGrpcServer::new(runtime).grpc_runtime();
        let prepared = RedDb::prepare_query(
            &service,
            Request::new(PrepareQueryRequest {
                query: "SELECT 7 AS value".to_string(),
            }),
        )
        .await
        .expect("prepare before kill switch")
        .into_inner();

        service.prepared_registry.disable();

        let prepare_error = RedDb::prepare_query(
            &service,
            Request::new(PrepareQueryRequest {
                query: "SELECT 1".to_string(),
            }),
        )
        .await
        .expect_err("kill switch must reject prepare");
        assert_eq!(prepare_error.code(), tonic::Code::FailedPrecondition);
        assert_eq!(prepare_error.message(), "prepared statements disabled");

        let execute_error = RedDb::execute_prepared(
            &service,
            Request::new(ExecutePreparedRequest {
                prepared_id: prepared.prepared_id,
                bind_json: vec!["42".to_string()],
            }),
        )
        .await
        .expect_err("kill switch must reject execute");
        assert_eq!(execute_error.code(), tonic::Code::FailedPrecondition);
        assert_eq!(execute_error.message(), "prepared statements disabled");
    }

    #[tokio::test]
    async fn a_grpc_transaction_must_end_in_its_call() {
        let runtime =
            RedDBRuntime::with_options(crate::api::RedDBOptions::in_memory()).expect("runtime");
        runtime
            .execute_query("CREATE TABLE orders (id INTEGER)")
            .expect("create table");
        let service = RedDBGrpcServer::new(runtime.clone()).grpc_runtime();
        let query = |sql: &str| {
            Request::new(QueryRequest {
                query: sql.to_string(),
                entity_types: Vec::new(),
                capabilities: Vec::new(),
                params: Vec::new(),
            })
        };
        let batch = |queries: &[&str]| {
            Request::new(BatchQueryRequest {
                queries: queries.iter().map(|sql| sql.to_string()).collect(),
            })
        };
        let rows = || {
            let result = runtime.execute_query("SELECT id FROM orders");
            result.expect("orders").result.records.len()
        };

        let error = RedDb::query(&service, query("BEGIN"))
            .await
            .expect_err("BEGIN alone");
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);
        assert!(error.message().contains("BatchQuery"), "{error}");
        let insert = "INSERT INTO orders (id) VALUES (1)";
        RedDb::query(&service, query(insert)).await.expect("insert");
        // There is no transaction to end, whatever this answers.
        let _ = RedDb::query(&service, query("ROLLBACK")).await;
        assert_eq!(rows(), 1, "saved outside the refused transaction");

        let error = RedDb::batch_query(&service, batch(&["BEGIN", insert]))
            .await
            .expect_err("batch without COMMIT");
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);
        assert_eq!(rows(), 1, "rolled back");

        RedDb::batch_query(&service, batch(&["BEGIN", insert, "COMMIT"]))
            .await
            .expect("complete batch");
        assert_eq!(rows(), 2);

        for removal in ["DROP TABLE orders", "TRUNCATE TABLE orders"] {
            RedDb::batch_query(&service, batch(&["BEGIN", removal, "COMMIT"]))
                .await
                .expect_err(removal);
            assert_eq!(rows(), 2, "{removal}");
        }
    }

    #[tokio::test]
    async fn grpc_patch_entity_waits_for_the_commit_policy() {
        if crate::ran_with_test_env(&[
            ("RED_PRIMARY_COMMIT_POLICY", "ack_n=1"),
            ("RED_REPLICATION_ACK_TIMEOUT_MS", "1"),
        ]) {
            return;
        }
        let dir = tempfile::tempdir().expect("folder");
        let runtime = RedDBRuntime::with_options(
            crate::api::RedDBOptions::persistent(dir.path().join("data.rdb"))
                .with_replication(crate::replication::ReplicationConfig::primary()),
        )
        .expect("runtime");
        for sql in [
            "CREATE TABLE patched (id INTEGER, name TEXT)",
            "INSERT INTO patched (id, name) VALUES (1, 'old')",
        ] {
            runtime.execute_query(sql).expect(sql);
        }
        let page = runtime.scan_collection("patched", None, 1).expect("scan");
        let service = RedDBGrpcServer::new(runtime.clone()).grpc_runtime();
        let error = RedDb::patch_entity(
            &service,
            Request::new(UpdateEntityRequest {
                collection: "patched".to_string(),
                id: page.items[0].id.raw(),
                payload_json: r#"{"fields":{"name":"new"}}"#.to_string(),
            }),
        )
        .await
        .expect_err("no replica confirms");
        assert_eq!(error.code(), tonic::Code::DeadlineExceeded, "{error:?}");
        let rows = runtime
            .execute_query("SELECT id FROM patched WHERE name = 'new'")
            .expect("rows");
        assert_eq!(rows.result.records.len(), 1, "the change is stored");
    }

    /// B-1074: the items before the refused one stayed.
    #[tokio::test]
    async fn grpc_bulk_calls_store_a_whole_list_or_nothing() {
        let runtime =
            RedDBRuntime::with_options(crate::api::RedDBOptions::in_memory()).expect("runtime");
        let service = RedDBGrpcServer::new(runtime.clone()).grpc_runtime();
        for (name, make, good, bad) in [
            (
                "people",
                "CREATE GRAPH people",
                [r#"{"label":"A"}"#, r#"{"label":"B"}"#],
                "{}",
            ),
            (
                "ties",
                "CREATE GRAPH ties",
                [
                    r#"{"label":"x","from":1,"to":2}"#,
                    r#"{"label":"x","from":2,"to":1}"#,
                ],
                r#"{"label":"x"}"#,
            ),
            (
                "points",
                "CREATE VECTOR points DIM 2 METRIC cosine",
                [r#"{"dense":[1.0,0.0]}"#, r#"{"dense":[0.0,1.0]}"#],
                r#"{"dense":[1.0,0.0,0.0]}"#,
            ),
            (
                "notes",
                "CREATE DOCUMENT notes",
                [r#"{"body":{"a":1}}"#, r#"{"body":{"a":2}}"#],
                r#"{"body":{"a":3},"b":1}"#,
            ),
        ] {
            runtime.execute_query(make).expect(make);
            let send = |items: Vec<&str>| {
                let request = Request::new(JsonBulkCreateRequest {
                    collection: name.to_string(),
                    payload_json: items.into_iter().map(str::to_string).collect(),
                });
                let service = &service;
                async move {
                    match name {
                        "people" => RedDb::bulk_create_nodes(service, request).await,
                        "ties" => RedDb::bulk_create_edges(service, request).await,
                        "points" => RedDb::bulk_create_vectors(service, request).await,
                        _ => RedDb::bulk_create_documents(service, request).await,
                    }
                }
            };
            let count = || {
                let rows = runtime.execute_query(&format!("SELECT * FROM {name}"));
                rows.expect(name).result.records.len()
            };
            let refused = send(vec![good[0], good[1], bad]).await;
            assert!(refused.is_err(), "{name}");
            assert_eq!(count(), 0, "{name}");
            let stored = send(good.to_vec()).await.expect(name).into_inner();
            assert_eq!(stored.count, 2, "{name}");
            assert_eq!(count(), 2, "{name}");
        }
    }

    #[tokio::test]
    async fn grpc_patch_entity_refuses_what_it_would_drop() {
        let runtime =
            RedDBRuntime::with_options(crate::api::RedDBOptions::in_memory()).expect("runtime");
        for sql in [
            "CREATE TABLE patched (id INTEGER, name TEXT)",
            "INSERT INTO patched (id, name) VALUES (1, 'old')",
        ] {
            runtime.execute_query(sql).expect(sql);
        }
        let page = runtime.scan_collection("patched", None, 1).expect("scan");
        let service = RedDBGrpcServer::new(runtime.clone()).grpc_runtime();
        let error = RedDb::patch_entity(
            &service,
            Request::new(UpdateEntityRequest {
                collection: "patched".to_string(),
                id: page.items[0].id.raw(),
                payload_json: r#"{"name":"new","ttl":"30m"}"#.to_string(),
            }),
        )
        .await
        .expect_err("the name belongs into `fields`");
        assert!(error.message().contains("'name'"), "{error:?}");
        let rows = runtime
            .execute_query("SELECT id FROM patched WHERE name = 'old'")
            .expect("rows");
        assert_eq!(rows.result.records.len(), 1, "nothing has changed");
    }

    #[tokio::test]
    async fn grpc_query_honors_per_request_commit_policy() {
        if crate::ran_with_test_env(&[("RED_PRIMARY_COMMIT_POLICY", "ack_n=1")]) {
            return;
        }
        let runtime = RedDBRuntime::with_options(
            crate::api::RedDBOptions::in_memory()
                .with_replication(crate::replication::ReplicationConfig::primary()),
        )
        .expect("runtime");
        runtime
            .execute_query("CREATE TABLE grpc_request_policy (id INTEGER)")
            .expect("create table");
        let service = RedDBGrpcServer::new(runtime.clone()).grpc_runtime();
        let mut request = Request::new(QueryRequest {
            query: "INSERT INTO grpc_request_policy (id) VALUES (1)".to_string(),
            entity_types: Vec::new(),
            capabilities: Vec::new(),
            params: Vec::new(),
        });
        request
            .metadata_mut()
            .insert("x-reddb-commit-policy", "local".parse().expect("metadata"));

        let error = RedDb::query(&service, request)
            .await
            .expect_err("weaker per-request policy must fail before mutation");
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
        assert!(error.message().contains("weaker than resolved floor"));

        let rows = runtime
            .execute_query("SELECT id FROM grpc_request_policy")
            .expect("read rows");
        assert!(rows.result.records.is_empty());
    }

    #[tokio::test]
    async fn pull_wal_records_rejects_stale_term_on_grpc_path() {
        let runtime = RedDBRuntime::with_options(
            crate::api::RedDBOptions::in_memory()
                .with_replication(crate::replication::ReplicationConfig::primary().with_term(6)),
        )
        .expect("runtime");
        let auth_store = Arc::new(AuthStore::new(crate::auth::AuthConfig {
            enabled: true,
            require_auth: true,
            ..crate::auth::AuthConfig::default()
        }));
        let bootstrap = auth_store
            .bootstrap("replica", "secret")
            .expect("bootstrap");
        let policy = crate::auth::policies::Policy::from_json_str(
            r#"{
                "id": "replication-stream",
                "version": 1,
                "statements": [{
                    "effect": "allow",
                    "actions": ["cluster:replication:stream"],
                    "resources": ["cluster:replication"]
                }]
            }"#,
        )
        .expect("policy");
        auth_store.put_policy(policy).expect("install policy");
        auth_store
            .attach_policy(
                crate::auth::store::PrincipalRef::User(crate::auth::UserId::platform("replica")),
                "replication-stream",
            )
            .expect("attach policy");
        let service = GrpcRuntime {
            runtime,
            auth_store,
            prepared_registry: Arc::new(PreparedRegistry::new()),
            oauth_validator: None,
        };

        let open = reddb_wire::replication::WalStreamOpen {
            since_lsn: 0,
            max_count: 1,
            replica_id: Some("replica-a".to_string()),
            installed_snapshot_token: None,
            term: 5,
            await_data: false,
            await_timeout_ms: 1,
        };
        let mut request = Request::new(JsonPayloadRequest {
            payload_json: String::from_utf8(open.encode_json()).expect("json"),
        });
        request.metadata_mut().insert(
            "authorization",
            format!("Bearer {}", bootstrap.api_key.key)
                .parse()
                .expect("metadata"),
        );

        let err = RedDb::pull_wal_records(&service, request)
            .await
            .expect_err("stale term should be fenced");

        assert_eq!(err.code(), tonic::Code::FailedPrecondition);
        assert!(
            err.message().contains("stale")
                || err.message().contains("fenced")
                || err.message().contains("current term"),
            "unexpected stale-term error: {err:?}"
        );
    }

    fn seed_grpc_param_table(runtime: &RedDBRuntime) {
        runtime
            .execute_query("CREATE TABLE p (id INTEGER, name TEXT)")
            .expect("create table");
        runtime
            .execute_query("INSERT INTO p (id, name) VALUES (1, 'Alice')")
            .expect("insert alice");
        runtime
            .execute_query("INSERT INTO p (id, name) VALUES (2, 'Bob')")
            .expect("insert bob");
    }

    fn grpc_param_values() -> Vec<QueryValue> {
        vec![
            QueryValue {
                kind: Some(Kind::IntValue(1)),
            },
            QueryValue {
                kind: Some(Kind::TextValue("Alice".to_string())),
            },
        ]
    }

    fn temp_data_path(name: &str) -> std::path::PathBuf {
        let suffix = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::env::temp_dir().join(format!("reddb_{name}_{suffix}.rdb"))
    }

    fn cleanup(data_path: &std::path::Path) {
        let _ = std::fs::remove_file(data_path);
        let _ = std::fs::remove_file(
            crate::replication::primary::PrimaryReplication::slot_path_for(data_path),
        );
        let _ = std::fs::remove_file(crate::replication::primary::LogicalWalSpool::path_for(
            data_path,
        ));
        let _ = std::fs::remove_dir_all(
            crate::replication::primary::PrimaryReplication::primary_replica_root_for(data_path),
        );
        reddb_file::cleanup_rebootstrap_artifacts(data_path);
    }
}

#[cfg(test)]
mod grpc_ask_query_reply_tests {
    use super::*;
    use crate::storage::query::unified::{UnifiedRecord, UnifiedResult};
    use reddb_rql::modes::QueryMode;
    use reddb_types::Value as SchemaValue;

    fn ask_runtime_result() -> RuntimeQueryResult {
        let mut result = UnifiedResult::with_columns(vec![
            "answer".into(),
            "provider".into(),
            "model".into(),
            "mode".into(),
            "retry_count".into(),
            "prompt_tokens".into(),
            "completion_tokens".into(),
            "sources_flat".into(),
            "citations".into(),
            "validation".into(),
        ]);
        let mut record = UnifiedRecord::new();
        record.set("answer", SchemaValue::text("Deploy failed [^1]."));
        record.set("provider", SchemaValue::text("openai"));
        record.set("model", SchemaValue::text("gpt-4o-mini"));
        record.set("mode", SchemaValue::text("strict"));
        record.set("retry_count", SchemaValue::Integer(0));
        record.set("prompt_tokens", SchemaValue::Integer(11));
        record.set("completion_tokens", SchemaValue::Integer(7));
        record.set(
            "sources_flat",
            SchemaValue::Json(
                br#"[{"urn":"urn:reddb:row:deployments:1","kind":"row","collection":"deployments","id":"1"}]"#.to_vec(),
            ),
        );
        record.set(
            "citations",
            SchemaValue::Json(br#"[{"marker":1,"urn":"urn:reddb:row:deployments:1"}]"#.to_vec()),
        );
        record.set(
            "validation",
            SchemaValue::Json(br#"{"ok":true,"warnings":[],"errors":[]}"#.to_vec()),
        );
        result.push(record);

        RuntimeQueryResult {
            query: "ASK 'why did deploy fail?'".to_string(),
            mode: QueryMode::Sql,
            statement: "ask",
            engine: "runtime-ai",
            result,
            affected_rows: 0,
            statement_type: "select",
            bookmark: None,
            notice: None,
        }
    }

    #[test]
    fn query_reply_ask_result_json_uses_full_canonical_schema() {
        let reply = query_reply(ask_runtime_result(), &None, &None);
        let json: crate::json::Value =
            crate::json::from_str(&reply.result_json).expect("valid ask json");

        assert_eq!(
            json.get("answer").and_then(crate::json::Value::as_str),
            Some("Deploy failed [^1].")
        );
        assert_eq!(
            json.get("cache_hit").and_then(crate::json::Value::as_bool),
            Some(false)
        );
        assert_eq!(
            json.get("cost_usd").and_then(crate::json::Value::as_f64),
            Some(0.0)
        );
        assert_eq!(
            json.get("mode").and_then(crate::json::Value::as_str),
            Some("strict")
        );
        assert_eq!(
            json.get("retry_count").and_then(crate::json::Value::as_u64),
            Some(0)
        );
        assert!(
            json.get("records").is_none(),
            "ASK must not be row-wrapped: {}",
            reply.result_json
        );
        assert!(
            json.get("sources_flat")
                .and_then(crate::json::Value::as_array)
                .is_some_and(|sources| sources.len() == 1
                    && sources[0]
                        .get("payload")
                        .and_then(crate::json::Value::as_str)
                        .is_some()),
            "sources_flat must be parsed with payload fallback: {}",
            reply.result_json
        );
        assert!(
            json.get("citations")
                .and_then(crate::json::Value::as_array)
                .is_some_and(|citations| citations.len() == 1),
            "citations must be parsed: {}",
            reply.result_json
        );
        assert_eq!(
            json.get("validation")
                .and_then(|v| v.get("ok"))
                .and_then(crate::json::Value::as_bool),
            Some(true)
        );
    }

    #[test]
    fn query_reply_non_ask_answer_column_keeps_row_shape() {
        let mut result = UnifiedResult::with_columns(vec!["answer".into()]);
        let mut record = UnifiedRecord::new();
        record.set("answer", SchemaValue::text("plain select"));
        result.push(record);

        let reply = query_reply(
            RuntimeQueryResult {
                query: "SELECT 'plain select' AS answer".to_string(),
                mode: QueryMode::Sql,
                statement: "select",
                engine: "runtime-sql",
                result,
                affected_rows: 0,
                statement_type: "select",
                bookmark: None,
                notice: None,
            },
            &None,
            &None,
        );
        let json: crate::json::Value =
            crate::json::from_str(&reply.result_json).expect("valid query json");

        assert!(
            json.get("records").is_some(),
            "non-ASK must stay row-wrapped"
        );
        assert!(
            json.get("answer").is_none(),
            "non-ASK must not use ASK envelope"
        );
    }

    #[test]
    fn query_reply_non_ask_json_column_preserves_object() {
        let mut result = UnifiedResult::with_columns(vec!["value".into()]);
        let mut record = UnifiedRecord::new();
        record.set(
            "value",
            SchemaValue::Json(br#"{"alpha":"A","nested":{"leaf":12}}"#.to_vec()),
        );
        result.push(record);

        let reply = query_reply(
            RuntimeQueryResult {
                query: "LIST KV proj AS JSON".to_string(),
                mode: QueryMode::Sql,
                statement: "kv_list_json",
                engine: "kv",
                result,
                affected_rows: 0,
                statement_type: "select",
                bookmark: None,
                notice: None,
            },
            &None,
            &None,
        );
        let json: crate::json::Value =
            crate::json::from_str(&reply.result_json).expect("valid query json");
        let value = json
            .get("records")
            .and_then(crate::json::Value::as_array)
            .and_then(|records| records.first())
            .and_then(|record| record.get("value"))
            .expect("value column");

        assert_eq!(
            value.get("alpha").and_then(crate::json::Value::as_str),
            Some("A")
        );
        assert_eq!(
            value
                .get("nested")
                .and_then(|nested| nested.get("leaf"))
                .and_then(crate::json::Value::as_f64),
            Some(12.0)
        );
    }
}

/// Emit a single info-level event with the SHA-256 fingerprint of the
/// active gRPC server cert + an mTLS flag. Never logs PEM bytes.
fn log_grpc_tls_identity(tls: &GrpcTlsOptions) {
    use sha2::{Digest, Sha256};
    let cert_fp = {
        let mut h = Sha256::new();
        h.update(&tls.cert_pem);
        let digest = h.finalize();
        // First 16 hex chars are enough for human cross-check; the full
        // SHA-256 lives in audit logs only.
        let mut buf = String::with_capacity(64);
        for b in digest.iter() {
            buf.push_str(&format!("{b:02x}"));
        }
        buf
    };
    tracing::info!(
        target: "reddb::security",
        transport = "grpc",
        cert_sha256 = %cert_fp,
        mtls = tls.client_ca_pem.is_some(),
        "gRPC TLS identity loaded"
    );
}

include!("grpc/service_impl.rs");
