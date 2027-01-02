use super::*;
use crate::application::{OperationContextFactory, OperationContextInput};
use crate::auth::enforcement_mode::{legacy_rbac_decision, PolicyEnforcementMode};
use crate::auth::policies::{self, EvalContext, ResourceRef};
use crate::auth::store::AccountWatch;
use crate::server::route_catalog::{CommandPolicyEngine, CommandSpec};
use std::future::Future;
use std::task::{Context, Poll};
use tonic::codegen::{Body, Service, StdError};
use tonic::server::NamedService;

const REP_STREAM: &str = "cluster:replication:stream";
const REP_ACK: &str = "cluster:replication:ack";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum GrpcAuthClass {
    Open,
    Read,
    Write,
    Admin,
    Replication(&'static str),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct GrpcCommandBinding {
    rpc: &'static str,
    command_id: &'static str,
    auth: GrpcAuthClass,
}

const fn b(rpc: &'static str, command_id: &'static str, auth: GrpcAuthClass) -> GrpcCommandBinding {
    GrpcCommandBinding {
        rpc,
        command_id,
        auth,
    }
}

use GrpcAuthClass::*;

const GRPC_COMMAND_BINDINGS: &[GrpcCommandBinding] = &[
    b("Health", "ops.health.aggregate", Open),
    b("Ready", "ops.ready.aggregate", Open),
    b("Stats", "physical.stats", Read),
    b("Collections", "collections.list", Read),
    b("CatalogReadiness", "catalog.readiness", Read),
    b("DeploymentProfiles", "ops.deployment.profiles", Read),
    b("CollectionReadiness", "catalog.collections.readiness", Read),
    b(
        "CollectionAttention",
        "catalog.collections.readiness_attention",
        Read,
    ),
    b("CatalogAttentionSummary", "catalog.attention", Read),
    b("CatalogConsistency", "catalog.consistency", Read),
    b("ServerlessAttach", "serverless.attach", Write),
    b("ServerlessWarmup", "serverless.warmup", Write),
    b("ServerlessReclaim", "serverless.reclaim", Write),
    b("DeclaredIndexes", "catalog.indexes.declared", Read),
    b("OperationalIndexes", "catalog.indexes.operational", Read),
    b("IndexStatuses", "catalog.indexes.status", Read),
    b("IndexAttention", "catalog.indexes.attention", Read),
    b(
        "DeclaredGraphProjections",
        "catalog.graph.projections.declared",
        Read,
    ),
    b(
        "OperationalGraphProjections",
        "catalog.graph.projections.operational",
        Read,
    ),
    b(
        "GraphProjectionStatuses",
        "catalog.graph.projections.status",
        Read,
    ),
    b(
        "GraphProjectionAttention",
        "catalog.graph.projections.attention",
        Read,
    ),
    b(
        "DeclaredAnalyticsJobs",
        "catalog.analytics_jobs.declared",
        Read,
    ),
    b(
        "OperationalAnalyticsJobs",
        "catalog.analytics_jobs.operational",
        Read,
    ),
    b(
        "AnalyticsJobStatuses",
        "catalog.analytics_jobs.status",
        Read,
    ),
    b(
        "AnalyticsJobAttention",
        "catalog.analytics_jobs.attention",
        Read,
    ),
    b("PhysicalMetadata", "physical.metadata", Read),
    b("NativeHeader", "physical.native_header", Read),
    b(
        "NativeCollectionRoots",
        "physical.native_collection_roots",
        Read,
    ),
    b("NativeManifestSummary", "physical.native_manifest", Read),
    b("NativeRegistrySummary", "physical.native_registry", Read),
    b("NativeRecoverySummary", "physical.native_recovery", Read),
    b("NativeCatalogSummary", "physical.native_catalog", Read),
    b(
        "NativeMetadataStateSummary",
        "physical.native_metadata_state",
        Read,
    ),
    b("PhysicalAuthority", "physical.authority", Read),
    b("NativePhysicalState", "physical.native_state", Read),
    b(
        "NativeVectorArtifacts",
        "physical.native_vector_artifacts",
        Read,
    ),
    b(
        "InspectNativeVectorArtifacts",
        "physical.native_vector_artifacts.inspect",
        Read,
    ),
    b(
        "InspectNativeVectorArtifact",
        "physical.collections.vector_artifacts.inspect",
        Read,
    ),
    b(
        "NativeHeaderRepairPolicy",
        "physical.native_header.repair_policy",
        Read,
    ),
    b("RepairNativeHeader", "physical.native_header.repair", Write),
    b(
        "WarmupNativeVectorArtifacts",
        "physical.native_vector_artifacts.warmup",
        Write,
    ),
    b(
        "WarmupNativeVectorArtifact",
        "physical.collections.vector_artifacts.warmup",
        Write,
    ),
    b(
        "RepairNativePhysicalState",
        "physical.native_state.repair",
        Write,
    ),
    b(
        "RebuildPhysicalMetadata",
        "physical.metadata.rebuild",
        Write,
    ),
    b("Manifest", "physical.manifest", Read),
    b("Roots", "physical.roots", Read),
    b("Snapshots", "physical.snapshots", Read),
    b("Exports", "physical.exports", Read),
    b("Indexes", "physical.indexes", Read),
    b("SetIndexEnabled", "indexes.action", Write),
    b("MarkIndexBuilding", "indexes.action", Write),
    b("MarkIndexReady", "indexes.action", Write),
    b("FailIndex", "indexes.action", Write),
    b("MarkIndexStale", "indexes.action", Write),
    b("WarmupIndex", "indexes.action", Write),
    b("RebuildIndexes", "physical.indexes.rebuild", Write),
    b("GraphProjections", "graph.projections.list", Read),
    b("SaveGraphProjection", "graph.projections.upsert", Write),
    b("SaveAnalyticsJob", "graph.jobs.upsert", Write),
    b("QueueAnalyticsJob", "graph.jobs.queue", Write),
    b("StartAnalyticsJob", "graph.jobs.start", Write),
    b("CompleteAnalyticsJob", "graph.jobs.complete", Write),
    b("MarkAnalyticsJobStale", "graph.jobs.stale", Write),
    b("FailAnalyticsJob", "graph.jobs.fail", Write),
    b(
        "MaterializeGraphProjection",
        "graph.projections.materialize",
        Write,
    ),
    b(
        "MarkGraphProjectionMaterializing",
        "graph.projections.materializing",
        Write,
    ),
    b("MarkGraphProjectionStale", "graph.projections.stale", Write),
    b("FailGraphProjection", "graph.projections.fail", Write),
    b("AnalyticsJobs", "graph.jobs.list", Read),
    b("Scan", "collections.scan", Read),
    b("ExplainQuery", "query.explain", Read),
    b("Query", "query.execute", Read),
    b("QueryCausal", "query.execute", Read),
    b("BatchQuery", "query.execute", Read),
    b("PrepareQuery", "query.execute", Read),
    b("ExecutePrepared", "query.execute", Read),
    b("Search", "query.search", Read),
    b("TextSearch", "query.text_search", Read),
    b("MultimodalSearch", "query.multimodal_search", Read),
    b("HybridSearch", "query.hybrid_search", Read),
    b("ContextSearch", "query.context", Read),
    b("Similar", "collections.similar", Read),
    b("IvfSearch", "collections.ivf.search", Read),
    b("GraphNeighborhood", "graph.neighborhood", Read),
    b("GraphTraverse", "graph.traverse", Read),
    b("GraphShortestPath", "graph.shortest_path", Read),
    b("GraphComponents", "graph.analytics.components", Read),
    b("GraphCentrality", "graph.analytics.centrality", Read),
    b("GraphCommunity", "graph.analytics.community", Read),
    b("GraphClustering", "graph.analytics.clustering", Read),
    b(
        "GraphPersonalizedPagerank",
        "graph.analytics.pagerank_personalized",
        Read,
    ),
    b("GraphHits", "graph.analytics.hits", Read),
    b("GraphCycles", "graph.analytics.cycles", Read),
    b(
        "GraphTopologicalSort",
        "graph.analytics.topological_sort",
        Read,
    ),
    b("CreateRow", "collections.rows.create", Write),
    b("CreateRowTyped", "collections.rows.create", Write),
    b("CreateNode", "collections.nodes.create", Write),
    b("CreateEdge", "collections.edges.create", Write),
    b("CreateVector", "collections.vectors.create", Write),
    b("CreateDocument", "collections.documents.create", Write),
    b("CreateKv", "kv.dynamic.kv", Write),
    b("KvWatch", "collections.entities.get", Read),
    b("BulkCreateRows", "collections.bulk.rows", Write),
    b("BulkInsertBinary", "collections.batch.insert", Write),
    b("BatchInsert", "collections.batch.insert", Write),
    b("BulkCreateNodes", "collections.bulk.nodes", Write),
    b("BulkCreateEdges", "collections.bulk.edges", Write),
    b("BulkCreateVectors", "collections.bulk.vectors", Write),
    b("BulkCreateDocuments", "collections.bulk.documents", Write),
    b("Ask", "ai.ask", Read),
    b("AskStream", "ai.ask", Read),
    b("Embeddings", "ai.embeddings", Write),
    b("AiPrompt", "ai.prompt", Write),
    b("AiCredentials", "ai.credentials", Write),
    b("PatchEntity", "collections.entities.patch", Write),
    b("CreateSnapshot", "physical.snapshot.create", Write),
    b("CreateExport", "physical.export.create", Write),
    b("ApplyRetention", "physical.retention.apply", Write),
    b("DeleteEntity", "collections.entities.delete", Write),
    b("Checkpoint", "physical.checkpoint", Write),
    b("Topology", "client.topology", Open),
    b(
        "ExchangeReplicaVolumes",
        "ops.replication.snapshot",
        Replication(REP_STREAM),
    ),
    b("ReplicationStatus", "ops.replication.status", Read),
    b(
        "StreamWalRecords",
        "ops.replication.snapshot",
        Replication(REP_STREAM),
    ),
    b(
        "StreamWalBidi",
        "ops.replication.snapshot",
        Replication(REP_STREAM),
    ),
    b(
        "PullWalRecords",
        "ops.replication.snapshot",
        Replication(REP_STREAM),
    ),
    b(
        "ReplicationSnapshot",
        "ops.replication.snapshot",
        Replication(REP_STREAM),
    ),
    b("SubmitAskSideEffects", "ai.ask", Replication(REP_STREAM)),
    b(
        "AckReplicaLsn",
        "ops.replication.snapshot",
        Replication(REP_ACK),
    ),
    b("CreateCollection", "collections.create", Write),
    b("DropCollection", "collections.drop", Admin),
    b("DescribeCollection", "collections.schema", Read),
    b("AuthBootstrap", "auth.bootstrap", Open),
    b("AuthLogin", "auth.login", Open),
    b("AuthCreateUser", "auth.users.create", Admin),
    b("AuthDeleteUser", "auth.users.delete", Admin),
    b("AuthListUsers", "auth.users.list", Admin),
    b("AuthCreateApiKey", "auth.api_keys.create", Admin),
    b("AuthRevokeApiKey", "auth.api_keys.delete", Admin),
    b("AuthChangePassword", "auth.change_password", Open),
    b("AuthWhoAmI", "auth.whoami", Open),
];

#[derive(Clone, Debug)]
pub(super) struct GrpcDispatchContext {
    pub(super) identity: Option<(crate::auth::UserId, Role)>,
}

#[derive(Clone)]
pub(super) struct GrpcCatalogService {
    inner: RedDbServer<GrpcRuntime>,
    runtime: GrpcRuntime,
    data_peer: Option<Arc<crate::replication::supervisor::SupervisorNode>>,
}

impl GrpcCatalogService {
    pub(super) fn new(inner: RedDbServer<GrpcRuntime>, runtime: GrpcRuntime) -> Self {
        Self {
            inner,
            runtime,
            data_peer: None,
        }
    }
    pub(super) fn restrict_to_router(
        &mut self,
        peer: Arc<crate::replication::supervisor::SupervisorNode>,
    ) -> Result<(), &'static str> {
        if peer
            .config()
            .shared_secret
            .as_deref()
            .is_none_or(|s| s.trim().is_empty())
        {
            return Err("data requires a supervisor shared secret");
        }
        self.data_peer = Some(peer);
        Ok(())
    }
}

fn check_router_auth(
    node: &crate::replication::supervisor::SupervisorNode,
    rpc: &str,
    headers: &mut http::HeaderMap,
) -> Result<(), Status> {
    if !matches!(rpc, "AuthWhoAmI" | "AuthLogin") {
        return Err(Status::permission_denied(
            "client RPCs are disabled on data nodes",
        ));
    }
    let mut peer = http::HeaderMap::new();
    if let Some(value) = headers.remove("x-reddb-router-authorization") {
        peer.insert("authorization", value);
    }
    if let Some(inventory) = headers.get("x-reddb-inventory") {
        peer.insert("x-reddb-inventory", inventory.clone());
    }
    node.verify_inbound_auth(&MetadataMap::from_headers(peer))
        .map_err(|err| match err.as_str() {
            "cluster inventory mismatch" => Status::permission_denied(err),
            _ => Status::unauthenticated("router authentication failed"),
        })
}

impl NamedService for GrpcCatalogService {
    const NAME: &'static str = <RedDbServer<GrpcRuntime> as NamedService>::NAME;
}

impl<B> Service<http::Request<B>> for GrpcCatalogService
where
    B: Body + Send + 'static,
    B::Error: Into<StdError> + Send + 'static,
{
    type Response = http::Response<tonic::body::Body>;
    type Error = std::convert::Infallible;
    type Future = std::pin::Pin<
        Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send + 'static>,
    >;
    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        <RedDbServer<GrpcRuntime> as Service<http::Request<B>>>::poll_ready(&mut self.inner, cx)
    }
    fn call(&mut self, mut request: http::Request<B>) -> Self::Future {
        let peer = crate::runtime::execution_context::RequestPeer::from(peer_ip(&request));
        let _peer = crate::runtime::execution_context::RequestPeerGuard::install(peer);
        let authorization = binding_for_path(request.uri().path()).and_then(|binding| {
            if let Some(node) = &self.data_peer {
                check_router_auth(node, binding.rpc, request.headers_mut())?;
            }
            let peer_auth = match binding.auth {
                GrpcAuthClass::Replication(_) => resolve_peer_auth(&request)?,
                _ => None,
            };
            let metadata = MetadataMap::from_headers(request.headers().clone());
            let context = authorize_binding(&self.runtime, binding, &metadata, peer_auth)?;
            count_call(&self.runtime, binding, &context, &metadata)?;
            Ok(context)
        });
        match authorization {
            Ok(context) => {
                let anonymous = context.identity.is_none() && self.runtime.auth_store.is_enabled();
                let bundle = crate::runtime::execution_context::SnapshotBundle {
                    anonymous,
                    peer,
                    snapshot: None,
                    auth: context
                        .identity
                        .as_ref()
                        .map(|(id, role)| (id.username.clone(), *role)),
                    auth_principal: context.identity.as_ref().map(|(id, _)| id.clone()),
                    tenant: context
                        .identity
                        .as_ref()
                        .and_then(|(id, _)| id.tenant.clone()),
                };
                request.extensions_mut().insert(context);
                let mut future = Box::pin(self.inner.call(request));
                Box::pin(std::future::poll_fn(move |cx| {
                    crate::runtime::execution_context::with_snapshot_bundle(&bundle, || {
                        future.as_mut().poll(cx)
                    })
                }))
            }
            Err(status) => Box::pin(async move { Ok(status.into_http()) }),
        }
    }
}

pub(crate) fn bound_command_ids() -> impl Iterator<Item = &'static str> {
    GRPC_COMMAND_BINDINGS
        .iter()
        .map(|binding| binding.command_id)
}

fn binding_for_path(path: &str) -> Result<&'static GrpcCommandBinding, Status> {
    let rpc = path
        .strip_prefix("/reddb.v1.RedDb/")
        .ok_or_else(|| Status::unimplemented("unknown gRPC service"))?;
    GRPC_COMMAND_BINDINGS
        .iter()
        .find(|binding| binding.rpc == rpc)
        .ok_or_else(|| Status::unimplemented(format!("undeclared gRPC method {rpc}")))
}

fn count_call(
    runtime: &GrpcRuntime,
    binding: &GrpcCommandBinding,
    context: &GrpcDispatchContext,
    metadata: &MetadataMap,
) -> Result<(), Status> {
    use crate::runtime::quota_bucket::{token_caller, user_caller, ANONYMOUS_CALLER};
    if matches!(binding.auth, GrpcAuthClass::Replication(_))
        || matches!(binding.rpc, "Health" | "Ready" | "Topology")
    {
        return Ok(());
    }
    let caller = match (&context.identity, grpc_token(metadata)) {
        (None, _) => ANONYMOUS_CALLER.to_string(),
        (Some(_), Some(token)) => token_caller(token),
        (Some((user, _)), None) => user_caller(user.tenant.as_deref(), &user.username),
    };
    runtime
        .runtime
        .quota_bucket()
        .admit(&caller)
        .map_err(Status::resource_exhausted)
}

fn authorize_binding(
    runtime: &GrpcRuntime,
    binding: &GrpcCommandBinding,
    metadata: &MetadataMap,
    peer_auth: Option<AuthResult>,
) -> Result<GrpcDispatchContext, Status> {
    if let GrpcAuthClass::Replication(action) = binding.auth {
        if !runtime.auth_store.is_enabled() {
            return Ok(GrpcDispatchContext { identity: None });
        }
        let resolved = peer_auth.map_or_else(
            || runtime.resolve_auth_with_identity(metadata),
            |result| {
                let identity = match &result {
                    AuthResult::Authenticated {
                        principal, role, ..
                    } => Some((principal.clone(), *role)),
                    AuthResult::Anonymous | AuthResult::Denied(_) => None,
                };
                ResolvedGrpcAuth { result, identity }
            },
        );
        let identity = authorize_replication_capability(runtime, &resolved, action)?;
        return Ok(GrpcDispatchContext {
            identity: Some(identity),
        });
    }
    let resolved = runtime.resolve_auth_with_identity(metadata);
    let auth = &resolved.result;
    let principal = resolved.identity.as_ref().map(|(id, _)| id);
    if binding.auth == GrpcAuthClass::Admin {
        crate::auth::middleware::check_permission(auth, false, true)
            .map_err(Status::permission_denied)?;
    }
    if binding.auth == GrpcAuthClass::Write
        && crate::server::route_catalog::reaches_beyond_a_tenant(binding.command_id)
    {
        match &resolved.identity {
            None if runtime.auth_store.is_enabled()
                && crate::server::route_catalog::needs_a_login(binding.command_id) =>
            {
                return Err(Status::unauthenticated("log in first"))
            }
            Some((user, _)) if user.tenant.is_some() => {
                return Err(Status::permission_denied(
                    "this reaches beyond one tenant; only a user without a tenant can do it",
                ))
            }
            _ => {}
        }
    }
    let tenant = resolved
        .identity
        .as_ref()
        .and_then(|(id, _)| id.tenant.as_deref());
    let username = resolved
        .identity
        .as_ref()
        .map(|(id, _)| id.username.as_str());
    let operation_context = OperationContextFactory::build(OperationContextInput {
        request_id: metadata
            .get("x-request-id")
            .and_then(|value| value.to_str().ok())
            .map(str::to_string),
        principal: principal.map(ToString::to_string),
        tenant: tenant.map(str::to_string),
        ..OperationContextInput::default()
    });
    let engine = GrpcCommandPolicyEngine {
        auth_store: &runtime.auth_store,
        auth,
        class: binding.auth,
        tenant,
        username,
    };
    crate::server::route_catalog::CommandAuthorizer::new(crate::server::command_catalog(), &engine)
        .authorize(&operation_context, binding.command_id)
        .map_err(|error| Status::unauthenticated(error.to_string()))?;
    if binding.auth == GrpcAuthClass::Write {
        runtime
            .runtime
            .check_write(crate::runtime::write_gate::WriteKind::Dml)
            .map_err(|error| Status::failed_precondition(error.to_string()))?;
    }
    Ok(GrpcDispatchContext {
        identity: resolved.identity,
    })
}

pub(super) fn principal_can_ack_replication(
    auth_store: &AuthStore,
    principal: &crate::auth::UserId,
) -> bool {
    auth_store.may_replicate(principal, REP_ACK)
}

fn authorize_replication_capability(
    runtime: &GrpcRuntime,
    resolved: &ResolvedGrpcAuth,
    action: &str,
) -> Result<(crate::auth::UserId, Role), Status> {
    match &resolved.result {
        AuthResult::Authenticated { .. } => {}
        AuthResult::Denied(reason) => return Err(Status::unauthenticated(reason.clone())),
        AuthResult::Anonymous => return Err(Status::unauthenticated("authentication required")),
    }
    let (principal, role) = resolved
        .identity
        .clone()
        .ok_or_else(|| Status::unauthenticated("authentication required"))?;
    if principal.tenant.is_some() {
        return Err(Status::permission_denied(
            "this reaches beyond one tenant; only a user without a tenant can do it",
        ));
    }
    if !runtime.auth_store.may_replicate(&principal, action) {
        return Err(Status::permission_denied(format!(
            "policy: principal '{principal}' is not allowed to perform '{action}'"
        )));
    }
    Ok((principal, role))
}

fn peer_ip<B>(request: &http::Request<B>) -> Option<std::net::IpAddr> {
    use tonic::transport::server::{TcpConnectInfo, TlsConnectInfo};
    let extensions = request.extensions();
    extensions
        .get::<TcpConnectInfo>()
        .or_else(|| {
            extensions
                .get::<TlsConnectInfo<TcpConnectInfo>>()
                .map(TlsConnectInfo::get_ref)
        })
        .and_then(TcpConnectInfo::remote_addr)
        .map(|addr| addr.ip())
}

fn resolve_peer_auth<B>(request: &http::Request<B>) -> Result<Option<AuthResult>, Status> {
    use tonic::transport::server::{TcpConnectInfo, TlsConnectInfo};
    let Some(certs) = request
        .extensions()
        .get::<TlsConnectInfo<TcpConnectInfo>>()
        .and_then(TlsConnectInfo::peer_certs)
    else {
        return Ok(None);
    };
    let cert = certs
        .first()
        .ok_or_else(|| Status::unauthenticated("mTLS peer certificate missing"))?;
    let identity = crate::cluster::NodeIdentity::from_peer_certificate_der(cert)
        .map_err(|error| Status::unauthenticated(format!("mTLS peer identity: {error}")))?;
    Ok(Some(AuthResult::Authenticated {
        principal: crate::auth::UserId::platform(identity.to_string()),
        role: Role::Read,
        source: AuthSource::ClientCert,
    }))
}

const ONLY_READS: [&str; 2] = ["serverless.attach", "ai.embeddings"];

const CHECKED_BY_STATEMENT: [&str; 2] = ["query.execute", "query.explain"];

struct GrpcCommandPolicyEngine<'a> {
    auth_store: &'a AuthStore,
    auth: &'a AuthResult,
    class: GrpcAuthClass,
    tenant: Option<&'a str>,
    username: Option<&'a str>,
}

impl CommandPolicyEngine for GrpcCommandPolicyEngine<'_> {
    fn allows(&self, _ctx: &crate::application::OperationContext, command: &CommandSpec) -> bool {
        let (action, default_allow) = class_policy(self.class);
        let AuthResult::Authenticated { role, .. } = self.auth else {
            return default_allow || matches!(self.auth, AuthResult::Anonymous);
        };
        let Some(username) = self.username else {
            return default_allow;
        };
        if self.class == GrpcAuthClass::Write
            && !role.can_write()
            && !ONLY_READS.contains(&command.id)
        {
            return false;
        }
        let principal = crate::auth::UserId::from_parts(self.tenant, username);
        let mut resource = ResourceRef::new(
            "command",
            format!("{}:{}", command_audience(command), command.id),
        );
        if let Some(tenant) = self.tenant {
            resource = resource.with_tenant(tenant);
        }
        let context = EvalContext {
            principal_tenant: self.tenant.map(str::to_string),
            current_tenant: self.tenant.map(str::to_string),
            now_ms: crate::auth::now_ms(),
            principal_is_admin_role: role.can_admin(),
            principal_is_platform_scoped: self.tenant.is_none(),
            ..EvalContext::default()
        };
        let policies = self.auth_store.effective_policies(&principal);
        let policy_refs: Vec<_> = policies.iter().map(Arc::as_ref).collect();
        match policies::evaluate(&policy_refs, action, &resource, &context) {
            policies::Decision::Deny { .. } => false,
            policies::Decision::Allow { .. } => true,
            policies::Decision::DefaultDeny | policies::Decision::AdminBypass => {
                default_allow
                    || CHECKED_BY_STATEMENT.contains(&command.id)
                    || (self.auth_store.enforcement_mode() == PolicyEnforcementMode::LegacyRbac
                        && legacy_rbac_decision(*role, action))
            }
        }
    }
}

fn class_policy(class: GrpcAuthClass) -> (&'static str, bool) {
    match class {
        GrpcAuthClass::Open => ("select", true),
        GrpcAuthClass::Read => ("select", false),
        GrpcAuthClass::Write => ("write", false),
        GrpcAuthClass::Admin => ("admin:*", false),
        GrpcAuthClass::Replication(action) => (action, false),
    }
}

fn command_audience(command: &CommandSpec) -> &'static str {
    use crate::server::route_catalog::CommandAudience;
    match command.audience {
        CommandAudience::Client => "client",
        CommandAudience::Operator => "operator",
        CommandAudience::Infra => "infra",
        CommandAudience::CompatibilityAdapter => "compatibility-adapter",
        CommandAudience::Internal => "internal",
    }
}

pub(super) fn authorized_principal<T>(
    request: &Request<T>,
) -> Result<&crate::auth::UserId, Status> {
    request
        .extensions()
        .get::<GrpcDispatchContext>()
        .and_then(|context| context.identity.as_ref())
        .map(|(id, _)| id)
        .ok_or_else(|| Status::unauthenticated("authenticated principal missing from dispatch"))
}

impl GrpcRuntime {
    pub(super) fn caller_account<T>(&self, request: &Request<T>) -> Option<AccountWatch> {
        let user = authorized_principal(request).ok()?;
        self.auth_store
            .follow_account(user, grpc_token(request.metadata()))
    }
}

struct AccountStream<T> {
    ended: Pin<Box<dyn Future<Output = ()> + Send>>,
    rx: tokio::sync::mpsc::Receiver<Result<T, Status>>,
}

impl<T> tokio_stream::Stream for AccountStream<T> {
    type Item = Result<T, Status>;
    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if self.ended.as_mut().poll(cx).is_ready() {
            let ended = Status::unauthenticated("stream closed: the user was removed or changed");
            return Poll::Ready(Some(Err(ended)));
        }
        self.rx.poll_recv(cx)
    }
}

pub(super) fn account_stream<T: Send + 'static>(
    account: Option<AccountWatch>,
    rx: tokio::sync::mpsc::Receiver<Result<T, Status>>,
) -> Pin<Box<dyn tokio_stream::Stream<Item = Result<T, Status>> + Send>> {
    let ended = Box::pin(async move {
        match account {
            Some(mut account) => account.until_ended().await,
            None => std::future::pending().await,
        }
    });
    Box::pin(AccountStream { ended, rx })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn data_peer_auth_only_allows_router_login_and_preserves_client_identity() {
        use crate::replication::supervisor::{SupervisorConfig, SupervisorNode};
        let runtime = RedDBRuntime::in_memory().unwrap();
        let config = SupervisorConfig::from_failover_profile(
            "n1",
            "http://127.0.0.1:55055",
            Vec::new(),
            crate::replication::FailoverProfile::AGGRESSIVE,
        );
        let server = RedDBGrpcServer::new(runtime.clone());
        let mut service = RedDBGrpcServer::configured_service(server.grpc_runtime());
        assert!(service
            .restrict_to_router(SupervisorNode::new_data(runtime.clone(), config.clone()))
            .is_err());
        let node = SupervisorNode::new_data(runtime, config.with_shared_secret("cluster-test"));
        service.restrict_to_router(Arc::clone(&node)).unwrap();
        let mut headers = http::HeaderMap::new();
        headers.insert("authorization", "Bearer user-test".parse().unwrap());
        for rpc in ["AuthLogin", "AuthWhoAmI"] {
            assert_eq!(
                check_router_auth(&node, rpc, &mut headers)
                    .unwrap_err()
                    .code(),
                tonic::Code::Unauthenticated
            );
            headers.insert(
                "x-reddb-router-authorization",
                "Bearer cluster-test".parse().unwrap(),
            );
            headers.insert("x-reddb-inventory", "other".parse().unwrap());
            assert!(check_router_auth(&node, rpc, &mut headers).is_err());
            headers.remove("x-reddb-inventory");
            headers.insert(
                "x-reddb-router-authorization",
                "Bearer cluster-test".parse().unwrap(),
            );
            check_router_auth(&node, rpc, &mut headers).unwrap();
            assert!(!headers.contains_key("x-reddb-router-authorization"));
            assert_eq!(headers["authorization"], "Bearer user-test");
        }
        headers.insert(
            "x-reddb-router-authorization",
            "Bearer cluster-test".parse().unwrap(),
        );
        for binding in GRPC_COMMAND_BINDINGS {
            if !matches!(binding.rpc, "AuthLogin" | "AuthWhoAmI") {
                assert_eq!(
                    check_router_auth(&node, binding.rpc, &mut headers)
                        .unwrap_err()
                        .code(),
                    tonic::Code::PermissionDenied
                );
            }
        }
    }
    #[tokio::test]
    async fn a_stream_ends_when_its_user_or_api_key_is_removed() {
        use tokio_stream::StreamExt;
        let store = Arc::new(AuthStore::new(crate::auth::AuthConfig {
            enabled: true,
            ..crate::auth::AuthConfig::default()
        }));
        let alice = crate::auth::UserId::platform("alice");
        assert!(store.follow_account(&alice, None).is_none());
        store.create_user("alice", "secret", Role::Write).unwrap();
        let key = store
            .create_api_key("alice", "app", Role::Read)
            .unwrap()
            .key;
        let open = |token: Option<&str>| {
            let (tx, rx) = tokio::sync::mpsc::channel(4);
            let account = store.follow_account(&alice, token);
            assert!(account.is_some());
            (tx, account_stream::<u8>(account, rx))
        };
        let (by_password, mut password_stream) = open(None);
        let (by_key, mut key_stream) = open(Some(&key));
        by_password.send(Ok(1)).await.unwrap();
        by_key.send(Ok(1)).await.unwrap();
        assert_eq!(password_stream.next().await.unwrap().unwrap(), 1);
        assert_eq!(key_stream.next().await.unwrap().unwrap(), 1);
        let ended = |item: Option<Result<u8, Status>>| {
            let status = item.expect("").expect_err("ended");
            assert_eq!(status.code(), tonic::Code::Unauthenticated);
        };
        store.revoke_api_key(&key).unwrap();
        ended(key_stream.next().await);
        by_password.send(Ok(2)).await.unwrap();
        assert_eq!(password_stream.next().await.unwrap().unwrap(), 2);
        store.delete_user("alice").unwrap();
        ended(password_stream.next().await);
    }
    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    enum PrePrGuard {
        NoGuard,
        Read,
        Write,
        Admin,
        ReplicationStream,
        ReplicationAck,
    }
    macro_rules! guard {
        ($rpc:literal, $guard:ident) => {
            ($rpc, PrePrGuard::$guard)
        };
    }
    const PRE_PR_GRPC_GUARDS: &[(&str, PrePrGuard)] = &[
        guard!("Health", NoGuard),
        guard!("Ready", NoGuard),
        guard!("Stats", Read),
        guard!("Collections", Read),
        guard!("CatalogReadiness", Read),
        guard!("DeploymentProfiles", Read),
        guard!("CollectionReadiness", Read),
        guard!("CollectionAttention", Read),
        guard!("CatalogAttentionSummary", Read),
        guard!("CatalogConsistency", Read),
        guard!("ServerlessAttach", Write),
        guard!("ServerlessWarmup", Write),
        guard!("ServerlessReclaim", Write),
        guard!("DeclaredIndexes", Read),
        guard!("OperationalIndexes", Read),
        guard!("IndexStatuses", Read),
        guard!("IndexAttention", Read),
        guard!("DeclaredGraphProjections", Read),
        guard!("OperationalGraphProjections", Read),
        guard!("GraphProjectionStatuses", Read),
        guard!("GraphProjectionAttention", Read),
        guard!("DeclaredAnalyticsJobs", Read),
        guard!("OperationalAnalyticsJobs", Read),
        guard!("AnalyticsJobStatuses", Read),
        guard!("AnalyticsJobAttention", Read),
        guard!("PhysicalMetadata", Read),
        guard!("NativeHeader", Read),
        guard!("NativeCollectionRoots", Read),
        guard!("NativeManifestSummary", Read),
        guard!("NativeRegistrySummary", Read),
        guard!("NativeRecoverySummary", Read),
        guard!("NativeCatalogSummary", Read),
        guard!("NativeMetadataStateSummary", Read),
        guard!("PhysicalAuthority", Read),
        guard!("NativePhysicalState", Read),
        guard!("NativeVectorArtifacts", Read),
        guard!("InspectNativeVectorArtifacts", Read),
        guard!("InspectNativeVectorArtifact", Read),
        guard!("NativeHeaderRepairPolicy", Read),
        guard!("RepairNativeHeader", Write),
        guard!("WarmupNativeVectorArtifacts", Write),
        guard!("WarmupNativeVectorArtifact", Write),
        guard!("RepairNativePhysicalState", Write),
        guard!("RebuildPhysicalMetadata", Write),
        guard!("Manifest", Read),
        guard!("Roots", Read),
        guard!("Snapshots", Read),
        guard!("Exports", Read),
        guard!("Indexes", Read),
        guard!("SetIndexEnabled", Write),
        guard!("MarkIndexBuilding", Write),
        guard!("MarkIndexReady", Write),
        guard!("FailIndex", Write),
        guard!("MarkIndexStale", Write),
        guard!("WarmupIndex", Write),
        guard!("RebuildIndexes", Write),
        guard!("GraphProjections", Read),
        guard!("SaveGraphProjection", Write),
        guard!("SaveAnalyticsJob", Write),
        guard!("QueueAnalyticsJob", Write),
        guard!("StartAnalyticsJob", Write),
        guard!("CompleteAnalyticsJob", Write),
        guard!("MarkAnalyticsJobStale", Write),
        guard!("FailAnalyticsJob", Write),
        guard!("MaterializeGraphProjection", Write),
        guard!("MarkGraphProjectionMaterializing", Write),
        guard!("MarkGraphProjectionStale", Write),
        guard!("FailGraphProjection", Write),
        guard!("AnalyticsJobs", Read),
        guard!("Scan", Read),
        guard!("ExplainQuery", Read),
        guard!("Query", Read),
        guard!("QueryCausal", Read),
        guard!("BatchQuery", Read),
        guard!("PrepareQuery", Read),
        guard!("ExecutePrepared", Read),
        guard!("Search", Read),
        guard!("TextSearch", Read),
        guard!("MultimodalSearch", Read),
        guard!("HybridSearch", Read),
        guard!("ContextSearch", Read),
        guard!("Similar", Read),
        guard!("IvfSearch", Read),
        guard!("GraphNeighborhood", Read),
        guard!("GraphTraverse", Read),
        guard!("GraphShortestPath", Read),
        guard!("GraphComponents", Read),
        guard!("GraphCentrality", Read),
        guard!("GraphCommunity", Read),
        guard!("GraphClustering", Read),
        guard!("GraphPersonalizedPagerank", Read),
        guard!("GraphHits", Read),
        guard!("GraphCycles", Read),
        guard!("GraphTopologicalSort", Read),
        guard!("CreateRow", Write),
        guard!("CreateRowTyped", Write),
        guard!("CreateNode", Write),
        guard!("CreateEdge", Write),
        guard!("CreateVector", Write),
        guard!("CreateDocument", Write),
        guard!("CreateKv", Write),
        guard!("KvWatch", Read),
        guard!("BulkCreateRows", Write),
        guard!("BulkInsertBinary", Write),
        guard!("BatchInsert", Write),
        guard!("BulkCreateNodes", Write),
        guard!("BulkCreateEdges", Write),
        guard!("BulkCreateVectors", Write),
        guard!("BulkCreateDocuments", Write),
        guard!("Ask", Read),
        guard!("AskStream", Read),
        guard!("Embeddings", Write),
        guard!("AiPrompt", Write),
        guard!("AiCredentials", Write),
        guard!("PatchEntity", Write),
        guard!("CreateSnapshot", Write),
        guard!("CreateExport", Write),
        guard!("ApplyRetention", Write),
        guard!("DeleteEntity", Write),
        guard!("Checkpoint", Write),
        guard!("Topology", NoGuard),
        guard!("ExchangeReplicaVolumes", ReplicationStream),
        guard!("ReplicationStatus", Read),
        guard!("StreamWalRecords", ReplicationStream),
        guard!("StreamWalBidi", ReplicationStream),
        guard!("PullWalRecords", ReplicationStream),
        guard!("ReplicationSnapshot", ReplicationStream),
        guard!("SubmitAskSideEffects", ReplicationStream),
        guard!("AckReplicaLsn", ReplicationAck),
        guard!("CreateCollection", Write),
        guard!("DropCollection", Admin),
        guard!("DescribeCollection", Read),
        guard!("AuthBootstrap", NoGuard),
        guard!("AuthLogin", NoGuard),
        guard!("AuthCreateUser", Admin),
        guard!("AuthDeleteUser", Admin),
        guard!("AuthListUsers", Admin),
        guard!("AuthCreateApiKey", Admin),
        guard!("AuthRevokeApiKey", Admin),
        guard!("AuthChangePassword", NoGuard),
        guard!("AuthWhoAmI", NoGuard),
    ];
    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    enum Principal {
        Anonymous,
        Read,
        Write,
        Admin,
    }
    const PRINCIPALS: &[Principal] = &[
        Principal::Anonymous,
        Principal::Read,
        Principal::Write,
        Principal::Admin,
    ];
    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    enum Outcome {
        Allow,
        Unauthenticated,
        PermissionDenied,
        Other,
    }
    fn expected_outcome(guard: PrePrGuard, principal: Principal) -> Outcome {
        match (guard, principal) {
            (PrePrGuard::NoGuard, _) => Outcome::Allow,
            (PrePrGuard::Read, Principal::Anonymous) => Outcome::Unauthenticated,
            (PrePrGuard::Read, _) => Outcome::Allow,
            (PrePrGuard::Write, Principal::Anonymous | Principal::Read) => Outcome::Unauthenticated,
            (PrePrGuard::Write, _) => Outcome::Allow,
            (PrePrGuard::Admin, Principal::Admin) => Outcome::Allow,
            (PrePrGuard::Admin, _) => Outcome::PermissionDenied,
            (PrePrGuard::ReplicationStream | PrePrGuard::ReplicationAck, Principal::Anonymous) => {
                Outcome::Unauthenticated
            }
            (PrePrGuard::ReplicationStream | PrePrGuard::ReplicationAck, _) => {
                Outcome::PermissionDenied
            }
        }
    }
    struct Harness {
        grpc: GrpcRuntime,
        read_key: String,
        write_key: String,
        admin_key: String,
    }
    impl Harness {
        fn new() -> Self {
            let runtime =
                RedDBRuntime::with_options(crate::api::RedDBOptions::in_memory()).expect("");
            let auth_store = Arc::new(AuthStore::new(crate::auth::AuthConfig::strict()));
            auth_store.create_user("reader", "p", Role::Read).expect("");
            auth_store
                .create_user("writer", "p", Role::Write)
                .expect("");
            auth_store.create_user("root", "p", Role::Admin).expect("");
            let read_key = auth_store
                .create_api_key("reader", "read", Role::Read)
                .expect("")
                .key;
            let write_key = auth_store
                .create_api_key("writer", "write", Role::Write)
                .expect("")
                .key;
            let admin_key = auth_store
                .create_api_key("root", "admin", Role::Admin)
                .expect("")
                .key;
            Self {
                grpc: GrpcRuntime {
                    runtime,
                    auth_store,
                    prepared_registry: Arc::new(PreparedRegistry::new()),
                    oauth_validator: None,
                },
                read_key,
                write_key,
                admin_key,
            }
        }
        fn metadata(&self, principal: Principal) -> MetadataMap {
            let mut metadata = MetadataMap::new();
            let key = match principal {
                Principal::Anonymous => return metadata,
                Principal::Read => &self.read_key,
                Principal::Write => &self.write_key,
                Principal::Admin => &self.admin_key,
            };
            metadata.insert("authorization", format!("Bearer {key}").parse().expect(""));
            metadata
        }
        fn decide(&self, binding: &GrpcCommandBinding, principal: Principal) -> Outcome {
            outcome(authorize_binding(
                &self.grpc,
                binding,
                &self.metadata(principal),
                None,
            ))
        }
    }
    #[test]
    fn tenant_bearer_remains_structured_in_grpc_dispatch() {
        let harness = Harness::new();
        harness
            .grpc
            .auth_store
            .create_user_in_tenant(Some("acme"), "alice", "p", Role::Read)
            .expect("");
        let key = harness
            .grpc
            .auth_store
            .create_api_key_in_tenant(Some("acme"), "alice", "grpc", Role::Read)
            .expect("")
            .key;
        let mut metadata = MetadataMap::new();
        metadata.insert("authorization", format!("Bearer {key}").parse().expect(""));
        let context =
            authorize_binding(&harness.grpc, binding("Query"), &metadata, None).expect("");
        assert_eq!(
            context.identity,
            Some((crate::auth::UserId::scoped("acme", "alice"), Role::Read))
        );
    }
    #[test]
    fn a_policy_gives_a_reader_no_writing_command() {
        use crate::auth::store::PrincipalRef;
        let harness = Harness::new();
        let store = &harness.grpc.auth_store;
        store
            .put_policy(
                crate::auth::policies::Policy::from_json_str(
                    r#"{"id":"all","version":1,"statements":[{"effect":"allow","actions":["*"],"resources":["*"]}]}"#,
                )
                .expect(""),
            )
            .expect("");
        for user in ["reader", "writer"] {
            store
                .attach_policy(
                    PrincipalRef::User(crate::auth::UserId::platform(user)),
                    "all",
                )
                .expect("");
        }
        let mut writing = 0;
        for rpc in GRPC_COMMAND_BINDINGS {
            let reads = matches!(rpc.rpc, "ServerlessAttach" | "Embeddings");
            let (reader, writer) = match rpc.auth {
                GrpcAuthClass::Write if reads => (Outcome::Allow, Outcome::Allow),
                GrpcAuthClass::Write => (Outcome::Unauthenticated, Outcome::Allow),
                GrpcAuthClass::Admin => (Outcome::PermissionDenied, Outcome::PermissionDenied),
                GrpcAuthClass::Open | GrpcAuthClass::Read | GrpcAuthClass::Replication(_) => {
                    (Outcome::Allow, Outcome::Allow)
                }
            };
            writing += usize::from(reader == Outcome::Unauthenticated);
            for (principal, expected) in [
                (Principal::Read, reader),
                (Principal::Write, writer),
                (Principal::Admin, Outcome::Allow),
            ] {
                if matches!(rpc.auth, GrpcAuthClass::Replication(_))
                    && principal == Principal::Admin
                {
                    continue;
                }
                let decided = harness.decide(rpc, principal);
                assert_eq!(decided, expected);
            }
        }
        assert!(writing >= 48);
        assert_eq!(
            harness.decide(binding("AnalyticsJobs"), Principal::Read),
            Outcome::Allow
        );
    }
    #[test]
    fn work_on_the_stored_files_needs_a_user_without_a_tenant() {
        let harness = Harness::new();
        let store = &harness.grpc.auth_store;
        for role in [Role::Write, Role::Admin] {
            let name = role.as_str();
            store
                .create_user_in_tenant(Some("acme"), name, "p", role)
                .expect("");
            let key = store
                .create_api_key_in_tenant(Some("acme"), name, "grpc", role)
                .expect("")
                .key;
            let mut metadata = MetadataMap::new();
            metadata.insert("authorization", format!("Bearer {key}").parse().expect(""));
            for rpc in ["Checkpoint", "ApplyRetention", "CreateSnapshot"] {
                let rpc = binding(rpc);
                assert_eq!(
                    outcome(authorize_binding(&harness.grpc, rpc, &metadata, None)),
                    Outcome::PermissionDenied
                );
                assert_eq!(harness.decide(rpc, Principal::Write), Outcome::Allow);
                assert_eq!(
                    harness.decide(rpc, Principal::Anonymous),
                    Outcome::Unauthenticated
                );
            }
        }
    }
    #[test]
    fn work_on_the_stored_files_follows_the_same_rule_with_oauth_only() {
        let mut harness = Harness::new();
        harness.grpc.auth_store = Arc::new(AuthStore::new(crate::auth::AuthConfig::default()));
        let oauth = crate::auth::OAuthValidator::with_verifier(
            crate::auth::oauth::OAuthConfig {
                enabled: true,
                issuer: "https://id.example.com".into(),
                audience: "reddb".into(),
                tenant_claim: Some("tenant".into()),
                ..Default::default()
            },
            Box::new(|_, _, _| Ok(())),
        );
        oauth.set_jwks(vec![crate::auth::oauth::Jwk {
            kid: "k1".into(),
            alg: "RS256".into(),
            key_bytes: Vec::new(),
        }]);
        harness.grpc.oauth_validator = Some(Arc::new(oauth));
        let ask = |rpc: &str, claims: Option<&str>| {
            let part = |text: &str| {
                reddb_types::encoding::base64::Base64::Standard
                    .encode(text)
                    .replace('+', "-")
                    .replace('/', "_")
                    .replace('=', "")
            };
            let mut metadata = MetadataMap::new();
            if let Some(claims) = claims {
                let claims = format!(
                    r#"{{"iss":"https://id.example.com","aud":"reddb","sub":"ann","exp":{},{claims}}}"#,
                    crate::auth::now_ms() / 1000 + 600
                );
                let token = format!(
                    "{}.{}.{}",
                    part(r#"{"alg":"RS256","kid":"k1"}"#),
                    part(&claims),
                    part("signature")
                );
                metadata.insert(
                    "authorization",
                    format!("Bearer {token}").parse().expect(""),
                );
            }
            outcome(authorize_binding(
                &harness.grpc,
                binding(rpc),
                &metadata,
                None,
            ))
        };
        for rpc in ["Checkpoint", "ApplyRetention", "CreateSnapshot"] {
            for role in ["write", "admin"] {
                let user = format!(r#""role":"{role}""#);
                assert_eq!(ask(rpc, Some(&user)), Outcome::Allow);
                let user = format!(r#""role":"{role}","tenant":"acme""#);
                assert_eq!(ask(rpc, Some(&user)), Outcome::PermissionDenied);
            }
            assert_eq!(ask(rpc, None), Outcome::Unauthenticated);
        }
    }
    fn outcome(result: Result<GrpcDispatchContext, Status>) -> Outcome {
        match result {
            Ok(_) => Outcome::Allow,
            Err(status) => match status.code() {
                tonic::Code::Unauthenticated => Outcome::Unauthenticated,
                tonic::Code::PermissionDenied => Outcome::PermissionDenied,
                _ => Outcome::Other,
            },
        }
    }
    fn binding(rpc: &str) -> &'static GrpcCommandBinding {
        GRPC_COMMAND_BINDINGS
            .iter()
            .find(|binding| binding.rpc == rpc)
            .unwrap_or_else(|| panic!("{rpc}"))
    }
    fn install_replication_policy(store: &AuthStore, username: &str, id: &str, action: &str) {
        let policy_json = format!(
            r#"{{"id":"{id}","version":1,"statements":[{{"effect":"allow","actions":["{action}"],"resources":["cluster:replication"]}}]}}"#
        );
        store
            .put_policy(crate::auth::policies::Policy::from_json_str(&policy_json).expect(""))
            .expect("");
        store
            .attach_policy(
                crate::auth::store::PrincipalRef::User(crate::auth::UserId::platform(username)),
                id,
            )
            .expect("");
    }
    fn exposed_rpc_names() -> Vec<&'static str> {
        include_str!("../../../reddb-grpc-proto/proto/reddb.proto")
            .lines()
            .filter_map(|line| line.trim().strip_prefix("rpc "))
            .filter_map(|line| line.split_once('(').map(|(name, _)| name))
            .collect()
    }
    #[test]
    fn grpc_catalog_bindings_cover_every_exposed_rpc() {
        let exposed = exposed_rpc_names();
        let bound: Vec<&str> = GRPC_COMMAND_BINDINGS
            .iter()
            .map(|binding| binding.rpc)
            .collect();
        assert_eq!(bound, exposed);
        for binding in GRPC_COMMAND_BINDINGS {
            assert!(crate::server::command_catalog()
                .command(binding.command_id)
                .is_some());
        }
    }
    #[test]
    fn pre_pr_guard_table_covers_every_binding() {
        let bound: Vec<&str> = GRPC_COMMAND_BINDINGS
            .iter()
            .map(|binding| binding.rpc)
            .collect();
        let recorded: Vec<&str> = PRE_PR_GRPC_GUARDS.iter().map(|(rpc, _)| *rpc).collect();
        assert_eq!(recorded, bound);
    }
    #[test]
    fn grpc_dispatch_matches_pre_pr_auth_matrix() {
        let harness = Harness::new();
        let mut checked = 0usize;
        let mut mismatches = Vec::new();
        for (rpc, guard) in PRE_PR_GRPC_GUARDS {
            let binding = binding(rpc);
            for principal in PRINCIPALS {
                let expected = expected_outcome(*guard, *principal);
                let actual = harness.decide(binding, *principal);
                checked += 1;
                if actual != expected {
                    mismatches.push(format!(
                        "{rpc} ({guard:?}) as {principal:?}: expected {expected:?}, got {actual:?}"
                    ));
                }
            }
        }
        assert!(mismatches.is_empty());
        assert_eq!(checked, GRPC_COMMAND_BINDINGS.len() * PRINCIPALS.len());
    }
    #[test]
    fn grpc_dispatch_preserves_tenant_scoped_identity() {
        let harness = Harness::new();
        harness
            .grpc
            .auth_store
            .create_user_in_tenant(Some("acme"), "tenant-admin", "p", Role::Admin)
            .expect("");
        let key = harness
            .grpc
            .auth_store
            .create_api_key_in_tenant(Some("acme"), "tenant-admin", "admin", Role::Admin)
            .expect("")
            .key;
        let mut metadata = MetadataMap::new();
        metadata.insert("authorization", format!("Bearer {key}").parse().expect(""));
        let context =
            authorize_binding(&harness.grpc, binding("AuthCreateUser"), &metadata, None).expect("");
        let (identity, role) = context.identity.expect("");
        assert_eq!(identity.username, "tenant-admin");
        assert_eq!(identity.tenant.as_deref(), Some("acme"));
        assert_eq!(role, Role::Admin);
    }
    #[test]
    fn replication_capabilities_are_policy_only_and_split() {
        let harness = Harness::new();
        install_replication_policy(
            &harness.grpc.auth_store,
            "reader",
            "p_stream_only",
            REP_STREAM,
        );
        install_replication_policy(&harness.grpc.auth_store, "writer", "p_ack_only", REP_ACK);
        for rpc in [
            "ExchangeReplicaVolumes",
            "StreamWalRecords",
            "StreamWalBidi",
            "PullWalRecords",
            "ReplicationSnapshot",
            "SubmitAskSideEffects",
        ] {
            assert_eq!(
                harness.decide(binding(rpc), Principal::Read),
                Outcome::Allow
            );
            assert_eq!(
                harness.decide(binding(rpc), Principal::Write),
                Outcome::PermissionDenied
            );
        }
        assert_eq!(
            harness.decide(binding("AckReplicaLsn"), Principal::Write),
            Outcome::Allow,
        );
        assert_eq!(
            harness.decide(binding("AckReplicaLsn"), Principal::Read),
            Outcome::PermissionDenied,
        );
    }
    #[test]
    fn b290_a_statement_needs_no_second_right_for_its_command() {
        let harness = Harness::new();
        let store = &harness.grpc.auth_store;
        store.set_enforcement_mode(PolicyEnforcementMode::PolicyOnly);
        for rpc in [
            "Query",
            "QueryCausal",
            "BatchQuery",
            "PrepareQuery",
            "ExecutePrepared",
            "ExplainQuery",
        ] {
            for user in [Principal::Read, Principal::Write] {
                assert_eq!(harness.decide(binding(rpc), user), Outcome::Allow);
            }
            assert_eq!(
                harness.decide(binding(rpc), Principal::Anonymous),
                Outcome::Unauthenticated
            );
        }
        for rpc in ["Scan", "Stats", "CreateRow", "BulkInsertBinary"] {
            assert_eq!(
                harness.decide(binding(rpc), Principal::Write),
                Outcome::Unauthenticated
            );
        }
        let policy = r#"{"id":"no_queries","version":1,"statements":[{"effect":"deny","actions":["select"],"resources":["command:client:query.execute"]}]}"#;
        store
            .put_policy(crate::auth::policies::Policy::from_json_str(policy).expect(""))
            .expect("");
        store
            .attach_policy(
                crate::auth::store::PrincipalRef::User(crate::auth::UserId::platform("writer")),
                "no_queries",
            )
            .expect("");
        assert_eq!(
            harness.decide(binding("Query"), Principal::Write),
            Outcome::Unauthenticated,
        );
        assert_eq!(
            harness.decide(binding("Query"), Principal::Read),
            Outcome::Allow,
        );
    }
    #[test]
    fn replication_bindings_follow_explicit_no_auth_mode() {
        let runtime = RedDBRuntime::with_options(crate::api::RedDBOptions::in_memory()).expect("");
        let grpc = GrpcRuntime {
            runtime,
            auth_store: Arc::new(AuthStore::new(crate::auth::AuthConfig::default())),
            prepared_registry: Arc::new(PreparedRegistry::new()),
            oauth_validator: None,
        };
        for rpc in [
            "ExchangeReplicaVolumes",
            "StreamWalRecords",
            "StreamWalBidi",
            "PullWalRecords",
            "ReplicationSnapshot",
            "SubmitAskSideEffects",
            "AckReplicaLsn",
        ] {
            let context = authorize_binding(&grpc, binding(rpc), &MetadataMap::new(), None)
                .unwrap_or_else(|error| panic!("{rpc} {error}"));
            assert_eq!(context.identity, None);
        }
    }
    #[test]
    fn mtls_peer_identity_is_scoped_to_replication_bindings() {
        let peer_bound: Vec<&str> = GRPC_COMMAND_BINDINGS
            .iter()
            .filter(|binding| matches!(binding.auth, GrpcAuthClass::Replication(_)))
            .map(|binding| binding.rpc)
            .collect();
        assert_eq!(
            peer_bound,
            vec![
                "ExchangeReplicaVolumes",
                "StreamWalRecords",
                "StreamWalBidi",
                "PullWalRecords",
                "ReplicationSnapshot",
                "SubmitAskSideEffects",
                "AckReplicaLsn",
            ]
        );
        let harness = Harness::new();
        let peer_auth = AuthResult::Authenticated {
            principal: crate::auth::UserId::platform("node-a"),
            role: Role::Read,
            source: AuthSource::ClientCert,
        };
        assert_eq!(
            outcome(authorize_binding(
                &harness.grpc,
                binding("Scan"),
                &MetadataMap::new(),
                Some(peer_auth),
            )),
            Outcome::Unauthenticated,
        );
    }
}
