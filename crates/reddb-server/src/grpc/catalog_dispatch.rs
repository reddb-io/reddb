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

/// Replication capabilities (issue #820). Stream and ack stay separate so a
/// replica that may read the WAL cannot also forge acks, and vice versa.
const REPLICATION_STREAM_ACTION: &str = "cluster:replication:stream";
const REPLICATION_ACK_ACTION: &str = "cluster:replication:ack";

/// The authorization class a gRPC method is bound to.
///
/// This is the declarative transcription of the per-method guard each RPC
/// used to call by hand. It lives on the binding rather than being derived
/// from [`CommandSpec::method`] because a command's canonical HTTP method
/// describes its HTTP shape, not the RPC's effect: `Query`, `Search` and
/// `Scan` are POST commands that only read, and `AuthLogin` is a POST
/// command on the authentication plane rather than a DML write. Deriving
/// the required action from the method would deny read-role principals the
/// query RPCs and would run the replica write gate on logins.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum GrpcAuthClass {
    /// No dispatch-level principal requirement: the RPC is a probe, part of
    /// the unauthenticated auth plane, or owns its check inside the handler
    /// (`AuthChangePassword`). Explicit Deny policies still apply.
    Open,
    /// Legacy `authorize_read`.
    Read,
    /// Legacy `authorize_write`. Also runs the replica write gate.
    Write,
    /// Legacy `authorize_admin`: an admin role, denied with
    /// `PERMISSION_DENIED` for everyone else.
    Admin,
    /// Legacy `authorize_replication_capability`: an explicit policy Allow on
    /// the named capability for `cluster:replication`, with no legacy-RBAC
    /// fallback, and mTLS peer identity accepted in place of metadata
    /// credentials.
    Replication(&'static str),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct GrpcCommandBinding {
    rpc: &'static str,
    command_id: &'static str,
    auth: GrpcAuthClass,
}

macro_rules! binding {
    ($rpc:literal, $command_id:literal, $auth:expr) => {
        GrpcCommandBinding {
            rpc: $rpc,
            command_id: $command_id,
            auth: $auth,
        }
    };
}

const GRPC_COMMAND_BINDINGS: &[GrpcCommandBinding] = &[
    binding!("Health", "ops.health.aggregate", GrpcAuthClass::Open),
    binding!("Ready", "ops.ready.aggregate", GrpcAuthClass::Open),
    binding!("Stats", "physical.stats", GrpcAuthClass::Read),
    binding!("Collections", "collections.list", GrpcAuthClass::Read),
    binding!("CatalogReadiness", "catalog.readiness", GrpcAuthClass::Read),
    binding!(
        "DeploymentProfiles",
        "ops.deployment.profiles",
        GrpcAuthClass::Read
    ),
    binding!(
        "CollectionReadiness",
        "catalog.collections.readiness",
        GrpcAuthClass::Read
    ),
    binding!(
        "CollectionAttention",
        "catalog.collections.readiness_attention",
        GrpcAuthClass::Read
    ),
    binding!(
        "CatalogAttentionSummary",
        "catalog.attention",
        GrpcAuthClass::Read
    ),
    binding!(
        "CatalogConsistency",
        "catalog.consistency",
        GrpcAuthClass::Read
    ),
    binding!(
        "ServerlessAttach",
        "serverless.attach",
        GrpcAuthClass::Write
    ),
    binding!(
        "ServerlessWarmup",
        "serverless.warmup",
        GrpcAuthClass::Write
    ),
    binding!(
        "ServerlessReclaim",
        "serverless.reclaim",
        GrpcAuthClass::Write
    ),
    binding!(
        "DeclaredIndexes",
        "catalog.indexes.declared",
        GrpcAuthClass::Read
    ),
    binding!(
        "OperationalIndexes",
        "catalog.indexes.operational",
        GrpcAuthClass::Read
    ),
    binding!(
        "IndexStatuses",
        "catalog.indexes.status",
        GrpcAuthClass::Read
    ),
    binding!(
        "IndexAttention",
        "catalog.indexes.attention",
        GrpcAuthClass::Read
    ),
    binding!(
        "DeclaredGraphProjections",
        "catalog.graph.projections.declared",
        GrpcAuthClass::Read
    ),
    binding!(
        "OperationalGraphProjections",
        "catalog.graph.projections.operational",
        GrpcAuthClass::Read
    ),
    binding!(
        "GraphProjectionStatuses",
        "catalog.graph.projections.status",
        GrpcAuthClass::Read
    ),
    binding!(
        "GraphProjectionAttention",
        "catalog.graph.projections.attention",
        GrpcAuthClass::Read
    ),
    binding!(
        "DeclaredAnalyticsJobs",
        "catalog.analytics_jobs.declared",
        GrpcAuthClass::Read
    ),
    binding!(
        "OperationalAnalyticsJobs",
        "catalog.analytics_jobs.operational",
        GrpcAuthClass::Read
    ),
    binding!(
        "AnalyticsJobStatuses",
        "catalog.analytics_jobs.status",
        GrpcAuthClass::Read
    ),
    binding!(
        "AnalyticsJobAttention",
        "catalog.analytics_jobs.attention",
        GrpcAuthClass::Read
    ),
    binding!("PhysicalMetadata", "physical.metadata", GrpcAuthClass::Read),
    binding!(
        "NativeHeader",
        "physical.native_header",
        GrpcAuthClass::Read
    ),
    binding!(
        "NativeCollectionRoots",
        "physical.native_collection_roots",
        GrpcAuthClass::Read
    ),
    binding!(
        "NativeManifestSummary",
        "physical.native_manifest",
        GrpcAuthClass::Read
    ),
    binding!(
        "NativeRegistrySummary",
        "physical.native_registry",
        GrpcAuthClass::Read
    ),
    binding!(
        "NativeRecoverySummary",
        "physical.native_recovery",
        GrpcAuthClass::Read
    ),
    binding!(
        "NativeCatalogSummary",
        "physical.native_catalog",
        GrpcAuthClass::Read
    ),
    binding!(
        "NativeMetadataStateSummary",
        "physical.native_metadata_state",
        GrpcAuthClass::Read
    ),
    binding!(
        "PhysicalAuthority",
        "physical.authority",
        GrpcAuthClass::Read
    ),
    binding!(
        "NativePhysicalState",
        "physical.native_state",
        GrpcAuthClass::Read
    ),
    binding!(
        "NativeVectorArtifacts",
        "physical.native_vector_artifacts",
        GrpcAuthClass::Read
    ),
    binding!(
        "InspectNativeVectorArtifacts",
        "physical.native_vector_artifacts.inspect",
        GrpcAuthClass::Read
    ),
    binding!(
        "InspectNativeVectorArtifact",
        "physical.collections.vector_artifacts.inspect",
        GrpcAuthClass::Read
    ),
    binding!(
        "NativeHeaderRepairPolicy",
        "physical.native_header.repair_policy",
        GrpcAuthClass::Read
    ),
    binding!(
        "RepairNativeHeader",
        "physical.native_header.repair",
        GrpcAuthClass::Write
    ),
    binding!(
        "WarmupNativeVectorArtifacts",
        "physical.native_vector_artifacts.warmup",
        GrpcAuthClass::Write
    ),
    binding!(
        "WarmupNativeVectorArtifact",
        "physical.collections.vector_artifacts.warmup",
        GrpcAuthClass::Write
    ),
    binding!(
        "RepairNativePhysicalState",
        "physical.native_state.repair",
        GrpcAuthClass::Write
    ),
    binding!(
        "RebuildPhysicalMetadata",
        "physical.metadata.rebuild",
        GrpcAuthClass::Write
    ),
    binding!("Manifest", "physical.manifest", GrpcAuthClass::Read),
    binding!("Roots", "physical.roots", GrpcAuthClass::Read),
    binding!("Snapshots", "physical.snapshots", GrpcAuthClass::Read),
    binding!("Exports", "physical.exports", GrpcAuthClass::Read),
    binding!("Indexes", "physical.indexes", GrpcAuthClass::Read),
    binding!("SetIndexEnabled", "indexes.action", GrpcAuthClass::Write),
    binding!("MarkIndexBuilding", "indexes.action", GrpcAuthClass::Write),
    binding!("MarkIndexReady", "indexes.action", GrpcAuthClass::Write),
    binding!("FailIndex", "indexes.action", GrpcAuthClass::Write),
    binding!("MarkIndexStale", "indexes.action", GrpcAuthClass::Write),
    binding!("WarmupIndex", "indexes.action", GrpcAuthClass::Write),
    binding!(
        "RebuildIndexes",
        "physical.indexes.rebuild",
        GrpcAuthClass::Write
    ),
    binding!(
        "GraphProjections",
        "graph.projections.list",
        GrpcAuthClass::Read
    ),
    binding!(
        "SaveGraphProjection",
        "graph.projections.upsert",
        GrpcAuthClass::Write
    ),
    binding!(
        "SaveAnalyticsJob",
        "graph.jobs.upsert",
        GrpcAuthClass::Write
    ),
    binding!(
        "QueueAnalyticsJob",
        "graph.jobs.queue",
        GrpcAuthClass::Write
    ),
    binding!(
        "StartAnalyticsJob",
        "graph.jobs.start",
        GrpcAuthClass::Write
    ),
    binding!(
        "CompleteAnalyticsJob",
        "graph.jobs.complete",
        GrpcAuthClass::Write
    ),
    binding!(
        "MarkAnalyticsJobStale",
        "graph.jobs.stale",
        GrpcAuthClass::Write
    ),
    binding!("FailAnalyticsJob", "graph.jobs.fail", GrpcAuthClass::Write),
    binding!(
        "MaterializeGraphProjection",
        "graph.projections.materialize",
        GrpcAuthClass::Write
    ),
    binding!(
        "MarkGraphProjectionMaterializing",
        "graph.projections.materializing",
        GrpcAuthClass::Write
    ),
    binding!(
        "MarkGraphProjectionStale",
        "graph.projections.stale",
        GrpcAuthClass::Write
    ),
    binding!(
        "FailGraphProjection",
        "graph.projections.fail",
        GrpcAuthClass::Write
    ),
    binding!("AnalyticsJobs", "graph.jobs.list", GrpcAuthClass::Read),
    binding!("Scan", "collections.scan", GrpcAuthClass::Read),
    binding!("ExplainQuery", "query.explain", GrpcAuthClass::Read),
    binding!("Query", "query.execute", GrpcAuthClass::Read),
    binding!("QueryCausal", "query.execute", GrpcAuthClass::Read),
    binding!("BatchQuery", "query.execute", GrpcAuthClass::Read),
    binding!("PrepareQuery", "query.execute", GrpcAuthClass::Read),
    binding!("ExecutePrepared", "query.execute", GrpcAuthClass::Read),
    binding!("Search", "query.search", GrpcAuthClass::Read),
    binding!("TextSearch", "query.text_search", GrpcAuthClass::Read),
    binding!(
        "MultimodalSearch",
        "query.multimodal_search",
        GrpcAuthClass::Read
    ),
    binding!("HybridSearch", "query.hybrid_search", GrpcAuthClass::Read),
    binding!("ContextSearch", "query.context", GrpcAuthClass::Read),
    binding!("Similar", "collections.similar", GrpcAuthClass::Read),
    binding!("IvfSearch", "collections.ivf.search", GrpcAuthClass::Read),
    binding!(
        "GraphNeighborhood",
        "graph.neighborhood",
        GrpcAuthClass::Read
    ),
    binding!("GraphTraverse", "graph.traverse", GrpcAuthClass::Read),
    binding!(
        "GraphShortestPath",
        "graph.shortest_path",
        GrpcAuthClass::Read
    ),
    binding!(
        "GraphComponents",
        "graph.analytics.components",
        GrpcAuthClass::Read
    ),
    binding!(
        "GraphCentrality",
        "graph.analytics.centrality",
        GrpcAuthClass::Read
    ),
    binding!(
        "GraphCommunity",
        "graph.analytics.community",
        GrpcAuthClass::Read
    ),
    binding!(
        "GraphClustering",
        "graph.analytics.clustering",
        GrpcAuthClass::Read
    ),
    binding!(
        "GraphPersonalizedPagerank",
        "graph.analytics.pagerank_personalized",
        GrpcAuthClass::Read
    ),
    binding!("GraphHits", "graph.analytics.hits", GrpcAuthClass::Read),
    binding!("GraphCycles", "graph.analytics.cycles", GrpcAuthClass::Read),
    binding!(
        "GraphTopologicalSort",
        "graph.analytics.topological_sort",
        GrpcAuthClass::Read
    ),
    binding!("CreateRow", "collections.rows.create", GrpcAuthClass::Write),
    binding!(
        "CreateRowTyped",
        "collections.rows.create",
        GrpcAuthClass::Write
    ),
    binding!(
        "CreateNode",
        "collections.nodes.create",
        GrpcAuthClass::Write
    ),
    binding!(
        "CreateEdge",
        "collections.edges.create",
        GrpcAuthClass::Write
    ),
    binding!(
        "CreateVector",
        "collections.vectors.create",
        GrpcAuthClass::Write
    ),
    binding!(
        "CreateDocument",
        "collections.documents.create",
        GrpcAuthClass::Write
    ),
    binding!("CreateKv", "kv.dynamic.kv", GrpcAuthClass::Write),
    binding!("KvWatch", "collections.entities.get", GrpcAuthClass::Read),
    binding!(
        "BulkCreateRows",
        "collections.bulk.rows",
        GrpcAuthClass::Write
    ),
    binding!(
        "BulkInsertBinary",
        "collections.batch.insert",
        GrpcAuthClass::Write
    ),
    binding!(
        "BatchInsert",
        "collections.batch.insert",
        GrpcAuthClass::Write
    ),
    binding!(
        "BulkCreateNodes",
        "collections.bulk.nodes",
        GrpcAuthClass::Write
    ),
    binding!(
        "BulkCreateEdges",
        "collections.bulk.edges",
        GrpcAuthClass::Write
    ),
    binding!(
        "BulkCreateVectors",
        "collections.bulk.vectors",
        GrpcAuthClass::Write
    ),
    binding!(
        "BulkCreateDocuments",
        "collections.bulk.documents",
        GrpcAuthClass::Write
    ),
    binding!("Ask", "ai.ask", GrpcAuthClass::Read),
    binding!("AskStream", "ai.ask", GrpcAuthClass::Read),
    binding!("Embeddings", "ai.embeddings", GrpcAuthClass::Write),
    binding!("AiPrompt", "ai.prompt", GrpcAuthClass::Write),
    binding!("AiCredentials", "ai.credentials", GrpcAuthClass::Write),
    binding!(
        "PatchEntity",
        "collections.entities.patch",
        GrpcAuthClass::Write
    ),
    binding!(
        "CreateSnapshot",
        "physical.snapshot.create",
        GrpcAuthClass::Write
    ),
    binding!(
        "CreateExport",
        "physical.export.create",
        GrpcAuthClass::Write
    ),
    binding!(
        "ApplyRetention",
        "physical.retention.apply",
        GrpcAuthClass::Write
    ),
    binding!(
        "DeleteEntity",
        "collections.entities.delete",
        GrpcAuthClass::Write
    ),
    binding!("Checkpoint", "physical.checkpoint", GrpcAuthClass::Write),
    binding!("Topology", "client.topology", GrpcAuthClass::Open),
    binding!(
        "ExchangeReplicaVolumes",
        "ops.replication.snapshot",
        GrpcAuthClass::Replication(REPLICATION_STREAM_ACTION)
    ),
    binding!(
        "ReplicationStatus",
        "ops.replication.status",
        GrpcAuthClass::Read
    ),
    binding!(
        "StreamWalRecords",
        "ops.replication.snapshot",
        GrpcAuthClass::Replication(REPLICATION_STREAM_ACTION)
    ),
    binding!(
        "StreamWalBidi",
        "ops.replication.snapshot",
        GrpcAuthClass::Replication(REPLICATION_STREAM_ACTION)
    ),
    binding!(
        "PullWalRecords",
        "ops.replication.snapshot",
        GrpcAuthClass::Replication(REPLICATION_STREAM_ACTION)
    ),
    binding!(
        "ReplicationSnapshot",
        "ops.replication.snapshot",
        GrpcAuthClass::Replication(REPLICATION_STREAM_ACTION)
    ),
    // Replicas send the answers and audit entries of their users here. Any other
    // caller could store an answer that everybody then gets.
    binding!(
        "SubmitAskSideEffects",
        "ai.ask",
        GrpcAuthClass::Replication(REPLICATION_STREAM_ACTION)
    ),
    binding!(
        "AckReplicaLsn",
        "ops.replication.snapshot",
        GrpcAuthClass::Replication(REPLICATION_ACK_ACTION)
    ),
    binding!(
        "CreateCollection",
        "collections.create",
        GrpcAuthClass::Write
    ),
    binding!("DropCollection", "collections.drop", GrpcAuthClass::Admin),
    binding!(
        "DescribeCollection",
        "collections.schema",
        GrpcAuthClass::Read
    ),
    binding!("AuthBootstrap", "auth.bootstrap", GrpcAuthClass::Open),
    binding!("AuthLogin", "auth.login", GrpcAuthClass::Open),
    binding!("AuthCreateUser", "auth.users.create", GrpcAuthClass::Admin),
    binding!("AuthDeleteUser", "auth.users.delete", GrpcAuthClass::Admin),
    binding!("AuthListUsers", "auth.users.list", GrpcAuthClass::Admin),
    binding!(
        "AuthCreateApiKey",
        "auth.api_keys.create",
        GrpcAuthClass::Admin
    ),
    binding!(
        "AuthRevokeApiKey",
        "auth.api_keys.delete",
        GrpcAuthClass::Admin
    ),
    binding!(
        "AuthChangePassword",
        "auth.change_password",
        GrpcAuthClass::Open
    ),
    binding!("AuthWhoAmI", "auth.whoami", GrpcAuthClass::Open),
];

#[derive(Clone, Debug)]
pub(super) struct GrpcDispatchContext {
    pub(super) identity: Option<(crate::auth::UserId, Role)>,
}

#[derive(Clone)]
pub(super) struct GrpcCatalogService {
    inner: RedDbServer<GrpcRuntime>,
    runtime: GrpcRuntime,
}

impl GrpcCatalogService {
    pub(super) fn new(inner: RedDbServer<GrpcRuntime>, runtime: GrpcRuntime) -> Self {
        Self { inner, runtime }
    }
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
        // Command policies are evaluated here, before the call's bundle exists.
        let _peer = crate::runtime::execution_context::RequestPeerGuard::install(peer);
        let authorization = binding_for_path(request.uri().path()).and_then(|binding| {
            // Only the replication bindings accept an mTLS peer certificate as
            // the principal; every other RPC authenticates from metadata, so a
            // cert-bearing client neither gains access without an API key nor
            // gets its metadata role downgraded.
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

/// The catalog commands gRPC serves. `grpc_catalog_bindings_cover_every_exposed_rpc`
/// pins this table against `service RedDb`, so the bindings are the gRPC surface
/// and the command-coverage matrix reads them instead of re-parsing the proto.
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

/// The quota per caller, as over HTTP. Health probes and the other servers of
/// a cluster don't count.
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
        // Without a login nobody has checked the token.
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
        // `--no-auth` is an explicit operator choice that makes every server
        // surface anonymous, including the internal primary/replica channel.
        // Keep the capability gate unchanged whenever auth is enabled.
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

    // The admin gate runs before the catalog so its denial code stays
    // PERMISSION_DENIED for anonymous callers too, matching `authorize_admin`.
    if binding.auth == GrpcAuthClass::Admin {
        crate::auth::middleware::check_permission(auth, false, true)
            .map_err(Status::permission_denied)?;
    }

    // Same rule as over HTTP.
    if binding.auth == GrpcAuthClass::Write
        && crate::server::route_catalog::reaches_beyond_a_tenant(binding.command_id)
    {
        match &resolved.identity {
            None if runtime.auth_store.is_enabled()
                && crate::server::route_catalog::needs_a_login(binding.command_id) =>
            {
                return Err(Status::unauthenticated("log in first"))
            }
            // Also with OAuth as the only login.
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
    // `authorize_read`/`authorize_write` both reported denials as
    // UNAUTHENTICATED; keep that mapping so clients see no status change.
    crate::server::route_catalog::CommandAuthorizer::new(crate::server::command_catalog(), &engine)
        .authorize(&operation_context, binding.command_id)
        .map_err(|error| Status::unauthenticated(error.to_string()))?;

    // Replica write gate. Every RPC that used to call `authorize_write` is
    // bound to `GrpcAuthClass::Write`, so the gate covers the same set
    // regardless of the command's own auth requirement. The body of the call
    // has not arrived yet, so the command asks again when it writes.
    if binding.auth == GrpcAuthClass::Write {
        drop(
            runtime
                .runtime
                .check_write(crate::runtime::write_gate::WriteKind::Dml)
                .map_err(|error| Status::failed_precondition(error.to_string()))?,
        );
    }

    Ok(GrpcDispatchContext {
        identity: resolved.identity,
    })
}

pub(super) fn principal_can_ack_replication(
    auth_store: &AuthStore,
    principal: &crate::auth::UserId,
) -> bool {
    auth_store.may_replicate(principal, REPLICATION_ACK_ACTION)
}

/// Issue #820: replication capabilities are policy-only. A `DefaultDeny`
/// never falls through to the legacy RBAC posture, so a read-role key cannot
/// stream the WAL or ack an LSN without an explicit policy grant.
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

/// Address of the socket that carried this call.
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

/// Commands of the class `Write` that change nothing. A policy can give them to
/// a user with the role `read`.
const ONLY_READS: [&str; 2] = ["serverless.attach", "ai.embeddings"];

/// Commands that carry a statement. The engine checks the rights that the
/// statement needs, as over HTTP, so a user with a `GRANT` needs no second one
/// for the command. A policy can still deny the command.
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
            // `check_permission` let anonymous callers through whenever the
            // deployment did not require authentication; a `Denied` result
            // (bad or missing token under `require_auth`) never passed.
            return default_allow || matches!(self.auth, AuthResult::Anonymous);
        };
        let Some(username) = self.username else {
            return default_allow;
        };
        // A policy gives nothing beyond the role, as over HTTP.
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

/// The IAM action a binding class evaluates, plus whether a principal with no
/// matching policy statement is allowed through.
fn class_policy(class: GrpcAuthClass) -> (&'static str, bool) {
    match class {
        GrpcAuthClass::Open => ("select", true),
        GrpcAuthClass::Read => ("select", false),
        GrpcAuthClass::Write => ("write", false),
        GrpcAuthClass::Admin => ("admin:*", false),
        // Handled by `authorize_replication_capability`, which never reaches
        // this engine.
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
    /// Follow the user of a call that stays open.
    pub(super) fn caller_account<T>(&self, request: &Request<T>) -> Option<AccountWatch> {
        let user = authorized_principal(request).ok()?;
        self.auth_store
            .follow_account(user, grpc_token(request.metadata()))
    }
}

/// A response stream that ends when its user is removed, disabled or changed.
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
            let status = item.expect("status").expect_err("ended");
            assert_eq!(status.code(), tonic::Code::Unauthenticated);
        };
        store.revoke_api_key(&key).unwrap();
        ended(key_stream.next().await);
        by_password.send(Ok(2)).await.unwrap();
        assert_eq!(password_stream.next().await.unwrap().unwrap(), 2);
        store.delete_user("alice").unwrap();
        ended(password_stream.next().await);
    }

    /// The guard every gRPC method called by hand before dispatch consumed
    /// the catalog, recovered from `origin/main`'s
    /// `crates/reddb-server/src/grpc/service_impl.rs`. This table is the
    /// independent record of the pre-catalog behaviour: the matrix test
    /// below derives its expectations from here and its actuals from
    /// [`GRPC_COMMAND_BINDINGS`], so a binding that downgrades a method
    /// fails CI.
    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    enum PrePrGuard {
        /// No inline guard, or the handler owns its own check.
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

    /// The decision the pre-catalog guard produced for `principal`, on a
    /// deployment with auth enabled and `require_auth` on and no IAM policies
    /// attached (the legacy-RBAC posture).
    fn expected_outcome(guard: PrePrGuard, principal: Principal) -> Outcome {
        match (guard, principal) {
            (PrePrGuard::NoGuard, _) => Outcome::Allow,
            // `check_permission` mapped every read/write denial to
            // UNAUTHENTICATED, including an authenticated-but-insufficient
            // role.
            (PrePrGuard::Read, Principal::Anonymous) => Outcome::Unauthenticated,
            (PrePrGuard::Read, _) => Outcome::Allow,
            (PrePrGuard::Write, Principal::Anonymous | Principal::Read) => Outcome::Unauthenticated,
            (PrePrGuard::Write, _) => Outcome::Allow,
            // `authorize_admin` mapped every denial to PERMISSION_DENIED.
            (PrePrGuard::Admin, Principal::Admin) => Outcome::Allow,
            (PrePrGuard::Admin, _) => Outcome::PermissionDenied,
            // Replication capabilities are policy-only: with no policy
            // attached every authenticated role is denied, and there is no
            // legacy-RBAC fallback that a read key could ride.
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
                RedDBRuntime::with_options(crate::api::RedDBOptions::in_memory()).expect("runtime");
            let auth_store = Arc::new(AuthStore::new(crate::auth::AuthConfig {
                enabled: true,
                require_auth: true,
                ..crate::auth::AuthConfig::default()
            }));
            auth_store
                .create_user("reader", "p", Role::Read)
                .expect("reader");
            auth_store
                .create_user("writer", "p", Role::Write)
                .expect("writer");
            auth_store
                .create_user("root", "p", Role::Admin)
                .expect("root");
            let read_key = auth_store
                .create_api_key("reader", "read", Role::Read)
                .expect("read key")
                .key;
            let write_key = auth_store
                .create_api_key("writer", "write", Role::Write)
                .expect("write key")
                .key;
            let admin_key = auth_store
                .create_api_key("root", "admin", Role::Admin)
                .expect("admin key")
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
            metadata.insert(
                "authorization",
                format!("Bearer {key}").parse().expect("metadata value"),
            );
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
            .expect("tenant user");
        let key = harness
            .grpc
            .auth_store
            .create_api_key_in_tenant(Some("acme"), "alice", "grpc", Role::Read)
            .expect("tenant key")
            .key;
        let mut metadata = MetadataMap::new();
        metadata.insert(
            "authorization",
            format!("Bearer {key}").parse().expect("metadata value"),
        );

        let context = authorize_binding(&harness.grpc, binding("Query"), &metadata, None)
            .expect("tenant query authorization");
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
                .expect("policy"),
            )
            .expect("save policy");
        for user in ["reader", "writer"] {
            store
                .attach_policy(
                    PrincipalRef::User(crate::auth::UserId::platform(user)),
                    "all",
                )
                .expect("attach");
        }
        let mut writing = 0;
        for rpc in GRPC_COMMAND_BINDINGS {
            // These two report or compute something and store nothing.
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
                // No policy names the replication for the administrator.
                if matches!(rpc.auth, GrpcAuthClass::Replication(_))
                    && principal == Principal::Admin
                {
                    continue;
                }
                let decided = harness.decide(rpc, principal);
                assert_eq!(decided, expected, "{} as {principal:?}", rpc.rpc);
            }
        }
        assert!(writing >= 48, "{writing}");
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
                .expect("tenant user");
            let key = store
                .create_api_key_in_tenant(Some("acme"), name, "grpc", role)
                .expect("tenant key")
                .key;
            let mut metadata = MetadataMap::new();
            metadata.insert(
                "authorization",
                format!("Bearer {key}").parse().expect("metadata value"),
            );
            for rpc in ["Checkpoint", "ApplyRetention", "CreateSnapshot"] {
                let rpc = binding(rpc);
                assert_eq!(
                    outcome(authorize_binding(&harness.grpc, rpc, &metadata, None)),
                    Outcome::PermissionDenied,
                    "{name}: {}",
                    rpc.rpc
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
                    format!("Bearer {token}").parse().expect("metadata value"),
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
                assert_eq!(ask(rpc, Some(&user)), Outcome::Allow, "{role}: {rpc}");
                let user = format!(r#""role":"{role}","tenant":"acme""#);
                assert_eq!(
                    ask(rpc, Some(&user)),
                    Outcome::PermissionDenied,
                    "{role}: {rpc}"
                );
            }
            assert_eq!(ask(rpc, None), Outcome::Unauthenticated, "{rpc}");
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
            .unwrap_or_else(|| panic!("no binding for {rpc}"))
    }

    fn install_replication_policy(store: &AuthStore, username: &str, id: &str, action: &str) {
        let policy_json = format!(
            r#"{{"id":"{id}","version":1,"statements":[{{"effect":"allow","actions":["{action}"],"resources":["cluster:replication"]}}]}}"#
        );
        store
            .put_policy(crate::auth::policies::Policy::from_json_str(&policy_json).expect("policy"))
            .expect("put policy");
        store
            .attach_policy(
                crate::auth::store::PrincipalRef::User(crate::auth::UserId::platform(username)),
                id,
            )
            .expect("attach policy");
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
            assert!(
                crate::server::command_catalog()
                    .command(binding.command_id)
                    .is_some(),
                "gRPC method {} maps to unknown command {}",
                binding.rpc,
                binding.command_id
            );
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

    /// Issue #2146: dispatch authorization must reach the same decision the
    /// hand-written guards did, for every binding and every principal class.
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

        assert!(mismatches.is_empty(), "{}", mismatches.join("\n"));
        assert_eq!(checked, GRPC_COMMAND_BINDINGS.len() * PRINCIPALS.len());
    }

    #[test]
    fn grpc_dispatch_preserves_tenant_scoped_identity() {
        let harness = Harness::new();
        harness
            .grpc
            .auth_store
            .create_user_in_tenant(Some("acme"), "tenant-admin", "p", Role::Admin)
            .expect("tenant admin");
        let key = harness
            .grpc
            .auth_store
            .create_api_key_in_tenant(Some("acme"), "tenant-admin", "admin", Role::Admin)
            .expect("tenant admin key")
            .key;
        let mut metadata = MetadataMap::new();
        metadata.insert(
            "authorization",
            format!("Bearer {key}").parse().expect("metadata value"),
        );

        let context = authorize_binding(&harness.grpc, binding("AuthCreateUser"), &metadata, None)
            .expect("tenant admin authorization");
        let (identity, role) = context.identity.expect("typed identity");
        assert_eq!(identity.username, "tenant-admin");
        assert_eq!(identity.tenant.as_deref(), Some("acme"));
        assert_eq!(role, Role::Admin);
    }

    /// Issue #820: the stream and ack capabilities stay separate, and neither
    /// falls through to the legacy RBAC posture.
    #[test]
    fn replication_capabilities_are_policy_only_and_split() {
        let harness = Harness::new();
        install_replication_policy(
            &harness.grpc.auth_store,
            "reader",
            "p_stream_only",
            REPLICATION_STREAM_ACTION,
        );
        install_replication_policy(
            &harness.grpc.auth_store,
            "writer",
            "p_ack_only",
            REPLICATION_ACK_ACTION,
        );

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
                Outcome::Allow,
                "{rpc} with the stream capability"
            );
            assert_eq!(
                harness.decide(binding(rpc), Principal::Write),
                Outcome::PermissionDenied,
                "{rpc} with only the ack capability"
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

    /// The engine checks the rights of a statement. A second right for the
    /// command that carries it would make a `GRANT` useless over gRPC.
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
                assert_eq!(
                    harness.decide(binding(rpc), user),
                    Outcome::Allow,
                    "{rpc}: {user:?}"
                );
            }
            assert_eq!(
                harness.decide(binding(rpc), Principal::Anonymous),
                Outcome::Unauthenticated,
                "{rpc}"
            );
        }
        for rpc in ["Scan", "Stats", "CreateRow", "BulkInsertBinary"] {
            assert_eq!(
                harness.decide(binding(rpc), Principal::Write),
                Outcome::Unauthenticated,
                "{rpc}"
            );
        }
        // A policy can still close it.
        let policy = r#"{"id":"no_queries","version":1,"statements":[{"effect":"deny","actions":["select"],"resources":["command:client:query.execute"]}]}"#;
        store
            .put_policy(crate::auth::policies::Policy::from_json_str(policy).expect("policy"))
            .expect("put policy");
        store
            .attach_policy(
                crate::auth::store::PrincipalRef::User(crate::auth::UserId::platform("writer")),
                "no_queries",
            )
            .expect("attach policy");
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
        let runtime =
            RedDBRuntime::with_options(crate::api::RedDBOptions::in_memory()).expect("runtime");
        let grpc = GrpcRuntime {
            runtime,
            auth_store: Arc::new(AuthStore::new(crate::auth::AuthConfig {
                enabled: false,
                require_auth: false,
                ..crate::auth::AuthConfig::default()
            })),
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
                .unwrap_or_else(|error| panic!("{rpc} rejected in --no-auth mode: {error}"));
            assert_eq!(context.identity, None, "{rpc} must stay anonymous");
        }
    }

    /// Only the replication bindings accept an mTLS peer certificate as the
    /// principal, so a cert-bearing client without an API key gains nothing
    /// on the other RPCs.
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
