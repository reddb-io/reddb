use crate::server::route_catalog::{
    ListenerSurface, RouteAlias, RouteAudience, RouteAuth, RouteEntry, RouteGroupDefaults,
    RouteMethod, RouteMiddleware, RouteRegistry, RouteRequest, RouteStability,
};
use crate::server::routes::common::{
    ADMIN_TOKEN_MIDDLEWARE, ALL_SURFACES, PUBLIC_ADMIN_SURFACES, PUBLIC_MIDDLEWARE,
    PUBLIC_NO_QUOTA_MIDDLEWARE, PUBLIC_SURFACES, STANDARD_MIDDLEWARE,
};
use crate::server::*;
use crate::server_ports::RedDBRuntimeServerExt;

const ADMIN_SURFACES: &[ListenerSurface] = &[ListenerSurface::Public, ListenerSurface::Admin];
const OPS_READ_CLUSTER_MIDDLEWARE: &[RouteMiddleware] = &[
    RouteMiddleware::CorsPreflight,
    RouteMiddleware::ListenerSurfaceGate,
    RouteMiddleware::AuthGate,
    RouteMiddleware::QuotaGate,
    RouteMiddleware::OpsPolicy("ops:read:cluster"),
];
const OPS_ADMIN_MIDDLEWARE: &[RouteMiddleware] = &[
    RouteMiddleware::CorsPreflight,
    RouteMiddleware::ListenerSurfaceGate,
    RouteMiddleware::AuthGate,
    RouteMiddleware::QuotaGate,
    RouteMiddleware::OpsPolicy("ops:admin"),
];

const ADMIN_MUTATION: RouteGroupDefaults = RouteGroupDefaults {
    family: "admin",
    audience: RouteAudience::Operator,
    auth: RouteAuth::PlatformAdmin,
    surfaces: ADMIN_SURFACES,
    stability: RouteStability::Stable,
    middlewares: ADMIN_TOKEN_MIDDLEWARE,
};

const ADMIN_POLICY: RouteGroupDefaults = RouteGroupDefaults {
    family: "admin",
    audience: RouteAudience::Operator,
    auth: RouteAuth::PlatformAdmin,
    surfaces: ADMIN_SURFACES,
    stability: RouteStability::Stable,
    middlewares: ADMIN_TOKEN_MIDDLEWARE,
};

const OPS_READ: RouteGroupDefaults = RouteGroupDefaults {
    family: "ops",
    audience: RouteAudience::Operator,
    auth: RouteAuth::OpsCapability("ops:read:cluster"),
    surfaces: PUBLIC_ADMIN_SURFACES,
    stability: RouteStability::Stable,
    middlewares: OPS_READ_CLUSTER_MIDDLEWARE,
};

const OPS_PUBLIC: RouteGroupDefaults = RouteGroupDefaults {
    family: "ops",
    audience: RouteAudience::Infra,
    auth: RouteAuth::Public,
    surfaces: PUBLIC_ADMIN_SURFACES,
    stability: RouteStability::Stable,
    middlewares: PUBLIC_MIDDLEWARE,
};

const OPS_PUBLIC_PROBE: RouteGroupDefaults = RouteGroupDefaults {
    family: "ops",
    audience: RouteAudience::Infra,
    auth: RouteAuth::Public,
    surfaces: ALL_SURFACES,
    stability: RouteStability::Stable,
    middlewares: PUBLIC_NO_QUOTA_MIDDLEWARE,
};

const OPS_EC_FIELD: RouteGroupDefaults = RouteGroupDefaults {
    family: "ops",
    audience: RouteAudience::Client,
    auth: RouteAuth::UserRequired,
    surfaces: PUBLIC_SURFACES,
    stability: RouteStability::Stable,
    middlewares: STANDARD_MIDDLEWARE,
};

const ADMIN_STATUS_ALIASES: &[RouteAlias] = &[RouteAlias::canonical(
    RouteMethod::Get,
    "/v1/admin/status",
    "canonical v1 admin status path",
)];
const CLUSTER_STATUS_ALIASES: &[RouteAlias] = &[RouteAlias::canonical(
    RouteMethod::Get,
    "/v1/ops/cluster/status",
    "canonical v1 ops cluster path",
)];
const CAPABILITIES_ALIASES: &[RouteAlias] = &[RouteAlias::canonical(
    RouteMethod::Get,
    "/v1/capabilities",
    "canonical v1 capabilities path",
)];
const CLUSTER_PLACEMENT_POLICY_PUT_ALIASES: &[RouteAlias] = &[
    RouteAlias::canonical(
        RouteMethod::Put,
        "/v1/ops/cluster/placement/policy",
        "canonical v1 ops cluster placement policy path",
    ),
    RouteAlias::compatibility(
        RouteMethod::Put,
        "/v1/admin/cluster/placement/policy",
        "v1 admin cluster placement policy path",
    ),
];
const CLUSTER_PLACEMENT_ADVICE_APPLY_ALIASES: &[RouteAlias] = &[
    RouteAlias::canonical(
        RouteMethod::Post,
        "/v1/ops/cluster/placement/advice/apply",
        "canonical v1 ops cluster placement advice apply path",
    ),
    RouteAlias::compatibility(
        RouteMethod::Post,
        "/v1/admin/cluster/placement/advice/apply",
        "v1 admin cluster placement advice apply path",
    ),
];
const CLUSTER_BACKUP_ALIASES: &[RouteAlias] = &[
    RouteAlias::canonical(
        RouteMethod::Post,
        "/v1/ops/cluster/backup",
        "canonical v1 ops cluster backup path",
    ),
    RouteAlias::compatibility(
        RouteMethod::Post,
        "/v1/admin/cluster/backup",
        "v1 admin cluster backup path",
    ),
];
const CLUSTER_RESTORE_ALIASES: &[RouteAlias] = &[
    RouteAlias::canonical(
        RouteMethod::Post,
        "/v1/ops/cluster/restore",
        "canonical v1 ops cluster restore path",
    ),
    RouteAlias::compatibility(
        RouteMethod::Post,
        "/v1/admin/cluster/restore",
        "v1 admin cluster restore path",
    ),
];

macro_rules! admin_aliases {
    ($method:expr, $pattern:expr) => {
        &[RouteAlias::canonical(
            $method,
            $pattern,
            "canonical v1 admin path",
        )]
    };
}

macro_rules! ops_aliases {
    ($method:expr, $pattern:expr) => {
        &[RouteAlias::canonical(
            $method,
            $pattern,
            "canonical v1 ops path",
        )]
    };
}

const ADMIN_MUTATION_ROUTES: &[RouteEntry] = &[
    RouteEntry::with_aliases(
        "admin.shutdown",
        RouteMethod::Post,
        "/admin/shutdown",
        admin_aliases!(RouteMethod::Post, "/v1/admin/shutdown"),
        admin_shutdown,
    ),
    RouteEntry::with_aliases(
        "admin.drain",
        RouteMethod::Post,
        "/admin/drain",
        admin_aliases!(RouteMethod::Post, "/v1/admin/drain"),
        admin_drain,
    ),
    RouteEntry::with_aliases(
        "admin.restore",
        RouteMethod::Post,
        "/admin/restore",
        admin_aliases!(RouteMethod::Post, "/v1/admin/restore"),
        admin_restore,
    ),
    RouteEntry::with_aliases(
        "admin.backup",
        RouteMethod::Post,
        "/admin/backup",
        admin_aliases!(RouteMethod::Post, "/v1/admin/backup"),
        admin_backup,
    ),
    RouteEntry::with_aliases(
        "admin.auth.login_guard",
        RouteMethod::Get,
        "/admin/auth/login-guard",
        admin_aliases!(RouteMethod::Get, "/v1/admin/auth/login-guard"),
        admin_login_guard,
    ),
    RouteEntry::with_aliases(
        "admin.auth.login_guard.release",
        RouteMethod::Post,
        "/admin/auth/login-guard/release",
        admin_aliases!(RouteMethod::Post, "/v1/admin/auth/login-guard/release"),
        admin_login_guard_release,
    ),
    RouteEntry::with_aliases(
        "admin.readonly",
        RouteMethod::Post,
        "/admin/readonly",
        admin_aliases!(RouteMethod::Post, "/v1/admin/readonly"),
        admin_readonly,
    ),
    RouteEntry::with_aliases(
        "admin.blob_cache.sweep",
        RouteMethod::Post,
        "/admin/blob_cache/sweep",
        admin_aliases!(RouteMethod::Post, "/v1/admin/blob-cache/sweep"),
        admin_blob_cache_sweep,
    ),
    RouteEntry::with_aliases(
        "admin.cluster.join",
        RouteMethod::Post,
        "/cluster/join",
        admin_aliases!(RouteMethod::Post, "/v1/admin/cluster/join"),
        admin_cluster_join,
    ),
    RouteEntry::with_aliases(
        "admin.cluster.drain",
        RouteMethod::Post,
        "/cluster/drain",
        admin_aliases!(RouteMethod::Post, "/v1/admin/cluster/drain"),
        admin_cluster_drain,
    ),
    RouteEntry::with_aliases(
        "admin.cluster.remove",
        RouteMethod::Post,
        "/cluster/remove",
        admin_aliases!(RouteMethod::Post, "/v1/admin/cluster/remove"),
        admin_cluster_remove,
    ),
    RouteEntry::with_aliases(
        "admin.cluster.voters.add",
        RouteMethod::Post,
        "/cluster/voters/add",
        admin_aliases!(RouteMethod::Post, "/v1/admin/cluster/voters/add"),
        admin_cluster_voters_add,
    ),
    RouteEntry::with_aliases(
        "admin.cluster.voters.remove",
        RouteMethod::Post,
        "/cluster/voters/remove",
        admin_aliases!(RouteMethod::Post, "/v1/admin/cluster/voters/remove"),
        admin_cluster_voters_remove,
    ),
    RouteEntry::with_aliases(
        "admin.cluster.voters.replace",
        RouteMethod::Post,
        "/cluster/voters/replace",
        admin_aliases!(RouteMethod::Post, "/v1/admin/cluster/voters/replace"),
        admin_cluster_voters_replace,
    ),
    RouteEntry::with_aliases(
        "admin.cluster.split",
        RouteMethod::Post,
        "/cluster/split",
        admin_aliases!(RouteMethod::Post, "/v1/admin/cluster/split"),
        admin_cluster_split,
    ),
    RouteEntry::with_aliases(
        "admin.cluster.rebalance",
        RouteMethod::Post,
        "/cluster/rebalance",
        admin_aliases!(RouteMethod::Post, "/v1/admin/cluster/rebalance"),
        admin_cluster_rebalance,
    ),
    RouteEntry::with_aliases(
        "admin.cluster.range.backup",
        RouteMethod::Post,
        "/cluster/range/backup",
        admin_aliases!(RouteMethod::Post, "/v1/admin/cluster/range/backup"),
        admin_cluster_range_backup,
    ),
    RouteEntry::with_aliases(
        "admin.cluster.range.restore",
        RouteMethod::Post,
        "/cluster/range/restore",
        admin_aliases!(RouteMethod::Post, "/v1/admin/cluster/range/restore"),
        admin_cluster_range_restore,
    ),
    RouteEntry::with_aliases(
        "admin.cluster.backup",
        RouteMethod::Post,
        "/cluster/backup",
        CLUSTER_BACKUP_ALIASES,
        admin_cluster_backup,
    ),
    RouteEntry::with_aliases(
        "admin.cluster.restore",
        RouteMethod::Post,
        "/cluster/restore",
        CLUSTER_RESTORE_ALIASES,
        admin_cluster_restore,
    ),
    RouteEntry::with_aliases(
        "admin.cluster.recovery.strict",
        RouteMethod::Post,
        "/cluster/recovery/strict",
        admin_aliases!(RouteMethod::Post, "/v1/admin/cluster/recovery/strict"),
        admin_cluster_recovery_strict,
    ),
    RouteEntry::with_aliases(
        "admin.cluster.tiering.policy",
        RouteMethod::Post,
        "/cluster/tiering/policy",
        admin_aliases!(RouteMethod::Post, "/v1/admin/cluster/tiering/policy"),
        admin_cluster_tiering_policy,
    ),
    RouteEntry::with_aliases(
        "admin.cluster.placement.policy.put",
        RouteMethod::Put,
        "/cluster/placement/policy",
        CLUSTER_PLACEMENT_POLICY_PUT_ALIASES,
        admin_cluster_placement_policy_put,
    ),
    RouteEntry::with_aliases(
        "admin.cluster.placement.advice.apply",
        RouteMethod::Post,
        "/cluster/placement/advice/apply",
        CLUSTER_PLACEMENT_ADVICE_APPLY_ALIASES,
        admin_cluster_placement_advice_apply,
    ),
    RouteEntry::with_aliases(
        "admin.cluster.schema_changes.start",
        RouteMethod::Post,
        "/cluster/schema-changes",
        admin_aliases!(RouteMethod::Post, "/v1/admin/cluster/schema-changes"),
        admin_cluster_schema_changes_start,
    ),
    RouteEntry::with_aliases(
        "admin.cluster.schema_changes.cancel",
        RouteMethod::Post,
        "/cluster/schema-changes/:id/cancel",
        admin_aliases!(
            RouteMethod::Post,
            "/v1/admin/cluster/schema-changes/:id/cancel"
        ),
        admin_cluster_schema_changes_cancel,
    ),
    RouteEntry::with_aliases(
        "admin.blob_cache.flush_namespace",
        RouteMethod::Post,
        "/admin/blob_cache/flush_namespace",
        admin_aliases!(RouteMethod::Post, "/v1/admin/blob-cache/flush-namespace"),
        admin_blob_cache_flush_namespace,
    ),
    RouteEntry::with_aliases(
        "admin.cache.compare_and_set",
        RouteMethod::Post,
        "/admin/cache/compare-and-set",
        admin_aliases!(RouteMethod::Post, "/v1/admin/cache/compare-and-set"),
        admin_cache_compare_and_set,
    ),
    RouteEntry::with_aliases(
        "admin.failover.promote",
        RouteMethod::Post,
        "/admin/failover/promote",
        admin_aliases!(RouteMethod::Post, "/v1/admin/failover/promote"),
        admin_failover_promote,
    ),
    RouteEntry::with_aliases(
        "admin.replication.confirm_rewind",
        RouteMethod::Post,
        "/admin/replication/rejoin/confirm-rewind",
        admin_aliases!(
            RouteMethod::Post,
            "/v1/admin/replication/rejoin/confirm-rewind"
        ),
        admin_replication_confirm_rewind,
    ),
    RouteEntry::with_aliases(
        "ops.replication.snapshot",
        RouteMethod::Post,
        "/replication/snapshot",
        ops_aliases!(RouteMethod::Post, "/v1/ops/replication/snapshot"),
        ops_replication_snapshot,
    ),
];

const ADMIN_POLICY_AUDIT_ROUTES: &[RouteEntry] = &[RouteEntry::with_aliases(
    "admin.audit",
    RouteMethod::Get,
    "/admin/audit",
    admin_aliases!(RouteMethod::Get, "/v1/admin/audit"),
    admin_audit,
)];

const ADMIN_POLICY_ROUTES: &[RouteEntry] = &[
    RouteEntry::with_aliases(
        "admin.policies.list",
        RouteMethod::Get,
        "/admin/policies",
        admin_aliases!(RouteMethod::Get, "/v1/admin/policies"),
        admin_policies_list,
    ),
    RouteEntry::with_aliases(
        "admin.policies.simulate",
        RouteMethod::Post,
        "/admin/policies/simulate",
        admin_aliases!(RouteMethod::Post, "/v1/admin/policies/simulate"),
        admin_policies_simulate,
    ),
    RouteEntry::with_aliases(
        "admin.policies.lint",
        RouteMethod::Post,
        "/admin/policies/lint",
        admin_aliases!(RouteMethod::Post, "/v1/admin/policies/lint"),
        admin_policies_lint,
    ),
    RouteEntry::with_aliases(
        "admin.policies.migrate_mode",
        RouteMethod::Post,
        "/admin/policies/migrate-mode",
        admin_aliases!(RouteMethod::Post, "/v1/admin/policies/migrate-mode"),
        admin_policies_migrate_mode,
    ),
    RouteEntry::with_aliases(
        "admin.policies.actions",
        RouteMethod::Get,
        "/admin/policies/actions",
        admin_aliases!(RouteMethod::Get, "/v1/admin/policies/actions"),
        admin_policies_actions,
    ),
    RouteEntry::with_aliases(
        "admin.policies.put",
        RouteMethod::Put,
        "/admin/policies/:id",
        admin_aliases!(RouteMethod::Put, "/v1/admin/policies/:id"),
        admin_policies_put,
    ),
    RouteEntry::with_aliases(
        "admin.policies.get",
        RouteMethod::Get,
        "/admin/policies/:id",
        admin_aliases!(RouteMethod::Get, "/v1/admin/policies/:id"),
        admin_policies_get,
    ),
    RouteEntry::with_aliases(
        "admin.policies.delete",
        RouteMethod::Delete,
        "/admin/policies/:id",
        admin_aliases!(RouteMethod::Delete, "/v1/admin/policies/:id"),
        admin_policies_delete,
    ),
    RouteEntry::with_aliases(
        "admin.users.effective_permissions",
        RouteMethod::Get,
        "/admin/users/:user/effective-permissions",
        admin_aliases!(
            RouteMethod::Get,
            "/v1/admin/users/:user/effective-permissions"
        ),
        admin_users_effective_permissions,
    ),
    RouteEntry::with_aliases(
        "admin.users.groups.add",
        RouteMethod::Put,
        "/admin/users/:user/groups/:group",
        admin_aliases!(RouteMethod::Put, "/v1/admin/users/:user/groups/:group"),
        admin_users_groups_add,
    ),
    RouteEntry::with_aliases(
        "admin.users.groups.remove",
        RouteMethod::Delete,
        "/admin/users/:user/groups/:group",
        admin_aliases!(RouteMethod::Delete, "/v1/admin/users/:user/groups/:group"),
        admin_users_groups_remove,
    ),
    RouteEntry::with_aliases(
        "admin.users.policies.attach",
        RouteMethod::Put,
        "/admin/users/:user/policies/:policy",
        admin_aliases!(RouteMethod::Put, "/v1/admin/users/:user/policies/:policy"),
        admin_users_policies_attach,
    ),
    RouteEntry::with_aliases(
        "admin.users.policies.detach",
        RouteMethod::Delete,
        "/admin/users/:user/policies/:policy",
        admin_aliases!(
            RouteMethod::Delete,
            "/v1/admin/users/:user/policies/:policy"
        ),
        admin_users_policies_detach,
    ),
    RouteEntry::with_aliases(
        "admin.groups.policies.attach",
        RouteMethod::Put,
        "/admin/groups/:group/policies/:policy",
        admin_aliases!(RouteMethod::Put, "/v1/admin/groups/:group/policies/:policy"),
        admin_groups_policies_attach,
    ),
    RouteEntry::with_aliases(
        "admin.groups.policies.detach",
        RouteMethod::Delete,
        "/admin/groups/:group/policies/:policy",
        admin_aliases!(
            RouteMethod::Delete,
            "/v1/admin/groups/:group/policies/:policy"
        ),
        admin_groups_policies_detach,
    ),
];

const OPS_READ_ROUTES: &[RouteEntry] = &[
    RouteEntry::with_aliases(
        "admin.status",
        RouteMethod::Get,
        "/admin/status",
        ADMIN_STATUS_ALIASES,
        admin_status,
    ),
    RouteEntry::with_aliases(
        "admin.blob_cache.stats",
        RouteMethod::Get,
        "/admin/blob_cache/stats",
        ops_aliases!(RouteMethod::Get, "/v1/ops/blob-cache/stats"),
        admin_blob_cache_stats,
    ),
    RouteEntry::with_aliases(
        "ops.ec.status",
        RouteMethod::Get,
        "/ec/status",
        ops_aliases!(RouteMethod::Get, "/v1/ops/ec/status"),
        ops_ec_status,
    ),
    RouteEntry::with_aliases(
        "ops.backup.status",
        RouteMethod::Get,
        "/backup/status",
        ops_aliases!(RouteMethod::Get, "/v1/ops/backup/status"),
        ops_backup_status,
    ),
    RouteEntry::with_aliases(
        "ops.backup.trigger",
        RouteMethod::Post,
        "/backup/trigger",
        ops_aliases!(RouteMethod::Post, "/v1/ops/backup/trigger"),
        ops_backup_trigger,
    ),
    RouteEntry::with_aliases(
        "ops.recovery.restore_points",
        RouteMethod::Get,
        "/recovery/restore-points",
        ops_aliases!(RouteMethod::Get, "/v1/ops/recovery/restore-points"),
        ops_recovery_restore_points,
    ),
    RouteEntry::with_aliases(
        "ops.replication.status",
        RouteMethod::Get,
        "/replication/status",
        ops_aliases!(RouteMethod::Get, "/v1/ops/replication/status"),
        ops_replication_status,
    ),
    RouteEntry::with_aliases(
        "ops.topology.graph",
        RouteMethod::Get,
        "/v1/topology/graph",
        ops_aliases!(RouteMethod::Get, "/v1/ops/topology/graph"),
        ops_topology_graph,
    ),
    RouteEntry::with_aliases(
        "ops.cluster.status",
        RouteMethod::Get,
        "/cluster/status",
        CLUSTER_STATUS_ALIASES,
        ops_cluster_status,
    ),
    RouteEntry::with_aliases(
        "ops.cluster.drain.status",
        RouteMethod::Get,
        "/cluster/drain/status",
        ops_aliases!(RouteMethod::Get, "/v1/ops/cluster/drain/status"),
        ops_cluster_drain_status,
    ),
    RouteEntry::with_aliases(
        "ops.cluster.voters",
        RouteMethod::Get,
        "/cluster/voters",
        ops_aliases!(RouteMethod::Get, "/v1/ops/cluster/voters"),
        ops_cluster_voters,
    ),
    RouteEntry::with_aliases(
        "ops.cluster.placement.advice",
        RouteMethod::Get,
        "/cluster/placement/advice",
        ops_aliases!(RouteMethod::Get, "/v1/ops/cluster/placement/advice"),
        ops_cluster_placement_advice,
    ),
    RouteEntry::with_aliases(
        "ops.cluster.placement.policy.get",
        RouteMethod::Get,
        "/cluster/placement/policy",
        ops_aliases!(RouteMethod::Get, "/v1/ops/cluster/placement/policy"),
        ops_cluster_placement_policy_get,
    ),
    RouteEntry::with_aliases(
        "ops.cluster.placement.reconciler",
        RouteMethod::Get,
        "/cluster/placement/reconciler",
        ops_aliases!(RouteMethod::Get, "/v1/ops/cluster/placement/reconciler"),
        ops_cluster_placement_reconciler,
    ),
    RouteEntry::with_aliases(
        "ops.cluster.backup.inspect",
        RouteMethod::Get,
        "/cluster/backup/inspect",
        ops_aliases!(RouteMethod::Get, "/v1/ops/cluster/backup/inspect"),
        ops_cluster_backup_inspect,
    ),
    RouteEntry::with_aliases(
        "ops.cluster.gossip",
        RouteMethod::Get,
        "/cluster/gossip",
        ops_aliases!(RouteMethod::Get, "/v1/ops/cluster/gossip"),
        ops_cluster_gossip,
    ),
    RouteEntry::with_aliases(
        "ops.cluster.schema_changes.list",
        RouteMethod::Get,
        "/cluster/schema-changes",
        ops_aliases!(RouteMethod::Get, "/v1/ops/cluster/schema-changes"),
        ops_cluster_schema_changes_list,
    ),
    RouteEntry::with_aliases(
        "ops.deployment.profiles",
        RouteMethod::Get,
        "/deployment/profiles",
        ops_aliases!(RouteMethod::Get, "/v1/ops/deployment/profiles"),
        ops_deployment_profiles,
    ),
    RouteEntry::new(
        "ops.grpc.discovery",
        RouteMethod::Get,
        "/grpc",
        ops_grpc_discovery,
    ),
    RouteEntry::with_aliases(
        "ops.cdc.changes",
        RouteMethod::Get,
        "/changes",
        ops_aliases!(RouteMethod::Get, "/v1/ops/cdc/changes"),
        ops_cdc_changes,
    ),
];

const OPS_PUBLIC_PROBE_ROUTES: &[RouteEntry] = &[
    RouteEntry::new(
        "ops.health.aggregate",
        RouteMethod::Get,
        "/health",
        ops_health_aggregate,
    ),
    RouteEntry::new(
        "ops.ready.aggregate",
        RouteMethod::Get,
        "/ready",
        ops_ready_aggregate,
    ),
    RouteEntry::new(
        "ops.ready.query",
        RouteMethod::Get,
        "/ready/query",
        ops_ready_query,
    ),
    RouteEntry::new(
        "ops.ready.write",
        RouteMethod::Get,
        "/ready/write",
        ops_ready_write,
    ),
    RouteEntry::new(
        "ops.ready.repair",
        RouteMethod::Get,
        "/ready/repair",
        ops_ready_repair,
    ),
    RouteEntry::new(
        "ops.ready.serverless",
        RouteMethod::Get,
        "/ready/serverless",
        ops_ready_serverless,
    ),
    RouteEntry::new(
        "ops.ready.serverless.query",
        RouteMethod::Get,
        "/ready/serverless/query",
        ops_ready_serverless_query,
    ),
    RouteEntry::new(
        "ops.ready.serverless.write",
        RouteMethod::Get,
        "/ready/serverless/write",
        ops_ready_serverless_write,
    ),
    RouteEntry::new(
        "ops.ready.serverless.repair",
        RouteMethod::Get,
        "/ready/serverless/repair",
        ops_ready_serverless_repair,
    ),
];

const OPS_PUBLIC_ROUTES: &[RouteEntry] = &[RouteEntry::with_aliases(
    "ops.capabilities",
    RouteMethod::Get,
    "/capabilities",
    CAPABILITIES_ALIASES,
    ops_capabilities,
)];

const OPS_EC_FIELD_ROUTES: &[RouteEntry] = &[
    RouteEntry::with_aliases(
        "ops.ec.add",
        RouteMethod::Post,
        "/ec/:collection/:field/add",
        ops_aliases!(RouteMethod::Post, "/v1/ops/ec/:collection/:field/add"),
        ops_ec_add,
    ),
    RouteEntry::with_aliases(
        "ops.ec.sub",
        RouteMethod::Post,
        "/ec/:collection/:field/sub",
        ops_aliases!(RouteMethod::Post, "/v1/ops/ec/:collection/:field/sub"),
        ops_ec_add,
    ),
    RouteEntry::with_aliases(
        "ops.ec.set",
        RouteMethod::Post,
        "/ec/:collection/:field/set",
        ops_aliases!(RouteMethod::Post, "/v1/ops/ec/:collection/:field/set"),
        ops_ec_add,
    ),
    RouteEntry::with_aliases(
        "ops.ec.consolidate",
        RouteMethod::Post,
        "/ec/:collection/:field/consolidate",
        ops_aliases!(
            RouteMethod::Post,
            "/v1/ops/ec/:collection/:field/consolidate"
        ),
        ops_ec_consolidate,
    ),
    RouteEntry::with_aliases(
        "ops.ec.field_status",
        RouteMethod::Get,
        "/ec/:collection/:field/status",
        ops_aliases!(RouteMethod::Get, "/v1/ops/ec/:collection/:field/status"),
        ops_ec_field_status,
    ),
];

const CLUSTER_TOPOLOGY_ALIASES: &[RouteAlias] = &[RouteAlias::canonical(
    RouteMethod::Get,
    "/v1/cluster/topology",
    "canonical v1 cluster path",
)];

pub(crate) fn register(registry: &mut RouteRegistry) {
    registry.routes(
        RouteGroupDefaults {
            family: "topology",
            audience: RouteAudience::Client,
            auth: RouteAuth::UserRequired,
            surfaces: PUBLIC_SURFACES,
            stability: RouteStability::Stable,
            middlewares: STANDARD_MIDDLEWARE,
        },
        &[
            RouteEntry::new(
                "client.topology",
                RouteMethod::Get,
                "/v1/topology",
                client_topology,
            ),
            RouteEntry::with_aliases(
                "client.cluster.topology",
                RouteMethod::Get,
                "/cluster/topology",
                CLUSTER_TOPOLOGY_ALIASES,
                client_cluster_topology,
            ),
        ],
    );
    registry.routes(ADMIN_MUTATION, ADMIN_MUTATION_ROUTES);
    registry.routes(
        RouteGroupDefaults {
            auth: RouteAuth::PlatformAdmin,
            middlewares: OPS_ADMIN_MIDDLEWARE,
            ..ADMIN_POLICY
        },
        ADMIN_POLICY_AUDIT_ROUTES,
    );
    registry.routes(ADMIN_POLICY, ADMIN_POLICY_ROUTES);
    registry.routes(OPS_READ, OPS_READ_ROUTES);
    registry.routes(OPS_PUBLIC_PROBE, OPS_PUBLIC_PROBE_ROUTES);
    registry.routes(OPS_PUBLIC, OPS_PUBLIC_ROUTES);
    registry.routes(OPS_EC_FIELD, OPS_EC_FIELD_ROUTES);
}

fn admin_shutdown(server: &RedDBServer, _req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(server.handle_admin_shutdown())
}

fn client_topology(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    let protocol = req
        .query
        .get("transport")
        .map(String::as_str)
        .unwrap_or("http");
    if !reddb_wire::routing::ROUTING_PROTOCOLS.contains(&protocol) {
        return Some(json_error(400, "unsupported topology transport"));
    }
    let auth = match crate::server::handlers_auth::resolve_auth_caller(server, req.headers) {
        Some(caller) => {
            crate::auth::middleware::AuthResult::password_principal(caller.id, caller.role)
        }
        None => crate::auth::middleware::AuthResult::Anonymous,
    };
    let topology = server.runtime.client_topology(protocol, &auth);
    let value = reddb_wire::routing::topology_json(&topology);
    Some(json_response(
        200,
        crate::json::from_str(&value.to_string())
            .expect("invariant: topology JSON is valid server JSON"),
    ))
}

fn client_cluster_topology(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    let collection = req
        .query
        .get("collection")
        .map(String::as_str)
        .unwrap_or("");
    if let Some(coord) = server.runtime.cluster_coordinator() {
        return Some(json_response(200, coord.topology_json(collection)));
    }
    let mut root = crate::json::Map::new();
    root.insert(
        "cluster_id".into(),
        crate::json::Value::String("standalone".to_string()),
    );
    root.insert(
        "node_id".into(),
        crate::json::Value::String(server.runtime.node_id()),
    );
    root.insert(
        "slot_count".into(),
        crate::json::Value::Integer(i64::from(crate::cluster::PRODUCTION_HASH_SLOT_COUNT)),
    );
    root.insert("supervisor_term".into(), crate::json::Value::Integer(1));
    root.insert("catalog_version".into(), crate::json::Value::Integer(0));
    root.insert("peers".into(), crate::json::Value::Array(Vec::new()));
    root.insert("ranges".into(), crate::json::Value::Array(Vec::new()));
    Some(json_response(200, crate::json::Value::Object(root)))
}

fn admin_drain(server: &RedDBServer, _req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(server.handle_admin_drain())
}

fn admin_cluster_join(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    let Some(coord) = server.runtime.cluster_coordinator() else {
        return Some(json_error(
            400,
            "sharded cluster coordinator is not active on this node",
        ));
    };
    let body: serde_json::Value = match serde_json::from_slice(req.body) {
        Ok(v) => v,
        Err(err) => return Some(json_error(400, format!("invalid JSON body: {err}"))),
    };
    let node_id = body
        .get("node_id")
        .and_then(serde_json::Value::as_str)
        .unwrap_or("")
        .trim();
    let grpc_addr = body
        .get("grpc_addr")
        .and_then(serde_json::Value::as_str)
        .unwrap_or("")
        .trim();
    let http_addr = body
        .get("http_addr")
        .and_then(serde_json::Value::as_str)
        .unwrap_or("")
        .trim();
    let redwire_addr = body
        .get("redwire_addr")
        .and_then(serde_json::Value::as_str)
        .unwrap_or("")
        .trim();
    let is_witness = body
        .get("is_witness")
        .and_then(serde_json::Value::as_bool)
        .unwrap_or(false);
    let auto_rebalance = body
        .get("auto_rebalance")
        .and_then(serde_json::Value::as_bool)
        .unwrap_or(!is_witness);
    if node_id.is_empty() || grpc_addr.is_empty() {
        return Some(json_error(
            400,
            "cluster join requires non-empty `node_id` and `grpc_addr`",
        ));
    }
    let failure_domains = match body.get("failure_domains") {
        None | Some(serde_json::Value::Null) => std::collections::BTreeMap::new(),
        Some(serde_json::Value::Object(map)) => {
            let mut raw = std::collections::BTreeMap::new();
            for (key, value) in map {
                let Some(val_str) = value.as_str() else {
                    return Some(json_error(
                        400,
                        format!("failure_domains[{key:?}] must be a string"),
                    ));
                };
                raw.insert(key.clone(), val_str.to_string());
            }
            match crate::cluster::failure_domain::FailureDomainMap::from_map(raw) {
                Ok(valid) => valid.into_map(),
                Err(err) => {
                    return Some(json_error(400, format!("invalid failure_domains: {err}")));
                }
            }
        }
        Some(_) => {
            return Some(json_error(
                400,
                "cluster join `failure_domains` must be a JSON object of string labels",
            ));
        }
    };
    let peer = if is_witness {
        crate::cluster::ClusterPeerInfo::witness(node_id, grpc_addr)
            .with_failure_domains(failure_domains)
    } else {
        crate::cluster::ClusterPeerInfo::data(node_id, grpc_addr, http_addr, redwire_addr)
            .with_failure_domains(failure_domains)
    };
    match coord.join_member_for_http(peer, auto_rebalance) {
        Ok(status) => {
            let mut topology = coord.topology_json("");
            topology["join_status"] = crate::json::Value::String("committed".into());
            topology["rebalance_status"] = crate::json::Value::String(status.into());
            Some(json_response(200, topology))
        }
        Err(err) => Some(json_error(500, err.to_string())),
    }
}

fn admin_cluster_drain(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    let Some(coord) = server.runtime.cluster_coordinator() else {
        return Some(json_error(
            400,
            "sharded cluster coordinator is not active on this node",
        ));
    };
    let body: serde_json::Value = match serde_json::from_slice(req.body) {
        Ok(v) => v,
        Err(err) => return Some(json_error(400, format!("invalid JSON body: {err}"))),
    };
    let node_id = body
        .get("node_id")
        .and_then(serde_json::Value::as_str)
        .unwrap_or("")
        .trim();
    if node_id.is_empty() {
        return Some(json_error(
            400,
            "cluster drain requires a non-empty `node_id`",
        ));
    }
    let remove_on_complete = body
        .get("remove_on_complete")
        .and_then(serde_json::Value::as_bool)
        .unwrap_or(false);
    match coord.drain_member_blocking(node_id) {
        Ok(report) => {
            let mut removed = false;
            if remove_on_complete && report.status.removable {
                match coord.remove_drained_member_blocking(node_id) {
                    Ok(()) => removed = true,
                    Err(
                        crate::api::RedDBError::InvalidOperation(msg)
                        | crate::api::RedDBError::InvalidConfig(msg),
                    ) => return Some(json_error(409, msg)),
                    Err(err) => return Some(json_error(500, err.to_string())),
                }
            }
            let payload = serde_json::json!({
                "ok": true,
                "node_id": report.node_id,
                "handoffs_completed": report.handoffs_completed,
                "evacuations_completed": report.evacuations_completed,
                "removed": removed,
                "status": crate::cluster::live_coordinator::drain_status_json(&report.status),
            });
            Some(json_response(
                200,
                crate::json::from_str(&payload.to_string()).unwrap_or(crate::json::Value::Null),
            ))
        }
        Err(
            crate::api::RedDBError::InvalidOperation(msg)
            | crate::api::RedDBError::InvalidConfig(msg),
        ) => Some(json_error(409, msg)),
        Err(err) => Some(json_error(500, err.to_string())),
    }
}

fn admin_cluster_remove(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    let Some(coord) = server.runtime.cluster_coordinator() else {
        return Some(json_error(
            400,
            "sharded cluster coordinator is not active on this node",
        ));
    };
    let body: serde_json::Value = match serde_json::from_slice(req.body) {
        Ok(v) => v,
        Err(err) => return Some(json_error(400, format!("invalid JSON body: {err}"))),
    };
    let node_id = body
        .get("node_id")
        .and_then(serde_json::Value::as_str)
        .unwrap_or("")
        .trim();
    if node_id.is_empty() {
        return Some(json_error(
            400,
            "cluster remove requires a non-empty `node_id`",
        ));
    }
    let force = body
        .get("force")
        .and_then(serde_json::Value::as_bool)
        .unwrap_or(false);
    let reason = body
        .get("reason")
        .and_then(serde_json::Value::as_str)
        .unwrap_or("");
    if force {
        if reason.trim().is_empty() {
            return Some(json_error(
                400,
                "forced cluster removal requires a non-empty `reason`",
            ));
        }
        let operator = crate::server::handlers_auth::resolve_auth_caller(server, req.headers)
            .map(|caller| caller.id.to_string())
            .unwrap_or_else(|| "admin".to_string());
        return match coord.force_remove_member_blocking(node_id, &operator, reason) {
            Ok(audit) => {
                let payload = serde_json::json!({
                    "ok": true,
                    "forced": true,
                    "audit": crate::cluster::live_coordinator::force_remove_audit_json(&audit),
                });
                Some(json_response(
                    200,
                    crate::json::from_str(&payload.to_string()).unwrap_or(crate::json::Value::Null),
                ))
            }
            Err(
                crate::api::RedDBError::InvalidOperation(msg)
                | crate::api::RedDBError::InvalidConfig(msg),
            ) => Some(json_error(409, msg)),
            Err(err) => Some(json_error(500, err.to_string())),
        };
    }
    match coord.remove_drained_member_blocking(node_id) {
        Ok(()) => {
            let payload = serde_json::json!({
                "ok": true,
                "node_id": node_id,
                "removed": true,
            });
            Some(json_response(
                200,
                crate::json::from_str(&payload.to_string()).unwrap_or(crate::json::Value::Null),
            ))
        }
        Err(
            crate::api::RedDBError::InvalidOperation(msg)
            | crate::api::RedDBError::InvalidConfig(msg),
        ) => Some(json_error(409, msg)),
        Err(err) => Some(json_error(500, err.to_string())),
    }
}

fn parse_optional_voter_policy(
    body: &serde_json::Value,
) -> Option<crate::cluster::voter_reconfig::VoterReconfigPolicy> {
    let require_odd = body
        .get("require_odd_voters")
        .and_then(serde_json::Value::as_bool);
    let require_regional = body
        .get("require_single_region_survival")
        .and_then(serde_json::Value::as_bool);
    if require_odd.is_none() && require_regional.is_none() {
        return None;
    }
    Some(crate::cluster::voter_reconfig::VoterReconfigPolicy {
        require_odd_voters: require_odd.unwrap_or(false),
        require_single_region_survival: require_regional.unwrap_or(false),
    })
}

fn voter_mutation_response(
    coord: &crate::cluster::LiveClusterCoordinator,
    result: crate::api::RedDBResult<crate::cluster::live_coordinator::VoterStatusReport>,
) -> HttpResponse {
    match result {
        Ok(report) => {
            let mut payload = coord.voter_status_json();
            if let Some(obj) = payload.as_object_mut() {
                obj.insert("ok".to_string(), serde_json::Value::Bool(true));
                obj.insert(
                    "warnings".to_string(),
                    serde_json::Value::Array(
                        report
                            .warnings
                            .iter()
                            .map(|w| serde_json::Value::String(w.to_string()))
                            .collect(),
                    ),
                );
            }
            json_response(
                200,
                crate::json::from_str(&payload.to_string()).unwrap_or(crate::json::Value::Null),
            )
        }
        Err(
            crate::api::RedDBError::InvalidOperation(msg)
            | crate::api::RedDBError::InvalidConfig(msg),
        ) => json_error(409, msg),
        Err(err) => json_error(500, err.to_string()),
    }
}

fn admin_cluster_voters_add(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    let Some(coord) = server.runtime.cluster_coordinator() else {
        return Some(json_error(
            400,
            "sharded cluster coordinator is not active on this node",
        ));
    };
    let body: serde_json::Value = match serde_json::from_slice(req.body) {
        Ok(v) => v,
        Err(err) => return Some(json_error(400, format!("invalid JSON body: {err}"))),
    };
    let node_id = body
        .get("node_id")
        .and_then(serde_json::Value::as_str)
        .unwrap_or("")
        .trim();
    if node_id.is_empty() {
        return Some(json_error(
            400,
            "cluster voters add requires a non-empty `node_id`",
        ));
    }
    let result = match parse_optional_voter_policy(&body) {
        Some(policy) => coord.add_voter_with_policy_blocking(node_id, policy),
        None => coord.add_voter_blocking(node_id),
    };
    Some(voter_mutation_response(&coord, result))
}

fn admin_cluster_voters_remove(
    server: &RedDBServer,
    req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    let Some(coord) = server.runtime.cluster_coordinator() else {
        return Some(json_error(
            400,
            "sharded cluster coordinator is not active on this node",
        ));
    };
    let body: serde_json::Value = match serde_json::from_slice(req.body) {
        Ok(v) => v,
        Err(err) => return Some(json_error(400, format!("invalid JSON body: {err}"))),
    };
    let node_id = body
        .get("node_id")
        .and_then(serde_json::Value::as_str)
        .unwrap_or("")
        .trim();
    if node_id.is_empty() {
        return Some(json_error(
            400,
            "cluster voters remove requires a non-empty `node_id`",
        ));
    }
    let result = match parse_optional_voter_policy(&body) {
        Some(policy) => coord.remove_voter_with_policy_blocking(node_id, policy),
        None => coord.remove_voter_blocking(node_id),
    };
    Some(voter_mutation_response(&coord, result))
}

fn admin_cluster_voters_replace(
    server: &RedDBServer,
    req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    let Some(coord) = server.runtime.cluster_coordinator() else {
        return Some(json_error(
            400,
            "sharded cluster coordinator is not active on this node",
        ));
    };
    let body: serde_json::Value = match serde_json::from_slice(req.body) {
        Ok(v) => v,
        Err(err) => return Some(json_error(400, format!("invalid JSON body: {err}"))),
    };
    let Some(raw_voters) = body
        .get("new_voter_ids")
        .or_else(|| body.get("voters"))
        .and_then(serde_json::Value::as_array)
    else {
        return Some(json_error(
            400,
            "cluster voters replace requires a `new_voter_ids` JSON array of node IDs",
        ));
    };
    let mut new_voter_ids = std::collections::BTreeSet::new();
    for item in raw_voters {
        let Some(id) = item.as_str().map(str::trim).filter(|s| !s.is_empty()) else {
            return Some(json_error(
                400,
                "cluster voters replace `new_voter_ids` entries must be non-empty strings",
            ));
        };
        new_voter_ids.insert(id.to_owned());
    }
    if new_voter_ids.is_empty() {
        return Some(json_error(
            400,
            "cluster voters replace requires at least one voter ID",
        ));
    }
    let result = match parse_optional_voter_policy(&body) {
        Some(policy) => coord.replace_voters_joint_with_policy_blocking(new_voter_ids, policy),
        None => coord.replace_voters_joint_blocking(new_voter_ids),
    };
    Some(voter_mutation_response(&coord, result))
}

fn admin_cluster_split(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    let Some(coord) = server.runtime.cluster_coordinator() else {
        return Some(json_error(
            400,
            "sharded cluster coordinator is not active on this node",
        ));
    };
    let body: serde_json::Value = match serde_json::from_slice(req.body) {
        Ok(v) => v,
        Err(err) => return Some(json_error(400, format!("invalid JSON body: {err}"))),
    };
    let collection = body
        .get("collection")
        .and_then(serde_json::Value::as_str)
        .unwrap_or("")
        .trim();
    let range_id = body
        .get("range_id")
        .and_then(serde_json::Value::as_u64)
        .unwrap_or(0);
    let target_replica_id = body
        .get("target_replica_id")
        .and_then(serde_json::Value::as_str);
    if collection.is_empty() || range_id == 0 {
        return Some(json_error(
            400,
            "cluster split requires `collection` and `range_id` > 0",
        ));
    }
    match coord.split_range_online_blocking(collection, range_id, target_replica_id) {
        Ok((retained, moved)) => {
            let payload = serde_json::json!({
                "ok": true,
                "retained": retained,
                "moved": moved,
            });
            Some(json_response(
                200,
                crate::json::from_str(&payload.to_string()).unwrap_or(crate::json::Value::Null),
            ))
        }
        Err(err) => Some(json_error(400, err.to_string())),
    }
}

fn admin_cluster_rebalance(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    let Some(coord) = server.runtime.cluster_coordinator() else {
        return Some(json_error(
            400,
            "sharded cluster coordinator is not active on this node",
        ));
    };
    let body: serde_json::Value = if req.body.is_empty() {
        serde_json::json!({})
    } else {
        match serde_json::from_slice(req.body) {
            Ok(v) => v,
            Err(err) => return Some(json_error(400, format!("invalid JSON body: {err}"))),
        }
    };
    let collection = body.get("collection").and_then(serde_json::Value::as_str);
    let range_id = body.get("range_id").and_then(serde_json::Value::as_u64);
    let new_owner_id = body.get("new_owner_id").and_then(serde_json::Value::as_str);
    if let (Some(coll), Some(rid), Some(owner)) = (collection, range_id, new_owner_id) {
        return match coord.rebalance_range_online_blocking(coll, rid, owner) {
            Ok(moved) => {
                let payload = serde_json::json!({
                    "ok": true,
                    "moved_ranges": [moved],
                });
                Some(json_response(
                    200,
                    crate::json::from_str(&payload.to_string()).unwrap_or(crate::json::Value::Null),
                ))
            }
            Err(err) => Some(json_error(400, err.to_string())),
        };
    }
    match coord.rebalance_cluster_online_blocking(collection) {
        Ok(moved_ranges) => {
            let payload = serde_json::json!({
                "ok": true,
                "moved_count": moved_ranges.len(),
                "moved_ranges": moved_ranges,
            });
            Some(json_response(
                200,
                crate::json::from_str(&payload.to_string()).unwrap_or(crate::json::Value::Null),
            ))
        }
        Err(err) => Some(json_error(500, err.to_string())),
    }
}

fn admin_cluster_range_backup(
    server: &RedDBServer,
    req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    let Some(coord) = server.runtime.cluster_coordinator() else {
        return Some(json_error(
            400,
            "sharded cluster coordinator is not active on this node",
        ));
    };
    let body: serde_json::Value = match serde_json::from_slice(req.body) {
        Ok(v) => v,
        Err(err) => return Some(json_error(400, format!("invalid JSON body: {err}"))),
    };
    let collection = body
        .get("collection")
        .and_then(serde_json::Value::as_str)
        .unwrap_or("")
        .trim();
    let range_id = body
        .get("range_id")
        .and_then(serde_json::Value::as_u64)
        .unwrap_or(0);
    if collection.is_empty() || range_id == 0 {
        return Some(json_error(
            400,
            "cluster range backup requires `collection` and `range_id` > 0",
        ));
    }
    let archive_id = body
        .get("archive_id")
        .and_then(serde_json::Value::as_str)
        .map(str::to_string);
    let path_opt = body.get("path").and_then(serde_json::Value::as_str);
    let mode = body
        .get("mode")
        .and_then(serde_json::Value::as_str)
        .unwrap_or(if path_opt.is_some() {
            "file"
        } else {
            "erasure"
        });
    if mode.eq_ignore_ascii_case("file") {
        let Some(path) = path_opt.filter(|p| !p.trim().is_empty()) else {
            return Some(json_error(
                400,
                "cluster range file backup requires a non-empty `path`",
            ));
        };
        return match coord.backup_range_to_file_blocking(
            collection,
            range_id,
            std::path::Path::new(path),
            archive_id,
        ) {
            Ok(outcome) => {
                let payload = serde_json::json!({
                    "ok": true,
                    "mode": "file",
                    "backup": outcome,
                });
                Some(json_response(
                    200,
                    crate::json::from_str(&payload.to_string()).unwrap_or(crate::json::Value::Null),
                ))
            }
            Err(err) => Some(json_error(400, err.to_string())),
        };
    }
    let data_shards = body
        .get("data_shards")
        .and_then(serde_json::Value::as_u64)
        .unwrap_or(2)
        .min(254) as u8;
    let parity_shards = body
        .get("parity_shards")
        .and_then(serde_json::Value::as_u64)
        .unwrap_or(1)
        .min(254) as u8;
    match coord.seal_range_to_erasure_archive_blocking(
        collection,
        range_id,
        data_shards,
        parity_shards,
        archive_id,
    ) {
        Ok(manifest) => {
            let rf3_equivalent_bytes = manifest.compressed_bytes_len.saturating_mul(3);
            let amplification = if manifest.compressed_bytes_len > 0 {
                manifest.total_erasure_bytes as f64 / manifest.compressed_bytes_len as f64
            } else {
                0.0
            };
            let payload = serde_json::json!({
                "ok": true,
                "mode": "erasure",
                "manifest": manifest,
                "rf3_equivalent_bytes": rf3_equivalent_bytes,
                "storage_amplification_ratio": amplification,
            });
            Some(json_response(
                200,
                crate::json::from_str(&payload.to_string()).unwrap_or(crate::json::Value::Null),
            ))
        }
        Err(err) => Some(json_error(400, err.to_string())),
    }
}

fn admin_cluster_range_restore(
    server: &RedDBServer,
    req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    let Some(coord) = server.runtime.cluster_coordinator() else {
        return Some(json_error(
            400,
            "sharded cluster coordinator is not active on this node",
        ));
    };
    let body: serde_json::Value = match serde_json::from_slice(req.body) {
        Ok(v) => v,
        Err(err) => return Some(json_error(400, format!("invalid JSON body: {err}"))),
    };
    let target_node_id = body
        .get("target_node_id")
        .and_then(serde_json::Value::as_str);
    let repair_all_replicas = body
        .get("repair_all_replicas")
        .and_then(serde_json::Value::as_bool)
        .unwrap_or(true);
    let promote_target_as_owner = body
        .get("promote_target_as_owner")
        .and_then(serde_json::Value::as_bool)
        .unwrap_or(false);
    let force_with_rpo_evidence = body
        .get("force_with_rpo_evidence")
        .and_then(serde_json::Value::as_bool)
        .unwrap_or(false);
    let reason = body.get("reason").and_then(serde_json::Value::as_str);
    let outcome = if let Some(path) = body
        .get("path")
        .and_then(serde_json::Value::as_str)
        .filter(|s| !s.trim().is_empty())
    {
        coord.restore_range_from_file_blocking(
            std::path::Path::new(path),
            target_node_id,
            repair_all_replicas,
            promote_target_as_owner,
            force_with_rpo_evidence,
            reason,
        )
    } else if let Some(archive_id) = body
        .get("archive_id")
        .and_then(serde_json::Value::as_str)
        .filter(|s| !s.trim().is_empty())
    {
        coord.restore_range_from_erasure_archive_blocking(
            archive_id,
            target_node_id,
            repair_all_replicas,
            promote_target_as_owner,
            force_with_rpo_evidence,
            reason,
        )
    } else {
        return Some(json_error(
            400,
            "cluster range restore requires either `archive_id` (erasure archive) or `path` (physical range backup file)",
        ));
    };
    match outcome {
        Ok(restored) => {
            let payload = serde_json::json!({
                "ok": true,
                "restore": restored,
            });
            Some(json_response(
                200,
                crate::json::from_str(&payload.to_string()).unwrap_or(crate::json::Value::Null),
            ))
        }
        Err(err) => Some(json_error(400, err.to_string())),
    }
}

#[derive(serde::Deserialize)]
struct ClusterBackupHttpRequest {
    backup_dir: String,
    #[serde(default)]
    backup_id: Option<String>,
}

fn admin_cluster_backup(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    let parsed: ClusterBackupHttpRequest = match serde_json::from_slice(req.body) {
        Ok(body) => body,
        Err(err) => {
            return Some(json_error_code(
                400,
                "invalid_cluster_backup_request",
                format!("invalid JSON body: {err}"),
            ));
        }
    };
    if let Err(err) = crate::cluster::cluster_backup::validate_backup_dir_path(
        std::path::Path::new(&parsed.backup_dir),
    ) {
        return Some(json_error_code(
            400,
            "invalid_cluster_backup_path",
            err.to_string(),
        ));
    }
    let Some(coord) = server.runtime.cluster_coordinator() else {
        return Some(json_error_code(
            503,
            "cluster_unavailable",
            "sharded cluster coordinator is not active on this node",
        ));
    };
    Some(
        match coord.backup_cluster_to_dir_blocking(
            std::path::Path::new(&parsed.backup_dir),
            parsed.backup_id,
        ) {
            Ok(outcome) => {
                let payload = serde_json::json!({
                    "ok": true,
                    "backup": outcome,
                });
                serde_json_http_response(
                    200,
                    &payload,
                    "cluster_backup_serialization_failed",
                    "cluster backup outcome JSON",
                )
            }
            Err(crate::api::RedDBError::InvalidOperation(msg)) => {
                json_error_code(400, "cluster_backup_failed", msg)
            }
            Err(err) => json_error_code(500, "cluster_backup_failed", err.to_string()),
        },
    )
}

fn admin_cluster_restore(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    let parsed: crate::cluster::cluster_backup::ClusterRestoreRequest =
        match serde_json::from_slice(req.body) {
            Ok(body) => body,
            Err(err) => {
                return Some(json_error_code(
                    400,
                    "invalid_cluster_restore_request",
                    format!("invalid JSON body: {err}"),
                ));
            }
        };
    if let Err(err) = crate::cluster::cluster_backup::validate_backup_dir_path(
        std::path::Path::new(&parsed.backup_dir),
    ) {
        return Some(json_error_code(
            400,
            "invalid_cluster_backup_path",
            err.to_string(),
        ));
    }
    let options = match parsed.into_options() {
        Ok(opts) => opts,
        Err(err) => {
            return Some(json_error_code(
                400,
                "invalid_cluster_restore_request",
                err.to_string(),
            ));
        }
    };
    let Some(coord) = server.runtime.cluster_coordinator() else {
        return Some(json_error_code(
            503,
            "cluster_unavailable",
            "sharded cluster coordinator is not active on this node",
        ));
    };
    Some(
        match coord
            .restore_cluster_from_dir_blocking(std::path::Path::new(&parsed.backup_dir), options)
        {
            Ok(outcome) => {
                let payload = serde_json::json!({
                    "ok": true,
                    "restore": outcome,
                });
                serde_json_http_response(
                    200,
                    &payload,
                    "cluster_restore_serialization_failed",
                    "cluster restore outcome JSON",
                )
            }
            Err(crate::api::RedDBError::InvalidOperation(msg)) => {
                json_error_code(400, "cluster_restore_failed", msg)
            }
            Err(err) => json_error_code(500, "cluster_restore_failed", err.to_string()),
        },
    )
}

#[derive(serde::Deserialize)]
struct StrictRecoveryHttpBody {
    collection: String,
    range_id: u64,
    #[serde(default)]
    allow_data_loss_override: bool,
    #[serde(default)]
    target_node_id: Option<String>,
    #[serde(default)]
    reason: String,
}

fn strict_recovery_json_response(
    status: u16,
    response: &crate::cluster::live_coordinator::strict_recovery::StrictRecoveryResponse,
) -> HttpResponse {
    match serde_json::to_vec(response) {
        Ok(body) => HttpResponse {
            status,
            body: body.into(),
            content_type: "application/json",
            extra_headers: Vec::new(),
        },
        Err(err) => json_error_code(
            500,
            "strict_recovery_failed",
            format!("failed to serialize strict recovery response: {err}"),
        ),
    }
}

fn admin_cluster_recovery_strict(
    server: &RedDBServer,
    req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    use crate::cluster::live_coordinator::strict_recovery::{
        StrictRecoveryError, StrictRecoveryRequest,
    };
    let parsed: StrictRecoveryHttpBody = match serde_json::from_slice(req.body) {
        Ok(body) => body,
        Err(err) => {
            return Some(json_error_code(
                400,
                "invalid_strict_recovery_request",
                format!("invalid JSON body: {err}"),
            ));
        }
    };
    let collection = parsed.collection.trim().to_owned();
    if collection.is_empty() || parsed.range_id == 0 {
        return Some(json_error_code(
            400,
            "invalid_strict_recovery_request",
            "strict recovery requires a non-empty `collection` and `range_id` > 0",
        ));
    }
    let target_node_id = parsed
        .target_node_id
        .map(|node_id| node_id.trim().to_owned())
        .filter(|node_id| !node_id.is_empty());
    let reason = parsed.reason.trim().to_owned();
    let Some(coord) = server.runtime.cluster_coordinator() else {
        return Some(json_error_code(
            503,
            "cluster_unavailable",
            "sharded cluster coordinator is not active on this node",
        ));
    };
    let recovery_request = StrictRecoveryRequest {
        collection,
        range_id: parsed.range_id,
        allow_data_loss_override: parsed.allow_data_loss_override,
        target_node_id,
        reason,
    };
    Some(
        match coord.execute_manual_strict_recovery(recovery_request) {
            Ok(response) => strict_recovery_json_response(200, &response),
            Err(StrictRecoveryError::InvalidInput(msg)) => {
                json_error_code(400, "invalid_strict_recovery_request", msg)
            }
            Err(StrictRecoveryError::NotFound(msg)) => json_error_code(404, "range_not_found", msg),
            Err(StrictRecoveryError::RequiresOverride(response)) => {
                strict_recovery_json_response(409, &response)
            }
            Err(StrictRecoveryError::Unavailable(msg)) => {
                json_error_code(503, "cluster_unavailable", msg)
            }
            Err(StrictRecoveryError::Internal(msg)) => {
                json_error_code(500, "strict_recovery_failed", msg)
            }
        },
    )
}

fn serde_json_http_response<T: serde::Serialize>(
    status: u16,
    payload: &T,
    err_code: &'static str,
    context: &str,
) -> HttpResponse {
    match serde_json::to_vec(payload) {
        Ok(bytes) => HttpResponse {
            status,
            body: bytes.into(),
            content_type: "application/json",
            extra_headers: Vec::new(),
        },
        Err(err) => json_error_code(
            500,
            err_code,
            format!("failed to serialize {context}: {err}"),
        ),
    }
}

fn admin_cluster_placement_policy_put(
    server: &RedDBServer,
    req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    let parsed: crate::cluster::placement_apply::PutPlacementPolicyRequest =
        match serde_json::from_slice(req.body) {
            Ok(body) => body,
            Err(err) => {
                return Some(json_error_code(
                    400,
                    "invalid_placement_policy_request",
                    format!("invalid JSON body: {err}"),
                ));
            }
        };
    let Some(coord) = server.runtime.cluster_coordinator() else {
        return Some(json_error_code(
            503,
            "cluster_unavailable",
            "sharded cluster coordinator is not active on this node",
        ));
    };
    Some(match coord.put_placement_policy_json(parsed) {
        Ok(payload) => serde_json_http_response(
            200,
            &payload,
            "placement_policy_serialization_failed",
            "placement policy response JSON",
        ),
        Err(err) => json_error_code(400, "invalid_placement_policy", err.to_string()),
    })
}

fn admin_cluster_placement_advice_apply(
    server: &RedDBServer,
    req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    let parsed: crate::cluster::placement_apply::PlacementApplyRequest = if req.body.is_empty() {
        crate::cluster::placement_apply::PlacementApplyRequest::default()
    } else {
        match serde_json::from_slice(req.body) {
            Ok(body) => body,
            Err(err) => {
                return Some(json_error_code(
                    400,
                    "invalid_placement_apply_request",
                    format!("invalid JSON body: {err}"),
                ));
            }
        }
    };
    let Some(coord) = server.runtime.cluster_coordinator() else {
        return Some(json_error_code(
            503,
            "cluster_unavailable",
            "sharded cluster coordinator is not active on this node",
        ));
    };
    Some(match coord.apply_placement_advice_guarded(parsed) {
        Ok(report) => serde_json_http_response(
            200,
            &report,
            "placement_apply_serialization_failed",
            "placement apply report JSON",
        ),
        Err(crate::cluster::placement_apply::PlacementApplyError::CatalogVersionConflict {
            expected,
            actual,
        }) => {
            let payload = serde_json::json!({
                "ok": false,
                "code": "catalog_version_conflict",
                "error": format!(
                    "expected_catalog_version mismatch: expected {expected}, actual {actual}"
                ),
                "expected_catalog_version": expected,
                "actual_catalog_version": actual,
            });
            serde_json_http_response(
                409,
                &payload,
                "placement_apply_serialization_failed",
                "placement apply conflict JSON",
            )
        }
        Err(crate::cluster::placement_apply::PlacementApplyError::InvalidRequest(msg)) => {
            json_error_code(400, "invalid_placement_apply_request", msg)
        }
    })
}

fn admin_cluster_tiering_policy(
    server: &RedDBServer,
    req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    let Some(coord) = server.runtime.cluster_coordinator() else {
        return Some(json_error(
            400,
            "sharded cluster coordinator is not active on this node",
        ));
    };
    let policy: crate::cluster::WireTieringPolicy = match serde_json::from_slice(req.body) {
        Ok(p) => p,
        Err(err) => {
            return Some(json_error(
                400,
                format!("invalid tiering policy JSON: {err}"),
            ))
        }
    };
    match coord.set_tiering_policy_blocking(policy) {
        Ok(saved) => {
            let payload = serde_json::json!({
                "ok": true,
                "policy": saved,
            });
            Some(json_response(
                200,
                crate::json::from_str(&payload.to_string()).unwrap_or(crate::json::Value::Null),
            ))
        }
        Err(err) => Some(json_error(400, err.to_string())),
    }
}

fn admin_restore(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(server.handle_admin_restore(req.body.to_vec()))
}

fn admin_backup(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(server.handle_admin_backup(req.query))
}

fn admin_login_guard(server: &RedDBServer, _req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(server.handle_admin_login_guard())
}

fn admin_login_guard_release(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(server.handle_admin_login_guard_release(req.headers, req.body.to_vec()))
}

fn admin_readonly(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(server.handle_admin_readonly(req.body.to_vec()))
}

fn admin_blob_cache_sweep(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(server.handle_admin_blob_cache_sweep(req.body.to_vec()))
}

fn admin_blob_cache_flush_namespace(
    server: &RedDBServer,
    req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    Some(server.handle_admin_blob_cache_flush_namespace(req.body.to_vec()))
}

fn admin_cache_compare_and_set(
    server: &RedDBServer,
    req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    Some(server.handle_admin_blob_cache_compare_and_set(req.body.to_vec()))
}

fn admin_failover_promote(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(server.handle_admin_failover_promote(req.body.to_vec()))
}

fn admin_replication_confirm_rewind(
    server: &RedDBServer,
    req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    Some(server.handle_admin_replication_confirm_rewind(req.body.to_vec()))
}

fn admin_audit(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(server.handle_admin_audit_query(req.query))
}

fn admin_policies_list(server: &RedDBServer, _req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(server.handle_iam_policy_list())
}

fn admin_policies_put(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    let id = req.matched.params.get("id")?;
    Some(server.warn_unsaved_accounts(server.handle_iam_policy_put(
        req.headers,
        id,
        req.body.to_vec(),
    )))
}

fn admin_policies_get(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    let id = req.matched.params.get("id")?;
    Some(server.handle_iam_policy_get(id))
}

fn admin_policies_delete(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    let id = req.matched.params.get("id")?;
    Some(server.warn_unsaved_accounts(server.handle_iam_policy_delete(req.headers, id)))
}

fn admin_policies_simulate(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(server.handle_iam_simulate(req.headers, req.body.to_vec()))
}

fn admin_policies_lint(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(server.handle_iam_policy_lint(req.body.to_vec()))
}

fn admin_policies_migrate_mode(
    server: &RedDBServer,
    req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    Some(server.handle_iam_policy_migrate_mode(req.headers, req.body.to_vec()))
}

fn admin_policies_actions(server: &RedDBServer, _req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(server.handle_iam_policy_actions())
}

fn admin_users_effective_permissions(
    server: &RedDBServer,
    req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    let user = req.matched.params.get("user")?;
    Some(server.handle_iam_effective_permissions(user, req.query))
}

fn admin_users_groups_add(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    let user = req.matched.params.get("user")?;
    let group = req.matched.params.get("group")?;
    Some(server.warn_unsaved_accounts(server.handle_iam_add_user_group(req.headers, user, group)))
}

fn admin_users_groups_remove(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    let user = req.matched.params.get("user")?;
    let group = req.matched.params.get("group")?;
    Some(
        server.warn_unsaved_accounts(server.handle_iam_remove_user_group(req.headers, user, group)),
    )
}

fn admin_users_policies_attach(
    server: &RedDBServer,
    req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    let user = req.matched.params.get("user")?;
    let policy = req.matched.params.get("policy")?;
    Some(server.warn_unsaved_accounts(server.handle_iam_attach_user(req.headers, user, policy)))
}

fn admin_users_policies_detach(
    server: &RedDBServer,
    req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    let user = req.matched.params.get("user")?;
    let policy = req.matched.params.get("policy")?;
    Some(server.warn_unsaved_accounts(server.handle_iam_detach_user(req.headers, user, policy)))
}

fn admin_groups_policies_attach(
    server: &RedDBServer,
    req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    let group = req.matched.params.get("group")?;
    let policy = req.matched.params.get("policy")?;
    Some(server.warn_unsaved_accounts(server.handle_iam_attach_group(req.headers, group, policy)))
}

fn admin_groups_policies_detach(
    server: &RedDBServer,
    req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    let group = req.matched.params.get("group")?;
    let policy = req.matched.params.get("policy")?;
    Some(server.warn_unsaved_accounts(server.handle_iam_detach_group(req.headers, group, policy)))
}

fn admin_status(server: &RedDBServer, _req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(server.handle_admin_status())
}

fn admin_blob_cache_stats(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(server.handle_admin_blob_cache_stats(req.query))
}

fn ops_ec_status(server: &RedDBServer, _req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(handlers_ec::handle_ec_global_status(&server.runtime))
}

fn ec_collection_deny(
    server: &RedDBServer,
    req: &RouteRequest<'_>,
    collection: &str,
    action: reddb_rql::ast::PolicyAction,
) -> Option<HttpResponse> {
    let action_name = match action {
        reddb_rql::ast::PolicyAction::Select => "select",
        _ => "update",
    };
    if let Some(deny) = server.check_collection_http_policy(req.headers, action_name, collection) {
        return Some(deny);
    }
    if let Err(error) = server
        .runtime
        .check_collection_privilege(action, collection)
    {
        return Some(json_error(403, error.to_string()));
    }
    if crate::server::routes::common::collection_restricts_rows(server, collection) {
        return Some(json_error(
            403,
            "EC access to a tenant-scoped, RLS-protected, or masked collection is denied",
        ));
    }
    None
}

fn ops_ec_add(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    let collection = req.matched.params.get("collection")?;
    let field = req.matched.params.get("field")?;
    if let Some(deny) = ec_collection_deny(
        server,
        req,
        collection,
        reddb_rql::ast::PolicyAction::Update,
    ) {
        return Some(deny);
    }
    let operation = match req.matched.spec.id {
        "ops.ec.add" => "add",
        "ops.ec.sub" => "sub",
        _ => "set",
    };
    Some(handlers_ec::handle_ec_mutate(
        &server.runtime,
        collection,
        field,
        operation,
        req.body.to_vec(),
    ))
}

fn ops_ec_consolidate(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    let collection = req.matched.params.get("collection")?;
    let field = req.matched.params.get("field")?;
    if let Some(deny) = ec_collection_deny(
        server,
        req,
        collection,
        reddb_rql::ast::PolicyAction::Update,
    ) {
        return Some(deny);
    }
    Some(handlers_ec::handle_ec_consolidate(
        &server.runtime,
        collection,
        field,
    ))
}

fn ops_ec_field_status(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    let collection = req.matched.params.get("collection")?;
    let field = req.matched.params.get("field")?;
    if let Some(deny) = ec_collection_deny(
        server,
        req,
        collection,
        reddb_rql::ast::PolicyAction::Select,
    ) {
        return Some(deny);
    }
    Some(handlers_ec::handle_ec_status(
        &server.runtime,
        collection,
        field,
        req.query,
    ))
}

fn ops_backup_status(server: &RedDBServer, _req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(server.handle_backup_status())
}

fn ops_backup_trigger(server: &RedDBServer, _req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(server.handle_backup_trigger())
}

fn ops_recovery_restore_points(
    server: &RedDBServer,
    _req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    Some(server.handle_restore_points())
}

fn ops_replication_status(server: &RedDBServer, _req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(server.handle_replication_status())
}

fn ops_replication_snapshot(server: &RedDBServer, _req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(server.handle_replication_snapshot())
}

fn ops_topology_graph(server: &RedDBServer, _req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(server.handle_topology_graph())
}

fn ops_cluster_status(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(server.handle_cluster_status(req.query.get("members").is_some_and(|s| s == "1")))
}

fn ops_cluster_drain_status(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    let Some(coord) = server.runtime.cluster_coordinator() else {
        return Some(json_error(
            400,
            "sharded cluster coordinator is not active on this node",
        ));
    };
    if let Some(node_id) = req
        .query
        .get("node_id")
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
    {
        let status = coord.member_drain_status(node_id);
        let mut payload = crate::cluster::live_coordinator::drain_status_json(&status);
        if let Some(obj) = payload.as_object_mut() {
            obj.insert("ok".to_string(), serde_json::Value::Bool(true));
        }
        return Some(json_response(
            200,
            crate::json::from_str(&payload.to_string()).unwrap_or(crate::json::Value::Null),
        ));
    }
    let draining: Vec<String> = coord.draining_peer_ids().into_iter().collect();
    let statuses: Vec<serde_json::Value> = draining
        .iter()
        .map(|id| {
            crate::cluster::live_coordinator::drain_status_json(&coord.member_drain_status(id))
        })
        .collect();
    let payload = serde_json::json!({
        "ok": true,
        "draining_peers": draining,
        "statuses": statuses,
    });
    Some(json_response(
        200,
        crate::json::from_str(&payload.to_string()).unwrap_or(crate::json::Value::Null),
    ))
}

fn ops_cluster_voters(server: &RedDBServer, _req: &RouteRequest<'_>) -> Option<HttpResponse> {
    let Some(coord) = server.runtime.cluster_coordinator() else {
        return Some(json_error(
            400,
            "sharded cluster coordinator is not active on this node",
        ));
    };
    let mut payload = coord.voter_status_json();
    if let Some(obj) = payload.as_object_mut() {
        obj.insert("ok".to_string(), serde_json::Value::Bool(true));
    }
    Some(json_response(
        200,
        crate::json::from_str(&payload.to_string()).unwrap_or(crate::json::Value::Null),
    ))
}

fn ops_cluster_placement_advice(
    server: &RedDBServer,
    req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    let Some(coord) = server.runtime.cluster_coordinator() else {
        return Some(json_error_code(
            503,
            "cluster_unavailable",
            "sharded cluster coordinator is not active on this node",
        ));
    };
    let collection_filter = req
        .query
        .get("collection")
        .map(|s| s.trim())
        .filter(|s| !s.is_empty());
    coord.sync_observed_member_storage_bytes();
    let payload = coord.build_live_placement_advice_json(collection_filter);
    Some(serde_json_http_response(
        200,
        &payload,
        "placement_advice_serialization_failed",
        "placement advice JSON",
    ))
}

fn ops_cluster_placement_policy_get(
    server: &RedDBServer,
    req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    let database = req
        .query
        .get("database")
        .map(|s| s.trim())
        .filter(|s| !s.is_empty());
    let collection = req
        .query
        .get("collection")
        .map(|s| s.trim())
        .filter(|s| !s.is_empty());
    let partition = req
        .query
        .get("partition")
        .map(|s| s.trim())
        .filter(|s| !s.is_empty());
    if partition.is_some() && collection.is_none() {
        return Some(json_error_code(
            400,
            "invalid_placement_policy_query",
            "query parameter `partition` requires `collection`",
        ));
    }
    let Some(coord) = server.runtime.cluster_coordinator() else {
        return Some(json_error_code(
            503,
            "cluster_unavailable",
            "sharded cluster coordinator is not active on this node",
        ));
    };
    Some(
        match coord.get_placement_policies_json(database, collection, partition) {
            Ok(payload) => serde_json_http_response(
                200,
                &payload,
                "placement_policy_serialization_failed",
                "placement policy JSON",
            ),
            Err(err) => json_error_code(400, "invalid_placement_policy_query", err.to_string()),
        },
    )
}

fn ops_cluster_placement_reconciler(
    server: &RedDBServer,
    _req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    let Some(coord) = server.runtime.cluster_coordinator() else {
        return Some(json_error_code(
            503,
            "cluster_unavailable",
            "sharded cluster coordinator is not active on this node",
        ));
    };
    let payload = coord.autonomous_placement_status_json();
    Some(serde_json_http_response(
        200,
        &payload,
        "placement_reconciler_serialization_failed",
        "autonomous placement reconciler status JSON",
    ))
}

fn ops_cluster_gossip(server: &RedDBServer, _req: &RouteRequest<'_>) -> Option<HttpResponse> {
    let Some(coord) = server.runtime.cluster_coordinator() else {
        return Some(json_error_code(
            503,
            "cluster_unavailable",
            "sharded cluster coordinator is not active on this node",
        ));
    };
    let payload = coord.gossip_status_json();
    Some(serde_json_http_response(
        200,
        &payload,
        "cluster_gossip_serialization_failed",
        "cluster advisory gossip status JSON",
    ))
}

#[derive(serde::Deserialize)]
struct ClusterSchemaChangeStartHttpBody {
    #[serde(default)]
    collection: Option<String>,
    #[serde(default)]
    kind: Option<reddb_topology::online_schema::SchemaChangeKind>,
    #[serde(default)]
    direction: Option<reddb_topology::online_schema::SchemaChangeDirection>,
    #[serde(default)]
    sql: Option<String>,
}

fn parse_cluster_schema_change_start_body(
    body: &[u8],
) -> Result<
    (
        String,
        reddb_topology::online_schema::SchemaChangeKind,
        reddb_topology::online_schema::SchemaChangeDirection,
    ),
    String,
> {
    let parsed: ClusterSchemaChangeStartHttpBody =
        serde_json::from_slice(body).map_err(|err| format!("invalid JSON body: {err}"))?;
    if let Some(kind) = parsed.kind {
        let collection = parsed
            .collection
            .map(|c| c.trim().to_owned())
            .filter(|c| !c.is_empty())
            .ok_or_else(|| "cluster schema change requires a non-empty `collection`".to_owned())?;
        let direction = parsed
            .direction
            .unwrap_or_else(|| kind.expected_direction());
        return Ok((collection, kind, direction));
    }
    if let Some(sql) = parsed.sql {
        return crate::cluster::live_coordinator::parse_sql_to_online_schema_change(&sql);
    }
    Err("cluster schema change request requires either `collection` + `kind` or `sql`".to_owned())
}

fn ops_cluster_schema_changes_list(
    server: &RedDBServer,
    _req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    let Some(coord) = server.runtime.cluster_coordinator() else {
        return Some(json_error_code(
            503,
            "cluster_unavailable",
            "sharded cluster coordinator is not active on this node",
        ));
    };
    let payload = coord.list_online_schema_changes_json();
    Some(serde_json_http_response(
        200,
        &payload,
        "cluster_schema_changes_serialization_failed",
        "cluster online schema changes JSON",
    ))
}

fn admin_cluster_schema_changes_start(
    server: &RedDBServer,
    req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    let (collection, kind, direction) = match parse_cluster_schema_change_start_body(req.body) {
        Ok(parsed) => parsed,
        Err(msg) => {
            return Some(json_error_code(
                400,
                "invalid_cluster_schema_change_request",
                msg,
            ));
        }
    };
    let Some(coord) = server.runtime.cluster_coordinator() else {
        return Some(json_error_code(
            503,
            "cluster_unavailable",
            "sharded cluster coordinator is not active on this node",
        ));
    };
    Some(
        match coord.start_online_schema_change_async(collection, kind, direction) {
            Ok(payload) => serde_json_http_response(
                202,
                &payload,
                "cluster_schema_change_serialization_failed",
                "cluster online schema change start JSON",
            ),
            Err(msg) => {
                let status = crate::cluster::live_coordinator::classify_start_error_status(&msg);
                json_error_code(status, "cluster_schema_change_start_failed", msg)
            }
        },
    )
}

fn admin_cluster_schema_changes_cancel(
    server: &RedDBServer,
    req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    let id = req.matched.params.get("id")?;
    let trimmed = id.trim();
    if trimmed.is_empty() {
        return Some(json_error_code(
            400,
            "invalid_cluster_schema_change_id",
            "schema change job id must not be empty",
        ));
    }
    let Some(coord) = server.runtime.cluster_coordinator() else {
        return Some(json_error_code(
            503,
            "cluster_unavailable",
            "sharded cluster coordinator is not active on this node",
        ));
    };
    Some(match coord.cancel_online_schema_change(trimmed) {
        Ok(payload) => serde_json_http_response(
            200,
            &payload,
            "cluster_schema_change_serialization_failed",
            "cluster online schema change cancel JSON",
        ),
        Err(crate::cluster::online_schema_change::CancelJobError::NotFound(job_id)) => {
            json_error_code(
                404,
                "schema_change_not_found",
                format!("schema change job '{job_id}' was not found"),
            )
        }
        Err(err @ crate::cluster::online_schema_change::CancelJobError::AlreadyTerminal { .. }) => {
            json_error_code(409, "schema_change_already_terminal", err.to_string())
        }
        Err(crate::cluster::online_schema_change::CancelJobError::PersistenceFailed(msg)) => {
            let status = if msg.contains("not control leader")
                || msg.contains("lease")
                || msg.contains("unavailable")
            {
                503
            } else if msg.contains("cannot cancel") {
                409
            } else {
                500
            };
            json_error_code(status, "cluster_schema_change_cancel_failed", msg)
        }
    })
}

fn ops_cluster_backup_inspect(
    server: &RedDBServer,
    req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    let Some(raw_backup_dir) = req
        .query
        .get("backup_dir")
        .map(String::as_str)
        .filter(|value| !value.trim().is_empty())
    else {
        return Some(json_error_code(
            400,
            "invalid_cluster_backup_inspect_query",
            "query parameter `backup_dir` is required",
        ));
    };
    let backup_dir = match crate::server::path_segment::percent_decode_path_segment(raw_backup_dir)
    {
        Ok(decoded) if !decoded.trim().is_empty() => decoded,
        Ok(_) => {
            return Some(json_error_code(
                400,
                "invalid_cluster_backup_inspect_query",
                "query parameter `backup_dir` is required",
            ));
        }
        Err(err) => {
            return Some(json_error_code(
                400,
                "invalid_cluster_backup_inspect_query",
                format!("invalid percent-encoding in `backup_dir`: {err}"),
            ));
        }
    };
    if let Err(err) =
        crate::cluster::cluster_backup::validate_backup_dir_path(std::path::Path::new(&backup_dir))
    {
        return Some(json_error_code(
            400,
            "invalid_cluster_backup_path",
            err.to_string(),
        ));
    }
    let Some(coord) = server.runtime.cluster_coordinator() else {
        return Some(json_error_code(
            503,
            "cluster_unavailable",
            "sharded cluster coordinator is not active on this node",
        ));
    };
    Some(
        match coord.inspect_cluster_backup_dir(std::path::Path::new(&backup_dir)) {
            Ok(outcome) => {
                let payload = serde_json::json!({
                    "ok": true,
                    "inspect": outcome,
                });
                serde_json_http_response(
                    200,
                    &payload,
                    "cluster_backup_inspect_serialization_failed",
                    "cluster backup inspect outcome JSON",
                )
            }
            Err(crate::api::RedDBError::InvalidOperation(msg)) => {
                json_error_code(400, "cluster_backup_inspect_failed", msg)
            }
            Err(err) => json_error_code(500, "cluster_backup_inspect_failed", err.to_string()),
        },
    )
}

fn ops_deployment_profiles(_server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    let profile = req
        .query
        .get("profile")
        .and_then(|value| deployment_profile_from_token(value.as_str()));
    Some(json_response(
        200,
        match profile {
            Some(profile) => {
                crate::presentation::deployment_json::deployment_profile_json(match profile {
                    DeploymentProfile::Embedded => {
                        crate::presentation::deployment_json::DeploymentProfileView::Embedded
                    }
                    DeploymentProfile::Server => {
                        crate::presentation::deployment_json::DeploymentProfileView::Server
                    }
                    DeploymentProfile::Serverless => {
                        crate::presentation::deployment_json::DeploymentProfileView::Serverless
                    }
                })
            }
            None => crate::presentation::deployment_json::deployment_profiles_catalog_json(
                &[
                    crate::presentation::deployment_json::DeploymentProfileView::Embedded,
                    crate::presentation::deployment_json::DeploymentProfileView::Server,
                    crate::presentation::deployment_json::DeploymentProfileView::Serverless,
                ],
                "Use /deployment/profiles?profile=serverless to get the exact serverless contract.",
            ),
        },
    ))
}

fn ops_grpc_discovery(server: &RedDBServer, _req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(server.handle_grpc_discovery())
}

fn ops_cdc_changes(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(server.handle_cdc_poll(req.query))
}

fn ops_health_aggregate(server: &RedDBServer, _req: &RouteRequest<'_>) -> Option<HttpResponse> {
    let report = server.runtime.probe_status().health;
    let status = if report.allows_serving_traffic() {
        200
    } else {
        503
    };
    Some(json_response(
        status,
        server.health_json_with_transport(&report),
    ))
}

fn ops_ready_aggregate(server: &RedDBServer, _req: &RouteRequest<'_>) -> Option<HttpResponse> {
    let status = server.runtime.probe_status();
    Some(json_response(
        if status.is_ready() { 200 } else { 503 },
        server.health_json_with_transport(&status.health),
    ))
}

fn ops_ready_query(server: &RedDBServer, _req: &RouteRequest<'_>) -> Option<HttpResponse> {
    let ready = server.runtime.probe_status().readiness.query;
    Some(json_response(
        if ready { 200 } else { 503 },
        crate::presentation::catalog_json::readiness_json("query", ready),
    ))
}

fn ops_ready_write(server: &RedDBServer, _req: &RouteRequest<'_>) -> Option<HttpResponse> {
    let ready = server.runtime.probe_status().readiness.write;
    Some(json_response(
        if ready { 200 } else { 503 },
        crate::presentation::catalog_json::readiness_json("write", ready),
    ))
}

fn ops_ready_repair(server: &RedDBServer, _req: &RouteRequest<'_>) -> Option<HttpResponse> {
    let ready = server.runtime.probe_status().readiness.repair;
    Some(json_response(
        if ready { 200 } else { 503 },
        crate::presentation::catalog_json::readiness_json("repair", ready),
    ))
}

fn ops_ready_serverless(server: &RedDBServer, _req: &RouteRequest<'_>) -> Option<HttpResponse> {
    let status = server.runtime.probe_status();
    let (readiness, health) = (status.readiness, status.health);
    let Some(authority) = status.authority else {
        return Some(json_response(
            503,
            server.health_json_with_transport(&health),
        ));
    };
    let (query_ready, write_ready, repair_ready) = (
        readiness.query_serverless,
        readiness.write_serverless,
        readiness.repair_serverless,
    );
    let ready = query_ready && write_ready && repair_ready;
    Some(json_response(
        if ready { 200 } else { 503 },
        serverless_readiness_summary_to_json(
            query_ready,
            write_ready,
            repair_ready,
            &health,
            &authority,
        ),
    ))
}

fn ops_ready_serverless_query(
    server: &RedDBServer,
    _req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    let ready = server.runtime.probe_status().readiness.query_serverless;
    Some(json_response(
        if ready { 200 } else { 503 },
        crate::presentation::catalog_json::readiness_json("query", ready),
    ))
}

fn ops_ready_serverless_write(
    server: &RedDBServer,
    _req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    let ready = server.runtime.probe_status().readiness.write_serverless;
    Some(json_response(
        if ready { 200 } else { 503 },
        crate::presentation::catalog_json::readiness_json("write", ready),
    ))
}

fn ops_ready_serverless_repair(
    server: &RedDBServer,
    _req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    let ready = server.runtime.probe_status().readiness.repair_serverless;
    Some(json_response(
        if ready { 200 } else { 503 },
        crate::presentation::catalog_json::readiness_json("repair", ready),
    ))
}

fn ops_capabilities(server: &RedDBServer, _req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(server.handle_capabilities())
}

#[cfg(test)]
mod placement_advice_route_tests {
    use super::{RouteAudience, RouteAuth, RouteMethod, RouteMiddleware, RouteStability};
    use crate::auth::enforcement_mode::PolicyEnforcementMode;
    use crate::auth::policies::Policy;
    use crate::auth::store::PrincipalRef;
    use crate::auth::{AuthConfig, AuthStore, Role, UserId};
    use crate::server::transport::HttpRequest;
    use crate::server::RedDBServer;
    use crate::RedDBRuntime;
    use std::collections::BTreeMap;
    use std::sync::Arc;
    fn send(
        server: &RedDBServer,
        method: &str,
        path: &str,
        query: BTreeMap<String, String>,
        token: Option<&str>,
    ) -> (u16, &'static str, Vec<u8>) {
        let mut headers = BTreeMap::new();
        if let Some(token) = token {
            headers.insert("authorization".to_string(), format!("Bearer {token}"));
        }
        let response = server.route(HttpRequest {
            method: method.to_string(),
            path: path.to_string(),
            query,
            headers,
            body: Vec::new(),
        });
        (
            response.status,
            response.content_type,
            response.body.to_vec(),
        )
    }
    fn parse_json(body: &[u8]) -> serde_json::Value {
        serde_json::from_slice(body).expect("response body must be valid JSON")
    }
    #[test]
    fn placement_advice_route_registered_with_canonical_alias_and_ops_read_cluster_auth() {
        let catalog = crate::server::routes::discovered_route_catalog();
        let spec = catalog
            .command("ops.cluster.placement.advice")
            .expect("ops.cluster.placement.advice must be registered in route catalog");
        assert_eq!(spec.method, RouteMethod::Get);
        assert_eq!(spec.pattern, "/cluster/placement/advice");
        assert_eq!(spec.family, "ops");
        assert_eq!(spec.audience, RouteAudience::Operator);
        assert_eq!(spec.auth, RouteAuth::OpsCapability("ops:read:cluster"));
        assert_eq!(spec.stability, RouteStability::Stable);
        assert!(
            spec.middlewares
                .contains(&RouteMiddleware::OpsPolicy("ops:read:cluster")),
            "placement advice route must enforce OpsPolicy(\"ops:read:cluster\")"
        );
        assert!(
            spec.aliases.iter().any(|alias| {
                alias.method == RouteMethod::Get
                    && alias.pattern == "/v1/ops/cluster/placement/advice"
            }),
            "canonical /v1/ops/cluster/placement/advice GET alias must be registered"
        );
        assert_eq!(
            catalog
                .resolve_alias(RouteMethod::Get, "/v1/ops/cluster/placement/advice")
                .as_deref(),
            Some("/cluster/placement/advice")
        );
    }
    #[test]
    fn placement_advice_standalone_returns_503_and_rejects_post_with_405() {
        let runtime = RedDBRuntime::in_memory().expect("in-memory runtime");
        let server = RedDBServer::new(runtime);
        for path in [
            "/v1/ops/cluster/placement/advice",
            "/cluster/placement/advice",
        ] {
            let (status, content_type, body) = send(&server, "GET", path, BTreeMap::new(), None);
            assert_eq!(status, 503, "standalone GET {path} must return 503");
            assert_eq!(content_type, "application/json");
            let json = parse_json(&body);
            assert_eq!(json.get("ok"), Some(&serde_json::Value::Bool(false)));
            assert_eq!(
                json.get("code").and_then(serde_json::Value::as_str),
                Some("cluster_unavailable")
            );
            let mut query = BTreeMap::new();
            query.insert("collection".to_string(), "orders".to_string());
            let (filtered_status, _, filtered_body) = send(&server, "GET", path, query, None);
            assert_eq!(filtered_status, 503);
            assert_eq!(
                parse_json(&filtered_body)
                    .get("code")
                    .and_then(serde_json::Value::as_str),
                Some("cluster_unavailable")
            );
            let (post_status, _, _) = send(&server, "POST", path, BTreeMap::new(), None);
            assert_eq!(post_status, 405, "POST {path} must return 405");
        }
    }
    #[test]
    fn placement_advice_enforces_auth_and_ops_read_cluster_capability() {
        let runtime = RedDBRuntime::in_memory().expect("in-memory runtime");
        let auth = Arc::new(AuthStore::new(AuthConfig {
            enabled: true,
            require_auth: true,
            ..AuthConfig::default()
        }));
        auth.create_user("no_cap", "pw", Role::Read)
            .expect("create no_cap user");
        auth.create_user("wrong_resource", "pw", Role::Read)
            .expect("create wrong_resource user");
        auth.create_user("advice_reader", "pw", Role::Read)
            .expect("create advice_reader user");
        let wrong_resource_policy = Policy::from_json_str(
            r#"{"id":"p_cluster_status_only","version":1,"statements":[{"effect":"allow","actions":["ops:read:cluster"],"resources":["ops:cluster-status"]}]}"#,
        )
        .expect("parse wrong_resource policy");
        auth.put_policy(wrong_resource_policy)
            .expect("install wrong_resource policy");
        auth.attach_policy(
            PrincipalRef::User(UserId::platform("wrong_resource")),
            "p_cluster_status_only",
        )
        .expect("attach wrong_resource policy");
        let advice_policy = Policy::from_json_str(
            r#"{"id":"p_cluster_advice_read","version":1,"statements":[{"effect":"allow","actions":["ops:read:cluster"],"resources":["ops:cluster-placement-advice"]}]}"#,
        )
        .expect("parse advice policy");
        auth.put_policy(advice_policy)
            .expect("install advice policy");
        auth.attach_policy(
            PrincipalRef::User(UserId::platform("advice_reader")),
            "p_cluster_advice_read",
        )
        .expect("attach advice policy");
        auth.set_enforcement_mode(PolicyEnforcementMode::PolicyOnly);
        runtime.set_auth_store(Arc::clone(&auth));
        let server = RedDBServer::new(runtime).with_auth(Arc::clone(&auth));
        let no_cap_token = auth
            .authenticate("no_cap", "pw")
            .expect("login no_cap")
            .token;
        let wrong_resource_token = auth
            .authenticate("wrong_resource", "pw")
            .expect("login wrong_resource")
            .token;
        let advice_reader_token = auth
            .authenticate("advice_reader", "pw")
            .expect("login advice_reader")
            .token;
        for path in [
            "/v1/ops/cluster/placement/advice",
            "/cluster/placement/advice",
        ] {
            let (anon_status, _, _) = send(&server, "GET", path, BTreeMap::new(), None);
            assert_eq!(anon_status, 401, "anonymous GET {path} must return 401");
            let (invalid_status, _, _) =
                send(&server, "GET", path, BTreeMap::new(), Some("invalid-token"));
            assert_eq!(
                invalid_status, 401,
                "invalid bearer GET {path} must return 401"
            );
            let (no_cap_status, _, no_cap_body) =
                send(&server, "GET", path, BTreeMap::new(), Some(&no_cap_token));
            assert_eq!(
                no_cap_status, 403,
                "caller without ops:read:cluster on {path} must return 403"
            );
            let deny_json = parse_json(&no_cap_body);
            assert_eq!(
                deny_json.get("action").and_then(serde_json::Value::as_str),
                Some("ops:read:cluster")
            );
            assert_eq!(
                deny_json
                    .get("resource")
                    .and_then(|r| r.get("kind"))
                    .and_then(serde_json::Value::as_str),
                Some("ops")
            );
            assert_eq!(
                deny_json
                    .get("resource")
                    .and_then(|r| r.get("name"))
                    .and_then(serde_json::Value::as_str),
                Some("cluster-placement-advice")
            );
            let (wrong_res_status, _, _) = send(
                &server,
                "GET",
                path,
                BTreeMap::new(),
                Some(&wrong_resource_token),
            );
            assert_eq!(
                wrong_res_status, 403,
                "caller with only ops:cluster-status on {path} must return 403"
            );
            let (allowed_status, _, allowed_body) = send(
                &server,
                "GET",
                path,
                BTreeMap::new(),
                Some(&advice_reader_token),
            );
            assert_eq!(
                allowed_status, 503,
                "caller with ops:read:cluster on ops:cluster-placement-advice must pass auth and hit standalone 503 on {path}"
            );
            assert_eq!(
                parse_json(&allowed_body)
                    .get("code")
                    .and_then(serde_json::Value::as_str),
                Some("cluster_unavailable")
            );
        }
    }
    #[test]
    fn placement_reconciler_route_registered_with_canonical_alias_and_ops_read_cluster_auth() {
        let catalog = crate::server::routes::discovered_route_catalog();
        let spec = catalog
            .command("ops.cluster.placement.reconciler")
            .expect("ops.cluster.placement.reconciler must be registered in route catalog");
        assert_eq!(spec.method, RouteMethod::Get);
        assert_eq!(spec.pattern, "/cluster/placement/reconciler");
        assert_eq!(spec.family, "ops");
        assert_eq!(spec.audience, RouteAudience::Operator);
        assert_eq!(spec.auth, RouteAuth::OpsCapability("ops:read:cluster"));
        assert_eq!(spec.stability, RouteStability::Stable);
        assert!(
            spec.middlewares
                .contains(&RouteMiddleware::OpsPolicy("ops:read:cluster")),
            "placement reconciler route must enforce OpsPolicy(\"ops:read:cluster\")"
        );
        assert!(
            spec.aliases.iter().any(|alias| {
                alias.method == RouteMethod::Get
                    && alias.pattern == "/v1/ops/cluster/placement/reconciler"
            }),
            "canonical /v1/ops/cluster/placement/reconciler GET alias must be registered"
        );
        assert_eq!(
            catalog
                .resolve_alias(RouteMethod::Get, "/v1/ops/cluster/placement/reconciler")
                .as_deref(),
            Some("/cluster/placement/reconciler")
        );
    }
    #[test]
    fn placement_reconciler_standalone_returns_503_and_enforces_rbac_resource_name() {
        let standalone = RedDBServer::new(RedDBRuntime::in_memory().expect("in-memory runtime"));
        for path in [
            "/v1/ops/cluster/placement/reconciler",
            "/cluster/placement/reconciler",
        ] {
            let (status, content_type, body) =
                send(&standalone, "GET", path, BTreeMap::new(), None);
            assert_eq!(status, 503, "standalone GET {path} must return 503");
            assert_eq!(content_type, "application/json");
            let json = parse_json(&body);
            assert_eq!(json.get("ok"), Some(&serde_json::Value::Bool(false)));
            assert_eq!(
                json.get("code").and_then(serde_json::Value::as_str),
                Some("cluster_unavailable")
            );
            let (post_status, _, _) = send(&standalone, "POST", path, BTreeMap::new(), None);
            assert_eq!(post_status, 405, "POST {path} must return 405");
        }

        let runtime = RedDBRuntime::in_memory().expect("in-memory runtime");
        let auth = Arc::new(AuthStore::new(AuthConfig {
            enabled: true,
            require_auth: true,
            ..AuthConfig::default()
        }));
        auth.create_user("no_cap", "pw", Role::Read)
            .expect("create no_cap user");
        auth.create_user("advice_only", "pw", Role::Read)
            .expect("create advice_only user");
        auth.create_user("reconciler_reader", "pw", Role::Read)
            .expect("create reconciler_reader user");
        let advice_policy = Policy::from_json_str(
            r#"{"id":"p_cluster_advice_only","version":1,"statements":[{"effect":"allow","actions":["ops:read:cluster"],"resources":["ops:cluster-placement-advice"]}]}"#,
        )
        .expect("parse advice policy");
        auth.put_policy(advice_policy)
            .expect("install advice policy");
        auth.attach_policy(
            PrincipalRef::User(UserId::platform("advice_only")),
            "p_cluster_advice_only",
        )
        .expect("attach advice policy");
        let reconciler_policy = Policy::from_json_str(
            r#"{"id":"p_cluster_reconciler_read","version":1,"statements":[{"effect":"allow","actions":["ops:read:cluster"],"resources":["ops:cluster-placement-reconciler"]}]}"#,
        )
        .expect("parse reconciler policy");
        auth.put_policy(reconciler_policy)
            .expect("install reconciler policy");
        auth.attach_policy(
            PrincipalRef::User(UserId::platform("reconciler_reader")),
            "p_cluster_reconciler_read",
        )
        .expect("attach reconciler policy");
        auth.set_enforcement_mode(PolicyEnforcementMode::PolicyOnly);
        runtime.set_auth_store(Arc::clone(&auth));
        let server = RedDBServer::new(runtime).with_auth(Arc::clone(&auth));
        let no_cap_token = auth
            .authenticate("no_cap", "pw")
            .expect("login no_cap")
            .token;
        let advice_only_token = auth
            .authenticate("advice_only", "pw")
            .expect("login advice_only")
            .token;
        let reconciler_reader_token = auth
            .authenticate("reconciler_reader", "pw")
            .expect("login reconciler_reader")
            .token;
        for path in [
            "/v1/ops/cluster/placement/reconciler",
            "/cluster/placement/reconciler",
        ] {
            let (anon_status, _, _) = send(&server, "GET", path, BTreeMap::new(), None);
            assert_eq!(anon_status, 401, "anonymous GET {path} must return 401");
            let (no_cap_status, _, no_cap_body) =
                send(&server, "GET", path, BTreeMap::new(), Some(&no_cap_token));
            assert_eq!(
                no_cap_status, 403,
                "caller without ops:read:cluster on {path} must return 403"
            );
            let deny_json = parse_json(&no_cap_body);
            assert_eq!(
                deny_json.get("action").and_then(serde_json::Value::as_str),
                Some("ops:read:cluster")
            );
            assert_eq!(
                deny_json
                    .get("resource")
                    .and_then(|r| r.get("name"))
                    .and_then(serde_json::Value::as_str),
                Some("cluster-placement-reconciler")
            );
            let (wrong_res_status, _, _) = send(
                &server,
                "GET",
                path,
                BTreeMap::new(),
                Some(&advice_only_token),
            );
            assert_eq!(
                wrong_res_status, 403,
                "caller with only ops:cluster-placement-advice on {path} must return 403"
            );
            let (allowed_status, _, allowed_body) = send(
                &server,
                "GET",
                path,
                BTreeMap::new(),
                Some(&reconciler_reader_token),
            );
            assert_eq!(
                allowed_status, 503,
                "caller with ops:read:cluster on ops:cluster-placement-reconciler must pass auth and hit standalone 503 on {path}"
            );
            assert_eq!(
                parse_json(&allowed_body)
                    .get("code")
                    .and_then(serde_json::Value::as_str),
                Some("cluster_unavailable")
            );
        }
    }
    #[test]
    fn cluster_gossip_route_registered_with_canonical_alias_and_ops_read_cluster_auth() {
        let catalog = crate::server::routes::discovered_route_catalog();
        let spec = catalog
            .command("ops.cluster.gossip")
            .expect("ops.cluster.gossip must be registered in route catalog");
        assert_eq!(spec.method, RouteMethod::Get);
        assert_eq!(spec.pattern, "/cluster/gossip");
        assert_eq!(spec.family, "ops");
        assert_eq!(spec.audience, RouteAudience::Operator);
        assert_eq!(spec.auth, RouteAuth::OpsCapability("ops:read:cluster"));
        assert_eq!(spec.stability, RouteStability::Stable);
        assert!(
            spec.middlewares
                .contains(&RouteMiddleware::OpsPolicy("ops:read:cluster")),
            "gossip route must enforce OpsPolicy(\"ops:read:cluster\")"
        );
        assert!(
            spec.aliases.iter().any(|alias| {
                alias.method == RouteMethod::Get && alias.pattern == "/v1/ops/cluster/gossip"
            }),
            "canonical /v1/ops/cluster/gossip GET alias must be registered"
        );
        assert_eq!(
            catalog
                .resolve_alias(RouteMethod::Get, "/v1/ops/cluster/gossip")
                .as_deref(),
            Some("/cluster/gossip")
        );
    }
    #[test]
    fn cluster_gossip_standalone_returns_503_and_enforces_rbac_resource_name() {
        let standalone = RedDBServer::new(RedDBRuntime::in_memory().expect("in-memory runtime"));
        for path in ["/v1/ops/cluster/gossip", "/cluster/gossip"] {
            let (status, content_type, body) =
                send(&standalone, "GET", path, BTreeMap::new(), None);
            assert_eq!(status, 503, "standalone GET {path} must return 503");
            assert_eq!(content_type, "application/json");
            let json = parse_json(&body);
            assert_eq!(json.get("ok"), Some(&serde_json::Value::Bool(false)));
            assert_eq!(
                json.get("code").and_then(serde_json::Value::as_str),
                Some("cluster_unavailable")
            );
            let (post_status, _, _) = send(&standalone, "POST", path, BTreeMap::new(), None);
            assert_eq!(post_status, 405, "POST {path} must return 405");
        }

        let runtime = RedDBRuntime::in_memory().expect("in-memory runtime");
        let auth = Arc::new(AuthStore::new(AuthConfig {
            enabled: true,
            require_auth: true,
            ..AuthConfig::default()
        }));
        auth.create_user("no_cap", "pw", Role::Read)
            .expect("create no_cap user");
        auth.create_user("gossip_reader", "pw", Role::Read)
            .expect("create gossip_reader user");
        let gossip_policy = Policy::from_json_str(
            r#"{"id":"p_cluster_gossip_read","version":1,"statements":[{"effect":"allow","actions":["ops:read:cluster"],"resources":["ops:cluster-gossip"]}]}"#,
        )
        .expect("parse gossip policy");
        auth.put_policy(gossip_policy)
            .expect("install gossip policy");
        auth.attach_policy(
            PrincipalRef::User(UserId::platform("gossip_reader")),
            "p_cluster_gossip_read",
        )
        .expect("attach gossip policy");
        auth.set_enforcement_mode(PolicyEnforcementMode::PolicyOnly);
        runtime.set_auth_store(Arc::clone(&auth));
        let server = RedDBServer::new(runtime).with_auth(Arc::clone(&auth));
        let no_cap_token = auth
            .authenticate("no_cap", "pw")
            .expect("login no_cap")
            .token;
        let gossip_reader_token = auth
            .authenticate("gossip_reader", "pw")
            .expect("login gossip_reader")
            .token;
        for path in ["/v1/ops/cluster/gossip", "/cluster/gossip"] {
            let (anon_status, _, _) = send(&server, "GET", path, BTreeMap::new(), None);
            assert_eq!(anon_status, 401, "anonymous GET {path} must return 401");
            let (no_cap_status, _, no_cap_body) =
                send(&server, "GET", path, BTreeMap::new(), Some(&no_cap_token));
            assert_eq!(no_cap_status, 403);
            let deny_json = parse_json(&no_cap_body);
            assert_eq!(
                deny_json
                    .get("resource")
                    .and_then(|r| r.get("name"))
                    .and_then(serde_json::Value::as_str),
                Some("cluster-gossip")
            );
            let (allowed_status, _, allowed_body) = send(
                &server,
                "GET",
                path,
                BTreeMap::new(),
                Some(&gossip_reader_token),
            );
            assert_eq!(allowed_status, 503);
            assert_eq!(
                parse_json(&allowed_body)
                    .get("code")
                    .and_then(serde_json::Value::as_str),
                Some("cluster_unavailable")
            );
        }
    }
}

#[cfg(test)]
mod admin_cluster_recovery_strict_tests {
    use super::{ADMIN_SURFACES, ADMIN_TOKEN_MIDDLEWARE};
    use crate::api::RedDBOptions;
    use crate::auth::{AuthConfig, AuthStore, Role};
    use crate::runtime::RedDBRuntime;
    use crate::server::route_catalog::{RouteAuth, RouteMethod};
    use crate::server::transport::HttpRequest;
    use crate::server::RedDBServer;
    use std::collections::BTreeMap;
    use std::sync::Arc;
    struct AdminTokenEnvGuard {
        name: &'static str,
        previous: Option<String>,
    }
    impl AdminTokenEnvGuard {
        fn unset(name: &'static str) -> Self {
            let previous = std::env::var(name).ok();
            std::env::remove_var(name);
            Self { name, previous }
        }
    }
    impl Drop for AdminTokenEnvGuard {
        fn drop(&mut self) {
            match self.previous.take() {
                Some(value) => std::env::set_var(self.name, value),
                None => std::env::remove_var(self.name),
            }
        }
    }
    fn standalone_server() -> RedDBServer {
        let runtime =
            RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("in-memory runtime");
        RedDBServer::new(runtime)
    }
    fn request(method: &str, path: &str, body: &[u8], bearer: Option<&str>) -> HttpRequest {
        let mut headers = BTreeMap::new();
        headers.insert("content-type".to_string(), "application/json".to_string());
        if let Some(token) = bearer {
            headers.insert("authorization".to_string(), format!("Bearer {token}"));
        }
        HttpRequest {
            method: method.to_string(),
            path: path.to_string(),
            query: BTreeMap::new(),
            headers,
            body: body.to_vec(),
        }
    }
    fn parse_json(body: &[u8]) -> serde_json::Value {
        serde_json::from_slice(body).expect("valid JSON response body")
    }
    #[test]
    fn strict_recovery_route_is_registered_with_v1_alias_and_admin_metadata() {
        let catalog = crate::server::discovered_route_catalog();
        let matched = catalog
            .find(RouteMethod::Post, "/cluster/recovery/strict")
            .expect("admin.cluster.recovery.strict route must be registered");
        assert_eq!(matched.spec.id, "admin.cluster.recovery.strict");
        assert_eq!(matched.spec.auth, RouteAuth::PlatformAdmin);
        assert_eq!(matched.spec.surfaces, ADMIN_SURFACES);
        assert_eq!(matched.spec.middlewares, ADMIN_TOKEN_MIDDLEWARE);
        assert!(matched.spec.handler.is_some());
        assert_eq!(
            catalog.resolve_alias(RouteMethod::Post, "/v1/admin/cluster/recovery/strict"),
            Some("/cluster/recovery/strict".to_string())
        );
    }
    #[test]
    fn strict_recovery_rejects_invalid_json_and_invalid_fields_with_400() {
        let _lock = crate::server::RED_ADMIN_TOKEN_ENV_LOCK
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        let _token = AdminTokenEnvGuard::unset("RED_ADMIN_TOKEN");
        let _token_file = AdminTokenEnvGuard::unset("RED_ADMIN_TOKEN_FILE");
        let server = standalone_server();
        for path in [
            "/v1/admin/cluster/recovery/strict",
            "/cluster/recovery/strict",
        ] {
            for payload in [
                b"".as_slice(),
                b"{not json".as_slice(),
                br#"{"collection":"","range_id":1}"#.as_slice(),
                br#"{"collection":"   ","range_id":1}"#.as_slice(),
                br#"{"collection":"orders","range_id":0}"#.as_slice(),
            ] {
                let response = server.route(request("POST", path, payload, None));
                assert_eq!(response.status, 400, "path={path} payload={payload:?}");
                let json = parse_json(&response.body);
                assert_eq!(
                    json.get("ok").and_then(serde_json::Value::as_bool),
                    Some(false)
                );
                assert_eq!(
                    json.get("code").and_then(serde_json::Value::as_str),
                    Some("invalid_strict_recovery_request")
                );
            }
        }
    }
    #[test]
    fn strict_recovery_returns_503_when_cluster_coordinator_is_inactive() {
        let _lock = crate::server::RED_ADMIN_TOKEN_ENV_LOCK
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        let _token = AdminTokenEnvGuard::unset("RED_ADMIN_TOKEN");
        let _token_file = AdminTokenEnvGuard::unset("RED_ADMIN_TOKEN_FILE");
        let server = standalone_server();
        let body = br#"{"collection":"orders","range_id":7,"allow_data_loss_override":false,"target_node_id":"node-b","reason":"region-a outage"}"#;
        for path in [
            "/v1/admin/cluster/recovery/strict",
            "/cluster/recovery/strict",
        ] {
            let response = server.route(request("POST", path, body, None));
            assert_eq!(response.status, 503, "path={path}");
            let json = parse_json(&response.body);
            assert_eq!(
                json.get("ok").and_then(serde_json::Value::as_bool),
                Some(false)
            );
            assert_eq!(
                json.get("code").and_then(serde_json::Value::as_str),
                Some("cluster_unavailable")
            );
        }
        for path in [
            "/v1/admin/cluster/recovery/strict",
            "/cluster/recovery/strict",
        ] {
            let response = server.route(request("GET", path, b"", None));
            assert_eq!(response.status, 405, "GET {path} must return 405");
        }
    }
    #[test]
    fn strict_recovery_requires_platform_admin_when_auth_is_enabled() {
        let _lock = crate::server::RED_ADMIN_TOKEN_ENV_LOCK
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        let _token = AdminTokenEnvGuard::unset("RED_ADMIN_TOKEN");
        let _token_file = AdminTokenEnvGuard::unset("RED_ADMIN_TOKEN_FILE");
        let runtime =
            RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("in-memory runtime");
        let store = Arc::new(AuthStore::new(AuthConfig {
            enabled: true,
            require_auth: true,
            ..AuthConfig::default()
        }));
        store
            .create_user("boss", "pw", Role::Admin)
            .expect("platform admin");
        store
            .create_user("reader", "pw", Role::Read)
            .expect("reader");
        store
            .create_user_in_tenant(Some("acme"), "tenant_admin", "pw", Role::Admin)
            .expect("tenant admin");
        let boss = store
            .create_api_key("boss", "k", Role::Admin)
            .expect("platform admin key")
            .key;
        let reader = store
            .create_api_key("reader", "k", Role::Read)
            .expect("reader key")
            .key;
        let tenant_admin = store
            .create_api_key_in_tenant(Some("acme"), "tenant_admin", "k", Role::Admin)
            .expect("tenant admin key")
            .key;
        let server = RedDBServer::new(runtime).with_auth(store);
        let body = br#"{"collection":"orders","range_id":1,"reason":"dr drill"}"#;
        for path in [
            "/v1/admin/cluster/recovery/strict",
            "/cluster/recovery/strict",
        ] {
            assert_eq!(
                server.route(request("POST", path, body, None)).status,
                401,
                "anonymous caller must be rejected on {path}"
            );
            assert_eq!(
                server
                    .route(request("POST", path, body, Some(&reader)))
                    .status,
                401,
                "reader must be rejected on {path}"
            );
            assert_eq!(
                server
                    .route(request("POST", path, body, Some(&tenant_admin)))
                    .status,
                403,
                "tenant admin must be rejected on {path}"
            );
            assert_eq!(
                server
                    .route(request("POST", path, body, Some(&boss)))
                    .status,
                503,
                "platform admin must pass auth and reach standalone 503 on {path}"
            );
        }
    }

    #[test]
    fn placement_policy_and_apply_routes_registered_with_aliases_and_auth() {
        let catalog = crate::server::discovered_route_catalog();

        let get_policy = catalog
            .command("ops.cluster.placement.policy.get")
            .expect("ops.cluster.placement.policy.get must be registered");
        assert_eq!(get_policy.method, RouteMethod::Get);
        assert_eq!(get_policy.pattern, "/cluster/placement/policy");
        assert_eq!(
            get_policy.auth,
            RouteAuth::OpsCapability("ops:read:cluster")
        );
        assert_eq!(
            catalog
                .resolve_alias(RouteMethod::Get, "/v1/ops/cluster/placement/policy")
                .as_deref(),
            Some("/cluster/placement/policy")
        );

        let put_policy = catalog
            .command("admin.cluster.placement.policy.put")
            .expect("admin.cluster.placement.policy.put must be registered");
        assert_eq!(put_policy.method, RouteMethod::Put);
        assert_eq!(put_policy.pattern, "/cluster/placement/policy");
        assert_eq!(put_policy.auth, RouteAuth::PlatformAdmin);
        assert_eq!(put_policy.surfaces, ADMIN_SURFACES);
        assert_eq!(put_policy.middlewares, ADMIN_TOKEN_MIDDLEWARE);
        assert_eq!(
            catalog
                .resolve_alias(RouteMethod::Put, "/v1/ops/cluster/placement/policy")
                .as_deref(),
            Some("/cluster/placement/policy")
        );
        assert_eq!(
            catalog
                .resolve_alias(RouteMethod::Put, "/v1/admin/cluster/placement/policy")
                .as_deref(),
            Some("/cluster/placement/policy")
        );

        let apply_advice = catalog
            .command("admin.cluster.placement.advice.apply")
            .expect("admin.cluster.placement.advice.apply must be registered");
        assert_eq!(apply_advice.method, RouteMethod::Post);
        assert_eq!(apply_advice.pattern, "/cluster/placement/advice/apply");
        assert_eq!(apply_advice.auth, RouteAuth::PlatformAdmin);
        assert_eq!(apply_advice.surfaces, ADMIN_SURFACES);
        assert_eq!(apply_advice.middlewares, ADMIN_TOKEN_MIDDLEWARE);
        assert_eq!(
            catalog
                .resolve_alias(RouteMethod::Post, "/v1/ops/cluster/placement/advice/apply")
                .as_deref(),
            Some("/cluster/placement/advice/apply")
        );
        assert_eq!(
            catalog
                .resolve_alias(
                    RouteMethod::Post,
                    "/v1/admin/cluster/placement/advice/apply"
                )
                .as_deref(),
            Some("/cluster/placement/advice/apply")
        );
    }

    #[test]
    fn placement_policy_and_apply_routes_validate_input_and_return_503_standalone() {
        let _lock = crate::server::RED_ADMIN_TOKEN_ENV_LOCK
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        let _token = AdminTokenEnvGuard::unset("RED_ADMIN_TOKEN");
        let _token_file = AdminTokenEnvGuard::unset("RED_ADMIN_TOKEN_FILE");
        let server = standalone_server();

        for path in [
            "/cluster/placement/policy",
            "/v1/ops/cluster/placement/policy",
        ] {
            let get_resp = server.route(request("GET", path, b"", None));
            assert_eq!(get_resp.status, 503, "GET {path} standalone");
            assert_eq!(
                parse_json(&get_resp.body)
                    .get("code")
                    .and_then(serde_json::Value::as_str),
                Some("cluster_unavailable")
            );

            let bad_put = server.route(request("PUT", path, b"{bad json", None));
            assert_eq!(bad_put.status, 400, "PUT {path} invalid JSON");
            assert_eq!(
                parse_json(&bad_put.body)
                    .get("code")
                    .and_then(serde_json::Value::as_str),
                Some("invalid_placement_policy_request")
            );

            let valid_put_body = br#"{"level":"collection","collection":"orders","policy":{"primary_region":"eu-west"}}"#;
            let standalone_put = server.route(request("PUT", path, valid_put_body, None));
            assert_eq!(standalone_put.status, 503, "PUT {path} standalone");
            assert_eq!(
                parse_json(&standalone_put.body)
                    .get("code")
                    .and_then(serde_json::Value::as_str),
                Some("cluster_unavailable")
            );

            let delete_resp = server.route(request("DELETE", path, b"", None));
            assert_eq!(delete_resp.status, 405, "DELETE {path} must return 405");
        }

        for path in [
            "/cluster/placement/advice/apply",
            "/v1/ops/cluster/placement/advice/apply",
        ] {
            let bad_apply = server.route(request("POST", path, b"{bad json", None));
            assert_eq!(bad_apply.status, 400, "POST {path} invalid JSON");
            assert_eq!(
                parse_json(&bad_apply.body)
                    .get("code")
                    .and_then(serde_json::Value::as_str),
                Some("invalid_placement_apply_request")
            );

            let empty_apply = server.route(request("POST", path, b"", None));
            assert_eq!(empty_apply.status, 503, "POST {path} empty body standalone");
            assert_eq!(
                parse_json(&empty_apply.body)
                    .get("code")
                    .and_then(serde_json::Value::as_str),
                Some("cluster_unavailable")
            );

            let valid_apply = server.route(request(
                "POST",
                path,
                br#"{"collection":"orders","max_moves":2,"dry_run":true}"#,
                None,
            ));
            assert_eq!(valid_apply.status, 503, "POST {path} valid body standalone");

            let get_apply = server.route(request("GET", path, b"", None));
            assert_eq!(get_apply.status, 405, "GET {path} must return 405");
        }
    }

    #[test]
    fn placement_policy_put_and_apply_require_platform_admin_when_auth_enabled() {
        let _lock = crate::server::RED_ADMIN_TOKEN_ENV_LOCK
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        let _token = AdminTokenEnvGuard::unset("RED_ADMIN_TOKEN");
        let _token_file = AdminTokenEnvGuard::unset("RED_ADMIN_TOKEN_FILE");
        let runtime =
            RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("in-memory runtime");
        let store = Arc::new(AuthStore::new(AuthConfig {
            enabled: true,
            require_auth: true,
            ..AuthConfig::default()
        }));
        store
            .create_user("boss", "pw", Role::Admin)
            .expect("platform admin");
        store
            .create_user("reader", "pw", Role::Read)
            .expect("reader");
        store
            .create_user_in_tenant(Some("acme"), "tenant_admin", "pw", Role::Admin)
            .expect("tenant admin");
        let boss = store
            .create_api_key("boss", "k", Role::Admin)
            .expect("platform admin key")
            .key;
        let reader = store
            .create_api_key("reader", "k", Role::Read)
            .expect("reader key")
            .key;
        let tenant_admin = store
            .create_api_key_in_tenant(Some("acme"), "tenant_admin", "k", Role::Admin)
            .expect("tenant admin key")
            .key;
        let server = RedDBServer::new(runtime).with_auth(store);
        let put_body =
            br#"{"level":"collection","collection":"orders","policy":{"primary_region":"eu-west"}}"#;
        for (method, path, body) in [
            ("PUT", "/cluster/placement/policy", put_body.as_slice()),
            (
                "PUT",
                "/v1/ops/cluster/placement/policy",
                put_body.as_slice(),
            ),
            ("POST", "/cluster/placement/advice/apply", b"{}".as_slice()),
            (
                "POST",
                "/v1/ops/cluster/placement/advice/apply",
                b"{}".as_slice(),
            ),
        ] {
            assert_eq!(
                server.route(request(method, path, body, None)).status,
                401,
                "anonymous caller rejected on {method} {path}"
            );
            assert_eq!(
                server
                    .route(request(method, path, body, Some(&reader)))
                    .status,
                401,
                "reader rejected on {method} {path}"
            );
            assert_eq!(
                server
                    .route(request(method, path, body, Some(&tenant_admin)))
                    .status,
                403,
                "tenant admin rejected on {method} {path}"
            );
            assert_eq!(
                server
                    .route(request(method, path, body, Some(&boss)))
                    .status,
                503,
                "platform admin passes auth to standalone 503 on {method} {path}"
            );
        }
    }
}

#[cfg(test)]
mod admin_cluster_backup_routes_tests {
    use super::{ADMIN_SURFACES, ADMIN_TOKEN_MIDDLEWARE, OPS_READ_CLUSTER_MIDDLEWARE};
    use crate::api::RedDBOptions;
    use crate::auth::enforcement_mode::PolicyEnforcementMode;
    use crate::auth::policies::Policy;
    use crate::auth::store::PrincipalRef;
    use crate::auth::{AuthConfig, AuthStore, Role, UserId};
    use crate::runtime::RedDBRuntime;
    use crate::server::route_catalog::{RouteAuth, RouteMethod};
    use crate::server::transport::HttpRequest;
    use crate::server::RedDBServer;
    use std::collections::BTreeMap;
    use std::sync::Arc;

    struct EnvGuard {
        name: &'static str,
        previous: Option<String>,
    }

    impl EnvGuard {
        fn unset(name: &'static str) -> Self {
            let previous = std::env::var(name).ok();
            std::env::remove_var(name);
            Self { name, previous }
        }
    }

    impl Drop for EnvGuard {
        fn drop(&mut self) {
            match self.previous.take() {
                Some(value) => std::env::set_var(self.name, value),
                None => std::env::remove_var(self.name),
            }
        }
    }

    fn standalone_server() -> RedDBServer {
        let runtime =
            RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("in-memory runtime");
        RedDBServer::new(runtime)
    }

    fn request(
        method: &str,
        path: &str,
        query: BTreeMap<String, String>,
        body: &[u8],
        bearer: Option<&str>,
    ) -> HttpRequest {
        let mut headers = BTreeMap::new();
        headers.insert("content-type".to_string(), "application/json".to_string());
        if let Some(token) = bearer {
            headers.insert("authorization".to_string(), format!("Bearer {token}"));
        }
        HttpRequest {
            method: method.to_string(),
            path: path.to_string(),
            query,
            headers,
            body: body.to_vec(),
        }
    }

    fn parse_json(body: &[u8]) -> serde_json::Value {
        serde_json::from_slice(body).expect("valid JSON response body")
    }

    #[test]
    fn cluster_backup_restore_and_inspect_routes_are_registered_with_aliases_and_auth() {
        let catalog = crate::server::discovered_route_catalog();

        let backup = catalog
            .command("admin.cluster.backup")
            .expect("admin.cluster.backup must be registered");
        assert_eq!(backup.method, RouteMethod::Post);
        assert_eq!(backup.pattern, "/cluster/backup");
        assert_eq!(backup.auth, RouteAuth::PlatformAdmin);
        assert_eq!(backup.surfaces, ADMIN_SURFACES);
        assert_eq!(backup.middlewares, ADMIN_TOKEN_MIDDLEWARE);
        assert_eq!(
            catalog
                .resolve_alias(RouteMethod::Post, "/v1/ops/cluster/backup")
                .as_deref(),
            Some("/cluster/backup")
        );
        assert_eq!(
            catalog
                .resolve_alias(RouteMethod::Post, "/v1/admin/cluster/backup")
                .as_deref(),
            Some("/cluster/backup")
        );

        let restore = catalog
            .command("admin.cluster.restore")
            .expect("admin.cluster.restore must be registered");
        assert_eq!(restore.method, RouteMethod::Post);
        assert_eq!(restore.pattern, "/cluster/restore");
        assert_eq!(restore.auth, RouteAuth::PlatformAdmin);
        assert_eq!(restore.surfaces, ADMIN_SURFACES);
        assert_eq!(restore.middlewares, ADMIN_TOKEN_MIDDLEWARE);
        assert_eq!(
            catalog
                .resolve_alias(RouteMethod::Post, "/v1/ops/cluster/restore")
                .as_deref(),
            Some("/cluster/restore")
        );
        assert_eq!(
            catalog
                .resolve_alias(RouteMethod::Post, "/v1/admin/cluster/restore")
                .as_deref(),
            Some("/cluster/restore")
        );

        let inspect = catalog
            .command("ops.cluster.backup.inspect")
            .expect("ops.cluster.backup.inspect must be registered");
        assert_eq!(inspect.method, RouteMethod::Get);
        assert_eq!(inspect.pattern, "/cluster/backup/inspect");
        assert_eq!(inspect.auth, RouteAuth::OpsCapability("ops:read:cluster"));
        assert_eq!(inspect.middlewares, OPS_READ_CLUSTER_MIDDLEWARE);
        assert_eq!(
            catalog
                .resolve_alias(RouteMethod::Get, "/v1/ops/cluster/backup/inspect")
                .as_deref(),
            Some("/cluster/backup/inspect")
        );
    }

    #[test]
    fn cluster_backup_routes_reject_path_traversal_with_400_and_return_503_standalone() {
        let _lock = crate::server::RED_ADMIN_TOKEN_ENV_LOCK
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        let _backup_root_lock =
            crate::cluster::cluster_backup::cluster_backup_root_env_lock().blocking_write();
        let _token = EnvGuard::unset("RED_ADMIN_TOKEN");
        let _token_file = EnvGuard::unset("RED_ADMIN_TOKEN_FILE");
        let _root = EnvGuard::unset(crate::cluster::cluster_backup::ENV_CLUSTER_BACKUP_ROOT);
        let server = standalone_server();

        for path in [
            "/cluster/backup",
            "/v1/ops/cluster/backup",
            "/v1/admin/cluster/backup",
        ] {
            let bad_json = server.route(request("POST", path, BTreeMap::new(), b"{bad", None));
            assert_eq!(bad_json.status, 400, "invalid JSON on {path}");
            let traversal = server.route(request(
                "POST",
                path,
                BTreeMap::new(),
                br#"{"backup_dir":"../escape"}"#,
                None,
            ));
            assert_eq!(traversal.status, 400, "traversal rejected on {path}");
            assert_eq!(
                parse_json(&traversal.body)
                    .get("code")
                    .and_then(serde_json::Value::as_str),
                Some("invalid_cluster_backup_path")
            );
            let standalone = server.route(request(
                "POST",
                path,
                BTreeMap::new(),
                br#"{"backup_dir":"/tmp/safe-cluster-backup"}"#,
                None,
            ));
            assert_eq!(standalone.status, 503, "standalone 503 on {path}");
            assert_eq!(
                parse_json(&standalone.body)
                    .get("code")
                    .and_then(serde_json::Value::as_str),
                Some("cluster_unavailable")
            );
            let wrong_method = server.route(request("GET", path, BTreeMap::new(), b"", None));
            assert_eq!(wrong_method.status, 405, "GET {path} must return 405");
        }

        for path in [
            "/cluster/restore",
            "/v1/ops/cluster/restore",
            "/v1/admin/cluster/restore",
        ] {
            let traversal = server.route(request(
                "POST",
                path,
                BTreeMap::new(),
                br#"{"backup_dir":"foo/../escape"}"#,
                None,
            ));
            assert_eq!(traversal.status, 400, "traversal rejected on {path}");
            assert_eq!(
                parse_json(&traversal.body)
                    .get("code")
                    .and_then(serde_json::Value::as_str),
                Some("invalid_cluster_backup_path")
            );
            let bad_hlc = server.route(request(
                "POST",
                path,
                BTreeMap::new(),
                br#"{"backup_dir":"/tmp/safe-cluster-backup","target_hlc_logical":3}"#,
                None,
            ));
            assert_eq!(bad_hlc.status, 400, "logical without ms rejected on {path}");
            let standalone = server.route(request(
                "POST",
                path,
                BTreeMap::new(),
                br#"{"backup_dir":"/tmp/safe-cluster-backup","target_hlc_ms":1700000000000}"#,
                None,
            ));
            assert_eq!(standalone.status, 503, "standalone 503 on {path}");
            assert_eq!(
                parse_json(&standalone.body)
                    .get("code")
                    .and_then(serde_json::Value::as_str),
                Some("cluster_unavailable")
            );
        }

        for path in ["/cluster/backup/inspect", "/v1/ops/cluster/backup/inspect"] {
            let missing = server.route(request("GET", path, BTreeMap::new(), b"", None));
            assert_eq!(missing.status, 400, "missing backup_dir on {path}");

            let mut bad_q = BTreeMap::new();
            bad_q.insert("backup_dir".to_string(), "../escape".to_string());
            let traversal = server.route(request("GET", path, bad_q, b"", None));
            assert_eq!(traversal.status, 400, "traversal rejected on {path}");
            assert_eq!(
                parse_json(&traversal.body)
                    .get("code")
                    .and_then(serde_json::Value::as_str),
                Some("invalid_cluster_backup_path")
            );

            let mut ok_q = BTreeMap::new();
            ok_q.insert(
                "backup_dir".to_string(),
                "/tmp/safe-cluster-backup".to_string(),
            );
            let standalone = server.route(request("GET", path, ok_q, b"", None));
            assert_eq!(standalone.status, 503, "standalone 503 on {path}");
            assert_eq!(
                parse_json(&standalone.body)
                    .get("code")
                    .and_then(serde_json::Value::as_str),
                Some("cluster_unavailable")
            );

            let wrong_method = server.route(request("POST", path, BTreeMap::new(), b"", None));
            assert_eq!(wrong_method.status, 405, "POST {path} must return 405");
        }
    }

    #[test]
    fn cluster_backup_inspect_enforces_rbac_resource_cluster_backup_inspect() {
        let _lock = crate::server::RED_ADMIN_TOKEN_ENV_LOCK
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        let _backup_root_lock =
            crate::cluster::cluster_backup::cluster_backup_root_env_lock().blocking_write();
        let _token = EnvGuard::unset("RED_ADMIN_TOKEN");
        let _token_file = EnvGuard::unset("RED_ADMIN_TOKEN_FILE");
        let _root = EnvGuard::unset(crate::cluster::cluster_backup::ENV_CLUSTER_BACKUP_ROOT);

        let runtime = RedDBRuntime::in_memory().expect("in-memory runtime");
        let auth = Arc::new(AuthStore::new(AuthConfig {
            enabled: true,
            require_auth: true,
            ..AuthConfig::default()
        }));
        auth.create_user("no_cap", "pw", Role::Read)
            .expect("create no_cap");
        auth.create_user("advice_only", "pw", Role::Read)
            .expect("create advice_only");
        auth.create_user("backup_inspector", "pw", Role::Read)
            .expect("create backup_inspector");
        let advice_policy = Policy::from_json_str(
            r#"{"id":"p_cluster_advice_only","version":1,"statements":[{"effect":"allow","actions":["ops:read:cluster"],"resources":["ops:cluster-placement-advice"]}]}"#,
        )
        .expect("parse advice policy");
        auth.put_policy(advice_policy).expect("put advice policy");
        auth.attach_policy(
            PrincipalRef::User(UserId::platform("advice_only")),
            "p_cluster_advice_only",
        )
        .expect("attach advice policy");
        let inspect_policy = Policy::from_json_str(
            r#"{"id":"p_cluster_backup_inspect","version":1,"statements":[{"effect":"allow","actions":["ops:read:cluster"],"resources":["ops:cluster-backup-inspect"]}]}"#,
        )
        .expect("parse inspect policy");
        auth.put_policy(inspect_policy).expect("put inspect policy");
        auth.attach_policy(
            PrincipalRef::User(UserId::platform("backup_inspector")),
            "p_cluster_backup_inspect",
        )
        .expect("attach inspect policy");
        auth.set_enforcement_mode(PolicyEnforcementMode::PolicyOnly);
        runtime.set_auth_store(Arc::clone(&auth));
        let server = RedDBServer::new(runtime).with_auth(Arc::clone(&auth));
        let no_cap_token = auth
            .authenticate("no_cap", "pw")
            .expect("login no_cap")
            .token;
        let advice_only_token = auth
            .authenticate("advice_only", "pw")
            .expect("login advice_only")
            .token;
        let inspector_token = auth
            .authenticate("backup_inspector", "pw")
            .expect("login backup_inspector")
            .token;
        let mut query = BTreeMap::new();
        query.insert(
            "backup_dir".to_string(),
            "/tmp/safe-cluster-backup".to_string(),
        );
        for path in ["/v1/ops/cluster/backup/inspect", "/cluster/backup/inspect"] {
            let anon = server.route(request("GET", path, query.clone(), b"", None));
            assert_eq!(anon.status, 401, "anonymous GET {path} must return 401");

            let no_cap = server.route(request(
                "GET",
                path,
                query.clone(),
                b"",
                Some(&no_cap_token),
            ));
            assert_eq!(no_cap.status, 403, "no_cap GET {path} must return 403");
            let deny_json = parse_json(&no_cap.body);
            assert_eq!(
                deny_json.get("action").and_then(serde_json::Value::as_str),
                Some("ops:read:cluster")
            );
            assert_eq!(
                deny_json
                    .get("resource")
                    .and_then(|r| r.get("name"))
                    .and_then(serde_json::Value::as_str),
                Some("cluster-backup-inspect")
            );

            let wrong_res = server.route(request(
                "GET",
                path,
                query.clone(),
                b"",
                Some(&advice_only_token),
            ));
            assert_eq!(
                wrong_res.status, 403,
                "wrong resource GET {path} must return 403"
            );

            let allowed = server.route(request(
                "GET",
                path,
                query.clone(),
                b"",
                Some(&inspector_token),
            ));
            assert_eq!(
                allowed.status, 503,
                "authorized backup inspector must reach standalone 503 on {path}"
            );
            assert_eq!(
                parse_json(&allowed.body)
                    .get("code")
                    .and_then(serde_json::Value::as_str),
                Some("cluster_unavailable")
            );
        }
    }

    #[test]
    fn cluster_backup_and_restore_require_platform_admin_when_auth_enabled() {
        let _lock = crate::server::RED_ADMIN_TOKEN_ENV_LOCK
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        let _backup_root_lock =
            crate::cluster::cluster_backup::cluster_backup_root_env_lock().blocking_write();
        let _token = EnvGuard::unset("RED_ADMIN_TOKEN");
        let _token_file = EnvGuard::unset("RED_ADMIN_TOKEN_FILE");
        let _root = EnvGuard::unset(crate::cluster::cluster_backup::ENV_CLUSTER_BACKUP_ROOT);
        let runtime =
            RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("in-memory runtime");
        let store = Arc::new(AuthStore::new(AuthConfig {
            enabled: true,
            require_auth: true,
            ..AuthConfig::default()
        }));
        store
            .create_user("boss", "pw", Role::Admin)
            .expect("platform admin");
        store
            .create_user("reader", "pw", Role::Read)
            .expect("reader");
        store
            .create_user_in_tenant(Some("acme"), "tenant_admin", "pw", Role::Admin)
            .expect("tenant admin");
        let boss = store
            .create_api_key("boss", "k", Role::Admin)
            .expect("platform admin key")
            .key;
        let reader = store
            .create_api_key("reader", "k", Role::Read)
            .expect("reader key")
            .key;
        let tenant_admin = store
            .create_api_key_in_tenant(Some("acme"), "tenant_admin", "k", Role::Admin)
            .expect("tenant admin key")
            .key;
        let server = RedDBServer::new(runtime).with_auth(store);
        let body = br#"{"backup_dir":"/tmp/safe-cluster-backup"}"#;
        for path in [
            "/cluster/backup",
            "/v1/ops/cluster/backup",
            "/v1/admin/cluster/backup",
            "/cluster/restore",
            "/v1/ops/cluster/restore",
            "/v1/admin/cluster/restore",
        ] {
            assert_eq!(
                server
                    .route(request("POST", path, BTreeMap::new(), body, None))
                    .status,
                401,
                "anonymous caller rejected on POST {path}"
            );
            assert_eq!(
                server
                    .route(request("POST", path, BTreeMap::new(), body, Some(&reader)))
                    .status,
                401,
                "reader rejected on POST {path}"
            );
            assert_eq!(
                server
                    .route(request(
                        "POST",
                        path,
                        BTreeMap::new(),
                        body,
                        Some(&tenant_admin)
                    ))
                    .status,
                403,
                "tenant admin rejected on POST {path}"
            );
            assert_eq!(
                server
                    .route(request("POST", path, BTreeMap::new(), body, Some(&boss)))
                    .status,
                503,
                "platform admin passes auth to standalone 503 on POST {path}"
            );
        }
    }

    #[test]
    fn cluster_backup_inspect_percent_decodes_query_path_and_rejects_encoded_traversal() {
        let _backup_root_lock =
            crate::cluster::cluster_backup::cluster_backup_root_env_lock().blocking_write();
        let _root = EnvGuard::unset(crate::cluster::cluster_backup::ENV_CLUSTER_BACKUP_ROOT);
        let runtime =
            RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("in-memory runtime");
        let server = RedDBServer::new(runtime);

        // Standard URL-encoded path (%2F) decodes cleanly and passes path validation.
        let mut encoded_ok = BTreeMap::new();
        encoded_ok.insert(
            "backup_dir".to_string(),
            "%2Ftmp%2Fsafe-cluster-backup".to_string(),
        );
        let ok_resp = server.route(request(
            "GET",
            "/cluster/backup/inspect",
            encoded_ok,
            b"",
            None,
        ));
        assert_eq!(ok_resp.status, 503);
        assert_eq!(
            parse_json(&ok_resp.body)
                .get("code")
                .and_then(serde_json::Value::as_str),
            Some("cluster_unavailable")
        );

        // Percent-encoded parent traversal (%2e%2e%2f) is decoded and rejected with 400.
        let mut encoded_traversal = BTreeMap::new();
        encoded_traversal.insert(
            "backup_dir".to_string(),
            "%2Ftmp%2F%2e%2e%2fescape".to_string(),
        );
        let traversal_resp = server.route(request(
            "GET",
            "/cluster/backup/inspect",
            encoded_traversal,
            b"",
            None,
        ));
        assert_eq!(traversal_resp.status, 400);
        assert_eq!(
            parse_json(&traversal_resp.body)
                .get("code")
                .and_then(serde_json::Value::as_str),
            Some("invalid_cluster_backup_path")
        );

        // Malformed percent escape is rejected with 400.
        let mut malformed = BTreeMap::new();
        malformed.insert("backup_dir".to_string(), "%2Ftmp%2Fbad%ZZ".to_string());
        let malformed_resp = server.route(request(
            "GET",
            "/cluster/backup/inspect",
            malformed,
            b"",
            None,
        ));
        assert_eq!(malformed_resp.status, 400);
        assert_eq!(
            parse_json(&malformed_resp.body)
                .get("code")
                .and_then(serde_json::Value::as_str),
            Some("invalid_cluster_backup_inspect_query")
        );
    }

    #[test]
    fn cluster_schema_change_routes_are_registered_with_aliases_and_auth() {
        let catalog = crate::server::discovered_route_catalog();

        let list = catalog
            .command("ops.cluster.schema_changes.list")
            .expect("ops.cluster.schema_changes.list must be registered");
        assert_eq!(list.method, RouteMethod::Get);
        assert_eq!(list.pattern, "/cluster/schema-changes");
        assert_eq!(list.auth, RouteAuth::OpsCapability("ops:read:cluster"));
        assert_eq!(list.middlewares, OPS_READ_CLUSTER_MIDDLEWARE);
        assert_eq!(
            catalog
                .resolve_alias(RouteMethod::Get, "/v1/ops/cluster/schema-changes")
                .as_deref(),
            Some("/cluster/schema-changes")
        );

        let start = catalog
            .command("admin.cluster.schema_changes.start")
            .expect("admin.cluster.schema_changes.start must be registered");
        assert_eq!(start.method, RouteMethod::Post);
        assert_eq!(start.pattern, "/cluster/schema-changes");
        assert_eq!(start.auth, RouteAuth::PlatformAdmin);
        assert_eq!(start.surfaces, ADMIN_SURFACES);
        assert_eq!(start.middlewares, ADMIN_TOKEN_MIDDLEWARE);
        assert_eq!(
            catalog
                .resolve_alias(RouteMethod::Post, "/v1/admin/cluster/schema-changes")
                .as_deref(),
            Some("/cluster/schema-changes")
        );

        let cancel = catalog
            .command("admin.cluster.schema_changes.cancel")
            .expect("admin.cluster.schema_changes.cancel must be registered");
        assert_eq!(cancel.method, RouteMethod::Post);
        assert_eq!(cancel.pattern, "/cluster/schema-changes/:id/cancel");
        assert_eq!(cancel.auth, RouteAuth::PlatformAdmin);
        assert_eq!(cancel.surfaces, ADMIN_SURFACES);
        assert_eq!(cancel.middlewares, ADMIN_TOKEN_MIDDLEWARE);
        assert_eq!(
            catalog
                .resolve_alias(
                    RouteMethod::Post,
                    "/v1/admin/cluster/schema-changes/osc-1/cancel"
                )
                .as_deref(),
            Some("/cluster/schema-changes/osc-1/cancel")
        );
    }

    #[test]
    fn cluster_schema_change_routes_validate_inputs_and_return_503_standalone() {
        let _lock = crate::server::RED_ADMIN_TOKEN_ENV_LOCK
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        let _token = EnvGuard::unset("RED_ADMIN_TOKEN");
        let _token_file = EnvGuard::unset("RED_ADMIN_TOKEN_FILE");
        let server = standalone_server();

        for path in ["/cluster/schema-changes", "/v1/ops/cluster/schema-changes"] {
            let standalone = server.route(request("GET", path, BTreeMap::new(), b"", None));
            assert_eq!(standalone.status, 503, "standalone GET {path}");
            assert_eq!(
                parse_json(&standalone.body)
                    .get("code")
                    .and_then(serde_json::Value::as_str),
                Some("cluster_unavailable")
            );
        }

        for path in [
            "/cluster/schema-changes",
            "/v1/admin/cluster/schema-changes",
        ] {
            let bad = server.route(request("POST", path, BTreeMap::new(), b"{bad", None));
            assert_eq!(bad.status, 400, "invalid JSON on POST {path}");
            let missing_fields = server.route(request("POST", path, BTreeMap::new(), b"{}", None));
            assert_eq!(missing_fields.status, 400, "empty JSON on POST {path}");
            let standalone = server.route(request(
                "POST",
                path,
                BTreeMap::new(),
                br#"{"sql":"CREATE INDEX idx_orders_email ON orders (email)"}"#,
                None,
            ));
            assert_eq!(standalone.status, 503, "standalone POST {path}");
        }

        for path in [
            "/cluster/schema-changes/osc-42/cancel",
            "/v1/admin/cluster/schema-changes/osc-42/cancel",
        ] {
            let standalone = server.route(request("POST", path, BTreeMap::new(), b"", None));
            assert_eq!(standalone.status, 503, "standalone POST {path}");
        }
    }

    #[test]
    fn cluster_schema_change_list_enforces_rbac_resource_cluster_schema_changes() {
        let _lock = crate::server::RED_ADMIN_TOKEN_ENV_LOCK
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        let _token = EnvGuard::unset("RED_ADMIN_TOKEN");
        let _token_file = EnvGuard::unset("RED_ADMIN_TOKEN_FILE");

        let runtime = RedDBRuntime::in_memory().expect("in-memory runtime");
        let auth = Arc::new(AuthStore::new(AuthConfig {
            enabled: true,
            require_auth: true,
            ..AuthConfig::default()
        }));
        auth.create_user("no_cap", "pw", Role::Read)
            .expect("create no_cap");
        auth.create_user("schema_viewer", "pw", Role::Read)
            .expect("create schema_viewer");
        let policy = Policy::from_json_str(
            r#"{"id":"p_cluster_schema_changes","version":1,"statements":[{"effect":"allow","actions":["ops:read:cluster"],"resources":["ops:cluster-schema-changes"]}]}"#,
        )
        .expect("parse schema changes policy");
        auth.put_policy(policy).expect("put policy");
        auth.attach_policy(
            PrincipalRef::User(UserId::platform("schema_viewer")),
            "p_cluster_schema_changes",
        )
        .expect("attach policy");
        auth.set_enforcement_mode(PolicyEnforcementMode::PolicyOnly);
        runtime.set_auth_store(Arc::clone(&auth));
        let server = RedDBServer::new(runtime).with_auth(Arc::clone(&auth));
        let no_cap_token = auth
            .authenticate("no_cap", "pw")
            .expect("login no_cap")
            .token;
        let viewer_token = auth
            .authenticate("schema_viewer", "pw")
            .expect("login schema_viewer")
            .token;

        for path in ["/cluster/schema-changes", "/v1/ops/cluster/schema-changes"] {
            assert_eq!(
                server
                    .route(request("GET", path, BTreeMap::new(), b"", None))
                    .status,
                401
            );
            let denied = server.route(request(
                "GET",
                path,
                BTreeMap::new(),
                b"",
                Some(&no_cap_token),
            ));
            assert_eq!(denied.status, 403);
            assert_eq!(
                parse_json(&denied.body)
                    .get("resource")
                    .and_then(|r| r.get("name"))
                    .and_then(serde_json::Value::as_str),
                Some("cluster-schema-changes")
            );
            let allowed = server.route(request(
                "GET",
                path,
                BTreeMap::new(),
                b"",
                Some(&viewer_token),
            ));
            assert_eq!(allowed.status, 503);
        }
    }
}
