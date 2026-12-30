use crate::server::route_catalog::{
    RouteAudience, RouteAuth, RouteEntry, RouteGroupDefaults, RouteMiddleware, RouteRegistry,
    RouteRequest, RouteStability,
};
use crate::server::routes::common::{
    route_entry, routes, ADMIN_TOKEN_MIDDLEWARE, ALL_SURFACES, PUBLIC_ADMIN_SURFACES,
    PUBLIC_MIDDLEWARE, PUBLIC_NO_QUOTA_MIDDLEWARE, PUBLIC_SURFACES, STANDARD_MIDDLEWARE,
};
use crate::server::*;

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
    surfaces: PUBLIC_ADMIN_SURFACES,
    stability: RouteStability::Stable,
    middlewares: ADMIN_TOKEN_MIDDLEWARE,
};

const ADMIN_POLICY: RouteGroupDefaults = ADMIN_MUTATION;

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
    surfaces: ALL_SURFACES,
    middlewares: PUBLIC_NO_QUOTA_MIDDLEWARE,
    ..OPS_PUBLIC
};

const OPS_EC_FIELD: RouteGroupDefaults = RouteGroupDefaults {
    family: "ops",
    audience: RouteAudience::Client,
    auth: RouteAuth::UserRequired,
    surfaces: PUBLIC_SURFACES,
    stability: RouteStability::Stable,
    middlewares: STANDARD_MIDDLEWARE,
};

const ADMIN_MUTATION_ROUTES: &[RouteEntry] = &[
    route_entry!("admin.shutdown", Post, "/admin/shutdown", "/v1/admin/shutdown" : "canonical v1 admin path", |s, _| Some(s.handle_admin_shutdown())),
    route_entry!("admin.drain", Post, "/admin/drain", "/v1/admin/drain" : "canonical v1 admin path", |s, _| Some(s.handle_admin_drain())),
    route_entry!("admin.restore", Post, "/admin/restore", "/v1/admin/restore" : "canonical v1 admin path", |s, r| Some(s.handle_admin_restore(r.body.to_vec()))),
    route_entry!("admin.backup", Post, "/admin/backup", "/v1/admin/backup" : "canonical v1 admin path", |s, r| Some(s.handle_admin_backup(r.query))),
    route_entry!("admin.auth.login_guard", Get, "/admin/auth/login-guard", "/v1/admin/auth/login-guard" : "canonical v1 admin path", |s, _| Some(s.handle_admin_login_guard())),
    route_entry!("admin.auth.login_guard.release", Post, "/admin/auth/login-guard/release", "/v1/admin/auth/login-guard/release" : "canonical v1 admin path", |s, r| Some(s.handle_admin_login_guard_release(r.headers, r.body.to_vec()))),
    route_entry!("admin.readonly", Post, "/admin/readonly", "/v1/admin/readonly" : "canonical v1 admin path", |s, r| Some(s.handle_admin_readonly(r.body.to_vec()))),
    route_entry!("admin.blob_cache.sweep", Post, "/admin/blob_cache/sweep", "/v1/admin/blob-cache/sweep" : "canonical v1 admin path", |s, r| Some(s.handle_admin_blob_cache_sweep(r.body.to_vec()))),
    route_entry!("admin.cluster.join", Post, "/cluster/join", "/v1/admin/cluster/join" : "canonical v1 admin path", admin_cluster_join),
    route_entry!("admin.cluster.drain", Post, "/cluster/drain", "/v1/admin/cluster/drain" : "canonical v1 admin path", admin_cluster_drain),
    route_entry!("admin.cluster.remove", Post, "/cluster/remove", "/v1/admin/cluster/remove" : "canonical v1 admin path", admin_cluster_remove),
    route_entry!("admin.cluster.split", Post, "/cluster/split", "/v1/admin/cluster/split" : "canonical v1 admin path", admin_cluster_split),
    route_entry!("admin.cluster.rebalance", Post, "/cluster/rebalance", "/v1/admin/cluster/rebalance" : "canonical v1 admin path", admin_cluster_rebalance),
    route_entry!("admin.cluster.range.backup", Post, "/cluster/range/backup", "/v1/admin/cluster/range/backup" : "canonical v1 admin path", admin_cluster_range_backup),
    route_entry!("admin.cluster.range.restore", Post, "/cluster/range/restore", "/v1/admin/cluster/range/restore" : "canonical v1 admin path", admin_cluster_range_restore),
    route_entry!("admin.cluster.tiering.policy", Post, "/cluster/tiering/policy", "/v1/admin/cluster/tiering/policy" : "canonical v1 admin path", admin_cluster_tiering_policy),
    route_entry!("admin.blob_cache.flush_namespace", Post, "/admin/blob_cache/flush_namespace", "/v1/admin/blob-cache/flush-namespace" : "canonical v1 admin path", |s, r| Some(s.handle_admin_blob_cache_flush_namespace(r.body.to_vec()))),
    route_entry!("admin.cache.compare_and_set", Post, "/admin/cache/compare-and-set", "/v1/admin/cache/compare-and-set" : "canonical v1 admin path", |s, r| Some(s.handle_admin_blob_cache_compare_and_set(r.body.to_vec()))),
    route_entry!("admin.failover.promote", Post, "/admin/failover/promote", "/v1/admin/failover/promote" : "canonical v1 admin path", |s, r| Some(s.handle_admin_failover_promote(r.body.to_vec()))),
    route_entry!("admin.replication.confirm_rewind", Post, "/admin/replication/rejoin/confirm-rewind", "/v1/admin/replication/rejoin/confirm-rewind" : "canonical v1 admin path", |s, r| Some(s.handle_admin_replication_confirm_rewind(r.body.to_vec()))),
    route_entry!("ops.replication.snapshot", Post, "/replication/snapshot", "/v1/ops/replication/snapshot" : "canonical v1 ops path", |s, _| Some(s.handle_replication_snapshot())),
];

const ADMIN_POLICY_AUDIT_ROUTES: &[RouteEntry] = routes! {
    "canonical v1 admin path";
    Get "/admin/audit" => "/v1/admin/audit" | "admin.audit" => |s, r| Some(s.handle_admin_audit_query(r.query)),
};

const ADMIN_POLICY_ROUTES: &[RouteEntry] = routes! {
    "canonical v1 admin path";
    Get "/admin/policies" => "/v1/admin/policies" | "admin.policies.list" => |s, _| Some(s.handle_iam_policy_list()),
    Post "/admin/policies/simulate" => "/v1/admin/policies/simulate" | "admin.policies.simulate" => |s, r| Some(s.handle_iam_simulate(r.headers, r.body.to_vec())),
    Post "/admin/policies/lint" => "/v1/admin/policies/lint" | "admin.policies.lint" => |s, r| Some(s.handle_iam_policy_lint(r.body.to_vec())),
    Post "/admin/policies/migrate-mode" => "/v1/admin/policies/migrate-mode" | "admin.policies.migrate_mode" => |s, r| Some(s.handle_iam_policy_migrate_mode(r.headers, r.body.to_vec())),
    Get "/admin/policies/actions" => "/v1/admin/policies/actions" | "admin.policies.actions" => |s, _| Some(s.handle_iam_policy_actions()),
    Put "/admin/policies/:id" => "/v1/admin/policies/:id" | "admin.policies.put" => |s, r| Some(s.warn_unsaved_accounts(s.handle_iam_policy_put(r.headers, r.matched.params.get("id")?, r.body.to_vec()))),
    Get "/admin/policies/:id" => "/v1/admin/policies/:id" | "admin.policies.get" => |s, r| Some(s.handle_iam_policy_get(r.matched.params.get("id")?)),
    Delete "/admin/policies/:id" => "/v1/admin/policies/:id" | "admin.policies.delete" => |s, r| Some(s.warn_unsaved_accounts(s.handle_iam_policy_delete(r.headers, r.matched.params.get("id")?))),
    Get "/admin/users/:user/effective-permissions" => "/v1/admin/users/:user/effective-permissions" | "admin.users.effective_permissions" => |s, r| Some(s.handle_iam_effective_permissions(r.matched.params.get("user")?, r.query)),
    Put "/admin/users/:user/groups/:group" => "/v1/admin/users/:user/groups/:group" | "admin.users.groups.add" => |s, r| Some(s.warn_unsaved_accounts(s.handle_iam_add_user_group(r.headers, r.matched.params.get("user")?, r.matched.params.get("group")?))),
    Delete "/admin/users/:user/groups/:group" => "/v1/admin/users/:user/groups/:group" | "admin.users.groups.remove" => |s, r| Some(s.warn_unsaved_accounts(s.handle_iam_remove_user_group(r.headers, r.matched.params.get("user")?, r.matched.params.get("group")?))),
    Put "/admin/users/:user/policies/:policy" => "/v1/admin/users/:user/policies/:policy" | "admin.users.policies.attach" => |s, r| Some(s.warn_unsaved_accounts(s.handle_iam_attach_user(r.headers, r.matched.params.get("user")?, r.matched.params.get("policy")?))),
    Delete "/admin/users/:user/policies/:policy" => "/v1/admin/users/:user/policies/:policy" | "admin.users.policies.detach" => |s, r| Some(s.warn_unsaved_accounts(s.handle_iam_detach_user(r.headers, r.matched.params.get("user")?, r.matched.params.get("policy")?))),
    Put "/admin/groups/:group/policies/:policy" => "/v1/admin/groups/:group/policies/:policy" | "admin.groups.policies.attach" => |s, r| Some(s.warn_unsaved_accounts(s.handle_iam_attach_group(r.headers, r.matched.params.get("group")?, r.matched.params.get("policy")?))),
    Delete "/admin/groups/:group/policies/:policy" => "/v1/admin/groups/:group/policies/:policy" | "admin.groups.policies.detach" => |s, r| Some(s.warn_unsaved_accounts(s.handle_iam_detach_group(r.headers, r.matched.params.get("group")?, r.matched.params.get("policy")?))),
};

const OPS_READ_ROUTES: &[RouteEntry] = &[
    route_entry!("admin.status", Get, "/admin/status", "/v1/admin/status" : "canonical v1 admin status path", |s, _| Some(s.handle_admin_status())),
    route_entry!("admin.blob_cache.stats", Get, "/admin/blob_cache/stats", "/v1/ops/blob-cache/stats" : "canonical v1 ops path", |s, r| Some(s.handle_admin_blob_cache_stats(r.query))),
    route_entry!("ops.ec.status", Get, "/ec/status", "/v1/ops/ec/status" : "canonical v1 ops path", |s, _| Some(handlers_ec::handle_ec_global_status(&s.runtime))),
    route_entry!("ops.backup.status", Get, "/backup/status", "/v1/ops/backup/status" : "canonical v1 ops path", |s, _| Some(s.handle_backup_status())),
    route_entry!("ops.backup.trigger", Post, "/backup/trigger", "/v1/ops/backup/trigger" : "canonical v1 ops path", |s, _| Some(s.handle_backup_trigger())),
    route_entry!("ops.recovery.restore_points", Get, "/recovery/restore-points", "/v1/ops/recovery/restore-points" : "canonical v1 ops path", |s, _| Some(s.handle_restore_points())),
    route_entry!("ops.replication.status", Get, "/replication/status", "/v1/ops/replication/status" : "canonical v1 ops path", |s, _| Some(s.handle_replication_status())),
    route_entry!("ops.topology.graph", Get, "/v1/topology/graph", "/v1/ops/topology/graph" : "canonical v1 ops path", |s, _| Some(s.handle_topology_graph())),
    route_entry!("ops.cluster.status", Get, "/cluster/status", "/v1/ops/cluster/status" : "canonical v1 ops cluster path", |s, r| Some(s.handle_cluster_status(r.query.get("members").is_some_and(|m| m == "1")))),
    route_entry!("ops.cluster.drain.status", Get, "/cluster/drain/status", "/v1/ops/cluster/drain/status" : "canonical v1 ops path", ops_cluster_drain_status),
    route_entry!("ops.deployment.profiles", Get, "/deployment/profiles", "/v1/ops/deployment/profiles" : "canonical v1 ops path", ops_deployment_profiles),
    route_entry!("ops.grpc.discovery", Get, "/grpc", |s, _| Some(
        s.handle_grpc_discovery()
    )),
    route_entry!("ops.cdc.changes", Get, "/changes", "/v1/ops/cdc/changes" : "canonical v1 ops path", |s, r| Some(s.handle_cdc_poll(r.query))),
];

fn ready_probe(kind: &str, ready: bool) -> Option<HttpResponse> {
    Some(json_response(
        if ready { 200 } else { 503 },
        crate::presentation::catalog_json::readiness_json(kind, ready),
    ))
}

const OPS_PUBLIC_PROBE_ROUTES: &[RouteEntry] = routes! {
    Get "/health" | "ops.health.aggregate" => |s, _| { let r = s.runtime.probe_status().health; Some(json_response(if r.allows_serving_traffic() { 200 } else { 503 }, s.health_json_with_transport(&r))) },
    Get "/ready" | "ops.ready.aggregate" => |s, _| { let st = s.runtime.probe_status(); Some(json_response(if st.is_ready() { 200 } else { 503 }, s.health_json_with_transport(&st.health))) },
    Get "/ready/query" | "ops.ready.query" => |s, _| ready_probe("query", s.runtime.probe_status().readiness.query),
    Get "/ready/write" | "ops.ready.write" => |s, _| ready_probe("write", s.runtime.probe_status().readiness.write),
    Get "/ready/repair" | "ops.ready.repair" => |s, _| ready_probe("repair", s.runtime.probe_status().readiness.repair),
    Get "/ready/serverless" | "ops.ready.serverless" => ops_ready_serverless,
    Get "/ready/serverless/query" | "ops.ready.serverless.query" => |s, _| ready_probe("query", s.runtime.probe_status().readiness.query_serverless),
    Get "/ready/serverless/write" | "ops.ready.serverless.write" => |s, _| ready_probe("write", s.runtime.probe_status().readiness.write_serverless),
    Get "/ready/serverless/repair" | "ops.ready.serverless.repair" => |s, _| ready_probe("repair", s.runtime.probe_status().readiness.repair_serverless),
};

const OPS_PUBLIC_ROUTES: &[RouteEntry] = &[route_entry!(
    "ops.capabilities", Get, "/capabilities", "/v1/capabilities" : "canonical v1 capabilities path",
    |s, _| Some(s.handle_capabilities())
)];

const OPS_EC_FIELD_ROUTES: &[RouteEntry] = routes! {
    "canonical v1 ops path";
    Post "/ec/:collection/:field/add" => "/v1/ops/ec/:collection/:field/add" | "ops.ec.add" => ops_ec_add,
    Post "/ec/:collection/:field/sub" => "/v1/ops/ec/:collection/:field/sub" | "ops.ec.sub" => ops_ec_add,
    Post "/ec/:collection/:field/set" => "/v1/ops/ec/:collection/:field/set" | "ops.ec.set" => ops_ec_add,
    Post "/ec/:collection/:field/consolidate" => "/v1/ops/ec/:collection/:field/consolidate" | "ops.ec.consolidate" => ops_ec_consolidate,
    Get "/ec/:collection/:field/status" => "/v1/ops/ec/:collection/:field/status" | "ops.ec.field_status" => ops_ec_field_status,
};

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
            route_entry!("client.topology", Get, "/v1/topology", client_topology),
            route_entry!("client.cluster.topology", Get, "/cluster/topology", "/v1/cluster/topology" : "canonical v1 cluster path", client_cluster_topology),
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
    Some(json_response(
        200,
        crate::json!({
            "cluster_id": "standalone",
            "node_id": server.runtime.node_id(),
            "slot_count": crate::json::Value::Integer(i64::from(crate::cluster::PRODUCTION_HASH_SLOT_COUNT)),
            "supervisor_term": crate::json::Value::Integer(1),
            "catalog_version": crate::json::Value::Integer(0),
            "peers": crate::json::Value::Array(Vec::new()),
            "ranges": crate::json::Value::Array(Vec::new()),
        }),
    ))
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
