#![deny(
    clippy::unwrap_used,
    clippy::too_many_lines,
    clippy::cast_possible_truncation
)]

use crate::server_ports::RedDBRuntimeServerExt;

use serde::Deserialize;

use crate::cluster::changefeed::{
    ChangefeedControlError, ChangefeedHlc, ChangefeedSinkKind, ChangefeedSpec,
    DEFAULT_CHANGEFEED_MAX_BATCH_ROWS, DEFAULT_CHANGEFEED_RESOLVED_INTERVAL_MS,
    DEFAULT_POLL_EVENTS_LIMIT,
};
use crate::server::route_catalog::{
    ListenerSurface, RouteAlias, RouteAudience, RouteAuth, RouteEntry, RouteGroupDefaults,
    RouteMethod, RouteMiddleware, RouteRegistry, RouteRequest, RouteStability,
};
use crate::server::routes::common::{ADMIN_TOKEN_MIDDLEWARE, PUBLIC_ADMIN_SURFACES};
use crate::server::*;

const ADMIN_SURFACES: &[ListenerSurface] = &[ListenerSurface::Public, ListenerSurface::Admin];
const OPS_READ_CLUSTER_MIDDLEWARE: &[RouteMiddleware] = &[
    RouteMiddleware::CorsPreflight,
    RouteMiddleware::ListenerSurfaceGate,
    RouteMiddleware::AuthGate,
    RouteMiddleware::QuotaGate,
    RouteMiddleware::OpsPolicy("ops:read:cluster"),
];

const BLOCK3_OPS_READ: RouteGroupDefaults = RouteGroupDefaults {
    family: "ops",
    audience: RouteAudience::Operator,
    auth: RouteAuth::OpsCapability("ops:read:cluster"),
    surfaces: PUBLIC_ADMIN_SURFACES,
    stability: RouteStability::Stable,
    middlewares: OPS_READ_CLUSTER_MIDDLEWARE,
};

const BLOCK3_ADMIN_MUTATION: RouteGroupDefaults = RouteGroupDefaults {
    family: "admin",
    audience: RouteAudience::Operator,
    auth: RouteAuth::PlatformAdmin,
    surfaces: ADMIN_SURFACES,
    stability: RouteStability::Stable,
    middlewares: ADMIN_TOKEN_MIDDLEWARE,
};

macro_rules! block3_ops_aliases {
    ($method:expr, $pattern:expr) => {
        &[RouteAlias::canonical(
            $method,
            $pattern,
            "canonical v1 ops cluster block3 path",
        )]
    };
}

macro_rules! block3_admin_aliases {
    ($method:expr, $pattern:expr) => {
        &[RouteAlias::canonical(
            $method,
            $pattern,
            "canonical v1 admin cluster block3 path",
        )]
    };
}

const BLOCK3_OPS_READ_ROUTES: &[RouteEntry] = &[
    RouteEntry::with_aliases(
        "ops.cluster.protocol",
        RouteMethod::Get,
        "/cluster/protocol",
        block3_ops_aliases!(RouteMethod::Get, "/v1/ops/cluster/protocol"),
        ops_cluster_protocol,
    ),
    RouteEntry::with_aliases(
        "ops.cluster.multi_raft.status",
        RouteMethod::Get,
        "/cluster/multi-raft",
        block3_ops_aliases!(RouteMethod::Get, "/v1/ops/cluster/multi-raft"),
        ops_cluster_multi_raft_status,
    ),
    RouteEntry::with_aliases(
        "ops.cluster.changefeeds.list",
        RouteMethod::Get,
        "/cluster/changefeeds",
        block3_ops_aliases!(RouteMethod::Get, "/v1/ops/cluster/changefeeds"),
        ops_cluster_changefeeds_list,
    ),
    RouteEntry::with_aliases(
        "ops.cluster.changefeeds.events",
        RouteMethod::Get,
        "/cluster/changefeeds/:job_id/events",
        block3_ops_aliases!(
            RouteMethod::Get,
            "/v1/ops/cluster/changefeeds/:job_id/events"
        ),
        ops_cluster_changefeeds_events,
    ),
];

const BLOCK3_ADMIN_MUTATION_ROUTES: &[RouteEntry] = &[
    RouteEntry::with_aliases(
        "admin.cluster.multi_raft.propose",
        RouteMethod::Post,
        "/cluster/multi-raft/propose",
        block3_admin_aliases!(RouteMethod::Post, "/v1/admin/cluster/multi-raft/propose"),
        admin_cluster_multi_raft_propose,
    ),
    RouteEntry::with_aliases(
        "admin.cluster.multi_raft.transfer_leader",
        RouteMethod::Post,
        "/cluster/multi-raft/transfer-leader",
        block3_admin_aliases!(
            RouteMethod::Post,
            "/v1/admin/cluster/multi-raft/transfer-leader"
        ),
        admin_cluster_multi_raft_transfer_leader,
    ),
    RouteEntry::with_aliases(
        "admin.cluster.changefeeds.create",
        RouteMethod::Post,
        "/cluster/changefeeds",
        block3_admin_aliases!(RouteMethod::Post, "/v1/admin/cluster/changefeeds"),
        admin_cluster_changefeeds_create,
    ),
    RouteEntry::with_aliases(
        "admin.cluster.changefeeds.pause",
        RouteMethod::Post,
        "/cluster/changefeeds/:job_id/pause",
        block3_admin_aliases!(
            RouteMethod::Post,
            "/v1/admin/cluster/changefeeds/:job_id/pause"
        ),
        admin_cluster_changefeeds_pause,
    ),
    RouteEntry::with_aliases(
        "admin.cluster.changefeeds.resume",
        RouteMethod::Post,
        "/cluster/changefeeds/:job_id/resume",
        block3_admin_aliases!(
            RouteMethod::Post,
            "/v1/admin/cluster/changefeeds/:job_id/resume"
        ),
        admin_cluster_changefeeds_resume,
    ),
    RouteEntry::with_aliases(
        "admin.cluster.changefeeds.cancel",
        RouteMethod::Post,
        "/cluster/changefeeds/:job_id/cancel",
        block3_admin_aliases!(
            RouteMethod::Post,
            "/v1/admin/cluster/changefeeds/:job_id/cancel"
        ),
        admin_cluster_changefeeds_cancel,
    ),
    RouteEntry::with_aliases(
        "admin.cluster.ranges.merge",
        RouteMethod::Post,
        "/cluster/ranges/merge",
        block3_admin_aliases!(RouteMethod::Post, "/v1/admin/cluster/ranges/merge"),
        admin_cluster_ranges_merge,
    ),
    RouteEntry::with_aliases(
        "admin.cluster.ranges.split",
        RouteMethod::Post,
        "/cluster/ranges/split",
        block3_admin_aliases!(RouteMethod::Post, "/v1/admin/cluster/ranges/split"),
        admin_cluster_ranges_split,
    ),
];

pub(crate) fn register(registry: &mut RouteRegistry) {
    registry.routes(BLOCK3_OPS_READ, BLOCK3_OPS_READ_ROUTES);
    registry.routes(BLOCK3_ADMIN_MUTATION, BLOCK3_ADMIN_MUTATION_ROUTES);
}

fn block3_json_response<T: serde::Serialize>(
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

fn cluster_unavailable_response() -> HttpResponse {
    json_error_code(
        503,
        "cluster_unavailable",
        "sharded cluster coordinator is not active on this node",
    )
}

fn map_changefeed_control_error(err: ChangefeedControlError) -> HttpResponse {
    match err {
        ChangefeedControlError::NotFound(job_id) => json_error_code(
            404,
            "changefeed_not_found",
            format!("changefeed job '{job_id}' was not found"),
        ),
        ChangefeedControlError::AlreadyTerminal { .. } => {
            json_error_code(409, "changefeed_already_terminal", err.to_string())
        }
        ChangefeedControlError::NotLeaderOrNoLease => {
            json_error_code(503, "cluster_leader_unavailable", err.to_string())
        }
        ChangefeedControlError::PersistenceFailed(msg) => {
            let status = if msg.contains("not control leader")
                || msg.contains("lease")
                || msg.contains("unavailable")
            {
                503
            } else {
                500
            };
            json_error_code(status, "changefeed_control_failed", msg)
        }
    }
}

#[derive(Debug, Deserialize)]
struct ChangefeedCreateBody {
    collections: Vec<String>,
    #[serde(default)]
    sink: ChangefeedSinkKind,
    #[serde(default)]
    start_hlc: Option<ChangefeedHlc>,
    #[serde(default)]
    start_from_now: bool,
    #[serde(default)]
    resolved_interval_ms: Option<u64>,
    #[serde(default)]
    include_before: bool,
    #[serde(default)]
    max_batch_rows: Option<usize>,
}

#[derive(Debug, Deserialize)]
struct MultiRaftProposeBody {
    collection: String,
    range_id: u64,
    key: String,
    #[serde(default)]
    payload: String,
}

#[derive(Debug, Deserialize)]
struct MultiRaftTransferLeaderBody {
    collection: String,
    range_id: u64,
    target_node_id: String,
}

#[derive(Debug, Deserialize)]
struct RangeMergeBody {
    collection: String,
    left_range_id: u64,
    right_range_id: u64,
}

#[derive(Debug, Deserialize)]
struct RangeSplitBody {
    collection: String,
    range_id: u64,
    #[serde(default)]
    target_replica_id: Option<String>,
}

fn ops_cluster_protocol(server: &RedDBServer, _req: &RouteRequest<'_>) -> Option<HttpResponse> {
    let Some(coord) = server.runtime.cluster_coordinator() else {
        return Some(cluster_unavailable_response());
    };
    let payload = coord.protocol_status_json();
    Some(block3_json_response(
        200,
        &payload,
        "cluster_protocol_serialization_failed",
        "cluster protocol status JSON",
    ))
}

fn ops_cluster_multi_raft_status(
    server: &RedDBServer,
    _req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    let Some(coord) = server.runtime.cluster_coordinator() else {
        return Some(cluster_unavailable_response());
    };
    let payload = coord.multi_raft_status_json();
    Some(block3_json_response(
        200,
        &payload,
        "cluster_multi_raft_serialization_failed",
        "cluster multi-raft status JSON",
    ))
}

fn admin_cluster_multi_raft_propose(
    server: &RedDBServer,
    req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    let body: MultiRaftProposeBody = match serde_json::from_slice(req.body) {
        Ok(parsed) => parsed,
        Err(err) => {
            return Some(json_error_code(
                400,
                "invalid_multi_raft_propose_request",
                format!("invalid JSON body: {err}"),
            ));
        }
    };
    if body.collection.trim().is_empty() || body.range_id == 0 {
        return Some(json_error_code(
            400,
            "invalid_multi_raft_propose_request",
            "multi-raft propose requires non-empty `collection` and `range_id` > 0",
        ));
    }
    let Some(coord) = server.runtime.cluster_coordinator() else {
        return Some(cluster_unavailable_response());
    };
    Some(
        match coord.multi_raft_propose_probe(
            &body.collection,
            body.range_id,
            &body.key,
            &body.payload,
        ) {
            Ok(payload) => block3_json_response(
                200,
                &payload,
                "cluster_multi_raft_serialization_failed",
                "cluster multi-raft propose JSON",
            ),
            Err(msg) => {
                let status = crate::cluster::live_coordinator::classify_block3_error_status(&msg);
                json_error_code(status, "multi_raft_propose_failed", msg)
            }
        },
    )
}

fn admin_cluster_multi_raft_transfer_leader(
    server: &RedDBServer,
    req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    let body: MultiRaftTransferLeaderBody = match serde_json::from_slice(req.body) {
        Ok(parsed) => parsed,
        Err(err) => {
            return Some(json_error_code(
                400,
                "invalid_multi_raft_transfer_request",
                format!("invalid JSON body: {err}"),
            ));
        }
    };
    if body.collection.trim().is_empty()
        || body.range_id == 0
        || body.target_node_id.trim().is_empty()
    {
        return Some(json_error_code(
            400,
            "invalid_multi_raft_transfer_request",
            "multi-raft transfer requires `collection`, `range_id` > 0, and `target_node_id`",
        ));
    }
    let Some(coord) = server.runtime.cluster_coordinator() else {
        return Some(cluster_unavailable_response());
    };
    Some(
        match coord.multi_raft_transfer_leader(
            &body.collection,
            body.range_id,
            &body.target_node_id,
        ) {
            Ok(payload) => block3_json_response(
                200,
                &payload,
                "cluster_multi_raft_serialization_failed",
                "cluster multi-raft transfer JSON",
            ),
            Err(msg) => {
                let status = crate::cluster::live_coordinator::classify_block3_error_status(&msg);
                json_error_code(status, "multi_raft_transfer_failed", msg)
            }
        },
    )
}

fn ops_cluster_changefeeds_list(
    server: &RedDBServer,
    _req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    let Some(coord) = server.runtime.cluster_coordinator() else {
        return Some(cluster_unavailable_response());
    };
    let payload = coord.list_changefeeds_json();
    Some(block3_json_response(
        200,
        &payload,
        "cluster_changefeeds_serialization_failed",
        "cluster changefeeds list JSON",
    ))
}

fn admin_cluster_changefeeds_create(
    server: &RedDBServer,
    req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    let body: ChangefeedCreateBody = match serde_json::from_slice(req.body) {
        Ok(parsed) => parsed,
        Err(err) => {
            return Some(json_error_code(
                400,
                "invalid_changefeed_request",
                format!("invalid JSON body: {err}"),
            ));
        }
    };
    let raw_spec = ChangefeedSpec {
        collections: body.collections,
        sink: body.sink,
        start_hlc: body.start_hlc.unwrap_or(ChangefeedHlc::ZERO),
        resolved_interval_ms: body
            .resolved_interval_ms
            .unwrap_or(DEFAULT_CHANGEFEED_RESOLVED_INTERVAL_MS),
        include_before: body.include_before,
        max_batch_rows: body
            .max_batch_rows
            .unwrap_or(DEFAULT_CHANGEFEED_MAX_BATCH_ROWS),
    };
    let spec = match raw_spec.normalized() {
        Ok(valid) => valid,
        Err(msg) => return Some(json_error_code(400, "invalid_changefeed_request", msg)),
    };
    let Some(coord) = server.runtime.cluster_coordinator() else {
        return Some(cluster_unavailable_response());
    };
    Some(
        match coord.create_changefeed_with_options(spec, body.start_from_now) {
            Ok(payload) => block3_json_response(
                201,
                &payload,
                "cluster_changefeed_serialization_failed",
                "cluster changefeed create JSON",
            ),
            Err(msg) => {
                let status =
                    crate::cluster::live_coordinator::classify_changefeed_create_error_status(&msg);
                json_error_code(status, "cluster_changefeed_create_failed", msg)
            }
        },
    )
}

fn ops_cluster_changefeeds_events(
    server: &RedDBServer,
    req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    let job_id = req.matched.params.get("job_id")?;
    let trimmed = job_id.trim();
    if trimmed.is_empty() {
        return Some(json_error_code(
            400,
            "invalid_changefeed_job_id",
            "changefeed job_id must not be empty",
        ));
    }
    let after_seq = match req.query.get("after_seq") {
        Some(raw) => match raw.trim().parse::<u64>() {
            Ok(val) => val,
            Err(_) => {
                return Some(json_error_code(
                    400,
                    "invalid_changefeed_events_query",
                    "query parameter `after_seq` must be a non-negative integer",
                ));
            }
        },
        None => 0,
    };
    let limit = match req.query.get("limit") {
        Some(raw) => match raw.trim().parse::<usize>() {
            Ok(val) if val > 0 => val,
            _ => {
                return Some(json_error_code(
                    400,
                    "invalid_changefeed_events_query",
                    "query parameter `limit` must be a positive integer",
                ));
            }
        },
        None => DEFAULT_POLL_EVENTS_LIMIT,
    };
    let Some(coord) = server.runtime.cluster_coordinator() else {
        return Some(cluster_unavailable_response());
    };
    Some(
        match coord.poll_changefeed_events_json(trimmed, after_seq, limit) {
            Ok(payload) => block3_json_response(
                200,
                &payload,
                "cluster_changefeed_serialization_failed",
                "cluster changefeed events JSON",
            ),
            Err(err) => map_changefeed_control_error(err),
        },
    )
}

fn admin_cluster_changefeeds_pause(
    server: &RedDBServer,
    req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    let job_id = req.matched.params.get("job_id")?.trim();
    if job_id.is_empty() {
        return Some(json_error_code(
            400,
            "invalid_changefeed_job_id",
            "changefeed job_id must not be empty",
        ));
    }
    let Some(coord) = server.runtime.cluster_coordinator() else {
        return Some(cluster_unavailable_response());
    };
    Some(match coord.pause_changefeed(job_id) {
        Ok(payload) => block3_json_response(
            200,
            &payload,
            "cluster_changefeed_serialization_failed",
            "cluster changefeed pause JSON",
        ),
        Err(err) => map_changefeed_control_error(err),
    })
}

fn admin_cluster_changefeeds_resume(
    server: &RedDBServer,
    req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    let job_id = req.matched.params.get("job_id")?.trim();
    if job_id.is_empty() {
        return Some(json_error_code(
            400,
            "invalid_changefeed_job_id",
            "changefeed job_id must not be empty",
        ));
    }
    let Some(coord) = server.runtime.cluster_coordinator() else {
        return Some(cluster_unavailable_response());
    };
    Some(match coord.resume_changefeed(job_id) {
        Ok(payload) => block3_json_response(
            200,
            &payload,
            "cluster_changefeed_serialization_failed",
            "cluster changefeed resume JSON",
        ),
        Err(err) => map_changefeed_control_error(err),
    })
}

fn admin_cluster_changefeeds_cancel(
    server: &RedDBServer,
    req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    let job_id = req.matched.params.get("job_id")?.trim();
    if job_id.is_empty() {
        return Some(json_error_code(
            400,
            "invalid_changefeed_job_id",
            "changefeed job_id must not be empty",
        ));
    }
    let Some(coord) = server.runtime.cluster_coordinator() else {
        return Some(cluster_unavailable_response());
    };
    Some(match coord.cancel_changefeed(job_id) {
        Ok(payload) => block3_json_response(
            200,
            &payload,
            "cluster_changefeed_serialization_failed",
            "cluster changefeed cancel JSON",
        ),
        Err(err) => map_changefeed_control_error(err),
    })
}

fn admin_cluster_ranges_merge(
    server: &RedDBServer,
    req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    let body: RangeMergeBody = match serde_json::from_slice(req.body) {
        Ok(parsed) => parsed,
        Err(err) => {
            return Some(json_error_code(
                400,
                "invalid_range_merge_request",
                format!("invalid JSON body: {err}"),
            ));
        }
    };
    let collection = body.collection.trim();
    if collection.is_empty() || body.left_range_id == 0 || body.right_range_id == 0 {
        return Some(json_error_code(
            400,
            "invalid_range_merge_request",
            "range merge requires `collection`, `left_range_id` > 0, and `right_range_id` > 0",
        ));
    }
    let Some(coord) = server.runtime.cluster_coordinator() else {
        return Some(cluster_unavailable_response());
    };
    Some(
        match coord.merge_ranges_online_blocking(
            collection,
            body.left_range_id,
            body.right_range_id,
        ) {
            Ok(payload) => block3_json_response(
                200,
                &payload,
                "cluster_range_merge_serialization_failed",
                "cluster range merge JSON",
            ),
            Err(err) => {
                let msg = err.to_string();
                let status = crate::cluster::live_coordinator::classify_block3_error_status(&msg);
                json_error_code(status, "cluster_range_merge_failed", msg)
            }
        },
    )
}

fn admin_cluster_ranges_split(
    server: &RedDBServer,
    req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    let body: RangeSplitBody = match serde_json::from_slice(req.body) {
        Ok(parsed) => parsed,
        Err(err) => {
            return Some(json_error_code(
                400,
                "invalid_range_split_request",
                format!("invalid JSON body: {err}"),
            ));
        }
    };
    let collection = body.collection.trim();
    if collection.is_empty() || body.range_id == 0 {
        return Some(json_error_code(
            400,
            "invalid_range_split_request",
            "range split requires `collection` and `range_id` > 0",
        ));
    }
    let Some(coord) = server.runtime.cluster_coordinator() else {
        return Some(cluster_unavailable_response());
    };
    Some(
        match coord.split_range_online_blocking(
            collection,
            body.range_id,
            body.target_replica_id.as_deref(),
        ) {
            Ok((retained, moved)) => block3_json_response(
                200,
                &serde_json::json!({
                    "ok": true,
                    "retained": retained,
                    "moved": moved,
                }),
                "cluster_range_split_serialization_failed",
                "cluster range split JSON",
            ),
            Err(err) => {
                let msg = err.to_string();
                let status = crate::cluster::live_coordinator::classify_block3_error_status(&msg);
                json_error_code(status, "cluster_range_split_failed", msg)
            }
        },
    )
}

#[cfg(test)]
mod block3_route_tests {
    use super::{
        RouteAuth, RouteMethod, ADMIN_SURFACES, ADMIN_TOKEN_MIDDLEWARE, OPS_READ_CLUSTER_MIDDLEWARE,
    };
    use crate::auth::enforcement_mode::PolicyEnforcementMode;
    use crate::auth::policies::Policy;
    use crate::auth::store::PrincipalRef;
    use crate::auth::{AuthConfig, AuthStore, Role, UserId};
    use crate::server::transport::HttpRequest;
    use crate::server::RedDBServer;
    use crate::RedDBRuntime;
    use std::collections::BTreeMap;
    use std::sync::Arc;

    fn req(
        method: &str,
        path: &str,
        query: BTreeMap<String, String>,
        body: &[u8],
        token: Option<&str>,
    ) -> HttpRequest {
        let mut headers = BTreeMap::new();
        if let Some(tok) = token {
            headers.insert("authorization".to_owned(), format!("Bearer {tok}"));
        }
        HttpRequest {
            method: method.to_owned(),
            path: path.to_owned(),
            query,
            headers,
            body: body.to_vec(),
        }
    }

    fn parse_json(body: &[u8]) -> serde_json::Value {
        serde_json::from_slice(body).expect("valid JSON response")
    }

    struct EnvGuard {
        key: &'static str,
        previous: Option<std::ffi::OsString>,
    }

    impl EnvGuard {
        fn unset(key: &'static str) -> Self {
            let previous = std::env::var_os(key);
            std::env::remove_var(key);
            Self { key, previous }
        }
    }

    impl Drop for EnvGuard {
        fn drop(&mut self) {
            match self.previous.take() {
                Some(val) => std::env::set_var(self.key, val),
                None => std::env::remove_var(self.key),
            }
        }
    }

    #[test]
    fn block3_routes_are_registered_with_v1_aliases_and_auth() {
        let catalog = crate::server::discovered_route_catalog();

        for (id, pattern, v1_alias) in [
            (
                "ops.cluster.protocol",
                "/cluster/protocol",
                "/v1/ops/cluster/protocol",
            ),
            (
                "ops.cluster.multi_raft.status",
                "/cluster/multi-raft",
                "/v1/ops/cluster/multi-raft",
            ),
            (
                "ops.cluster.changefeeds.list",
                "/cluster/changefeeds",
                "/v1/ops/cluster/changefeeds",
            ),
            (
                "ops.cluster.changefeeds.events",
                "/cluster/changefeeds/:job_id/events",
                "/v1/ops/cluster/changefeeds/cf-1/events",
            ),
        ] {
            let cmd = catalog
                .command(id)
                .unwrap_or_else(|| panic!("missing route {id}"));
            assert_eq!(cmd.method, RouteMethod::Get);
            assert_eq!(cmd.pattern, pattern);
            assert_eq!(cmd.auth, RouteAuth::OpsCapability("ops:read:cluster"));
            assert_eq!(cmd.middlewares, OPS_READ_CLUSTER_MIDDLEWARE);
            assert!(catalog.resolve_alias(RouteMethod::Get, v1_alias).is_some());
        }

        for (id, pattern, v1_alias) in [
            (
                "admin.cluster.multi_raft.propose",
                "/cluster/multi-raft/propose",
                "/v1/admin/cluster/multi-raft/propose",
            ),
            (
                "admin.cluster.multi_raft.transfer_leader",
                "/cluster/multi-raft/transfer-leader",
                "/v1/admin/cluster/multi-raft/transfer-leader",
            ),
            (
                "admin.cluster.changefeeds.create",
                "/cluster/changefeeds",
                "/v1/admin/cluster/changefeeds",
            ),
            (
                "admin.cluster.changefeeds.pause",
                "/cluster/changefeeds/:job_id/pause",
                "/v1/admin/cluster/changefeeds/cf-1/pause",
            ),
            (
                "admin.cluster.changefeeds.resume",
                "/cluster/changefeeds/:job_id/resume",
                "/v1/admin/cluster/changefeeds/cf-1/resume",
            ),
            (
                "admin.cluster.changefeeds.cancel",
                "/cluster/changefeeds/:job_id/cancel",
                "/v1/admin/cluster/changefeeds/cf-1/cancel",
            ),
            (
                "admin.cluster.ranges.merge",
                "/cluster/ranges/merge",
                "/v1/admin/cluster/ranges/merge",
            ),
            (
                "admin.cluster.ranges.split",
                "/cluster/ranges/split",
                "/v1/admin/cluster/ranges/split",
            ),
        ] {
            let cmd = catalog
                .command(id)
                .unwrap_or_else(|| panic!("missing route {id}"));
            assert_eq!(cmd.method, RouteMethod::Post);
            assert_eq!(cmd.pattern, pattern);
            assert_eq!(cmd.auth, RouteAuth::PlatformAdmin);
            assert_eq!(cmd.surfaces, ADMIN_SURFACES);
            assert_eq!(cmd.middlewares, ADMIN_TOKEN_MIDDLEWARE);
            assert!(catalog.resolve_alias(RouteMethod::Post, v1_alias).is_some());
        }
    }

    #[test]
    fn block3_routes_validate_inputs_and_return_503_when_standalone() {
        let _lock = crate::server::RED_ADMIN_TOKEN_ENV_LOCK
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        let _token = EnvGuard::unset("RED_ADMIN_TOKEN");
        let _token_file = EnvGuard::unset("RED_ADMIN_TOKEN_FILE");
        let runtime = RedDBRuntime::in_memory().expect("in-memory runtime");
        let server = RedDBServer::new(runtime);

        for path in [
            "/cluster/protocol",
            "/v1/ops/cluster/protocol",
            "/cluster/multi-raft",
            "/v1/ops/cluster/multi-raft",
            "/cluster/changefeeds",
            "/v1/ops/cluster/changefeeds",
            "/cluster/changefeeds/cf-1/events",
            "/v1/ops/cluster/changefeeds/cf-1/events",
        ] {
            let resp = server.route(req("GET", path, BTreeMap::new(), b"", None));
            assert_eq!(resp.status, 503, "standalone GET {path}");
        }

        let bad_merge = server.route(req(
            "POST",
            "/cluster/ranges/merge",
            BTreeMap::new(),
            br#"{"collection":"","left_range_id":0,"right_range_id":0}"#,
            None,
        ));
        assert_eq!(bad_merge.status, 400);

        let standalone_merge = server.route(req(
            "POST",
            "/v1/admin/cluster/ranges/merge",
            BTreeMap::new(),
            br#"{"collection":"orders","left_range_id":1,"right_range_id":2}"#,
            None,
        ));
        assert_eq!(standalone_merge.status, 503);

        let bad_cf = server.route(req(
            "POST",
            "/cluster/changefeeds",
            BTreeMap::new(),
            br#"{"collections":[]}"#,
            None,
        ));
        assert_eq!(bad_cf.status, 400);

        let standalone_cf = server.route(req(
            "POST",
            "/v1/admin/cluster/changefeeds",
            BTreeMap::new(),
            br#"{"collections":["orders"]}"#,
            None,
        ));
        assert_eq!(standalone_cf.status, 503);
    }

    #[test]
    fn block3_ops_routes_enforce_rbac_policy_resources() {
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
        auth.create_user("ops_viewer", "pw", Role::Read)
            .expect("create ops_viewer");
        let policy = Policy::from_json_str(
            r#"{"id":"p_cluster_b3","version":1,"statements":[{"effect":"allow","actions":["ops:read:cluster"],"resources":["ops:cluster-protocol","ops:cluster-multi-raft","ops:cluster-changefeeds"]}]}"#,
        )
        .expect("parse policy");
        auth.put_policy(policy).expect("put policy");
        auth.attach_policy(
            PrincipalRef::User(UserId::platform("ops_viewer")),
            "p_cluster_b3",
        )
        .expect("attach policy");
        auth.set_enforcement_mode(PolicyEnforcementMode::PolicyOnly);
        runtime.set_auth_store(Arc::clone(&auth));
        let server = RedDBServer::new(runtime).with_auth(Arc::clone(&auth));
        let denied_tok = auth.authenticate("no_cap", "pw").expect("login").token;
        let allowed_tok = auth.authenticate("ops_viewer", "pw").expect("login").token;

        for (path, expected_resource) in [
            ("/cluster/protocol", "cluster-protocol"),
            ("/cluster/multi-raft", "cluster-multi-raft"),
            ("/cluster/changefeeds", "cluster-changefeeds"),
            ("/cluster/changefeeds/cf-1/events", "cluster-changefeeds"),
        ] {
            let denied = server.route(req("GET", path, BTreeMap::new(), b"", Some(&denied_tok)));
            assert_eq!(denied.status, 403, "denied GET {path}");
            assert_eq!(
                parse_json(&denied.body)
                    .get("resource")
                    .and_then(|r| r.get("name"))
                    .and_then(serde_json::Value::as_str),
                Some(expected_resource)
            );
            let allowed = server.route(req("GET", path, BTreeMap::new(), b"", Some(&allowed_tok)));
            assert_eq!(allowed.status, 503, "allowed standalone GET {path}");
        }
    }
}
