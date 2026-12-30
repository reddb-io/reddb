use crate::server::route_catalog::{
    RouteAudience, RouteAuth, RouteEntry, RouteGroupDefaults, RouteRegistry, RouteRequest,
    RouteStability,
};
use crate::server::routes::common::{
    collection_access_deny, raw_collection_access_deny, routes, PUBLIC_SURFACES,
    STANDARD_MIDDLEWARE,
};
use crate::server::*;
use reddb_rql::ast::PolicyAction;

const LEFTOVERS_USER: RouteGroupDefaults = RouteGroupDefaults {
    family: "leftovers",
    audience: RouteAudience::Internal,
    auth: RouteAuth::UserRequired,
    surfaces: PUBLIC_SURFACES,
    stability: RouteStability::Internal,
    middlewares: STANDARD_MIDDLEWARE,
};

const LEFTOVER_ROUTES: &[RouteEntry] = routes! {
    Get "/" | "root.index" => |s, _| Some(match s.ui_dir() {
        Some(ui_dir) => crate::server::ui_static::serve_bundle_asset(ui_dir, "/")
            .unwrap_or_else(|| s.handle_root_discovery()),
        None => s.handle_root_discovery(),
    }),
    Get "/config" | "config.export" => |s, _| Some(s.handle_config_export()),
    Post "/config" | "config.import" => |s, r| Some(s.handle_config_import(r.body.to_vec())),
    Any "/config/*" | "config.key" => |s, r| s.handle_config_key_route(r.method, r.path, r.body),
    Any "/v1/kv/*" | "keyed.v1.kv" => keyed_v1_kv,
    Any "/v1/config/*" | "keyed.v1.config" => keyed_v1_kv,
    Any "/v1/vault/*" | "keyed.v1.vault" => keyed_v1_kv,
    Any "/collections/:collection/kvs/*" | "kv.dynamic.kvs" => kv_dynamic_kvs,
    Any "/collections/:collection/kv/*" | "kv.dynamic.kv" => kv_dynamic_kvs,
    Any "/logs/:name/:action" | "logs.dynamic" => logs_dynamic,
    Any "/indexes/:name/:action" | "indexes.action" => indexes_action,
    Post "/vectors/cluster" | "vectors.cluster" => |s, r| Some(handlers_vector::handle_vector_cluster(&s.runtime, r.body.to_vec())),
    Post "/serverless/attach" | "serverless.attach" => |s, r| Some(s.handle_serverless_attach(r.body.to_vec())),
    Post "/serverless/warmup" | "serverless.warmup" => |s, r| Some(s.handle_serverless_warmup(r.body.to_vec())),
    Post "/serverless/reclaim" | "serverless.reclaim" => |s, r| Some(s.handle_serverless_reclaim(r.body.to_vec())),
    Post "/tick" | "serverless.tick" => |s, r| Some(s.handle_serverless_reclaim(r.body.to_vec())),
    Get "/physical/native-vector-artifacts/:collection" | "physical.native_vector_artifacts.by_collection" => |s, r| vector_artifact_by_col(s, r, false),
    Post "/physical/native-vector-artifacts/:collection/warmup" | "physical.native_vector_artifacts.by_collection.warmup" => |s, r| vector_artifact_by_col(s, r, true),
};

pub(crate) fn register(registry: &mut RouteRegistry) {
    registry.routes(LEFTOVERS_USER, LEFTOVER_ROUTES);
}

fn keyed_v1_kv(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    server.handle_v1_keyed_route(req.method, req.path, req.query, req.headers, req.body)
}

fn kv_dynamic_kvs(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    server.handle_collection_kv_route(req.method, req.path, req.query, req.headers, req.body)
}

fn logs_dynamic(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    let name = req.matched.params.get("name")?;
    let action = req.matched.params.get("action")?;
    let policy_action = match (req.method, action.as_str()) {
        ("POST", "append") => PolicyAction::Insert,
        ("GET", "query") => PolicyAction::Select,
        ("POST", "retention") => PolicyAction::Delete,
        _ => return Some(json_error(405, "method not allowed for log endpoint")),
    };
    if let Some(deny) = raw_collection_access_deny(server, req, policy_action, name) {
        return Some(deny);
    }
    Some(match policy_action {
        PolicyAction::Insert => {
            handlers_log::handle_log_append(&server.runtime, name, req.body.to_vec())
        }
        PolicyAction::Select => handlers_log::handle_log_query(&server.runtime, name, req.query),
        _ => handlers_log::handle_log_retention(&server.runtime, name),
    })
}

fn indexes_action(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    let name = req.matched.params.get("name")?;
    let action = req.matched.params.get("action")?;
    if let Err(error) = server.runtime.authorize_named_index_maintenance(name) {
        let (status, message) = crate::server::transport::map_runtime_error(&error);
        return Some(json_error(status, message));
    }
    server.handle_index_action_route(req.method, name, action)
}

fn vector_artifact_by_col(
    server: &RedDBServer,
    req: &RouteRequest<'_>,
    warmup: bool,
) -> Option<HttpResponse> {
    let collection = req.matched.params.get("collection")?;
    if let Some(deny) = collection_access_deny(server, req, PolicyAction::Select, collection) {
        return Some(deny);
    }
    let input = InspectNativeArtifactInput {
        collection: collection.to_string(),
        artifact_kind: req.query.get("kind").cloned(),
    };
    let result = if warmup {
        server.native_use_cases().warmup_vector_artifact(input)
    } else {
        server.native_use_cases().inspect_vector_artifact(input)
    };
    Some(match result {
        Ok(artifact) => json_response(
            200,
            crate::presentation::native_state_json::native_vector_artifact_inspection_json(
                &artifact,
            ),
        ),
        Err(err) => json_error(404, err.to_string()),
    })
}
