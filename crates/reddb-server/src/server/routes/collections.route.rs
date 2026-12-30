use crate::server::route_catalog::{
    RouteAudience, RouteAuth, RouteEntry, RouteGroupDefaults, RouteRegistry, RouteRequest,
    RouteStability,
};
use crate::server::routes::common::{
    collection_access_deny, routes, PUBLIC_ADMIN_SURFACES, PUBLIC_SURFACES, STANDARD_MIDDLEWARE,
};
use crate::server::*;
use reddb_rql::ast::PolicyAction;

const COLLECTIONS_USER: RouteGroupDefaults = RouteGroupDefaults {
    family: "collections",
    audience: RouteAudience::Client,
    auth: RouteAuth::UserRequired,
    surfaces: PUBLIC_SURFACES,
    stability: RouteStability::Stable,
    middlewares: STANDARD_MIDDLEWARE,
};

fn with_col_policy(
    server: &RedDBServer,
    req: &RouteRequest<'_>,
    verb: &str,
    f: impl FnOnce(&str) -> HttpResponse,
) -> Option<HttpResponse> {
    let col = req.matched.params.get("collection")?;
    if let Some(deny) = server.check_collection_http_policy(req.headers, verb, col) {
        return Some(deny);
    }
    Some(f(col))
}

fn with_entity_policy(
    server: &RedDBServer,
    req: &RouteRequest<'_>,
    verb: &str,
    f: impl FnOnce(&str, u64) -> HttpResponse,
) -> Option<HttpResponse> {
    let col = req.matched.params.get("collection")?;
    let id = req.matched.params.get("id")?.parse::<u64>().ok()?;
    if let Some(deny) = server.check_collection_http_policy(req.headers, verb, col) {
        return Some(deny);
    }
    Some(f(col, id))
}

fn with_tree_access(
    server: &RedDBServer,
    req: &RouteRequest<'_>,
    action: PolicyAction,
    f: impl FnOnce(&str, &str) -> HttpResponse,
) -> Option<HttpResponse> {
    let col = req.matched.params.get("collection")?;
    let tree = req.matched.params.get("tree")?;
    if let Some(deny) = collection_access_deny(server, req, action, col) {
        return Some(deny);
    }
    Some(f(col, tree))
}

const PUBLICATION_ROUTES: &[RouteEntry] = routes! {
    "canonical v1 collections path";
    Get "/collections/:collection/rest-publication" => "/v1/collections/:collection/rest-publication" | "admin.rest.describe" => admin_rest,
    Put "/collections/:collection/rest-publication" => "/v1/collections/:collection/rest-publication" | "admin.rest.publish" => admin_rest,
    Put "/collections/:collection/rest-publication/visitor" => "/v1/collections/:collection/rest-publication/visitor" | "admin.rest.allow_visitor" => admin_rest,
    Delete "/collections/:collection/rest-publication/visitor" => "/v1/collections/:collection/rest-publication/visitor" | "admin.rest.revoke_visitor" => admin_rest,
};

const COLLECTIONS_ROUTES: &[RouteEntry] = routes! {
    "canonical v1 collections path";
    Any "/rest/v1/*" => "/v1/rest/*" | "collections.rest" => |s, r| Some(s.rest_collections(r)),
    Get "/collections" => "/v1/collections" | "collections.list" => collections_list,
    Post "/collections" => "/v1/collections" | "collections.create" => |s, r| Some(s.handle_create_collection(r.body.to_vec())),
    Delete "/collections/:collection" => "/v1/collections/:collection" | "collections.drop" => |s, r| Some(s.handle_drop_collection(r.matched.params.get("collection")?)),
    Get "/collections/:collection/schema" => "/v1/collections/:collection/schema" | "collections.schema" => |s, r| with_col_policy(s, r, "select", |c| s.local_collection_read(c, || s.handle_describe_collection(c))),
    Get "/collections/:collection/scan" => "/v1/collections/:collection/scan" | "collections.scan" => |s, r| with_col_policy(s, r, "select", |c| s.local_collection_read(c, || s.handle_scan(c, r.query))),
    Get "/collections/:collection/chain-tip" => "/v1/collections/:collection/chain-tip" | "collections.chain_tip" => collections_chain_tip,
    Get "/collections/:collection/entities/:id" => "/v1/collections/:collection/entities/:id" | "collections.entities.get" => |s, r| with_entity_policy(s, r, "select", |c, id| s.local_collection_read(c, || s.handle_get_entity(c, id))),
    Patch "/collections/:collection/entities/:id" => "/v1/collections/:collection/entities/:id" | "collections.entities.patch" => |s, r| with_entity_policy(s, r, "update", |c, id| s.handle_patch_entity(c, id, r.body.to_vec())),
    Put "/collections/:collection/entities/:id" => "/v1/collections/:collection/entities/:id" | "collections.entities.put" => |s, r| with_entity_policy(s, r, "update", |c, id| s.handle_replace_document(c, id, r.body.to_vec())),
    Delete "/collections/:collection/entities/:id" => "/v1/collections/:collection/entities/:id" | "collections.entities.delete" => |s, r| with_entity_policy(s, r, "delete", |c, id| s.handle_delete_entity(c, id)),
    Post "/collections/:collection/verify-chain" => "/v1/collections/:collection/verify-chain" | "collections.verify_chain" => collections_verify_chain,
    Post "/collections/:collection/clear-integrity-flag" => "/v1/collections/:collection/clear-integrity-flag" | "collections.clear_integrity_flag" => collections_clear_integrity_flag,
    Post "/collections/:collection/trees" => "/v1/collections/:collection/trees" | "collections.trees.create" => |s, r| with_col_policy(s, r, "create", |c| s.handle_create_tree(c, r.body.to_vec())),
    Post "/collections/:collection/trees/:tree/nodes" => "/v1/collections/:collection/trees/:tree/nodes" | "collections.trees.nodes.insert" => |s, r| with_tree_access(s, r, PolicyAction::Insert, |c, t| s.handle_tree_insert_node(c, t, r.body.to_vec())),
    Post "/collections/:collection/trees/:tree/move" => "/v1/collections/:collection/trees/:tree/move" | "collections.trees.move" => |s, r| with_tree_access(s, r, PolicyAction::Update, |c, t| s.handle_tree_move(c, t, r.body.to_vec())),
    Post "/collections/:collection/trees/:tree/validate" => "/v1/collections/:collection/trees/:tree/validate" | "collections.trees.validate" => |s, r| with_tree_access(s, r, PolicyAction::Select, |c, t| s.handle_tree_validate(c, t)),
    Post "/collections/:collection/trees/:tree/rebalance" => "/v1/collections/:collection/trees/:tree/rebalance" | "collections.trees.rebalance" => |s, r| with_tree_access(s, r, PolicyAction::Update, |c, t| s.handle_tree_rebalance(c, t, r.body.to_vec())),
    Delete "/collections/:collection/trees/:tree/nodes/:node" => "/v1/collections/:collection/trees/:tree/nodes/:node" | "collections.trees.nodes.delete" => collections_trees_nodes_delete,
    Delete "/collections/:collection/trees/:tree" => "/v1/collections/:collection/trees/:tree" | "collections.trees.drop" => collections_trees_drop,
    Post "/collections/:collection/bulk/documents" => "/v1/collections/:collection/bulk/documents" | "collections.bulk.documents" => |s, r| with_col_policy(s, r, "insert", |c| s.handle_bulk_create(c, r.body.to_vec(), RedDBServer::handle_create_document)),
    Post "/collections/:collection/bulk/rows" => "/v1/collections/:collection/bulk/rows" | "collections.bulk.rows" => |s, r| with_col_policy(s, r, "insert", |c| s.handle_bulk_create_rows_fast(c, r.body.to_vec())),
    Post "/collections/:collection/bulk/nodes" => "/v1/collections/:collection/bulk/nodes" | "collections.bulk.nodes" => |s, r| with_col_policy(s, r, "insert", |c| s.handle_bulk_create(c, r.body.to_vec(), RedDBServer::handle_create_node)),
    Post "/collections/:collection/bulk/edges" => "/v1/collections/:collection/bulk/edges" | "collections.bulk.edges" => |s, r| with_col_policy(s, r, "insert", |c| s.handle_bulk_create(c, r.body.to_vec(), RedDBServer::handle_create_edge)),
    Post "/collections/:collection/bulk/vectors" => "/v1/collections/:collection/bulk/vectors" | "collections.bulk.vectors" => |s, r| with_col_policy(s, r, "insert", |c| s.handle_bulk_create(c, r.body.to_vec(), RedDBServer::handle_create_vector)),
    Post "/collections/:collection/rows" => "/v1/collections/:collection/rows" | "collections.rows.create" => |s, r| with_col_policy(s, r, "insert", |c| s.handle_create_row(c, r.body.to_vec())),
    Post "/collections/:collection/batch" => "/v1/collections/:collection/batch" | "collections.batch.insert" => |s, r| with_col_policy(s, r, "insert", |c| s.handle_batch_insert(c, r.body.to_vec(), r.headers.get("idempotency-key").map(|v| v.as_str()))),
    Post "/collections/:collection/nodes" => "/v1/collections/:collection/nodes" | "collections.nodes.create" => |s, r| with_col_policy(s, r, "insert", |c| s.handle_create_node(c, r.body.to_vec())),
    Post "/collections/:collection/edges" => "/v1/collections/:collection/edges" | "collections.edges.create" => |s, r| with_col_policy(s, r, "insert", |c| s.handle_create_edge(c, r.body.to_vec())),
    Post "/collections/:collection/vectors" => "/v1/collections/:collection/vectors" | "collections.vectors.create" => |s, r| with_col_policy(s, r, "insert", |c| s.handle_create_vector(c, r.body.to_vec())),
    Post "/collections/:collection/documents" => "/v1/collections/:collection/documents" | "collections.documents.create" => |s, r| with_col_policy(s, r, "insert", |c| s.handle_create_document(c, r.body.to_vec())),
    Post "/collections/:collection/similar" => "/v1/collections/:collection/similar" | "collections.similar" => |s, r| { let c = r.matched.params.get("collection")?; Some(s.local_collection_read(c, || s.handle_similar(c, r.body.to_vec()))) },
    Post "/collections/:collection/ivf/search" => "/v1/collections/:collection/ivf/search" | "collections.ivf.search" => |s, r| { let c = r.matched.params.get("collection")?; Some(s.local_collection_read(c, || s.handle_ivf_search(c, r.body.to_vec()))) },
};

pub(crate) fn register(registry: &mut RouteRegistry) {
    registry.routes(
        RouteGroupDefaults {
            audience: RouteAudience::Operator,
            surfaces: PUBLIC_ADMIN_SURFACES,
            ..COLLECTIONS_USER
        },
        PUBLICATION_ROUTES,
    );
    registry.routes(COLLECTIONS_USER, COLLECTIONS_ROUTES);
}

fn admin_rest(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(server.manage_rest_publication(req.matched.params.get("collection")?, req))
}

fn collections_list(server: &RedDBServer, _req: &RouteRequest<'_>) -> Option<HttpResponse> {
    let hidden = server.runtime.hidden_collections_for_caller();
    let values = server
        .runtime
        .db()
        .collections()
        .into_iter()
        .filter(|name| !hidden.contains(name))
        .map(JsonValue::String)
        .collect();
    Some(json_response(
        200,
        crate::json!({ "collections": JsonValue::Array(values) }),
    ))
}

fn collections_chain_tip(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    let col = req.matched.params.get("collection")?;
    if let Some(deny) = collection_access_deny(server, req, PolicyAction::Select, col) {
        return Some(deny);
    }
    Some(server.local_collection_read(col, || handle_chain_tip(&server.runtime, col)))
}

fn collections_verify_chain(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    let col = req.matched.params.get("collection")?;
    if !admin_token_ok(req.headers) {
        return Some(json_error(401, "verify-chain requires admin token"));
    }
    if read_admin_token().is_none() {
        if let Some(deny) = collection_access_deny(server, req, PolicyAction::Select, col) {
            return Some(deny);
        }
    }
    Some(handle_verify_chain(&server.runtime, col))
}

fn collections_clear_integrity_flag(
    server: &RedDBServer,
    req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    let col = req.matched.params.get("collection")?;
    if !admin_token_ok(req.headers) {
        return Some(json_error(401, "clear-integrity-flag requires admin token"));
    }
    if read_admin_token().is_none() {
        if let Err(error) = server
            .runtime
            .check_server_administrator("clear the integrity flag of a ledger")
        {
            return Some(json_error(403, error.to_string()));
        }
    }
    Some(handle_clear_integrity_flag(&server.runtime, col))
}

fn collections_trees_nodes_delete(
    server: &RedDBServer,
    req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    let node = req.matched.params.get("node")?.parse::<u64>().ok()?;
    with_tree_access(server, req, PolicyAction::Delete, |c, t| {
        server.handle_tree_delete_node(c, t, node)
    })
}

fn collections_trees_drop(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    let col = req.matched.params.get("collection")?;
    let tree = req.matched.params.get("tree")?;
    if let Some(deny) = server.check_collection_http_policy(req.headers, "drop", col) {
        return Some(deny);
    }
    Some(server.handle_drop_tree(col, tree))
}
