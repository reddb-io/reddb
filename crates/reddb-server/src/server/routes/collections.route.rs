use crate::server::route_catalog::{
    ListenerSurface, RouteAlias, RouteAudience, RouteAuth, RouteEntry, RouteGroupDefaults,
    RouteMethod, RouteRegistry, RouteRequest, RouteStability,
};
use crate::server::routes::common::{PUBLIC_ADMIN_SURFACES, STANDARD_MIDDLEWARE};
use crate::server::*;

const COLLECTIONS_SURFACES: &[ListenerSurface] = &[ListenerSurface::Public];

// Collections / entities data-plane routes. The legacy dispatcher served
// these from the untyped `/collections/*`, `/entities/*` and top-level
// (`/export`, `/exports`, `/checkpoint`, `/indexes/rebuild`) arms —
// authenticated user, public listener only, quota-gated, no ops policy;
// per-collection IAM is enforced inline in the id dispatch exactly as the
// legacy arms did via `check_collection_http_policy`. The discovered group
// reproduces that surface/auth/middleware shape.
const COLLECTIONS_USER: RouteGroupDefaults = RouteGroupDefaults {
    family: "collections",
    audience: RouteAudience::Client,
    auth: RouteAuth::UserRequired,
    surfaces: COLLECTIONS_SURFACES,
    stability: RouteStability::Stable,
    middlewares: STANDARD_MIDDLEWARE,
};

const PUBLICATION_ROUTES: &[RouteEntry] = route_table! {
    Get "/collections/:collection/rest-publication"
        => admin_rest, "admin.rest.describe", "collections";
    Put "/collections/:collection/rest-publication"
        => admin_rest, "admin.rest.publish", "collections";
    Put "/collections/:collection/rest-publication/visitor"
        => admin_rest, "admin.rest.allow_visitor", "collections";
    Delete "/collections/:collection/rest-publication/visitor"
        => admin_rest, "admin.rest.revoke_visitor", "collections";
};

const COLLECTIONS_ROUTES: &[RouteEntry] = route_table! {
    Any "/rest/v1/*" => rest_collections, "collections.rest", "collections", "/v1/rest/*";
    // Collection-level DDL / listing.
    Get "/collections" => collections_list, "collections.list", "collections";
    Post "/collections" => collections_create, "collections.create", "collections";
    Delete "/collections/:collection" => collections_drop, "collections.drop", "collections";
    // Per-collection reads. (`/exports`, `/export`, `/checkpoint`,
    // `/indexes/rebuild`, `/collections/:collection/indexes` and
    // `/collections/:collection/indexes/rebuild` are already owned by the
    // physical route family — see physical.route.rs — so they are not
    // re-declared here.)
    Get "/collections/:collection/schema"
        => collections_schema, "collections.schema", "collections";
    Get "/collections/:collection/scan" => collections_scan, "collections.scan", "collections";
    Get "/collections/:collection/chain-tip"
        => collections_chain_tip, "collections.chain_tip", "collections";
    // Entity CRUD (`/collections/:collection/entities/:id`).
    Get "/collections/:collection/entities/:id"
        => collections_entities_get, "collections.entities.get", "collections";
    Patch "/collections/:collection/entities/:id"
        => collections_entities_patch, "collections.entities.patch", "collections";
    Put "/collections/:collection/entities/:id"
        => collections_entities_put, "collections.entities.put", "collections";
    Delete "/collections/:collection/entities/:id"
        => collections_entities_delete, "collections.entities.delete", "collections";
    // Integrity / chain admin actions (admin-token gated inside the handler).
    Post "/collections/:collection/verify-chain"
        => collections_verify_chain, "collections.verify_chain", "collections";
    Post "/collections/:collection/clear-integrity-flag"
        => collections_clear_integrity_flag, "collections.clear_integrity_flag", "collections";
    // Tree endpoints.
    Post "/collections/:collection/trees"
        => collections_trees_create, "collections.trees.create", "collections";
    Post "/collections/:collection/trees/:tree/nodes"
        => collections_trees_nodes_insert, "collections.trees.nodes.insert", "collections";
    Post "/collections/:collection/trees/:tree/move"
        => collections_trees_move, "collections.trees.move", "collections";
    Post "/collections/:collection/trees/:tree/validate"
        => collections_trees_validate, "collections.trees.validate", "collections";
    Post "/collections/:collection/trees/:tree/rebalance"
        => collections_trees_rebalance, "collections.trees.rebalance", "collections";
    Delete "/collections/:collection/trees/:tree/nodes/:node"
        => collections_trees_nodes_delete, "collections.trees.nodes.delete", "collections";
    Delete "/collections/:collection/trees/:tree"
        => collections_trees_drop, "collections.trees.drop", "collections";
    // Bulk create endpoints.
    Post "/collections/:collection/bulk/documents"
        => collections_bulk_documents, "collections.bulk.documents", "collections";
    Post "/collections/:collection/bulk/rows"
        => collections_bulk_rows, "collections.bulk.rows", "collections";
    Post "/collections/:collection/bulk/nodes"
        => collections_bulk_nodes, "collections.bulk.nodes", "collections";
    Post "/collections/:collection/bulk/edges"
        => collections_bulk_edges, "collections.bulk.edges", "collections";
    Post "/collections/:collection/bulk/vectors"
        => collections_bulk_vectors, "collections.bulk.vectors", "collections";
    // Single-item create endpoints.
    Post "/collections/:collection/rows"
        => collections_rows_create, "collections.rows.create", "collections";
    Post "/collections/:collection/batch"
        => collections_batch_insert, "collections.batch.insert", "collections";
    Post "/collections/:collection/nodes"
        => collections_nodes_create, "collections.nodes.create", "collections";
    Post "/collections/:collection/edges"
        => collections_edges_create, "collections.edges.create", "collections";
    Post "/collections/:collection/vectors"
        => collections_vectors_create, "collections.vectors.create", "collections";
    Post "/collections/:collection/documents"
        => collections_documents_create, "collections.documents.create", "collections";
    // Vector search endpoints.
    Post "/collections/:collection/similar"
        => collections_similar, "collections.similar", "collections";
    Post "/collections/:collection/ivf/search"
        => collections_ivf_search, "collections.ivf.search", "collections";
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

// Handlers. Each route above binds one of these by fn pointer, so a
// declared route always has a live handler behind it.

fn admin_rest(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(server.manage_rest_publication(req.matched.params.get("collection")?, req))
}

fn rest_collections(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(server.rest_collections(req))
}

fn collections_list(server: &RedDBServer, _req: &RouteRequest<'_>) -> Option<HttpResponse> {
    let values = server
        .runtime
        .db()
        .collections()
        .into_iter()
        .map(JsonValue::String)
        .collect();
    let mut object = Map::new();
    object.insert("collections".to_string(), JsonValue::Array(values));
    Some(json_response(200, JsonValue::Object(object)))
}

fn collections_create(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(server.handle_create_collection(req.body.to_vec()))
}

fn collections_drop(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    let collection = req.matched.params.get("collection")?;
    Some(server.handle_drop_collection(collection))
}

fn collections_schema(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    let collection = req.matched.params.get("collection")?;
    if let Some(deny) = server.check_collection_http_policy(req.headers, "select", collection) {
        return Some(deny);
    }
    Some(server.handle_describe_collection(collection))
}

fn collections_scan(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    let collection = req.matched.params.get("collection")?;
    if let Some(deny) = server.check_collection_http_policy(req.headers, "select", collection) {
        return Some(deny);
    }
    Some(server.handle_scan(collection, req.query))
}

fn collections_chain_tip(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    let collection = req.matched.params.get("collection")?;
    Some(handle_chain_tip(&server.runtime, collection))
}

fn collections_entities_get(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    let collection = req.matched.params.get("collection")?;
    let id = req.matched.params.get("id")?.parse::<u64>().ok()?;
    if let Some(deny) = server.check_collection_http_policy(req.headers, "select", collection) {
        return Some(deny);
    }
    Some(server.handle_get_entity(collection, id))
}

fn collections_entities_patch(
    server: &RedDBServer,
    req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    let collection = req.matched.params.get("collection")?;
    let id = req.matched.params.get("id")?.parse::<u64>().ok()?;
    if let Some(deny) = server.check_collection_http_policy(req.headers, "update", collection) {
        return Some(deny);
    }
    Some(server.handle_patch_entity(collection, id, req.body.to_vec()))
}

fn collections_entities_put(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    let collection = req.matched.params.get("collection")?;
    let id = req.matched.params.get("id")?.parse::<u64>().ok()?;
    if let Some(deny) = server.check_collection_http_policy(req.headers, "update", collection) {
        return Some(deny);
    }
    Some(server.handle_replace_document(collection, id, req.body.to_vec()))
}

fn collections_entities_delete(
    server: &RedDBServer,
    req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    let collection = req.matched.params.get("collection")?;
    let id = req.matched.params.get("id")?.parse::<u64>().ok()?;
    if let Some(deny) = server.check_collection_http_policy(req.headers, "delete", collection) {
        return Some(deny);
    }
    Some(server.handle_delete_entity(collection, id))
}

fn collections_verify_chain(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    let collection = req.matched.params.get("collection")?;
    if !admin_token_ok(req.headers) {
        return Some(json_error(401, "verify-chain requires admin token"));
    }
    Some(handle_verify_chain(&server.runtime, collection))
}

fn collections_clear_integrity_flag(
    server: &RedDBServer,
    req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    let collection = req.matched.params.get("collection")?;
    if !admin_token_ok(req.headers) {
        return Some(json_error(401, "clear-integrity-flag requires admin token"));
    }
    Some(handle_clear_integrity_flag(&server.runtime, collection))
}

fn collections_trees_create(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    let collection = req.matched.params.get("collection")?;
    Some(server.handle_create_tree(collection, req.body.to_vec()))
}

fn collections_trees_nodes_insert(
    server: &RedDBServer,
    req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    let collection = req.matched.params.get("collection")?;
    let tree = req.matched.params.get("tree")?;
    Some(server.handle_tree_insert_node(collection, tree, req.body.to_vec()))
}

fn collections_trees_move(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    let collection = req.matched.params.get("collection")?;
    let tree = req.matched.params.get("tree")?;
    Some(server.handle_tree_move(collection, tree, req.body.to_vec()))
}

fn collections_trees_validate(
    server: &RedDBServer,
    req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    let collection = req.matched.params.get("collection")?;
    let tree = req.matched.params.get("tree")?;
    Some(server.handle_tree_validate(collection, tree))
}

fn collections_trees_rebalance(
    server: &RedDBServer,
    req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    let collection = req.matched.params.get("collection")?;
    let tree = req.matched.params.get("tree")?;
    Some(server.handle_tree_rebalance(collection, tree, req.body.to_vec()))
}

fn collections_trees_nodes_delete(
    server: &RedDBServer,
    req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    let collection = req.matched.params.get("collection")?;
    let tree = req.matched.params.get("tree")?;
    let node = req.matched.params.get("node")?.parse::<u64>().ok()?;
    Some(server.handle_tree_delete_node(collection, tree, node))
}

fn collections_trees_drop(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    let collection = req.matched.params.get("collection")?;
    let tree = req.matched.params.get("tree")?;
    Some(server.handle_drop_tree(collection, tree))
}

fn collections_bulk_documents(
    server: &RedDBServer,
    req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    let collection = req.matched.params.get("collection")?;
    if let Some(deny) = server.check_collection_http_policy(req.headers, "insert", collection) {
        return Some(deny);
    }
    Some(server.handle_bulk_create(
        collection,
        req.body.to_vec(),
        RedDBServer::handle_create_document,
    ))
}

fn collections_bulk_rows(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    let collection = req.matched.params.get("collection")?;
    if let Some(deny) = server.check_collection_http_policy(req.headers, "insert", collection) {
        return Some(deny);
    }
    Some(server.handle_bulk_create_rows_fast(collection, req.body.to_vec()))
}

fn collections_bulk_nodes(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    let collection = req.matched.params.get("collection")?;
    if let Some(deny) = server.check_collection_http_policy(req.headers, "insert", collection) {
        return Some(deny);
    }
    Some(server.handle_bulk_create(
        collection,
        req.body.to_vec(),
        RedDBServer::handle_create_node,
    ))
}

fn collections_bulk_edges(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    let collection = req.matched.params.get("collection")?;
    if let Some(deny) = server.check_collection_http_policy(req.headers, "insert", collection) {
        return Some(deny);
    }
    Some(server.handle_bulk_create(
        collection,
        req.body.to_vec(),
        RedDBServer::handle_create_edge,
    ))
}

fn collections_bulk_vectors(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    let collection = req.matched.params.get("collection")?;
    if let Some(deny) = server.check_collection_http_policy(req.headers, "insert", collection) {
        return Some(deny);
    }
    Some(server.handle_bulk_create(
        collection,
        req.body.to_vec(),
        RedDBServer::handle_create_vector,
    ))
}

fn collections_rows_create(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    let collection = req.matched.params.get("collection")?;
    if let Some(deny) = server.check_collection_http_policy(req.headers, "insert", collection) {
        return Some(deny);
    }
    Some(server.handle_create_row(collection, req.body.to_vec()))
}

fn collections_batch_insert(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    let collection = req.matched.params.get("collection")?;
    if let Some(deny) = server.check_collection_http_policy(req.headers, "insert", collection) {
        return Some(deny);
    }
    let idempotency_key = req
        .headers
        .get("idempotency-key")
        .map(|value| value.as_str());
    Some(server.handle_batch_insert(collection, req.body.to_vec(), idempotency_key))
}

fn collections_nodes_create(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    let collection = req.matched.params.get("collection")?;
    if let Some(deny) = server.check_collection_http_policy(req.headers, "insert", collection) {
        return Some(deny);
    }
    Some(server.handle_create_node(collection, req.body.to_vec()))
}

fn collections_edges_create(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    let collection = req.matched.params.get("collection")?;
    if let Some(deny) = server.check_collection_http_policy(req.headers, "insert", collection) {
        return Some(deny);
    }
    Some(server.handle_create_edge(collection, req.body.to_vec()))
}

fn collections_vectors_create(
    server: &RedDBServer,
    req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    let collection = req.matched.params.get("collection")?;
    if let Some(deny) = server.check_collection_http_policy(req.headers, "insert", collection) {
        return Some(deny);
    }
    Some(server.handle_create_vector(collection, req.body.to_vec()))
}

fn collections_documents_create(
    server: &RedDBServer,
    req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    let collection = req.matched.params.get("collection")?;
    if let Some(deny) = server.check_collection_http_policy(req.headers, "insert", collection) {
        return Some(deny);
    }
    Some(server.handle_create_document(collection, req.body.to_vec()))
}

fn collections_similar(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    let collection = req.matched.params.get("collection")?;
    Some(server.handle_similar(collection, req.body.to_vec()))
}

fn collections_ivf_search(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    let collection = req.matched.params.get("collection")?;
    Some(server.handle_ivf_search(collection, req.body.to_vec()))
}
