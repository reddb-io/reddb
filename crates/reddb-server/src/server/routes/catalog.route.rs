use crate::presentation::{admin_json, catalog_json};
use crate::server::route_catalog::{
    ListenerSurface, RouteAlias, RouteAudience, RouteAuth, RouteEntry, RouteGroupDefaults,
    RouteMethod, RouteRegistry, RouteRequest, RouteStability,
};
use crate::server::routes::common::STANDARD_MIDDLEWARE;
use crate::server::*;

const CATALOG_SURFACES: &[ListenerSurface] = &[ListenerSurface::Public];

const CATALOG_USER: RouteGroupDefaults = RouteGroupDefaults {
    family: "catalog",
    audience: RouteAudience::Client,
    auth: RouteAuth::UserRequired,
    surfaces: CATALOG_SURFACES,
    stability: RouteStability::Stable,
    middlewares: STANDARD_MIDDLEWARE,
};

const CATALOG_DEPRECATED: RouteGroupDefaults = RouteGroupDefaults {
    family: "catalog",
    audience: RouteAudience::Client,
    auth: RouteAuth::UserRequired,
    surfaces: CATALOG_SURFACES,
    stability: RouteStability::Deprecated,
    middlewares: STANDARD_MIDDLEWARE,
};

const CATALOG_ROUTES: &[RouteEntry] = route_table! {
    Get "/catalog" => catalog_snapshot, "catalog.snapshot", "catalog";
    Get "/catalog/readiness" => catalog_readiness, "catalog.readiness", "catalog";
    Get "/catalog/attention" => catalog_attention, "catalog.attention", "catalog";
    Get "/catalog/consistency" => catalog_consistency, "catalog.consistency", "catalog";
    Get "/catalog/collections/:name"
        => catalog_collections_metadata, "catalog.collections.metadata", "catalog collection";
};

const DEPRECATED_CATALOG_ROUTES: &[RouteEntry] = route_table! {
    Get "/catalog/collections/readiness"
        => catalog_collections_readiness, "catalog.collections.readiness";
    Get "/catalog/collections/readiness/attention"
        => catalog_collections_readiness_attention, "catalog.collections.readiness_attention";
    Get "/catalog/indexes/declared" => catalog_indexes_declared, "catalog.indexes.declared";
    Get "/catalog/indexes/operational"
        => catalog_indexes_operational, "catalog.indexes.operational";
    Get "/catalog/indexes/status" => catalog_indexes_status, "catalog.indexes.status";
    Get "/catalog/indexes/attention" => catalog_indexes_attention, "catalog.indexes.attention";
    Get "/catalog/graph/projections/declared"
        => catalog_graph_projections_declared, "catalog.graph.projections.declared";
    Get "/catalog/graph/projections/operational"
        => catalog_graph_projections_operational, "catalog.graph.projections.operational";
    Get "/catalog/graph/projections/status"
        => catalog_graph_projections_status, "catalog.graph.projections.status";
    Get "/catalog/graph/projections/attention"
        => catalog_graph_projections_attention, "catalog.graph.projections.attention";
    Get "/catalog/analytics-jobs/declared"
        => catalog_analytics_jobs_declared, "catalog.analytics_jobs.declared";
    Get "/catalog/analytics-jobs/operational"
        => catalog_analytics_jobs_operational, "catalog.analytics_jobs.operational";
    Get "/catalog/analytics-jobs/status"
        => catalog_analytics_jobs_status, "catalog.analytics_jobs.status";
    Get "/catalog/analytics-jobs/attention"
        => catalog_analytics_jobs_attention, "catalog.analytics_jobs.attention";
};

pub(crate) fn register(registry: &mut RouteRegistry) {
    registry.routes(CATALOG_USER, CATALOG_ROUTES);
    registry.routes(CATALOG_DEPRECATED, DEPRECATED_CATALOG_ROUTES);
}

// Handlers. Each route above binds one of these by fn pointer, so a
// declared route always has a live handler behind it.

fn catalog_readiness(server: &RedDBServer, _req: &RouteRequest<'_>) -> Option<HttpResponse> {
    let native = server.native_use_cases();
    let health = native.health();
    let readiness = native.readiness_from_health(&health);
    let authority = native.physical_authority_status();
    Some(json_response(
        200,
        crate::presentation::ops_json::catalog_readiness_json(
            readiness.query,
            readiness.write,
            readiness.repair,
            &health,
            &authority,
        ),
    ))
}

fn catalog_snapshot(server: &RedDBServer, _req: &RouteRequest<'_>) -> Option<HttpResponse> {
    let snapshot = server.runtime.catalog();
    let native = server.native_use_cases();
    let health = native.health_from_catalog(&snapshot);
    let readiness = native.readiness_from_health(&health);
    let authority = native.physical_authority_status();
    Some(json_response(
        200,
        crate::presentation::catalog_json::catalog_model_snapshot_with_readiness_json(
            &snapshot,
            crate::presentation::ops_json::catalog_readiness_json(
                readiness.query,
                readiness.write,
                readiness.repair,
                &health,
                &authority,
            ),
        ),
    ))
}

fn catalog_attention(server: &RedDBServer, _req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(json_response(
        200,
        crate::presentation::catalog_json::catalog_attention_summary_json(
            &server.runtime.catalog_attention_summary(),
        ),
    ))
}

fn catalog_consistency(server: &RedDBServer, _req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(json_response(
        200,
        crate::presentation::catalog_json::catalog_consistency_json(
            &server.runtime.catalog_consistency_report(),
        ),
    ))
}

fn catalog_collections_metadata(
    server: &RedDBServer,
    req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    let name = req.matched.params.get("name")?;
    if let Some(deny) = server.check_collection_http_policy(req.headers, "select", name) {
        return Some(deny);
    }
    Some(server.handle_collection_ui_metadata(name, req.headers))
}

fn catalog_collections_readiness(
    server: &RedDBServer,
    _req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    let catalog = server.runtime.catalog();
    Some(deprecated_catalog_response(
        "/catalog/collections/readiness",
        json_response(
            200,
            crate::presentation::catalog_json::catalog_collection_readiness_json(
                &catalog.collections,
            ),
        ),
    ))
}

macro_rules! deprecated_handlers {
    ($($name:ident => $path:literal, $method:ident, $render:path;)*) => {
        route_handlers! {
            $($name(server, _req) => deprecated_catalog_response(
                $path,
                json_response(200, $render(&server.runtime.$method())),
            );)*
        }
    };
}

deprecated_handlers! {
    catalog_collections_readiness_attention => "/catalog/collections/readiness/attention",
        collection_attention, catalog_json::catalog_collection_attention_json;
    catalog_indexes_declared => "/catalog/indexes/declared",
        declared_indexes, admin_json::indexes_json;
    catalog_indexes_operational => "/catalog/indexes/operational",
        indexes, admin_json::indexes_json;
    catalog_indexes_status => "/catalog/indexes/status",
        index_statuses, catalog_json::catalog_index_statuses_json;
    catalog_indexes_attention => "/catalog/indexes/attention",
        index_attention, catalog_json::catalog_index_attention_json;
}

fn catalog_graph_projections_declared(
    server: &RedDBServer,
    _req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    Some(deprecated_catalog_response(
        "/catalog/graph/projections/declared",
        match server.runtime.graph_projections() {
            Ok(projections) => json_response(
                200,
                crate::presentation::admin_json::graph_projections_json(&projections),
            ),
            Err(err) => json_error(404, err.to_string()),
        },
    ))
}

deprecated_handlers! {
    catalog_graph_projections_operational => "/catalog/graph/projections/operational",
        operational_graph_projections, admin_json::graph_projections_json;
    catalog_graph_projections_status => "/catalog/graph/projections/status",
        graph_projection_statuses, catalog_json::catalog_graph_projection_statuses_json;
    catalog_graph_projections_attention => "/catalog/graph/projections/attention",
        graph_projection_attention, catalog_json::catalog_graph_projection_attention_json;
}

fn catalog_analytics_jobs_declared(
    server: &RedDBServer,
    _req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    Some(deprecated_catalog_response(
        "/catalog/analytics-jobs/declared",
        match server.runtime.analytics_jobs() {
            Ok(jobs) => json_response(
                200,
                crate::presentation::admin_json::analytics_jobs_json(&jobs),
            ),
            Err(err) => json_error(404, err.to_string()),
        },
    ))
}

deprecated_handlers! {
    catalog_analytics_jobs_operational => "/catalog/analytics-jobs/operational",
        operational_analytics_jobs, admin_json::analytics_jobs_json;
    catalog_analytics_jobs_status => "/catalog/analytics-jobs/status",
        analytics_job_statuses, catalog_json::catalog_analytics_job_statuses_json;
    catalog_analytics_jobs_attention => "/catalog/analytics-jobs/attention",
        analytics_job_attention, catalog_json::catalog_analytics_job_attention_json;
}
