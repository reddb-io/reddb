use crate::server::route_catalog::{
    ListenerSurface, RouteAlias, RouteAudience, RouteAuth, RouteEntry, RouteGroupDefaults,
    RouteMethod, RouteRegistry, RouteRequest, RouteStability,
};
use crate::server::routes::common::STANDARD_MIDDLEWARE;
use crate::server::*;

const GRAPH_SURFACES: &[ListenerSurface] = &[ListenerSurface::Public];

const GRAPH_USER: RouteGroupDefaults = RouteGroupDefaults {
    family: "graph",
    audience: RouteAudience::Client,
    auth: RouteAuth::UserRequired,
    surfaces: GRAPH_SURFACES,
    stability: RouteStability::Stable,
    middlewares: STANDARD_MIDDLEWARE,
};

const GRAPH_ROUTES: &[RouteEntry] = route_table! {
    Get "/collections/:name/graph/contract" => graph_contract_get, "graph.contract.get", "graph";
    Put "/collections/:name/graph/contract" => graph_contract_put, "graph.contract.put", "graph";
    Post "/graph/neighborhood" => graph_neighborhood, "graph.neighborhood", "graph";
    Post "/graph/traverse" => graph_traverse, "graph.traverse", "graph";
    Post "/graph/shortest-path" => graph_shortest_path, "graph.shortest_path", "graph";
    Post "/graph/analytics/components"
        => graph_analytics_components, "graph.analytics.components", "graph";
    Post "/graph/analytics/centrality"
        => graph_analytics_centrality, "graph.analytics.centrality", "graph";
    Post "/graph/analytics/community"
        => graph_analytics_community, "graph.analytics.community", "graph";
    Post "/graph/analytics/clustering"
        => graph_analytics_clustering, "graph.analytics.clustering", "graph";
    Post "/graph/analytics/pagerank/personalized"
        => graph_analytics_pagerank_personalized, "graph.analytics.pagerank_personalized", "graph";
    Post "/graph/analytics/hits" => graph_analytics_hits, "graph.analytics.hits", "graph";
    Post "/graph/analytics/cycles" => graph_analytics_cycles, "graph.analytics.cycles", "graph";
    Post "/graph/analytics/topological-sort"
        => graph_analytics_topological_sort, "graph.analytics.topological_sort", "graph";
    Post "/graph/analytics/properties"
        => graph_analytics_properties, "graph.analytics.properties", "graph";
    Get "/graph/projections" => graph_projections_list, "graph.projections.list", "graph";
    Post "/graph/projections" => graph_projections_upsert, "graph.projections.upsert", "graph";
    Post "/graph/projections/:name/materialize"
        => graph_projections_materialize, "graph.projections.materialize", "graph";
    Post "/graph/projections/:name/materializing"
        => graph_projections_materializing, "graph.projections.materializing", "graph";
    Post "/graph/projections/:name/fail"
        => graph_projections_fail, "graph.projections.fail", "graph";
    Post "/graph/projections/:name/stale"
        => graph_projections_stale, "graph.projections.stale", "graph";
    Get "/graph/jobs" => graph_jobs_list, "graph.jobs.list", "graph";
    Post "/graph/jobs" => graph_jobs_upsert, "graph.jobs.upsert", "graph";
    Post "/graph/jobs/queue" => graph_jobs_queue, "graph.jobs.queue", "graph";
    Post "/graph/jobs/start" => graph_jobs_start, "graph.jobs.start", "graph";
    Post "/graph/jobs/complete" => graph_jobs_complete, "graph.jobs.complete", "graph";
    Post "/graph/jobs/stale" => graph_jobs_stale, "graph.jobs.stale", "graph";
    Post "/graph/jobs/fail" => graph_jobs_fail, "graph.jobs.fail", "graph";
};

pub(crate) fn register(registry: &mut RouteRegistry) {
    registry.routes(GRAPH_USER, GRAPH_ROUTES);
}

fn graph_contract_get(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    let collection = req.matched.params.get("name")?;
    if let Some(deny) = server.check_collection_http_policy(req.headers, "select", collection) {
        return Some(deny);
    }
    let result = server
        .runtime
        .graph_contract(collection)
        .and_then(|contract| match contract {
            Some(contract) => crate::json::from_str::<JsonValue>(&contract.to_json()?)
                .map_err(|error| crate::RedDBError::Internal(error.to_string())),
            None => Ok(JsonValue::Null),
        });
    Some(match result {
        Ok(value) => json_response(200, value),
        Err(error) => {
            let (status, message) = crate::server::transport::map_runtime_error(&error);
            json_error(status, message)
        }
    })
}

fn graph_contract_put(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    let collection = req.matched.params.get("name")?;
    if let Some(deny) = server.check_collection_http_policy(req.headers, "alter", collection) {
        return Some(deny);
    }
    let result = (|| -> crate::RedDBResult<()> {
        let json = std::str::from_utf8(req.body)
            .map_err(|error| crate::RedDBError::Query(error.to_string()))?;
        let contract = if json.trim() == "null" {
            None
        } else {
            Some(crate::catalog::GraphContract::from_json(json)?)
        };
        server.runtime.set_graph_contract(collection, contract)
    })();
    Some(match result {
        Ok(()) => json_response(200, crate::json::json!({"ok": true})),
        Err(error) => {
            let (status, message) = crate::server::transport::map_runtime_error(&error);
            json_error(status, message)
        }
    })
}

// Handlers. Each route above binds one of these by fn pointer, so a
// declared route always has a live handler behind it.

fn graph_neighborhood(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(server.handle_graph_neighborhood(req.body.to_vec()))
}

fn graph_traverse(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(server.handle_graph_traverse(req.body.to_vec()))
}

fn graph_shortest_path(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(server.handle_graph_shortest_path(req.body.to_vec()))
}

fn graph_analytics_components(
    server: &RedDBServer,
    req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    Some(server.handle_graph_components(req.body.to_vec()))
}

fn graph_analytics_centrality(
    server: &RedDBServer,
    req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    Some(server.handle_graph_centrality(req.body.to_vec()))
}

fn graph_analytics_community(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(server.handle_graph_community(req.body.to_vec()))
}

fn graph_analytics_clustering(
    server: &RedDBServer,
    req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    Some(server.handle_graph_clustering(req.body.to_vec()))
}

fn graph_analytics_pagerank_personalized(
    server: &RedDBServer,
    req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    Some(server.handle_graph_personalized_pagerank(req.body.to_vec()))
}

fn graph_analytics_hits(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(server.handle_graph_hits(req.body.to_vec()))
}

fn graph_analytics_cycles(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(server.handle_graph_cycles(req.body.to_vec()))
}

fn graph_analytics_topological_sort(
    server: &RedDBServer,
    req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    Some(server.handle_graph_topological_sort(req.body.to_vec()))
}

fn graph_analytics_properties(
    server: &RedDBServer,
    req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    Some(server.handle_graph_properties(req.body.to_vec()))
}

fn graph_projections_list(server: &RedDBServer, _req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(match server.runtime.graph_projections() {
        Ok(projections) => json_response(
            200,
            crate::presentation::admin_json::graph_projections_json(&projections),
        ),
        Err(err) => json_error(404, err.to_string()),
    })
}

fn graph_projections_upsert(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(server.handle_graph_projection_upsert(req.body.to_vec()))
}

fn graph_projections_materialize(
    server: &RedDBServer,
    req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    let name = req.matched.params.get("name")?;
    Some(server.materialize_graph_projection_transition(name))
}

fn graph_projections_materializing(
    server: &RedDBServer,
    req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    let name = req.matched.params.get("name")?;
    Some(
        match server
            .admin_use_cases()
            .mark_graph_projection_materializing(name)
        {
            Ok(projection) => json_response(200, graph_projection_json(&projection)),
            Err(err) => json_error(400, err.to_string()),
        },
    )
}

fn graph_projections_fail(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    let name = req.matched.params.get("name")?;
    Some(match server.admin_use_cases().fail_graph_projection(name) {
        Ok(projection) => json_response(200, graph_projection_json(&projection)),
        Err(err) => json_error(400, err.to_string()),
    })
}

fn graph_projections_stale(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    let name = req.matched.params.get("name")?;
    Some(
        match server.admin_use_cases().mark_graph_projection_stale(name) {
            Ok(projection) => json_response(200, graph_projection_json(&projection)),
            Err(err) => json_error(400, err.to_string()),
        },
    )
}

fn graph_jobs_list(server: &RedDBServer, _req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(match server.runtime.analytics_jobs() {
        Ok(jobs) => json_response(
            200,
            crate::presentation::admin_json::analytics_jobs_json(&jobs),
        ),
        Err(err) => json_error(404, err.to_string()),
    })
}

fn graph_jobs_upsert(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(server.handle_analytics_job_upsert(req.body.to_vec()))
}

fn graph_jobs_queue(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(server.handle_analytics_job_queue(req.body.to_vec()))
}

fn graph_jobs_start(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(server.handle_analytics_job_start(req.body.to_vec()))
}

fn graph_jobs_complete(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(server.handle_analytics_job_complete(req.body.to_vec()))
}

fn graph_jobs_stale(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(server.handle_analytics_job_stale(req.body.to_vec()))
}

fn graph_jobs_fail(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(server.handle_analytics_job_fail(req.body.to_vec()))
}
