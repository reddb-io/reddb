use crate::server::route_catalog::{
    RouteAudience, RouteAuth, RouteEntry, RouteGroupDefaults, RouteRegistry, RouteRequest,
    RouteStability,
};
use crate::server::routes::common::{routes, PUBLIC_SURFACES, STANDARD_MIDDLEWARE};
use crate::server::*;

const GRAPH_USER: RouteGroupDefaults = RouteGroupDefaults {
    family: "graph",
    audience: RouteAudience::Client,
    auth: RouteAuth::UserRequired,
    surfaces: PUBLIC_SURFACES,
    stability: RouteStability::Stable,
    middlewares: STANDARD_MIDDLEWARE,
};

fn projection_transition(
    req: &RouteRequest<'_>,
    op: impl FnOnce(&str) -> RedDBResult<crate::PhysicalGraphProjection>,
) -> Option<HttpResponse> {
    let name = req.matched.params.get("name")?;
    Some(match op(name) {
        Ok(projection) => json_response(200, graph_projection_json(&projection)),
        Err(err) => json_error(400, err.to_string()),
    })
}

const GRAPH_ROUTES: &[RouteEntry] = routes! {
    "canonical v1 graph path";
    Get "/collections/:name/graph/contract" => "/v1/collections/:name/graph/contract" | "graph.contract.get" => graph_contract_get,
    Put "/collections/:name/graph/contract" => "/v1/collections/:name/graph/contract" | "graph.contract.put" => graph_contract_put,
    Post "/graph/neighborhood" => "/v1/graph/neighborhood" | "graph.neighborhood" => |s, r| Some(s.handle_graph_neighborhood(r.body.to_vec())),
    Post "/graph/traverse" => "/v1/graph/traverse" | "graph.traverse" => |s, r| Some(s.handle_graph_traverse(r.body.to_vec())),
    Post "/graph/shortest-path" => "/v1/graph/shortest-path" | "graph.shortest_path" => |s, r| Some(s.handle_graph_shortest_path(r.body.to_vec())),
    Post "/graph/analytics/components" => "/v1/graph/analytics/components" | "graph.analytics.components" => |s, r| Some(s.handle_graph_components(r.body.to_vec())),
    Post "/graph/analytics/centrality" => "/v1/graph/analytics/centrality" | "graph.analytics.centrality" => |s, r| Some(s.handle_graph_centrality(r.body.to_vec())),
    Post "/graph/analytics/community" => "/v1/graph/analytics/community" | "graph.analytics.community" => |s, r| Some(s.handle_graph_community(r.body.to_vec())),
    Post "/graph/analytics/clustering" => "/v1/graph/analytics/clustering" | "graph.analytics.clustering" => |s, r| Some(s.handle_graph_clustering(r.body.to_vec())),
    Post "/graph/analytics/pagerank/personalized" => "/v1/graph/analytics/pagerank/personalized" | "graph.analytics.pagerank_personalized" => |s, r| Some(s.handle_graph_personalized_pagerank(r.body.to_vec())),
    Post "/graph/analytics/hits" => "/v1/graph/analytics/hits" | "graph.analytics.hits" => |s, r| Some(s.handle_graph_hits(r.body.to_vec())),
    Post "/graph/analytics/cycles" => "/v1/graph/analytics/cycles" | "graph.analytics.cycles" => |s, r| Some(s.handle_graph_cycles(r.body.to_vec())),
    Post "/graph/analytics/topological-sort" => "/v1/graph/analytics/topological-sort" | "graph.analytics.topological_sort" => |s, r| Some(s.handle_graph_topological_sort(r.body.to_vec())),
    Post "/graph/analytics/properties" => "/v1/graph/analytics/properties" | "graph.analytics.properties" => |s, r| Some(s.handle_graph_properties(r.body.to_vec())),
    Get "/graph/projections" => "/v1/graph/projections" | "graph.projections.list" => |s, _| Some(json_response(200, crate::presentation::admin_json::graph_projections_json(&s.runtime.catalog_for_caller().declared_graph_projections))),
    Post "/graph/projections" => "/v1/graph/projections" | "graph.projections.upsert" => |s, r| Some(s.handle_graph_projection_upsert(r.body.to_vec())),
    Post "/graph/projections/:name/materialize" => "/v1/graph/projections/:name/materialize" | "graph.projections.materialize" => |s, r| Some(s.materialize_graph_projection_transition(r.matched.params.get("name")?)),
    Post "/graph/projections/:name/materializing" => "/v1/graph/projections/:name/materializing" | "graph.projections.materializing" => |s, r| projection_transition(r, |n| s.admin_use_cases().mark_graph_projection_materializing(n)),
    Post "/graph/projections/:name/fail" => "/v1/graph/projections/:name/fail" | "graph.projections.fail" => |s, r| projection_transition(r, |n| s.admin_use_cases().fail_graph_projection(n)),
    Post "/graph/projections/:name/stale" => "/v1/graph/projections/:name/stale" | "graph.projections.stale" => |s, r| projection_transition(r, |n| s.admin_use_cases().mark_graph_projection_stale(n)),
    Get "/graph/jobs" => "/v1/graph/jobs" | "graph.jobs.list" => |s, _| Some(json_response(200, crate::presentation::admin_json::analytics_jobs_json(&s.runtime.catalog_for_caller().declared_analytics_jobs))),
    Post "/graph/jobs" => "/v1/graph/jobs" | "graph.jobs.upsert" => |s, r| Some(s.handle_analytics_job_upsert(r.body.to_vec())),
    Post "/graph/jobs/queue" => "/v1/graph/jobs/queue" | "graph.jobs.queue" => |s, r| Some(s.handle_analytics_job_queue(r.body.to_vec())),
    Post "/graph/jobs/start" => "/v1/graph/jobs/start" | "graph.jobs.start" => |s, r| Some(s.handle_analytics_job_start(r.body.to_vec())),
    Post "/graph/jobs/complete" => "/v1/graph/jobs/complete" | "graph.jobs.complete" => |s, r| Some(s.handle_analytics_job_complete(r.body.to_vec())),
    Post "/graph/jobs/stale" => "/v1/graph/jobs/stale" | "graph.jobs.stale" => |s, r| Some(s.handle_analytics_job_stale(r.body.to_vec())),
    Post "/graph/jobs/fail" => "/v1/graph/jobs/fail" | "graph.jobs.fail" => |s, r| Some(s.handle_analytics_job_fail(r.body.to_vec())),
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
