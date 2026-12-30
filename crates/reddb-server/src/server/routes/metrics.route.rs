use crate::server::route_catalog::{
    RouteAudience, RouteAuth, RouteEntry, RouteGroupDefaults, RouteMiddleware, RouteRegistry,
    RouteStability,
};
use crate::server::routes::common::{
    routes, METRICS_SURFACES, PUBLIC_SURFACES, STANDARD_MIDDLEWARE,
};

const OPS_READ_CLUSTER_MIDDLEWARE: &[RouteMiddleware] = &[
    RouteMiddleware::CorsPreflight,
    RouteMiddleware::ListenerSurfaceGate,
    RouteMiddleware::AuthGate,
    RouteMiddleware::QuotaGate,
    RouteMiddleware::OpsPolicy("ops:read:cluster"),
];

const METRICS_OPERATOR: RouteGroupDefaults = RouteGroupDefaults {
    family: "metrics",
    audience: RouteAudience::Operator,
    auth: RouteAuth::OpsCapability("ops:read:cluster"),
    surfaces: METRICS_SURFACES,
    stability: RouteStability::Stable,
    middlewares: OPS_READ_CLUSTER_MIDDLEWARE,
};

const PROM_COMPAT: RouteGroupDefaults = RouteGroupDefaults {
    family: "prometheus",
    audience: RouteAudience::CompatibilityAdapter,
    auth: RouteAuth::UserRequired,
    surfaces: PUBLIC_SURFACES,
    stability: RouteStability::Compatibility,
    middlewares: STANDARD_MIDDLEWARE,
};

const METRICS_ROUTES: &[RouteEntry] = routes! {
    "canonical v1 operator metrics path";
    Get "/metrics" => "/v1/ops/metrics" | "metrics.scrape" => |s, _| Some(s.metrics_for_probe(crate::runtime::probe_answers::METRICS_WAIT)),
};

const PROMETHEUS_ROUTES: &[RouteEntry] = routes! {
    "explicit Prometheus adapter namespace";
    Get "/api/v1/labels" => "/prometheus/api/v1/labels" | "prometheus.labels.get" => |s, r| Some(s.handle_prometheus_labels(r.headers, r.query, r.matched.params.get("name").map(String::as_str))),
    Get "/api/v1/label/:name/values" => "/prometheus/api/v1/label/:name/values" | "prometheus.label_values.get" => |s, r| Some(s.handle_prometheus_labels(r.headers, r.query, r.matched.params.get("name").map(String::as_str))),
    Get "/api/v1/query" => "/prometheus/api/v1/query" | "prometheus.query.get" => |s, r| Some(s.handle_prometheus_query(r.headers, r.query, None)),
    Post "/api/v1/query" => "/prometheus/api/v1/query" | "prometheus.query.post" => |s, r| Some(s.handle_prometheus_query(r.headers, r.query, Some(r.body.to_vec()))),
    Get "/api/v1/query_range" => "/prometheus/api/v1/query_range" | "prometheus.query_range.get" => |s, r| Some(s.handle_prometheus_query_range(r.headers, r.query, None)),
    Post "/api/v1/query_range" => "/prometheus/api/v1/query_range" | "prometheus.query_range.post" => |s, r| Some(s.handle_prometheus_query_range(r.headers, r.query, Some(r.body.to_vec()))),
    Post "/api/v1/write" => "/prometheus/api/v1/write" | "prometheus.remote_write" => |s, r| Some(s.handle_prometheus_remote_write(r.query, r.headers, r.body.to_vec())),
};

pub(crate) fn register(registry: &mut RouteRegistry) {
    registry.routes(METRICS_OPERATOR, METRICS_ROUTES);
    registry.routes(PROM_COMPAT, PROMETHEUS_ROUTES);
}
