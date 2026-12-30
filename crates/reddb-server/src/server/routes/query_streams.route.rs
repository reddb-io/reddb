use crate::server::route_catalog::{
    RouteAlias, RouteAudience, RouteAuth, RouteEntry, RouteGroupDefaults, RouteMethod,
    RouteMiddleware, RouteRegistry, RouteStability,
};
use crate::server::routes::common::{
    route_entry, PUBLIC_MIDDLEWARE, PUBLIC_SURFACES, STANDARD_MIDDLEWARE,
};
use crate::server::*;

const STREAM_MIDDLEWARE: &[RouteMiddleware] = &[
    RouteMiddleware::CorsPreflight,
    RouteMiddleware::ListenerSurfaceGate,
    RouteMiddleware::AuthGate,
    RouteMiddleware::QuotaGate,
    RouteMiddleware::StreamingSlot,
];

const QUERY_PUBLIC: RouteGroupDefaults = RouteGroupDefaults {
    family: "query",
    audience: RouteAudience::Client,
    auth: RouteAuth::Public,
    surfaces: PUBLIC_SURFACES,
    stability: RouteStability::Stable,
    middlewares: PUBLIC_MIDDLEWARE,
};

const QUERY_USER: RouteGroupDefaults = RouteGroupDefaults {
    family: "query",
    audience: RouteAudience::Client,
    auth: RouteAuth::UserRequired,
    surfaces: PUBLIC_SURFACES,
    stability: RouteStability::Stable,
    middlewares: STANDARD_MIDDLEWARE,
};

const STREAM_USER: RouteGroupDefaults = RouteGroupDefaults {
    family: "streams",
    audience: RouteAudience::Client,
    auth: RouteAuth::UserRequired,
    surfaces: PUBLIC_SURFACES,
    stability: RouteStability::Stable,
    middlewares: STREAM_MIDDLEWARE,
};

const QUERY_PUBLIC_ROUTES: &[RouteEntry] = &[route_entry!(
    "query.contract", Get, "/query", "/v1/query" : "canonical v1 query discovery path",
    |s, _| Some(s.handle_query_contract())
)];

const QUERY_USER_ROUTES: &[RouteEntry] = &[
    route_entry!("query.execute", Post, "/query", "/v1/query" : "canonical v1 query execution path", |s, r| {
        let format = crate::presentation::query_result_toon::QueryResponseFormat::from_http_request(r.headers, r.query);
        Some(s.handle_query_with_http_context(r.body.to_vec(), format, r.headers, r.query))
    }),
    route_entry!("query.explain", Post, "/query/explain", "/v1/query/explain" : "canonical v1 query path", |s, r| Some(s.handle_query_explain(r.body.to_vec()))),
    route_entry!("query.search", Post, "/search", "/v1/query/search" : "canonical v1 query search path", |s, r| Some(s.handle_universal_search(r.body.to_vec()))),
    route_entry!("query.context", Post, "/context", "/v1/query/context" : "canonical v1 query context path", |s, r| Some(s.handle_context_search(r.body.to_vec()))),
    route_entry!("query.text_search", Post, "/text/search", "/v1/query/text/search" : "canonical v1 text search path", |s, r| Some(s.handle_text_search(r.body.to_vec()))),
    route_entry!("query.multimodal_search", Post, "/multimodal/search", "/v1/query/multimodal/search" : "canonical v1 multimodal search path", |s, r| Some(s.handle_multimodal_search(r.body.to_vec()))),
    route_entry!("query.hybrid_search", Post, "/hybrid/search", "/v1/query/hybrid/search" : "canonical v1 hybrid search path", |s, r| Some(s.handle_hybrid_search(r.body.to_vec()))),
];

const STREAM_ROUTES: &[RouteEntry] = &[
    RouteEntry::streaming(
        "streams.input",
        RouteMethod::Post,
        "/streams/input",
        &[RouteAlias::canonical(
            RouteMethod::Post,
            "/v1/streams/input",
            "canonical v1 input stream path",
        )],
    ),
    RouteEntry::streaming(
        "streams.query.output",
        RouteMethod::Post,
        "/query/stream",
        &[RouteAlias::canonical(
            RouteMethod::Post,
            "/v1/query/stream",
            "canonical v1 query stream path",
        )],
    ),
    route_entry!("streams.query.cancel", Post, "/query/stream/cancel", "/v1/query/stream/cancel" : "canonical v1 query stream path", |s, r| {
        let principal = principal_for(r.headers);
        let tenant = s.stream_tenant_for(r.headers);
        Some(s.handle_query_stream_cancel(r.body, &principal, &tenant))
    }),
];

pub(crate) fn register(registry: &mut RouteRegistry) {
    registry.routes(QUERY_PUBLIC, QUERY_PUBLIC_ROUTES);
    registry.routes(QUERY_USER, QUERY_USER_ROUTES);
    registry.routes(STREAM_USER, STREAM_ROUTES);
}
