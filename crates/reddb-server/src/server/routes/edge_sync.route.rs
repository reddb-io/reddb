use crate::server::route_catalog::{
    RouteAudience, RouteAuth, RouteEntry, RouteGroupDefaults, RouteMethod, RouteRegistry,
    RouteRequest, RouteStability,
};
use crate::server::routes::common::{PUBLIC_MIDDLEWARE, PUBLIC_SURFACES, STANDARD_MIDDLEWARE};
use crate::server::*;

const EDGE_PUBLIC: RouteGroupDefaults = RouteGroupDefaults {
    family: "streams",
    audience: RouteAudience::Client,
    auth: RouteAuth::Public,
    surfaces: PUBLIC_SURFACES,
    stability: RouteStability::Stable,
    middlewares: PUBLIC_MIDDLEWARE,
};

const EDGE_STREAM_USER: RouteGroupDefaults = RouteGroupDefaults {
    family: "streams",
    audience: RouteAudience::Client,
    auth: RouteAuth::UserRequired,
    surfaces: PUBLIC_SURFACES,
    stability: RouteStability::Stable,
    middlewares: STANDARD_MIDDLEWARE,
};

const EDGE_INTERNAL_USER: RouteGroupDefaults = RouteGroupDefaults {
    family: "streams",
    audience: RouteAudience::Internal,
    auth: RouteAuth::UserRequired,
    surfaces: PUBLIC_SURFACES,
    stability: RouteStability::Stable,
    middlewares: STANDARD_MIDDLEWARE,
};

const EDGE_PUBLIC_ROUTES: &[RouteEntry] = &[RouteEntry::new(
    "streams.edge.custody_key",
    RouteMethod::Get,
    "/v1/edge/custody-key",
    edge_custody_key,
)];

const EDGE_STREAM_ROUTES: &[RouteEntry] = &[
    RouteEntry::new(
        "streams.edge.status",
        RouteMethod::Get,
        "/v1/edge/streams/:device/:stream/status",
        edge_stream_status,
    ),
    RouteEntry::new(
        "streams.edge.samples",
        RouteMethod::Get,
        "/v1/edge/streams/:device/:stream/samples",
        edge_stream_samples,
    ),
    RouteEntry::new(
        "streams.edge.samples.append",
        RouteMethod::Post,
        "/v1/edge/streams/:device/:stream/samples",
        edge_append_sample,
    ),
    RouteEntry::new(
        "streams.edge.batches",
        RouteMethod::Post,
        "/v1/edge/streams/:device/:stream/batches",
        edge_ingest_batch,
    ),
    RouteEntry::new(
        "streams.edge.relay",
        RouteMethod::Post,
        "/v1/edge/streams/:device/:stream/relay",
        edge_ingest_relay,
    ),
    RouteEntry::new(
        "streams.edge.drain",
        RouteMethod::Post,
        "/v1/edge/streams/:device/:stream/drain",
        edge_drain,
    ),
    RouteEntry::new(
        "streams.edge.samples.put",
        RouteMethod::Put,
        "/v1/edge/streams/:device/:stream/samples",
        edge_reject_cloud_mutation,
    ),
    RouteEntry::new(
        "streams.edge.samples.delete",
        RouteMethod::Delete,
        "/v1/edge/streams/:device/:stream/samples",
        edge_reject_cloud_mutation,
    ),
];

const EDGE_INTERNAL_ROUTES: &[RouteEntry] = &[
    RouteEntry::new(
        "streams.edge.internal.replicate",
        RouteMethod::Post,
        "/v1/edge/internal/streams/:device/:stream/replicate",
        edge_internal_replicate,
    ),
    RouteEntry::new(
        "streams.edge.internal.status",
        RouteMethod::Get,
        "/v1/edge/internal/streams/:device/:stream/status",
        edge_internal_status,
    ),
];

pub(crate) fn register(registry: &mut RouteRegistry) {
    registry.routes(EDGE_PUBLIC, EDGE_PUBLIC_ROUTES);
    registry.routes(EDGE_STREAM_USER, EDGE_STREAM_ROUTES);
    registry.routes(EDGE_INTERNAL_USER, EDGE_INTERNAL_ROUTES);
}

fn edge_custody_key(server: &RedDBServer, _req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(server.handle_edge_custody_key())
}

fn edge_stream_status(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(server.handle_edge_stream_status(req))
}

fn edge_stream_samples(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(server.handle_edge_stream_samples(req))
}

fn edge_append_sample(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(server.handle_sensor_append(req))
}

fn edge_ingest_batch(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(server.handle_edge_ingest_batch(req))
}

fn edge_ingest_relay(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(server.handle_edge_ingest_relay(req))
}

fn edge_drain(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(server.handle_edge_drain(req))
}

fn edge_internal_replicate(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(server.handle_edge_internal_replicate(req))
}

fn edge_internal_status(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(server.handle_edge_internal_status(req))
}

fn edge_reject_cloud_mutation(
    server: &RedDBServer,
    _req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    Some(server.handle_edge_reject_cloud_mutation())
}
