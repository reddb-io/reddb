use crate::server::route_catalog::{
    RouteAudience, RouteAuth, RouteEntry, RouteGroupDefaults, RouteRegistry, RouteStability,
};
use crate::server::routes::common::{
    routes, PUBLIC_MIDDLEWARE, PUBLIC_SURFACES, STANDARD_MIDDLEWARE,
};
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

const EDGE_PUBLIC_ROUTES: &[RouteEntry] = routes! {
    Get "/v1/edge/custody-key" | "streams.edge.custody_key" => |s, _| Some(s.handle_edge_custody_key()),
};

const EDGE_STREAM_ROUTES: &[RouteEntry] = routes! {
    Get "/v1/edge/streams/:device/:stream/status" | "streams.edge.status" => |s, r| Some(s.handle_edge_stream_status(r)),
    Get "/v1/edge/streams/:device/:stream/samples" | "streams.edge.samples" => |s, r| Some(s.handle_edge_stream_samples(r)),
    Post "/v1/edge/streams/:device/:stream/batches" | "streams.edge.batches" => |s, r| Some(s.handle_edge_ingest_batch(r)),
    Post "/v1/edge/streams/:device/:stream/relay" | "streams.edge.relay" => |s, r| Some(s.handle_edge_ingest_relay(r)),
    Put "/v1/edge/streams/:device/:stream/samples" | "streams.edge.samples.put" => |s, _| Some(s.handle_edge_reject_cloud_mutation()),
    Delete "/v1/edge/streams/:device/:stream/samples" | "streams.edge.samples.delete" => |s, _| Some(s.handle_edge_reject_cloud_mutation()),
};

pub(crate) fn register(registry: &mut RouteRegistry) {
    registry.routes(EDGE_PUBLIC, EDGE_PUBLIC_ROUTES);
    registry.routes(EDGE_STREAM_USER, EDGE_STREAM_ROUTES);
}
