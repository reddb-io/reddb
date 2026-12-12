use crate::server::route_catalog::{
    ListenerSurface, RouteAlias, RouteAudience, RouteAuth, RouteEntry, RouteGroupDefaults,
    RouteMethod, RouteRegistry, RouteRequest, RouteStability,
};
use crate::server::routes::common::STANDARD_MIDDLEWARE;
use crate::server::*;

const GEO_SURFACES: &[ListenerSurface] = &[ListenerSurface::Public];

// Geospatial math endpoints. The legacy dispatcher served these from the
// untyped `/geo/*` arms (authenticated user, public listener only,
// quota-gated, no ops policy); the discovered group reproduces that
// surface/auth/middleware shape.
const GEO_USER: RouteGroupDefaults = RouteGroupDefaults {
    family: "geo",
    audience: RouteAudience::Client,
    auth: RouteAuth::UserRequired,
    surfaces: GEO_SURFACES,
    stability: RouteStability::Stable,
    middlewares: STANDARD_MIDDLEWARE,
};

const GEO_ROUTES: &[RouteEntry] = route_table! {
    Post "/geo/distance" => geo_distance, "geo.distance", "geo";
    Post "/geo/bearing" => geo_bearing, "geo.bearing", "geo";
    Post "/geo/midpoint" => geo_midpoint, "geo.midpoint", "geo";
    Post "/geo/destination" => geo_destination, "geo.destination", "geo";
    Post "/geo/bounding-box" => geo_bounding_box, "geo.bounding_box", "geo";
};

pub(crate) fn register(registry: &mut RouteRegistry) {
    registry.routes(GEO_USER, GEO_ROUTES);
}

// Handlers. Each route above binds one of these by fn pointer, so a
// declared route always has a live handler behind it.

fn geo_distance(_server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(handlers_geo::handle_geo_distance(req.body.to_vec()))
}

fn geo_bearing(_server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(handlers_geo::handle_geo_bearing(req.body.to_vec()))
}

fn geo_midpoint(_server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(handlers_geo::handle_geo_midpoint(req.body.to_vec()))
}

fn geo_destination(_server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(handlers_geo::handle_geo_destination(req.body.to_vec()))
}

fn geo_bounding_box(_server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(handlers_geo::handle_geo_bounding_box(req.body.to_vec()))
}
