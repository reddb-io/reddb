use crate::server::route_catalog::{
    RouteAudience, RouteAuth, RouteEntry, RouteGroupDefaults, RouteRegistry, RouteStability,
};
use crate::server::routes::common::{routes, PUBLIC_SURFACES, STANDARD_MIDDLEWARE};
use crate::server::*;

const GEO_USER: RouteGroupDefaults = RouteGroupDefaults {
    family: "geo",
    audience: RouteAudience::Client,
    auth: RouteAuth::UserRequired,
    surfaces: PUBLIC_SURFACES,
    stability: RouteStability::Stable,
    middlewares: STANDARD_MIDDLEWARE,
};

const GEO_ROUTES: &[RouteEntry] = routes! {
    "canonical v1 geo path";
    Post "/geo/distance" => "/v1/geo/distance" | "geo.distance" => |_, r| Some(handlers_geo::handle_geo_distance(r.body.to_vec())),
    Post "/geo/bearing" => "/v1/geo/bearing" | "geo.bearing" => |_, r| Some(handlers_geo::handle_geo_bearing(r.body.to_vec())),
    Post "/geo/midpoint" => "/v1/geo/midpoint" | "geo.midpoint" => |_, r| Some(handlers_geo::handle_geo_midpoint(r.body.to_vec())),
    Post "/geo/destination" => "/v1/geo/destination" | "geo.destination" => |_, r| Some(handlers_geo::handle_geo_destination(r.body.to_vec())),
    Post "/geo/bounding-box" => "/v1/geo/bounding-box" | "geo.bounding_box" => |_, r| Some(handlers_geo::handle_geo_bounding_box(r.body.to_vec())),
};

pub(crate) fn register(registry: &mut RouteRegistry) {
    registry.routes(GEO_USER, GEO_ROUTES);
}
