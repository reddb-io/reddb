use crate::server::route_catalog::{
    RouteAlias, RouteAudience, RouteAuth, RouteEntry, RouteGroupDefaults, RouteMethod,
    RouteRegistry, RouteRequest, RouteStability,
};
use crate::server::routes::common::{PUBLIC_SURFACES, STANDARD_MIDDLEWARE};
use crate::server::{HttpResponse, RedDBServer};

const CACHE_USER: RouteGroupDefaults = RouteGroupDefaults {
    family: "cache",
    audience: RouteAudience::Client,
    auth: RouteAuth::UserRequired,
    surfaces: PUBLIC_SURFACES,
    stability: RouteStability::Stable,
    middlewares: STANDARD_MIDDLEWARE,
};

const CACHE_ROUTES: &[RouteEntry] = route_table! {
    Get "/cache/ns/:namespace/:key" => get, "cache.get", "cache";
    Put "/cache/ns/:namespace/:key" => put, "cache.put", "cache";
    Post "/cache/ns/:namespace/mget" => mget, "cache.mget", "cache";
    Post "/cache/ns/:namespace/mput" => mput, "cache.mput", "cache";
    Get "/cache/ns/:namespace/:key/exists" => exists, "cache.exists", "cache";
    Patch "/cache/ns/:namespace/:key/ttl" => expiry, "cache.expiry", "cache";
    Delete "/cache/ns/:namespace/:key" => invalidate, "cache.invalidate", "cache";
    Delete "/cache/ns/:namespace" => invalidate_prefix, "cache.invalidate_prefix", "cache";
    Post "/cache/ns/:namespace/invalidate-tags"
        => invalidate_tags, "cache.invalidate_tags", "cache";
    Post "/cache/ns/:namespace/flush" => flush, "cache.flush_namespace", "cache";
};

pub(crate) fn register(registry: &mut RouteRegistry) {
    registry.routes(CACHE_USER, CACHE_ROUTES);
}

macro_rules! cache_handler {
    ($name:ident, $operation:literal, $capability:literal) => {
        fn $name(server: &RedDBServer, request: &RouteRequest<'_>) -> Option<HttpResponse> {
            Some(server.handle_cache(request, $operation, $capability))
        }
    };
}

cache_handler!(get, "get", "cache:read");
cache_handler!(put, "put", "cache:write");
cache_handler!(mget, "mget", "cache:read");
cache_handler!(mput, "mput", "cache:write");
cache_handler!(exists, "exists", "cache:read");
cache_handler!(expiry, "expiry", "cache:write");
cache_handler!(invalidate, "invalidate", "cache:invalidate");
cache_handler!(invalidate_prefix, "invalidate_prefix", "cache:invalidate");
cache_handler!(invalidate_tags, "invalidate_tags", "cache:invalidate");
cache_handler!(flush, "flush", "cache:invalidate");
