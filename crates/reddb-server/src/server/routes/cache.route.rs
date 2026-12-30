use crate::server::route_catalog::{
    RouteAudience, RouteAuth, RouteEntry, RouteGroupDefaults, RouteRegistry, RouteStability,
};
use crate::server::routes::common::{routes, PUBLIC_SURFACES, STANDARD_MIDDLEWARE};

const CACHE_USER: RouteGroupDefaults = RouteGroupDefaults {
    family: "cache",
    audience: RouteAudience::Client,
    auth: RouteAuth::UserRequired,
    surfaces: PUBLIC_SURFACES,
    stability: RouteStability::Stable,
    middlewares: STANDARD_MIDDLEWARE,
};

const CACHE_ROUTES: &[RouteEntry] = routes! {
    "canonical v1 cache path";
    Get "/cache/ns/:namespace/:key" => "/v1/cache/ns/:namespace/:key" | "cache.get" => |s, r| Some(s.handle_cache(r, "get", "cache:read")),
    Put "/cache/ns/:namespace/:key" => "/v1/cache/ns/:namespace/:key" | "cache.put" => |s, r| Some(s.handle_cache(r, "put", "cache:write")),
    Post "/cache/ns/:namespace/mget" => "/v1/cache/ns/:namespace/mget" | "cache.mget" => |s, r| Some(s.handle_cache(r, "mget", "cache:read")),
    Post "/cache/ns/:namespace/mput" => "/v1/cache/ns/:namespace/mput" | "cache.mput" => |s, r| Some(s.handle_cache(r, "mput", "cache:write")),
    Get "/cache/ns/:namespace/:key/exists" => "/v1/cache/ns/:namespace/:key/exists" | "cache.exists" => |s, r| Some(s.handle_cache(r, "exists", "cache:read")),
    Patch "/cache/ns/:namespace/:key/ttl" => "/v1/cache/ns/:namespace/:key/ttl" | "cache.expiry" => |s, r| Some(s.handle_cache(r, "expiry", "cache:write")),
    Delete "/cache/ns/:namespace/:key" => "/v1/cache/ns/:namespace/:key" | "cache.invalidate" => |s, r| Some(s.handle_cache(r, "invalidate", "cache:invalidate")),
    Delete "/cache/ns/:namespace" => "/v1/cache/ns/:namespace" | "cache.invalidate_prefix" => |s, r| Some(s.handle_cache(r, "invalidate_prefix", "cache:invalidate")),
    Post "/cache/ns/:namespace/invalidate-tags" => "/v1/cache/ns/:namespace/invalidate-tags" | "cache.invalidate_tags" => |s, r| Some(s.handle_cache(r, "invalidate_tags", "cache:invalidate")),
    Post "/cache/ns/:namespace/flush" => "/v1/cache/ns/:namespace/flush" | "cache.flush_namespace" => |s, r| Some(s.handle_cache(r, "flush", "cache:invalidate")),
};

pub(crate) fn register(registry: &mut RouteRegistry) {
    registry.routes(CACHE_USER, CACHE_ROUTES);
}
