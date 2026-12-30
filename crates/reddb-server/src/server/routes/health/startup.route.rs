use crate::server::route_catalog::{
    CommandShape, ListenerSurface, RouteAudience, RouteAuth, RouteMethod, RouteMiddleware,
    RouteRegistry, RouteRequest, RouteSpec, RouteStability,
};
use crate::server::*;

pub(crate) fn register(registry: &mut RouteRegistry) {
    registry.route(RouteSpec {
        id: "health.startup",
        input_shape: CommandShape::Empty,
        output_shape: CommandShape::Structured,
        method: RouteMethod::Get,
        pattern: "/health/startup",
        family: "health",
        audience: RouteAudience::Infra,
        auth: RouteAuth::Public,
        surfaces: &[
            ListenerSurface::Public,
            ListenerSurface::Admin,
            ListenerSurface::Metrics,
        ],
        stability: RouteStability::Stable,
        aliases: &[],
        middlewares: &[
            RouteMiddleware::CorsPreflight,
            RouteMiddleware::ListenerSurfaceGate,
            RouteMiddleware::QuotaBypass,
        ],
        handler: Some(health_startup),
    });
}

fn health_startup(server: &RedDBServer, _req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(server.handle_health_startup())
}
