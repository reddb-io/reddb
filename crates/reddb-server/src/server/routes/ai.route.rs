use crate::server::route_catalog::{
    ListenerSurface, RouteAlias, RouteAudience, RouteAuth, RouteEntry, RouteGroupDefaults,
    RouteMethod, RouteRegistry, RouteRequest, RouteStability,
};
use crate::server::routes::common::STANDARD_MIDDLEWARE;
use crate::server::*;

const AI_SURFACES: &[ListenerSurface] = &[ListenerSurface::Public];

const AI_USER: RouteGroupDefaults = RouteGroupDefaults {
    family: "ai",
    audience: RouteAudience::Client,
    auth: RouteAuth::UserRequired,
    surfaces: AI_SURFACES,
    stability: RouteStability::Stable,
    middlewares: STANDARD_MIDDLEWARE,
};

const AI_ROUTES: &[RouteEntry] = route_table! {
    Post "/ai/ask" => ai_ask, "ai.ask", "AI";
    Post "/ai/embeddings" => ai_embeddings, "ai.embeddings", "AI";
    Post "/ai/prompt" => ai_prompt, "ai.prompt", "AI";
    Post "/ai/credentials" => ai_credentials, "ai.credentials", "AI";
    Get "/ai/models" => ai_models_list, "ai.models.list", "AI";
    Post "/ai/models" => ai_models_register, "ai.models.register", "AI";
    Get "/ai/models/:name" => ai_models_get, "ai.models.get", "AI";
    Put "/ai/models/:name" => ai_models_update, "ai.models.update", "AI";
    Post "/ai/models/:name/pull" => ai_models_pull, "ai.models.pull", "AI";
    Get "/ai/models/:name/cache" => ai_models_cache_status, "ai.models.cache_status", "AI";
    Delete "/ai/models/:name/cache" => ai_models_cache_drop, "ai.models.cache_drop", "AI";
};

pub(crate) fn register(registry: &mut RouteRegistry) {
    registry.routes(AI_USER, AI_ROUTES);
}

// Handlers. Each route above binds one of these by fn pointer, so a
// declared route always has a live handler behind it.

fn ai_ask(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(server.handle_ai_ask(req.body.to_vec()))
}

fn ai_embeddings(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(server.handle_ai_embeddings(req.body.to_vec()))
}

fn ai_prompt(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(server.handle_ai_prompt(req.body.to_vec()))
}

/// Mutations of provider credentials and the local model cache touch the
/// server filesystem and decide which secret is sent to which host; they
/// are operator actions, not user actions. The dispatcher installed the
/// caller's identity before routing, so an authenticated non-admin is
/// refused here (anonymous / auth-disabled deployments keep working).
fn require_admin_identity() -> Option<HttpResponse> {
    match crate::runtime::execution_context::current_auth_identity_for_audit() {
        Some((_, role)) if !role.can_admin() => {
            Some(json_error(403, "admin role required"))
        }
        _ => None,
    }
}

fn ai_credentials(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    if let Some(denied) = require_admin_identity() {
        return Some(denied);
    }
    Some(server.handle_ai_credentials(req.body.to_vec()))
}

fn ai_models_list(server: &RedDBServer, _req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(server.handle_ai_model_list())
}

fn ai_models_register(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    if let Some(denied) = require_admin_identity() {
        return Some(denied);
    }
    Some(server.handle_ai_model_register(req.body.to_vec()))
}

fn ai_models_get(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    let name = req.matched.params.get("name")?;
    Some(server.handle_ai_model_get(name))
}

fn ai_models_update(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    if let Some(denied) = require_admin_identity() {
        return Some(denied);
    }
    let name = req.matched.params.get("name")?;
    Some(server.handle_ai_model_update(name, req.body.to_vec()))
}

fn ai_models_pull(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    if let Some(denied) = require_admin_identity() {
        return Some(denied);
    }
    let name = req.matched.params.get("name")?;
    Some(server.handle_ai_model_pull(name, req.body.to_vec()))
}

fn ai_models_cache_status(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    let name = req.matched.params.get("name")?;
    Some(server.handle_ai_model_cache_status(name))
}

fn ai_models_cache_drop(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    if let Some(denied) = require_admin_identity() {
        return Some(denied);
    }
    let name = req.matched.params.get("name")?;
    Some(server.handle_ai_model_cache_drop(name))
}
