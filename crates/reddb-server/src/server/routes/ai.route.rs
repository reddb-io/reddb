use crate::server::route_catalog::{
    RouteAudience, RouteAuth, RouteEntry, RouteGroupDefaults, RouteRegistry, RouteStability,
};
use crate::server::routes::common::{route_entry, PUBLIC_SURFACES, STANDARD_MIDDLEWARE};
use crate::server::*;

const AI_USER: RouteGroupDefaults = RouteGroupDefaults {
    family: "ai",
    audience: RouteAudience::Client,
    auth: RouteAuth::UserRequired,
    surfaces: PUBLIC_SURFACES,
    stability: RouteStability::Stable,
    middlewares: STANDARD_MIDDLEWARE,
};

fn admin_only(
    server: &RedDBServer,
    run: impl FnOnce(&RedDBServer) -> Option<HttpResponse>,
) -> Option<HttpResponse> {
    if let Err(refused) = server
        .runtime
        .check_server_administrator("change AI credentials and models")
    {
        return Some(json_error(403, refused.to_string()));
    }
    run(server)
}

const AI_ROUTES: &[RouteEntry] = &[
    route_entry!(
        "ai.ask", Post, "/ai/ask",
        [Post "/ai/ask/stream" : "ASK progress and per-turn controls", Post "/v1/ai/ask" : "canonical v1 AI path"],
        |s, r| Some(s.handle_ai_ask(r.body.to_vec()))
    ),
    route_entry!("ai.embeddings", Post, "/ai/embeddings", "/v1/ai/embeddings" : "canonical v1 AI path", |s, r| Some(s.handle_ai_embeddings(r.body.to_vec()))),
    route_entry!("ai.prompt", Post, "/ai/prompt", "/v1/ai/prompt" : "canonical v1 AI path", |s, r| Some(s.handle_ai_prompt(r.body.to_vec()))),
    route_entry!("ai.credentials", Post, "/ai/credentials", "/v1/ai/credentials" : "canonical v1 AI path", |s, r| admin_only(s, |s| Some(s.handle_ai_credentials(r.body.to_vec())))),
    route_entry!("ai.models.list", Get, "/ai/models", "/v1/ai/models" : "canonical v1 AI path", |s, _| Some(s.handle_ai_model_list())),
    route_entry!("ai.models.register", Post, "/ai/models", "/v1/ai/models" : "canonical v1 AI path", |s, r| admin_only(s, |s| Some(s.handle_ai_model_register(r.body.to_vec())))),
    route_entry!("ai.models.get", Get, "/ai/models/:name", "/v1/ai/models/:name" : "canonical v1 AI path", |s, r| Some(s.handle_ai_model_get(r.matched.params.get("name")?))),
    route_entry!("ai.models.update", Put, "/ai/models/:name", "/v1/ai/models/:name" : "canonical v1 AI path", |s, r| admin_only(s, |s| Some(s.handle_ai_model_update(r.matched.params.get("name")?, r.body.to_vec())))),
    route_entry!("ai.models.pull", Post, "/ai/models/:name/pull", "/v1/ai/models/:name/pull" : "canonical v1 AI path", |s, r| admin_only(s, |s| Some(s.handle_ai_model_pull(r.matched.params.get("name")?, r.body.to_vec())))),
    route_entry!("ai.models.cache_status", Get, "/ai/models/:name/cache", "/v1/ai/models/:name/cache" : "canonical v1 AI path", |s, r| Some(s.handle_ai_model_cache_status(r.matched.params.get("name")?))),
    route_entry!("ai.models.cache_drop", Delete, "/ai/models/:name/cache", "/v1/ai/models/:name/cache" : "canonical v1 AI path", |s, r| admin_only(s, |s| Some(s.handle_ai_model_cache_drop(r.matched.params.get("name")?)))),
];

pub(crate) fn register(registry: &mut RouteRegistry) {
    registry.routes(AI_USER, AI_ROUTES);
}
