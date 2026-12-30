use crate::server::route_catalog::{
    RouteAudience, RouteAuth, RouteEntry, RouteGroupDefaults, RouteRegistry, RouteRequest,
    RouteStability,
};
use crate::server::routes::common::{
    routes, ADMIN_TOKEN_MIDDLEWARE, PUBLIC_MIDDLEWARE, PUBLIC_SURFACES, STANDARD_MIDDLEWARE,
};
use crate::server::*;

const AUTH_PUBLIC: RouteGroupDefaults = RouteGroupDefaults {
    family: "auth",
    audience: RouteAudience::Client,
    auth: RouteAuth::Public,
    surfaces: PUBLIC_SURFACES,
    stability: RouteStability::Stable,
    middlewares: PUBLIC_MIDDLEWARE,
};

const AUTH_USER: RouteGroupDefaults = RouteGroupDefaults {
    family: "auth",
    audience: RouteAudience::Client,
    auth: RouteAuth::UserRequired,
    surfaces: PUBLIC_SURFACES,
    stability: RouteStability::Stable,
    middlewares: STANDARD_MIDDLEWARE,
};

const AUTH_ADMIN_TOKEN: RouteGroupDefaults = RouteGroupDefaults {
    family: "auth",
    audience: RouteAudience::Operator,
    auth: RouteAuth::AdminToken,
    surfaces: PUBLIC_SURFACES,
    stability: RouteStability::Internal,
    middlewares: ADMIN_TOKEN_MIDDLEWARE,
};

const PUBLIC_AUTH_ROUTES: &[RouteEntry] = routes! {
    "canonical v1 auth path";
    Post "/auth/bootstrap" => "/v1/auth/bootstrap" | "auth.bootstrap" => auth_bootstrap,
    Post "/auth/login" => "/v1/auth/login" | "auth.login" => auth_login,
    Post "/auth/browser/login" => "/v1/auth/browser/login" | "auth.browser.login" => auth_browser_login,
    Post "/auth/browser/refresh" => "/v1/auth/browser/refresh" | "auth.browser.refresh" => |s, r| Some(s.handle_browser_refresh(r.headers)),
    Post "/auth/browser/logout" => "/v1/auth/browser/logout" | "auth.browser.logout" => |s, r| Some(s.handle_browser_logout(r.headers)),
    Get "/auth/capabilities" => "/v1/auth/capabilities" | "auth.capabilities" => |s, r| Some(s.handle_auth_capabilities(r.headers)),
};

const USER_AUTH_ROUTES: &[RouteEntry] = routes! {
    "canonical v1 auth path";
    Post "/auth/logout" => "/v1/auth/logout" | "auth.logout" => auth_logout,
    Get "/auth/users" => "/v1/auth/users" | "auth.users.list" => |s, r| Some(s.handle_auth_list_users(r.headers, r.query)),
    Post "/auth/users" => "/v1/auth/users" | "auth.users.create" => |s, r| Some(s.warn_unsaved_accounts(s.handle_auth_create_user(r.headers, r.body.to_vec(), None))),
    Delete "/auth/users/:username" => "/v1/auth/users/:username" | "auth.users.delete" => |s, r| Some(s.warn_unsaved_accounts(s.handle_auth_delete_user(r.headers, r.query, None, r.matched.params.get("username")?))),
    Get "/auth/tenants" => "/v1/auth/tenants" | "auth.tenants.list" => |s, r| Some(s.handle_auth_list_tenants(r.headers)),
    Get "/auth/tenants/:tenant/users" => "/v1/auth/tenants/:tenant/users" | "auth.tenant_users.list" => auth_tenant_users_list,
    Post "/auth/tenants/:tenant/users" => "/v1/auth/tenants/:tenant/users" | "auth.tenant_users.create" => |s, r| Some(s.warn_unsaved_accounts(s.handle_auth_create_user(r.headers, r.body.to_vec(), Some(r.matched.params.get("tenant")?)))),
    Delete "/auth/tenants/:tenant/users/:username" => "/v1/auth/tenants/:tenant/users/:username" | "auth.tenant_users.delete" => |s, r| Some(s.warn_unsaved_accounts(s.handle_auth_delete_user(r.headers, r.query, Some(r.matched.params.get("tenant")?), r.matched.params.get("username")?))),
    Get "/auth/policies" => "/v1/auth/policies" | "auth.policies.list" => |s, r| Some(s.handle_auth_list_policies(r.headers)),
    Post "/auth/can" => "/v1/auth/can" | "auth.can" => |s, r| Some(s.handle_auth_can(r.headers, r.body.to_vec())),
    Post "/auth/api-keys" => "/v1/auth/api-keys" | "auth.api_keys.create" => |s, r| Some(s.warn_unsaved_accounts(s.handle_auth_create_api_key(r.headers, r.body.to_vec()))),
    Delete "/auth/api-keys/:key" => "/v1/auth/api-keys/:key" | "auth.api_keys.delete" => |s, r| Some(s.warn_unsaved_accounts(s.handle_auth_revoke_api_key(r.headers, r.matched.params.get("key")?))),
    Post "/auth/change-password" => "/v1/auth/change-password" | "auth.change_password" => |s, r| Some(s.warn_unsaved_accounts(s.handle_auth_change_password(r.headers, r.body.to_vec()))),
    Get "/auth/whoami" => "/v1/auth/whoami" | "auth.whoami" => |s, r| Some(s.handle_auth_whoami(r.headers)),
};

const ADMIN_AUTH_ROUTES: &[RouteEntry] = routes! {
    "canonical v1 admin path";
    Post "/v1/_admin/users" => "/v1/admin/users" | "auth.admin.users.create" => auth_admin_users_create,
    Post "/v1/_admin/system-users" => "/v1/admin/system-users" | "auth.admin.system_users.create" => auth_admin_users_create,
};

pub(crate) fn register(registry: &mut RouteRegistry) {
    registry.routes(AUTH_PUBLIC, PUBLIC_AUTH_ROUTES);
    registry.routes(AUTH_USER, USER_AUTH_ROUTES);
    registry.routes(AUTH_ADMIN_TOKEN, ADMIN_AUTH_ROUTES);
}

fn require_json_body(req: &RouteRequest<'_>) -> Option<HttpResponse> {
    let content_type = req
        .headers
        .get("content-type")
        .map(String::as_str)
        .unwrap_or_default();
    if content_type
        .trim()
        .to_ascii_lowercase()
        .starts_with("application/json")
    {
        None
    } else {
        Some(json_error(
            415,
            "credential endpoints require Content-Type: application/json",
        ))
    }
}

fn auth_bootstrap(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    if let Some(deny) = require_json_body(req) {
        return Some(deny);
    }
    Some(server.warn_unsaved_accounts(server.handle_auth_bootstrap(req.headers, req.body.to_vec())))
}

fn auth_login(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    if let Some(deny) = require_json_body(req) {
        return Some(deny);
    }
    Some(server.handle_auth_login(
        req.body.to_vec(),
        crate::server::handlers_auth::login_peer(req.headers),
    ))
}

fn auth_browser_login(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    if let Some(deny) = require_json_body(req) {
        return Some(deny);
    }
    Some(server.handle_browser_login(
        req.body.to_vec(),
        crate::server::handlers_auth::login_peer(req.headers),
    ))
}

fn auth_tenant_users_list(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    let tenant = req.matched.params.get("tenant")?;
    let mut tenant_query = req.query.clone();
    tenant_query.insert("tenant".to_string(), tenant.to_string());
    Some(server.handle_auth_list_users(req.headers, &tenant_query))
}

fn auth_logout(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    let token = req
        .headers
        .get("authorization")
        .and_then(|v| v.strip_prefix("Bearer "))
        .map(str::trim);
    let Some(token) = token.filter(|t| t.starts_with("rs_")) else {
        return Some(json_error(401, "session bearer required"));
    };
    let Some(store) = server.runtime.auth_store() else {
        return Some(json_error(501, "authentication is not configured"));
    };
    Some(match store.revoke_session(token) {
        Ok(()) => json_ok("logged out"),
        Err(_) => json_error(503, "credential registry unavailable"),
    })
}

fn auth_admin_users_create(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(server.warn_unsaved_accounts(server.handle_admin_create_user(req.body.to_vec())))
}
