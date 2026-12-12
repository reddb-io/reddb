use crate::server::route_catalog::{
    ListenerSurface, RouteAlias, RouteAudience, RouteAuth, RouteEntry, RouteGroupDefaults,
    RouteMethod, RouteRegistry, RouteRequest, RouteStability,
};
use crate::server::routes::common::{
    ADMIN_TOKEN_MIDDLEWARE, PUBLIC_MIDDLEWARE, STANDARD_MIDDLEWARE,
};
use crate::server::*;

const AUTH_SURFACES: &[ListenerSurface] = &[ListenerSurface::Public];

const AUTH_PUBLIC: RouteGroupDefaults = RouteGroupDefaults {
    family: "auth",
    audience: RouteAudience::Client,
    auth: RouteAuth::Public,
    surfaces: AUTH_SURFACES,
    stability: RouteStability::Stable,
    middlewares: PUBLIC_MIDDLEWARE,
};

const AUTH_USER: RouteGroupDefaults = RouteGroupDefaults {
    family: "auth",
    audience: RouteAudience::Client,
    auth: RouteAuth::UserRequired,
    surfaces: AUTH_SURFACES,
    stability: RouteStability::Stable,
    middlewares: STANDARD_MIDDLEWARE,
};

const AUTH_ADMIN_TOKEN: RouteGroupDefaults = RouteGroupDefaults {
    family: "auth",
    audience: RouteAudience::Operator,
    auth: RouteAuth::AdminToken,
    surfaces: AUTH_SURFACES,
    stability: RouteStability::Internal,
    middlewares: ADMIN_TOKEN_MIDDLEWARE,
};

const PUBLIC_AUTH_ROUTES: &[RouteEntry] = route_table! {
    Post "/auth/bootstrap" => auth_bootstrap, "auth.bootstrap", "auth";
    Post "/auth/login" => auth_login, "auth.login", "auth";
    Post "/auth/browser/login" => auth_browser_login, "auth.browser.login", "auth";
    Post "/auth/browser/refresh" => auth_browser_refresh, "auth.browser.refresh", "auth";
    Post "/auth/browser/logout" => auth_browser_logout, "auth.browser.logout", "auth";
    Get "/auth/capabilities" => auth_capabilities, "auth.capabilities", "auth";
};

const USER_AUTH_ROUTES: &[RouteEntry] = route_table! {
    Post "/auth/logout" => auth_logout, "auth.logout", "auth";
    Get "/auth/users" => auth_users_list, "auth.users.list", "auth";
    Post "/auth/users" => auth_users_create, "auth.users.create", "auth";
    Delete "/auth/users/:username" => auth_users_delete, "auth.users.delete", "auth";
    Get "/auth/tenants" => auth_tenants_list, "auth.tenants.list", "auth";
    Get "/auth/tenants/:tenant/users" => auth_tenant_users_list, "auth.tenant_users.list", "auth";
    Post "/auth/tenants/:tenant/users"
        => auth_tenant_users_create, "auth.tenant_users.create", "auth";
    Delete "/auth/tenants/:tenant/users/:username"
        => auth_tenant_users_delete, "auth.tenant_users.delete", "auth";
    Get "/auth/policies" => auth_policies_list, "auth.policies.list", "auth";
    Post "/auth/can" => auth_can, "auth.can", "auth";
    Post "/auth/api-keys" => auth_api_keys_create, "auth.api_keys.create", "auth";
    Delete "/auth/api-keys/:key" => auth_api_keys_delete, "auth.api_keys.delete", "auth";
    Post "/auth/change-password" => auth_change_password, "auth.change_password", "auth";
    Get "/auth/whoami" => auth_whoami, "auth.whoami", "auth";
};

const ADMIN_AUTH_ROUTES: &[RouteEntry] = route_table! {
    Post "/v1/_admin/users"
        => auth_admin_users_create, "auth.admin.users.create", "admin", "/v1/admin/users";
    Post "/v1/_admin/system-users"
        => auth_admin_users_create, "auth.admin.system_users.create", "admin",
            "/v1/admin/system-users";
};

pub(crate) fn register(registry: &mut RouteRegistry) {
    registry.routes(AUTH_PUBLIC, PUBLIC_AUTH_ROUTES);
    registry.routes(AUTH_USER, USER_AUTH_ROUTES);
    registry.routes(AUTH_ADMIN_TOKEN, ADMIN_AUTH_ROUTES);
}

// Handlers. Each route above binds one of these by fn pointer, so a
// declared route always has a live handler behind it.

/// Credential endpoints accept only `Content-Type: application/json`.
/// They parsed whatever arrived, so a cross-site form or `text/plain`
/// POST — the simple-request shapes a browser sends without a preflight —
/// could drive a login or a bootstrap from another origin.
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
    Some(server.handle_auth_bootstrap(req.headers, req.body.to_vec()))
}

fn auth_login(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    if let Some(deny) = require_json_body(req) {
        return Some(deny);
    }
    let source = crate::server::handlers_auth::login_peer(req.headers);
    Some(server.handle_auth_login(req.body.to_vec(), source))
}

fn auth_browser_login(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    if let Some(deny) = require_json_body(req) {
        return Some(deny);
    }
    let source = crate::server::handlers_auth::login_peer(req.headers);
    Some(server.handle_browser_login(req.body.to_vec(), source))
}

fn auth_browser_refresh(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(server.handle_browser_refresh(req.headers))
}

fn auth_browser_logout(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(server.handle_browser_logout(req.headers))
}

fn auth_capabilities(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(server.handle_auth_capabilities(req.headers))
}

fn auth_users_list(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(server.handle_auth_list_users(req.headers, req.query))
}

fn auth_users_create(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(server.handle_auth_create_user(req.headers, req.body.to_vec(), None))
}

fn auth_users_delete(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    let username = req.matched.params.get("username")?;
    Some(server.handle_auth_delete_user(req.headers, req.query, None, username))
}

fn auth_tenants_list(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(server.handle_auth_list_tenants(req.headers))
}

fn auth_tenant_users_list(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    let tenant = req.matched.params.get("tenant")?;
    let mut tenant_query = req.query.clone();
    tenant_query.insert("tenant".to_string(), tenant.to_string());
    Some(server.handle_auth_list_users(req.headers, &tenant_query))
}

fn auth_tenant_users_create(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    let tenant = req.matched.params.get("tenant")?;
    Some(server.handle_auth_create_user(req.headers, req.body.to_vec(), Some(tenant)))
}

fn auth_tenant_users_delete(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    let tenant = req.matched.params.get("tenant")?;
    let username = req.matched.params.get("username")?;
    Some(server.handle_auth_delete_user(req.headers, req.query, Some(tenant), username))
}

fn auth_policies_list(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(server.handle_auth_list_policies(req.headers))
}

fn auth_can(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(server.handle_auth_can(req.headers, req.body.to_vec()))
}

fn auth_api_keys_create(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(server.handle_auth_create_api_key(req.headers, req.body.to_vec()))
}

fn auth_api_keys_delete(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    let key = req.matched.params.get("key")?;
    Some(server.handle_auth_revoke_api_key(req.headers, key))
}

fn auth_change_password(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(server.handle_auth_change_password(req.headers, req.body.to_vec()))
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

fn auth_whoami(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(server.handle_auth_whoami(req.headers))
}

fn auth_admin_users_create(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(server.handle_admin_create_user(req.body.to_vec()))
}
