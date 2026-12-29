//! HTTP handlers for authentication and authorization endpoints.
//!
//! Provides REST endpoints for:
//! - Bootstrap (first admin user creation)
//! - Login (session token issuance)
//! - User CRUD (create, list, delete)
//! - API key management (create, revoke)
//! - Password change
//! - Whoami (token introspection)
//!
//! User CRUD is tenant-aware: a tenant-scoped admin can only manage
//! users inside their own tenant; a platform admin (`tenant_id = None`)
//! can target any tenant.

use super::*;
use crate::auth::account_changes::AccountChange;
use crate::auth::policies::{Decision, EvalContext, ResourceRef};
use crate::auth::store::SimCtx;
use crate::auth::unsaved_accounts::unsaved_change_warning;
use crate::auth::{ApiKey, AuthError, AuthStore, Role, User, UserId};
use std::collections::BTreeSet;

/// Resolved caller for an admin-only auth endpoint.
pub(crate) struct AuthCaller {
    /// Owner UserId (tenant + username) carried by the validated token.
    pub(crate) id: UserId,
    pub(crate) role: crate::auth::Role,
}

impl AuthCaller {
    fn is_platform_admin(&self) -> bool {
        self.id.tenant.is_none() && self.role.can_admin()
    }
}

/// Who asks for an account call. HTTP, gRPC and the MCP tools share the rules
/// below, so none can reach further than the others.
pub(crate) enum AccountCaller {
    /// The operator of an embedded server, such as `red mcp` over stdio.
    Operator,
    /// A request over the network, with the caller behind its token.
    Request(Option<AuthCaller>),
}

/// The HTTP status and message of a refused account call.
pub(crate) type AccountRefusal = (u16, String);

/// Create a user.
///
/// Tenant scoping rules:
///   * Platform admin (`tenant_id = None`, role `Admin`): may create a user
///     under any tenant. The requested tenant is honored verbatim; absent =
///     platform user.
///   * Tenant-scoped admin: the tenant is **forced** to the caller's own, even
///     when the request names another one.
pub(crate) fn create_user_for(
    auth_store: &AuthStore,
    caller: &AccountCaller,
    tenant: Option<String>,
    username: &str,
    password: &str,
    role: Role,
) -> Result<User, AccountRefusal> {
    let tenant = match caller {
        AccountCaller::Request(Some(c)) if c.is_platform_admin() => tenant,
        AccountCaller::Request(Some(c)) if c.role.can_admin() => c.id.tenant.clone(),
        AccountCaller::Request(Some(_)) => {
            return Err((403, "admin role required to create users".to_string()));
        }
        // Principal lifecycle is never an anonymous operation once the auth
        // store is enabled: `require_auth=false` only relaxes *data* access,
        // it must not let an unauthenticated caller mint an admin.
        AccountCaller::Request(None) if auth_store.is_enabled() => {
            return Err((401, "authentication required".to_string()));
        }
        AccountCaller::Request(None) | AccountCaller::Operator => tenant,
    };
    let target = UserId::from_parts(tenant.as_deref(), username);
    if let AccountCaller::Request(Some(c)) = caller {
        auth_store
            .authorize_account_change(&c.id, c.role, AccountChange::Create(role), &target)
            .map_err(|message| (403, message))?;
    }
    let user = auth_store
        .create_user_in_tenant(tenant.as_deref(), username, password, role)
        .map_err(|err| (409, err.to_string()))?;
    tracing::info!(
        target: "reddb::http_auth",
        principal = %target,
        "create_user ok"
    );
    Ok(user)
}

/// Delete a user, with their API keys and sessions. The tenant follows the
/// rules of [`create_user_for`]. Returns the deleted user.
pub(crate) fn delete_user_for(
    auth_store: &AuthStore,
    caller: &AccountCaller,
    tenant: Option<String>,
    username: &str,
) -> Result<UserId, AccountRefusal> {
    let tenant = match caller {
        AccountCaller::Request(Some(c)) if c.is_platform_admin() => tenant,
        AccountCaller::Request(Some(c)) if c.role.can_admin() => c.id.tenant.clone(),
        AccountCaller::Request(Some(_)) => {
            return Err((403, "admin role required".to_string()));
        }
        // As in `create_user_for`: never anonymous while the store is enabled.
        AccountCaller::Request(None) if auth_store.is_enabled() => {
            return Err((401, "authentication required".to_string()));
        }
        AccountCaller::Request(None) | AccountCaller::Operator => tenant,
    };
    let target = UserId::from_parts(tenant.as_deref(), username);
    if let AccountCaller::Request(Some(c)) = caller {
        auth_store
            .authorize_account_change(&c.id, c.role, AccountChange::Delete, &target)
            .map_err(|message| (403, message))?;
    }
    auth_store
        .delete_user_in_tenant(tenant.as_deref(), username)
        .map_err(|err| (removal_error_status(&err), err.to_string()))?;
    tracing::info!(
        target: "reddb::http_auth",
        principal = %target,
        "delete_user ok"
    );
    Ok(target)
}

/// The tenant that an account call names. Without `tenant_id` the call means the
/// whole server, so a value of another type must not read as absent.
pub(crate) fn account_tenant(payload: &JsonValue) -> Result<Option<String>, AccountRefusal> {
    match payload.get("tenant_id") {
        None | Some(JsonValue::Null) => Ok(None),
        Some(JsonValue::String(tenant)) => Ok(Some(tenant.clone())),
        Some(_) => Err((400, "'tenant_id' must be a string".to_string())),
    }
}

/// When a new API key ends, from `expires_in_secs`. Without the field it never
/// does.
pub(crate) fn api_key_deadline(payload: &JsonValue) -> Result<Option<u128>, AccountRefusal> {
    match payload.get("expires_in_secs") {
        None => Ok(None),
        // `as_u64` cuts a fraction off.
        Some(value) => match value
            .as_u64()
            .filter(|_| !matches!(value, JsonValue::Number(number) if number.fract() != 0.0))
        {
            Some(secs) if secs > 0 => Ok(Some(unix_now_ms() + secs as u128 * 1000)),
            _ => Err((
                400,
                "'expires_in_secs' must be a positive integer".to_string(),
            )),
        },
    }
}

/// Create an API key. The caller must be the target user (and may not request
/// a role above their own), or an admin of the target's tenant (a platform
/// admin may target any tenant).
pub(crate) fn create_api_key_for(
    auth_store: &AuthStore,
    caller: &AccountCaller,
    tenant: Option<String>,
    username: &str,
    name: &str,
    role: Role,
    expires_at: Option<u128>,
) -> Result<ApiKey, AccountRefusal> {
    let tenant = match caller {
        AccountCaller::Operator => tenant,
        AccountCaller::Request(Some(c)) if c.is_platform_admin() => tenant,
        // Tenant-scoped admin: clamp to their own tenant.
        AccountCaller::Request(Some(c)) if c.role.can_admin() => c.id.tenant.clone(),
        AccountCaller::Request(Some(c)) => {
            // Self-service only: same principal, role capped at the caller's.
            if UserId::from_parts(c.id.tenant.as_deref(), username) != c.id {
                return Err((
                    403,
                    "admin role required to create API keys for other users".to_string(),
                ));
            }
            if role > c.role {
                return Err((
                    403,
                    "API key role cannot exceed the caller's role".to_string(),
                ));
            }
            c.id.tenant.clone()
        }
        AccountCaller::Request(None) if auth_store.is_enabled() => {
            return Err((401, "authentication required".to_string()));
        }
        // Auth store present but disabled: legacy open posture.
        AccountCaller::Request(None) => None,
    };
    let target = UserId::from_parts(tenant.as_deref(), username);
    if let AccountCaller::Request(Some(c)) = caller {
        if c.id != target {
            auth_store
                .authorize_account_change(&c.id, c.role, AccountChange::CreateKey, &target)
                .map_err(|message| (403, message))?;
        }
    }
    auth_store
        .create_api_key_in_tenant_expiring(tenant.as_deref(), username, name, role, expires_at)
        .map_err(|err| (400, err.to_string()))
}

/// Revoke an API key. Only its owner or an administrator of the owner's tenant
/// may do so. A key of another tenant is reported as not found, so nobody learns
/// from the answer that it exists.
pub(crate) fn revoke_api_key_for(
    auth_store: &AuthStore,
    caller: &AuthCaller,
    key: &str,
) -> Result<(), AccountRefusal> {
    let owner = auth_store
        .api_key_owner(key)
        .filter(|owner| {
            *owner == caller.id
                || caller.is_platform_admin()
                || (caller.role.can_admin() && caller.id.tenant == owner.tenant)
        })
        .ok_or_else(|| (404, "API key not found".to_string()))?;
    if owner != caller.id {
        auth_store
            .authorize_account_change(&caller.id, caller.role, AccountChange::RevokeKey, &owner)
            .map_err(|message| (403, message))?;
    }
    auth_store
        .revoke_api_key(key)
        .map_err(|err| (removal_error_status(&err), err.to_string()))
}

/// List users (password hashes are redacted). Only a platform admin chooses
/// the tenant; every other caller sees their own. Nobody sees users without a
/// login while the store is enabled.
pub(crate) fn list_users_for(
    auth_store: &AuthStore,
    caller: &AccountCaller,
    tenant: Option<Option<&str>>,
) -> Result<Vec<User>, AccountRefusal> {
    Ok(auth_store.list_users_scoped(match caller {
        AccountCaller::Operator => tenant,
        AccountCaller::Request(Some(c)) if c.is_platform_admin() => tenant,
        AccountCaller::Request(Some(c)) => Some(c.id.tenant.as_deref()),
        AccountCaller::Request(None) if auth_store.is_enabled() => {
            return Err((401, "authentication required".to_string()));
        }
        AccountCaller::Request(None) => None,
    }))
}

/// Look up the caller behind an `Authorization: Bearer ...` header.
///
/// Returns `None` when:
///   * no header is present,
///   * the token isn't recognized by either OAuth or the AuthStore,
///   * or auth is disabled (the routing layer has already gated this).
///
/// Stays out of Agent A's bearer-extractor lane by re-using the same
/// `Authorization: Bearer` parsing inline; the OAuth-JWT path is
/// shared with `routing::resolve_bearer_role`.
pub(crate) fn resolve_auth_caller(
    server: &RedDBServer,
    headers: &BTreeMap<String, String>,
) -> Option<AuthCaller> {
    let token = headers
        .get("authorization")
        .and_then(|v| v.strip_prefix("Bearer "))?;
    if super::routing::looks_like_jwt(token) {
        if let Some(validator) = server.runtime.oauth_validator() {
            if let Ok((tenant, username, role)) =
                crate::wire::redwire::auth::validate_oauth_jwt_full(&validator, token)
            {
                return Some(AuthCaller {
                    id: UserId::from_parts(tenant.as_deref(), &username),
                    role,
                });
            }
        }
    }
    let auth_store = server.auth_store.as_ref()?;
    let (id, role) = auth_store.validate_token_full(token)?;
    Some(AuthCaller { id, role })
}

/// The status for a user, key or policy that could not be removed: a removal
/// that was not saved must not look like one that had nothing to do.
pub(super) fn removal_error_status(error: &crate::auth::AuthError) -> u16 {
    match error.is_unsaved_change() {
        true => 503,
        false => 404,
    }
}

impl RedDBServer {
    /// Say so when the change that `response` confirms can't be saved. An
    /// answer without a JSON body stays as it is; the log has the warning.
    pub(crate) fn warn_unsaved_accounts(&self, mut response: HttpResponse) -> HttpResponse {
        if !(200..300).contains(&response.status) {
            return response;
        }
        let Some(warning) = self.auth_store.as_deref().and_then(unsaved_change_warning) else {
            return response;
        };
        if let Ok(JsonValue::Object(mut answer)) = parse_json_body(&response.body) {
            answer.insert("warning".into(), JsonValue::String(warning.into()));
            response.body = JsonValue::Object(answer)
                .to_string_compact()
                .into_bytes()
                .into();
        }
        response
    }

    /// POST /auth/bootstrap
    ///
    /// Creates the first admin user. One-shot, irreversible.
    /// Body: `{ "username": "admin", "password": "secret" }`
    pub(crate) fn handle_auth_bootstrap(
        &self,
        headers: &std::collections::BTreeMap<String, String>,
        body: Vec<u8>,
    ) -> HttpResponse {
        let auth_store = match &self.auth_store {
            Some(store) => store,
            None => return json_error(501, "authentication is not configured"),
        };
        if let Err(reason) = admit_network_bootstrap(login_peer(headers), |name| {
            headers.get(name).map(String::as_str)
        }) {
            return json_error(403, reason);
        }

        let payload = match parse_json_body(&body) {
            Ok(value) => value,
            Err(resp) => return resp,
        };

        let username = match json_string_field(&payload, "username") {
            Some(u) => u,
            None => return json_error(400, "missing 'username' field"),
        };
        let password = match json_string_field(&payload, "password") {
            Some(p) => p,
            None => return json_error(400, "missing 'password' field"),
        };

        match auth_store.bootstrap(&username, &password) {
            Ok(result) => {
                let mut object = Map::new();
                object.insert("ok".to_string(), JsonValue::Bool(true));
                object.insert(
                    "username".to_string(),
                    JsonValue::String(result.user.username.clone()),
                );
                object.insert(
                    "role".to_string(),
                    JsonValue::String(result.user.role.to_string()),
                );
                object.insert(
                    "api_key".to_string(),
                    JsonValue::String(result.api_key.key.clone()),
                );
                if let Some(ref cert) = result.certificate {
                    object.insert("certificate".to_string(), JsonValue::String(cert.clone()));
                }
                json_response(200, JsonValue::Object(object))
            }
            Err(err) => json_error(403, err.to_string()),
        }
    }

    /// POST /v1/_admin/users
    ///
    /// Creates an admin-token managed user. Routing gates this endpoint
    /// with `RED_ADMIN_TOKEN`; regular auth tokens are intentionally ignored.
    /// Body: `{ "username": "system", "password": "secret", "role": "admin",
    ///          "tenant_id": "acme" }`
    pub(crate) fn handle_admin_create_user(&self, body: Vec<u8>) -> HttpResponse {
        let auth_store = match &self.auth_store {
            Some(store) => store,
            None => return json_error(501, "authentication is not configured"),
        };

        let payload = match parse_json_body(&body) {
            Ok(value) => value,
            Err(resp) => return resp,
        };

        let username = match json_string_field(&payload, "username") {
            Some(u) => u,
            None => return json_error(400, "missing 'username' field"),
        };
        let password = match json_string_field(&payload, "password") {
            Some(p) => p,
            None => return json_error(400, "missing 'password' field"),
        };
        let role_str = json_string_field(&payload, "role").unwrap_or_else(|| "read".to_string());
        let role = match crate::auth::Role::from_str(&role_str) {
            Some(r) => r,
            None => {
                return json_error(
                    400,
                    format!("invalid role '{}': must be read, write, or admin", role_str),
                )
            }
        };
        let tenant_id = match account_tenant(&payload) {
            Ok(tenant) => tenant,
            Err((status, message)) => return json_error(status, message),
        };

        match auth_store.create_admin_user(&username, &password, role, tenant_id.as_deref()) {
            Ok(user) => {
                let mut object = Map::new();
                object.insert("ok".to_string(), JsonValue::Bool(true));
                object.insert("username".to_string(), JsonValue::String(user.username));
                object.insert("role".to_string(), JsonValue::String(user.role.to_string()));
                object.insert("enabled".to_string(), JsonValue::Bool(user.enabled));
                if let Some(tenant_id) = user.tenant_id {
                    object.insert("tenant_id".to_string(), JsonValue::String(tenant_id));
                }
                json_response(201, JsonValue::Object(object))
            }
            Err(err) => json_error(400, err.to_string()),
        }
    }

    /// POST /auth/login
    ///
    /// Authenticates with username/password and returns a session token.
    /// Body: `{ "username": "admin", "password": "secret",
    ///          "tenant_id": "acme" }`
    ///
    /// `tenant_id` is optional: omitted = platform tenant. Two users
    /// with the same `username` but different `tenant_id`s are
    /// distinct identities.
    pub(crate) fn handle_auth_login(
        &self,
        body: Vec<u8>,
        source: Option<std::net::IpAddr>,
    ) -> HttpResponse {
        let auth_store = match &self.auth_store {
            Some(store) => store,
            None => return json_error(501, "authentication is not configured"),
        };

        let payload = match parse_json_body(&body) {
            Ok(value) => value,
            Err(resp) => return resp,
        };

        let username = match json_string_field(&payload, "username") {
            Some(u) => u,
            None => return json_error(400, "missing 'username' field"),
        };
        let password = match json_string_field(&payload, "password") {
            Some(p) => p,
            None => return json_error(400, "missing 'password' field"),
        };
        let tenant_id = match account_tenant(&payload) {
            Ok(tenant) => tenant,
            Err((status, message)) => return json_error(status, message),
        };

        let caller_id = UserId::from_parts(tenant_id.as_deref(), &username);
        let tenant = tenant_id.as_deref();
        match auth_store.guarded_password_login(tenant, &username, source, || {
            auth_store.authenticate_active(tenant, &username, &password)
        }) {
            Err(AuthError::RateLimited(limited)) => login_rate_limited_response(&limited),
            Ok(session) => {
                tracing::info!(
                    target: "reddb::http_auth",
                    principal = %caller_id,
                    "login ok"
                );
                let mut object = Map::new();
                object.insert("ok".to_string(), JsonValue::Bool(true));
                object.insert(
                    "token".to_string(),
                    JsonValue::String(session.token.clone()),
                );
                object.insert(
                    "username".to_string(),
                    JsonValue::String(session.username.clone()),
                );
                if let Some(t) = &session.tenant_id {
                    object.insert("tenant_id".to_string(), JsonValue::String(t.clone()));
                }
                object.insert(
                    "role".to_string(),
                    JsonValue::String(session.role.to_string()),
                );
                object.insert(
                    "expires_at".to_string(),
                    JsonValue::Number(session.expires_at as f64),
                );
                json_response(200, JsonValue::Object(object))
            }
            Err(crate::auth::AuthError::Internal(_)) => {
                json_error(503, "credential service unavailable")
            }
            Err(err) => {
                tracing::warn!(
                    target: "reddb::http_auth",
                    principal = %caller_id,
                    "login refused"
                );
                json_error(401, err.to_string())
            }
        }
    }

    /// GET /admin/auth/login-guard
    ///
    /// Sources and accounts the failed-login guard is tracking: bans,
    /// delays and locks in force, and recent failures. Accounts are listed
    /// by digest; the guard never stores names.
    pub(crate) fn handle_admin_login_guard(&self) -> HttpResponse {
        let Some(auth_store) = &self.auth_store else {
            return json_error(501, "authentication is not configured");
        };
        let guard = auth_store.login_guard();
        let (sources, accounts) = guard.snapshot();
        let secs = |v: Option<u64>| v.map_or(JsonValue::Null, |s| JsonValue::Number(s as f64));
        let sources = sources
            .into_iter()
            .map(|view| {
                let mut object = Map::new();
                object.insert("source".into(), JsonValue::String(view.source.to_string()));
                object.insert("banned_for_secs".into(), secs(view.banned_for_secs));
                object.insert(
                    "recent_failures".into(),
                    JsonValue::Number(view.recent_failures as f64),
                );
                object.insert(
                    "recent_bans".into(),
                    JsonValue::Number(view.recent_bans as f64),
                );
                JsonValue::Object(object)
            })
            .collect();
        let accounts = accounts
            .into_iter()
            .map(|view| {
                let mut object = Map::new();
                object.insert("key".into(), JsonValue::String(view.key));
                object.insert(
                    "source".into(),
                    view.source
                        .map_or(JsonValue::Null, |ip| JsonValue::String(ip.to_string())),
                );
                object.insert(
                    "consecutive_failures".into(),
                    JsonValue::Number(f64::from(view.consecutive_failures)),
                );
                object.insert("delayed_for_secs".into(), secs(view.delayed_for_secs));
                object.insert("locked_for_secs".into(), secs(view.locked_for_secs));
                JsonValue::Object(object)
            })
            .collect();
        let config = guard.config();
        let mut object = Map::new();
        object.insert("ok".into(), JsonValue::Bool(true));
        object.insert(
            "source_bans_enabled".into(),
            JsonValue::Bool(config.source.is_enabled()),
        );
        object.insert("sources".into(), JsonValue::Array(sources));
        object.insert("accounts".into(), JsonValue::Array(accounts));
        let settings = auth_store
            .login_settings()
            .iter()
            .map(|setting| {
                let mut entry = Map::new();
                entry.insert("key".into(), JsonValue::String(setting.key.to_string()));
                entry.insert("value".into(), JsonValue::String(setting.value.clone()));
                entry.insert(
                    "source".into(),
                    JsonValue::String(setting.source.as_str().to_string()),
                );
                JsonValue::Object(entry)
            })
            .collect();
        object.insert("settings".into(), JsonValue::Array(settings));
        json_response(200, JsonValue::Object(object))
    }

    /// POST /admin/auth/login-guard/release
    ///
    /// Lift bans and forget failures. Body, one of:
    /// `{"source": "203.0.113.7"}`, `{"username": "alice", "tenant_id": "acme"}`
    /// (`tenant_id` optional), or `{"all": true}`. Audited with the actor:
    /// the admin bearer's principal, or the operator admin token.
    pub(crate) fn handle_admin_login_guard_release(
        &self,
        headers: &BTreeMap<String, String>,
        body: Vec<u8>,
    ) -> HttpResponse {
        let Some(auth_store) = &self.auth_store else {
            return json_error(501, "authentication is not configured");
        };
        let payload = match parse_json_body(&body) {
            Ok(value) => value,
            Err(resp) => return resp,
        };
        let guard = auth_store.login_guard();
        let (target, released) = if payload.get("all").and_then(JsonValue::as_bool) == Some(true) {
            ("all".to_string(), guard.release_all())
        } else if let Some(source) = json_string_field(&payload, "source") {
            match source.parse::<std::net::IpAddr>() {
                Ok(ip) => (
                    format!("source:{ip}"),
                    usize::from(guard.release_source(ip)),
                ),
                Err(_) => return json_error(400, "'source' is not an IP address"),
            }
        } else if let Some(username) = json_string_field(&payload, "username") {
            let tenant_id = match account_tenant(&payload) {
                Ok(tenant) => tenant,
                Err((status, message)) => return json_error(status, message),
            };
            let principal =
                crate::auth::login_rate_limit::login_principal(tenant_id.as_deref(), &username);
            let id = UserId::from_parts(tenant_id.as_deref(), &username);
            (format!("principal:{id}"), guard.release_account(&principal))
        } else {
            return json_error(400, "expected 'source', 'username' or 'all': true");
        };
        let actor = headers
            .get("authorization")
            .and_then(|value| value.strip_prefix("Bearer "))
            .and_then(|token| auth_store.validate_token_full(token))
            .map(|(id, _)| id);
        auth_store.report_login_guard_release(actor.as_ref(), &target, released);
        let mut object = Map::new();
        object.insert("ok".into(), JsonValue::Bool(true));
        object.insert("released".into(), JsonValue::Number(released as f64));
        json_response(200, JsonValue::Object(object))
    }

    /// POST /auth/users
    ///
    /// Creates a new user with the specified role.
    /// Body: `{ "username": "alice", "password": "pass",
    ///          "role": "write", "tenant_id": "acme" }`
    ///
    /// See [`create_user_for`] for the tenant a caller may create users in.
    pub(crate) fn handle_auth_create_user(
        &self,
        headers: &BTreeMap<String, String>,
        body: Vec<u8>,
        tenant_path_override: Option<&str>,
    ) -> HttpResponse {
        let auth_store = match &self.auth_store {
            Some(store) => store,
            None => return json_error(501, "authentication is not configured"),
        };

        let payload = match parse_json_body(&body) {
            Ok(value) => value,
            Err(resp) => return resp,
        };

        let username = match json_string_field(&payload, "username") {
            Some(u) => u,
            None => return json_error(400, "missing 'username' field"),
        };
        let password = match json_string_field(&payload, "password") {
            Some(p) => p,
            None => return json_error(400, "missing 'password' field"),
        };
        let role_str = json_string_field(&payload, "role").unwrap_or_else(|| "read".to_string());
        let role = match crate::auth::Role::from_str(&role_str) {
            Some(r) => r,
            None => {
                return json_error(
                    400,
                    format!("invalid role '{}': must be read, write, or admin", role_str),
                )
            }
        };

        // Path override (e.g. POST /auth/tenants/:tenant/users) wins over the
        // body field; the caller's scope then clamps a tenant-scoped admin.
        let named = match account_tenant(&payload) {
            Ok(tenant) => tenant,
            Err((status, message)) => return json_error(status, message),
        };
        let tenant = tenant_path_override.map(|s| s.to_string()).or(named);
        let caller = AccountCaller::Request(resolve_auth_caller(self, headers));
        match create_user_for(auth_store, &caller, tenant, &username, &password, role) {
            Ok(user) => {
                let mut object = Map::new();
                object.insert("ok".to_string(), JsonValue::Bool(true));
                object.insert(
                    "username".to_string(),
                    JsonValue::String(user.username.clone()),
                );
                if let Some(t) = &user.tenant_id {
                    object.insert("tenant_id".to_string(), JsonValue::String(t.clone()));
                }
                object.insert("role".to_string(), JsonValue::String(user.role.to_string()));
                object.insert("enabled".to_string(), JsonValue::Bool(user.enabled));
                json_response(201, JsonValue::Object(object))
            }
            Err((status, message)) => json_error(status, message),
        }
    }

    /// GET /auth/users
    ///
    /// Lists users (password hashes are redacted). Filtering rules:
    ///   * Platform admin sees every user. Pass `?tenant=acme` to
    ///     filter; pass `?tenant=` (empty) to filter to platform
    ///     users only.
    ///   * Tenant-scoped admin sees only their tenant's users; the
    ///     query param is ignored.
    pub(crate) fn handle_auth_list_users(
        &self,
        headers: &BTreeMap<String, String>,
        query: &BTreeMap<String, String>,
    ) -> HttpResponse {
        let auth_store = match &self.auth_store {
            Some(store) => store,
            None => return json_error(501, "authentication is not configured"),
        };

        // Optional ?tenant= filter of a platform admin.
        let tenant = match query.get("tenant").map(|s| s.as_str()) {
            None => None,           // all tenants
            Some("") => Some(None), // platform only
            Some(t) => Some(Some(t)),
        };
        let caller = AccountCaller::Request(resolve_auth_caller(self, headers));
        let users = match list_users_for(auth_store, &caller, tenant) {
            Ok(users) => users,
            Err((status, message)) => return json_error(status, message),
        };
        let user_values: Vec<JsonValue> = users
            .iter()
            .map(|u| {
                let mut obj = Map::new();
                obj.insert(
                    "username".to_string(),
                    JsonValue::String(u.username.clone()),
                );
                if let Some(t) = &u.tenant_id {
                    obj.insert("tenant_id".to_string(), JsonValue::String(t.clone()));
                }
                obj.insert("role".to_string(), JsonValue::String(u.role.to_string()));
                obj.insert("enabled".to_string(), JsonValue::Bool(u.enabled));
                obj.insert(
                    "created_at".to_string(),
                    JsonValue::Number(u.created_at as f64),
                );
                obj.insert(
                    "updated_at".to_string(),
                    JsonValue::Number(u.updated_at as f64),
                );
                let keys: Vec<JsonValue> = u
                    .api_keys
                    .iter()
                    .map(|k| {
                        let mut key_obj = Map::new();
                        key_obj.insert("key_id".to_string(), JsonValue::String(k.key.clone()));
                        key_obj.insert(
                            "expires_at".to_string(),
                            k.expires_at
                                .map(|deadline| JsonValue::Number(deadline as f64))
                                .unwrap_or(JsonValue::Null),
                        );
                        key_obj.insert("name".to_string(), JsonValue::String(k.name.clone()));
                        key_obj.insert("role".to_string(), JsonValue::String(k.role.to_string()));
                        key_obj.insert(
                            "created_at".to_string(),
                            JsonValue::Number(k.created_at as f64),
                        );
                        JsonValue::Object(key_obj)
                    })
                    .collect();
                obj.insert("api_keys".to_string(), JsonValue::Array(keys));
                JsonValue::Object(obj)
            })
            .collect();

        let mut object = Map::new();
        object.insert("ok".to_string(), JsonValue::Bool(true));
        object.insert("users".to_string(), JsonValue::Array(user_values));
        json_response(200, JsonValue::Object(object))
    }

    /// DELETE /auth/users/:username
    /// DELETE /auth/tenants/:tenant/users/:username
    ///
    /// Deletes a user and revokes all their API keys and sessions.
    /// A tenant-scoped admin can only delete users in their own
    /// tenant; a platform admin can target any tenant via the
    /// `?tenant=` query param or the `/auth/tenants/:tenant/users/:u`
    /// alias.
    pub(crate) fn handle_auth_delete_user(
        &self,
        headers: &BTreeMap<String, String>,
        query: &BTreeMap<String, String>,
        tenant_path_override: Option<&str>,
        username: &str,
    ) -> HttpResponse {
        let auth_store = match &self.auth_store {
            Some(store) => store,
            None => return json_error(501, "authentication is not configured"),
        };

        let caller = AccountCaller::Request(resolve_auth_caller(self, headers));
        let tenant = tenant_path_override
            .map(|s| s.to_string())
            .or_else(|| query.get("tenant").cloned());
        match delete_user_for(auth_store, &caller, tenant, username) {
            Ok(principal) => {
                // A cached result returns without a permission check, and a new
                // user can take this name.
                self.runtime.invalidate_result_cache();
                json_ok(format!("user '{}' deleted", principal))
            }
            Err((status, message)) => json_error(status, message),
        }
    }

    /// POST /auth/api-keys
    ///
    /// Creates a new API key for a user.
    /// Body: `{ "username": "alice", "name": "ci-deploy", "role": "write",
    ///          "tenant_id": "acme" }`
    ///
    /// See [`create_api_key_for`] for who may create a key for whom.
    pub(crate) fn handle_auth_create_api_key(
        &self,
        headers: &BTreeMap<String, String>,
        body: Vec<u8>,
    ) -> HttpResponse {
        let auth_store = match &self.auth_store {
            Some(store) => store,
            None => return json_error(501, "authentication is not configured"),
        };

        let payload = match parse_json_body(&body) {
            Ok(value) => value,
            Err(resp) => return resp,
        };

        let username = match json_string_field(&payload, "username") {
            Some(u) => u,
            None => return json_error(400, "missing 'username' field"),
        };
        let name = json_string_field(&payload, "name").unwrap_or_else(|| "unnamed".to_string());
        let role_str = json_string_field(&payload, "role").unwrap_or_else(|| "read".to_string());
        let role = match crate::auth::Role::from_str(&role_str) {
            Some(r) => r,
            None => {
                return json_error(
                    400,
                    format!("invalid role '{}': must be read, write, or admin", role_str),
                )
            }
        };

        let expires_at = match api_key_deadline(&payload) {
            Ok(deadline) => deadline,
            Err((status, message)) => return json_error(status, message),
        };

        let caller = AccountCaller::Request(resolve_auth_caller(self, headers));
        let tenant = match account_tenant(&payload) {
            Ok(tenant) => tenant,
            Err((status, message)) => return json_error(status, message),
        };
        match create_api_key_for(
            auth_store, &caller, tenant, &username, &name, role, expires_at,
        ) {
            Ok(api_key) => {
                let mut object = Map::new();
                object.insert("ok".to_string(), JsonValue::Bool(true));
                // The secret is shown here and nowhere else; `key_id` is
                // what listings and revocation refer to from now on.
                object.insert("key".to_string(), JsonValue::String(api_key.key.clone()));
                object.insert(
                    "key_id".to_string(),
                    JsonValue::String(crate::auth::store::api_key_credential_id(&api_key.key)),
                );
                object.insert(
                    "expires_at".to_string(),
                    api_key
                        .expires_at
                        .map(|deadline| JsonValue::Number(deadline as f64))
                        .unwrap_or(JsonValue::Null),
                );
                object.insert("name".to_string(), JsonValue::String(api_key.name.clone()));
                object.insert(
                    "role".to_string(),
                    JsonValue::String(api_key.role.to_string()),
                );
                json_response(201, JsonValue::Object(object))
            }
            Err((status, message)) => json_error(status, message),
        }
    }

    /// DELETE /auth/api-keys/:key
    ///
    /// Revokes an API key. Only the key's owner or an admin of the owner's
    /// tenant may revoke it; a foreign key is reported as not found so the
    /// endpoint is not an existence oracle.
    pub(crate) fn handle_auth_revoke_api_key(
        &self,
        headers: &BTreeMap<String, String>,
        key: &str,
    ) -> HttpResponse {
        let auth_store = match &self.auth_store {
            Some(store) => store,
            None => return json_error(501, "authentication is not configured"),
        };

        if auth_store.is_enabled() {
            let Some(caller) = resolve_auth_caller(self, headers) else {
                return json_error(401, "authentication required");
            };
            return match revoke_api_key_for(auth_store, &caller, key) {
                Ok(()) => json_ok("API key revoked"),
                Err((status, message)) => json_error(status, message),
            };
        }

        match auth_store.revoke_api_key(key) {
            Ok(()) => json_ok("API key revoked"),
            Err(err) => json_error(removal_error_status(&err), err.to_string()),
        }
    }

    /// POST /auth/change-password
    ///
    /// Changes a user's password. Every user may change their own.
    /// Body: `{ "username": "alice", "old_password": "old", "new_password": "new" }`
    ///
    /// The name means a user of the caller's tenant. Only a caller without a
    /// tenant can name another one, with `tenant_id`.
    pub(crate) fn handle_auth_change_password(
        &self,
        headers: &BTreeMap<String, String>,
        body: Vec<u8>,
    ) -> HttpResponse {
        let auth_store = match &self.auth_store {
            Some(store) => store,
            None => return json_error(501, "authentication is not configured"),
        };

        let payload = match parse_json_body(&body) {
            Ok(value) => value,
            Err(resp) => return resp,
        };

        let username = match json_string_field(&payload, "username") {
            Some(u) => u,
            None => return json_error(400, "missing 'username' field"),
        };
        let old_password = match json_string_field(&payload, "old_password") {
            Some(p) => p,
            None => return json_error(400, "missing 'old_password' field"),
        };
        let new_password = match json_string_field(&payload, "new_password") {
            Some(p) => p,
            None => return json_error(400, "missing 'new_password' field"),
        };

        let named = match account_tenant(&payload) {
            Ok(tenant) => tenant,
            Err((status, message)) => return json_error(status, message),
        };

        let caller = resolve_auth_caller(self, headers);
        let tenant = caller
            .as_ref()
            .and_then(|caller| caller.id.tenant.clone())
            .or(named);
        let target = UserId::from_parts(tenant.as_deref(), &username);
        if let Some(other) = caller.as_ref().filter(|caller| caller.id != target) {
            // The request itself is open to the role `read`.
            if !other.role.can_write() {
                return json_error(403, format!("role `read` cannot change user:{target}"));
            }
            if let Err(message) = auth_store.authorize_account_change(
                &other.id,
                other.role,
                AccountChange::PasswordWithOldOne,
                &target,
            ) {
                return json_error(403, message);
            }
        }

        match auth_store.change_password_in_tenant(
            tenant.as_deref(),
            &username,
            &old_password,
            &new_password,
        ) {
            Ok(()) => json_ok("password changed"),
            Err(err) => json_error(400, err.to_string()),
        }
    }

    /// GET /auth/whoami
    ///
    /// Returns the current user's identity based on the auth token.
    pub(crate) fn handle_auth_whoami(&self, headers: &BTreeMap<String, String>) -> HttpResponse {
        let token = headers
            .get("authorization")
            .and_then(|v| v.strip_prefix("Bearer "));

        match token {
            Some(tok) => {
                // Try OAuth-JWT first when token shape matches AND a
                // validator is configured; fall through to AuthStore
                // for opaque API keys / session tokens. Mirrors the
                // path in `routing::resolve_bearer_role` so /whoami
                // surfaces the same identity the rest of the surface
                // already authenticated.
                if super::routing::looks_like_jwt(tok) {
                    if let Some(validator) = self.runtime.oauth_validator() {
                        match crate::wire::redwire::auth::validate_oauth_jwt_full(&validator, tok) {
                            Ok((tenant, username, role)) => {
                                let mut object = Map::new();
                                object.insert("ok".to_string(), JsonValue::Bool(true));
                                object.insert("username".to_string(), JsonValue::String(username));
                                if let Some(t) = tenant {
                                    object.insert("tenant_id".to_string(), JsonValue::String(t));
                                }
                                object.insert(
                                    "role".to_string(),
                                    JsonValue::String(role.to_string()),
                                );
                                object.insert("authenticated".to_string(), JsonValue::Bool(true));
                                object.insert(
                                    "method".to_string(),
                                    JsonValue::String("oauth_jwt".into()),
                                );
                                return json_response(200, JsonValue::Object(object));
                            }
                            Err(_) => {
                                return json_error(401, "invalid or expired token");
                            }
                        }
                    }
                }
                let Some(auth_store) = self.auth_store.as_ref() else {
                    return json_error(401, "invalid or expired token");
                };
                match auth_store.validate_token_full(tok) {
                    Some((id, role)) => {
                        let mut object = Map::new();
                        object.insert("ok".to_string(), JsonValue::Bool(true));
                        object.insert(
                            "username".to_string(),
                            JsonValue::String(id.username.clone()),
                        );
                        if let Some(t) = id.tenant.clone() {
                            object.insert("tenant_id".to_string(), JsonValue::String(t));
                        }
                        object.insert("role".to_string(), JsonValue::String(role.to_string()));
                        object.insert("authenticated".to_string(), JsonValue::Bool(true));
                        json_response(200, JsonValue::Object(object))
                    }
                    None => json_error(401, "invalid or expired token"),
                }
            }
            None => {
                if self.runtime.oauth_validator().is_some()
                    || self
                        .auth_store
                        .as_ref()
                        .is_some_and(|store| store.is_enabled())
                {
                    json_error(401, "no authorization token provided")
                } else {
                    let mut object = Map::new();
                    object.insert("ok".to_string(), JsonValue::Bool(true));
                    object.insert(
                        "username".to_string(),
                        JsonValue::String("anonymous".to_string()),
                    );
                    object.insert("role".to_string(), JsonValue::String("admin".to_string()));
                    object.insert("authenticated".to_string(), JsonValue::Bool(false));
                    object.insert(
                        "note".to_string(),
                        JsonValue::String(
                            "auth is disabled; all requests have admin access".to_string(),
                        ),
                    );
                    json_response(200, JsonValue::Object(object))
                }
            }
        }
    }

    /// GET /auth/tenants
    ///
    /// Red UI tenant-list contract. Returns the tenants visible to the
    /// current principal so the UI can render its tenant switcher and
    /// tenant-scoped tables without probing user/policy listings.
    ///
    /// Visibility rules (hybrid tenant model — see #739 thread):
    ///   * Platform admin (`tenant_id = None`, role `Admin`): every
    ///     tenant the AuthStore has *evidence* of. Tenants are derived
    ///     from the union of user `tenant_id`s and policy `tenant`
    ///     fields, deduplicated and sorted. The implicit platform
    ///     tenant is exposed as a separate entry with `"id": null`.
    ///   * Tenant-scoped principal: exactly their own tenant.
    ///   * Authenticated platform-scoped non-admin: only the platform
    ///     entry (`id: null`).
    ///   * Auth disabled: platform admin treatment — every visible tenant.
    ///     With auth enabled, a call without a login is refused.
    pub(crate) fn handle_auth_list_tenants(
        &self,
        headers: &BTreeMap<String, String>,
    ) -> HttpResponse {
        let auth_store = match &self.auth_store {
            Some(store) => store,
            None => return json_error(501, "authentication is not configured"),
        };

        let caller = resolve_auth_caller(self, headers);
        if caller.is_none() && auth_store.is_enabled() {
            return json_error(401, "authentication required");
        }

        // Compute the universe of known tenants from the AuthStore
        // (users + policies). Platform (`None`) is always represented
        // as a separate entry so the UI can render a stable row for it.
        let mut platform_seen = false;
        let mut tenants: BTreeSet<String> = BTreeSet::new();
        for user in auth_store.list_users() {
            match user.tenant_id {
                Some(t) => {
                    tenants.insert(t);
                }
                None => platform_seen = true,
            }
        }
        for policy in auth_store.list_policies() {
            match &policy.tenant {
                Some(t) => {
                    tenants.insert(t.clone());
                }
                None => platform_seen = true,
            }
        }

        let visible: Vec<Option<String>> = match &caller {
            Some(c) if c.is_platform_admin() => {
                let mut out: Vec<Option<String>> = Vec::new();
                if platform_seen {
                    out.push(None);
                }
                out.extend(tenants.into_iter().map(Some));
                out
            }
            Some(c) => match &c.id.tenant {
                Some(t) => vec![Some(t.clone())],
                None => vec![None],
            },
            None => {
                // Auth disabled — mirror platform-admin visibility.
                let mut out: Vec<Option<String>> = Vec::new();
                if platform_seen {
                    out.push(None);
                }
                out.extend(tenants.into_iter().map(Some));
                out
            }
        };

        let tenant_values: Vec<JsonValue> = visible
            .into_iter()
            .map(|id| {
                let mut obj = Map::new();
                match id {
                    Some(t) => {
                        obj.insert("id".to_string(), JsonValue::String(t));
                        obj.insert("scope".to_string(), JsonValue::String("tenant".to_string()));
                    }
                    None => {
                        obj.insert("id".to_string(), JsonValue::Null);
                        obj.insert(
                            "scope".to_string(),
                            JsonValue::String("platform".to_string()),
                        );
                    }
                }
                JsonValue::Object(obj)
            })
            .collect();

        let mut object = Map::new();
        object.insert("ok".to_string(), JsonValue::Bool(true));
        object.insert("tenants".to_string(), JsonValue::Array(tenant_values));
        json_response(200, JsonValue::Object(object))
    }

    /// GET /auth/policies
    ///
    /// Red UI policy-list contract. Returns policy summaries visible to
    /// the current principal. Statement bodies are intentionally
    /// summarised (counts only) — full policy bodies are an admin-only
    /// detail surface left to a future slice.
    ///
    /// Visibility rules:
    ///   * Platform admin: every policy.
    ///   * Tenant-scoped admin: tenant-attached policies for their
    ///     tenant + platform-wide policies (`tenant = None`) since
    ///     platform-wide rules affect their tenant too.
    ///   * Non-admin authenticated principal: only the policies that
    ///     resolve to *them* via `effective_policies` (group + user
    ///     attachments). This lets a user see which rules govern them
    ///     without leaking the full registry.
    ///   * Auth disabled: every policy.
    pub(crate) fn handle_auth_list_policies(
        &self,
        headers: &BTreeMap<String, String>,
    ) -> HttpResponse {
        let auth_store = match &self.auth_store {
            Some(store) => store,
            None => return json_error(501, "authentication is not configured"),
        };

        let caller = resolve_auth_caller(self, headers);
        if caller.is_none() && auth_store.is_enabled() {
            return json_error(401, "authentication required");
        }

        let all_policies = auth_store.list_policies();

        let visible: Vec<_> = match &caller {
            Some(c) if c.is_platform_admin() => all_policies,
            Some(c) if c.role.can_admin() => {
                let tenant = c.id.tenant.clone();
                all_policies
                    .into_iter()
                    .filter(|p| p.tenant.is_none() || p.tenant == tenant)
                    .collect()
            }
            Some(c) => {
                let effective = auth_store.effective_policies(&c.id);
                let allowed_ids: BTreeSet<String> =
                    effective.iter().map(|p| p.id.clone()).collect();
                all_policies
                    .into_iter()
                    .filter(|p| allowed_ids.contains(&p.id))
                    .collect()
            }
            None => all_policies,
        };

        let policy_values: Vec<JsonValue> = visible
            .iter()
            .map(|p| {
                let mut obj = Map::new();
                obj.insert("id".to_string(), JsonValue::String(p.id.clone()));
                obj.insert("version".to_string(), JsonValue::Number(p.version as f64));
                match &p.tenant {
                    Some(t) => {
                        obj.insert("tenant".to_string(), JsonValue::String(t.clone()));
                        obj.insert("scope".to_string(), JsonValue::String("tenant".to_string()));
                    }
                    None => {
                        obj.insert("tenant".to_string(), JsonValue::Null);
                        obj.insert(
                            "scope".to_string(),
                            JsonValue::String("platform".to_string()),
                        );
                    }
                }
                obj.insert(
                    "statement_count".to_string(),
                    JsonValue::Number(p.statements.len() as f64),
                );
                obj.insert(
                    "created_at".to_string(),
                    JsonValue::Number(p.created_at as f64),
                );
                obj.insert(
                    "updated_at".to_string(),
                    JsonValue::Number(p.updated_at as f64),
                );
                JsonValue::Object(obj)
            })
            .collect();

        let mut object = Map::new();
        object.insert("ok".to_string(), JsonValue::Bool(true));
        object.insert("policies".to_string(), JsonValue::Array(policy_values));
        json_response(200, JsonValue::Object(object))
    }

    /// POST /auth/can
    ///
    /// Batch authorization probe for the current principal.
    ///
    /// Body shape:
    /// ```text
    /// { "checks": [
    ///     { "action": "read", "resource": { "kind": "collection", "name": "accounts" } },
    ///     { "action": "write", "resource": { "kind": "collection", "name": "audit" },
    ///       "current_tenant": "acme" }
    ///   ]
    /// }
    /// ```
    /// A trivial single-check form is also accepted by promoting the
    /// top-level `action`/`resource`/`current_tenant` keys to a one-element
    /// `checks` array.
    ///
    /// Each result is `{ allowed, reason, action, resource }` where
    /// `reason` is a UI-safe explanation produced by the policy
    /// simulator (e.g. `"allow at p1.statement[0]"`,
    /// `"no statement matched (default deny)"`).
    pub(crate) fn handle_auth_can(
        &self,
        headers: &BTreeMap<String, String>,
        body: Vec<u8>,
    ) -> HttpResponse {
        let auth_store = match &self.auth_store {
            Some(store) => store,
            None => return json_error(501, "authentication is not configured"),
        };

        let payload = match parse_json_body(&body) {
            Ok(v) => v,
            Err(resp) => return resp,
        };

        // Resolve the caller, with auth-disabled treated as a platform-admin
        // probe (the UI uses this to introspect what's possible without a
        // bound principal during dev).
        let caller = resolve_auth_caller(self, headers);
        if caller.is_none() && auth_store.is_enabled() && auth_store.config().require_auth {
            return json_error(401, "authentication required");
        }

        // Extract the checks array — fall back to a single-check form
        // built from top-level fields.
        let checks: Vec<JsonValue> = match payload.get("checks") {
            Some(JsonValue::Array(arr)) => arr.clone(),
            Some(_) => {
                return json_error(400, "'checks' must be an array");
            }
            None => {
                if payload.get("action").is_some() {
                    vec![payload.clone()]
                } else {
                    return json_error(400, "missing 'checks' array or top-level 'action'");
                }
            }
        };

        if checks.is_empty() {
            return json_error(400, "'checks' must not be empty");
        }
        const MAX_CHECKS: usize = 64;
        if checks.len() > MAX_CHECKS {
            return json_error(
                400,
                format!("too many checks: {} > {MAX_CHECKS}", checks.len()),
            );
        }

        // The principal used for evaluation. When auth is disabled and
        // no caller is present, fabricate a synthetic platform-admin
        // principal so the probe still produces meaningful answers.
        let (principal, role): (UserId, Role) = match &caller {
            Some(c) => (c.id.clone(), c.role),
            None => (UserId::from_parts(None, "anonymous"), Role::Admin),
        };

        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis())
            .unwrap_or(0);

        let mut results: Vec<JsonValue> = Vec::with_capacity(checks.len());
        for (idx, raw) in checks.iter().enumerate() {
            let obj = match raw {
                JsonValue::Object(m) => m,
                _ => {
                    results.push(check_error_json(idx, "check entries must be objects"));
                    continue;
                }
            };

            let action = match obj.get("action").and_then(JsonValue::as_str) {
                Some(s) if !s.is_empty() => s.to_string(),
                _ => {
                    results.push(check_error_json(idx, "missing 'action'"));
                    continue;
                }
            };

            let (kind, name, res_tenant) = match obj.get("resource") {
                Some(JsonValue::Object(res)) => {
                    let kind = res
                        .get("kind")
                        .and_then(JsonValue::as_str)
                        .unwrap_or("")
                        .to_string();
                    let name = res
                        .get("name")
                        .and_then(JsonValue::as_str)
                        .unwrap_or("")
                        .to_string();
                    let tenant = res
                        .get("tenant")
                        .and_then(JsonValue::as_str)
                        .map(|s| s.to_string());
                    if kind.is_empty() || name.is_empty() {
                        results.push(check_error_json(
                            idx,
                            "resource requires non-empty 'kind' and 'name'",
                        ));
                        continue;
                    }
                    (kind, name, tenant)
                }
                _ => {
                    results.push(check_error_json(idx, "missing 'resource' object"));
                    continue;
                }
            };

            let mut resource = ResourceRef::new(kind.clone(), name.clone());
            if let Some(t) = res_tenant.clone() {
                resource = resource.with_tenant(t);
            }

            let current_tenant = obj
                .get("current_tenant")
                .and_then(JsonValue::as_str)
                .map(|s| s.to_string())
                .or_else(|| principal.tenant.clone());

            let principal_is_admin_role = role == Role::Admin;
            let ctx = EvalContext {
                principal_tenant: principal.tenant.clone(),
                current_tenant: current_tenant.clone(),
                peer_ip: None,
                mfa_present: false,
                now_ms,
                principal_is_admin_role,
                principal_is_platform_scoped: principal.tenant.is_none(),
            };

            let allowed =
                auth_store.check_policy_authz_with_role(&principal, &action, &resource, &ctx, role);

            let sim = auth_store.simulate(
                &principal,
                &action,
                &resource,
                SimCtx {
                    current_tenant,
                    peer_ip: None,
                    mfa_present: false,
                    now_ms: Some(now_ms),
                },
            );
            let reason = match (&sim.decision, allowed) {
                // Simulator agrees with the runtime evaluator.
                (Decision::Allow { .. }, true) | (Decision::Deny { .. }, false) => sim.reason,
                // Default-deny but runtime granted via LegacyRbac role fallback.
                (Decision::DefaultDeny, true) => {
                    "allowed by role-based legacy fallback (no matching policy)".to_string()
                }
                (Decision::DefaultDeny, false) => sim.reason,
                // Should not happen — admin-bypass was retired — but
                // surface honestly rather than asserting.
                (Decision::AdminBypass, _) => "admin bypass".to_string(),
                // Simulator says allow but evaluator says deny (or vice
                // versa). Both are conceivable when mode + role disagree.
                (Decision::Allow { .. }, false) => {
                    format!("denied by enforcement policy ({})", sim.reason)
                }
                (Decision::Deny { .. }, true) => sim.reason,
            };

            let mut entry = Map::new();
            entry.insert("action".to_string(), JsonValue::String(action));
            let mut res_obj = Map::new();
            res_obj.insert("kind".to_string(), JsonValue::String(kind));
            res_obj.insert("name".to_string(), JsonValue::String(name));
            if let Some(t) = res_tenant {
                res_obj.insert("tenant".to_string(), JsonValue::String(t));
            }
            entry.insert("resource".to_string(), JsonValue::Object(res_obj));
            entry.insert("allowed".to_string(), JsonValue::Bool(allowed));
            entry.insert(
                "reason".to_string(),
                crate::json_field::SerializedJsonField::tainted(&reason),
            );
            results.push(JsonValue::Object(entry));
        }

        let mut object = Map::new();
        object.insert("ok".to_string(), JsonValue::Bool(true));
        object.insert("results".to_string(), JsonValue::Array(results));
        json_response(200, JsonValue::Object(object))
    }
}

fn check_error_json(index: usize, message: &str) -> JsonValue {
    let mut obj = Map::new();
    obj.insert("index".to_string(), JsonValue::Number(index as f64));
    obj.insert("allowed".to_string(), JsonValue::Bool(false));
    obj.insert(
        "error".to_string(),
        crate::json_field::SerializedJsonField::tainted(message),
    );
    JsonValue::Object(obj)
}

/// Milliseconds since the Unix epoch, for request-supplied expiries.
fn unix_now_ms() -> u128 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
}

/// Headers a reverse proxy adds. A same-host proxy makes every client look
/// like a loopback peer, so their presence voids the loopback allowance.
const FORWARDING_HEADERS: [&str; 4] = ["forwarded", "x-forwarded-for", "x-real-ip", "via"];

/// Decide whether a bootstrap call that arrived over the network may proceed.
///
/// Bootstrap is first-caller-wins and reachable before any account exists, so
/// whoever reaches it first owns the store. With `REDDB_BOOTSTRAP_TOKEN` (or
/// its `_FILE` companion) set, the caller must present it in
/// `x-reddb-bootstrap-token` (HTTP header or gRPC metadata). Without a token,
/// only a direct loopback peer is admitted; an unknown peer is refused.
pub(crate) fn admit_network_bootstrap<'a>(
    peer: Option<std::net::IpAddr>,
    header: impl Fn(&str) -> Option<&'a str>,
) -> Result<(), &'static str> {
    const TOKEN: &str = "REDDB_BOOTSTRAP_TOKEN";
    let configured = std::env::var_os(TOKEN).is_some()
        || std::env::var_os("REDDB_BOOTSTRAP_TOKEN_FILE").is_some();

    if configured {
        // A configured token that cannot be loaded must never authorize bootstrap.
        let admitted = crate::utils::env_with_file_fallback(TOKEN)
            .filter(|expected| !expected.trim().is_empty())
            .is_some_and(|expected| {
                let presented = header("x-reddb-bootstrap-token").unwrap_or_default();
                crate::crypto::constant_time_eq(presented.as_bytes(), expected.as_bytes())
            });
        return if admitted {
            Ok(())
        } else {
            Err("bootstrap requires the token configured in REDDB_BOOTSTRAP_TOKEN")
        };
    }

    let direct_loopback = peer.is_some_and(|ip| ip.to_canonical().is_loopback())
        && FORWARDING_HEADERS.iter().all(|name| header(name).is_none());
    if direct_loopback {
        Ok(())
    } else {
        Err("remote bootstrap requires REDDB_BOOTSTRAP_TOKEN on the server; without it, call bootstrap from the server host over loopback")
    }
}

/// Pseudo-header carrying the TCP peer address of a password-login or
/// bootstrap request.
/// Only the HTTP edge sets it; a client cannot send a header name that
/// starts with `:`, and the edge drops any such entry before inserting.
pub(crate) const LOGIN_PEER_HEADER: &str = ":login-peer";

/// Paths whose handler admits a password login against the login buckets.
pub(crate) fn is_password_login_path(path: &str) -> bool {
    matches!(
        path,
        "/auth/login" | "/v1/auth/login" | "/auth/browser/login" | "/v1/auth/browser/login"
    )
}

/// Paths that claim the first administrator.
pub(crate) fn is_bootstrap_path(path: &str) -> bool {
    matches!(path, "/auth/bootstrap" | "/v1/auth/bootstrap")
}

/// The peer address the edge recorded for a login or bootstrap request, if any.
pub(crate) fn login_peer(
    headers: &std::collections::BTreeMap<String, String>,
) -> Option<std::net::IpAddr> {
    headers.get(LOGIN_PEER_HEADER)?.parse().ok()
}

/// `429 Too Many Requests` for a throttled password login. Body:
/// `{"ok":false,"error":"...","error_code":"AUTH_LOGIN_RATE_LIMITED",
///   "scope":"principal"|"source","retry_after_secs":N}` plus a
/// `Retry-After: N` header (whole seconds, rounded up).
pub(crate) fn login_rate_limited_response(
    limited: &crate::auth::login_rate_limit::LoginRateLimited,
) -> HttpResponse {
    let mut object = Map::new();
    object.insert("ok".to_string(), JsonValue::Bool(false));
    object.insert(
        "error".to_string(),
        JsonValue::String(crate::auth::AuthError::RateLimited(*limited).to_string()),
    );
    object.insert(
        "error_code".to_string(),
        JsonValue::String(crate::auth::login_rate_limit::LOGIN_RATE_LIMITED_CODE.to_string()),
    );
    object.insert(
        "scope".to_string(),
        JsonValue::String(limited.scope.as_str().to_string()),
    );
    object.insert(
        "retry_after_secs".to_string(),
        JsonValue::Number(limited.retry_after_secs as f64),
    );
    let mut response = json_response(429, JsonValue::Object(object));
    if let Ok(retry_after) = crate::server::header_escape_guard::HeaderEscapeGuard::header_value(
        &limited.retry_after_secs.to_string(),
    ) {
        response = response.with_header("Retry-After", retry_after);
    }
    response
}
