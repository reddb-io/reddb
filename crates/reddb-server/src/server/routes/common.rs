use crate::server::route_catalog::{ListenerSurface, RouteMiddleware, RouteRequest};
use crate::server::*;
use reddb_rql::ast::PolicyAction;

pub(crate) const PUBLIC_SURFACES: &[ListenerSurface] = &[ListenerSurface::Public];

pub(crate) const ALL_SURFACES: &[ListenerSurface] = &[
    ListenerSurface::Public,
    ListenerSurface::Admin,
    ListenerSurface::Metrics,
];

pub(crate) const PUBLIC_ADMIN_SURFACES: &[ListenerSurface] =
    &[ListenerSurface::Public, ListenerSurface::Admin];

pub(crate) const METRICS_SURFACES: &[ListenerSurface] =
    &[ListenerSurface::Public, ListenerSurface::Metrics];

pub(crate) const STANDARD_MIDDLEWARE: &[RouteMiddleware] = &[
    RouteMiddleware::CorsPreflight,
    RouteMiddleware::ListenerSurfaceGate,
    RouteMiddleware::AuthGate,
    RouteMiddleware::QuotaGate,
];

pub(crate) const PUBLIC_MIDDLEWARE: &[RouteMiddleware] = &[
    RouteMiddleware::CorsPreflight,
    RouteMiddleware::ListenerSurfaceGate,
    RouteMiddleware::QuotaGate,
];

pub(crate) const PUBLIC_NO_QUOTA_MIDDLEWARE: &[RouteMiddleware] = &[
    RouteMiddleware::CorsPreflight,
    RouteMiddleware::ListenerSurfaceGate,
    RouteMiddleware::QuotaBypass,
];

pub(crate) const ADMIN_TOKEN_MIDDLEWARE: &[RouteMiddleware] = &[
    RouteMiddleware::CorsPreflight,
    RouteMiddleware::ListenerSurfaceGate,
    RouteMiddleware::AuthGate,
    RouteMiddleware::QuotaGate,
];

/// Authorize a route that reaches one named collection without going through
/// the query engine. Applies the caller's role and collection policy, and the
/// `red.config` rules, exactly as the equivalent statement would.
pub(crate) fn collection_access_deny(
    server: &RedDBServer,
    req: &RouteRequest<'_>,
    action: PolicyAction,
    collection: &str,
) -> Option<HttpResponse> {
    let verb = match action {
        PolicyAction::Select => "select",
        PolicyAction::Insert => "insert",
        PolicyAction::Update => "update",
        PolicyAction::Delete => "delete",
    };
    if let Some(deny) = server.check_collection_http_policy(req.headers, verb, collection) {
        return Some(deny);
    }
    server
        .runtime
        .check_collection_privilege(action, collection)
        .err()
        .map(|error| json_error(403, error.to_string()))
}

/// Same as [`collection_access_deny`], for handlers that touch raw rows and so
/// cannot apply row filters, tenant scoping or masking. They are refused on a
/// collection that relies on any of those.
pub(crate) fn raw_collection_access_deny(
    server: &RedDBServer,
    req: &RouteRequest<'_>,
    action: PolicyAction,
    collection: &str,
) -> Option<HttpResponse> {
    if let Some(deny) = collection_access_deny(server, req, action, collection) {
        return Some(deny);
    }
    // Sealed models are served only by their own keyed surface.
    let sealed = server
        .runtime
        .db()
        .collection_contract_arc(collection)
        .is_some_and(|contract| {
            matches!(
                contract.declared_model,
                crate::catalog::CollectionModel::VAULT | crate::catalog::CollectionModel::CONFIG
            )
        });
    if sealed {
        return Some(json_error(
            403,
            "direct access to a vault or config collection is denied",
        ));
    }
    collection_restricts_rows(server, collection).then(|| {
        json_error(
            403,
            "direct access to a tenant-scoped, RLS-protected, or masked collection is denied; use a query",
        )
    })
}

/// Whether `collection` limits what a caller sees below collection level.
pub(crate) fn collection_restricts_rows(server: &RedDBServer, collection: &str) -> bool {
    let auth_enabled = server
        .runtime
        .auth_store()
        .is_some_and(|store| store.is_enabled())
        || server.runtime.oauth_validator().is_some();
    auth_enabled
        && (server.runtime.tenant_column(collection).is_some()
            || crate::runtime::rls_injection::rls_is_enabled(&server.runtime, collection)
            || server.runtime.is_rls_enabled(collection)
            || server
                .runtime
                .db()
                .collection_contract_arc(collection)
                .is_some_and(|contract| {
                    contract
                        .declared_columns
                        .iter()
                        .any(|column| column.masking.is_some())
                }))
}
