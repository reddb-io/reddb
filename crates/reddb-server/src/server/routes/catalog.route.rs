use crate::server::route_catalog::{
    ListenerSurface, RouteAlias, RouteAudience, RouteAuth, RouteEntry, RouteGroupDefaults,
    RouteMethod, RouteRegistry, RouteRequest, RouteStability,
};
use crate::server::routes::common::STANDARD_MIDDLEWARE;
use crate::server::*;

const CATALOG_SURFACES: &[ListenerSurface] = &[ListenerSurface::Public];

const CATALOG_USER: RouteGroupDefaults = RouteGroupDefaults {
    family: "catalog",
    audience: RouteAudience::Client,
    auth: RouteAuth::UserRequired,
    surfaces: CATALOG_SURFACES,
    stability: RouteStability::Stable,
    middlewares: STANDARD_MIDDLEWARE,
};

const CATALOG_DEPRECATED: RouteGroupDefaults = RouteGroupDefaults {
    family: "catalog",
    audience: RouteAudience::Client,
    auth: RouteAuth::UserRequired,
    surfaces: CATALOG_SURFACES,
    stability: RouteStability::Deprecated,
    middlewares: STANDARD_MIDDLEWARE,
};

const CATALOG_ALIASES: &[RouteAlias] = &[RouteAlias::canonical(
    RouteMethod::Get,
    "/v1/catalog",
    "canonical v1 catalog path",
)];
const COLLECTION_ALIASES: &[RouteAlias] = &[RouteAlias::canonical(
    RouteMethod::Get,
    "/v1/catalog/collections/:name",
    "canonical v1 catalog collection path",
)];

macro_rules! catalog_aliases {
    ($method:expr, $pattern:expr) => {
        &[RouteAlias::canonical(
            $method,
            $pattern,
            "canonical v1 catalog path",
        )]
    };
}

const CATALOG_ROUTES: &[RouteEntry] = &[
    RouteEntry::with_aliases(
        "catalog.snapshot",
        RouteMethod::Get,
        "/catalog",
        CATALOG_ALIASES,
        catalog_snapshot,
    ),
    RouteEntry::with_aliases(
        "catalog.readiness",
        RouteMethod::Get,
        "/catalog/readiness",
        catalog_aliases!(RouteMethod::Get, "/v1/catalog/readiness"),
        catalog_readiness,
    ),
    RouteEntry::with_aliases(
        "catalog.attention",
        RouteMethod::Get,
        "/catalog/attention",
        catalog_aliases!(RouteMethod::Get, "/v1/catalog/attention"),
        catalog_attention,
    ),
    RouteEntry::with_aliases(
        "catalog.consistency",
        RouteMethod::Get,
        "/catalog/consistency",
        catalog_aliases!(RouteMethod::Get, "/v1/catalog/consistency"),
        catalog_consistency,
    ),
    RouteEntry::with_aliases(
        "catalog.collections.metadata",
        RouteMethod::Get,
        "/catalog/collections/:name",
        COLLECTION_ALIASES,
        catalog_collections_metadata,
    ),
];

const DEPRECATED_CATALOG_ROUTES: &[RouteEntry] = &[
    RouteEntry::new(
        "catalog.collections.readiness",
        RouteMethod::Get,
        "/catalog/collections/readiness",
        catalog_collections_readiness,
    ),
    RouteEntry::new(
        "catalog.collections.readiness_attention",
        RouteMethod::Get,
        "/catalog/collections/readiness/attention",
        catalog_collections_readiness_attention,
    ),
    RouteEntry::new(
        "catalog.indexes.declared",
        RouteMethod::Get,
        "/catalog/indexes/declared",
        catalog_indexes_declared,
    ),
    RouteEntry::new(
        "catalog.indexes.operational",
        RouteMethod::Get,
        "/catalog/indexes/operational",
        catalog_indexes_operational,
    ),
    RouteEntry::new(
        "catalog.indexes.status",
        RouteMethod::Get,
        "/catalog/indexes/status",
        catalog_indexes_status,
    ),
    RouteEntry::new(
        "catalog.indexes.attention",
        RouteMethod::Get,
        "/catalog/indexes/attention",
        catalog_indexes_attention,
    ),
    RouteEntry::new(
        "catalog.graph.projections.declared",
        RouteMethod::Get,
        "/catalog/graph/projections/declared",
        catalog_graph_projections_declared,
    ),
    RouteEntry::new(
        "catalog.graph.projections.operational",
        RouteMethod::Get,
        "/catalog/graph/projections/operational",
        catalog_graph_projections_operational,
    ),
    RouteEntry::new(
        "catalog.graph.projections.status",
        RouteMethod::Get,
        "/catalog/graph/projections/status",
        catalog_graph_projections_status,
    ),
    RouteEntry::new(
        "catalog.graph.projections.attention",
        RouteMethod::Get,
        "/catalog/graph/projections/attention",
        catalog_graph_projections_attention,
    ),
    RouteEntry::new(
        "catalog.analytics_jobs.declared",
        RouteMethod::Get,
        "/catalog/analytics-jobs/declared",
        catalog_analytics_jobs_declared,
    ),
    RouteEntry::new(
        "catalog.analytics_jobs.operational",
        RouteMethod::Get,
        "/catalog/analytics-jobs/operational",
        catalog_analytics_jobs_operational,
    ),
    RouteEntry::new(
        "catalog.analytics_jobs.status",
        RouteMethod::Get,
        "/catalog/analytics-jobs/status",
        catalog_analytics_jobs_status,
    ),
    RouteEntry::new(
        "catalog.analytics_jobs.attention",
        RouteMethod::Get,
        "/catalog/analytics-jobs/attention",
        catalog_analytics_jobs_attention,
    ),
];

pub(crate) fn register(registry: &mut RouteRegistry) {
    registry.routes(CATALOG_USER, CATALOG_ROUTES);
    registry.routes(CATALOG_DEPRECATED, DEPRECATED_CATALOG_ROUTES);
}

// Handlers. Each route above binds one of these by fn pointer, so a
// declared route always has a live handler behind it.

fn catalog_readiness(server: &RedDBServer, _req: &RouteRequest<'_>) -> Option<HttpResponse> {
    let native = server.native_use_cases();
    let health = native.health();
    let readiness = native.readiness_from_health(&health);
    let authority = native.physical_authority_status();
    Some(json_response(
        200,
        crate::presentation::ops_json::catalog_readiness_json(
            readiness.query,
            readiness.write,
            readiness.repair,
            &health,
            &authority,
        ),
    ))
}

fn catalog_snapshot(server: &RedDBServer, _req: &RouteRequest<'_>) -> Option<HttpResponse> {
    let snapshot = server.runtime.catalog();
    let native = server.native_use_cases();
    let health = native.health_from_catalog(&snapshot);
    let readiness = native.readiness_from_health(&health);
    let authority = native.physical_authority_status();
    Some(json_response(
        200,
        crate::presentation::catalog_json::catalog_model_snapshot_with_readiness_json(
            &server.runtime.catalog_for_caller(),
            crate::presentation::ops_json::catalog_readiness_json(
                readiness.query,
                readiness.write,
                readiness.repair,
                &health,
                &authority,
            ),
        ),
    ))
}

fn catalog_attention(server: &RedDBServer, _req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(json_response(
        200,
        crate::presentation::catalog_json::catalog_attention_summary_json(
            &server.runtime.catalog_attention_summary(),
        ),
    ))
}

fn catalog_consistency(server: &RedDBServer, _req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(json_response(
        200,
        crate::presentation::catalog_json::catalog_consistency_json(
            &server.runtime.catalog_consistency_report(),
        ),
    ))
}

fn catalog_collections_metadata(
    server: &RedDBServer,
    req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    let name = req.matched.params.get("name")?;
    if let Some(deny) = server.check_collection_http_policy(req.headers, "select", name) {
        return Some(deny);
    }
    Some(server.handle_collection_ui_metadata(name, req.headers))
}

fn catalog_collections_readiness(
    server: &RedDBServer,
    _req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    let catalog = server.runtime.catalog_for_caller();
    Some(deprecated_catalog_response(
        "/catalog/collections/readiness",
        json_response(
            200,
            crate::presentation::catalog_json::catalog_collection_readiness_json(
                &catalog.collections,
            ),
        ),
    ))
}

fn catalog_collections_readiness_attention(
    server: &RedDBServer,
    _req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    Some(deprecated_catalog_response(
        "/catalog/collections/readiness/attention",
        json_response(
            200,
            crate::presentation::catalog_json::catalog_collection_attention_json(
                &server.runtime.collection_attention(),
            ),
        ),
    ))
}

fn catalog_indexes_declared(server: &RedDBServer, _req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(deprecated_catalog_response(
        "/catalog/indexes/declared",
        json_response(
            200,
            crate::presentation::admin_json::indexes_json(
                &server.runtime.catalog_for_caller().declared_indexes,
            ),
        ),
    ))
}

fn catalog_indexes_operational(
    server: &RedDBServer,
    _req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    Some(deprecated_catalog_response(
        "/catalog/indexes/operational",
        json_response(
            200,
            crate::presentation::admin_json::indexes_json(
                &server.runtime.catalog_for_caller().operational_indexes,
            ),
        ),
    ))
}

fn catalog_indexes_status(server: &RedDBServer, _req: &RouteRequest<'_>) -> Option<HttpResponse> {
    Some(deprecated_catalog_response(
        "/catalog/indexes/status",
        json_response(
            200,
            crate::presentation::catalog_json::catalog_index_statuses_json(
                &server.runtime.catalog_for_caller().index_statuses,
            ),
        ),
    ))
}

fn catalog_indexes_attention(
    server: &RedDBServer,
    _req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    Some(deprecated_catalog_response(
        "/catalog/indexes/attention",
        json_response(
            200,
            crate::presentation::catalog_json::catalog_index_attention_json(
                &server.runtime.index_attention(),
            ),
        ),
    ))
}

fn catalog_graph_projections_declared(
    server: &RedDBServer,
    _req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    Some(deprecated_catalog_response(
        "/catalog/graph/projections/declared",
        json_response(
            200,
            crate::presentation::admin_json::graph_projections_json(
                &server
                    .runtime
                    .catalog_for_caller()
                    .declared_graph_projections,
            ),
        ),
    ))
}

fn catalog_graph_projections_operational(
    server: &RedDBServer,
    _req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    Some(deprecated_catalog_response(
        "/catalog/graph/projections/operational",
        json_response(
            200,
            crate::presentation::admin_json::graph_projections_json(
                &server
                    .runtime
                    .catalog_for_caller()
                    .operational_graph_projections,
            ),
        ),
    ))
}

fn catalog_graph_projections_status(
    server: &RedDBServer,
    _req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    Some(deprecated_catalog_response(
        "/catalog/graph/projections/status",
        json_response(
            200,
            crate::presentation::catalog_json::catalog_graph_projection_statuses_json(
                &server
                    .runtime
                    .catalog_for_caller()
                    .graph_projection_statuses,
            ),
        ),
    ))
}

fn catalog_graph_projections_attention(
    server: &RedDBServer,
    _req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    Some(deprecated_catalog_response(
        "/catalog/graph/projections/attention",
        json_response(
            200,
            crate::presentation::catalog_json::catalog_graph_projection_attention_json(
                &server.runtime.graph_projection_attention(),
            ),
        ),
    ))
}

fn catalog_analytics_jobs_declared(
    server: &RedDBServer,
    _req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    Some(deprecated_catalog_response(
        "/catalog/analytics-jobs/declared",
        json_response(
            200,
            crate::presentation::admin_json::analytics_jobs_json(
                &server.runtime.catalog_for_caller().declared_analytics_jobs,
            ),
        ),
    ))
}

fn catalog_analytics_jobs_operational(
    server: &RedDBServer,
    _req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    Some(deprecated_catalog_response(
        "/catalog/analytics-jobs/operational",
        json_response(
            200,
            crate::presentation::admin_json::analytics_jobs_json(
                &server
                    .runtime
                    .catalog_for_caller()
                    .operational_analytics_jobs,
            ),
        ),
    ))
}

fn catalog_analytics_jobs_status(
    server: &RedDBServer,
    _req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    Some(deprecated_catalog_response(
        "/catalog/analytics-jobs/status",
        json_response(
            200,
            crate::presentation::catalog_json::catalog_analytics_job_statuses_json(
                &server.runtime.catalog_for_caller().analytics_job_statuses,
            ),
        ),
    ))
}

fn catalog_analytics_jobs_attention(
    server: &RedDBServer,
    _req: &RouteRequest<'_>,
) -> Option<HttpResponse> {
    Some(deprecated_catalog_response(
        "/catalog/analytics-jobs/attention",
        json_response(
            200,
            crate::presentation::catalog_json::catalog_analytics_job_attention_json(
                &server.runtime.analytics_job_attention(),
            ),
        ),
    ))
}

#[cfg(test)]
mod b164_tests {
    use crate::auth::policies::Policy;
    use crate::auth::store::PrincipalRef;
    use crate::auth::{AuthConfig, AuthStore, Role, UserId};
    use crate::server::transport::HttpRequest;
    use crate::server::RedDBServer;
    use crate::{RedDBOptions, RedDBRuntime};
    use std::collections::BTreeMap;
    use std::sync::Arc;

    fn call(server: &RedDBServer, token: Option<&str>, method: &str, path: &str) -> (u16, String) {
        let body = if path == "/mcp" {
            r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"reddb_collections","arguments":{}}}"#
        } else {
            ""
        };
        send(server, token, method, path, body)
    }

    fn send(
        server: &RedDBServer,
        token: Option<&str>,
        method: &str,
        path: &str,
        body: &str,
    ) -> (u16, String) {
        let mut headers = BTreeMap::new();
        if let Some(token) = token {
            headers.insert("authorization".to_string(), format!("Bearer {token}"));
        }
        headers.insert("content-type".to_string(), "application/json".to_string());
        let response = server.route(HttpRequest {
            method: method.to_string(),
            path: path.to_string(),
            query: BTreeMap::new(),
            headers,
            body: body.as_bytes().to_vec(),
        });
        (
            response.status,
            String::from_utf8_lossy(&response.body).into_owned(),
        )
    }

    fn scenario() {
        let dir = tempfile::tempdir().expect("temporary directory");
        let runtime =
            RedDBRuntime::with_options(RedDBOptions::persistent(dir.path().join("b164.rdb")))
                .expect("runtime");
        for statement in [
            "CREATE TABLE b164_open (id INTEGER, note TEXT)",
            "INSERT INTO b164_open (id, note) VALUES (1, 'x')",
            "CREATE INDEX b164_open_idx ON b164_open (note)",
            "CREATE TABLE b164_hidden (id INTEGER, note TEXT)",
            "INSERT INTO b164_hidden (id, note) VALUES (1, 'x')",
            "CREATE INDEX b164_hidden_idx ON b164_hidden (note)",
            "CREATE VECTOR b164_hidden_vec DIM 2 METRIC cosine",
            "INSERT INTO b164_hidden_vec VECTOR (dense, content) VALUES ([1.0, 0.0], 'x')",
        ] {
            runtime
                .execute_query(statement)
                .unwrap_or_else(|error| panic!("{statement}: {error}"));
        }
        runtime.checkpoint().expect("checkpoint");

        let auth = Arc::new(AuthStore::new(AuthConfig {
            enabled: true,
            require_auth: true,
            ..AuthConfig::default()
        }));
        auth.create_user("root", "pw", Role::Admin).expect("admin");
        auth.create_user("limited", "pw", Role::Write)
            .expect("user");
        for (user, statements) in [
            (
                "root",
                r#"{"effect":"allow","actions":["*"],"resources":["*"]}"#,
            ),
            (
                "limited",
                r#"{"effect":"allow","actions":["*"],"resources":["*"]},
                   {"effect":"deny","actions":["*"],"resources":["collection:b164_hidden*","table:b164_hidden*"]}"#,
            ),
        ] {
            let policy = format!(r#"{{"id":"p_{user}","version":1,"statements":[{statements}]}}"#);
            auth.put_policy(Policy::from_json_str(&policy).expect("policy"))
                .expect("install policy");
            auth.attach_policy(
                PrincipalRef::User(UserId::platform(user)),
                &format!("p_{user}"),
            )
            .expect("attach policy");
        }
        auth.set_enforcement_mode(crate::auth::enforcement_mode::PolicyEnforcementMode::PolicyOnly);
        let server = RedDBServer::new(runtime).with_auth(Arc::clone(&auth));
        let login = |name: &str| auth.authenticate(name, "pw").expect("login").token;
        let (root, limited) = (login("root"), login("limited"));

        // Listings keep what the caller may read and leave the rest out.
        for (method, path) in [
            ("GET", "/collections"),
            ("GET", "/catalog"),
            ("GET", "/catalog/collections/readiness"),
            ("GET", "/catalog/indexes/status"),
            ("GET", "/indexes"),
            ("GET", "/manifest"),
            ("GET", "/roots"),
            ("GET", "/changes"),
            ("POST", "/mcp"),
        ] {
            let (status, body) = call(&server, Some(&root), method, path);
            assert_eq!(status, 200, "{path}: {body}");
            assert!(body.contains("b164_hidden"), "{path}: {body}");
            let (status, body) = call(&server, Some(&limited), method, path);
            assert_eq!(status, 200, "{path}: {body}");
            assert!(!body.contains("b164_hidden"), "{path}: {body}");
            assert!(body.contains("b164_open"), "{path}: {body}");
        }
        for path in [
            "/catalog/attention",
            "/catalog/readiness",
            "/catalog/consistency",
            "/catalog/indexes/declared",
            "/catalog/indexes/operational",
            "/catalog/indexes/attention",
        ] {
            let (status, body) = call(&server, Some(&limited), "GET", path);
            assert_eq!(status, 200, "{path}: {body}");
            assert!(!body.contains("b164_hidden"), "{path}: {body}");
        }

        // The physical layout is for platform administrators.
        for path in [
            "/physical/metadata",
            "/physical/native-state",
            "/physical/authority",
        ] {
            assert_eq!(call(&server, Some(&limited), "GET", path).0, 403, "{path}");
            assert_ne!(call(&server, Some(&root), "GET", path).0, 403, "{path}");
        }

        // Probes answer everyone with the same status, and name collections
        // only to an administrator.
        let (healthy, admin_body) = call(&server, Some(&root), "GET", "/health");
        assert!(admin_body.contains("b164_"), "{admin_body}");
        for path in ["/health", "/ready", "/ready/serverless"] {
            let expected = call(&server, Some(&root), "GET", path).0;
            for token in [None, Some(limited.as_str())] {
                let (status, body) = call(&server, token, "GET", path);
                assert_eq!(status, expected, "{path}: {body}");
                assert!(!body.contains("b164_"), "{path}: {body}");
            }
        }
        assert_eq!(healthy, 200);
    }

    fn tenant_view_scenario() {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        runtime
            .execute_query(
                "CREATE TABLE b196_src (id INTEGER, org TEXT, note TEXT) TENANT BY (org)",
            )
            .expect("source");
        let auth = Arc::new(AuthStore::new(AuthConfig {
            enabled: true,
            require_auth: true,
            ..AuthConfig::default()
        }));
        auth.put_policy(
            Policy::from_json_str(
                r#"{"id":"all","version":1,"statements":[{"effect":"allow","actions":["*"],"resources":["*"]}]}"#,
            )
            .expect("policy"),
        )
        .expect("install policy");
        for (tenant, user) in [("acme", "ann"), ("victim", "vic")] {
            auth.create_user_in_tenant(Some(tenant), user, "pw", Role::Write)
                .expect("user");
            auth.attach_policy(
                PrincipalRef::User(UserId::from_parts(Some(tenant), user)),
                "all",
            )
            .expect("attach policy");
        }
        auth.set_enforcement_mode(crate::auth::enforcement_mode::PolicyEnforcementMode::PolicyOnly);
        let server = RedDBServer::new(runtime).with_auth(Arc::clone(&auth));
        let login = |tenant: &str, name: &str| {
            auth.authenticate_in_tenant(Some(tenant), name, "pw")
                .expect("login")
                .token
        };
        let (ann, vic) = (login("acme", "ann"), login("victim", "vic"));
        for statement in [
            "INSERT INTO b196_src (id, org, note) VALUES (1, 'acme', 'MARKACME zebra')",
            "CREATE MATERIALIZED VIEW b196_http_view AS SELECT * FROM b196_src",
            "REFRESH MATERIALIZED VIEW b196_http_view",
            // From here on only the view holds the text.
            "DELETE FROM b196_src",
        ] {
            let body = format!(r#"{{"query":"{statement}"}}"#);
            let (status, text) = send(&server, Some(&ann), "POST", "/query", &body);
            assert_eq!(status, 200, "{statement}: {text}");
        }
        // A slow statement above caches its caller's collections for a minute.
        auth.invalidate_visible_collections_cache();

        for (method, path, body) in [
            ("POST", "/search", r#"{"query":"zebra"}"#),
            ("POST", "/text/search", r#"{"query":"zebra"}"#),
            (
                "POST",
                "/text/search",
                r#"{"query":"zebra","collections":["b196_http_view"]}"#,
            ),
            ("POST", "/multimodal/search", r#"{"query":"zebra"}"#),
            ("POST", "/hybrid/search", r#"{"query":"zebra"}"#),
            ("POST", "/context", r#"{"query":"zebra"}"#),
            ("GET", "/collections/b196_http_view/scan", ""),
        ] {
            let (status, text) = send(&server, Some(&ann), method, path, body);
            assert_eq!(status, 200, "{path} {body}: {text}");
            assert!(text.contains("MARKACME"), "{path} {body}: {text}");
            let (_, text) = send(&server, Some(&vic), method, path, body);
            assert!(!text.contains("MARKACME"), "{path} {body}: {text}");
        }
        for (method, path) in [
            ("GET", "/collections"),
            ("GET", "/catalog"),
            ("POST", "/mcp"),
        ] {
            let (status, text) = call(&server, Some(&ann), method, path);
            assert_eq!(status, 200, "{path}: {text}");
            assert!(text.contains("b196_http_view"), "{path}: {text}");
            let (status, text) = call(&server, Some(&vic), method, path);
            assert_eq!(status, 200, "{path}: {text}");
            assert!(!text.contains("b196_http_view"), "{path}: {text}");
        }
    }

    fn on_a_large_stack(scenario: fn()) {
        std::thread::Builder::new()
            .stack_size(32 * 1024 * 1024)
            .spawn(scenario)
            .expect("spawn")
            .join()
            .expect("scenario");
    }

    #[test]
    fn b164_metadata_names_only_the_collections_a_caller_may_read() {
        on_a_large_stack(scenario);
    }

    #[test]
    fn b196_search_and_listing_routes_hide_the_view_of_another_tenant() {
        on_a_large_stack(tenant_view_scenario);
    }
}
