//! Streamable HTTP MCP endpoint (`POST /mcp`, canonical alias `POST /v1/mcp`).
//!
//! Exposes the same JSON-RPC 2.0 Model Context Protocol surface as `red mcp`
//! over HTTP so remote AI agents (RedDB Cloud, Claude, Cursor, custom agent
//! runners) can connect directly with a standard Bearer token or API key.
//!
//! Security boundary: the HTTP router authenticates the caller first and
//! installs the verified identity into the request context. This route derives
//! [`McpCapability`] strictly from that verified role (`Admin` -> `Admin`,
//! `Write` -> `Write`, `Read` -> `ReadOnly`) and defaults unauthenticated
//! open/dev listeners to `ReadOnly`.

use std::sync::Arc;

use crate::auth::store::AuthStore;
use crate::auth::{AuthConfig, Role};
use crate::json::{from_slice as json_from_slice, Value as JsonValue};
use crate::mcp::capability::McpCapability;
use crate::mcp::protocol;
use crate::mcp::server::McpServer;
use crate::server::route_catalog::{
    ListenerSurface, RouteAlias, RouteAudience, RouteAuth, RouteEntry, RouteGroupDefaults,
    RouteMethod, RouteRegistry, RouteRequest, RouteStability,
};
use crate::server::routes::common::STANDARD_MIDDLEWARE;
use crate::server::*;

/// Upper bound on JSON-RPC batch items accepted in a single HTTP `/mcp` POST.
const MAX_MCP_HTTP_BATCH: usize = 64;

const MCP_SURFACES: &[ListenerSurface] = &[ListenerSurface::Public];

const MCP_USER: RouteGroupDefaults = RouteGroupDefaults {
    family: "mcp",
    audience: RouteAudience::Client,
    auth: RouteAuth::UserRequired,
    surfaces: MCP_SURFACES,
    stability: RouteStability::Stable,
    middlewares: STANDARD_MIDDLEWARE,
};

const MCP_ALIASES: &[RouteAlias] = &[RouteAlias::canonical(
    RouteMethod::Post,
    "/v1/mcp",
    "canonical v1 MCP Streamable HTTP endpoint",
)];

const MCP_ROUTES: &[RouteEntry] = &[RouteEntry::with_aliases(
    "mcp.rpc",
    RouteMethod::Post,
    "/mcp",
    MCP_ALIASES,
    mcp_rpc,
)];

pub(crate) fn register(registry: &mut RouteRegistry) {
    registry.routes(MCP_USER, MCP_ROUTES);
}

fn capability_for_http_caller() -> McpCapability {
    match crate::runtime::execution_context::current_auth_identity_for_audit() {
        Some((_, Role::Admin)) => McpCapability::Admin,
        Some((_, Role::Write)) => McpCapability::Write,
        Some((_, Role::Read)) | None => McpCapability::ReadOnly,
    }
}

fn mcp_rpc(server: &RedDBServer, req: &RouteRequest<'_>) -> Option<HttpResponse> {
    let payload: JsonValue = match json_from_slice(req.body) {
        Ok(value) => value,
        Err(_) => {
            let err_body = protocol::build_error_message(None, -32700, "parse error");
            return Some(HttpResponse {
                status: 400,
                content_type: "application/json",
                body: err_body.into_bytes().into(),
                extra_headers: Vec::new(),
            });
        }
    };

    let auth_store = server.auth_store().cloned().unwrap_or_else(|| {
        Arc::new(AuthStore::new(AuthConfig {
            enabled: false,
            ..Default::default()
        }))
    });
    let capability = capability_for_http_caller();
    let default_format =
        crate::presentation::query_result_toon::QueryResponseFormat::from_http_request(
            req.headers,
            req.query,
        );
    let mut mcp = McpServer::from_shared(server.runtime().clone(), auth_store, capability)
        .with_default_format(default_format);

    match payload {
        JsonValue::Object(_) => match mcp.handle_json_rpc(&payload) {
            Some(response) => Some(HttpResponse {
                status: 200,
                content_type: "application/json",
                body: response.into_bytes().into(),
                extra_headers: Vec::new(),
            }),
            // JSON-RPC notifications (e.g. `notifications/initialized`) return
            // 202 Accepted per MCP Streamable HTTP 2025-03-26.
            None => Some(HttpResponse {
                status: 202,
                content_type: "application/json",
                body: Vec::new().into(),
                extra_headers: Vec::new(),
            }),
        },
        JsonValue::Array(items) => {
            if items.is_empty() || items.len() > MAX_MCP_HTTP_BATCH {
                let err_body = protocol::build_error_message(
                    None,
                    -32600,
                    "batch must contain between 1 and 64 JSON-RPC requests",
                );
                return Some(HttpResponse {
                    status: 400,
                    content_type: "application/json",
                    body: err_body.into_bytes().into(),
                    extra_headers: Vec::new(),
                });
            }
            let mut responses = Vec::with_capacity(items.len());
            for item in &items {
                if let Some(resp) = mcp.handle_json_rpc(item) {
                    responses.push(resp);
                }
            }
            if responses.is_empty() {
                Some(HttpResponse {
                    status: 202,
                    content_type: "application/json",
                    body: Vec::new().into(),
                    extra_headers: Vec::new(),
                })
            } else {
                let mut joined = String::from("[");
                for (idx, resp) in responses.iter().enumerate() {
                    if idx > 0 {
                        joined.push(',');
                    }
                    joined.push_str(resp);
                }
                joined.push(']');
                Some(HttpResponse {
                    status: 200,
                    content_type: "application/json",
                    body: joined.into_bytes().into(),
                    extra_headers: Vec::new(),
                })
            }
        }
        _ => {
            let err_body = protocol::build_error_message(None, -32600, "invalid request");
            Some(HttpResponse {
                status: 400,
                content_type: "application/json",
                body: err_body.into_bytes().into(),
                extra_headers: Vec::new(),
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::RedDBOptions;
    use crate::json::from_str as json_from_str;
    use crate::runtime::RedDBRuntime;
    use std::collections::BTreeMap;

    fn authed_server() -> (RedDBServer, String, String, String) {
        let store = Arc::new(AuthStore::new(AuthConfig {
            enabled: true,
            require_auth: true,
            ..AuthConfig::default()
        }));
        let rt = RedDBRuntime::with_options(RedDBOptions::memory_only()).expect("memory runtime");
        let server = RedDBServer::new(rt).with_auth(Arc::clone(&store));
        store.create_user("reader", "pw", Role::Read).unwrap();
        store.create_user("writer", "pw", Role::Write).unwrap();
        store.create_user("admin", "pw", Role::Admin).unwrap();
        let read_tok = store.authenticate("reader", "pw").unwrap().token;
        let write_tok = store.authenticate("writer", "pw").unwrap().token;
        let admin_tok = store.authenticate("admin", "pw").unwrap().token;
        (server, read_tok, write_tok, admin_tok)
    }

    fn post_mcp(server: &RedDBServer, path: &str, token: Option<&str>, body: &str) -> HttpResponse {
        let mut headers = BTreeMap::new();
        headers.insert("content-type".to_string(), "application/json".to_string());
        if let Some(tok) = token {
            headers.insert("authorization".to_string(), format!("Bearer {tok}"));
        }
        server.route(HttpRequest {
            method: "POST".to_string(),
            path: path.to_string(),
            query: BTreeMap::new(),
            headers,
            body: body.as_bytes().to_vec(),
        })
    }

    #[test]
    fn http_mcp_enforces_role_capabilities_and_supports_v1_alias() {
        let (server, read_tok, write_tok, admin_tok) = authed_server();

        // Unauthenticated caller gets 401 when auth is required.
        let unauth = post_mcp(
            &server,
            "/mcp",
            None,
            r#"{"jsonrpc":"2.0","id":1,"method":"ping"}"#,
        );
        assert_eq!(unauth.status, 401);

        // Notification returns 202 Accepted per MCP Streamable HTTP 2025-03-26.
        let notif = post_mcp(
            &server,
            "/v1/mcp",
            Some(&read_tok),
            r#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#,
        );
        assert_eq!(notif.status, 202);

        // Initialize negotiates 2025-03-26 when requested.
        let init = post_mcp(
            &server,
            "/v1/mcp",
            Some(&read_tok),
            r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26"}}"#,
        );
        assert_eq!(init.status, 200);
        let init_json: JsonValue = json_from_str(&String::from_utf8_lossy(&init.body)).unwrap();
        assert_eq!(
            init_json["result"]["protocolVersion"].as_str(),
            Some("2025-03-26")
        );

        // Read role: tools/list omits write/admin tools, SELECT works, DDL is refused.
        let list_read = post_mcp(
            &server,
            "/mcp",
            Some(&read_tok),
            r#"{"jsonrpc":"2.0","id":2,"method":"tools/list"}"#,
        );
        assert_eq!(list_read.status, 200);
        let list_read_body = String::from_utf8_lossy(&list_read.body);
        assert!(list_read_body.contains("reddb_query"));
        assert!(list_read_body.contains("reddb_vcs_branches"));
        assert!(!list_read_body.contains("reddb_drop_collection"));
        assert!(!list_read_body.contains("reddb_config_resolve"));

        let read_select = post_mcp(
            &server,
            "/mcp",
            Some(&read_tok),
            r#"{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"reddb_query","arguments":{"sql":"SELECT 1 AS n"}}}"#,
        );
        assert_eq!(read_select.status, 200);
        assert!(!String::from_utf8_lossy(&read_select.body).contains("\"isError\":true"));

        let read_ddl = post_mcp(
            &server,
            "/mcp",
            Some(&read_tok),
            r#"{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"reddb_query","arguments":{"sql":"CREATE TABLE denied (id INT)"}}}"#,
        );
        assert_eq!(read_ddl.status, 200);
        assert!(String::from_utf8_lossy(&read_ddl.body).contains("\"isError\":true"));

        // Write role: DDL works, vault/admin tools remain hidden & refused.
        let write_ddl = post_mcp(
            &server,
            "/mcp",
            Some(&write_tok),
            r#"{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"reddb_query","arguments":{"sql":"CREATE TABLE ok_tbl (id INT)"}}}"#,
        );
        assert_eq!(write_ddl.status, 200);
        assert!(!String::from_utf8_lossy(&write_ddl.body).contains("\"isError\":true"));

        let list_write = post_mcp(
            &server,
            "/mcp",
            Some(&write_tok),
            r#"{"jsonrpc":"2.0","id":6,"method":"tools/list"}"#,
        );
        let list_write_body = String::from_utf8_lossy(&list_write.body);
        assert!(list_write_body.contains("reddb_vcs_branch_create"));
        assert!(!list_write_body.contains("reddb_vault_unseal"));

        // Admin role: full tool catalog visible.
        let list_admin = post_mcp(
            &server,
            "/mcp",
            Some(&admin_tok),
            r#"{"jsonrpc":"2.0","id":7,"method":"tools/list"}"#,
        );
        assert!(String::from_utf8_lossy(&list_admin.body).contains("reddb_vault_unseal"));
    }

    #[test]
    fn http_mcp_accept_text_toon_negotiates_toon_rpc_tool_output() {
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
        runtime
            .execute_query("CREATE TABLE metrics (id BIGINT PRIMARY KEY, label TEXT, val BIGINT)")
            .expect("create table");
        runtime
            .execute_query("INSERT INTO metrics (id, label, val) VALUES (1, 'cpu', 42)")
            .expect("seed");
        let server = RedDBServer::new(runtime);

        let mut headers = BTreeMap::new();
        headers.insert("content-type".to_string(), "application/json".to_string());
        headers.insert("accept".to_string(), "text/toon".to_string());
        let resp = server.route(HttpRequest {
            method: "POST".to_string(),
            path: "/v1/mcp".to_string(),
            query: BTreeMap::new(),
            headers,
            body: br#"{"jsonrpc":"2.0","id":11,"method":"tools/call","params":{"name":"reddb_query","arguments":{"sql":"SELECT id, label, val FROM metrics"}}}"#.to_vec(),
        });
        assert_eq!(resp.status, 200);
        let body = String::from_utf8_lossy(&resp.body);
        let parsed: JsonValue = json_from_str(&body).expect("json-rpc envelope");
        let text = parsed["result"]["content"]
            .as_array()
            .and_then(|items| items.first())
            .and_then(|item| item.get("text"))
            .and_then(JsonValue::as_str)
            .expect("tool content text");
        assert_eq!(text, "[1]{id,label,val}:\n  1,cpu,42\n");
    }
}
