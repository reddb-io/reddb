//! Issue #1048 / PRD #1041 — `red ui` credential handoff.

#[path = "support/ui_bridge_ws.rs"]
mod ui_bridge_ws;

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use reddb_server::auth::{AuthConfig, AuthStore, Role};
use reddb_server::server::ui_auth::{spawn_handoff_server, UiAuthMode};
use reddb_server::server::ui_bridge::{spawn_ui_bridge, UiBridgeConfig};
use reddb_server::server::RedDBServer;
use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_wire::redwire::MessageKind;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::timeout;
use ui_bridge_ws::WsClient;

const TIMEOUT: Duration = Duration::from_secs(20);
const TEST_TOKEN_NAME: &str = "ui-handoff";

fn file_server(with_auth: bool) -> (RedDBServer, Option<String>, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("temp dir");
    let path = dir.path().join("ui.rdb");
    let runtime =
        RedDBRuntime::with_options(RedDBOptions::persistent(path.to_str().expect("utf-8 path")))
            .expect("runtime opens file db");
    let token = with_auth.then(|| {
        let store = Arc::new(AuthStore::new(AuthConfig {
            enabled: true,
            ..Default::default()
        }));
        store
            .create_user("alice", "secret", Role::Admin)
            .expect("create user");
        let key = store
            .create_api_key("alice", TEST_TOKEN_NAME, Role::Admin)
            .expect("create api key");
        runtime.set_auth_store(store);
        key.key
    });
    (RedDBServer::new(runtime), token, dir)
}

async fn http_get(addr: SocketAddr, path: &str) -> String {
    let mut stream = TcpStream::connect(addr).await.expect("connect http");
    let req = format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    stream.write_all(req.as_bytes()).await.expect("write GET");
    let mut raw = Vec::new();
    timeout(TIMEOUT, stream.read_to_end(&mut raw))
        .await
        .expect("read within budget")
        .expect("read response");
    String::from_utf8_lossy(&raw).into_owned()
}

#[tokio::test]
async fn injected_auth_opens_session_without_ui_sending_token() {
    let (server, token, _dir) = file_server(true);
    let config = UiBridgeConfig {
        injected_token: token,
        auth_mode: UiAuthMode::Injected,
        ..Default::default()
    };
    let bridge = spawn_ui_bridge(server, config)
        .await
        .expect("bridge starts");
    let mut ws = WsClient::connect_loopback(&bridge.ws_url(), bridge.local_addr().port()).await;

    let auth_reply = ws.anonymous_handshake_reply("ui-1048-e2e").await;
    assert_eq!(
        auth_reply.kind,
        MessageKind::AuthOk,
        "injected bearer must authenticate against the auth-enabled DB; got {:?}: {}",
        auth_reply.kind,
        String::from_utf8_lossy(&auth_reply.payload)
    );
    let body = String::from_utf8_lossy(&auth_reply.payload);
    assert!(
        body.contains("alice"),
        "session must be the token's principal (alice), got: {body}"
    );
    ws.query_ok(10, "CREATE TABLE widgets (id INTEGER, name TEXT)")
        .await;
    ws.close().await;
    bridge.shutdown().await;
}

#[tokio::test]
async fn auth_enabled_db_rejects_anonymous_without_injection() {
    let (server, _token, _dir) = file_server(true);
    let config = UiBridgeConfig {
        injected_token: None,
        auth_mode: UiAuthMode::Prompt,
        ..Default::default()
    };
    let bridge = spawn_ui_bridge(server, config)
        .await
        .expect("bridge starts");
    let mut ws = WsClient::connect_loopback(&bridge.ws_url(), bridge.local_addr().port()).await;

    let reply = ws.send_anonymous_hello("ui-1048-e2e").await;
    assert_eq!(
        reply.kind,
        MessageKind::AuthFail,
        "anonymous handshake against an auth-enabled DB must fail without injection; got {:?}",
        reply.kind
    );
    ws.close().await;
    bridge.shutdown().await;
}

#[tokio::test]
async fn served_page_never_contains_the_token() {
    let (server, token, _dir) = file_server(true);
    let token = token.unwrap();
    let config = UiBridgeConfig {
        injected_token: Some(token.clone()),
        auth_mode: UiAuthMode::Injected,
        ..Default::default()
    };
    let bridge = spawn_ui_bridge(server, config)
        .await
        .expect("bridge starts");
    let response = http_get(bridge.local_addr(), "/").await;
    assert!(
        response.starts_with("HTTP/1.1 200"),
        "page must be served: {}",
        response.lines().next().unwrap_or("")
    );
    assert!(
        !response.contains(&token),
        "the served page must NOT contain the bearer token"
    );
    assert!(
        response.contains("window.REDDB_AUTH_MODE=\"injected\""),
        "injected-auth pages advertise the injected mode (credential-free)"
    );
    bridge.shutdown().await;
}

#[tokio::test]
async fn authenticated_db_without_token_serves_prompt_mode() {
    let (server, _token, _dir) = file_server(true);
    let config = UiBridgeConfig {
        injected_token: None,
        auth_mode: UiAuthMode::Prompt,
        ..Default::default()
    };
    let bridge = spawn_ui_bridge(server, config)
        .await
        .expect("bridge starts");
    let response = http_get(bridge.local_addr(), "/").await;
    assert!(
        response.contains("window.REDDB_AUTH_MODE=\"prompt\""),
        "an authenticated DB with no token must prompt"
    );
    bridge.shutdown().await;
}

#[tokio::test]
async fn unauthenticated_db_serves_open_mode() {
    let (server, _token, _dir) = file_server(false);
    let config = UiBridgeConfig {
        injected_token: None,
        auth_mode: UiAuthMode::Open,
        ..Default::default()
    };
    let bridge = spawn_ui_bridge(server, config)
        .await
        .expect("bridge starts");
    let response = http_get(bridge.local_addr(), "/").await;
    assert!(
        response.contains("window.REDDB_AUTH_MODE=\"open\""),
        "an unauthenticated DB must not prompt"
    );
    bridge.shutdown().await;
}

#[tokio::test]
async fn handoff_server_yields_token_once_via_nonce_url() {
    let token = "rk_desktop_handoff_secret".to_string();
    let handoff = spawn_handoff_server(token.clone())
        .await
        .expect("handoff server starts");
    let url = handoff.handoff_url();
    assert!(
        !url.contains(&token),
        "handoff URL must not contain the secret: {url}"
    );
    assert!(
        url.contains("/handoff/"),
        "handoff URL is the nonce-keyed path: {url}"
    );

    let path = url.split(&handoff.local_addr().to_string()).nth(1).unwrap();
    let first = http_get(handoff.local_addr(), path).await;
    assert!(
        first.starts_with("HTTP/1.1 200"),
        "first fetch 200: {first}"
    );
    assert!(first.contains(&token), "first fetch returns the token body");
    assert!(
        handoff.is_consumed(),
        "the secret is consumed after one fetch"
    );

    let second = http_get(handoff.local_addr(), path).await;
    assert!(
        second.starts_with("HTTP/1.1 404"),
        "second fetch must be 404 (single-use): {second}"
    );
    assert!(!second.contains(&token), "a replay must not leak the token");

    let wrong = http_get(handoff.local_addr(), "/handoff/deadbeef").await;
    assert!(wrong.starts_with("HTTP/1.1 404"), "wrong nonce is 404");

    handoff.shutdown().await;
}
