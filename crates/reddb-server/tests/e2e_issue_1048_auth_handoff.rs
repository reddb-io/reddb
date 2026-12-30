#[path = "support/ui_bridge_helpers.rs"]
mod ui_bridge_helpers;

use bytes::Bytes;
use futures_util::SinkExt;
use reddb_server::auth::{AuthConfig, AuthStore, Role};
use reddb_server::server::ui_auth::{spawn_handoff_server, UiAuthMode};
use reddb_server::server::ui_bridge::{spawn_ui_bridge, UiBridgeConfig};
use reddb_server::server::RedDBServer;
use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_wire::redwire::{
    build_client_hello_frame, build_query_frame, Frame, MessageKind, MAX_KNOWN_MINOR_VERSION,
    REDWIRE_MAGIC,
};
use std::sync::Arc;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;
use ui_bridge_helpers::{
    file_server as unauthenticated_file_server, handshake_without_token, http_get, next_frame,
    send_frame, ws_request, WsStream,
};

const TEST_TOKEN_NAME: &str = "ui-handoff";

fn authenticated_file_server() -> (RedDBServer, String, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("");
    let path = dir.path().join("ui.rdb");
    let runtime =
        RedDBRuntime::with_options(RedDBOptions::persistent(path.to_str().expect(""))).expect("");
    let store = Arc::new(AuthStore::new(AuthConfig {
        enabled: true,
        ..Default::default()
    }));
    store.create_user("alice", "secret", Role::Admin).expect("");
    let key = store
        .create_api_key("alice", TEST_TOKEN_NAME, Role::Admin)
        .expect("");
    runtime.set_auth_store(Arc::clone(&store));
    (RedDBServer::new(runtime), key.key, dir)
}

async fn ui_handshake_without_token(ws: &mut WsStream, buf: &mut Vec<u8>) -> Frame {
    handshake_without_token(ws, buf, "ui-1048-e2e").await
}

#[tokio::test]
async fn injected_auth_opens_session_without_ui_sending_token() {
    let (server, token, _dir) = authenticated_file_server();
    let config = UiBridgeConfig {
        injected_token: Some(token.clone()),
        auth_mode: UiAuthMode::Injected,
        ..Default::default()
    };
    let bridge = spawn_ui_bridge(server, config).await.expect("");

    let origin = format!("http://127.0.0.1:{}", bridge.local_addr().port());
    let (mut ws, _resp) = connect_async(ws_request(&bridge.ws_url(), &origin))
        .await
        .expect("");
    let mut buf = Vec::new();
    let auth_reply = ui_handshake_without_token(&mut ws, &mut buf).await;
    assert_eq!(auth_reply.kind, MessageKind::AuthOk);
    let body = String::from_utf8_lossy(&auth_reply.payload);
    assert!(body.contains("alice"));
    send_frame(
        &mut ws,
        &build_query_frame(10, "CREATE TABLE widgets (id INTEGER, name TEXT)").expect(""),
    )
    .await;
    let created = next_frame(&mut ws, &mut buf).await;
    assert_eq!(created.kind, MessageKind::Result);

    let _ = ws.close(None).await;
    bridge.shutdown().await;
}

#[tokio::test]
async fn auth_enabled_db_rejects_anonymous_without_injection() {
    let (server, _token, _dir) = authenticated_file_server();
    let config = UiBridgeConfig {
        injected_token: None,
        auth_mode: UiAuthMode::Prompt,
        ..Default::default()
    };
    let bridge = spawn_ui_bridge(server, config).await.expect("");

    let origin = format!("http://127.0.0.1:{}", bridge.local_addr().port());
    let (mut ws, _resp) = connect_async(ws_request(&bridge.ws_url(), &origin))
        .await
        .expect("");
    let mut buf = Vec::new();
    ws.send(Message::Binary(Bytes::from(vec![
        REDWIRE_MAGIC,
        MAX_KNOWN_MINOR_VERSION,
    ])))
    .await
    .expect("");
    send_frame(
        &mut ws,
        &build_client_hello_frame(1, ["anonymous"], 0, Some("ui-1048-e2e")).expect(""),
    )
    .await;
    let reply = next_frame(&mut ws, &mut buf).await;
    assert_eq!(reply.kind, MessageKind::AuthFail);

    let _ = ws.close(None).await;
    bridge.shutdown().await;
}

#[tokio::test]
async fn served_page_never_contains_the_token() {
    let (server, token, _dir) = authenticated_file_server();
    let config = UiBridgeConfig {
        injected_token: Some(token.clone()),
        auth_mode: UiAuthMode::Injected,
        ..Default::default()
    };
    let bridge = spawn_ui_bridge(server, config).await.expect("");
    let addr = bridge.local_addr();

    let response = http_get(addr, "/").await;
    assert!(
        response.starts_with("HTTP/1.1 200"),
        "{}",
        response.lines().next().unwrap_or("")
    );
    assert!(!response.contains(&token));
    assert!(response.contains("window.REDDB_AUTH_MODE=\"injected\""));

    bridge.shutdown().await;
}

#[tokio::test]
async fn authenticated_db_without_token_serves_prompt_mode() {
    let (server, _token, _dir) = authenticated_file_server();
    let config = UiBridgeConfig {
        injected_token: None,
        auth_mode: UiAuthMode::Prompt,
        ..Default::default()
    };
    let bridge = spawn_ui_bridge(server, config).await.expect("");
    let addr = bridge.local_addr();

    let response = http_get(addr, "/").await;
    assert!(response.contains("window.REDDB_AUTH_MODE=\"prompt\""));

    bridge.shutdown().await;
}

#[tokio::test]
async fn unauthenticated_db_serves_open_mode() {
    let (server, _dir) = unauthenticated_file_server();
    let config = UiBridgeConfig {
        injected_token: None,
        auth_mode: UiAuthMode::Open,
        ..Default::default()
    };
    let bridge = spawn_ui_bridge(server, config).await.expect("");
    let addr = bridge.local_addr();

    let response = http_get(addr, "/").await;
    assert!(response.contains("window.REDDB_AUTH_MODE=\"open\""));

    bridge.shutdown().await;
}

#[tokio::test]
async fn handoff_server_yields_token_once_via_nonce_url() {
    let token = "rk_desktop_handoff_secret".to_string();
    let handoff = spawn_handoff_server(token.clone()).await.expect("");

    let url = handoff.handoff_url();
    assert!(!url.contains(&token));
    assert!(url.contains("/handoff/"));
    let path = url.split(&handoff.local_addr().to_string()).nth(1).unwrap();
    let first = http_get(handoff.local_addr(), path).await;
    assert!(first.starts_with("HTTP/1.1 200"));
    assert!(first.contains(&token));
    assert!(handoff.is_consumed());
    let second = http_get(handoff.local_addr(), path).await;
    assert!(second.starts_with("HTTP/1.1 404"));
    assert!(!second.contains(&token));
    let wrong = http_get(handoff.local_addr(), "/handoff/deadbeef").await;
    assert!(wrong.starts_with("HTTP/1.1 404"));

    handoff.shutdown().await;
}
