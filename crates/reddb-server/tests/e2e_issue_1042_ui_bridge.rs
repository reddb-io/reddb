//! Issue #1042 / PRD #1041 — `red ui --server file://<path>` bridge spine.

#[path = "support/ui_bridge_ws.rs"]
mod ui_bridge_ws;

use std::net::SocketAddr;
use std::time::Duration;

use reddb_server::server::ui_bridge::{spawn_ui_bridge, UiBridgeConfig};
use reddb_server::server::RedDBServer;
use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_wire::redwire::MessageKind;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::timeout;
use ui_bridge_ws::WsClient;

fn file_server() -> (RedDBServer, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("temp dir");
    let path = dir.path().join("ui.rdb");
    let runtime =
        RedDBRuntime::with_options(RedDBOptions::persistent(path.to_str().expect("utf-8 path")))
            .expect("runtime opens file db");
    (RedDBServer::new(runtime), dir)
}

async fn http_get(addr: SocketAddr, path: &str) -> String {
    let mut stream = TcpStream::connect(addr).await.expect("connect http");
    let req = format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    stream.write_all(req.as_bytes()).await.expect("write GET");
    let mut raw = Vec::new();
    timeout(Duration::from_secs(20), stream.read_to_end(&mut raw))
        .await
        .expect("read within budget")
        .expect("read response");
    String::from_utf8_lossy(&raw).into_owned()
}

#[tokio::test]
async fn bridge_runs_query_over_embedded_engine() {
    let (server, _dir) = file_server();
    let bridge = spawn_ui_bridge(server, UiBridgeConfig::default())
        .await
        .expect("bridge starts");
    let mut ws = WsClient::connect_loopback(&bridge.ws_url(), bridge.local_addr().port()).await;

    let ok = ws.anonymous_handshake_reply("ui-bridge-e2e").await;
    assert_eq!(
        ok.kind,
        MessageKind::AuthOk,
        "anonymous handshake should AuthOk: {}",
        String::from_utf8_lossy(&ok.payload)
    );
    ws.query_ok(10, "CREATE TABLE widgets (id INTEGER, name TEXT)")
        .await;
    let insert_body = ws
        .query_ok(11, "INSERT INTO widgets (id, name) VALUES (1, 'alpha')")
        .await;
    assert!(
        insert_body.contains("\"affected\":1"),
        "insert must report one affected row, got: {insert_body}"
    );
    ws.query_ok(12, "SELECT id, name FROM widgets WHERE id = 1")
        .await;
    ws.close().await;
    bridge.shutdown().await;
}

#[tokio::test]
async fn bridge_serves_the_ui_bundle() {
    let (server, _dir) = file_server();
    let bridge = spawn_ui_bridge(server, UiBridgeConfig::default())
        .await
        .expect("bridge starts");
    let response = http_get(bridge.local_addr(), "/").await;
    assert!(
        response.starts_with("HTTP/1.1 200"),
        "bundle root must be served: {}",
        response.lines().next().unwrap_or("")
    );
    assert!(
        response.contains("RedDB UI") && response.contains("/redwire"),
        "served page must be the UI fixture that opens the redwire WS"
    );
    bridge.shutdown().await;
}

#[tokio::test]
async fn bridge_rejects_cross_site_origin() {
    let (server, _dir) = file_server();
    let bridge = spawn_ui_bridge(server, UiBridgeConfig::default())
        .await
        .expect("bridge starts");
    for origin in ["http://evil.example.com", "http://127.0.0.1:1"] {
        assert!(
            WsClient::connect(&bridge.ws_url(), origin).await.is_err(),
            "origin {origin} must be rejected"
        );
    }
    let origin = format!("http://127.0.0.1:{}", bridge.local_addr().port());
    let allowed = WsClient::connect(&bridge.ws_url(), &origin).await;
    assert!(
        allowed.is_ok(),
        "the bridge's own served origin must be allowed"
    );
    if let Ok(ws) = allowed {
        ws.close().await;
    }
    bridge.shutdown().await;
}
