#[path = "support/ui_bridge_helpers.rs"]
mod ui_bridge_helpers;

use reddb_server::server::ui_bridge::{spawn_ui_bridge, UiBridgeConfig};
use reddb_wire::redwire::{build_query_frame, MessageKind};
use tokio::time::timeout;
use tokio_tungstenite::connect_async;
use ui_bridge_helpers::{
    anonymous_handshake, file_server, http_get, next_frame, send_frame, ws_request, TIMEOUT,
};

#[tokio::test]
async fn bridge_runs_query_over_embedded_engine() {
    let (server, _dir) = file_server();
    let bridge = spawn_ui_bridge(server, UiBridgeConfig::default())
        .await
        .expect("bridge starts");
    let origin = format!("http://127.0.0.1:{}", bridge.local_addr().port());
    let (mut ws, _resp) = connect_async(ws_request(&bridge.ws_url(), &origin))
        .await
        .expect("ws connects with served origin");
    let mut buf = Vec::new();

    anonymous_handshake(&mut ws, &mut buf).await;
    send_frame(
        &mut ws,
        &build_query_frame(10, "CREATE TABLE widgets (id INTEGER, name TEXT)")
            .expect("query frame"),
    )
    .await;
    let created = next_frame(&mut ws, &mut buf).await;
    assert_eq!(
        created.kind,
        MessageKind::Result,
        "create failed: {}",
        String::from_utf8_lossy(&created.payload)
    );
    send_frame(
        &mut ws,
        &build_query_frame(11, "INSERT INTO widgets (id, name) VALUES (1, 'alpha')")
            .expect("query frame"),
    )
    .await;
    let inserted = next_frame(&mut ws, &mut buf).await;
    assert_eq!(
        inserted.kind,
        MessageKind::Result,
        "insert must return a Result"
    );
    let insert_body = String::from_utf8_lossy(&inserted.payload);
    assert!(
        insert_body.contains("\"affected\":1"),
        "insert must report one affected row, got: {insert_body}"
    );
    send_frame(
        &mut ws,
        &build_query_frame(12, "SELECT id, name FROM widgets WHERE id = 1").expect("query frame"),
    )
    .await;
    let selected = next_frame(&mut ws, &mut buf).await;
    assert_eq!(
        selected.kind,
        MessageKind::Result,
        "select must return a Result: {}",
        String::from_utf8_lossy(&selected.payload)
    );

    let _ = ws.close(None).await;
    bridge.shutdown().await;
}

#[tokio::test]
async fn bridge_serves_the_ui_bundle() {
    let (server, _dir) = file_server();
    let bridge = spawn_ui_bridge(server, UiBridgeConfig::default())
        .await
        .expect("bridge starts");
    let addr = bridge.local_addr();

    let response = http_get(addr, "/").await;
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
    let result = connect_async(ws_request(&bridge.ws_url(), "http://evil.example.com")).await;
    assert!(
        result.is_err(),
        "a cross-site origin must not open a redwire session"
    );
    let wrong_port = connect_async(ws_request(&bridge.ws_url(), "http://127.0.0.1:1")).await;
    assert!(
        wrong_port.is_err(),
        "an off-by-port origin must be rejected (exact match)"
    );
    let origin = format!("http://127.0.0.1:{}", bridge.local_addr().port());
    let allowed = connect_async(ws_request(&bridge.ws_url(), &origin)).await;
    assert!(
        allowed.is_ok(),
        "the bridge's own served origin must be allowed"
    );
    if let Ok((mut ws, _)) = allowed {
        let _ = ws.close(None).await;
    }

    bridge.shutdown().await;
}
