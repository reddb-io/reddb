#[path = "../../support/ui_bridge_helpers.rs"]
mod ui_bridge_helpers;

use reddb_server::server::ui_bridge::{spawn_ui_bridge, UiBridgeConfig};
use reddb_wire::redwire::{build_query_frame, MessageKind};
use tokio_tungstenite::connect_async;
use ui_bridge_helpers::{
    anonymous_handshake, file_server, http_get, next_frame, send_frame, ws_request,
};

#[tokio::test]
async fn bridge_runs_query_over_embedded_engine() {
    let (server, _dir) = file_server();
    let bridge = spawn_ui_bridge(server, UiBridgeConfig::default())
        .await
        .expect("");
    let origin = format!("http://127.0.0.1:{}", bridge.local_addr().port());
    let (mut ws, _resp) = connect_async(ws_request(&bridge.ws_url(), &origin))
        .await
        .expect("");
    let mut buf = Vec::new();
    anonymous_handshake(&mut ws, &mut buf).await;
    send_frame(
        &mut ws,
        &build_query_frame(10, "CREATE TABLE widgets (id INTEGER, name TEXT)").expect(""),
    )
    .await;
    let created = next_frame(&mut ws, &mut buf).await;
    assert_eq!(created.kind, MessageKind::Result);
    send_frame(
        &mut ws,
        &build_query_frame(11, "INSERT INTO widgets (id, name) VALUES (1, 'alpha')").expect(""),
    )
    .await;
    let inserted = next_frame(&mut ws, &mut buf).await;
    assert_eq!(inserted.kind, MessageKind::Result);
    let insert_body = String::from_utf8_lossy(&inserted.payload);
    assert!(insert_body.contains("\"affected\":1"));
    send_frame(
        &mut ws,
        &build_query_frame(12, "SELECT id, name FROM widgets WHERE id = 1").expect(""),
    )
    .await;
    let selected = next_frame(&mut ws, &mut buf).await;
    assert_eq!(selected.kind, MessageKind::Result);
    let _ = ws.close(None).await;
    bridge.shutdown().await;
}

#[tokio::test]
async fn bridge_serves_the_ui_bundle() {
    let (server, _dir) = file_server();
    let bridge = spawn_ui_bridge(server, UiBridgeConfig::default())
        .await
        .expect("");
    let addr = bridge.local_addr();
    let response = http_get(addr, "/").await;
    assert!(
        response.starts_with("HTTP/1.1 200"),
        "{}",
        response.lines().next().unwrap_or("")
    );
    assert!(response.contains("RedDB UI") && response.contains("/redwire"));
    bridge.shutdown().await;
}

#[tokio::test]
async fn bridge_rejects_cross_site_origin() {
    let (server, _dir) = file_server();
    let bridge = spawn_ui_bridge(server, UiBridgeConfig::default())
        .await
        .expect("");
    let result = connect_async(ws_request(&bridge.ws_url(), "http://evil.example.com")).await;
    assert!(result.is_err());
    let wrong_port = connect_async(ws_request(&bridge.ws_url(), "http://127.0.0.1:1")).await;
    assert!(wrong_port.is_err());
    let origin = format!("http://127.0.0.1:{}", bridge.local_addr().port());
    let allowed = connect_async(ws_request(&bridge.ws_url(), &origin)).await;
    assert!(allowed.is_ok());
    if let Ok((mut ws, _)) = allowed {
        let _ = ws.close(None).await;
    }
    bridge.shutdown().await;
}
