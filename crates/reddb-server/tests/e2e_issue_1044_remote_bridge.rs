#[path = "support/ui_bridge_helpers.rs"]
mod ui_bridge_helpers;

use std::net::SocketAddr;
use std::sync::Arc;

use reddb_server::server::ui_bridge::{
    spawn_ui_bridge_remote, RemoteRedwireTarget, UiBridgeConfig,
};
use reddb_server::wire::tls::generate_self_signed_cert;
use reddb_server::wire::WireTlsConfig;
use reddb_server::RedDBRuntime;
use reddb_wire::redwire::{build_query_frame, MessageKind};
use tokio::net::TcpListener;
use tokio::time::timeout;
use tokio_tungstenite::connect_async;
use ui_bridge_helpers::{
    anonymous_handshake, next_frame, send_frame, ws_request, WsStream, TIMEOUT,
};

fn remote_runtime() -> Arc<RedDBRuntime> {
    Arc::new(RedDBRuntime::in_memory().expect("runtime"))
}

async fn spawn_remote_tcp() -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind tcp");
    let addr = listener.local_addr().expect("addr");
    let rt = remote_runtime();
    tokio::spawn(async move {
        let _ = reddb_server::wire::start_redwire_listener_on(listener, rt).await;
    });
    addr
}

async fn spawn_remote_tls() -> (SocketAddr, Vec<u8>) {
    let (cert_pem, key_pem) = generate_self_signed_cert("localhost").expect("self-signed cert");
    let dir = tempfile::tempdir().expect("temp dir");
    let cert_path = dir.path().join("cert.pem");
    let key_path = dir.path().join("key.pem");
    std::fs::write(&cert_path, &cert_pem).expect("write cert");
    std::fs::write(&key_path, &key_pem).expect("write key");
    let tls_config = WireTlsConfig {
        cert_path,
        key_path,
    };

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind tls");
    let addr = listener.local_addr().expect("addr");
    let rt = remote_runtime();
    tokio::spawn(async move {
        let _dir = dir;
        let _ = reddb_server::wire::start_redwire_tls_listener_on(listener, rt, &tls_config).await;
    });
    (addr, cert_pem.into_bytes())
}

async fn assert_query_round_trip(ws: &mut WsStream, buf: &mut Vec<u8>) {
    send_frame(
        ws,
        &build_query_frame(10, "CREATE TABLE widgets (id INTEGER, name TEXT)")
            .expect("query frame"),
    )
    .await;
    let created = next_frame(ws, buf).await;
    assert_eq!(
        created.kind,
        MessageKind::Result,
        "create failed: {}",
        String::from_utf8_lossy(&created.payload)
    );

    send_frame(
        ws,
        &build_query_frame(11, "INSERT INTO widgets (id, name) VALUES (1, 'alpha')")
            .expect("query frame"),
    )
    .await;
    let inserted = next_frame(ws, buf).await;
    assert_eq!(inserted.kind, MessageKind::Result, "insert must Result");
    let insert_body = String::from_utf8_lossy(&inserted.payload);
    assert!(
        insert_body.contains("\"affected\":1"),
        "insert must report one affected row, got: {insert_body}"
    );

    send_frame(
        ws,
        &build_query_frame(12, "SELECT id, name FROM widgets WHERE id = 1").expect("query frame"),
    )
    .await;
    let selected = next_frame(ws, buf).await;
    assert_eq!(
        selected.kind,
        MessageKind::Result,
        "select must Result: {}",
        String::from_utf8_lossy(&selected.payload)
    );
}

#[tokio::test]
async fn bridge_runs_query_over_remote_tcp() {
    let remote = spawn_remote_tcp().await;

    let bridge = spawn_ui_bridge_remote(
        RemoteRedwireTarget {
            host: remote.ip().to_string(),
            port: remote.port(),
            ..Default::default()
        },
        UiBridgeConfig::default(),
    )
    .await
    .expect("bridge starts");
    let ws_url = bridge.ws_url();
    assert!(
        ws_url.starts_with(&format!("ws://127.0.0.1:{}", bridge.local_addr().port())),
        "the served WS endpoint must be loopback: {ws_url}"
    );

    let origin = format!("http://127.0.0.1:{}", bridge.local_addr().port());
    let (mut ws, _resp) = connect_async(ws_request(&ws_url, &origin))
        .await
        .expect("ws connects to loopback bridge");
    let mut buf = Vec::new();

    anonymous_handshake(&mut ws, &mut buf).await;
    assert_query_round_trip(&mut ws, &mut buf).await;

    let _ = ws.close(None).await;
    bridge.shutdown().await;
}

#[tokio::test]
async fn bridge_runs_query_over_remote_tls() {
    let (remote, ca_pem) = spawn_remote_tls().await;

    let bridge = spawn_ui_bridge_remote(
        RemoteRedwireTarget {
            host: remote.ip().to_string(),
            port: remote.port(),
            tls: true,
            ca_pem: Some(ca_pem),
        },
        UiBridgeConfig::default(),
    )
    .await
    .expect("bridge starts");

    let origin = format!("http://127.0.0.1:{}", bridge.local_addr().port());
    let (mut ws, _resp) = connect_async(ws_request(&bridge.ws_url(), &origin))
        .await
        .expect("ws connects to loopback bridge");
    let mut buf = Vec::new();

    anonymous_handshake(&mut ws, &mut buf).await;
    assert_query_round_trip(&mut ws, &mut buf).await;

    let _ = ws.close(None).await;
    bridge.shutdown().await;
}
