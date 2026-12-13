//! Issue #1044 / PRD #1041 — `red ui --server red://host` / `reds://host`
//! bridge to a remote RedWire endpoint.

#[path = "support/ui_bridge_ws.rs"]
mod ui_bridge_ws;

use std::net::SocketAddr;
use std::sync::Arc;

use reddb_server::server::ui_bridge::{
    spawn_ui_bridge_remote, RemoteRedwireTarget, UiBridgeConfig,
};
use reddb_server::wire::tls::generate_self_signed_cert;
use reddb_server::wire::WireTlsConfig;
use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_wire::redwire::MessageKind;
use tokio::net::TcpListener;
use ui_bridge_ws::WsClient;

fn remote_runtime() -> Arc<RedDBRuntime> {
    Arc::new(RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime"))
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
    let (cert_path, key_path) = (dir.path().join("cert.pem"), dir.path().join("key.pem"));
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

async fn assert_remote_round_trip(target: RemoteRedwireTarget, check_loopback_url: bool) {
    let bridge = spawn_ui_bridge_remote(target, UiBridgeConfig::default())
        .await
        .expect("bridge starts");
    let ws_url = bridge.ws_url();
    if check_loopback_url {
        assert!(
            ws_url.starts_with(&format!("ws://127.0.0.1:{}", bridge.local_addr().port())),
            "the served WS endpoint must be loopback: {ws_url}"
        );
    }
    let mut ws = WsClient::connect_loopback(&ws_url, bridge.local_addr().port()).await;
    let ok = ws.anonymous_handshake_reply("ui-bridge-remote-e2e").await;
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
async fn bridge_runs_query_over_remote_tcp() {
    let remote = spawn_remote_tcp().await;
    assert_remote_round_trip(
        RemoteRedwireTarget {
            host: remote.ip().to_string(),
            port: remote.port(),
            tls: false,
            ca_pem: None,
        },
        true,
    )
    .await;
}

#[tokio::test]
async fn bridge_runs_query_over_remote_tls() {
    let (remote, ca_pem) = spawn_remote_tls().await;
    assert_remote_round_trip(
        RemoteRedwireTarget {
            host: remote.ip().to_string(),
            port: remote.port(),
            tls: true,
            ca_pem: Some(ca_pem),
        },
        false,
    )
    .await;
}
