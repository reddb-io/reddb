//! Issue #1047 / PRD #1041 — `red server --ui` serves the pinned red-ui bundle
//! on the server's HTTP surface alongside the API.

use reddb_server::auth::{AuthConfig, AuthStore, Role};
use reddb_server::{RedDBOptions, RedDBRuntime, RedDBServer};
use std::io::{Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::sync::Arc;
use std::thread;
use std::time::Duration;
use tempfile::TempDir;

const INDEX_HTML: &[u8] = b"<!doctype html><html><head></head><body>red-ui</body></html>";
const APP_JS: &[u8] = b"console.log('red-ui boot')";

fn write_bundle() -> TempDir {
    let dir = TempDir::new().expect("tempdir");
    std::fs::write(dir.path().join("index.html"), INDEX_HTML).unwrap();
    std::fs::write(dir.path().join("app.js"), APP_JS).unwrap();
    std::fs::create_dir(dir.path().join("assets")).unwrap();
    std::fs::write(dir.path().join("assets/style.css"), b"body{margin:0}").unwrap();
    dir
}

struct ServerHandle {
    addr: SocketAddr,
    _join: thread::JoinHandle<std::io::Result<()>>,
}

fn start_server(server: RedDBServer) -> ServerHandle {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral loopback port");
    let addr = listener.local_addr().expect("server addr");
    ServerHandle {
        addr,
        _join: server.serve_in_background_on(listener),
    }
}

struct HttpReply {
    status: u16,
    content_type: Option<String>,
    body: Vec<u8>,
}

fn http_send(addr: SocketAddr, method: &str, path: &str, body: Option<&str>) -> HttpReply {
    let request = match body {
        Some(b) => format!(
            "{method} {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{b}",
            b.len()
        ),
        None => format!("{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"),
    };
    let mut stream = TcpStream::connect(addr).expect("connect");
    stream
        .set_read_timeout(Some(Duration::from_secs(30)))
        .unwrap();
    stream.write_all(request.as_bytes()).expect("write request");
    stream.shutdown(Shutdown::Write).expect("shutdown write");
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).expect("read response");
    let split = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .expect("http framing");
    let head = String::from_utf8_lossy(&raw[..split]);
    let status: u16 = head
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|s| s.parse().ok())
        .expect("status");
    let content_type = head
        .lines()
        .find_map(|l| {
            l.split_once(':')
                .filter(|(n, _)| n.eq_ignore_ascii_case("content-type"))
        })
        .map(|(_, v)| v.trim().to_string());
    HttpReply {
        status,
        content_type,
        body: raw[split + 4..].to_vec(),
    }
}

fn http_get(addr: SocketAddr, path: &str) -> HttpReply {
    http_send(addr, "GET", path, None)
}

#[test]
fn serves_bundle_root_and_assets_on_http_surface() {
    let bundle = write_bundle();
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    let handle = start_server(RedDBServer::new(runtime).with_ui_dir(bundle.path().to_path_buf()));

    for (path, ct, expected_body) in [
        ("/", "text/html; charset=utf-8", Some(INDEX_HTML)),
        ("/app.js", "text/javascript; charset=utf-8", Some(APP_JS)),
        ("/assets/style.css", "text/css; charset=utf-8", None),
    ] {
        let reply = http_get(handle.addr, path);
        assert_eq!(reply.status, 200, "GET {path}");
        assert_eq!(reply.content_type.as_deref(), Some(ct));
        if let Some(body) = expected_body {
            assert_eq!(reply.body, body);
        }
    }
    assert_eq!(http_get(handle.addr, "/does-not-exist.js").status, 404);
    assert_eq!(http_get(handle.addr, "/health/live").status, 200);
}

#[test]
fn reach_follows_the_bind_address() {
    let bundle = write_bundle();
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    let handle = start_server(RedDBServer::new(runtime).with_ui_dir(bundle.path().to_path_buf()));

    assert!(
        handle.addr.ip().is_loopback(),
        "default bind keeps the UI localhost-only: {}",
        handle.addr
    );
    let index = http_get(handle.addr, "/");
    assert_eq!(index.status, 200);
    assert_eq!(index.body, INDEX_HTML);
}

#[test]
fn assets_are_public_but_data_endpoint_requires_auth() {
    let bundle = write_bundle();
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    let store = Arc::new(AuthStore::new(AuthConfig {
        enabled: true,
        require_auth: true,
        ..Default::default()
    }));
    store.create_user("alice", "secret", Role::Admin).unwrap();
    runtime.set_auth_store(Arc::clone(&store));
    let handle = start_server(
        RedDBServer::new(runtime)
            .with_auth(store)
            .with_ui_dir(bundle.path().to_path_buf()),
    );

    let index = http_get(handle.addr, "/");
    assert_eq!(index.status, 200, "inert assets are public on an authed DB");
    let js = http_get(handle.addr, "/app.js");
    assert_eq!(js.status, 200);
    assert_eq!(js.body, APP_JS);
    assert!(
        !String::from_utf8_lossy(&index.body)
            .to_lowercase()
            .contains("secret"),
        "served asset must not carry any credential"
    );

    let query = http_send(
        handle.addr,
        "POST",
        "/query",
        Some("{\"query\":\"SELECT 1\"}"),
    );
    assert_eq!(
        query.status, 401,
        "unauthenticated query must be rejected on an authed DB"
    );
}

#[test]
fn without_ui_flag_root_is_api_discovery() {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    let handle = start_server(RedDBServer::new(runtime));

    let root = http_get(handle.addr, "/");
    assert_eq!(root.status, 200);
    assert_eq!(
        root.content_type.as_deref(),
        Some("application/json"),
        "API-only root stays the discovery document"
    );
    assert_eq!(
        http_get(handle.addr, "/app.js").status,
        404,
        "no bundle is served without --ui"
    );
}
