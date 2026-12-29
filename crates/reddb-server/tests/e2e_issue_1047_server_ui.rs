use reddb_server::auth::{AuthConfig, AuthStore, Role};
use reddb_server::{RedDBOptions, RedDBRuntime, RedDBServer};
use std::io::{Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::sync::Arc;
use std::thread;
use std::time::Duration;
use tempfile::TempDir;

fn write_bundle() -> TempDir {
    let dir = TempDir::new().expect("tempdir");
    std::fs::write(
        dir.path().join("index.html"),
        b"<!doctype html><html><head></head><body>red-ui</body></html>",
    )
    .unwrap();
    std::fs::write(dir.path().join("app.js"), b"console.log('red-ui boot')").unwrap();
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
    let join = server.serve_in_background_on(listener);
    ServerHandle { addr, _join: join }
}

struct HttpReply {
    status: u16,
    content_type: Option<String>,
    body: Vec<u8>,
}

fn http_get(addr: SocketAddr, path: &str, bearer: Option<&str>) -> HttpReply {
    let auth_line = bearer
        .map(|t| format!("Authorization: Bearer {t}\r\n"))
        .unwrap_or_default();
    let request =
        format!("GET {path} HTTP/1.1\r\nHost: localhost\r\n{auth_line}Connection: close\r\n\r\n");
    let mut stream = TcpStream::connect(addr).expect("connect");
    stream
        .set_read_timeout(Some(Duration::from_secs(30)))
        .unwrap();
    stream.write_all(request.as_bytes()).expect("write request");
    stream.shutdown(Shutdown::Write).expect("shutdown write");
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).expect("read response");
    parse_reply(&raw)
}

fn http_post(addr: SocketAddr, path: &str, body: &str) -> HttpReply {
    let request = format!(
        "POST {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    let mut stream = TcpStream::connect(addr).expect("connect");
    stream
        .set_read_timeout(Some(Duration::from_secs(30)))
        .unwrap();
    stream.write_all(request.as_bytes()).expect("write request");
    stream.shutdown(Shutdown::Write).expect("shutdown write");
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).expect("read response");
    parse_reply(&raw)
}

fn parse_reply(raw: &[u8]) -> HttpReply {
    let split = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .expect("http framing");
    let head = String::from_utf8_lossy(&raw[..split]);
    let body = raw[split + 4..].to_vec();
    let mut lines = head.lines();
    let status: u16 = lines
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
        body,
    }
}

#[test]
fn serves_bundle_root_and_assets_on_http_surface() {
    let bundle = write_bundle();
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    let server = RedDBServer::new(runtime).with_ui_dir(bundle.path().to_path_buf());
    let handle = start_server(server);

    let index = http_get(handle.addr, "/", None);
    assert_eq!(index.status, 200, "GET / serves the bundle index");
    assert_eq!(
        index.content_type.as_deref(),
        Some("text/html; charset=utf-8")
    );
    assert_eq!(
        index.body,
        b"<!doctype html><html><head></head><body>red-ui</body></html>"
    );

    let js = http_get(handle.addr, "/app.js", None);
    assert_eq!(js.status, 200);
    assert_eq!(
        js.content_type.as_deref(),
        Some("text/javascript; charset=utf-8")
    );
    assert_eq!(js.body, b"console.log('red-ui boot')");

    let css = http_get(handle.addr, "/assets/style.css", None);
    assert_eq!(css.status, 200);
    assert_eq!(css.content_type.as_deref(), Some("text/css; charset=utf-8"));

    let missing = http_get(handle.addr, "/does-not-exist.js", None);
    assert_eq!(missing.status, 404);

    let health = http_get(handle.addr, "/health/live", None);
    assert_eq!(health.status, 200);
}

#[test]
fn reach_follows_the_bind_address() {
    let bundle = write_bundle();
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    let server = RedDBServer::new(runtime).with_ui_dir(bundle.path().to_path_buf());
    let handle = start_server(server);

    assert!(
        handle.addr.ip().is_loopback(),
        "default bind keeps the UI localhost-only: {}",
        handle.addr
    );

    let index = http_get(handle.addr, "/", None);
    assert_eq!(index.status, 200);
    assert_eq!(index.body, write_bundle_index());
}

fn write_bundle_index() -> Vec<u8> {
    b"<!doctype html><html><head></head><body>red-ui</body></html>".to_vec()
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
    let server = RedDBServer::new(runtime)
        .with_auth(store)
        .with_ui_dir(bundle.path().to_path_buf());
    let handle = start_server(server);

    let index = http_get(handle.addr, "/", None);
    assert_eq!(index.status, 200, "inert assets are public on an authed DB");
    let js = http_get(handle.addr, "/app.js", None);
    assert_eq!(js.status, 200);
    assert_eq!(js.body, b"console.log('red-ui boot')");
    assert!(
        !String::from_utf8_lossy(&index.body)
            .to_lowercase()
            .contains("secret"),
        "served asset must not carry any credential"
    );

    let query = http_post(handle.addr, "/query", "{\"query\":\"SELECT 1\"}");
    assert_eq!(
        query.status, 401,
        "unauthenticated query must be rejected on an authed DB"
    );
}

#[test]
fn without_ui_flag_root_is_api_discovery() {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    let server = RedDBServer::new(runtime);
    let handle = start_server(server);

    let root = http_get(handle.addr, "/", None);
    assert_eq!(root.status, 200);
    assert_eq!(
        root.content_type.as_deref(),
        Some("application/json"),
        "API-only root stays the discovery document"
    );

    let asset = http_get(handle.addr, "/app.js", None);
    assert_eq!(asset.status, 404, "no bundle is served without --ui");
}
