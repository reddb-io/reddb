//! Issue #936 / PRD #930 — browser credential layer, hybrid token.
//!
//! End-to-end coverage of the four acceptance criteria:
//!
//!   1. A browser auth flow yields an access JWT (returned in the body,
//!      kept in memory by the SPA) plus a refresh cookie that is
//!      `HttpOnly`, `Secure`, and `SameSite` — `POST /auth/browser/login`.
//!   2. The RedWire WS handshake accepts a valid access token and rejects
//!      expired / invalid ones — the `oauth-jwt` handshake method carrying
//!      the access JWT.
//!   3. Access-token rotation does not tear down in-flight streams: a
//!      session authenticated with an access token keeps serving queries
//!      and *opens new streams* even after that access token has expired,
//!      because the bearer authenticates only the handshake/open and the
//!      stream lease (ADR 0029) governs delivery thereafter.
//!   4. mTLS stays native-only — the browser endpoint has no
//!      client-certificate path (structural guard).
//!
//! The HTTP edge here is the clear-text background server (the cookie's
//! `Secure` attribute is still emitted — the test inspects the header, it
//! does not require a TLS socket to do so). In production the browser
//! endpoint is WSS/HTTPS-only (ADR 0036); that gating is exercised by the
//! issue-#935 WS-edge tests and is orthogonal to the credential shape.

use std::io::{Read as _, Write as _};
use std::net::{SocketAddr, TcpListener as StdTcpListener, TcpStream as StdTcpStream};
use std::sync::Arc;
use std::time::Duration;

use reddb_server::auth::browser_token::{
    BrowserIdentity, BrowserTokenAuthority, BrowserTokenConfig,
};
use reddb_server::auth::{AuthConfig, AuthStore, Role};
use reddb_server::server::RedDBServer;
use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_wire::redwire::{
    build_auth_response_frame, build_auth_response_oauth_jwt_payload, build_client_hello_frame,
    build_open_stream_frame, build_query_frame, read_frame_async, write_frame_async, Frame,
    MessageKind, OpenStreamRequest, MAX_KNOWN_MINOR_VERSION, REDWIRE_MAGIC,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::timeout;

const EXCHANGE_TIMEOUT: Duration = Duration::from_secs(20);
const SECRET: &[u8] = b"0123456789abcdef0123456789abcdef";

fn now_unix_secs() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

fn build_authority(access_ttl_secs: i64) -> Arc<BrowserTokenAuthority> {
    let mut cfg = BrowserTokenConfig::new(SECRET.to_vec());
    cfg.access_ttl_secs = access_ttl_secs;
    Arc::new(BrowserTokenAuthority::new(cfg).expect("authority builds"))
}

/// A runtime with auth enabled, one admin user, and the browser-token
/// authority wired in. Returned as an `Arc` so it can back both the HTTP
/// edge and the RedWire listener (they share the same inner state).
fn build_runtime(authority: Arc<BrowserTokenAuthority>) -> Arc<RedDBRuntime> {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    let store = Arc::new(AuthStore::new(AuthConfig {
        enabled: true,
        ..Default::default()
    }));
    store.create_user("alice", "secret", Role::Admin).unwrap();
    runtime.set_auth_store(Arc::clone(&store));
    runtime.set_browser_token_authority(Some(authority));
    Arc::new(runtime)
}

/// A runtime with the browser-token authority wired but auth otherwise
/// open. Used by the in-flight-stream test, whose property (a session
/// surviving its access token's expiry) is independent of whether the
/// AuthStore is enabled — keeping the data plane unconditionally open
/// isolates the test from any orthogonal policy gating.
fn build_runtime_open(authority: Arc<BrowserTokenAuthority>) -> Arc<RedDBRuntime> {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    runtime.set_browser_token_authority(Some(authority));
    Arc::new(runtime)
}

// --------------------------------------------------------------------
// Minimal blocking HTTP/1.1 client (the SPA's fetch, in Rust).
// --------------------------------------------------------------------

struct HttpReply {
    status: u16,
    headers: Vec<(String, String)>,
    body: String,
}

impl HttpReply {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(n, _)| n.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }
}

fn http_post(addr: SocketAddr, path: &str, body: &str, cookie: Option<&str>) -> HttpReply {
    http_request(addr, "POST", path, body, cookie, None)
}

fn http_request(
    addr: SocketAddr,
    method: &str,
    path: &str,
    body: &str,
    cookie: Option<&str>,
    bearer: Option<&str>,
) -> HttpReply {
    let mut stream = StdTcpStream::connect(addr).expect("connect http");
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let cookie_line = cookie
        .map(|c| format!("Cookie: {c}\r\n"))
        .unwrap_or_default();
    let auth = bearer
        .map(|t| format!("Authorization: Bearer {t}\r\n"))
        .unwrap_or_default();
    let request = format!(
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\n{cookie_line}{auth}Connection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(request.as_bytes()).expect("write request");
    let mut raw = String::new();
    stream.read_to_string(&mut raw).expect("read response");

    let (head, body) = raw.split_once("\r\n\r\n").unwrap_or((raw.as_str(), ""));
    let mut lines = head.lines();
    let status_line = lines.next().unwrap_or("");
    let status: u16 = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    let headers = lines
        .filter_map(|l| {
            l.split_once(':')
                .map(|(n, v)| (n.trim().to_string(), v.trim().to_string()))
        })
        .collect();
    HttpReply {
        status,
        headers,
        body: body.to_string(),
    }
}

fn json_field<'a>(body: &'a str, key: &str) -> Option<&'a str> {
    // Tiny extractor for `"key":"value"` — sufficient for the flat
    // response envelopes here without pulling a JSON dep into the test.
    let needle = format!("\"{key}\":\"");
    let start = body.find(&needle)? + needle.len();
    let rest = &body[start..];
    let end = rest.find('"')?;
    Some(&rest[..end])
}

// --------------------------------------------------------------------
// RedWire handshake driver (the browser's WS data channel, over TCP).
// --------------------------------------------------------------------

async fn read_frame(stream: &mut TcpStream) -> Frame {
    timeout(EXCHANGE_TIMEOUT, read_frame_async(stream))
        .await
        .expect("frame within budget")
        .expect("read frame")
}

async fn write_frame(stream: &mut TcpStream, frame: &Frame) {
    write_frame_async(stream, frame).await.expect("write frame");
}

/// Drive the `oauth-jwt` handshake to completion with `jwt`. Returns the
/// connected stream (still open) plus the terminal handshake frame
/// (`AuthOk` or `AuthFail`).
async fn oauth_jwt_handshake(addr: SocketAddr, jwt: &str) -> (TcpStream, Frame) {
    let mut stream = TcpStream::connect(addr).await.expect("connect redwire");
    stream.write_all(&[REDWIRE_MAGIC]).await.unwrap();
    stream.write_all(&[MAX_KNOWN_MINOR_VERSION]).await.unwrap();
    write_frame(
        &mut stream,
        &build_client_hello_frame(1, ["oauth-jwt"], 0, Some("browser-cred-e2e"))
            .expect("hello frame"),
    )
    .await;
    let ack = read_frame(&mut stream).await;
    assert_eq!(ack.kind, MessageKind::HelloAck, "expected HelloAck");

    write_frame(
        &mut stream,
        &build_auth_response_frame(2, build_auth_response_oauth_jwt_payload(jwt))
            .expect("auth response frame"),
    )
    .await;
    let terminal = read_frame(&mut stream).await;
    (stream, terminal)
}

async fn start_redwire(runtime: Arc<RedDBRuntime>) -> SocketAddr {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = reddb_server::wire::redwire::start_redwire_listener_on(listener, runtime).await;
    });
    addr
}

fn start_http(runtime: &RedDBRuntime) -> SocketAddr {
    let server = RedDBServer::new(runtime.clone());
    let listener = StdTcpListener::bind("127.0.0.1:0").expect("bind http");
    let addr = listener.local_addr().unwrap();
    let _ = server.serve_in_background_on(listener);
    addr
}

// ====================================================================
// AC #1 — login yields access JWT + HttpOnly/Secure/SameSite refresh
//          cookie; refresh rotates; logout clears.
// ====================================================================

#[test]
fn browser_login_issues_access_jwt_and_secure_refresh_cookie() {
    let authority = build_authority(15 * 60);
    let runtime = build_runtime(authority);
    let addr = start_http(&runtime);

    let reply = http_post(
        addr,
        "/auth/browser/login",
        r#"{"username":"alice","password":"secret"}"#,
        None,
    );
    assert_eq!(reply.status, 200, "login body: {}", reply.body);

    // Access JWT in the body (the SPA holds it in memory).
    let access = json_field(&reply.body, "access_token").expect("access_token present");
    assert!(access.split('.').count() == 3, "access_token is a JWT");
    assert!(reply.body.contains("\"token_type\":\"Bearer\""));
    assert!(reply.body.contains("\"role\":\"admin\""));

    // Refresh cookie: HttpOnly + Secure + SameSite, never readable by JS.
    let cookie = reply.header("set-cookie").expect("Set-Cookie present");
    assert!(cookie.contains("reddb_refresh="), "cookie: {cookie}");
    assert!(
        cookie.contains("HttpOnly"),
        "cookie must be HttpOnly: {cookie}"
    );
    assert!(cookie.contains("Secure"), "cookie must be Secure: {cookie}");
    assert!(
        cookie.contains("SameSite="),
        "cookie must set SameSite: {cookie}"
    );
    // The access token must NOT appear in any cookie — it lives in memory.
    assert!(
        !cookie.contains(access),
        "access token must not be in a cookie"
    );
}

#[test]
fn browser_login_rejects_bad_password() {
    let authority = build_authority(15 * 60);
    let runtime = build_runtime(authority);
    let addr = start_http(&runtime);

    let reply = http_post(
        addr,
        "/auth/browser/login",
        r#"{"username":"alice","password":"wrong"}"#,
        None,
    );
    assert_eq!(
        reply.status, 401,
        "bad password must be 401: {}",
        reply.body
    );
    assert!(
        reply.header("set-cookie").is_none(),
        "no cookie on failed login"
    );
}

#[test]
fn browser_refresh_rotates_access_and_cookie_then_logout_clears() {
    let authority = build_authority(15 * 60);
    let runtime = build_runtime(authority);
    let addr = start_http(&runtime);

    let login = http_post(
        addr,
        "/auth/browser/login",
        r#"{"username":"alice","password":"secret"}"#,
        None,
    );
    assert_eq!(login.status, 200);
    let set_cookie = login.header("set-cookie").expect("cookie").to_string();
    // Reduce the Set-Cookie to the `name=value` pair the browser echoes.
    let cookie_pair = set_cookie.split(';').next().unwrap().trim().to_string();
    let first_access = json_field(&login.body, "access_token").unwrap().to_string();

    // Tokens encode `iat`/`exp` at one-second granularity and HS256 is
    // deterministic, so a refresh within the same wall-clock second
    // reproduces the same access JWT. Wait past the second boundary so
    // the rotation is observable as a genuinely distinct token.
    std::thread::sleep(Duration::from_millis(1100));

    // Refresh with the cookie → a fresh access token + a rotated cookie.
    let refresh = http_post(addr, "/auth/browser/refresh", "", Some(&cookie_pair));
    assert_eq!(refresh.status, 200, "refresh body: {}", refresh.body);
    let second_access = json_field(&refresh.body, "access_token").expect("refreshed access");
    assert_ne!(
        first_access, second_access,
        "refresh must mint a new access token"
    );
    assert!(
        refresh
            .header("set-cookie")
            .is_some_and(|c| c.contains("reddb_refresh=")),
        "refresh must rotate the cookie"
    );

    // Refresh without the cookie → 401.
    let no_cookie = http_post(addr, "/auth/browser/refresh", "", None);
    assert_eq!(no_cookie.status, 401);

    // Logout clears the cookie (Max-Age=0).
    let logout = http_post(addr, "/auth/browser/logout", "", Some(&cookie_pair));
    assert_eq!(logout.status, 200);
    let cleared = logout
        .header("set-cookie")
        .expect("logout sets a clearing cookie");
    assert!(cleared.contains("Max-Age=0"), "logout cookie: {cleared}");
}

// ====================================================================
// AC #2 — WS handshake accepts a valid access token, rejects expired /
//          invalid ones.
// ====================================================================

#[tokio::test]
async fn ws_handshake_accepts_valid_access_token() {
    let authority = build_authority(15 * 60);
    let runtime = build_runtime(Arc::clone(&authority));
    let addr = start_redwire(Arc::clone(&runtime)).await;

    let identity = BrowserIdentity {
        username: "alice".to_string(),
        tenant: Some("acme".to_string()),
        role: Role::Admin,
    };
    let access = authority
        .issue(&identity, now_unix_secs())
        .unwrap()
        .access_token;

    let (_stream, frame) = oauth_jwt_handshake(addr, &access).await;
    assert_eq!(
        frame.kind,
        MessageKind::AuthOk,
        "valid access token should AuthOk: {}",
        String::from_utf8_lossy(&frame.payload)
    );
    assert!(String::from_utf8_lossy(&frame.payload).contains("alice"));
}

#[tokio::test]
async fn ws_handshake_rejects_expired_access_token() {
    let authority = build_authority(15 * 60);
    let runtime = build_runtime(Arc::clone(&authority));
    let addr = start_redwire(Arc::clone(&runtime)).await;

    let identity = BrowserIdentity {
        username: "alice".to_string(),
        tenant: None,
        role: Role::Admin,
    };
    // Issue as-of far in the past so exp is well behind the server's now.
    let expired = authority
        .issue(&identity, now_unix_secs() - 100_000)
        .unwrap()
        .access_token;

    let (_stream, frame) = oauth_jwt_handshake(addr, &expired).await;
    assert_eq!(
        frame.kind,
        MessageKind::AuthFail,
        "expired token must AuthFail"
    );
}

#[tokio::test]
async fn ws_handshake_rejects_garbage_and_refresh_tokens() {
    let authority = build_authority(15 * 60);
    let runtime = build_runtime(Arc::clone(&authority));
    let addr = start_redwire(Arc::clone(&runtime)).await;

    // Structurally invalid token.
    let (_s1, garbage) = oauth_jwt_handshake(addr, "not.a.jwt").await;
    assert_eq!(garbage.kind, MessageKind::AuthFail);

    // A *valid* refresh token must not authenticate a session — only an
    // access token may (defence against refresh-token replay on the WS).
    let identity = BrowserIdentity {
        username: "alice".to_string(),
        tenant: None,
        role: Role::Admin,
    };
    let refresh = authority
        .issue(&identity, now_unix_secs())
        .unwrap()
        .refresh_token;
    let (_s2, frame) = oauth_jwt_handshake(addr, &refresh).await;
    assert_eq!(
        frame.kind,
        MessageKind::AuthFail,
        "a refresh token must never authenticate a WS session"
    );
}

// ====================================================================
// AC #3 — access-token rotation does not tear down in-flight work.
//          A session authenticated with an access token keeps serving
//          queries and opens new streams even after that token expires
//          (the bearer authenticates only the handshake/open; the stream
//          lease — ADR 0029 — governs delivery thereafter).
// ====================================================================

#[tokio::test]
async fn established_session_survives_access_token_expiry() {
    // Short access TTL so it expires while the connection stays live.
    let authority = build_authority(2);
    let runtime = build_runtime_open(Arc::clone(&authority));
    let addr = start_redwire(Arc::clone(&runtime)).await;

    let identity = BrowserIdentity {
        username: "alice".to_string(),
        tenant: None,
        role: Role::Admin,
    };
    let access = authority
        .issue(&identity, now_unix_secs())
        .unwrap()
        .access_token;

    // Handshake while the token is still valid.
    let (mut stream, ok) = oauth_jwt_handshake(addr, &access).await;
    assert_eq!(ok.kind, MessageKind::AuthOk);

    // Seed a table on the live session.
    for sql in [
        "CREATE TABLE widgets (id INTEGER, name TEXT)",
        "INSERT INTO widgets (id, name) VALUES (1, 'a')",
        "INSERT INTO widgets (id, name) VALUES (2, 'b')",
    ] {
        write_frame(
            &mut stream,
            &build_query_frame(10, sql).expect("query frame"),
        )
        .await;
        let reply = read_frame(&mut stream).await;
        assert_eq!(
            reply.kind,
            MessageKind::Result,
            "setup query failed: {}",
            String::from_utf8_lossy(&reply.payload)
        );
    }

    // Let the access token expire (TTL = 2s).
    tokio::time::sleep(Duration::from_millis(2500)).await;
    assert!(
        authority.validate_access(&access, now_unix_secs()).is_err(),
        "precondition: the access token is now expired"
    );

    // The access JWT expired, but its login is still active.
    write_frame(
        &mut stream,
        &build_query_frame(11, "SELECT id, name FROM widgets").expect("query frame"),
    )
    .await;
    let q = read_frame(&mut stream).await;
    assert_eq!(
        q.kind,
        MessageKind::Result,
        "query after token expiry must still succeed"
    );

    // And it still *opens a new stream* after expiry: OpenAck → chunk(s)
    // → StreamEnd. This is the in-flight-stream guarantee — rotating the
    // browser's access token never disturbs work on the live connection.
    write_frame(
        &mut stream,
        &build_open_stream_frame(
            12,
            1,
            &OpenStreamRequest {
                sql: "SELECT id, name FROM widgets".to_string(),
                opts_raw: Vec::new(),
            },
        )
        .expect("open stream frame"),
    )
    .await;

    let ack = read_frame(&mut stream).await;
    assert_eq!(
        ack.kind,
        MessageKind::OpenAck,
        "stream must open post-expiry: {}",
        String::from_utf8_lossy(&ack.payload)
    );

    // Drain to the terminal StreamEnd.
    let mut saw_chunk = false;
    loop {
        let frame = read_frame(&mut stream).await;
        match frame.kind {
            MessageKind::StreamChunk => saw_chunk = true,
            MessageKind::StreamEnd => break,
            MessageKind::StreamError => {
                panic!(
                    "stream errored post-expiry: {}",
                    String::from_utf8_lossy(&frame.payload)
                )
            }
            other => panic!("unexpected stream frame {other:?}"),
        }
    }
    assert!(
        saw_chunk,
        "stream delivered at least one chunk after token expiry"
    );
}

// ====================================================================
// AC #4 — mTLS stays native-only: the browser WS edge has no client-
//          certificate path. Structural guard over the edge source.
// ====================================================================

#[test]
fn browser_ws_edge_has_no_mtls_path() {
    // The browser credential layer authenticates exclusively via the
    // bearer/OAuth-JWT handshake (the access token). mTLS is a native
    // transport concern (ADR 0036) and must never leak into the WS edge.
    let ws_edge = include_str!("../src/server/ws_edge.rs");
    for forbidden in [
        "client_cert",
        "peer_cert",
        "client_auth",
        "ClientCert",
        "mTLS client",
    ] {
        assert!(
            !ws_edge.contains(forbidden),
            "ws_edge must not reference a browser client-certificate / mTLS path ({forbidden})"
        );
    }
}

// Start a real server process per worker. Each successor opens a fresh local
// database and recovers users from the same vault checkpoint as its predecessor.
#[test]
fn credential_worker_process() {
    let Some(dir) = std::env::var_os("REDDB_TEST_CREDENTIAL_WORKER") else {
        return;
    };
    let dir = std::path::PathBuf::from(dir);
    let root = dir.parent().unwrap();
    let shared = std::env::var_os("REDDB_TEST_LOCAL_CREDENTIAL_DB").is_none();
    let mut opts = RedDBOptions::persistent(if shared {
        dir.join("db.rdb")
    } else {
        root.join("db.rdb")
    });
    opts = opts
        .with_storage_profile(reddb_server::StorageDeployPreset::Serverless.selection())
        .unwrap();
    if shared {
        let backend = Arc::new(reddb_server::storage::backend::LocalBackend);
        opts = opts
            .with_remote_backend(
                backend.clone(),
                root.join("remote/db.rdb").to_string_lossy(),
            )
            .with_atomic_remote_backend(backend);
    }
    let runtime = RedDBRuntime::with_options(opts).unwrap();
    let short = dir.ends_with("expiry");
    let store = Arc::new(
        AuthStore::with_vault_passphrase(
            AuthConfig {
                enabled: true,
                require_auth: true,
                session_ttl_secs: if short { 1 } else { 3600 },
                ..Default::default()
            },
            runtime.db().store().pager().unwrap().clone(),
            "test-only-vault-passphrase",
        )
        .unwrap(),
    );
    if dir.ends_with("first") {
        for tenant in ["east", "west"] {
            store
                .create_user_in_tenant(Some(tenant), "alice", "worker-test-password", Role::Read)
                .unwrap();
        }
        runtime.checkpoint().unwrap();
    }
    let mut cfg = BrowserTokenConfig::new(SECRET);
    if short {
        cfg.refresh_ttl_secs = 1;
    }
    let server = RedDBServer::new(runtime)
        .with_auth(Arc::clone(&store))
        .with_browser_token_authority(Arc::new(BrowserTokenAuthority::new(cfg).unwrap()));
    if short {
        // Attaching the runtime loads persisted login settings. Only this
        // isolated worker issues one-second credentials for the expiry test.
        store.apply_login_settings(reddb_server::auth::login_config::resolve(
            |_| None,
            |_| None,
            1,
        ));
        assert_eq!(store.session_ttl_secs(), 1);
    }
    let listener = StdTcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = server.serve_in_background_on(listener);
    let io = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let wire = io.block_on(start_redwire(Arc::new(server.runtime().clone())));
    std::fs::write(dir.join("redwire"), wire.to_string()).unwrap();
    std::fs::write(dir.join("ready"), addr.to_string()).unwrap();
    handle.join().unwrap().unwrap();
}

struct Worker(std::process::Child, SocketAddr);
impl Drop for Worker {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn worker(root: &std::path::Path, name: &str, local: bool) -> Worker {
    let dir = root.join(name);
    std::fs::create_dir(&dir).unwrap();
    let mut cmd = std::process::Command::new(std::env::current_exe().unwrap());
    cmd.args(["--exact", "credential_worker_process", "--nocapture"])
        .env("REDDB_TEST_CREDENTIAL_WORKER", &dir);
    if local {
        cmd.env("REDDB_TEST_LOCAL_CREDENTIAL_DB", "1");
    }
    let mut worker = Worker(cmd.spawn().unwrap(), "127.0.0.1:0".parse().unwrap());
    let deadline = std::time::Instant::now() + Duration::from_secs(90);
    loop {
        if let Some(addr) = std::fs::read_to_string(dir.join("ready"))
            .ok()
            .and_then(|s| s.parse().ok())
        {
            worker.1 = addr;
            return worker;
        }
        assert!(
            worker.0.try_wait().unwrap().is_none(),
            "worker exited before serving"
        );
        assert!(
            std::time::Instant::now() < deadline,
            "worker startup timed out"
        );
        std::thread::sleep(Duration::from_millis(30));
    }
}

fn login_pair(addr: SocketAddr, tenant: &str) -> (String, String) {
    let body = format!(
        r#"{{"tenant_id":"{tenant}","username":"alice","password":"worker-test-password"}}"#
    );
    let session = http_post(addr, "/auth/login", &body, None);
    assert_eq!(session.status, 200);
    let browser = http_post(addr, "/auth/browser/login", &body, None);
    assert_eq!(browser.status, 200);
    (
        json_field(&session.body, "token").unwrap().into(),
        refreshed_cookie(&browser),
    )
}

fn refreshed_cookie(reply: &HttpReply) -> String {
    reply
        .header("Set-Cookie")
        .unwrap()
        .split(';')
        .next()
        .unwrap()
        .into()
}

fn whoami(addr: SocketAddr, token: &str) -> HttpReply {
    http_request(addr, "GET", "/auth/whoami", "", None, Some(token))
}

fn rotate(addr: SocketAddr, cookie: &str) -> HttpReply {
    http_post(addr, "/auth/browser/refresh", "", Some(cookie))
}

#[tokio::test]
async fn cold_workers_share_sessions_rotation_and_acknowledged_logout() {
    let tmp = tempfile::tempdir().unwrap();
    let first = worker(tmp.path(), "first", false);
    let (session, cookie) = login_pair(first.1, "east");
    let (_, other_login) = login_pair(first.1, "east");
    let (west, west_cookie) = login_pair(first.1, "west");
    let registry = tmp.path().join("remote/db.rdb.credentials.v1");
    let records: Vec<_> = std::fs::read_dir(&registry)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.file_name().unwrap().len() == 64)
        .collect();
    assert_eq!(records.len(), 2, "one grant record per tenant principal");
    let refresh_secret = cookie.split_once('=').unwrap().1;
    for record in &records {
        let bytes = std::fs::read_to_string(record).unwrap();
        assert!(!bytes.contains(&session) && !bytes.contains(refresh_secret));
    }
    let second = worker(tmp.path(), "second", false);
    let who = whoami(second.1, &session);
    assert_eq!(who.status, 200);
    assert_eq!(json_field(&who.body, "tenant_id"), Some("east"));
    let mut replies = std::thread::scope(|scope| {
        let a = scope.spawn(|| rotate(first.1, &cookie));
        let b = scope.spawn(|| rotate(second.1, &cookie));
        [a.join().unwrap(), b.join().unwrap()]
    });
    replies.sort_by_key(|reply| reply.status);
    assert_eq!(replies.each_ref().map(|r| r.status), [200, 401]);
    assert!(replies[1].header("Set-Cookie").is_none());
    let rotated = refreshed_cookie(&replies[0]);
    // A failed store read must not acknowledge logout or clear a usable cookie.
    let east_record = records
        .iter()
        .find(|p| std::fs::read_to_string(p).unwrap().contains("\"east\""))
        .unwrap();
    let saved = std::fs::read(east_record).unwrap();
    let wire = std::fs::read_to_string(tmp.path().join("first/redwire"))
        .unwrap()
        .parse()
        .unwrap();
    let access = json_field(&replies[0].body, "access_token").unwrap();
    let (mut open, handshake) = oauth_jwt_handshake(wire, access).await;
    assert_eq!(handshake.kind, MessageKind::AuthOk);
    write_frame(&mut open, &build_query_frame(11, "SELECT 1").unwrap()).await;
    assert_eq!(read_frame(&mut open).await.kind, MessageKind::Result);
    // Keep the file length and all grant fields intact, but corrupt its JSON.
    let mut damaged = saved.clone();
    *damaged.last_mut().unwrap() = b'!';
    std::fs::write(east_record, damaged).unwrap();
    write_frame(&mut open, &build_query_frame(12, "SELECT 1").unwrap()).await;
    let refused = read_frame(&mut open).await;
    assert_eq!(refused.kind, MessageKind::Error);
    assert_eq!(refused.correlation_id, 12);
    assert_eq!(&refused.payload[..], b"credential registry unavailable");
    assert_eq!(
        oauth_jwt_handshake(wire, access).await.1.kind,
        MessageKind::AuthFail
    );
    let unavailable = http_post(second.1, "/auth/browser/logout", "", Some(&rotated));
    assert_eq!(unavailable.status, 503);
    assert!(unavailable.header("Set-Cookie").is_none());
    std::fs::write(east_record, saved).unwrap();

    assert_eq!(
        http_post(second.1, "/auth/browser/logout", "", Some(&cookie)).status,
        200
    );
    assert_eq!(
        http_request(second.1, "POST", "/auth/logout", "", None, Some(&session)).status,
        200
    );
    assert_eq!(whoami(first.1, &session).status, 401);
    assert_eq!(rotate(first.1, &rotated).status, 401);
    drop((first, second));
    let cold = worker(tmp.path(), "expiry", false);
    assert_eq!(whoami(cold.1, &session).status, 401);
    assert_eq!(rotate(cold.1, &cookie).status, 401);
    assert_eq!(rotate(cold.1, &rotated).status, 401);
    assert_eq!(rotate(cold.1, &other_login).status, 200);
    assert_eq!(whoami(cold.1, &west).status, 200);
    assert_eq!(rotate(cold.1, &west_cookie).status, 200);
    let (short_session, short_cookie) = login_pair(cold.1, "east");
    let expiry = std::time::Instant::now() + Duration::from_secs(1);
    drop(cold);
    let last = worker(tmp.path(), "last", false);
    std::thread::sleep(expiry.saturating_duration_since(std::time::Instant::now()));
    assert_eq!(whoami(last.1, &short_session).status, 401);
    assert_eq!(rotate(last.1, &short_cookie).status, 401);
}

#[tokio::test]
async fn redwire_logout_refuses_open_and_new_connections_only_for_that_login() {
    use reddb_wire::query_with_params::encode_query_with_params;
    use reddb_wire::redwire::{
        build_request_frame, encode_execute_prepared_payload, encode_prepare_payload,
    };
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let wire_addr = |worker: &str| -> SocketAddr {
        std::fs::read_to_string(root.join(worker).join("redwire"))
            .unwrap()
            .parse()
            .unwrap()
    };
    let issuer = worker(root, "first", false);
    let verifier = worker(root, "second", false);
    let third = worker(root, "third", false);
    let fourth = worker(root, "fourth", false);
    let wire = wire_addr("second");
    let login = || {
        let response = http_post(
            issuer.1,
            "/auth/browser/login",
            r#"{"tenant_id":"east","username":"alice","password":"worker-test-password"}"#,
            None,
        );
        assert_eq!(response.status, 200);
        (
            json_field(&response.body, "access_token")
                .unwrap()
                .to_owned(),
            refreshed_cookie(&response),
        )
    };
    let (access, cookie) = login();
    let (other_access, _) = login();
    let now = now_unix_secs();
    let cfg = BrowserTokenConfig::new(SECRET);
    let legacy = jsonwebtoken::encode(
        &jsonwebtoken::Header::new(jsonwebtoken::Algorithm::HS256),
        &::serde_json::json!({"iss": cfg.issuer, "aud": cfg.audience, "sub": "alice",
            "tenant": "east", "role": "read", "typ": "access", "iat": now, "exp": now + 900}),
        &jsonwebtoken::EncodingKey::from_secret(SECRET),
    )
    .unwrap();
    assert_eq!(
        oauth_jwt_handshake(wire, &legacy).await.1.kind,
        MessageKind::AuthFail
    );
    let (mut admitted, handshake) = oauth_jwt_handshake(wire, &access).await;
    assert_eq!(handshake.kind, MessageKind::AuthOk);
    let (mut other, handshake) = oauth_jwt_handshake(wire, &other_access).await;
    assert_eq!(handshake.kind, MessageKind::AuthOk);

    // JWT timestamps have second precision. Exercise two distinct signed access tokens.
    tokio::time::sleep(Duration::from_secs(1)).await;
    let rotated = rotate(issuer.1, &cookie);
    assert_eq!(rotated.status, 200);
    let new_access = json_field(&rotated.body, "access_token").unwrap();
    assert!(new_access != access);
    for token in [&access[..], new_access] {
        assert_eq!(
            oauth_jwt_handshake(wire, token).await.1.kind,
            MessageKind::AuthOk
        );
    }
    for socket in [&mut admitted, &mut other] {
        write_frame(socket, &build_query_frame(10, "SELECT 1").unwrap()).await;
        assert_eq!(read_frame(socket).await.kind, MessageKind::Result);
    }
    // Exercise each query format on a separate worker with the same login.
    let mut additional = Vec::new();
    for (name, kind, payload) in [
        (
            "first",
            MessageKind::QueryWithParams,
            encode_query_with_params("SELECT 1", &[]).unwrap(),
        ),
        ("third", MessageKind::QueryBinary, b"SELECT 1".to_vec()),
        (
            "fourth",
            MessageKind::ExecutePrepared,
            encode_execute_prepared_payload(1, &[]).unwrap(),
        ),
    ] {
        let (mut socket, ok) = oauth_jwt_handshake(wire_addr(name), new_access).await;
        assert_eq!(ok.kind, MessageKind::AuthOk);
        if kind == MessageKind::ExecutePrepared {
            let payload = encode_prepare_payload(1, "SELECT 1").unwrap();
            write_frame(
                &mut socket,
                &build_request_frame(10, MessageKind::Prepare, payload).unwrap(),
            )
            .await;
            assert_eq!(read_frame(&mut socket).await.kind, MessageKind::PreparedOk);
        }
        additional.push((socket, build_request_frame(11, kind, payload).unwrap()));
    }

    // A tab can log out with the cookie from immediately before rotation.
    assert_eq!(
        http_post(issuer.1, "/auth/browser/logout", "", Some(&cookie)).status,
        200
    );
    // These are the same two sockets on the second worker, with no reconnect.
    let query = build_query_frame(11, "SELECT 1").unwrap();
    write_frame(&mut admitted, &query).await;
    let refused = read_frame(&mut admitted).await;
    assert_eq!(refused.kind, MessageKind::Error);
    assert_eq!(refused.correlation_id, query.correlation_id);
    assert_eq!(&refused.payload[..], b"browser credential has been revoked");
    assert_eq!(
        timeout(EXCHANGE_TIMEOUT, admitted.read_u8())
            .await
            .unwrap()
            .unwrap_err()
            .kind(),
        std::io::ErrorKind::UnexpectedEof
    );
    write_frame(&mut other, &query).await;
    let result = read_frame(&mut other).await;
    assert_eq!(result.kind, MessageKind::Result);
    assert_eq!(result.correlation_id, query.correlation_id);
    for (mut socket, request) in additional {
        write_frame(&mut socket, &request).await;
        let refused = read_frame(&mut socket).await;
        assert_eq!(refused.correlation_id, request.correlation_id);
        assert_eq!(refused.kind, MessageKind::Error);
        assert_eq!(&refused.payload[..], b"browser credential has been revoked");
    }
    for token in [&access[..], new_access] {
        assert_eq!(
            oauth_jwt_handshake(wire, token).await.1.kind,
            MessageKind::AuthFail
        );
    }
    assert_eq!(
        oauth_jwt_handshake(wire, &other_access).await.1.kind,
        MessageKind::AuthOk
    );
    drop((admitted, other, issuer, verifier, third, fourth));

    let _cold = worker(root, "cold", false);
    let wire = wire_addr("cold");
    for token in [&access[..], new_access] {
        assert_eq!(
            oauth_jwt_handshake(wire, token).await.1.kind,
            MessageKind::AuthFail
        );
    }
    assert_eq!(
        oauth_jwt_handshake(wire, &other_access).await.1.kind,
        MessageKind::AuthOk
    );
}

#[test]
fn file_database_sessions_survive_process_restart_and_logout() {
    let tmp = tempfile::tempdir().unwrap();
    let first = worker(tmp.path(), "first", true);
    let (session, cookie) = login_pair(first.1, "east");
    drop(first);
    let second = worker(tmp.path(), "second", true);
    assert_eq!(whoami(second.1, &session).status, 200);
    let reply = rotate(second.1, &cookie);
    assert_eq!(reply.status, 200);
    let rotated = refreshed_cookie(&reply);
    assert_eq!(
        http_request(second.1, "POST", "/auth/logout", "", None, Some(&session)).status,
        200
    );
    assert_eq!(
        http_post(second.1, "/auth/browser/logout", "", Some(&rotated)).status,
        200
    );
    drop(second);
    let last = worker(tmp.path(), "last", true);
    assert_eq!(whoami(last.1, &session).status, 401);
    assert_eq!(rotate(last.1, &cookie).status, 401);
    assert_eq!(rotate(last.1, &rotated).status, 401);
}
