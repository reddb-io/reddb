//! HTTP OAuth-JWT smoke test: exercises OAuthValidator bearer branching and AuthStore fallback.

#[path = "../../support/mod.rs"]
mod support;

use reddb::auth::store::AuthStore;
use reddb::auth::{AuthConfig, Jwk, OAuthConfig, OAuthIdentityMode, OAuthValidator, Role};
use reddb::server::RedDBServer;
use reddb::RedDBRuntime;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::Arc;
use std::thread;
use std::time::Duration;
use support::{b64url, now_secs};

const HEADER_K1: &str = r#"{"alg":"RS256","kid":"k1","typ":"JWT"}"#;

fn make_jwt(header: &str, payload: &str) -> String {
    format!(
        "{}.{}.{}",
        b64url(header.as_bytes()),
        b64url(payload.as_bytes()),
        b64url(b"sig")
    )
}

fn build_oauth_validator() -> Arc<OAuthValidator> {
    let cfg = OAuthConfig {
        enabled: true,
        issuer: "https://id.example.com".into(),
        audience: "reddb".into(),
        identity_mode: OAuthIdentityMode::SubClaim,
        role_claim: Some("role".into()),
        tenant_claim: Some("tenant".into()),
        default_role: Role::Read,
        accept_bearer: true,
        ..OAuthConfig::default()
    };
    let v = OAuthValidator::with_verifier(cfg, Box::new(|_, _, _| Ok(())));
    v.set_jwks(vec![Jwk {
        kid: "k1".into(),
        alg: "RS256".into(),
        key_bytes: Vec::new(),
    }]);
    Arc::new(v)
}

fn build_runtime_with_oauth(
    oauth: Option<Arc<OAuthValidator>>,
) -> (support::TempDbFile, RedDBRuntime, Arc<AuthStore>) {
    let (db, rt) = support::persistent_runtime("http-oauth");
    let cfg = AuthConfig {
        enabled: true,
        session_ttl_secs: 60,
        require_auth: true,
        auto_encrypt_storage: false,
        vault_enabled: false,
        cert: Default::default(),
        oauth: Default::default(),
    };
    let auth_store = Arc::new(AuthStore::new(cfg));
    auth_store
        .create_user("alice", "password123", Role::Write)
        .expect("create user");
    rt.set_auth_store(Arc::clone(&auth_store));
    if let Some(v) = oauth {
        rt.set_oauth_validator(Some(v));
    }
    (db, rt, auth_store)
}

fn spawn_server(server: RedDBServer) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("local addr");
    thread::spawn(move || {
        let _ = server.serve_on(listener);
    });
    thread::sleep(Duration::from_millis(80));
    addr.to_string()
}

fn http_get(addr: &str, path: &str, bearer: Option<&str>) -> (u16, String) {
    let mut tcp = TcpStream::connect(addr).expect("connect");
    tcp.set_read_timeout(Some(Duration::from_secs(5)))
        .expect("read timeout");
    tcp.set_write_timeout(Some(Duration::from_secs(5)))
        .expect("write timeout");
    let auth_header = bearer
        .map(|b| format!("Authorization: Bearer {b}\r\n"))
        .unwrap_or_default();
    let req =
        format!("GET {path} HTTP/1.1\r\nHost: localhost\r\n{auth_header}Connection: close\r\n\r\n");
    tcp.write_all(req.as_bytes()).expect("write");
    tcp.flush().expect("flush");
    let mut buf = Vec::new();
    let _ = tcp.read_to_end(&mut buf);
    let resp = String::from_utf8_lossy(&buf).to_string();
    let status = resp
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    (status, resp)
}

fn assert_whoami_rejected(oauth: Option<Arc<OAuthValidator>>, header: &str, payload: &str) {
    let (_db, rt, auth_store) = build_runtime_with_oauth(oauth);
    let addr = spawn_server(RedDBServer::new(rt).with_auth(auth_store));
    let (status, _) = http_get(&addr, "/auth/whoami", Some(&make_jwt(header, payload)));
    assert_eq!(status, 401);
}

#[test]
fn valid_jwt_is_accepted_via_oauth_validator() {
    let (_db, rt, auth_store) = build_runtime_with_oauth(Some(build_oauth_validator()));
    let addr = spawn_server(RedDBServer::new(rt).with_auth(auth_store));
    let now = now_secs();
    let payload = format!(
        r#"{{"iss":"https://id.example.com","sub":"alice","aud":"reddb","exp":{},"nbf":{},"role":"write"}}"#,
        now + 3600,
        now - 60,
    );
    let (status, body) = http_get(&addr, "/auth/whoami", Some(&make_jwt(HEADER_K1, &payload)));
    assert_eq!(status, 200, "expected 200, got body:\n{body}");
    assert!(body.contains("\"username\":\"alice\""), "body = {body}");
    assert!(body.contains("\"method\":\"oauth_jwt\""), "body = {body}");
}

#[test]
fn oauth_only_server_fails_closed_and_preserves_tenant_identity() {
    let (_db, rt) = support::persistent_runtime("http-oauth-only");
    rt.set_oauth_validator(Some(build_oauth_validator()));
    let addr = spawn_server(RedDBServer::new(rt));

    assert_eq!(http_get(&addr, "/collections", None).0, 401);
    assert_eq!(
        http_get(&addr, "/collections", Some("invalid-token")).0,
        401
    );

    let payload = format!(
        r#"{{"iss":"https://id.example.com","sub":"alice","aud":"reddb","exp":{},"role":"write","tenant":"acme"}}"#,
        now_secs() + 3600,
    );
    let token = make_jwt(HEADER_K1, &payload);
    let (collections_status, body) = http_get(&addr, "/collections", Some(&token));
    assert_eq!(
        collections_status, 200,
        "valid OAuth identity must pass; body={body}"
    );
    let (whoami_status, body) = http_get(&addr, "/auth/whoami", Some(&token));
    assert_eq!(
        whoami_status, 200,
        "OAuth-only whoami must work; body={body}"
    );
    assert!(body.contains("\"username\":\"alice\""), "body = {body}");
    assert!(body.contains("\"tenant_id\":\"acme\""), "body = {body}");
}

#[test]
fn expired_jwt_rejected_with_401() {
    let now = now_secs();
    let payload = format!(
        r#"{{"iss":"https://id.example.com","sub":"alice","aud":"reddb","exp":{},"nbf":{}}}"#,
        now - 3600,
        now - 7200,
    );
    assert_whoami_rejected(Some(build_oauth_validator()), HEADER_K1, &payload);
}

#[test]
fn wrong_issuer_jwt_rejected() {
    let payload = format!(
        r#"{{"iss":"https://attacker.example.com","sub":"alice","aud":"reddb","exp":{}}}"#,
        now_secs() + 3600,
    );
    assert_whoami_rejected(Some(build_oauth_validator()), HEADER_K1, &payload);
}

#[test]
fn wrong_audience_jwt_rejected() {
    let payload = format!(
        r#"{{"iss":"https://id.example.com","sub":"alice","aud":"other-app","exp":{}}}"#,
        now_secs() + 3600,
    );
    assert_whoami_rejected(Some(build_oauth_validator()), HEADER_K1, &payload);
}

#[test]
fn unknown_kid_jwt_rejected() {
    let payload = format!(
        r#"{{"iss":"https://id.example.com","sub":"alice","aud":"reddb","exp":{}}}"#,
        now_secs() + 3600,
    );
    assert_whoami_rejected(
        Some(build_oauth_validator()),
        r#"{"alg":"RS256","kid":"revoked","typ":"JWT"}"#,
        &payload,
    );
}

#[test]
fn opaque_api_key_still_works_with_oauth_configured() {
    let (_db, rt, auth_store) = build_runtime_with_oauth(Some(build_oauth_validator()));
    let addr = spawn_server(RedDBServer::new(rt.clone()).with_auth(auth_store.clone()));
    let api_key = auth_store
        .create_api_key("alice", "ci-token", Role::Write)
        .expect("create api key");
    assert!(api_key.key.starts_with("rk_"));
    let (status, body) = http_get(&addr, "/auth/whoami", Some(&api_key.key));
    assert_eq!(
        status, 200,
        "fallback bearer path must succeed; body={body}"
    );
    assert!(body.contains("\"username\":\"alice\""));
}

#[test]
fn jwt_shaped_token_falls_back_to_authstore_when_no_oauth_configured() {
    assert_whoami_rejected(None, HEADER_K1, r#"{"iss":"x","sub":"y","aud":"z"}"#);
}
