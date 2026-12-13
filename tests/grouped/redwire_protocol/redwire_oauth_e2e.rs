//! End-to-end RedWire OAuth-JWT smoke exercising valid + negative threat-model cases.

#[path = "../../common/mod.rs"]
mod common;

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use common::{jwks_server, jwt_mint};
use jwt_mint::Claims;
use reddb::auth::{OAuthConfig, OAuthIdentityMode, OAuthValidator, Role};
use reddb::wire::redwire::{
    decode_frame, encode_frame, start_redwire_listener, Frame, MessageKind, RedWireConfig,
    REDWIRE_MAGIC,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

use crate::support::in_memory_runtime;

const AUDIENCE: &str = "reddb-redwire-test";

struct ServerHandles {
    addr: SocketAddr,
    _jwks: jwks_server::JwksServer,
    issuer: String,
}

async fn start_server() -> ServerHandles {
    let jwks = jwks_server::spawn(jwt_mint::build_jwks()).await;
    let config = OAuthConfig {
        enabled: true,
        issuer: jwks.issuer.clone(),
        audience: AUDIENCE.to_string(),
        jwks_url: jwks.jwks_url.clone(),
        identity_mode: OAuthIdentityMode::SubClaim,
        role_claim: Some("role".to_string()),
        default_role: Role::Read,
        map_to_existing_users: false,
        accept_bearer: true,
        ..OAuthConfig::default()
    };
    let validator = OAuthValidator::with_verifier(config, jwt_mint::build_verifier());
    validator.set_jwks(vec![jwt_mint::build_jwk_for_validator()]);

    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind redwire");
    let addr = listener.local_addr().expect("local_addr");
    drop(listener);

    let runtime = Arc::new(in_memory_runtime());
    let cfg = RedWireConfig {
        bind_addr: addr.to_string(),
        auth_store: None,
        oauth: Some(Arc::new(validator)),
    };
    let issuer = jwks.issuer.clone();
    tokio::spawn(async move {
        let _ = start_redwire_listener(cfg, runtime).await;
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    ServerHandles {
        addr,
        _jwks: jwks,
        issuer,
    }
}

fn happy_claims(issuer: &str) -> Claims {
    let now = jwt_mint::now_unix_secs();
    Claims {
        iss: issuer.to_string(),
        sub: "alice@example.com".to_string(),
        aud: AUDIENCE.to_string(),
        exp: now + 60,
        nbf: now - 1,
        iat: now,
        role: Some("admin".to_string()),
    }
}

async fn read_frame(sock: &mut TcpStream) -> Frame {
    let mut hdr = [0u8; 16];
    sock.read_exact(&mut hdr).await.expect("header");
    let len = u32::from_le_bytes([hdr[0], hdr[1], hdr[2], hdr[3]]) as usize;
    let mut buf = vec![0u8; len];
    buf[..16].copy_from_slice(&hdr);
    if len > 16 {
        sock.read_exact(&mut buf[16..]).await.expect("body");
    }
    decode_frame(&buf).expect("decode").0
}

async fn run_handshake(addr: SocketAddr, jwt: &str) -> Frame {
    let mut sock = TcpStream::connect(addr).await.expect("connect");
    sock.write_all(&[REDWIRE_MAGIC, 0x01]).await.expect("magic");
    let hello = Frame::new(
        MessageKind::Hello,
        1,
        br#"{"versions":[1],"auth_methods":["oauth-jwt"],"features":0,"client_name":"oauth-smoke"}"#.to_vec(),
    );
    sock.write_all(&encode_frame(&hello)).await.expect("hello");
    let ack = read_frame(&mut sock).await;
    assert_eq!(ack.kind, MessageKind::HelloAck);
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&ack.payload).expect("ack")["auth"].as_str(),
        Some("oauth-jwt")
    );
    let body = serde_json::to_vec(&serde_json::json!({ "jwt": jwt })).expect("auth body");
    sock.write_all(&encode_frame(&Frame::new(
        MessageKind::AuthResponse,
        2,
        body,
    )))
    .await
    .expect("auth");
    read_frame(&mut sock).await
}

fn parse_reason(payload: &[u8]) -> String {
    serde_json::from_slice::<serde_json::Value>(payload)
        .ok()
        .and_then(|v| v.as_object()?.get("reason")?.as_str().map(String::from))
        .unwrap_or_else(|| String::from_utf8_lossy(payload).to_string())
}

async fn assert_auth_fail(addr: SocketAddr, jwt: &str, expected_tokens: &[&str]) {
    let frame = run_handshake(addr, jwt).await;
    assert_eq!(frame.kind, MessageKind::AuthFail);
    let reason = parse_reason(&frame.payload);
    assert!(
        expected_tokens.iter().any(|tok| reason.contains(tok)),
        "unexpected reason: {reason}"
    );
}

#[tokio::test]
async fn oauth_jwt_handshake_happy_path() {
    let server = start_server().await;
    let jwt = jwt_mint::mint_rs256(&happy_claims(&server.issuer));
    let frame = run_handshake(server.addr, &jwt).await;
    assert_eq!(
        frame.kind,
        MessageKind::AuthOk,
        "{}",
        String::from_utf8_lossy(&frame.payload)
    );
    let ok: serde_json::Value = serde_json::from_slice(&frame.payload).expect("AuthOk JSON");
    assert_eq!(ok["username"].as_str(), Some("alice@example.com"));
    assert_eq!(ok["role"].as_str(), Some("admin"));
    assert!(ok["session_id"].as_str().is_some_and(|s| !s.is_empty()));
}

#[tokio::test]
async fn oauth_jwt_handshake_rejects_expired_token() {
    let server = start_server().await;
    let mut claims = happy_claims(&server.issuer);
    let now = jwt_mint::now_unix_secs();
    (claims.exp, claims.nbf, claims.iat) = (now - 60, now - 120, now - 120);
    assert_auth_fail(server.addr, &jwt_mint::mint_rs256(&claims), &["expired"]).await;
}

#[tokio::test]
async fn oauth_jwt_handshake_rejects_wrong_issuer() {
    let server = start_server().await;
    let mut claims = happy_claims(&server.issuer);
    claims.iss = "https://evil.example.com".to_string();
    assert_auth_fail(
        server.addr,
        &jwt_mint::mint_rs256(&claims),
        &["issuer", "iss"],
    )
    .await;
}

#[tokio::test]
async fn oauth_jwt_handshake_rejects_wrong_audience() {
    let server = start_server().await;
    let mut claims = happy_claims(&server.issuer);
    claims.aud = "some-other-service".to_string();
    assert_auth_fail(
        server.addr,
        &jwt_mint::mint_rs256(&claims),
        &["audience", "aud"],
    )
    .await;
}

#[tokio::test]
async fn oauth_jwt_handshake_rejects_tampered_signature() {
    let server = start_server().await;
    let jwt = jwt_mint::mint_rs256_with_bogus_key(&happy_claims(&server.issuer));
    assert_auth_fail(server.addr, &jwt, &["signature", "verif"]).await;
}

#[tokio::test]
async fn oauth_jwt_handshake_rejects_unknown_kid() {
    let server = start_server().await;
    let jwt = jwt_mint::mint_rs256(&happy_claims(&server.issuer));
    let parts: Vec<&str> = jwt.split('.').collect();
    let header_bytes = serde_json::to_vec(
        &serde_json::json!({"alg": "RS256", "kid": "rejected-kid", "typ": "JWT"}),
    )
    .expect("header");
    let header_b64 = base64_url_no_pad(&header_bytes);
    let tampered = format!("{header_b64}.{}.{}", parts[1], parts[2]);
    assert_auth_fail(server.addr, &tampered, &["signature", "JWK", "kid"]).await;
}

fn base64_url_no_pad(input: &[u8]) -> String {
    const A: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    let chunks = input.chunks_exact(3);
    let rem = chunks.remainder();
    for c in chunks {
        let n = ((c[0] as u32) << 16) | ((c[1] as u32) << 8) | (c[2] as u32);
        for shift in [18, 12, 6, 0] {
            out.push(A[((n >> shift) & 0x3F) as usize] as char);
        }
    }
    match rem {
        [a] => {
            let n = (*a as u32) << 16;
            out.push(A[((n >> 18) & 0x3F) as usize] as char);
            out.push(A[((n >> 12) & 0x3F) as usize] as char);
        }
        [a, b] => {
            let n = ((*a as u32) << 16) | ((*b as u32) << 8);
            for shift in [18, 12, 6] {
                out.push(A[((n >> shift) & 0x3F) as usize] as char);
            }
        }
        _ => {}
    }
    out
}
