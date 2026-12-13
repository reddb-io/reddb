//! Driver-side OAuth-JWT smoke for the RedWire transport.

#![cfg(all(feature = "redwire", feature = "embedded"))]

#[path = "../../common/mod.rs"]
mod common;

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use common::{jwks_server, jwt_mint};
use jwt_mint::Claims;
use reddb::auth::{OAuthConfig, OAuthIdentityMode, OAuthValidator, Role};
use reddb::wire::redwire::{start_redwire_listener, RedWireConfig};
use reddb_client::redwire::{Frame, MessageKind};
use reddb_wire::redwire::{decode_frame, encode_frame, supported_client_preface};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

use crate::support::in_memory_runtime;

const AUDIENCE: &str = "reddb-driver-oauth-smoke";

struct Fixture {
    redwire_addr: SocketAddr,
    issuer: String,
    _jwks: jwks_server::JwksServer,
}

async fn start_fixture() -> Fixture {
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
    Fixture {
        redwire_addr: addr,
        issuer,
        _jwks: jwks,
    }
}

fn happy_claims(issuer: &str) -> Claims {
    let now = jwt_mint::now_unix_secs();
    Claims {
        iss: issuer.to_string(),
        sub: "driver-smoke@example.com".into(),
        aud: AUDIENCE.into(),
        exp: now + 60,
        nbf: now - 1,
        iat: now,
        role: Some("admin".into()),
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
    sock.write_all(&supported_client_preface())
        .await
        .expect("preface");
    let hello = Frame::new(
        MessageKind::Hello,
        1,
        br#"{"versions":[1],"auth_methods":["oauth-jwt"],"features":0,"client_name":"reddb-rs-oauth-smoke"}"#.to_vec(),
    );
    sock.write_all(&encode_frame(&hello)).await.expect("hello");
    let ack = read_frame(&mut sock).await;
    assert_eq!(ack.kind, MessageKind::HelloAck);
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&ack.payload).expect("ack")["auth"],
        "oauth-jwt"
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

#[tokio::test]
async fn oauth_jwt_smoke_happy_path() {
    let fix = start_fixture().await;
    let jwt = jwt_mint::mint_rs256(&happy_claims(&fix.issuer));
    let frame = run_handshake(fix.redwire_addr, &jwt).await;
    assert_eq!(
        frame.kind,
        MessageKind::AuthOk,
        "{}",
        String::from_utf8_lossy(&frame.payload)
    );
    let ok: serde_json::Value = serde_json::from_slice(&frame.payload).expect("AuthOk JSON");
    assert_eq!(ok["username"], "driver-smoke@example.com");
    assert_eq!(ok["role"], "admin");
    assert!(ok["session_id"].as_str().is_some_and(|s| !s.is_empty()));
}

#[tokio::test]
async fn oauth_jwt_smoke_expired_refused() {
    let fix = start_fixture().await;
    let mut claims = happy_claims(&fix.issuer);
    let now = jwt_mint::now_unix_secs();
    (claims.exp, claims.nbf, claims.iat) = (now - 60, now - 120, now - 120);
    let frame = run_handshake(fix.redwire_addr, &jwt_mint::mint_rs256(&claims)).await;
    assert_eq!(frame.kind, MessageKind::AuthFail);
    let reason: serde_json::Value = serde_json::from_slice(&frame.payload).expect("reason");
    assert!(reason["reason"].as_str().unwrap_or("").contains("expired"));
}

#[tokio::test]
async fn oauth_jwt_smoke_tampered_signature_refused() {
    let fix = start_fixture().await;
    let real = jwt_mint::mint_rs256(&happy_claims(&fix.issuer));
    let parts: Vec<&str> = real.split('.').collect();
    assert_eq!(parts.len(), 3);
    let mut sig = parts[2].chars();
    let flipped = if sig.next().unwrap_or('A') == 'A' {
        'B'
    } else {
        'A'
    };
    let tampered = format!("{}.{}.{}{}", parts[0], parts[1], flipped, sig.as_str());

    let frame = run_handshake(fix.redwire_addr, &tampered).await;
    assert_eq!(frame.kind, MessageKind::AuthFail);
    let reason: serde_json::Value = serde_json::from_slice(&frame.payload).expect("reason");
    let r = reason["reason"].as_str().unwrap_or("");
    assert!(r.contains("signature") || r.contains("verif"), "{r}");
}
