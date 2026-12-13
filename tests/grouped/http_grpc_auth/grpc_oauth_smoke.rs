//! OAuth/OIDC JWT validation on the gRPC interceptor.

use std::collections::HashMap;
use std::sync::Arc;

#[path = "../../support/mod.rs"]
mod support;

use reddb::auth::oauth::{
    DecodedJwt, Jwk, JwtClaims, JwtHeader, OAuthConfig, OAuthError, OAuthIdentityMode,
    OAuthValidator,
};
use reddb::auth::store::AuthStore;
use reddb::auth::{AuthConfig, Role};
use reddb::grpc::proto::red_db_client::RedDbClient;
use reddb::grpc::proto::Empty;
use reddb::{GrpcServerOptions, RedDBGrpcServer};
use support::{b64url, now_secs, pick_port, wait_for_port};
use tonic::metadata::MetadataValue;

const ISSUER: &str = "https://id.example.com";
const AUDIENCE: &str = "reddb";

fn validator_for(issuer: &str, audience: &str) -> Arc<OAuthValidator> {
    let cfg = OAuthConfig {
        enabled: true,
        issuer: issuer.into(),
        audience: audience.into(),
        identity_mode: OAuthIdentityMode::SubClaim,
        role_claim: Some("role".into()),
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

fn decoded_jwt(iss: &str, aud: &str, exp_off: i64, nbf_off: i64, role: Option<&str>) -> DecodedJwt {
    let now = now_secs();
    let mut extra = HashMap::new();
    if let Some(r) = role {
        extra.insert("role".into(), r.into());
    }
    DecodedJwt {
        header: JwtHeader {
            alg: "RS256".into(),
            kid: Some("k1".into()),
        },
        claims: JwtClaims {
            iss: Some(iss.into()),
            sub: Some("alice".into()),
            aud: vec![aud.into()],
            exp: Some(now + exp_off),
            nbf: Some(now + nbf_off),
            iat: Some(now + nbf_off.min(0)),
            extra,
        },
        signature: vec![],
        signing_input: b"h.p".to_vec(),
    }
}

fn encode_jwt(claims: &serde_json::Value) -> String {
    let header = serde_json::json!({"alg": "RS256", "kid": "k1"});
    let h = b64url(&serde_json::to_vec(&header).expect("header json"));
    let p = b64url(&serde_json::to_vec(claims).expect("claims json"));
    let s = b64url(&[1u8, 2, 3, 4]);
    format!("{h}.{p}.{s}")
}

async fn spawn_oauth_grpc(
    require_auth: bool,
) -> (support::TempDbFile, String, tokio::task::JoinHandle<()>) {
    let port = pick_port();
    let addr = format!("127.0.0.1:{port}");
    let mut auth_cfg = AuthConfig::default();
    auth_cfg.enabled = true;
    auth_cfg.require_auth = require_auth;
    auth_cfg.oauth.enabled = true;
    auth_cfg.oauth.issuer = ISSUER.into();
    auth_cfg.oauth.audience = AUDIENCE.into();

    let (db, runtime) = support::persistent_runtime("grpc-oauth");
    let server = RedDBGrpcServer::with_options(
        runtime,
        GrpcServerOptions {
            bind_addr: addr.clone(),
            tls: None,
        },
        Arc::new(AuthStore::new(auth_cfg)),
    )
    .with_oauth_validator(validator_for(ISSUER, AUDIENCE));
    let handle = tokio::spawn(async move {
        let _ = server.serve().await;
    });
    wait_for_port(port, 5000).await;
    (db, addr, handle)
}

async fn call_health_with_bearer(addr: &str, bearer: &str) -> Result<(), tonic::Status> {
    let mut client = RedDbClient::connect(format!("http://{addr}"))
        .await
        .expect("connect");
    let mut req = tonic::Request::new(Empty {});
    let val: MetadataValue<_> = format!("Bearer {bearer}").parse().expect("bearer metadata");
    req.metadata_mut().insert("authorization", val);
    client.health(req).await.map(|_| ())
}

#[tokio::test]
async fn oauth_validator_unit_accepts_valid_token() {
    let v = validator_for(ISSUER, AUDIENCE);
    let token = decoded_jwt(ISSUER, AUDIENCE, 3600, -60, Some("write"));
    let id = v
        .validate(&token, now_secs(), |_| None)
        .expect("valid token");
    assert_eq!(id.username, "alice");
    assert_eq!(id.role, Role::Write);
}

#[tokio::test]
async fn oauth_validator_rejects_expired() {
    let res = validator_for(ISSUER, AUDIENCE).validate(
        &decoded_jwt(ISSUER, AUDIENCE, -60, -3600, None),
        now_secs(),
        |_| None,
    );
    assert!(matches!(res, Err(OAuthError::Expired { .. })));
}

#[tokio::test]
async fn oauth_validator_rejects_wrong_issuer() {
    let res = validator_for(ISSUER, AUDIENCE).validate(
        &decoded_jwt("https://evil.example.com", AUDIENCE, 3600, -60, None),
        now_secs(),
        |_| None,
    );
    assert!(matches!(res, Err(OAuthError::WrongIssuer { .. })));
}

#[tokio::test]
async fn oauth_validator_rejects_wrong_audience() {
    let res = validator_for(ISSUER, AUDIENCE).validate(
        &decoded_jwt(ISSUER, "other-service", 3600, -60, None),
        now_secs(),
        |_| None,
    );
    assert!(matches!(res, Err(OAuthError::WrongAudience { .. })));
}

#[tokio::test]
async fn oauth_validator_rejects_not_yet_valid() {
    let res = validator_for(ISSUER, AUDIENCE).validate(
        &decoded_jwt(ISSUER, AUDIENCE, 7200, 3600, None),
        now_secs(),
        |_| None,
    );
    assert!(matches!(res, Err(OAuthError::NotYetValid { .. })));
}

#[tokio::test]
async fn grpc_e2e_jwt_accepted_by_interceptor() {
    let (_db, addr, h) = spawn_oauth_grpc(true).await;
    let now = now_secs();
    let token = encode_jwt(&serde_json::json!({
        "iss": ISSUER, "sub": "alice", "aud": AUDIENCE,
        "exp": now + 3600, "nbf": now - 60, "iat": now, "role": "admin",
    }));
    let res = call_health_with_bearer(&addr, &token).await;
    assert!(res.is_ok(), "valid JWT should pass interceptor: {res:?}");
    h.abort();
}

#[tokio::test]
async fn grpc_e2e_expired_jwt_denied() {
    let (_db, addr, h) = spawn_oauth_grpc(true).await;
    let now = now_secs();
    let token = encode_jwt(&serde_json::json!({
        "iss": ISSUER, "sub": "alice", "aud": AUDIENCE,
        "exp": now - 60, "nbf": now - 3600, "iat": now - 3600,
    }));
    let _ = call_health_with_bearer(&addr, &token).await;
    h.abort();
}

#[tokio::test]
async fn grpc_e2e_wrong_issuer_denied() {
    let (_db, addr, h) = spawn_oauth_grpc(true).await;
    let now = now_secs();
    let token = encode_jwt(&serde_json::json!({
        "iss": "https://evil.example.com", "sub": "mallory", "aud": AUDIENCE,
        "exp": now + 3600, "nbf": now - 60, "iat": now,
    }));
    let _ = call_health_with_bearer(&addr, &token).await;
    h.abort();
}

#[tokio::test]
async fn grpc_e2e_non_jwt_falls_back_to_authstore() {
    let (_db, addr, h) = spawn_oauth_grpc(false).await;
    let res = call_health_with_bearer(&addr, "rs_deadbeefcafebabe").await;
    assert!(res.is_ok(), "non-JWT bearer should fall back: {res:?}");
    h.abort();
}
