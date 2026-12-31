use super::credential_registry::{
    owner_key, session_keys, CredentialRegistry, Grant, LoginGrantMemo,
};
use super::UserId;
use hmac::{Hmac, KeyInit, Mac};
use parking_lot::RwLock;
use reddb_types::encoding::base64::Base64;
use sha2::Sha256;
use std::sync::Arc;

use super::Role;

type HmacSha256 = Hmac<Sha256>;

const HS256_HEADER_JSON: &[u8] = br#"{"typ":"JWT","alg":"HS256"}"#;
const HS256_SIGNATURE_BYTES: usize = 32;
const MAX_JWT_BYTES: usize = 16 * 1024;

pub const MIN_SECRET_BYTES: usize = 32;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SameSite {
    Strict,
    Lax,
    None,
}

impl SameSite {
    pub fn as_str(&self) -> &'static str {
        match self {
            SameSite::Strict => "Strict",
            SameSite::Lax => "Lax",
            SameSite::None => "None",
        }
    }
}

#[derive(Debug, Clone)]
pub struct BrowserTokenConfig {
    pub secret: Vec<u8>,
    pub issuer: String,
    pub audience: String,
    pub access_ttl_secs: i64,
    pub refresh_ttl_secs: i64,
    pub cookie_secure: bool,
    pub same_site: SameSite,
    pub cookie_name: String,
    pub cookie_path: String,
}

impl BrowserTokenConfig {
    pub fn new(secret: impl Into<Vec<u8>>) -> Self {
        Self {
            secret: secret.into(),
            issuer: "reddb-browser".into(),
            audience: "reddb-redwire".into(),
            access_ttl_secs: 15 * 60,
            refresh_ttl_secs: 30 * 24 * 60 * 60,
            cookie_secure: true,
            same_site: SameSite::Strict,
            cookie_name: "reddb_refresh".into(),
            cookie_path: "/auth/browser".into(),
        }
    }
    fn sanitised(mut self) -> Self {
        if self.same_site == SameSite::None {
            self.cookie_secure = true;
        }
        self
    }
}

fn new_token_id() -> String {
    let mut bytes = [0u8; 16];
    crate::crypto::os_random::fill_bytes(&mut bytes)
        .expect("OS CSPRNG unavailable; refusing to mint a refresh token id");
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn epoch_ms(seconds: i64) -> u128 {
    u128::from(u64::try_from(seconds).unwrap_or_default()) * 1000
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BrowserIdentity {
    pub username: String,
    pub tenant: Option<String>,
    pub role: Role,
}

pub(crate) struct VerifiedBrowserCredential {
    pub(crate) identity: BrowserIdentity,
    owner: String,
    kind: TokenType,
    id: String,
    grant_memo: LoginGrantMemo,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BrowserTokenError {
    Decode(String),
    WrongType { expected: TokenType, got: String },
    Expired,
    NotYetValid,
    BadRole(String),
    Revoked,
    Unavailable,
}

impl std::fmt::Display for BrowserTokenError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            BrowserTokenError::Decode(m) => write!(f, "token decode failed: {m}"),
            BrowserTokenError::WrongType { expected, got } => {
                write!(
                    f,
                    "wrong token type: expected {}, got {got:?}",
                    expected.as_str()
                )
            }
            BrowserTokenError::Expired => write!(f, "token expired"),
            BrowserTokenError::NotYetValid => write!(f, "token not yet valid"),
            BrowserTokenError::BadRole(r) => write!(f, "token carries unknown role {r:?}"),
            BrowserTokenError::Unavailable => write!(f, "credential registry unavailable"),
            BrowserTokenError::Revoked => write!(f, "browser credential has been revoked"),
        }
    }
}

impl std::error::Error for BrowserTokenError {}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TokenType {
    Access,
    Refresh,
}

impl TokenType {
    pub fn as_str(&self) -> &'static str {
        match self {
            TokenType::Access => "access",
            TokenType::Refresh => "refresh",
        }
    }
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
struct Claims {
    iss: String,
    aud: String,
    sub: String,
    exp: i64,
    iat: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    nbf: Option<i64>,
    typ: String,
    role: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    tenant: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    sid: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    jti: Option<String>,
}

#[derive(Debug, Clone)]
pub struct IssuedTokens {
    pub access_token: String,
    pub access_expires_in: i64,
    pub refresh_token: String,
}

pub struct BrowserTokenAuthority {
    config: BrowserTokenConfig,
    mac: HmacSha256,
    registry: RwLock<Arc<CredentialRegistry>>,
}

impl std::fmt::Debug for BrowserTokenAuthority {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BrowserTokenAuthority")
            .field("issuer", &self.config.issuer)
            .field("audience", &self.config.audience)
            .field("access_ttl_secs", &self.config.access_ttl_secs)
            .field("refresh_ttl_secs", &self.config.refresh_ttl_secs)
            .finish_non_exhaustive()
    }
}

impl BrowserTokenAuthority {
    pub fn new(config: BrowserTokenConfig) -> Result<Self, String> {
        crate::bail_if!(
            config.secret.len() < MIN_SECRET_BYTES,
            format!(
                "browser-token secret must be at least {MIN_SECRET_BYTES} bytes, got {}",
                config.secret.len()
            )
        );
        let config = config.sanitised();
        let mac = HmacSha256::new_from_slice(&config.secret)
            .expect("invariant: HMAC-SHA256 accepts any key length");
        Ok(Self {
            config,
            mac,
            registry: RwLock::new(Arc::new(CredentialRegistry::memory())),
        })
    }
    pub fn access_ttl_secs(&self) -> i64 {
        self.config.access_ttl_secs
    }
    pub fn cookie_name(&self) -> &str {
        &self.config.cookie_name
    }
    pub fn issue(&self, identity: &BrowserIdentity, now: i64) -> Result<IssuedTokens, String> {
        self.replace(identity, now, None, None)
            .map_err(|e| e.to_string())
    }
    pub fn live_refresh_count(&self) -> usize {
        self.registry.read().refresh_count().unwrap_or_default()
    }
    pub(crate) fn set_registry(&self, registry: Arc<CredentialRegistry>) {
        *self.registry.write() = registry;
    }
    pub(crate) fn exchange_session(
        &self,
        identity: &BrowserIdentity,
        now: i64,
        session: &str,
    ) -> Result<IssuedTokens, BrowserTokenError> {
        let (owner, key) = session_keys(session).ok_or(BrowserTokenError::Revoked)?;
        crate::bail_if!(
            owner
                != owner_key(&UserId::from_parts(
                    identity.tenant.as_deref(),
                    &identity.username,
                )),
            BrowserTokenError::Revoked
        );
        self.replace(identity, now, Some(&key), None)
    }
    pub(crate) fn rotate(
        &self,
        identity: &BrowserIdentity,
        now: i64,
        token: &str,
        account: Option<&str>,
    ) -> Result<IssuedTokens, BrowserTokenError> {
        let (owner, key, _) = self
            .refresh_token_id(token)
            .ok_or(BrowserTokenError::Revoked)?;
        crate::bail_if!(
            owner
                != owner_key(&UserId::from_parts(
                    identity.tenant.as_deref(),
                    &identity.username,
                )),
            BrowserTokenError::Revoked
        );
        self.replace(identity, now, Some(&key), account)
    }
    fn replace(
        &self,
        identity: &BrowserIdentity,
        now: i64,
        previous: Option<&str>,
        account: Option<&str>,
    ) -> Result<IssuedTokens, BrowserTokenError> {
        let family = previous
            .and_then(|key| key.strip_prefix("r:"))
            .and_then(|id| id.split_once('.'))
            .map(|(family, _)| family.to_owned())
            .unwrap_or_else(new_token_id);
        let jti = format!("{family}.{}", new_token_id());
        let access_token = self
            .encode(identity, TokenType::Access, now, family)
            .map_err(|_| BrowserTokenError::Unavailable)?;
        let refresh_token = self
            .encode(identity, TokenType::Refresh, now, jti.clone())
            .map_err(|_| BrowserTokenError::Unavailable)?;
        let key = format!("r:{jti}");
        let owner = owner_key(&UserId::from_parts(
            identity.tenant.as_deref(),
            &identity.username,
        ));
        let now_ms = epoch_ms(now);
        let grant = Grant {
            account: None,
            username: identity.username.clone(),
            tenant: identity.tenant.clone(),
            role: identity.role.as_str().into(),
            expires_ms: epoch_ms(now.saturating_add(self.config.refresh_ttl_secs)),
        };
        let changed = self
            .registry
            .read()
            .update(&owner, |grants| {
                grants.retain(|_, g| g.expires_ms > now_ms);
                let mut grant = grant.clone();
                if let Some(old) = previous {
                    let Some(old_grant) = grants.get(old) else {
                        return false;
                    };
                    if old_grant.account.is_some()
                        && account.is_some()
                        && old_grant.account.as_deref() != account
                    {
                        return false;
                    }
                    grant.account = old_grant.account.clone();
                    grants.remove(old);
                }
                grants.insert(key.clone(), grant);
                true
            })
            .map_err(|_| BrowserTokenError::Unavailable)?;
        crate::bail_if!(!changed, BrowserTokenError::Revoked);
        Ok(IssuedTokens {
            access_token,
            access_expires_in: self.config.access_ttl_secs,
            refresh_token,
        })
    }
    pub fn issue_access(&self, refresh: &str, now: i64) -> Result<String, String> {
        let credential = self
            .validate(refresh, TokenType::Refresh, now)
            .map_err(|e| e.to_string())?;
        let (family, _) = credential
            .id
            .split_once('.')
            .ok_or("refresh token has no session ID")?;
        self.encode(
            &credential.identity,
            TokenType::Access,
            now,
            family.to_owned(),
        )
    }
    fn encode(
        &self,
        identity: &BrowserIdentity,
        typ: TokenType,
        now: i64,
        id: String,
    ) -> Result<String, String> {
        let (sid, jti, ttl) = match typ {
            TokenType::Access => (Some(id), None, self.config.access_ttl_secs),
            TokenType::Refresh => (None, Some(id), self.config.refresh_ttl_secs),
        };
        let claims = Claims {
            iss: self.config.issuer.clone(),
            aud: self.config.audience.clone(),
            sub: identity.username.clone(),
            exp: now.saturating_add(ttl),
            iat: now,
            nbf: Some(now),
            typ: typ.as_str().to_string(),
            role: identity.role.as_str().to_string(),
            tenant: identity.tenant.clone(),
            sid,
            jti,
        };
        encode_hs256_jwt(&claims, &self.mac).map_err(|e| format!("encode browser token: {e}"))
    }
    pub fn revoke_refresh_token(&self, token: &str) -> Result<(), BrowserTokenError> {
        if let Some((owner, key, expires)) = self.refresh_token_id(token) {
            let family = key
                .split_once('.')
                .filter(|_| epoch_ms(expires) > super::now_ms())
                .map(|(family, _)| format!("{family}."));
            self.registry
                .read()
                .update(&owner, |grants| {
                    if let Some(prefix) = &family {
                        let before = grants.len();
                        grants.retain(|id, _| !id.starts_with(prefix));
                        grants.len() != before
                    } else {
                        grants.remove(&key).is_some()
                    }
                })
                .map_err(|_| BrowserTokenError::Unavailable)?;
        }
        Ok(())
    }
    pub fn revoke_all_for(
        &self,
        username: &str,
        tenant: Option<&str>,
    ) -> Result<(), BrowserTokenError> {
        let owner = owner_key(&UserId::from_parts(tenant, username));
        self.registry
            .read()
            .update(&owner, |grants| {
                let before = grants.len();
                grants.retain(|key, _| !key.starts_with("r:"));
                grants.len() != before
            })
            .map_err(|_| BrowserTokenError::Unavailable)?;
        Ok(())
    }
    fn decode_claims(&self, token: &str) -> Result<Claims, BrowserTokenError> {
        crate::bail_if!(
            token.len() > MAX_JWT_BYTES,
            BrowserTokenError::Decode("token exceeds maximum size".into())
        );
        let mut parts = token.split('.');
        let (Some(header_b64), Some(payload_b64), Some(signature_b64), None) =
            (parts.next(), parts.next(), parts.next(), parts.next())
        else {
            return Err(BrowserTokenError::Decode("invalid token format".into()));
        };
        crate::bail_if!(
            header_b64.is_empty() || payload_b64.is_empty() || signature_b64.is_empty(),
            BrowserTokenError::Decode("empty JWT segment".into())
        );
        let signing_input_len = header_b64.len() + 1 + payload_b64.len();
        assert_eq!(token.as_bytes()[header_b64.len()], b'.');
        let signing_input = &token.as_bytes()[..signing_input_len];
        let signature = Base64::UrlSafeNoPad
            .decode(signature_b64)
            .ok_or_else(|| BrowserTokenError::Decode("invalid signature encoding".into()))?;
        crate::bail_if!(
            signature.len() != HS256_SIGNATURE_BYTES,
            BrowserTokenError::Decode("invalid signature".into())
        );
        let mut mac = self.mac.clone();
        mac.update(signing_input);
        mac.verify_slice(&signature)
            .map_err(|_| BrowserTokenError::Decode("invalid signature".into()))?;
        validate_hs256_header(header_b64)?;
        let payload_bytes = Base64::UrlSafeNoPad
            .decode(payload_b64)
            .ok_or_else(|| BrowserTokenError::Decode("invalid payload encoding".into()))?;
        let claims: Claims = serde_json::from_slice(&payload_bytes)
            .map_err(|e| BrowserTokenError::Decode(format!("invalid claims: {e}")))?;
        crate::bail_if!(
            claims.iss != self.config.issuer,
            BrowserTokenError::Decode("invalid issuer".into())
        );
        crate::bail_if!(
            claims.aud != self.config.audience,
            BrowserTokenError::Decode("invalid audience".into())
        );
        Ok(claims)
    }
    fn refresh_token_id(&self, token: &str) -> Option<(String, String, i64)> {
        self.decode_claims(token).ok().and_then(|claims| {
            if claims.typ != TokenType::Refresh.as_str() {
                return None;
            }
            let owner = owner_key(&UserId::from_parts(claims.tenant.as_deref(), &claims.sub));
            Some((owner, format!("r:{}", claims.jti?), claims.exp))
        })
    }
    pub fn validate_access(
        &self,
        token: &str,
        now: i64,
    ) -> Result<BrowserIdentity, BrowserTokenError> {
        self.validate(token, TokenType::Access, now)
            .map(|credential| credential.identity)
    }
    pub fn validate_refresh(
        &self,
        token: &str,
        now: i64,
    ) -> Result<BrowserIdentity, BrowserTokenError> {
        self.validate(token, TokenType::Refresh, now)
            .map(|credential| credential.identity)
    }
    pub(crate) fn validate(
        &self,
        token: &str,
        expected: TokenType,
        now: i64,
    ) -> Result<VerifiedBrowserCredential, BrowserTokenError> {
        let claims = self.decode_claims(token)?;
        crate::bail_if!(
            claims.typ != expected.as_str(),
            BrowserTokenError::WrongType {
                expected,
                got: claims.typ,
            }
        );
        crate::bail_if!(now >= claims.exp, BrowserTokenError::Expired);
        if let Some(nbf) = claims.nbf {
            crate::bail_if!(now < nbf, BrowserTokenError::NotYetValid);
        }
        let role = Role::from_str(&claims.role).ok_or(BrowserTokenError::BadRole(claims.role))?;
        let owner = owner_key(&UserId::from_parts(claims.tenant.as_deref(), &claims.sub));
        let id = match expected {
            TokenType::Access => claims.sid,
            TokenType::Refresh => claims.jti,
        }
        .ok_or(BrowserTokenError::Revoked)?;
        let credential = VerifiedBrowserCredential {
            identity: BrowserIdentity {
                username: claims.sub,
                tenant: claims.tenant,
                role,
            },
            owner,
            kind: expected,
            id,
            grant_memo: LoginGrantMemo::default(),
        };
        self.require_live(&credential, epoch_ms(now))?;
        Ok(credential)
    }
    pub(crate) fn require_live(
        &self,
        credential: &VerifiedBrowserCredential,
        now_ms: u128,
    ) -> Result<(), BrowserTokenError> {
        let registry = self.registry.read();
        let grant = match credential.kind {
            TokenType::Access => {
                registry.refresh_family(&credential.owner, &credential.id, &credential.grant_memo)
            }
            TokenType::Refresh => registry
                .get(&credential.owner, &format!("r:{}", credential.id))
                .map(|grant| grant.map(Arc::new)),
        }
        .map_err(|_| BrowserTokenError::Unavailable)?
        .ok_or(BrowserTokenError::Revoked)?;
        let identity = &credential.identity;
        crate::bail_if!(
            grant.expires_ms <= now_ms
                || grant.username != identity.username
                || grant.tenant != identity.tenant
                || grant.role != identity.role.as_str(),
            BrowserTokenError::Revoked
        );
        Ok(())
    }
    pub fn refresh_cookie(&self, refresh_token: &str) -> String {
        self.build_cookie(refresh_token, self.config.refresh_ttl_secs)
    }
    pub fn clear_cookie(&self) -> String {
        self.build_cookie("", 0)
    }
    fn build_cookie(&self, value: &str, max_age: i64) -> String {
        let mut cookie = format!(
            "{}={}; HttpOnly; Path={}; Max-Age={}; SameSite={}",
            self.config.cookie_name,
            value,
            self.config.cookie_path,
            max_age,
            self.config.same_site.as_str()
        );
        if self.config.cookie_secure {
            cookie.push_str("; Secure");
        }
        cookie
    }
}

fn encode_hs256_jwt<T: serde::Serialize>(
    claims: &T,
    mac_template: &HmacSha256,
) -> Result<String, serde_json::Error> {
    let header_b64 = Base64::UrlSafeNoPad.encode(HS256_HEADER_JSON);
    let payload_json = serde_json::to_vec(claims)?;
    let payload_b64 = Base64::UrlSafeNoPad.encode(&payload_json);
    let mut token = String::with_capacity(header_b64.len() + 1 + payload_b64.len() + 1 + 43);
    token.push_str(&header_b64);
    token.push('.');
    token.push_str(&payload_b64);
    let mut mac = mac_template.clone();
    mac.update(token.as_bytes());
    let tag = mac.finalize().into_bytes();
    token.push('.');
    Base64::UrlSafeNoPad.append(&tag, &mut token);
    Ok(token)
}

fn validate_hs256_header(header_b64: &str) -> Result<(), BrowserTokenError> {
    let header_bytes = Base64::UrlSafeNoPad
        .decode(header_b64)
        .ok_or_else(|| BrowserTokenError::Decode("invalid header encoding".into()))?;
    let header_value: serde_json::Value = serde_json::from_slice(&header_bytes)
        .map_err(|e| BrowserTokenError::Decode(format!("invalid header JSON: {e}")))?;
    let Some(header) = header_value.as_object() else {
        return Err(BrowserTokenError::Decode(
            "header must be a JSON object".into(),
        ));
    };
    crate::bail_if!(
        header.get("alg").and_then(serde_json::Value::as_str) != Some("HS256"),
        BrowserTokenError::Decode("unsupported JWT algorithm".into())
    );
    crate::bail_if!(
        header.contains_key("crit"),
        BrowserTokenError::Decode("unsupported JWT crit header".into())
    );
    crate::bail_if!(
        header.contains_key("b64") || header.contains_key("enc") || header.contains_key("zip"),
        BrowserTokenError::Decode("unsupported JWT header parameter".into())
    );
    if let Some(typ) = header.get("typ") {
        crate::bail_if!(
            !typ.as_str().is_some_and(|t| t.eq_ignore_ascii_case("JWT")),
            BrowserTokenError::Decode("unsupported JWT typ header".into())
        );
    }
    Ok(())
}

pub fn cookie_value<'a>(cookie_header: &'a str, name: &str) -> Option<&'a str> {
    cookie_header.split(';').find_map(|pair| {
        let pair = pair.trim();
        let (k, v) = pair.split_once('=')?;
        if k.trim() == name {
            Some(v.trim())
        } else {
            None
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    const NOW: i64 = 1_750_000_000;
    fn authority() -> BrowserTokenAuthority {
        let secret = b"0123456789abcdef0123456789abcdef".to_vec();
        BrowserTokenAuthority::new(BrowserTokenConfig::new(secret)).unwrap()
    }
    fn identity() -> BrowserIdentity {
        BrowserIdentity {
            username: "alice".into(),
            tenant: Some("acme".into()),
            role: Role::Write,
        }
    }
    #[test]
    fn rejects_short_secret() {
        let err = BrowserTokenAuthority::new(BrowserTokenConfig::new(b"too-short".to_vec()));
        assert!(err.is_err());
    }
    #[test]
    fn issue_then_validate_access_roundtrip() {
        let auth = authority();
        let tokens = auth.issue(&identity(), NOW).unwrap();
        let id = auth
            .validate_access(&tokens.access_token, NOW + 60)
            .unwrap();
        assert_eq!(id, identity());
        assert_eq!(tokens.access_expires_in, 15 * 60);
    }
    #[test]
    fn platform_scoped_identity_has_no_tenant() {
        let auth = authority();
        let id = BrowserIdentity {
            username: "root".into(),
            tenant: None,
            role: Role::Admin,
        };
        let tokens = auth.issue(&id, NOW).unwrap();
        let got = auth.validate_access(&tokens.access_token, NOW + 1).unwrap();
        assert_eq!(got.tenant, None);
        assert_eq!(got.role, Role::Admin);
    }
    #[test]
    fn expired_access_token_rejected() {
        let auth = authority();
        let tokens = auth.issue(&identity(), NOW).unwrap();
        let err = auth
            .validate_access(&tokens.access_token, NOW + 16 * 60)
            .unwrap_err();
        assert_eq!(err, BrowserTokenError::Expired);
    }
    #[test]
    fn not_yet_valid_token_rejected() {
        let auth = authority();
        let tokens = auth.issue(&identity(), NOW).unwrap();
        let err = auth
            .validate_access(&tokens.access_token, NOW - 10)
            .unwrap_err();
        assert_eq!(err, BrowserTokenError::NotYetValid);
    }
    #[test]
    fn refresh_token_cannot_authenticate_a_session() {
        let auth = authority();
        let tokens = auth.issue(&identity(), NOW).unwrap();
        let err = auth
            .validate_access(&tokens.refresh_token, NOW + 60)
            .unwrap_err();
        assert!(matches!(err, BrowserTokenError::WrongType { .. }));
    }
    #[test]
    fn access_token_cannot_be_used_at_refresh_endpoint() {
        let auth = authority();
        let tokens = auth.issue(&identity(), NOW).unwrap();
        let err = auth
            .validate_refresh(&tokens.access_token, NOW + 60)
            .unwrap_err();
        assert!(matches!(err, BrowserTokenError::WrongType { .. }));
    }
    #[test]
    fn refresh_validates_and_mints_new_access() {
        let auth = authority();
        let tokens = auth.issue(&identity(), NOW).unwrap();
        let later = NOW + 10 * 60;
        let new_access = auth.issue_access(&tokens.refresh_token, later).unwrap();
        let got = auth.validate_access(&new_access, NOW + 20 * 60).unwrap();
        assert_eq!(got, identity());
    }
    #[test]
    fn token_signed_by_a_different_secret_is_rejected() {
        let auth = authority();
        let other = BrowserTokenAuthority::new(BrowserTokenConfig::new(
            b"FEDCBA9876543210FEDCBA9876543210".to_vec(),
        ))
        .unwrap();
        let tokens = other.issue(&identity(), NOW).unwrap();
        let err = auth
            .validate_access(&tokens.access_token, NOW + 60)
            .unwrap_err();
        assert!(matches!(err, BrowserTokenError::Decode(_)));
    }
    #[test]
    fn wrong_audience_rejected() {
        let auth = authority();
        let mut cfg = BrowserTokenConfig::new(b"0123456789abcdef0123456789abcdef".to_vec());
        cfg.audience = "someone-else".to_string();
        let other = BrowserTokenAuthority::new(cfg).unwrap();
        let tokens = other.issue(&identity(), NOW).unwrap();
        let err = auth
            .validate_access(&tokens.access_token, NOW + 60)
            .unwrap_err();
        assert!(matches!(err, BrowserTokenError::Decode(_)));
    }
    #[test]
    fn refresh_cookie_carries_security_attributes() {
        let auth = authority();
        let cookie = auth.refresh_cookie("the.jwt.value");
        assert!(cookie.contains("reddb_refresh=the.jwt.value"));
        assert!(cookie.contains("HttpOnly"));
        assert!(cookie.contains("Secure"));
        assert!(cookie.contains("SameSite=Strict"));
        assert!(cookie.contains("Path=/auth/browser"));
        assert!(cookie.contains("Max-Age=2592000"));
    }
    #[test]
    fn clear_cookie_expires_immediately() {
        let auth = authority();
        let cookie = auth.clear_cookie();
        assert!(cookie.contains("reddb_refresh=;"));
        assert!(cookie.contains("Max-Age=0"));
        assert!(cookie.contains("HttpOnly"));
    }
    #[test]
    fn samesite_none_forces_secure() {
        let mut cfg = BrowserTokenConfig::new(b"0123456789abcdef0123456789abcdef".to_vec());
        cfg.same_site = SameSite::None;
        cfg.cookie_secure = false;
        let auth = BrowserTokenAuthority::new(cfg).unwrap();
        let cookie = auth.refresh_cookie("x");
        assert!(cookie.contains("SameSite=None"));
        assert!(cookie.contains("Secure"));
    }
    #[test]
    fn cookie_value_extracts_named_cookie() {
        let header = "other=1; reddb_refresh=abc.def.ghi; theme=dark";
        assert_eq!(cookie_value(header, "reddb_refresh"), Some("abc.def.ghi"));
        assert_eq!(cookie_value(header, "missing"), None);
    }
    #[test]
    fn cookie_value_handles_single_cookie() {
        assert_eq!(
            cookie_value("reddb_refresh=solo", "reddb_refresh"),
            Some("solo")
        );
    }

    fn sign_raw_jwt(header_json: &str, payload_json: &str, secret: &[u8]) -> String {
        let header_b64 = Base64::UrlSafeNoPad.encode(header_json.as_bytes());
        let payload_b64 = Base64::UrlSafeNoPad.encode(payload_json.as_bytes());
        let signing_input = format!("{header_b64}.{payload_b64}");
        let mut mac = HmacSha256::new_from_slice(secret).unwrap();
        mac.update(signing_input.as_bytes());
        let sig = Base64::UrlSafeNoPad.encode(mac.finalize().into_bytes());
        format!("{signing_input}.{sig}")
    }

    fn valid_claims_json() -> String {
        serde_json::json!({
            "iss": "reddb-browser",
            "aud": "reddb-redwire",
            "sub": "alice",
            "exp": NOW + 900,
            "iat": NOW,
            "nbf": NOW,
            "typ": "access",
            "role": "write",
            "tenant": "acme",
            "sid": "session-family"
        })
        .to_string()
    }

    #[test]
    fn rejects_malformed_segment_counts_and_padding() {
        let auth = authority();
        let tokens = auth.issue(&identity(), NOW).unwrap();
        let parts: Vec<&str> = tokens.access_token.split('.').collect();
        assert_eq!(parts.len(), 3);
        assert_eq!(parts[0], "eyJ0eXAiOiJKV1QiLCJhbGciOiJIUzI1NiJ9");

        for bad in [
            "".to_string(),
            "onlyone".to_string(),
            format!("{}.{}", parts[0], parts[1]),
            format!("{}.{}.{}.extra", parts[0], parts[1], parts[2]),
            format!("{}.{}.", parts[0], parts[1]),
            format!(".{}.{}", parts[1], parts[2]),
            format!("{}.{}.{}=", parts[0], parts[1], parts[2]),
            format!("{}.{}.{}==", parts[0], parts[1], parts[2]),
        ] {
            assert!(
                matches!(
                    auth.validate_access(&bad, NOW + 1),
                    Err(BrowserTokenError::Decode(_))
                ),
                "expected Decode error for {bad:?}"
            );
        }

        // Even if signed with the valid secret, padded or non-canonical segments must be rejected.
        let secret = b"0123456789abcdef0123456789abcdef";
        let padded_header = format!(
            "{}=",
            Base64::UrlSafeNoPad.encode(br#"{"alg":"HS256","x":1}"#)
        );
        let payload_b64 = Base64::UrlSafeNoPad.encode(valid_claims_json().as_bytes());
        let signing_input = format!("{padded_header}.{payload_b64}");
        let mut mac = HmacSha256::new_from_slice(secret).unwrap();
        mac.update(signing_input.as_bytes());
        let padded_token = format!(
            "{signing_input}.{}",
            Base64::UrlSafeNoPad.encode(mac.finalize().into_bytes())
        );
        assert!(matches!(
            auth.validate_access(&padded_token, NOW + 1),
            Err(BrowserTokenError::Decode(_))
        ));

        // Non-canonical trailing bits in a signed header must also be rejected.
        let mut non_canon_header = Base64::UrlSafeNoPad.encode(br#"{"alg":"HS256"}"#);
        // `{"alg":"HS256"}` is 15 bytes -> 20 chars; add 1 byte so 16 bytes -> 22 chars (tail len 2, 4 unused bits).
        let base_16 = Base64::UrlSafeNoPad.encode(br#"{"alg":"HS256"} "#);
        let mut bytes = base_16.into_bytes();
        // Flip the lowest bit of the last base64url char to make unused trailing bits non-zero.
        let last = bytes.last_mut().unwrap();
        *last = if *last == b'B' { b'C' } else { b'B' };
        non_canon_header.clear();
        non_canon_header.push_str(std::str::from_utf8(&bytes).unwrap());
        let nc_input = format!("{non_canon_header}.{payload_b64}");
        let mut mac = HmacSha256::new_from_slice(secret).unwrap();
        mac.update(nc_input.as_bytes());
        let nc_token = format!(
            "{nc_input}.{}",
            Base64::UrlSafeNoPad.encode(mac.finalize().into_bytes())
        );
        assert!(matches!(
            auth.validate_access(&nc_token, NOW + 1),
            Err(BrowserTokenError::Decode(_))
        ));
    }

    #[test]
    fn rejects_unsupported_algorithms_and_critical_headers() {
        let auth = authority();
        let secret = b"0123456789abcdef0123456789abcdef";
        let payload = valid_claims_json();

        // Unsigned alg=none
        let unsigned_none = format!(
            "{}.{}.",
            Base64::UrlSafeNoPad.encode(br#"{"alg":"none","typ":"JWT"}"#),
            Base64::UrlSafeNoPad.encode(payload.as_bytes()),
        );
        assert!(matches!(
            auth.validate_access(&unsigned_none, NOW + 1),
            Err(BrowserTokenError::Decode(_))
        ));

        for bad_header in [
            r#"{"alg":"none","typ":"JWT"}"#,
            r#"{"alg":"RS256","typ":"JWT"}"#,
            r#"{"alg":"HS512","typ":"JWT"}"#,
            r#"{"typ":"JWT"}"#,
            r#"{"alg":"HS256","crit":["exp"]}"#,
            r#"{"alg":"HS256","crit":[]}"#,
            r#"{"alg":"HS256","crit":null}"#,
            r#"{"alg":"HS256","b64":false}"#,
            r#"{"alg":"HS256","enc":"A256GCM"}"#,
            r#"{"alg":"HS256","zip":"DEF"}"#,
            r#"{"alg":"HS256","typ":"JWE"}"#,
            r#"[]"#,
        ] {
            let token = sign_raw_jwt(bad_header, &payload, secret);
            assert!(
                matches!(
                    auth.validate_access(&token, NOW + 1),
                    Err(BrowserTokenError::Decode(_))
                ),
                "expected Decode error for header {bad_header}"
            );
        }
    }

    #[test]
    fn rejects_wrong_issuer_tampered_payload_and_oversized_token() {
        let auth = authority();
        let secret = b"0123456789abcdef0123456789abcdef";
        let mut cfg = BrowserTokenConfig::new(secret.to_vec());
        cfg.issuer = "other-issuer".to_string();
        let other = BrowserTokenAuthority::new(cfg).unwrap();
        let wrong_iss = other.issue(&identity(), NOW).unwrap();
        assert!(matches!(
            auth.validate_access(&wrong_iss.access_token, NOW + 1),
            Err(BrowserTokenError::Decode(_))
        ));

        // Tamper payload byte without updating signature.
        let tokens = auth.issue(&identity(), NOW).unwrap();
        let mut parts: Vec<String> = tokens
            .access_token
            .split('.')
            .map(ToString::to_string)
            .collect();
        let tampered_payload = Base64::UrlSafeNoPad.encode(valid_claims_json().as_bytes());
        parts[1] = tampered_payload;
        let tampered = parts.join(".");
        assert!(matches!(
            auth.validate_access(&tampered, NOW + 1),
            Err(BrowserTokenError::Decode(_))
        ));

        // Oversized token rejected before decoding.
        let huge = format!("a.{}.c", "x".repeat(MAX_JWT_BYTES + 1));
        assert!(matches!(
            auth.validate_access(&huge, NOW + 1),
            Err(BrowserTokenError::Decode(_))
        ));
    }

    #[test]
    fn exp_and_nbf_boundary_semantics_match_zero_leeway() {
        let auth = authority();
        let tokens = auth.issue(&identity(), NOW).unwrap();
        assert!(auth.validate_access(&tokens.access_token, NOW).is_ok());
        assert_eq!(
            auth.validate_access(&tokens.access_token, NOW - 1),
            Err(BrowserTokenError::NotYetValid)
        );
        assert!(auth
            .validate_access(&tokens.access_token, NOW + 15 * 60 - 1)
            .is_ok());
        assert_eq!(
            auth.validate_access(&tokens.access_token, NOW + 15 * 60),
            Err(BrowserTokenError::Expired)
        );
    }

    #[test]
    fn rfc_7515_appendix_a1_hs256_vector() {
        // Official RFC 7515 Appendix A.1.1 HS256 test vector.
        let header_b64 = "eyJ0eXAiOiJKV1QiLA0KICJhbGciOiJIUzI1NiJ9";
        let payload_b64 = "eyJpc3MiOiJqb2UiLA0KICJleHAiOjEzMDA4MTkzODAsDQogImh0dHA6Ly9leGFtcGxlLmNvbS9pc19yb290Ijp0cnVlfQ";
        let key_b64 = "AyM1SysPpbyDfgZld3umj1qzKObwVMkoqQ-EstJQLr_T-1qS0gZH75aKtMN3Yj0iPS4hcgUuTwjAzZr1Z9CAow";
        let expected_sig = "dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk";
        let key = Base64::UrlSafeNoPad.decode(key_b64).unwrap();
        let signing_input = format!("{header_b64}.{payload_b64}");
        let mut mac = HmacSha256::new_from_slice(&key).unwrap();
        mac.update(signing_input.as_bytes());
        assert_eq!(
            Base64::UrlSafeNoPad.encode(mac.finalize().into_bytes()),
            expected_sig
        );
        assert!(validate_hs256_header(header_b64).is_ok());
    }
}
