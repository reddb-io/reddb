use super::credential_registry::{
    owner_key, session_keys, CredentialRegistry, Grant, LoginGrantMemo,
};
use super::UserId;
use parking_lot::RwLock;
use std::collections::HashSet;
use std::sync::Arc;

use jsonwebtoken::{decode, encode, Algorithm, DecodingKey, EncodingKey, Header, Validation};

use super::Role;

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
            issuer: "reddb-browser".to_string(),
            audience: "reddb-redwire".to_string(),
            access_ttl_secs: 15 * 60,
            refresh_ttl_secs: 30 * 24 * 60 * 60,
            cookie_secure: true,
            same_site: SameSite::Strict,
            cookie_name: "reddb_refresh".to_string(),
            cookie_path: "/auth/browser".to_string(),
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
    encoding: EncodingKey,
    decoding: DecodingKey,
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
        if config.secret.len() < MIN_SECRET_BYTES {
            return Err(format!(
                "browser-token secret must be at least {MIN_SECRET_BYTES} bytes, got {}",
                config.secret.len()
            ));
        }
        let config = config.sanitised();
        let encoding = EncodingKey::from_secret(&config.secret);
        let decoding = DecodingKey::from_secret(&config.secret);
        Ok(Self {
            config,
            encoding,
            decoding,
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
        if owner
            != owner_key(&UserId::from_parts(
                identity.tenant.as_deref(),
                &identity.username,
            ))
        {
            return Err(BrowserTokenError::Revoked);
        }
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
        if owner
            != owner_key(&UserId::from_parts(
                identity.tenant.as_deref(),
                &identity.username,
            ))
        {
            return Err(BrowserTokenError::Revoked);
        }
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
        if !changed {
            return Err(BrowserTokenError::Revoked);
        }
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
        encode(&Header::new(Algorithm::HS256), &claims, &self.encoding)
            .map_err(|e| format!("encode browser token: {e}"))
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

    fn refresh_token_id(&self, token: &str) -> Option<(String, String, i64)> {
        let mut validation = Validation::new(Algorithm::HS256);
        validation.set_issuer(&[self.config.issuer.as_str()]);
        validation.set_audience(&[self.config.audience.as_str()]);
        validation.validate_exp = false;
        validation.validate_nbf = false;
        validation.required_spec_claims = HashSet::new();
        decode::<Claims>(token, &self.decoding, &validation)
            .ok()
            .and_then(|data| {
                let claims = data.claims;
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
        let mut validation = Validation::new(Algorithm::HS256);
        validation.set_issuer(&[self.config.issuer.as_str()]);
        validation.set_audience(&[self.config.audience.as_str()]);
        validation.validate_exp = false;
        validation.validate_nbf = false;
        validation.required_spec_claims = HashSet::new();

        let data = decode::<Claims>(token, &self.decoding, &validation)
            .map_err(|e| BrowserTokenError::Decode(e.to_string()))?;
        let claims = data.claims;

        if claims.typ != expected.as_str() {
            return Err(BrowserTokenError::WrongType {
                expected,
                got: claims.typ,
            });
        }
        if now >= claims.exp {
            return Err(BrowserTokenError::Expired);
        }
        if let Some(nbf) = claims.nbf {
            if now < nbf {
                return Err(BrowserTokenError::NotYetValid);
            }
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
        if grant.expires_ms <= now_ms
            || grant.username != identity.username
            || grant.tenant != identity.tenant
            || grant.role != identity.role.as_str()
        {
            return Err(BrowserTokenError::Revoked);
        }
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
            username: "alice".to_string(),
            tenant: Some("acme".to_string()),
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
            username: "root".to_string(),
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
}
