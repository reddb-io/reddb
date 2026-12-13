//! AuthStore manages users, sessions, and API keys for the database.
//!
//! Password hashing delegates to the existing Argon2id implementation in
//! `crate::storage::encryption::argon2id`.  Token generation uses the
//! OS CSPRNG (`crate::crypto::os_random`) plus SHA-256.
#![deny(clippy::disallowed_methods)]

use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock, RwLock};

use crate::crypto::os_random;
use crate::crypto::sha256::sha256;
use crate::storage::encryption::argon2id::{derive_key, Argon2Params};
use crate::storage::engine::pager::Pager;

use super::column_policy_gate::{ColumnAccessRequest, ColumnPolicyGate, ColumnPolicyOutcome};
use super::credential_registry::{
    owner_key, session_keys, CredentialRegistry, Grant as SessionGrant,
};
use super::enforcement_mode::{legacy_rbac_decision, PolicyEnforcementMode};
use super::login_guard::{LoginBan, LoginBanTarget, LoginGuard, Reservation};
use super::login_rate_limit::LoginRateLimiter;
use super::managed_policy::{ManagedPolicyDecision, ManagedPolicyGate, PolicyOp};
use super::policies::{self as iam_policies, EvalContext, Policy, ResourceRef, SimulationOutcome};
use super::privileges::{
    check_grant, Action, AuthzContext, AuthzError, Grant, GrantPrincipal, GrantsView,
    PermissionCache, Resource, UserAttributes,
};
use super::registry::ConfigRegistry;
use super::vault::{KeyPair, Vault, VaultState};
use super::{now_ms, ApiKey, AuthConfig, AuthError, Role, Session, User, UserId};
use crate::runtime::control_events::{
    ControlEvent, ControlEventConfig, ControlEventCtx, ControlEventLedger, EventKind, Outcome,
    Sensitivity,
};

// ---------------------------------------------------------------------------
// PrincipalRef + SimCtx — IAM policy attachments
// ---------------------------------------------------------------------------

/// Principal targeted by `attach_policy` / `detach_policy`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum PrincipalRef {
    User(UserId),
    Group(String),
}

/// Reserved IAM group that every principal belongs to. Used by the
/// GRANT-to-PUBLIC compatibility layer.
pub const PUBLIC_IAM_GROUP: &str = "__public__";

/// Optional context overrides for `simulate` — anything not set falls back
/// to a default value when the kernel evaluates the request.
#[derive(Debug, Clone, Default)]
pub struct SimCtx {
    pub current_tenant: Option<String>,
    pub peer_ip: Option<std::net::IpAddr>,
    pub mfa_present: bool,
    pub now_ms: Option<u128>,
}

/// Control-event dependencies for audited IAM policy mutations.
///
/// The existing `put_policy` / `delete_policy` / attach / detach
/// methods remain unaudited for bootstrap and synthetic GRANT internals.
/// Public mutation surfaces that need evidence pass this context to the
/// `*_with_control_events` siblings.
pub struct PolicyMutationControl<'a> {
    pub ctx: &'a ControlEventCtx<'a>,
    pub ledger: &'a dyn ControlEventLedger,
    pub config: ControlEventConfig,
    pub registry: Option<&'a ConfigRegistry>,
    pub actor: &'a UserId,
    pub eval_ctx: &'a EvalContext,
}

/// Control-event dependencies for audited user lifecycle mutations.
pub struct UserLifecycleControl<'a> {
    pub ctx: &'a ControlEventCtx<'a>,
    pub ledger: &'a dyn ControlEventLedger,
    pub config: ControlEventConfig,
}

#[derive(Clone)]
struct AuthStoreControlEvents {
    ledger: Arc<dyn ControlEventLedger>,
    config: ControlEventConfig,
}

struct PolicyEventMeta<'a> {
    kind: EventKind,
    action: &'static str,
    policy_id: &'a str,
    policy: Option<&'a Policy>,
    principal: Option<&'a PrincipalRef>,
}

// ---------------------------------------------------------------------------
// BootstrapResult
// ---------------------------------------------------------------------------

/// Result of a successful bootstrap operation.
///
/// The `certificate` is the hex-encoded string the admin must save --
/// it is the ONLY way to unseal the vault after a restart.
pub struct BootstrapResult {
    pub user: User,
    pub api_key: ApiKey,
    /// Certificate hex string.  `None` when vault is not configured.
    pub certificate: Option<String>,
}

impl std::fmt::Debug for BootstrapResult {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BootstrapResult")
            .field("user", &self.user)
            .field("api_key", &"<redacted>")
            .field(
                "certificate",
                &self.certificate.as_ref().map(|_| "<redacted>"),
            )
            .finish()
    }
}

// ---------------------------------------------------------------------------
// AuthStore
// ---------------------------------------------------------------------------

/// Central in-process authority for auth state.
///
/// All mutations are guarded by `RwLock`s so the store is `Send + Sync`.
pub struct AuthStore {
    /// `(tenant_id, username) -> User`. Tenant scoping is built into the
    /// key so `alice@acme` and `alice@globex` are distinct identities.
    users: RwLock<HashMap<UserId, User>>,
    sessions: RwLock<HashMap<String, Session>>,
    pub(crate) credential_registry: parking_lot::RwLock<Option<Arc<CredentialRegistry>>>,
    counted_session_tokens: RwLock<HashSet<String>>,
    /// key-string -> (owner UserId, role)
    api_key_index: RwLock<HashMap<String, (UserId, Role)>>,
    /// Once true, bootstrap() is permanently sealed.
    bootstrapped: AtomicBool,
    config: AuthConfig,
    /// Optional encrypted vault for persisting auth state to pager pages.
    vault: RwLock<Option<Vault>>,
    /// Reference to the pager for vault page I/O.
    pager: Option<Arc<Pager>>,
    /// Called after each successful vault save. Vault pages are written to
    /// the data file directly, outside the commit WAL, so a serverless WAL
    /// archive must publish a generation to capture them.
    vault_persist_hook: RwLock<Option<Arc<dyn Fn() + Send + Sync>>>,
    /// Existing operator credential; bootstrap must preserve this seal.
    provided_certificate: Option<String>,
    /// Certificate-based keypair for token signing and vault seal.
    /// Populated after bootstrap or after restoring from a sealed vault.
    keypair: RwLock<Option<KeyPair>>,
    /// Encrypted key-value store for arbitrary secrets.
    /// Persisted to vault alongside users/api_keys.
    vault_kv: RwLock<HashMap<String, String>>,
    secret_key_init: std::sync::Mutex<()>,
    /// Plain (non-encrypted) user key-value store for `$kv.*` / `SET KV`
    /// (#1602). Deliberately isolated from `vault_kv` (encrypted secrets)
    /// and from the runtime config store — three independent flat-maps,
    /// no mixing. Backs the `kv:read` / `kv:write` IAM-gated resolver.
    plain_kv: RwLock<HashMap<String, String>>,
    /// Per-user GRANT rows. Persisted via `vault_kv` under the
    /// `red.acl.grants.<tenant>/<user>` key prefix so existing snapshot
    /// logic keeps working without modification. See `privileges` module
    /// for the resolution algorithm.
    grants: RwLock<HashMap<UserId, Vec<Grant>>>,
    /// PUBLIC grants — apply to every authenticated principal.
    public_grants: RwLock<Vec<Grant>>,
    /// PG-style account attributes (`VALID UNTIL`, `CONNECTION LIMIT`,
    /// `search_path`). Keyed by `UserId`. Persisted under
    /// `red.acl.attrs.<tenant>/<user>`.
    user_attributes: RwLock<HashMap<UserId, UserAttributes>>,
    /// Live session count per user — used by `CONNECTION LIMIT`
    /// enforcement on login. Bumped at authenticate, decremented at
    /// session revoke / expiry.
    session_count_by_user: RwLock<HashMap<UserId, u32>>,
    /// Pre-resolved (resource, action) cache built per-user so the
    /// hot path skips a linear scan of the user's grants on every
    /// statement. Invalidated on GRANT / REVOKE / ALTER USER.
    permission_cache: RwLock<HashMap<UserId, PermissionCache>>,
    /// IAM-style policies, keyed by id. Persisted under
    /// `red.iam.policies`. The kernel in `super::policies` owns the
    /// Policy type — this map just deduplicates and shares.
    policies: RwLock<HashMap<String, Arc<Policy>>>,
    /// Per-user policy attachments — ordered list of policy ids.
    /// Persisted under `red.iam.attachments.users`.
    user_attachments: RwLock<HashMap<UserId, Vec<String>>>,
    /// Per-group policy attachments. Users join groups through
    /// `UserAttributes::groups`; effective policies resolve group
    /// attachments before user-direct attachments.
    group_attachments: RwLock<HashMap<String, Vec<String>>>,
    /// Cached effective `Vec<Arc<Policy>>` per user. Invalidated on
    /// any policy mutation that affects the user's attachments.
    iam_effective_cache: RwLock<HashMap<UserId, Vec<Arc<Policy>>>>,
    /// Once any IAM policy is installed, authorization switches to the
    /// IAM evaluator and stays deny-by-default even if policies are
    /// later deleted. Persisted under `red.iam.enabled`.
    iam_authorization_enabled: AtomicBool,
    /// Selects the fallback behaviour when the IAM evaluator returns
    /// `DefaultDeny`. See [`PolicyEnforcementMode`] and #712 / S5A.
    /// Default is [`PolicyEnforcementMode::default_existing_install`]
    /// (`LegacyRbac`) so an existing install upgrading past #712
    /// keeps its current authorization posture until the operator
    /// flips it explicitly. The bootstrap path sets this to
    /// `PolicyOnly` for fresh installs; the boot-time config loader
    /// supersedes both when a `policy.enforcement_mode` key in `red.config`
    /// value is present in the configured value store.
    enforcement_mode: RwLock<PolicyEnforcementMode>,
    /// Once-per-boot flag used by [`AuthStore::take_legacy_rbac_warn_once`]
    /// to deliver exactly one `warn`-level log line when the store is
    /// running under [`PolicyEnforcementMode::LegacyRbac`]. The boot
    /// path checks the flag and, if it can claim it, emits the line.
    legacy_rbac_boot_warn_emitted: AtomicBool,
    /// `(tenant, role) → HashSet<CollectionId>` cache used by the AI
    /// pipeline (issue #119). Distinct from `permission_cache`, which
    /// is keyed by `UserId` and answers `(resource, action)` lookups —
    /// this cache answers the inverse "what collections is this scope
    /// allowed to read?" query that `AuthorizedSearch` uses to
    /// pre-filter SEARCH SIMILAR / SEARCH CONTEXT candidates before any
    /// similarity score is computed. Entries TTL out at 60s and are
    /// invalidated explicitly on GRANT/REVOKE/CREATE POLICY/DROP
    /// POLICY/DROP COLLECTION.
    visible_collections_cache: super::scope_cache::AuthCache,
    control_events: RwLock<Option<AuthStoreControlEvents>>,
    /// Token buckets consulted by every password-login transport before
    /// the Argon2 verification. See [`super::login_rate_limit`].
    login_rate_limiter: parking_lot::RwLock<Arc<LoginRateLimiter>>,
    /// Failure-driven source bans and account delay, consulted before the
    /// rate limiter. See [`super::login_guard`].
    login_guard: parking_lot::RwLock<Arc<LoginGuard>>,
    /// Session lifetime in force: `AuthConfig::session_ttl_secs` unless
    /// `REDDB_AUTH_SESSION_TTL_SECS` or `auth.session_ttl_secs` says
    /// otherwise. See [`super::login_config`].
    session_ttl_secs: AtomicU64,
    /// Effective login-protection settings and their sources, as last
    /// resolved. Read by `SHOW CONFIG auth.login` and the admin listing.
    login_settings: parking_lot::RwLock<Arc<Vec<super::login_config::Effective>>>,
    /// Password verifications run by login since construction.
    password_verifications: AtomicU64,
    /// Per-principal count of durable-grant revocations. Bumped under the
    /// user-map write lock; a login compares it around its out-of-lock
    /// grant write so a revocation that lands in between wins.
    durable_revocations: parking_lot::Mutex<HashMap<UserId, u64>>,
}

/// An admitted login attempt. Settle it with
/// [`AuthStore::record_login_outcome`]; dropped unsettled (a bucket
/// refusal, an aborted exchange, a client that hung up), it releases its
/// in-flight reservation in the failed-login guard, so an attempt that
/// never reaches a verdict can never count as a failure.
pub struct LoginAttempt {
    guard: Arc<LoginGuard>,
    limiter: Arc<LoginRateLimiter>,
    id: UserId,
    principal: String,
    source: Option<std::net::IpAddr>,
    reservation: Reservation,
    scram: bool,
    settled: bool,
}

impl Drop for LoginAttempt {
    fn drop(&mut self) {
        if !self.settled {
            self.guard.release(self.reservation);
        }
    }
}

impl std::fmt::Debug for LoginAttempt {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LoginAttempt")
            .field("principal", &self.id)
            .field("scram", &self.scram)
            .finish_non_exhaustive()
    }
}

/// RAII reservation for a long-lived wire connection. Dropping the lease
/// releases exactly one CONNECTION LIMIT slot.
pub struct ConnectionLease {
    store: Arc<AuthStore>,
    principal: UserId,
}

impl Drop for ConnectionLease {
    fn drop(&mut self) {
        self.store.decrement_session_count(&self.principal);
    }
}

// Use fast-but-safe Argon2id params for auth hashing (smaller than the
// default 64 MB so that user-management RPCs respond quickly).
fn auth_argon2_params() -> Argon2Params {
    Argon2Params {
        m_cost: 4 * 1024, // 4 MB
        t_cost: 3,
        p: 1,
        tag_len: 32,
    }
}

fn policy_control_fields(
    policy_id: &str,
    policy: Option<&Policy>,
    principal: Option<&PrincipalRef>,
) -> HashMap<String, Sensitivity> {
    let mut fields = HashMap::from([("policy_id".to_string(), Sensitivity::raw(policy_id))]);
    if let Some(policy) = policy {
        let effects = policy
            .statements
            .iter()
            .map(|s| match s.effect {
                iam_policies::Effect::Allow => "allow",
                iam_policies::Effect::Deny => "deny",
            })
            .collect::<Vec<_>>()
            .join(",");
        let actions = policy
            .statements
            .iter()
            .flat_map(|s| s.actions.iter())
            .map(policy_action_pattern)
            .collect::<Vec<_>>()
            .join(",");
        let resources = policy
            .statements
            .iter()
            .flat_map(|s| s.resources.iter())
            .map(policy_resource_pattern)
            .collect::<Vec<_>>()
            .join(",");
        fields.insert("effect".to_string(), Sensitivity::raw(effects));
        fields.insert("action".to_string(), Sensitivity::raw(actions));
        fields.insert("resource".to_string(), Sensitivity::raw(resources));
        if let Some(attrs) = policy_principal_attrs(policy) {
            fields.insert("principal_attrs".to_string(), Sensitivity::raw(attrs));
        }
    }
    if let Some(principal) = principal {
        fields.insert(
            "principal".to_string(),
            Sensitivity::raw(policy_principal_label(principal)),
        );
    }
    fields
}

fn policy_action_pattern(pattern: &iam_policies::ActionPattern) -> String {
    match pattern {
        iam_policies::ActionPattern::Exact(s) => s.clone(),
        iam_policies::ActionPattern::Wildcard => "*".to_string(),
        iam_policies::ActionPattern::Prefix(s) => format!("{s}:*"),
    }
}

fn policy_resource_pattern(pattern: &iam_policies::ResourcePattern) -> String {
    match pattern {
        iam_policies::ResourcePattern::Exact { kind, name } => format!("{kind}:{name}"),
        iam_policies::ResourcePattern::Glob(s) => s.clone(),
        iam_policies::ResourcePattern::Wildcard => "*".to_string(),
    }
}

fn policy_principal_attrs(policy: &Policy) -> Option<String> {
    let mut attrs = Vec::new();
    for condition in policy
        .statements
        .iter()
        .filter_map(|s| s.condition.as_ref())
    {
        if let Some(v) = condition.platform_scoped {
            attrs.push(format!("platform_scoped={v}"));
        }
        if let Some(v) = condition.mfa {
            attrs.push(format!("mfa={v}"));
        }
        if let Some(v) = condition.tenant_match {
            attrs.push(format!("tenant_match={v}"));
        }
    }
    (!attrs.is_empty()).then(|| attrs.join(","))
}

fn policy_principal_label(principal: &PrincipalRef) -> String {
    match principal {
        PrincipalRef::User(uid) => format!("user:{uid}"),
        PrincipalRef::Group(group) => format!("group:{group}"),
    }
}

fn lifecycle_ctx<'a>(actor: crate::runtime::control_events::ActorRef<'a>) -> ControlEventCtx<'a> {
    ControlEventCtx {
        actor,
        scope: None,
        request_id: None,
        trace_id: None,
    }
}

fn user_resource(id: &UserId) -> String {
    format!("user:{id}")
}

fn api_key_resource(api_key_id: &str) -> String {
    format!("apikey:{api_key_id}")
}

/// Hex digest that identifies an API key in control events and, with the
/// `rkh_` prefix, at rest. Accepts either the secret or the stored id, so
/// every entry point can take whichever the caller holds.
fn api_key_id(key: &str) -> String {
    match key.strip_prefix("rkh_") {
        Some(hex) => hex.to_string(),
        None => hex::encode(sha256(key.as_bytes())),
    }
}

/// Stored form of an API key: `rkh_<sha256(secret)>`. The secret is only
/// ever compared by hashing it and looking the result up.
pub(crate) fn api_key_credential_id(token: &str) -> String {
    format!("rkh_{}", api_key_id(token))
}

// The SCRAM salt changes on reset or re-creation and survives transparent KDF upgrades.
fn account_stamp(user: &User) -> String {
    let salt = user
        .scram_verifier
        .as_ref()
        .map_or(&[][..], |v| v.salt.as_slice());
    let mut bytes = user.created_at.to_le_bytes().to_vec();
    bytes.extend_from_slice(salt);
    hex::encode(sha256(&bytes))
}

fn user_control_fields(
    id: &UserId,
    role: Option<Role>,
    enabled: Option<bool>,
    include_password: bool,
) -> HashMap<String, Sensitivity> {
    let mut fields = HashMap::from([
        (
            "username".to_string(),
            Sensitivity::raw(id.username.clone()),
        ),
        (
            "tenant_id".to_string(),
            Sensitivity::raw(id.tenant.clone().unwrap_or_default()),
        ),
    ]);
    if let Some(role) = role {
        fields.insert("role".to_string(), Sensitivity::raw(role.as_str()));
    }
    if let Some(enabled) = enabled {
        fields.insert("enabled".to_string(), Sensitivity::raw(enabled.to_string()));
    }
    if include_password {
        fields.insert("password".to_string(), Sensitivity::redacted());
    }
    fields
}

fn api_key_control_fields(
    id: &UserId,
    role: Role,
    api_key_id: &str,
) -> HashMap<String, Sensitivity> {
    let mut fields = user_control_fields(id, Some(role), None, false);
    fields.insert("api_key_id".to_string(), Sensitivity::raw(api_key_id));
    fields.insert("api_key".to_string(), Sensitivity::redacted());
    fields
}

fn outcome_for_user_error(err: &AuthError) -> Outcome {
    if matches!(err, AuthError::Internal(_)) {
        Outcome::Error
    } else {
        Outcome::Denied
    }
}

fn rw_read<T>(lock: &RwLock<T>) -> std::sync::RwLockReadGuard<'_, T> {
    lock.read().unwrap_or_else(|e| e.into_inner())
}

fn rw_write<T>(lock: &RwLock<T>) -> std::sync::RwLockWriteGuard<'_, T> {
    lock.write().unwrap_or_else(|e| e.into_inner())
}

fn kv_get(map: &RwLock<HashMap<String, String>>, key: &str) -> Option<String> {
    map.read().ok().and_then(|kv| kv.get(key).cloned())
}

fn kv_snapshot(map: &RwLock<HashMap<String, String>>) -> HashMap<String, String> {
    map.read().map(|kv| kv.clone()).unwrap_or_default()
}

fn kv_keys(map: &RwLock<HashMap<String, String>>) -> Vec<String> {
    map.read()
        .map(|kv| kv.keys().cloned().collect())
        .unwrap_or_default()
}

fn restore_kv_entry(kv: &mut HashMap<String, String>, key: String, previous: Option<String>) {
    match previous {
        Some(value) => {
            kv.insert(key, value);
        }
        None => {
            kv.remove(&key);
        }
    }
}

impl AuthStore {
    // -----------------------------------------------------------------
    // Construction
    // -----------------------------------------------------------------

    pub fn new(config: AuthConfig) -> Self {
        // The environment alone until the runtime layers `red.config` on
        // top (see `apply_login_settings`).
        let resolved = super::login_config::resolve_from_env(config.session_ttl_secs);
        Self {
            users: RwLock::new(HashMap::new()),
            sessions: RwLock::new(HashMap::new()),
            credential_registry: parking_lot::RwLock::new(None),
            counted_session_tokens: RwLock::new(HashSet::new()),
            api_key_index: RwLock::new(HashMap::new()),
            bootstrapped: AtomicBool::new(false),
            config,
            vault: RwLock::new(None),
            pager: None,
            vault_persist_hook: RwLock::new(None),
            provided_certificate: None,
            keypair: RwLock::new(None),
            vault_kv: RwLock::new(HashMap::new()),
            secret_key_init: std::sync::Mutex::new(()),
            plain_kv: RwLock::new(HashMap::new()),
            grants: RwLock::new(HashMap::new()),
            public_grants: RwLock::new(Vec::new()),
            user_attributes: RwLock::new(HashMap::new()),
            session_count_by_user: RwLock::new(HashMap::new()),
            permission_cache: RwLock::new(HashMap::new()),
            policies: RwLock::new(HashMap::new()),
            user_attachments: RwLock::new(HashMap::new()),
            group_attachments: RwLock::new(HashMap::new()),
            iam_effective_cache: RwLock::new(HashMap::new()),
            iam_authorization_enabled: AtomicBool::new(false),
            enforcement_mode: RwLock::new(PolicyEnforcementMode::default_existing_install()),
            legacy_rbac_boot_warn_emitted: AtomicBool::new(false),
            visible_collections_cache: super::scope_cache::AuthCache::new(
                super::scope_cache::DEFAULT_TTL,
            ),
            control_events: RwLock::new(None),
            login_rate_limiter: parking_lot::RwLock::new(Arc::new(LoginRateLimiter::new(
                resolved.limiter,
            ))),
            login_guard: parking_lot::RwLock::new(Arc::new(LoginGuard::new(resolved.guard))),
            session_ttl_secs: AtomicU64::new(resolved.session_ttl_secs),
            login_settings: parking_lot::RwLock::new(Arc::new(resolved.effective)),
            password_verifications: AtomicU64::new(0),
            durable_revocations: parking_lot::Mutex::new(HashMap::new()),
        }
    }

    /// The login token buckets shared by every password-login transport.
    pub fn login_rate_limiter(&self) -> Arc<LoginRateLimiter> {
        Arc::clone(&self.login_rate_limiter.read())
    }

    /// Replace the login token buckets (tests, or a config reload).
    pub fn set_login_rate_limiter(&self, limiter: LoginRateLimiter) {
        *self.login_rate_limiter.write() = Arc::new(limiter);
    }

    /// Apply resolved login-protection settings in place: the limiter and
    /// the guard keep their buckets, bans and failures, and take the new
    /// limits from the next attempt. Called on boot and whenever an
    /// `auth.login.*` or `auth.session_ttl_secs` config value changes.
    pub fn apply_login_settings(&self, resolved: super::login_config::Resolved) {
        self.login_rate_limiter().reconfigure(resolved.limiter);
        self.login_guard().reconfigure(resolved.guard);
        self.session_ttl_secs
            .store(resolved.session_ttl_secs, Ordering::Relaxed);
        *self.login_settings.write() = Arc::new(resolved.effective);
    }

    /// Effective login-protection settings and where each came from.
    pub fn login_settings(&self) -> Arc<Vec<super::login_config::Effective>> {
        Arc::clone(&self.login_settings.read())
    }

    /// Default session lifetime, before the environment and `red.config`.
    pub fn default_session_ttl_secs(&self) -> u64 {
        self.config.session_ttl_secs
    }

    /// Session lifetime in force.
    pub fn session_ttl_secs(&self) -> u64 {
        self.session_ttl_secs.load(Ordering::Relaxed)
    }

    /// The failed-login guard shared by every password and SCRAM transport.
    pub fn login_guard(&self) -> Arc<LoginGuard> {
        Arc::clone(&self.login_guard.read())
    }

    /// Replace the failed-login guard (tests, or a config reload).
    pub fn set_login_guard(&self, guard: LoginGuard) {
        *self.login_guard.write() = Arc::new(guard);
    }

    /// Admit one password-login attempt for `(tenant_id, username)` from
    /// `source`. Transports call this before any credential work so a
    /// refused attempt costs neither an Argon2 verification nor a
    /// control-event ledger append. The failed-login guard (source ban,
    /// account delay or lock) is consulted first, then the token buckets,
    /// so a banned caller spends no token. `source` must be the real
    /// client address (the transport peer), never a forwarded header.
    /// Hand the returned attempt to [`Self::record_login_outcome`]; dropped
    /// without an outcome, it is released.
    pub fn admit_login(
        &self,
        tenant_id: Option<&str>,
        username: &str,
        source: Option<std::net::IpAddr>,
    ) -> Result<LoginAttempt, AuthError> {
        let attempt = self.admit_guarded(tenant_id, username, source, false)?;
        // Refused here, the attempt is dropped and its reservation released.
        self.login_rate_limiter
            .read()
            .check(&attempt.principal, source)
            .map_err(AuthError::RateLimited)?;
        Ok(attempt)
    }

    /// Admit one SCRAM exchange: the failed-login guard, then the SCRAM
    /// bucket of the rate limit, whose token a successful exchange refunds.
    pub fn admit_scram_login(
        &self,
        tenant_id: Option<&str>,
        username: &str,
        source: Option<std::net::IpAddr>,
    ) -> Result<LoginAttempt, AuthError> {
        let attempt = self.admit_guarded(tenant_id, username, source, true)?;
        self.login_rate_limiter
            .read()
            .check_scram(&attempt.principal)
            .map_err(AuthError::RateLimited)?;
        Ok(attempt)
    }

    fn admit_guarded(
        &self,
        tenant_id: Option<&str>,
        username: &str,
        source: Option<std::net::IpAddr>,
        scram: bool,
    ) -> Result<LoginAttempt, AuthError> {
        // No account can be named this long; refuse before the name reaches
        // the buckets or the ledger, with the same error as a bad password.
        if username.len() > MAX_LOGIN_USERNAME_BYTES
            || tenant_id.is_some_and(|tenant| tenant.len() > MAX_LOGIN_TENANT_BYTES)
        {
            return Err(AuthError::InvalidCredentials);
        }
        let principal = super::login_rate_limit::login_principal(tenant_id, username);
        let guard = self.login_guard();
        let reservation = guard
            .check(&principal, source)
            .map_err(AuthError::RateLimited)?;
        Ok(LoginAttempt {
            guard,
            limiter: self.login_rate_limiter(),
            id: UserId::from_parts(tenant_id, username),
            principal,
            source,
            reservation,
            scram,
            settled: false,
        })
    }

    /// Feed a login outcome to the failed-login guard. Only
    /// `InvalidCredentials` (wrong password or proof, unknown or disabled
    /// account) counts as a failure; a success clears the account's
    /// consecutive failures (and refunds a SCRAM token); any other error
    /// (expired account, connection limit, ledger outage) only releases the
    /// attempt.
    pub fn record_login_outcome<T>(
        &self,
        mut attempt: LoginAttempt,
        outcome: &Result<T, AuthError>,
    ) {
        attempt.settled = true;
        let guard = &attempt.guard;
        match outcome {
            Ok(_) => {
                guard.record_success(&attempt.principal, attempt.source, attempt.reservation);
                if attempt.scram {
                    attempt.limiter.refund_scram(&attempt.principal);
                }
            }
            Err(AuthError::InvalidCredentials) => {
                for ban in
                    guard.record_failure(&attempt.principal, attempt.source, attempt.reservation)
                {
                    self.report_login_ban(&ban, &attempt.id);
                }
            }
            Err(_) => guard.release(attempt.reservation),
        }
    }

    /// Admit, run `login`, and record its outcome: the whole guarded
    /// password-login sequence for transports that verify synchronously.
    pub fn guarded_password_login<T>(
        &self,
        tenant_id: Option<&str>,
        username: &str,
        source: Option<std::net::IpAddr>,
        login: impl FnOnce() -> Result<T, AuthError>,
    ) -> Result<T, AuthError> {
        let attempt = self.admit_login(tenant_id, username, source)?;
        let outcome = login();
        self.record_login_outcome(attempt, &outcome);
        outcome
    }

    /// Record an operator lifting login bans: one warning and one ledger
    /// event naming the actor and what was released.
    pub fn report_login_guard_release(
        &self,
        actor: Option<&UserId>,
        target: &str,
        released: usize,
    ) {
        tracing::warn!(
            target: "reddb::security",
            actor = %actor.map_or_else(|| "admin-token".to_string(), UserId::to_string),
            target,
            released,
            "operator released failed-login guard entries"
        );
        let Some(configured) = self.configured_control_events() else {
            return;
        };
        let ctx = ControlEventCtx {
            actor: match actor {
                Some(id) => crate::runtime::control_events::ActorRef::User(id),
                None => crate::runtime::control_events::ActorRef::System("admin_token"),
            },
            scope: actor.and_then(|id| id.tenant.as_deref()).map(Cow::Borrowed),
            request_id: None,
            trace_id: None,
        };
        let fields = HashMap::from([(
            "released".to_string(),
            Sensitivity::raw(released.to_string()),
        )]);
        let event = ControlEvent {
            kind: EventKind::AuthLoginBanRelease,
            outcome: Outcome::Allowed,
            action: Cow::Borrowed(EventKind::AuthLoginBanRelease.as_str()),
            resource: Some(target.to_string()),
            reason: None,
            matched_policy_id: None,
            fields,
        };
        if let Err(err) = configured.ledger.emit(&ctx, event) {
            tracing::warn!(
                target: "reddb::security",
                error = %err,
                "control-event ledger refused a login ban release event"
            );
        }
    }

    /// One warning and (rate-limited) one ledger event per ban started,
    /// never per refused attempt.
    fn report_login_ban(&self, ban: &LoginBan, id: &UserId) {
        let (scope, resource) = match ban.target {
            LoginBanTarget::Source(ip) => ("source", format!("source:{ip}")),
            LoginBanTarget::Account => ("account", format!("principal:{id}")),
        };
        if !ban.audit {
            tracing::debug!(
                target: "reddb::security",
                scope,
                resource = %resource,
                "login ban started (audit rate-limited)"
            );
            return;
        }
        tracing::warn!(
            target: "reddb::security",
            scope,
            resource = %resource,
            ban_secs = ban.duration.as_secs(),
            ban_number = ban.ban_number,
            recidive = ban.recidive,
            unaudited_bans_since_last = ban.audit_suppressed,
            "login ban started after repeated failed logins"
        );
        let Some(configured) = self.configured_control_events() else {
            return;
        };
        let actor = match ban.target {
            LoginBanTarget::Source(_) => {
                crate::runtime::control_events::ActorRef::System("login_guard")
            }
            LoginBanTarget::Account => crate::runtime::control_events::ActorRef::User(id),
        };
        let ctx = ControlEventCtx {
            actor,
            scope: id.tenant.as_deref().map(Cow::Borrowed),
            request_id: None,
            trace_id: None,
        };
        let fields = HashMap::from([
            ("scope".to_string(), Sensitivity::raw(scope)),
            (
                "ban_secs".to_string(),
                Sensitivity::raw(ban.duration.as_secs().to_string()),
            ),
            (
                "ban_number".to_string(),
                Sensitivity::raw(ban.ban_number.to_string()),
            ),
            (
                "recidive".to_string(),
                Sensitivity::raw(ban.recidive.to_string()),
            ),
            (
                "unaudited_bans_since_last".to_string(),
                Sensitivity::raw(ban.audit_suppressed.to_string()),
            ),
        ]);
        let event = ControlEvent {
            kind: EventKind::AuthLoginBan,
            outcome: Outcome::Denied,
            action: Cow::Borrowed(EventKind::AuthLoginBan.as_str()),
            resource: Some(resource),
            reason: Some("repeated failed logins".to_string()),
            matched_policy_id: None,
            fields,
        };
        if let Err(err) = configured.ledger.emit(&ctx, event) {
            tracing::warn!(
                target: "reddb::security",
                error = %err,
                "control-event ledger refused a login ban event"
            );
        }
    }

    fn durable_revocation_count(&self, id: &UserId) -> u64 {
        self.durable_revocations
            .lock()
            .get(id)
            .copied()
            .unwrap_or(0)
    }

    /// Password verifications run by login since construction.
    #[doc(hidden)]
    pub fn password_verification_count(&self) -> u64 {
        self.password_verifications.load(Ordering::Relaxed)
    }

    pub fn configure_control_events(
        &self,
        ledger: Arc<dyn ControlEventLedger>,
        config: ControlEventConfig,
    ) {
        *rw_write(&self.control_events) = Some(AuthStoreControlEvents { ledger, config });
    }

    fn configured_control_events(&self) -> Option<AuthStoreControlEvents> {
        rw_read(&self.control_events).clone()
    }

    fn run_with_default_control<T>(
        &self,
        bootstrap_actor: bool,
        controlled: impl FnOnce(&UserLifecycleControl<'_>) -> Result<T, AuthError>,
        unaudited: impl FnOnce() -> Result<T, AuthError>,
    ) -> Result<T, AuthError> {
        if let Some(configured) = self.configured_control_events() {
            let actor = if bootstrap_actor {
                crate::runtime::control_events::ActorRef::System("bootstrap")
            } else {
                crate::runtime::control_events::ActorRef::Anonymous
            };
            let ctx = lifecycle_ctx(actor);
            let control = UserLifecycleControl {
                ctx: &ctx,
                ledger: configured.ledger.as_ref(),
                config: configured.config,
            };
            controlled(&control)
        } else {
            unaudited()
        }
    }

    /// Create an `AuthStore` backed by encrypted vault pages inside the
    /// main `.rdb` database file.
    ///
    /// If vault pages already exist, their contents are loaded and
    /// restored into the in-memory store.  All subsequent mutations are
    /// automatically persisted to the vault pages via the pager.
    pub fn with_vault(config: AuthConfig, pager: Arc<Pager>) -> Result<Self, AuthError> {
        let certificate = crate::utils::env_with_file_fallback("REDDB_CERTIFICATE");
        let passphrase = crate::utils::env_with_file_fallback("REDDB_VAULT_PASSPHRASE");
        match (certificate, passphrase) {
            (Some(_), Some(_)) => Err(AuthError::Internal(
                "set either REDDB_CERTIFICATE or REDDB_VAULT_PASSPHRASE, not both".into(),
            )),
            (None, Some(passphrase)) => Self::with_vault_passphrase(config, pager, &passphrase),
            (certificate, None) => {
                Self::with_vault_optional_certificate(config, pager, certificate.as_deref())
            }
        }
    }

    pub fn with_vault_certificate(
        config: AuthConfig,
        pager: Arc<Pager>,
        certificate_hex: &str,
    ) -> Result<Self, AuthError> {
        Self::with_vault_optional_certificate(config, pager, Some(certificate_hex))
    }

    pub fn with_vault_passphrase(
        config: AuthConfig,
        pager: Arc<Pager>,
        passphrase: &str,
    ) -> Result<Self, AuthError> {
        let mut store = Self::new(config);
        let vault = Vault::with_passphrase(&pager, passphrase)?;
        if let Some(state) = vault.load(&pager)? {
            store.restore_from_vault(state);
        }
        *store.vault.write().map_err(lock_err)? = Some(vault);
        *store.credential_registry.get_mut() =
            Some(Arc::new(CredentialRegistry::local(pager.path())));
        store.pager = Some(pager);
        Ok(store)
    }

    fn with_vault_optional_certificate(
        config: AuthConfig,
        pager: Arc<Pager>,
        certificate_hex: Option<&str>,
    ) -> Result<Self, AuthError> {
        let mut store = Self::new(config);

        // Restore persisted state if vault pages exist. A fresh database does
        // not need a temporary seal: bootstrap generates the certificate and
        // installs the first real vault atomically.
        if Vault::has_saved_state(&pager) {
            let vault = match certificate_hex {
                Some(certificate) => Vault::with_certificate(&pager, certificate)?,
                None => Vault::open(&pager)?,
            };
            if let Some(state) = vault.load(&pager)? {
                store.restore_from_vault(state);
            }
            *store.vault.write().unwrap_or_else(|e| e.into_inner()) = Some(vault);
        } else if let Some(certificate) = certificate_hex {
            let vault = Vault::with_certificate(&pager, certificate)?;
            *store.vault.write().unwrap_or_else(|e| e.into_inner()) = Some(vault);
        }

        *store.credential_registry.get_mut() =
            Some(Arc::new(CredentialRegistry::local(pager.path())));
        store.pager = Some(pager);
        store.provided_certificate =
            certificate_hex.map(|certificate| certificate.trim().to_ascii_lowercase());
        Ok(store)
    }

    pub fn config(&self) -> &AuthConfig {
        &self.config
    }

    pub fn is_enabled(&self) -> bool {
        self.config.enabled
    }

    /// Returns true when no users exist yet and bootstrap hasn't been sealed.
    pub fn needs_bootstrap(&self) -> bool {
        !self.bootstrapped.load(Ordering::Acquire)
            && self.users.read().map(|u| u.is_empty()).unwrap_or(true)
    }

    /// Internal: read-locked lookup by `UserId`.
    fn get_user_cloned(&self, id: &UserId) -> Option<User> {
        self.users.read().ok().and_then(|m| m.get(id).cloned())
    }

    /// Whether bootstrap has already been performed (sealed).
    pub fn is_bootstrapped(&self) -> bool {
        self.bootstrapped.load(Ordering::Acquire)
    }

    /// Bootstrap the first admin user. One-shot, irreversible.
    ///
    /// Uses an atomic compare-exchange to guarantee that even under
    /// concurrent calls, only the first one succeeds. Once sealed,
    /// all subsequent calls fail immediately -- there is no undo.
    ///
    /// When a vault/pager is configured, a certificate-based keypair is
    /// generated and the vault is re-encrypted with the certificate-derived
    /// key.  The certificate hex string is returned in `BootstrapResult`
    /// so the admin can save it.
    pub fn bootstrap(&self, username: &str, password: &str) -> Result<BootstrapResult, AuthError> {
        self.run_with_default_control(
            true,
            |c| self.bootstrap_controlled(username, password, c, None),
            || self.bootstrap_unaudited_with_delivery(username, password, None),
        )
    }

    /// Bootstrap while durably delivering a newly generated vault
    /// certificate before the sealed vault is installed or persisted.
    pub fn bootstrap_with_certificate_delivery(
        &self,
        username: &str,
        password: &str,
        mut deliver: impl FnMut(&str) -> Result<(), AuthError>,
    ) -> Result<BootstrapResult, AuthError> {
        let delivery: &mut dyn FnMut(&str) -> Result<(), AuthError> = &mut deliver;
        if let Some(configured) = self.configured_control_events() {
            let ctx = lifecycle_ctx(crate::runtime::control_events::ActorRef::System(
                "bootstrap",
            ));
            let control = UserLifecycleControl {
                ctx: &ctx,
                ledger: configured.ledger.as_ref(),
                config: configured.config,
            };
            self.bootstrap_controlled(username, password, &control, Some(delivery))
        } else {
            self.bootstrap_unaudited_with_delivery(username, password, Some(delivery))
        }
    }

    pub fn bootstrap_with_control_events(
        &self,
        username: &str,
        password: &str,
        ctx: &ControlEventCtx<'_>,
        ledger: &dyn ControlEventLedger,
        config: ControlEventConfig,
    ) -> Result<BootstrapResult, AuthError> {
        let system_ctx = ControlEventCtx {
            actor: crate::runtime::control_events::ActorRef::System("bootstrap"),
            scope: ctx.scope.clone(),
            request_id: ctx.request_id.clone(),
            trace_id: ctx.trace_id.clone(),
        };
        let control = UserLifecycleControl {
            ctx: &system_ctx,
            ledger,
            config,
        };
        self.bootstrap_controlled(username, password, &control, None)
    }

    /// Backwards-compatible bootstrap entry point for older callers
    /// that used to ask for an operator-owned first admin. Authorization
    /// is now policy-first, so this creates the same ordinary platform
    /// admin as [`Self::bootstrap`].
    pub fn bootstrap_system_admin(
        &self,
        username: &str,
        password: &str,
    ) -> Result<BootstrapResult, AuthError> {
        self.bootstrap(username, password)
    }

    fn bootstrap_unaudited_with_delivery(
        &self,
        username: &str,
        password: &str,
        mut certificate_delivery: Option<&mut dyn FnMut(&str) -> Result<(), AuthError>>,
    ) -> Result<BootstrapResult, AuthError> {
        // Atomic seal: only the first caller wins.
        if self
            .bootstrapped
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return Err(AuthError::Forbidden(
                "bootstrap already completed — sealed permanently".to_string(),
            ));
        }

        // Double-check users are actually empty (belt and suspenders).
        {
            let users = self.users.read().map_err(lock_err)?;
            if !users.is_empty() {
                return Err(AuthError::Forbidden(
                    "bootstrap already completed — users exist".to_string(),
                ));
            }
        }

        let user = self.create_user_in_tenant_unaudited(None, username, password, Role::Admin)?;
        let key = self.create_api_key_in_tenant_unaudited(
            None,
            username,
            "bootstrap",
            Role::Admin,
            None,
        )?;

        // Token signing gets a fresh master secret. Preserve an existing
        // certificate/passphrase seal instead of replacing the operator's key.
        let credential_result = (|| -> Result<Option<String>, AuthError> {
            let certificate = if let Some(ref pager) = self.pager {
                let keypair = KeyPair::generate();
                let mut vault = self.vault.write().map_err(lock_err)?;
                let certificate = if vault.is_none() {
                    let certificate = keypair.certificate_hex();
                    if let Some(deliver) = certificate_delivery.as_mut() {
                        deliver(&certificate)?;
                    }
                    *vault = Some(Vault::with_certificate_bytes(pager, &keypair.certificate)?);
                    Some(certificate)
                } else {
                    self.provided_certificate.clone()
                };
                *self.keypair.write().map_err(lock_err)? = Some(keypair);
                drop(vault);
                self.ensure_vault_secret_key_result()?;
                certificate
            } else {
                None
            };
            *self.enforcement_mode.write().map_err(lock_err)? =
                PolicyEnforcementMode::default_fresh_bootstrap();
            self.vault_kv.write().map_err(lock_err)?.insert(
                "red.config.policy.enforcement_mode".into(),
                PolicyEnforcementMode::default_fresh_bootstrap()
                    .as_str()
                    .into(),
            );
            self.persist_to_vault_result()?;
            Ok(certificate)
        })();
        let certificate = match credential_result {
            Ok(certificate) => certificate,
            Err(err) => {
                self.rollback_bootstrap(&UserId::from_parts(None, username));
                return Err(err);
            }
        };

        Ok(BootstrapResult {
            user,
            api_key: key,
            certificate,
        })
    }

    fn bootstrap_controlled(
        &self,
        username: &str,
        password: &str,
        control: &UserLifecycleControl<'_>,
        certificate_delivery: Option<&mut dyn FnMut(&str) -> Result<(), AuthError>>,
    ) -> Result<BootstrapResult, AuthError> {
        let id = UserId::from_parts(None, username);
        self.run_user_lifecycle_controlled(
            control,
            EventKind::UserCreate,
            "user.create",
            &id,
            user_control_fields(&id, Some(Role::Admin), Some(true), true),
            || self.bootstrap_unaudited_with_delivery(username, password, certificate_delivery),
            || self.rollback_bootstrap(&id),
        )
    }

    /// Auto-bootstrap from environment variables if no users exist.
    ///
    /// Checks `REDDB_USERNAME` and `REDDB_PASSWORD`. If both are set and
    /// the user store is empty, creates the first admin user automatically.
    /// This mirrors the Docker pattern (`MYSQL_ROOT_PASSWORD`, etc.).
    ///
    /// Returns `Some(BootstrapResult)` if bootstrapped, `None` if skipped.
    pub fn bootstrap_from_env(&self) -> Option<BootstrapResult> {
        if !self.needs_bootstrap() {
            return None;
        }

        let username = crate::utils::env_with_file_fallback("REDDB_USERNAME")?;
        let password = crate::utils::env_with_file_fallback("REDDB_PASSWORD")?;

        if username.is_empty() || password.is_empty() {
            return None;
        }
        let mut certificate_output = if self.bootstrap_requires_certificate_delivery() {
            let Some(path) = crate::utils::env_with_file_fallback("REDDB_BOOTSTRAP_CERT_OUT")
            else {
                tracing::error!(
                    target: "reddb::security",
                    "env bootstrap requires REDDB_BOOTSTRAP_CERT_OUT when the vault is enabled; refusing to emit the certificate to logs"
                );
                return None;
            };
            let mut options = std::fs::OpenOptions::new();
            options.write(true).create_new(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                options.mode(0o600);
            }
            let file = match options.open(&path) {
                Ok(file) => file,
                Err(error) => {
                    tracing::error!(
                        target: "reddb::security",
                        path = %path,
                        error = %error,
                        "env bootstrap certificate output is not writable"
                    );
                    return None;
                }
            };
            Some((path, file))
        } else {
            None
        };

        let mut certificate_staged = false;
        let bootstrap_result = match certificate_output.as_mut() {
            Some((path, file)) => {
                self.bootstrap_with_certificate_delivery(&username, &password, |certificate| {
                    use std::io::Write;
                    writeln!(file, "{certificate}").map_err(|error| {
                        AuthError::Internal(format!(
                            "write bootstrap certificate {}: {error}",
                            path
                        ))
                    })?;
                    file.sync_all().map_err(|error| {
                        AuthError::Internal(format!("sync bootstrap certificate {}: {error}", path))
                    })?;
                    certificate_staged = true;
                    Ok(())
                })
            }
            None => self.bootstrap(&username, &password),
        };

        match bootstrap_result {
            Ok(result) => {
                // F-04: `username` is REDDB_USERNAME — operator-supplied
                // (env), but still routed through the LogField escaper
                // because env strings cross trust boundaries in some
                // deployment models (k8s downward API, Vault sidecar,
                // external secret operator). See ADR 0010.
                tracing::info!(
                    username = %reddb_wire::audit_safe_log_field(&username),
                    "bootstrapped admin user from REDDB_USERNAME/REDDB_PASSWORD"
                );
                if !certificate_staged {
                    if let (Some(cert), Some((path, file))) =
                        (result.certificate.as_deref(), certificate_output.as_mut())
                    {
                        use std::io::Write;
                        if let Err(error) = writeln!(file, "{cert}").and_then(|()| file.sync_all())
                        {
                            tracing::error!(
                                target: "reddb::security",
                                path = %path,
                                error = %error,
                                "could not write the vault certificate"
                            );
                            return None;
                        }
                    }
                }
                if let Some((path, _)) = certificate_output {
                    tracing::warn!(
                        target: "reddb::security",
                        path = %path,
                        "vault certificate written — save it: the ONLY way to unseal after a restart"
                    );
                }
                Some(result)
            }
            Err(e) => {
                let output_path = certificate_output.as_ref().map(|(path, _)| path.clone());
                drop(certificate_output);
                if let Some(path) = output_path {
                    let _ = std::fs::remove_file(path);
                }
                tracing::error!(err = %e, "env bootstrap failed");
                None
            }
        }
    }

    // -----------------------------------------------------------------
    // Vault persistence
    // -----------------------------------------------------------------

    /// Persist the current auth state to the vault pages (if configured).
    pub(crate) fn persist_to_vault_result(&self) -> Result<(), AuthError> {
        let vault_guard = rw_read(&self.vault);
        if let (Some(ref vault), Some(ref pager)) = (&*vault_guard, &self.pager) {
            vault.save(pager, &self.snapshot())?;
            if let Some(hook) = rw_read(&self.vault_persist_hook).clone() {
                hook();
            }
        }
        Ok(())
    }

    /// Install the callback run after every successful vault save.
    pub fn set_vault_persist_hook(&self, hook: Arc<dyn Fn() + Send + Sync>) {
        *rw_write(&self.vault_persist_hook) = Some(hook);
    }

    /// Persist the current auth state to the vault pages (if configured).
    ///
    /// Legacy auth mutations still treat in-memory state as authoritative.
    /// New secret-management paths use the `try_` methods below so callers
    /// get a hard error if the vault write fails.
    fn persist_to_vault(&self) {
        if let Err(e) = self.persist_to_vault_result() {
            tracing::error!(err = %e, "vault persist failed");
            // Issue #205 — vault persist is the secret-rotation
            // serialization point: when this fails, freshly rotated
            // credentials live only in memory and a process restart
            // loses them. Operator-grade event so the operator can
            // intervene before the next restart.
            crate::telemetry::operator_event::OperatorEvent::SecretRotationFailed {
                secret_ref: "auth_vault".to_string(),
                error: e.to_string(),
            }
            .emit_global();
        }
    }

    /// True when this store has an encrypted vault and pager wired in.
    pub fn is_vault_backed(&self) -> bool {
        self.pager.is_some()
            && self
                .vault
                .read()
                .map(|guard| guard.is_some())
                .unwrap_or(false)
    }

    /// Whether first-admin bootstrap must mint and deliver a new certificate
    /// before the vault can be activated. Passphrase-backed and already
    /// credentialed vaults preserve their existing seal and need no output.
    pub fn bootstrap_requires_certificate_delivery(&self) -> bool {
        self.pager.is_some()
            && self
                .vault
                .read()
                .map(|vault| vault.is_none())
                .unwrap_or(true)
    }

    // -----------------------------------------------------------------
    // Vault KV — encrypted key-value store for arbitrary secrets
    // -----------------------------------------------------------------

    fn require_vault_backed(&self, op: &str) -> Result<(), AuthError> {
        if !self.is_vault_backed() {
            return Err(AuthError::Forbidden(format!(
                "{op} requires an enabled, unsealed vault"
            )));
        }
        Ok(())
    }

    /// Read a value from the vault KV store. Returns `None` if not set.
    pub fn vault_kv_get(&self, key: &str) -> Option<String> {
        kv_get(&self.vault_kv, key)
    }

    /// Snapshot vault KV values for statement-local secret resolution.
    pub fn vault_kv_snapshot(&self) -> HashMap<String, String> {
        kv_snapshot(&self.vault_kv)
    }

    /// Export vault KV as an encrypted logical blob for JSONL dump/restore.
    /// Returns `None` when the vault has no KV entries.
    pub fn vault_kv_export_encrypted(&self) -> Result<Option<String>, AuthError> {
        self.require_vault_backed("vault KV export")?;
        let kv = self.vault_kv_snapshot();
        if kv.is_empty() {
            return Ok(None);
        }

        let vault_guard = self.vault.read().map_err(lock_err)?;
        let vault = vault_guard.as_ref().ok_or_else(|| {
            AuthError::Forbidden("vault KV export requires an enabled, unsealed vault".to_string())
        })?;
        let state = VaultState {
            users: Vec::new(),
            api_keys: Vec::new(),
            bootstrapped: false,
            master_secret: None,
            kv,
        };
        Ok(Some(vault.seal_logical_export(&state)?))
    }

    /// Merge imported vault KV entries and fail if the encrypted vault
    /// write cannot be made durable.
    pub fn vault_kv_try_import(
        &self,
        entries: HashMap<String, String>,
    ) -> Result<usize, AuthError> {
        self.require_vault_backed("vault KV import")?;
        if entries.is_empty() {
            return Ok(0);
        }

        let mut previous = HashMap::new();
        {
            let mut kv = self.vault_kv.write().map_err(lock_err)?;
            for (key, value) in &entries {
                previous.insert(key.clone(), kv.insert(key.clone(), value.clone()));
            }
        }

        if let Err(err) = self.persist_to_vault_result() {
            if let Ok(mut kv) = self.vault_kv.write() {
                for (key, old) in previous {
                    restore_kv_entry(&mut kv, key, old);
                }
            }
            return Err(err);
        }

        Ok(entries.len())
    }

    /// Import false placeholders for secrets whose encrypted payload
    /// could not be decrypted during logical restore.
    pub fn vault_kv_try_import_placeholders(&self, keys: &[String]) -> Result<usize, AuthError> {
        let entries = keys
            .iter()
            .map(|key| (key.clone(), "false".to_string()))
            .collect();
        self.vault_kv_try_import(entries)
    }

    /// Write a value to the vault KV store, persisting to disk.
    pub fn vault_kv_set(&self, key: String, value: String) {
        if let Ok(mut kv) = self.vault_kv.write() {
            kv.insert(key, value);
        }
        self.persist_to_vault();
    }

    /// Write a value to the vault KV store and fail if the vault write
    /// cannot be made durable.
    pub fn vault_kv_try_set(&self, key: String, value: String) -> Result<(), AuthError> {
        self.require_vault_backed("SET SECRET")?;

        let previous = self
            .vault_kv
            .write()
            .map_err(lock_err)?
            .insert(key.clone(), value);

        if let Err(err) = self.persist_to_vault_result() {
            if let Ok(mut kv) = self.vault_kv.write() {
                restore_kv_entry(&mut kv, key, previous);
            }
            return Err(err);
        }

        Ok(())
    }

    /// Delete a value from the vault KV store. Returns true if it existed.
    pub fn vault_kv_delete(&self, key: &str) -> bool {
        let existed = self
            .vault_kv
            .write()
            .map(|mut kv| kv.remove(key).is_some())
            .unwrap_or(false);
        if existed {
            self.persist_to_vault();
        }
        existed
    }

    /// Delete a value from the vault KV store and fail if the vault write
    /// cannot be made durable.
    pub fn vault_kv_try_delete(&self, key: &str) -> Result<bool, AuthError> {
        self.require_vault_backed("DELETE SECRET")?;

        let Some(removed) = self.vault_kv.write().map_err(lock_err)?.remove(key) else {
            return Ok(false);
        };

        if let Err(err) = self.persist_to_vault_result() {
            if let Ok(mut kv) = self.vault_kv.write() {
                kv.insert(key.to_string(), removed);
            }
            return Err(err);
        }

        Ok(true)
    }

    /// List all keys in the vault KV store.
    pub fn vault_kv_keys(&self) -> Vec<String> {
        kv_keys(&self.vault_kv)
    }

    // -----------------------------------------------------------------
    // Plain KV — non-encrypted user key-value store (#1602)
    // -----------------------------------------------------------------

    /// Read a value from the plain KV store. Returns `None` if not set.
    pub fn plain_kv_get(&self, key: &str) -> Option<String> {
        kv_get(&self.plain_kv, key)
    }

    /// Snapshot plain KV values for statement-local resolution.
    pub fn plain_kv_snapshot(&self) -> HashMap<String, String> {
        kv_snapshot(&self.plain_kv)
    }

    /// Write a value to the plain KV store.
    pub fn plain_kv_set(&self, key: String, value: String) {
        if let Ok(mut kv) = self.plain_kv.write() {
            kv.insert(key, value);
        }
    }

    /// Delete a value from the plain KV store. Returns true if it existed.
    pub fn plain_kv_delete(&self, key: &str) -> bool {
        self.plain_kv
            .write()
            .map(|mut kv| kv.remove(key).is_some())
            .unwrap_or(false)
    }

    /// List all keys in the plain KV store.
    pub fn plain_kv_keys(&self) -> Vec<String> {
        kv_keys(&self.plain_kv)
    }

    /// Convenience: get the 32-byte secret key for Value::Secret encryption.
    /// Generated on first boot and stored at `red.secret.aes_key`.
    pub fn vault_secret_key(&self) -> Option<[u8; 32]> {
        let hex_str = self.vault_kv_get("red.secret.aes_key")?;
        let bytes = hex::decode(hex_str).ok()?;
        if bytes.len() == 32 {
            let mut key = [0u8; 32];
            key.copy_from_slice(&bytes);
            Some(key)
        } else {
            None
        }
    }

    /// Generate and store the AES-256 secret key on first boot if not present.
    pub fn ensure_vault_secret_key(&self) {
        if let Err(err) = self.ensure_vault_secret_key_result() {
            tracing::error!(error = %err, "vault secret key initialization failed");
        }
    }

    pub(crate) fn ensure_vault_secret_key_result(&self) -> Result<(), AuthError> {
        let _guard = self.secret_key_init.lock().map_err(lock_err)?;
        if self.vault_secret_key().is_some() {
            return Ok(());
        }
        if self.vault_kv_get("red.secret.aes_key").is_some() {
            return Err(AuthError::Internal(
                "stored vault secret key is invalid".into(),
            ));
        }
        let value = hex::encode(random_bytes(32));
        if self.is_vault_backed() {
            self.vault_kv_try_set("red.secret.aes_key".into(), value)
        } else {
            self.vault_kv
                .write()
                .map_err(lock_err)?
                .insert("red.secret.aes_key".into(), value);
            Ok(())
        }
    }

    /// Take a snapshot of the current auth state for vault serialization.
    fn snapshot(&self) -> VaultState {
        let users_guard = self.users.read().unwrap_or_else(|e| e.into_inner());
        let users: Vec<User> = users_guard.values().cloned().collect();

        // Collect (owner UserId, api_key) pairs from all users so a
        // tenant-scoped owner can be reattached on restore.
        let mut api_keys = Vec::new();
        for user in &users {
            let owner = UserId::from_parts(user.tenant_id.as_deref(), &user.username);
            for key in &user.api_keys {
                api_keys.push((owner.clone(), key.clone()));
            }
        }

        // Include the master secret if a keypair is loaded.
        let master_secret = self
            .keypair
            .read()
            .ok()
            .and_then(|guard| guard.as_ref().map(|kp| kp.master_secret.clone()));

        let kv = self.vault_kv.read().map(|m| m.clone()).unwrap_or_default();

        VaultState {
            users,
            api_keys,
            bootstrapped: self.bootstrapped.load(Ordering::Acquire),
            master_secret,
            kv,
        }
    }

    /// Restore the in-memory auth state from a vault snapshot.
    fn restore_from_vault(&mut self, state: VaultState) {
        // Restore bootstrap seal.
        if state.bootstrapped {
            self.bootstrapped.store(true, Ordering::Release);
        }

        // Restore keypair from master secret (if present).
        if let Some(secret) = state.master_secret {
            let kp = KeyPair::from_master_secret(secret);
            if let Ok(mut guard) = self.keypair.write() {
                *guard = Some(kp);
            }
        }

        // Restore KV store.
        if let Ok(mut kv) = self.vault_kv.write() {
            *kv = state.kv;
        }

        // Restore users.
        let mut users = self.users.write().unwrap_or_else(|e| e.into_inner());
        let mut idx = self
            .api_key_index
            .write()
            .unwrap_or_else(|e| e.into_inner());

        for mut user in state.users {
            let id = UserId::from_parts(user.tenant_id.as_deref(), &user.username);
            // A vault written before keys were hashed at rest holds the
            // secret itself. Hash it on the way in; the next persist
            // rewrites the line and the secret is gone from disk.
            for key in &mut user.api_keys {
                if !key.key.starts_with("rkh_") {
                    key.key = api_key_credential_id(&key.key);
                }
            }
            // Register API keys in the index.
            for key in &user.api_keys {
                idx.insert(key.key.clone(), (id.clone(), key.role));
            }
            users.insert(id, user);
        }
        drop(idx);
        drop(users);

        self.rehydrate_acl();
        self.rehydrate_iam();
    }

    // -----------------------------------------------------------------
    // User management
    // -----------------------------------------------------------------

    /// Create a new platform-scoped user (`tenant_id = None`).
    ///
    /// For tenant-scoped creation, use [`Self::create_user_in_tenant`].
    pub fn create_user(
        &self,
        username: &str,
        password: &str,
        role: Role,
    ) -> Result<User, AuthError> {
        self.create_user_in_tenant(None, username, password, role)
    }

    pub fn create_user_with_control_events(
        &self,
        username: &str,
        password: &str,
        role: Role,
        ctx: &ControlEventCtx<'_>,
        ledger: &dyn ControlEventLedger,
        config: ControlEventConfig,
    ) -> Result<User, AuthError> {
        self.create_user_in_tenant_with_control_events(
            None, username, password, role, ctx, ledger, config,
        )
    }

    /// Create a user under the given tenant scope. `tenant_id == None`
    /// produces a platform-wide user. `(tenant, username)` is the
    /// uniqueness key — the same `username` may exist independently
    /// under multiple tenants.
    pub fn create_user_in_tenant(
        &self,
        tenant_id: Option<&str>,
        username: &str,
        password: &str,
        role: Role,
    ) -> Result<User, AuthError> {
        self.run_with_default_control(
            false,
            |c| self.create_user_in_tenant_controlled(tenant_id, username, password, role, c),
            || self.create_user_in_tenant_unaudited(tenant_id, username, password, role),
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn create_user_in_tenant_with_control_events(
        &self,
        tenant_id: Option<&str>,
        username: &str,
        password: &str,
        role: Role,
        ctx: &ControlEventCtx<'_>,
        ledger: &dyn ControlEventLedger,
        config: ControlEventConfig,
    ) -> Result<User, AuthError> {
        let control = UserLifecycleControl {
            ctx,
            ledger,
            config,
        };
        self.create_user_in_tenant_controlled(tenant_id, username, password, role, &control)
    }

    pub fn create_admin_user(
        &self,
        username: &str,
        password: &str,
        role: Role,
        tenant_id: Option<&str>,
    ) -> Result<User, AuthError> {
        self.create_user_in_tenant(tenant_id, username, password, role)
    }

    fn create_user_in_tenant_unaudited(
        &self,
        tenant_id: Option<&str>,
        username: &str,
        password: &str,
        role: Role,
    ) -> Result<User, AuthError> {
        // Password login refuses longer names before the rate limiter, so
        // such an account could never log in.
        if username.len() > MAX_LOGIN_USERNAME_BYTES {
            return Err(AuthError::Forbidden(format!(
                "username must be at most {MAX_LOGIN_USERNAME_BYTES} bytes"
            )));
        }
        if tenant_id.is_some_and(|tenant| tenant.len() > MAX_LOGIN_TENANT_BYTES) {
            return Err(AuthError::Forbidden(format!(
                "tenant id must be at most {MAX_LOGIN_TENANT_BYTES} bytes"
            )));
        }
        let id = UserId::from_parts(tenant_id, username);
        let mut users = self.users.write().map_err(lock_err)?;
        if users.contains_key(&id) {
            return Err(AuthError::UserExists(id.to_string()));
        }

        let now = now_ms();
        let user = User {
            username: username.to_string(),
            tenant_id: tenant_id.map(|s| s.to_string()),
            password_hash: hash_password(password),
            scram_verifier: Some(make_scram_verifier(password)),
            role,
            api_keys: Vec::new(),
            created_at: now,
            updated_at: now,
            enabled: true,
        };
        users.insert(id, user.clone());
        drop(users); // release lock before vault I/O
        self.persist_to_vault();
        Ok(user)
    }

    fn create_user_in_tenant_controlled(
        &self,
        tenant_id: Option<&str>,
        username: &str,
        password: &str,
        role: Role,
        control: &UserLifecycleControl<'_>,
    ) -> Result<User, AuthError> {
        let id = UserId::from_parts(tenant_id, username);
        self.run_user_lifecycle_controlled(
            control,
            EventKind::UserCreate,
            "user.create",
            &id,
            user_control_fields(&id, Some(role), Some(true), true),
            || self.create_user_in_tenant_unaudited(tenant_id, username, password, role),
            || self.rollback_create_user(&id),
        )
    }

    /// Look up a user's SCRAM verifier by full `UserId`.
    ///
    /// The wire handshake passes the tenant resolved from the session
    /// (or `None` for the bootstrap admin) so cross-tenant collisions
    /// never authenticate the wrong identity.
    pub fn lookup_scram_verifier(&self, id: &UserId) -> Option<crate::auth::scram::ScramVerifier> {
        // Synthetic platform-owner principal must never authenticate.
        if crate::auth::self_lock_guard::is_synthetic_principal(&id.username) {
            return None;
        }
        let users = self.users.read().ok()?;
        // A disabled account keeps its verifier (re-enable restores it)
        // but must not authenticate; returning `None` here makes the
        // handshake use the dummy verifier, so timing stays uniform.
        users
            .get(id)
            .filter(|u| u.enabled)
            .and_then(|u| u.scram_verifier.clone())
    }

    /// Backwards-compatible shim for the v2 wire bootstrap path: looks
    /// up a user by username assuming the platform (`tenant=None`)
    /// scope. Use this only where the handshake hasn't yet learned the
    /// caller's tenant.
    pub fn lookup_scram_verifier_global(
        &self,
        username: &str,
    ) -> Option<crate::auth::scram::ScramVerifier> {
        self.lookup_scram_verifier(&UserId::platform(username))
    }

    /// Return all users (password hashes redacted).
    ///
    /// The synthetic [`crate::auth::self_lock_guard::PLATFORM_OWNER_USERNAME`]
    /// principal is filtered out — it is a policy-graph anchor, not an
    /// operator-visible account.
    pub fn list_users(&self) -> Vec<User> {
        self.list_users_scoped(None)
    }

    /// Return users restricted to a tenant scope.
    ///
    /// `tenant_filter`:
    ///   - `None` listing in `Some(None)` — only platform users
    ///   - `Some(Some("acme"))` — only users in tenant `acme`
    ///   - `None` argument — all users (admin-only callers)
    pub fn list_users_scoped(&self, tenant_filter: Option<Option<&str>>) -> Vec<User> {
        let users = match self.users.read() {
            Ok(g) => g,
            Err(_) => return Vec::new(),
        };
        users
            .values()
            .filter(|u| match tenant_filter {
                None => true,
                Some(t) => u.tenant_id.as_deref() == t,
            })
            .filter(|u| !crate::auth::self_lock_guard::is_synthetic_principal(&u.username))
            .map(|u| User {
                password_hash: String::new(), // redacted
                ..u.clone()
            })
            .collect()
    }

    /// Resource shape used by IAM policies that govern user lifecycle
    /// mutations. Platform users are addressed as `user:<username>`;
    /// tenant users are addressed as `user:tenant/<tenant>/<username>`
    /// by the existing policy resource qualifier.
    pub fn user_lifecycle_resource(uid: &UserId) -> ResourceRef {
        let resource = ResourceRef::new("user", uid.username.clone());
        match &uid.tenant {
            Some(tenant) => resource.with_tenant(tenant.clone()),
            None => resource,
        }
    }

    pub fn eval_context_for_principal(
        &self,
        principal: &UserId,
        role: Role,
        current_tenant: Option<String>,
    ) -> EvalContext {
        EvalContext {
            principal_tenant: principal.tenant.clone(),
            current_tenant,
            peer_ip: None,
            mfa_present: false,
            now_ms: now_ms(),
            principal_is_admin_role: role == Role::Admin,
            principal_is_platform_scoped: principal.tenant.is_none(),
        }
    }

    /// Policy gate for user lifecycle mutations.
    ///
    /// This is intentionally separate from the store mutation methods:
    /// bootstrap and manifest loading can still seed users directly,
    /// while public surfaces must authorize `user:*` before calling the
    /// mutator. Explicit Deny wins even in `LegacyRbac` mode.
    pub fn check_user_lifecycle_authz(
        &self,
        actor: &UserId,
        actor_role: Role,
        action: &str,
        target: &UserId,
    ) -> bool {
        let resource = Self::user_lifecycle_resource(target);
        let ctx = self.eval_context_for_principal(actor, actor_role, target.tenant.clone());
        if actor.tenant.is_some() && actor.tenant != target.tenant {
            return false;
        }
        if self.has_explicit_user_lifecycle_deny(actor, actor_role, action, target) {
            return false;
        }
        actor_role.can_admin()
            || self.check_policy_authz_with_role(actor, action, &resource, &ctx, actor_role)
    }

    /// Returns `true` only when an IAM policy explicitly denies the
    /// action on the target. `DefaultDeny` (no matching policy) is
    /// treated as permitted, so this is safe to call after the caller
    /// has already verified the actor's role — it only blocks protected
    /// principals (e.g. the cloud-preset `red_admin` guardrail).
    pub fn has_explicit_user_lifecycle_deny(
        &self,
        actor: &UserId,
        actor_role: Role,
        action: &str,
        target: &UserId,
    ) -> bool {
        let resource = Self::user_lifecycle_resource(target);
        let ctx = self.eval_context_for_principal(actor, actor_role, target.tenant.clone());
        let pols = self.effective_policies(actor);
        let refs: Vec<&Policy> = pols.iter().map(|p| p.as_ref()).collect();
        matches!(
            iam_policies::evaluate(&refs, action, &resource, &ctx),
            iam_policies::Decision::Deny { .. }
        )
    }

    pub fn get_user(&self, tenant_id: Option<&str>, username: &str) -> Option<User> {
        let id = UserId::from_parts(tenant_id, username);
        self.get_user_cloned(&id).map(|u| User {
            password_hash: String::new(),
            ..u
        })
    }

    /// Delete a platform-scoped user (`tenant_id = None`) and revoke
    /// all of their API keys + sessions.
    ///
    /// For tenant-scoped deletes, use [`Self::delete_user_in_tenant`].
    pub fn delete_user(&self, username: &str) -> Result<(), AuthError> {
        self.delete_user_in_tenant(None, username)
    }

    pub fn delete_user_with_control_events(
        &self,
        username: &str,
        ctx: &ControlEventCtx<'_>,
        ledger: &dyn ControlEventLedger,
        config: ControlEventConfig,
    ) -> Result<(), AuthError> {
        self.delete_user_in_tenant_with_control_events(None, username, ctx, ledger, config)
    }

    /// Delete a user identified by `(tenant_id, username)` and revoke
    /// all of their API keys + sessions.
    pub fn delete_user_in_tenant(
        &self,
        tenant_id: Option<&str>,
        username: &str,
    ) -> Result<(), AuthError> {
        self.run_with_default_control(
            false,
            |c| self.delete_user_in_tenant_controlled(tenant_id, username, c),
            || self.delete_user_in_tenant_unaudited(tenant_id, username),
        )
    }

    pub fn delete_user_in_tenant_with_control_events(
        &self,
        tenant_id: Option<&str>,
        username: &str,
        ctx: &ControlEventCtx<'_>,
        ledger: &dyn ControlEventLedger,
        config: ControlEventConfig,
    ) -> Result<(), AuthError> {
        let control = UserLifecycleControl {
            ctx,
            ledger,
            config,
        };
        self.delete_user_in_tenant_controlled(tenant_id, username, &control)
    }

    fn delete_user_in_tenant_unaudited(
        &self,
        tenant_id: Option<&str>,
        username: &str,
    ) -> Result<(), AuthError> {
        let id = UserId::from_parts(tenant_id, username);
        let mut users = self.users.write().map_err(lock_err)?;
        self.revoke_durable_grants(&id)?;
        let user = users
            .remove(&id)
            .ok_or_else(|| AuthError::UserNotFound(id.to_string()))?;
        self.remove_api_key_index_entries(&user);
        self.purge_sessions_for(&id);
        drop(users);
        self.persist_to_vault();
        Ok(())
    }

    fn delete_user_in_tenant_controlled(
        &self,
        tenant_id: Option<&str>,
        username: &str,
        control: &UserLifecycleControl<'_>,
    ) -> Result<(), AuthError> {
        let id = UserId::from_parts(tenant_id, username);
        let rollback = self.user_delete_rollback_snapshot(&id, tenant_id, username);
        let fields = user_control_fields(&id, rollback.as_ref().map(|r| r.0.role), None, false);
        self.run_user_lifecycle_controlled(
            control,
            EventKind::UserDelete,
            "user.delete",
            &id,
            fields,
            || self.delete_user_in_tenant_unaudited(tenant_id, username),
            || {
                if let Some((user, sessions)) = rollback {
                    self.restore_deleted_user(&id, user, sessions);
                }
            },
        )
    }

    /// Change password (requires the old password). Defaults to
    /// platform tenant; use [`Self::change_password_in_tenant`] for
    /// scoped users.
    pub fn change_password(
        &self,
        username: &str,
        old_password: &str,
        new_password: &str,
    ) -> Result<(), AuthError> {
        self.change_password_in_tenant(None, username, old_password, new_password)
    }

    pub fn change_password_with_control_events(
        &self,
        username: &str,
        old_password: &str,
        new_password: &str,
        ctx: &ControlEventCtx<'_>,
        ledger: &dyn ControlEventLedger,
        config: ControlEventConfig,
    ) -> Result<(), AuthError> {
        self.change_password_in_tenant_with_control_events(
            None,
            username,
            old_password,
            new_password,
            ctx,
            ledger,
            config,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn change_password_in_tenant(
        &self,
        tenant_id: Option<&str>,
        username: &str,
        old_password: &str,
        new_password: &str,
    ) -> Result<(), AuthError> {
        self.run_with_default_control(
            false,
            |c| {
                self.change_password_in_tenant_controlled(
                    tenant_id,
                    username,
                    old_password,
                    new_password,
                    c,
                )
            },
            || {
                self.change_password_in_tenant_unaudited(
                    tenant_id,
                    username,
                    old_password,
                    new_password,
                )
            },
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn change_password_in_tenant_with_control_events(
        &self,
        tenant_id: Option<&str>,
        username: &str,
        old_password: &str,
        new_password: &str,
        ctx: &ControlEventCtx<'_>,
        ledger: &dyn ControlEventLedger,
        config: ControlEventConfig,
    ) -> Result<(), AuthError> {
        let control = UserLifecycleControl {
            ctx,
            ledger,
            config,
        };
        self.change_password_in_tenant_controlled(
            tenant_id,
            username,
            old_password,
            new_password,
            &control,
        )
    }

    fn change_password_in_tenant_unaudited(
        &self,
        tenant_id: Option<&str>,
        username: &str,
        old_password: &str,
        new_password: &str,
    ) -> Result<(), AuthError> {
        let id = UserId::from_parts(tenant_id, username);
        let mut users = self.users.write().map_err(lock_err)?;
        let user = users
            .get_mut(&id)
            .ok_or_else(|| AuthError::UserNotFound(id.to_string()))?;

        if !verify_password(old_password, &user.password_hash) {
            return Err(AuthError::InvalidCredentials);
        }

        self.revoke_durable_grants(&id)?;
        user.password_hash = hash_password(new_password);
        user.scram_verifier = Some(make_scram_verifier(new_password));
        user.updated_at = now_ms();
        drop(users); // release lock before vault I/O
        self.persist_to_vault();
        Ok(())
    }

    /// Administrative password reset (`ALTER USER … PASSWORD '…'`): no
    /// old-password check. Rehashes, regenerates the SCRAM verifier and
    /// revokes every live session of the account so a rotated credential
    /// cannot keep an existing session alive. Callers gate authorization.
    pub fn set_password_by_admin(&self, id: &UserId, new_password: &str) -> Result<(), AuthError> {
        if new_password.is_empty() {
            return Err(AuthError::Forbidden("password cannot be empty".to_string()));
        }
        {
            let mut users = self.users.write().map_err(lock_err)?;
            let user = users
                .get_mut(id)
                .ok_or_else(|| AuthError::UserNotFound(id.to_string()))?;
            self.revoke_durable_grants(id)?;
            user.password_hash = hash_password(new_password);
            user.scram_verifier = Some(make_scram_verifier(new_password));
            user.updated_at = now_ms();
        }
        self.purge_sessions_for(id);
        self.persist_to_vault();
        Ok(())
    }

    fn change_password_in_tenant_controlled(
        &self,
        tenant_id: Option<&str>,
        username: &str,
        old_password: &str,
        new_password: &str,
        control: &UserLifecycleControl<'_>,
    ) -> Result<(), AuthError> {
        let id = UserId::from_parts(tenant_id, username);
        let previous = self.get_user_cloned(&id);
        let fields = user_control_fields(
            &id,
            previous.as_ref().map(|u| u.role),
            previous.as_ref().map(|u| u.enabled),
            true,
        );
        self.run_user_lifecycle_controlled(
            control,
            EventKind::UserUpdate,
            "user.update",
            &id,
            fields,
            || {
                self.change_password_in_tenant_unaudited(
                    tenant_id,
                    username,
                    old_password,
                    new_password,
                )
            },
            || self.restore_user_snapshot(&id, previous),
        )
    }

    /// Change a user's role (admin-only operation). Defaults to platform
    /// tenant; use [`Self::change_role_in_tenant`] for scoped users.
    pub fn change_role(&self, username: &str, new_role: Role) -> Result<(), AuthError> {
        self.change_role_in_tenant(None, username, new_role)
    }

    pub fn change_role_in_tenant(
        &self,
        tenant_id: Option<&str>,
        username: &str,
        new_role: Role,
    ) -> Result<(), AuthError> {
        self.run_with_default_control(
            false,
            |c| self.change_role_in_tenant_controlled(tenant_id, username, new_role, c),
            || self.change_role_in_tenant_unaudited(tenant_id, username, new_role),
        )
    }

    pub fn change_role_in_tenant_with_control_events(
        &self,
        tenant_id: Option<&str>,
        username: &str,
        new_role: Role,
        ctx: &ControlEventCtx<'_>,
        ledger: &dyn ControlEventLedger,
        config: ControlEventConfig,
    ) -> Result<(), AuthError> {
        let control = UserLifecycleControl {
            ctx,
            ledger,
            config,
        };
        self.change_role_in_tenant_controlled(tenant_id, username, new_role, &control)
    }

    fn change_role_in_tenant_unaudited(
        &self,
        tenant_id: Option<&str>,
        username: &str,
        new_role: Role,
    ) -> Result<(), AuthError> {
        let id = UserId::from_parts(tenant_id, username);
        let mut users = self.users.write().map_err(lock_err)?;
        let user = users
            .get_mut(&id)
            .ok_or_else(|| AuthError::UserNotFound(id.to_string()))?;

        let prior_role = user.role;
        if prior_role != new_role {
            self.revoke_durable_grants(&id)?;
        }
        user.role = new_role;
        user.updated_at = now_ms();

        // Issue #205 — promotion to Admin is an operator-grade event:
        // the new role grants destructive capabilities (DROP, ALTER,
        // GRANT) that an operator must observe out-of-band even when
        // the auth path itself is healthy.
        if new_role == Role::Admin && prior_role != Role::Admin {
            crate::telemetry::operator_event::OperatorEvent::AdminCapabilityGranted {
                granted_to: id.to_string(),
                capability: "Role::Admin".to_string(),
                granted_by: "auth_store::change_role".to_string(),
            }
            .emit_global();
        }

        // Downgrade any API keys that now exceed the user's role.
        for key in &mut user.api_keys {
            if key.role > new_role {
                key.role = new_role;
            }
        }

        // Update the api_key_index as well.
        if let Ok(mut idx) = self.api_key_index.write() {
            for key in &user.api_keys {
                if let Some(entry) = idx.get_mut(&key.key) {
                    entry.1 = key.role;
                }
            }
        }

        // Sessions snapshot the role at login. A change in either direction
        // must not keep riding on a token minted under the old one — a
        // demotion would otherwise stay ineffective for the session TTL.
        if prior_role != new_role {
            self.purge_sessions_for(&id);
        }
        drop(users);

        self.persist_to_vault();
        Ok(())
    }

    fn change_role_in_tenant_controlled(
        &self,
        tenant_id: Option<&str>,
        username: &str,
        new_role: Role,
        control: &UserLifecycleControl<'_>,
    ) -> Result<(), AuthError> {
        let id = UserId::from_parts(tenant_id, username);
        let previous = self.get_user_cloned(&id);
        let fields = user_control_fields(
            &id,
            Some(new_role),
            previous.as_ref().map(|u| u.enabled),
            false,
        );
        self.run_user_lifecycle_controlled(
            control,
            EventKind::UserUpdate,
            "user.update",
            &id,
            fields,
            || self.change_role_in_tenant_unaudited(tenant_id, username, new_role),
            || self.restore_user_snapshot(&id, previous),
        )
    }

    // -----------------------------------------------------------------
    // Authentication (login)
    // -----------------------------------------------------------------

    /// Verify credentials for a platform-tenant user (`tenant_id = None`)
    /// and create a session. For tenant-scoped login use
    /// [`Self::authenticate_in_tenant`].
    ///
    /// When a keypair is available (certificate-based seal), session tokens
    /// are signed with the master secret so the server can verify they were
    /// genuinely issued by this vault instance.
    pub fn authenticate(&self, username: &str, password: &str) -> Result<Session, AuthError> {
        self.authenticate_in_tenant(None, username, password)
    }

    /// Verify credentials for `(tenant_id, username, password)` and
    /// create a session. Tenant-aware: `alice@acme` and `alice@globex`
    /// authenticate independently.
    ///
    /// Every outcome is recorded in the control-event ledger when one is
    /// configured: login was the one credential decision with no chained
    /// trace, so a brute-force run or a login from a freshly re-enabled
    /// account was invisible to an audit of the store. Under a
    /// compliance-mode ledger a login that cannot be recorded is refused.
    pub fn authenticate_in_tenant(
        &self,
        tenant_id: Option<&str>,
        username: &str,
        password: &str,
    ) -> Result<Session, AuthError> {
        self.password_login(tenant_id, username, password, true)
    }

    fn password_login(
        &self,
        tenant_id: Option<&str>,
        username: &str,
        password: &str,
        issue_bearer: bool,
    ) -> Result<Session, AuthError> {
        let id = UserId::from_parts(tenant_id, username);
        match self.authenticate_in_tenant_unaudited(tenant_id, username, password, issue_bearer) {
            Ok(session) => {
                if let Err(err) = self.emit_auth_event(
                    EventKind::AuthLogin,
                    Outcome::Allowed,
                    &id,
                    Some(session.role),
                    None,
                ) {
                    if issue_bearer {
                        self.revoke_session(&session.token)?;
                    }
                    return Err(err);
                }
                Ok(session)
            }
            Err(err) => {
                let outcome = if matches!(err, AuthError::InvalidCredentials) {
                    Outcome::Denied
                } else {
                    Outcome::Error
                };
                // Already refusing; a ledger failure cannot make it worse.
                let _ = self.emit_auth_event(
                    EventKind::AuthLoginFailed,
                    outcome,
                    &id,
                    None,
                    Some(&err.to_string()),
                );
                Err(err)
            }
        }
    }

    /// Record one authentication decision. `Err` only when the ledger is
    /// configured to require persistence and refused the event.
    fn emit_auth_event(
        &self,
        kind: EventKind,
        outcome: Outcome,
        id: &UserId,
        role: Option<Role>,
        reason: Option<&str>,
    ) -> Result<(), AuthError> {
        let Some(configured) = self.configured_control_events() else {
            return Ok(());
        };
        let ctx = ControlEventCtx {
            actor: crate::runtime::control_events::ActorRef::User(id),
            scope: id.tenant.as_deref().map(Cow::Borrowed),
            request_id: None,
            trace_id: None,
        };
        let mut fields: HashMap<String, Sensitivity> = HashMap::new();
        fields.insert("principal".to_string(), Sensitivity::raw(id.to_string()));
        if let Some(role) = role {
            fields.insert("role".to_string(), Sensitivity::raw(role.as_str()));
        }
        let event = ControlEvent {
            kind,
            outcome,
            action: Cow::Borrowed(kind.as_str()),
            resource: Some(format!("principal:{id}")),
            reason: reason.map(str::to_string),
            matched_policy_id: None,
            fields,
        };
        match configured.ledger.emit(&ctx, event) {
            Ok(_) => Ok(()),
            Err(err) if configured.config.require_persistence() => Err(AuthError::Internal(
                format!("control-event ledger refused {}: {err}", kind.as_str()),
            )),
            Err(err) => {
                tracing::warn!(
                    target: "reddb::security",
                    kind = kind.as_str(),
                    error = %err,
                    "control-event ledger refused an auth event"
                );
                Ok(())
            }
        }
    }

    fn authenticate_in_tenant_unaudited(
        &self,
        tenant_id: Option<&str>,
        username: &str,
        password: &str,
        issue_bearer: bool,
    ) -> Result<Session, AuthError> {
        // Initialize once on the first login, regardless of whether the
        // principal exists. Subsequent missing/disabled-account attempts use
        // this verifier instead of returning before production-cost Argon2.
        let dummy_hash = dummy_password_hash();
        // The synthetic platform-owner principal exists only as a
        // policy-graph anchor (see `crate::auth::self_lock_guard`); it
        // must never authenticate via any transport.
        if crate::auth::self_lock_guard::is_synthetic_principal(username) {
            self.password_verifications.fetch_add(1, Ordering::Relaxed);
            let _ = verify_password(password, dummy_hash);
            return Err(AuthError::InvalidCredentials);
        }
        let id = UserId::from_parts(tenant_id, username);
        // Verify outside the user-map lock: Argon2 takes tens of ms, and a
        // queued writer (user/password/key change) would otherwise stall
        // every token validation behind each in-flight login.
        let (stored_hash, account_enabled) = match self.users.read().map_err(lock_err)?.get(&id) {
            Some(user) => (user.password_hash.clone(), user.enabled),
            None => (dummy_hash.to_string(), false),
        };
        self.password_verifications.fetch_add(1, Ordering::Relaxed);
        let password_matches = verify_password(password, &stored_hash);
        if !account_enabled || !password_matches {
            return Err(AuthError::InvalidCredentials);
        }

        // Re-read under the lock and issue only if the verified hash is
        // still current: a password change, disable or delete that landed
        // during the verification wins.
        let users = self.users.read().map_err(lock_err)?;
        let Some(user) = users
            .get(&id)
            .filter(|user| user.enabled && user.password_hash == stored_hash)
        else {
            return Err(AuthError::InvalidCredentials);
        };

        // Generate token: signed if keypair is available, random otherwise.
        let token = match self.keypair.read().ok().and_then(|g| {
            g.as_ref().map(|kp| {
                let token_id = random_hex(16);
                let sig = kp.sign(format!("session:{}", token_id).as_bytes());
                // Take first 16 bytes of signature for compact token.
                format!("rs_{}{}", token_id, hex::encode(&sig[..16]))
            })
        }) {
            Some(signed_token) => signed_token,
            None => generate_session_token(),
        };

        let registry = if issue_bearer {
            self.credential_registry.read().clone()
        } else {
            None
        };
        let token = if registry.is_some() {
            format!("{token}.{}", owner_key(&id))
        } else {
            token
        };
        let now = now_ms();
        let session = Session {
            token,
            username: username.to_string(),
            tenant_id: user.tenant_id.clone(),
            role: user.role,
            created_at: now,
            expires_at: now + (u128::from(self.session_ttl_secs()) * 1000),
        };

        // The durable grant is stamped with the account and role read under
        // the lock, then written after it is released: the registry write is
        // file I/O proportional to the principal's live grants. A password
        // reset, delete/re-create or role change that lands in between
        // changes the stamp or role, and token resolution re-checks both
        // (and `enabled`) against the live user record.
        let durable_grant = registry.map(|registry| {
            let revocations = self.durable_revocation_count(&id);
            let grant = SessionGrant {
                account: Some(account_stamp(user)),
                username: session.username.clone(),
                tenant: session.tenant_id.clone(),
                role: session.role.as_str().into(),
                expires_ms: session.expires_at,
            };
            (registry, grant, revocations)
        });
        if durable_grant.is_none() && issue_bearer {
            self.sessions
                .write()
                .map_err(lock_err)?
                .insert(session.token.clone(), session.clone());
        }
        drop(users);
        if let Some((registry, grant, revocations)) = durable_grant {
            let (owner, key) = session_keys(&session.token).expect("new durable session token");
            registry
                .update(owner, |grants| {
                    grants.retain(|_, grant| grant.expires_ms > now);
                    grants.insert(key.clone(), grant.clone());
                    true
                })
                .map_err(AuthError::Internal)?;
            // A disable, role change, password change or delete revoked the
            // principal's grants after the read above but before this write
            // landed. Its revocation must win: otherwise re-enabling the
            // account (same stamp, same role) would resurrect this grant.
            // A revocation after this point clears the grant itself.
            if self.durable_revocation_count(&id) != revocations {
                registry
                    .update(owner, |grants| grants.remove(&key).is_some())
                    .map_err(AuthError::Internal)?;
                return Err(AuthError::InvalidCredentials);
            }
        }

        // Transparently upgrade a hash produced by the retired in-tree KDF.
        // This is the only point where the verified plaintext is in hand.
        if password_hash_needs_upgrade(&stored_hash) {
            let upgraded = hash_password(password);
            let mut rehashed = false;
            if let Ok(mut users) = self.users.write() {
                if let Some(user) = users.get_mut(&id) {
                    // Skip if a concurrent password change already moved it.
                    if user.password_hash == stored_hash {
                        user.password_hash = upgraded;
                        rehashed = true;
                    }
                }
            }
            if rehashed {
                self.persist_to_vault();
            }
        }

        Ok(session)
    }

    // -----------------------------------------------------------------
    // Token validation
    // -----------------------------------------------------------------

    /// Validate a token (session or API key).
    ///
    /// Returns `(username, role)` if valid, `None` otherwise. Tenant
    /// scope is dropped here for compatibility with the bulk of the
    /// existing caller surface (routing, gRPC control, redwire). Use
    /// [`Self::validate_token_full`] when the caller needs the
    /// resolved `UserId` (e.g. to pin `CURRENT_TENANT()`).
    pub fn validate_token(&self, token: &str) -> Option<(String, Role)> {
        self.validate_token_full(token)
            .map(|(id, role)| (id.username, role))
    }

    /// Tenant-aware token validation. Returns the resolved `UserId`
    /// (which carries the tenant) and the granted `Role`.
    pub fn validate_token_full(&self, token: &str) -> Option<(UserId, Role)> {
        let resolved = self.resolve_token_unchecked(token)?;
        // Every credential is re-checked against the live user record so
        // `ALTER USER … DISABLE` / `VALID UNTIL` take effect immediately for
        // sessions and API keys, not only at password login.
        if !self.principal_is_active(&resolved.0) {
            return None;
        }
        Some(resolved)
    }

    /// Token → `(UserId, Role)` without consulting the owning user record.
    fn resolve_token_unchecked(&self, token: &str) -> Option<(UserId, Role)> {
        // Try session tokens first.
        if token.starts_with("rs_") {
            if let Some(registry) = self.credential_registry.read().as_ref() {
                let (owner, key) = session_keys(token)?;
                let grant = registry.get(owner, &key).ok()??;
                if grant.expires_ms <= now_ms() {
                    return None;
                }
                let id = UserId::from_parts(grant.tenant.as_deref(), &grant.username);
                let role = Role::from_str(&grant.role)?;
                let users = self.users.read().ok()?;
                let user = users.get(&id)?;
                return (user.role == role
                    && grant.account.as_deref() == Some(account_stamp(user).as_str()))
                .then_some((id, role));
            }
            if let Ok(sessions) = self.sessions.read() {
                if let Some(session) = sessions.get(token) {
                    let now = now_ms();
                    if now < session.expires_at {
                        return Some((
                            UserId::from_parts(session.tenant_id.as_deref(), &session.username),
                            session.role,
                        ));
                    }
                }
            }
            return None;
        }

        // Try API keys: the index is keyed by the credential id, so the
        // presented secret is hashed and never compared as text.
        if token.starts_with("rk_") {
            let id = api_key_credential_id(token);
            let (owner, role) = self
                .api_key_index
                .read()
                .ok()
                .and_then(|idx| idx.get(&id).cloned())?;
            if self.api_key_expired(&owner, &id) {
                return None;
            }
            return Some((owner, role));
        }

        None
    }

    /// Whether the key `id` owned by `owner` has passed its `expires_at`.
    /// A key the owner no longer lists counts as expired.
    fn api_key_expired(&self, owner: &UserId, id: &str) -> bool {
        let Ok(users) = self.users.read() else {
            return true;
        };
        users
            .get(owner)
            .and_then(|user| user.api_keys.iter().find(|key| key.key == id))
            .map(|key| key.expires_at.is_some_and(|deadline| now_ms() >= deadline))
            .unwrap_or(true)
    }

    pub(crate) fn credential_account_stamp(&self, id: &UserId) -> Option<String> {
        self.users.read().ok()?.get(id).map(account_stamp)
    }

    /// The current role of `id` when the account is active, else `None`.
    ///
    /// Callers holding a long-lived credential (the browser refresh cookie)
    /// use this to re-derive the principal's role at use time rather than
    /// trusting a role captured when the credential was minted.
    pub fn active_user_role(&self, id: &UserId) -> Option<Role> {
        if !self.principal_is_active(id) {
            return None;
        }
        self.users.read().ok()?.get(id).map(|user| user.role)
    }

    /// Whether `id` names an enabled account whose `VALID UNTIL` (if any)
    /// has not passed. Unknown accounts are inactive.
    fn principal_is_active(&self, id: &UserId) -> bool {
        let enabled = match self.users.read() {
            Ok(users) => users.get(id).map(|u| u.enabled).unwrap_or(false),
            Err(_) => false,
        };
        if !enabled {
            return false;
        }
        match self.user_attributes(id).valid_until {
            Some(deadline) => now_ms() < deadline,
            None => true,
        }
    }

    // -----------------------------------------------------------------
    // API Key management
    // -----------------------------------------------------------------

    /// Create a persistent API key for a platform-tenant user.
    ///
    /// For tenant-scoped users use [`Self::create_api_key_in_tenant`].
    pub fn create_api_key(
        &self,
        username: &str,
        name: &str,
        role: Role,
    ) -> Result<ApiKey, AuthError> {
        self.create_api_key_in_tenant(None, username, name, role)
    }

    pub fn create_api_key_with_control_events(
        &self,
        username: &str,
        name: &str,
        role: Role,
        ctx: &ControlEventCtx<'_>,
        ledger: &dyn ControlEventLedger,
        config: ControlEventConfig,
    ) -> Result<ApiKey, AuthError> {
        self.create_api_key_in_tenant_with_control_events(
            None, username, name, role, ctx, ledger, config,
        )
    }

    pub fn create_api_key_in_tenant(
        &self,
        tenant_id: Option<&str>,
        username: &str,
        name: &str,
        role: Role,
    ) -> Result<ApiKey, AuthError> {
        self.create_api_key_in_tenant_expiring(tenant_id, username, name, role, None)
    }

    /// Create an API key that stops validating at `expires_at` (ms since
    /// epoch). The returned value carries the secret; nothing else does.
    pub fn create_api_key_in_tenant_expiring(
        &self,
        tenant_id: Option<&str>,
        username: &str,
        name: &str,
        role: Role,
        expires_at: Option<u128>,
    ) -> Result<ApiKey, AuthError> {
        self.run_with_default_control(
            false,
            |c| {
                self.create_api_key_in_tenant_controlled(
                    tenant_id, username, name, role, expires_at, c,
                )
            },
            || self.create_api_key_in_tenant_unaudited(tenant_id, username, name, role, expires_at),
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn create_api_key_in_tenant_with_control_events(
        &self,
        tenant_id: Option<&str>,
        username: &str,
        name: &str,
        role: Role,
        ctx: &ControlEventCtx<'_>,
        ledger: &dyn ControlEventLedger,
        config: ControlEventConfig,
    ) -> Result<ApiKey, AuthError> {
        let control = UserLifecycleControl {
            ctx,
            ledger,
            config,
        };
        self.create_api_key_in_tenant_controlled(tenant_id, username, name, role, None, &control)
    }

    fn create_api_key_in_tenant_unaudited(
        &self,
        tenant_id: Option<&str>,
        username: &str,
        name: &str,
        role: Role,
        expires_at: Option<u128>,
    ) -> Result<ApiKey, AuthError> {
        let id = UserId::from_parts(tenant_id, username);
        let mut users = self.users.write().map_err(lock_err)?;
        let user = users
            .get_mut(&id)
            .ok_or_else(|| AuthError::UserNotFound(id.to_string()))?;

        // The key's role cannot exceed the user's role.
        if role > user.role {
            return Err(AuthError::RoleExceeded {
                requested: role,
                ceiling: user.role,
            });
        }

        let secret = generate_api_key();
        let stored = ApiKey {
            key: api_key_credential_id(&secret),
            name: name.to_string(),
            role,
            created_at: now_ms(),
            expires_at,
        };

        user.api_keys.push(stored.clone());
        user.updated_at = now_ms();

        // Update the index.
        if let Ok(mut idx) = self.api_key_index.write() {
            idx.insert(stored.key.clone(), (id.clone(), stored.role));
        }

        drop(users); // release lock before vault I/O
        self.persist_to_vault();
        // The secret leaves the store exactly once, here.
        Ok(ApiKey {
            key: secret,
            ..stored
        })
    }

    fn create_api_key_in_tenant_controlled(
        &self,
        tenant_id: Option<&str>,
        username: &str,
        name: &str,
        role: Role,
        expires_at: Option<u128>,
        control: &UserLifecycleControl<'_>,
    ) -> Result<ApiKey, AuthError> {
        let id = UserId::from_parts(tenant_id, username);
        match self.create_api_key_in_tenant_unaudited(tenant_id, username, name, role, expires_at) {
            Ok(api_key) => {
                let key_id = api_key_id(&api_key.key);
                if let Err(err) = self.emit_control_event(
                    control,
                    Outcome::Allowed,
                    EventKind::ApiKeyCreate,
                    "apikey.create",
                    Some(api_key_resource(&key_id)),
                    None,
                    api_key_control_fields(&id, role, &key_id),
                ) {
                    self.rollback_create_api_key(&id, &api_key.key);
                    return Err(err);
                }
                Ok(api_key)
            }
            Err(err) => {
                let _ = self.emit_control_event(
                    control,
                    outcome_for_user_error(&err),
                    EventKind::ApiKeyCreate,
                    "apikey.create",
                    Some(user_resource(&id)),
                    Some(err.to_string()),
                    user_control_fields(&id, Some(role), None, false),
                );
                Err(err)
            }
        }
    }

    /// Resolve the tenant-aware owner of an API key without exposing its record.
    pub fn api_key_owner(&self, key: &str) -> Option<UserId> {
        let key_id = api_key_credential_id(key);
        self.api_key_index
            .read()
            .ok()
            .and_then(|index| index.get(&key_id).map(|(id, _)| id.clone()))
    }

    /// Revoke (delete) an API key.
    pub fn revoke_api_key(&self, key: &str) -> Result<(), AuthError> {
        self.run_with_default_control(
            false,
            |c| self.revoke_api_key_controlled(key, c),
            || self.revoke_api_key_unaudited(key),
        )
    }

    pub fn revoke_api_key_with_control_events(
        &self,
        key: &str,
        ctx: &ControlEventCtx<'_>,
        ledger: &dyn ControlEventLedger,
        config: ControlEventConfig,
    ) -> Result<(), AuthError> {
        let control = UserLifecycleControl {
            ctx,
            ledger,
            config,
        };
        self.revoke_api_key_controlled(key, &control)
    }

    fn revoke_api_key_unaudited(&self, key: &str) -> Result<(), AuthError> {
        let key_id = api_key_credential_id(key);
        let key = key_id.as_str();
        let mut users = self.users.write().map_err(lock_err)?;

        // Find which user owns this key (look up by the api_key_index
        // first; fall back to a scan for legacy state restored before
        // the index was reseeded).
        let owner_id: UserId = {
            if let Ok(idx) = self.api_key_index.read() {
                if let Some((id, _)) = idx.get(key) {
                    id.clone()
                } else {
                    return Err(AuthError::KeyNotFound(key.to_string()));
                }
            } else {
                let owner = users
                    .iter()
                    .find(|(_, u)| u.api_keys.iter().any(|k| k.key == key));
                match owner {
                    Some((id, _)) => id.clone(),
                    None => return Err(AuthError::KeyNotFound(key.to_string())),
                }
            }
        };

        let user = users
            .get_mut(&owner_id)
            .ok_or_else(|| AuthError::KeyNotFound(key.to_string()))?;
        user.api_keys.retain(|k| k.key != key);
        user.updated_at = now_ms();

        // Remove from index.
        if let Ok(mut idx) = self.api_key_index.write() {
            idx.remove(key);
        }

        self.persist_to_vault();
        Ok(())
    }

    fn revoke_api_key_controlled(
        &self,
        key: &str,
        control: &UserLifecycleControl<'_>,
    ) -> Result<(), AuthError> {
        let key_id = api_key_id(key);
        let rollback = self.api_key_rollback_snapshot(key);
        let id = rollback
            .as_ref()
            .map(|r| r.0.clone())
            .unwrap_or_else(|| UserId::from_parts(None, ""));
        let role = rollback.as_ref().map(|r| r.1.role).unwrap_or(Role::Read);
        let fields = api_key_control_fields(&id, role, &key_id);
        match self.revoke_api_key_unaudited(key) {
            Ok(()) => {
                if let Err(err) = self.emit_control_event(
                    control,
                    Outcome::Allowed,
                    EventKind::ApiKeyRevoke,
                    "apikey.revoke",
                    Some(api_key_resource(&key_id)),
                    None,
                    fields,
                ) {
                    if let Some((owner, api_key)) = rollback {
                        self.restore_api_key(&owner, api_key);
                    }
                    return Err(err);
                }
                Ok(())
            }
            Err(err) => {
                let _ = self.emit_control_event(
                    control,
                    outcome_for_user_error(&err),
                    EventKind::ApiKeyRevoke,
                    "apikey.revoke",
                    Some(user_resource(&id)),
                    Some(err.to_string()),
                    fields,
                );
                Err(err)
            }
        }
    }

    // -----------------------------------------------------------------
    // Session management
    // -----------------------------------------------------------------

    /// Success means the presented session has been removed from the authoritative registry.
    pub fn revoke_session(&self, token: &str) -> Result<(), AuthError> {
        if let (Some(registry), Some((owner, key))) = (
            self.credential_registry.read().as_ref(),
            session_keys(token),
        ) {
            registry
                .update(owner, |grants| grants.remove(&key).is_some())
                .map_err(AuthError::Internal)?;
        }
        if let Some(session) = self.sessions.write().map_err(lock_err)?.remove(token) {
            if self.take_counted_session(token) {
                let uid = UserId::from_parts(session.tenant_id.as_deref(), &session.username);
                self.decrement_session_count(&uid);
            }
        }
        Ok(())
    }

    fn take_counted_session(&self, token: &str) -> bool {
        self.counted_session_tokens
            .write()
            .map(|mut tokens| tokens.remove(token))
            .unwrap_or(false)
    }

    /// Purge expired sessions (housekeeping).
    pub fn purge_expired_sessions(&self) -> usize {
        let now = now_ms();
        if let Ok(mut sessions) = self.sessions.write() {
            let expired: Vec<Session> = sessions
                .values()
                .filter(|session| session.expires_at <= now)
                .cloned()
                .collect();
            sessions.retain(|_, session| session.expires_at > now);
            drop(sessions);
            for session in &expired {
                if self.take_counted_session(&session.token) {
                    let uid = UserId::from_parts(session.tenant_id.as_deref(), &session.username);
                    self.decrement_session_count(&uid);
                }
            }
            return expired.len();
        }
        0
    }

    // -----------------------------------------------------------------
    // Granular RBAC — GRANT / REVOKE
    //
    // The privilege engine lives in `super::privileges`. These helpers
    // are the AuthStore facade: they keep an in-memory map of grants per
    // user (plus a `public_grants` list), persist additions/removals to
    // the existing `vault_kv` store, and rebuild the per-user
    // `PermissionCache` so the hot path stays O(1).
    //
    // Persistence design: rather than extend the snapshot/restore
    // pipeline (Agent #2's territory) we serialise grants and account
    // attributes to the vault KV store. That gives us atomic write +
    // encrypted-at-rest semantics for free without touching the
    // existing USER/KEY/KV serializer paths. On restart `rehydrate_acl`
    // reads these KV entries back into the in-memory maps.
    // -----------------------------------------------------------------

    /// Persist a grant. Returns `Forbidden` when the granting user is
    /// not Admin or attempts a cross-tenant grant.
    pub fn grant(
        &self,
        granter: &UserId,
        granter_role: Role,
        principal: GrantPrincipal,
        resource: Resource,
        actions: Vec<Action>,
        with_grant_option: bool,
        tenant: Option<String>,
    ) -> Result<(), AuthError> {
        if granter_role != Role::Admin {
            return Err(AuthError::Forbidden(format!(
                "GRANT requires Admin role; granter `{}` has `{:?}`",
                granter, granter_role
            )));
        }

        // Cross-tenant guard: a tenant-scoped admin cannot mint grants
        // outside their tenant. Platform admin (tenant=None) may grant
        // anywhere.
        if granter.tenant.is_some() && granter.tenant != tenant {
            return Err(AuthError::Forbidden(format!(
                "cross-tenant GRANT denied: granter tenant `{:?}` != grant tenant `{:?}`",
                granter.tenant, tenant
            )));
        }

        let mut actions_set = std::collections::BTreeSet::new();
        for a in actions {
            actions_set.insert(a);
        }
        let g = Grant {
            principal: principal.clone(),
            resource,
            actions: actions_set,
            with_grant_option,
            granted_by: granter.to_string(),
            granted_at: now_ms(),
            tenant,
            columns: None,
        };

        match &principal {
            GrantPrincipal::User(uid) => {
                self.grants
                    .write()
                    .unwrap_or_else(|e| e.into_inner())
                    .entry(uid.clone())
                    .or_default()
                    .push(g.clone());
                self.invalidate_permission_cache(Some(uid));
            }
            GrantPrincipal::Public => {
                self.public_grants
                    .write()
                    .unwrap_or_else(|e| e.into_inner())
                    .push(g.clone());
                self.invalidate_permission_cache(None);
            }
            GrantPrincipal::Group(_) => {
                return Err(AuthError::Forbidden(
                    "GROUP principals are not yet supported; use a USER or PUBLIC".to_string(),
                ));
            }
        }

        // Issue #119: a fresh grant changes the visible-collections set
        // for `(tenant, role)` callers under the same tenant. Drop those
        // cache entries so the next AI command sees the new SELECT
        // privilege immediately.
        self.invalidate_visible_collections_for_tenant(g.tenant.as_deref());

        self.persist_acl_to_kv();
        Ok(())
    }

    /// Drop matching grants from a principal. Returns the number of
    /// grants removed.
    pub fn revoke(
        &self,
        granter: &UserId,
        granter_role: Role,
        principal: &GrantPrincipal,
        resource: &Resource,
        actions: &[Action],
    ) -> Result<usize, AuthError> {
        if granter_role != Role::Admin {
            return Err(AuthError::Forbidden(format!(
                "REVOKE requires Admin role; granter `{}` has `{:?}`",
                granter, granter_role
            )));
        }

        // Cross-tenant guard, mirroring GRANT: a tenant-scoped admin can only
        // touch grants of principals in its own tenant. The target tenant
        // comes from the statement text, so without this a tenant admin could
        // strip another tenant's grants. Platform admin (tenant=None) may
        // revoke anywhere.
        if let GrantPrincipal::User(uid) = principal {
            if granter.tenant.is_some() && granter.tenant != uid.tenant {
                return Err(AuthError::Forbidden(format!(
                    "cross-tenant REVOKE denied: granter tenant `{:?}` != principal tenant `{:?}`",
                    granter.tenant, uid.tenant
                )));
            }
        }

        let matches_revoke = |gr: &Grant| {
            gr.resource == *resource
                && (actions.iter().any(|a| gr.actions.contains(a))
                    || (gr.actions.contains(&Action::All) && !actions.is_empty()))
        };
        let removed = match principal {
            GrantPrincipal::User(uid) => {
                let mut g = rw_write(&self.grants);
                let removed = g
                    .get_mut(uid)
                    .map(|list| {
                        let before = list.len();
                        list.retain(|gr| !matches_revoke(gr));
                        before - list.len()
                    })
                    .unwrap_or(0);
                drop(g);
                self.invalidate_permission_cache(Some(uid));
                removed
            }
            GrantPrincipal::Public => {
                let mut p = rw_write(&self.public_grants);
                let before = p.len();
                p.retain(|gr| !matches_revoke(gr));
                let removed = before - p.len();
                drop(p);
                self.invalidate_permission_cache(None);
                removed
            }
            GrantPrincipal::Group(_) => 0,
        };

        if removed > 0 {
            // Issue #119: REVOKE may shrink the visible-collections set
            // for any `(tenant, role)` slot. We don't know the exact
            // tenant when the principal is `Public`, so a `Public`
            // revoke clears the whole cache; user revokes scope to the
            // user's tenant.
            match principal {
                GrantPrincipal::User(uid) => {
                    self.invalidate_visible_collections_for_tenant(uid.tenant.as_deref());
                }
                GrantPrincipal::Public | GrantPrincipal::Group(_) => {
                    self.invalidate_visible_collections_cache();
                }
            }
            self.persist_acl_to_kv();
        }
        Ok(removed)
    }

    /// Compute the set of collection ids a given `(tenant, role)`
    /// scope can read, consulting the explicit grant table. The result
    /// is cached for `super::scope_cache::DEFAULT_TTL` (60s) and
    /// invalidated on every GRANT/REVOKE/policy/collection mutation
    /// that could change the answer.
    ///
    /// `all_collections` is the full list of collection ids known to
    /// the storage layer. The runtime hands it in so this module stays
    /// decoupled from the storage crate. Each collection passes through
    /// `check_grant(SELECT)` under a synthetic `(principal, role,
    /// tenant)` view. The cache key includes principal because direct
    /// grants can differ between users that share the same tenant and
    /// role.
    pub fn visible_collections_for_scope(
        &self,
        tenant: Option<&str>,
        role: Role,
        principal: &str,
        all_collections: &[String],
    ) -> std::collections::HashSet<String> {
        let key = super::scope_cache::ScopeKey::new(tenant, principal, role);
        if let Some(hit) = self.visible_collections_cache.get(&key) {
            return hit;
        }
        // Slow path: walk every collection through `check_grant`. We
        // build the AuthzContext once, then reuse it per resource.
        let ctx = AuthzContext {
            principal,
            effective_role: role,
            tenant,
        };
        let mut visible = std::collections::HashSet::new();
        for collection in all_collections {
            let resource = Resource::table_from_name(collection);
            if self.check_grant(&ctx, Action::Select, &resource).is_ok() {
                visible.insert(collection.clone());
            }
        }
        self.visible_collections_cache.insert(key, visible.clone());
        visible
    }

    /// Stats probe required by issue #119 — exposes hit/miss counts and
    /// invalidations for the visible-collections cache so metrics
    /// pipelines can compute a hit rate.
    pub fn auth_cache_stats(&self) -> super::scope_cache::AuthCacheStats {
        self.visible_collections_cache.stats()
    }

    /// Drop every cached `(tenant, role)` entry. Called from CREATE
    /// POLICY / DROP POLICY / DROP COLLECTION paths where the affected
    /// tenant set is unknown.
    pub fn invalidate_visible_collections_cache(&self) {
        self.visible_collections_cache.invalidate_all();
    }

    /// Drop cached entries for one tenant. Called from GRANT / REVOKE
    /// where the principal's tenant is known.
    pub fn invalidate_visible_collections_for_tenant(&self, tenant: Option<&str>) {
        self.visible_collections_cache.invalidate_tenant(tenant);
    }

    /// Snapshot of every grant the principal effectively has, including
    /// `Public` grants. Audit / introspection helper.
    pub fn effective_grants(&self, uid: &UserId) -> Vec<Grant> {
        let mut out = Vec::new();
        if let Ok(g) = self.grants.read() {
            if let Some(list) = g.get(uid) {
                out.extend(list.iter().cloned());
            }
        }
        if let Ok(p) = self.public_grants.read() {
            out.extend(p.iter().cloned());
        }
        out
    }

    /// Run a privilege check using the in-memory grant tables. Returns
    /// `Ok(())` on allow, `Err(AuthzError)` on deny.
    pub fn check_grant(
        &self,
        ctx: &AuthzContext<'_>,
        action: Action,
        resource: &Resource,
    ) -> Result<(), AuthzError> {
        if ctx.effective_role == Role::Admin {
            return Ok(());
        }

        let uid = UserId::from_parts(ctx.tenant, ctx.principal);

        // Fast path: per-user pre-resolved cache.
        if let Ok(cache) = self.permission_cache.read() {
            if let Some(pc) = cache.get(&uid) {
                if pc.allows(resource, action) {
                    return Ok(());
                }
            }
        }

        // Slow path: linear scan + rebuild cache as a side-effect.
        let user_grants = self
            .grants
            .read()
            .ok()
            .and_then(|g| g.get(&uid).cloned())
            .unwrap_or_default();
        let any_user_grants = self
            .grants
            .read()
            .ok()
            .map(|g| g.values().any(|list| !list.is_empty()))
            .unwrap_or(false);
        let public_grants = self
            .public_grants
            .read()
            .ok()
            .map(|p| p.clone())
            .unwrap_or_default();
        if user_grants.is_empty() && public_grants.is_empty() && any_user_grants {
            return Err(AuthzError::PermissionDenied {
                action,
                resource: resource.clone(),
                principal: ctx.principal.to_string(),
            });
        }
        let view = GrantsView {
            user_grants: &user_grants,
            public_grants: &public_grants,
        };
        let result = check_grant(ctx, action, resource, &view);

        if result.is_ok() {
            let pc = PermissionCache::build(&user_grants, &public_grants);
            if let Ok(mut cache) = self.permission_cache.write() {
                cache.insert(uid, pc);
            }
        }
        result
    }

    // -----------------------------------------------------------------
    // ALTER USER attributes (VALID UNTIL, CONNECTION LIMIT, etc.)
    // -----------------------------------------------------------------

    /// Replace the attribute record for `uid`.
    pub fn set_user_attributes(
        &self,
        uid: &UserId,
        attrs: UserAttributes,
    ) -> Result<(), AuthError> {
        let users = self.users.read().map_err(lock_err)?;
        if !users.contains_key(uid) {
            return Err(AuthError::UserNotFound(uid.to_string()));
        }
        drop(users);

        self.user_attributes
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .insert(uid.clone(), attrs);
        self.invalidate_iam_cache(Some(uid));
        self.persist_acl_to_kv();
        Ok(())
    }

    /// Read the attributes for `uid`. Returns `Default::default()` for
    /// users that have never been altered.
    pub fn user_attributes(&self, uid: &UserId) -> UserAttributes {
        self.user_attributes
            .read()
            .ok()
            .and_then(|m| m.get(uid).cloned())
            .unwrap_or_default()
    }

    pub fn add_user_to_group(&self, uid: &UserId, group: &str) -> Result<(), AuthError> {
        if group.trim().is_empty() {
            return Err(AuthError::Forbidden("group name cannot be empty".into()));
        }
        let mut attrs = self.user_attributes(uid);
        if !attrs.groups.iter().any(|g| g == group) {
            attrs.groups.push(group.to_string());
            attrs.groups.sort();
        }
        self.set_user_attributes(uid, attrs)
    }

    pub fn remove_user_from_group(&self, uid: &UserId, group: &str) -> Result<(), AuthError> {
        let mut attrs = self.user_attributes(uid);
        attrs.groups.retain(|g| g != group);
        self.set_user_attributes(uid, attrs)
    }

    /// Toggle `User.enabled` without rotating credentials.
    pub fn set_user_enabled(&self, uid: &UserId, enabled: bool) -> Result<(), AuthError> {
        self.run_with_default_control(
            false,
            |c| self.set_user_enabled_controlled(uid, enabled, c),
            || self.set_user_enabled_unaudited(uid, enabled),
        )
    }

    pub fn disable_user(
        &self,
        username: &str,
        ctx: &ControlEventCtx<'_>,
        ledger: &dyn ControlEventLedger,
        config: ControlEventConfig,
    ) -> Result<(), AuthError> {
        self.disable_user_in_tenant(None, username, ctx, ledger, config)
    }

    pub fn disable_user_in_tenant(
        &self,
        tenant_id: Option<&str>,
        username: &str,
        ctx: &ControlEventCtx<'_>,
        ledger: &dyn ControlEventLedger,
        config: ControlEventConfig,
    ) -> Result<(), AuthError> {
        let uid = UserId::from_parts(tenant_id, username);
        let control = UserLifecycleControl {
            ctx,
            ledger,
            config,
        };
        self.set_user_enabled_controlled(&uid, false, &control)
    }

    fn set_user_enabled_unaudited(&self, uid: &UserId, enabled: bool) -> Result<(), AuthError> {
        let mut users = self.users.write().map_err(lock_err)?;
        let user = users
            .get_mut(uid)
            .ok_or_else(|| AuthError::UserNotFound(uid.to_string()))?;
        if !enabled {
            self.revoke_durable_grants(uid)?;
        }
        user.enabled = enabled;
        user.updated_at = now_ms();
        drop(users);
        if !enabled {
            self.purge_sessions_for(uid);
        }
        self.persist_to_vault();
        Ok(())
    }

    fn revoke_durable_grants(&self, id: &UserId) -> Result<(), AuthError> {
        if let Some(registry) = self.credential_registry.read().as_ref() {
            *self
                .durable_revocations
                .lock()
                .entry(id.clone())
                .or_default() += 1;
            registry
                .update(&owner_key(id), |grants| {
                    let changed = !grants.is_empty();
                    grants.clear();
                    changed
                })
                .map_err(AuthError::Internal)?;
        }
        Ok(())
    }

    /// Drop every live session belonging to `uid` (tenant + username match
    /// so a same-named user in another tenant is untouched).
    fn purge_sessions_for(&self, uid: &UserId) {
        if let Ok(mut sessions) = self.sessions.write() {
            let tokens: Vec<String> = sessions
                .iter()
                .filter(|(_, session)| {
                    session.username == uid.username && session.tenant_id == uid.tenant
                })
                .map(|(token, _)| token.clone())
                .collect();
            for token in &tokens {
                sessions.remove(token);
            }
            drop(sessions);
            for token in tokens {
                if self.take_counted_session(&token) {
                    self.decrement_session_count(uid);
                }
            }
        }
    }

    fn set_user_enabled_controlled(
        &self,
        uid: &UserId,
        enabled: bool,
        control: &UserLifecycleControl<'_>,
    ) -> Result<(), AuthError> {
        let previous = self.get_user_cloned(uid);
        let (kind, action) = if enabled {
            (EventKind::UserUpdate, "user.update")
        } else {
            (EventKind::UserDisable, "user.disable")
        };
        let fields =
            user_control_fields(uid, previous.as_ref().map(|u| u.role), Some(enabled), false);
        self.run_user_lifecycle_controlled(
            control,
            kind,
            action,
            uid,
            fields,
            || self.set_user_enabled_unaudited(uid, enabled),
            || self.restore_user_snapshot(uid, previous),
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn run_user_lifecycle_controlled<T>(
        &self,
        control: &UserLifecycleControl<'_>,
        kind: EventKind,
        action: &'static str,
        id: &UserId,
        fields: HashMap<String, Sensitivity>,
        mutate: impl FnOnce() -> Result<T, AuthError>,
        rollback: impl FnOnce(),
    ) -> Result<T, AuthError> {
        match mutate() {
            Ok(value) => {
                if let Err(err) = self.emit_control_event(
                    control,
                    Outcome::Allowed,
                    kind,
                    action,
                    Some(user_resource(id)),
                    None,
                    fields,
                ) {
                    rollback();
                    return Err(err);
                }
                Ok(value)
            }
            Err(err) => {
                let _ = self.emit_control_event(
                    control,
                    outcome_for_user_error(&err),
                    kind,
                    action,
                    Some(user_resource(id)),
                    Some(err.to_string()),
                    fields,
                );
                Err(err)
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn emit_control_event(
        &self,
        control: &UserLifecycleControl<'_>,
        outcome: Outcome,
        kind: EventKind,
        action: &'static str,
        resource: Option<String>,
        reason: Option<String>,
        fields: HashMap<String, Sensitivity>,
    ) -> Result<(), AuthError> {
        let event = ControlEvent {
            kind,
            outcome,
            action: Cow::Borrowed(action),
            resource,
            reason,
            matched_policy_id: None,
            fields,
        };
        match control.ledger.emit(control.ctx, event) {
            Ok(_) => Ok(()),
            Err(err) if control.config.require_persistence() => {
                Err(AuthError::Internal(err.to_string()))
            }
            Err(_) => Ok(()),
        }
    }

    fn rollback_create_user(&self, id: &UserId) {
        if let Some(user) = rw_write(&self.users).remove(id) {
            self.remove_api_key_index_entries(&user);
        }
        self.persist_to_vault();
    }

    fn rollback_bootstrap(&self, id: &UserId) {
        self.bootstrapped.store(false, Ordering::Release);
        self.rollback_create_user(id);
    }

    fn restore_user_snapshot(&self, id: &UserId, previous: Option<User>) {
        match previous {
            Some(user) => {
                rw_write(&self.users).insert(id.clone(), user.clone());
                self.index_user_api_keys(id, &user);
            }
            None => {
                self.rollback_create_user(id);
                return;
            }
        }
        self.persist_to_vault();
    }

    fn user_delete_rollback_snapshot(
        &self,
        id: &UserId,
        tenant_id: Option<&str>,
        username: &str,
    ) -> Option<(User, Vec<(String, Session)>)> {
        let user = self.get_user_cloned(id)?;
        let sessions = self
            .sessions
            .read()
            .map(|sessions| {
                sessions
                    .iter()
                    .filter(|(_, s)| s.username == username && s.tenant_id.as_deref() == tenant_id)
                    .map(|(token, session)| (token.clone(), session.clone()))
                    .collect()
            })
            .unwrap_or_default();
        Some((user, sessions))
    }

    fn restore_deleted_user(&self, id: &UserId, user: User, sessions: Vec<(String, Session)>) {
        rw_write(&self.users).insert(id.clone(), user.clone());
        self.index_user_api_keys(id, &user);
        if !sessions.is_empty() {
            rw_write(&self.sessions).extend(sessions);
        }
        self.persist_to_vault();
    }

    fn rollback_create_api_key(&self, id: &UserId, key: &str) {
        let key_id = api_key_credential_id(key);
        let key = key_id.as_str();
        if let Ok(mut users) = self.users.write() {
            if let Some(user) = users.get_mut(id) {
                user.api_keys.retain(|api_key| api_key.key != key);
                user.updated_at = now_ms();
            }
        }
        if let Ok(mut idx) = self.api_key_index.write() {
            idx.remove(key);
        }
        self.persist_to_vault();
    }

    fn api_key_rollback_snapshot(&self, key: &str) -> Option<(UserId, ApiKey)> {
        let key = api_key_credential_id(key);
        let users = self.users.read().ok()?;
        users.iter().find_map(|(id, user)| {
            user.api_keys
                .iter()
                .find(|api_key| api_key.key == key)
                .cloned()
                .map(|api_key| (id.clone(), api_key))
        })
    }

    fn restore_api_key(&self, id: &UserId, api_key: ApiKey) {
        if let Ok(mut users) = self.users.write() {
            if let Some(user) = users.get_mut(id) {
                if !user
                    .api_keys
                    .iter()
                    .any(|candidate| candidate.key == api_key.key)
                {
                    user.api_keys.push(api_key.clone());
                    user.updated_at = now_ms();
                }
            }
        }
        if let Ok(mut idx) = self.api_key_index.write() {
            idx.insert(api_key.key.clone(), (id.clone(), api_key.role));
        }
        self.persist_to_vault();
    }

    fn remove_api_key_index_entries(&self, user: &User) {
        if let Ok(mut idx) = self.api_key_index.write() {
            for api_key in &user.api_keys {
                idx.remove(&api_key.key);
            }
        }
    }

    fn index_user_api_keys(&self, id: &UserId, user: &User) {
        if let Ok(mut idx) = self.api_key_index.write() {
            for api_key in &user.api_keys {
                idx.insert(api_key.key.clone(), (id.clone(), api_key.role));
            }
        }
    }

    // -----------------------------------------------------------------
    // Login-side enforcement (HTTP path)
    // -----------------------------------------------------------------

    fn require_unexpired_attrs(&self, uid: &UserId) -> Result<UserAttributes, AuthError> {
        let attrs = self.user_attributes(uid);
        if attrs
            .valid_until
            .is_some_and(|deadline| now_ms() >= deadline)
        {
            return Err(AuthError::Forbidden(format!(
                "account `{uid}` expired (VALID UNTIL exceeded)"
            )));
        }
        Ok(attrs)
    }

    /// Authenticate with VALID UNTIL / CONNECTION LIMIT enforcement.
    /// Wraps `authenticate_in_tenant` and additionally:
    ///   * rejects logins after `valid_until`,
    ///   * rejects logins when the live session count would exceed the
    ///     `connection_limit` attribute.
    pub fn authenticate_with_attrs(
        &self,
        tenant_id: Option<&str>,
        username: &str,
        password: &str,
    ) -> Result<Session, AuthError> {
        let uid = UserId::from_parts(tenant_id, username);
        let session = self.authenticate_active(tenant_id, username, password)?;
        if let Err(error) = self.reserve_connection_slot(&uid) {
            self.revoke_session(&session.token)?;
            return Err(error);
        }
        if self.credential_registry.read().is_some() {
            rw_write(&self.sessions).insert(session.token.clone(), session.clone());
        }
        rw_write(&self.counted_session_tokens).insert(session.token.clone());
        Ok(session)
    }

    /// Authenticate a stateless/token login while enforcing account expiry.
    /// CONNECTION LIMIT is reserved for live wire leases, not for merely
    /// issuing a reusable bearer token.
    pub fn authenticate_active(
        &self,
        tenant_id: Option<&str>,
        username: &str,
        password: &str,
    ) -> Result<Session, AuthError> {
        let uid = UserId::from_parts(tenant_id, username);
        self.require_unexpired_attrs(&uid)?;
        self.authenticate_in_tenant(tenant_id, username, password)
    }

    /// Authenticate a wire connection and hold its admission slot until the
    /// returned lease is dropped at EOF/Bye/error.
    pub fn authenticate_connection(
        self: &Arc<Self>,
        tenant_id: Option<&str>,
        username: &str,
        password: &str,
    ) -> Result<(Session, ConnectionLease), AuthError> {
        // A socket owns its connection lease and never exposes a reusable bearer.
        let principal = UserId::from_parts(tenant_id, username);
        let session = self.password_login(tenant_id, username, password, false)?;
        self.reserve_connection_slot(&principal)?;
        let lease = ConnectionLease {
            store: Arc::clone(self),
            principal,
        };
        Ok((session, lease))
    }

    /// Finish an audited PG SCRAM exchange. Bind the role and quota lease to
    /// the principal and verifier originally selected for this exchange.
    pub(crate) fn finish_pg_scram(
        self: &Arc<Self>,
        id: &UserId,
        proven: Option<&super::scram::ScramVerifier>,
    ) -> Result<(Role, ConnectionLease), AuthError> {
        let role = proven.and_then(|proof| {
            self.get_user(id.tenant.as_deref(), &id.username)
                .filter(|user| user.enabled && user.scram_verifier.as_ref() == Some(proof))
                .map(|user| user.role)
        });
        let authenticated = role
            .ok_or(AuthError::InvalidCredentials)
            .and_then(|role| self.acquire_connection_lease(id).map(|lease| (role, lease)));
        match authenticated {
            Ok((role, lease)) => {
                self.emit_auth_event(EventKind::AuthLogin, Outcome::Allowed, id, Some(role), None)?;
                Ok((role, lease))
            }
            Err(error) => {
                let _ = self.emit_auth_event(
                    EventKind::AuthLoginFailed,
                    Outcome::Denied,
                    id,
                    None,
                    Some("SCRAM authentication failed"),
                );
                Err(error)
            }
        }
    }

    /// Reserve a slot after a non-password proof (SCRAM, API key, session,
    /// or a locally mapped OAuth principal) has already been validated.
    pub fn acquire_connection_lease(
        self: &Arc<Self>,
        principal: &UserId,
    ) -> Result<ConnectionLease, AuthError> {
        if !self.principal_is_active(principal) {
            return Err(AuthError::InvalidCredentials);
        }
        self.reserve_connection_slot(principal)?;
        Ok(ConnectionLease {
            store: Arc::clone(self),
            principal: principal.clone(),
        })
    }

    fn reserve_connection_slot(&self, uid: &UserId) -> Result<(), AuthError> {
        let attrs = self.require_unexpired_attrs(uid)?;
        let mut counts = self
            .session_count_by_user
            .write()
            .map_err(|_| AuthError::Internal("connection admission lock poisoned".to_string()))?;
        let current = counts.get(uid).copied().unwrap_or(0);
        if let Some(limit) = attrs.connection_limit {
            if current >= limit {
                return Err(AuthError::Forbidden(format!(
                    "account `{uid}` exceeded CONNECTION LIMIT ({limit})"
                )));
            }
        }
        counts.insert(uid.clone(), current.saturating_add(1));
        Ok(())
    }

    /// Decrement the live-session count for `uid`. Call from session
    /// revoke / expiry paths so CONNECTION LIMIT stays accurate.
    pub fn decrement_session_count(&self, uid: &UserId) {
        if let Ok(mut counts) = self.session_count_by_user.write() {
            if let Some(c) = counts.get_mut(uid) {
                *c = c.saturating_sub(1);
            }
        }
    }

    // -----------------------------------------------------------------
    // ACL persistence — vault_kv backed
    // -----------------------------------------------------------------

    /// Re-read the ACL state from `vault_kv`. Call after vault load /
    /// restore so the in-memory maps reflect the persisted data.
    pub fn rehydrate_acl(&self) {
        let kv_snapshot: Vec<(String, String)> = self
            .vault_kv
            .read()
            .map(|kv| {
                kv.iter()
                    .filter(|(k, _)| {
                        k.starts_with("red.acl.grants.")
                            || k.starts_with("red.acl.attrs.")
                            || k == &"red.acl.public_grants"
                    })
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect()
            })
            .unwrap_or_default();

        for (k, v) in kv_snapshot {
            if k == "red.acl.public_grants" {
                if let Some(parsed) = decode_grants_blob(&v) {
                    *rw_write(&self.public_grants) = parsed;
                }
            } else if let Some(suffix) = k.strip_prefix("red.acl.grants.") {
                if let (Some(uid), Some(mut parsed)) = (decode_uid(suffix), decode_grants_blob(&v))
                {
                    for g in parsed.iter_mut() {
                        g.principal = GrantPrincipal::User(uid.clone());
                    }
                    rw_write(&self.grants).insert(uid, parsed);
                }
            } else if let Some(suffix) = k.strip_prefix("red.acl.attrs.") {
                if let (Some(uid), Some(parsed)) = (decode_uid(suffix), decode_attrs_blob(&v)) {
                    rw_write(&self.user_attributes).insert(uid, parsed);
                }
            }
        }

        rw_write(&self.permission_cache).clear();
    }

    /// Snapshot every ACL change back into the vault KV store.
    fn persist_acl_to_kv(&self) {
        let public = self
            .public_grants
            .read()
            .ok()
            .map(|p| encode_grants_blob(&p))
            .unwrap_or_default();
        self.vault_kv_set("red.acl.public_grants".to_string(), public);

        let snapshot: Vec<(UserId, Vec<Grant>)> = self
            .grants
            .read()
            .ok()
            .map(|g| g.iter().map(|(k, v)| (k.clone(), v.clone())).collect())
            .unwrap_or_default();
        for (uid, list) in snapshot {
            let key = format!("red.acl.grants.{}", encode_uid(&uid));
            let val = encode_grants_blob(&list);
            self.vault_kv_set(key, val);
        }

        let attrs_snapshot: Vec<(UserId, UserAttributes)> = self
            .user_attributes
            .read()
            .ok()
            .map(|m| m.iter().map(|(k, v)| (k.clone(), v.clone())).collect())
            .unwrap_or_default();
        for (uid, attrs) in attrs_snapshot {
            let key = format!("red.acl.attrs.{}", encode_uid(&uid));
            let val = encode_attrs_blob(&attrs);
            self.vault_kv_set(key, val);
        }
    }

    fn invalidate_permission_cache(&self, uid: Option<&UserId>) {
        if let Ok(mut cache) = self.permission_cache.write() {
            match uid {
                Some(u) => {
                    cache.remove(u);
                }
                None => cache.clear(),
            }
        }
    }

    // -----------------------------------------------------------------
    // IAM policies — put / delete / attach / detach / simulate
    //
    // The kernel in `super::policies` owns the Policy type and the
    // evaluator. AuthStore handles persistence + per-user cache + the
    // GRANT translation layer (synthetic `_grant_*` policies).
    // -----------------------------------------------------------------

    pub fn put_policy_with_control_events(
        &self,
        p: Policy,
        control: &PolicyMutationControl<'_>,
    ) -> Result<(), AuthError> {
        let policy_id = p.id.clone();
        let kind = if self.get_policy(&policy_id).is_some() {
            EventKind::PolicyUpdate
        } else {
            EventKind::PolicyCreate
        };
        let meta = PolicyEventMeta {
            kind,
            action: "policy:put",
            policy_id: &policy_id,
            policy: Some(&p),
            principal: None,
        };
        if p.id.starts_with("_grant_") || p.id.starts_with("_default_") {
            let err = AuthError::Forbidden(format!("policy id `{}` is reserved", p.id));
            let _ = self.emit_policy_event(
                control,
                &meta,
                Outcome::Error,
                Some(err.to_string()),
                None,
                None,
            );
            return Err(err);
        }
        self.check_managed_policy_gate(control, &meta, PolicyOp::Put)?;
        let previous = self.get_policy(&policy_id);
        let was_enabled = self.iam_authorization_enabled();
        self.run_policy_mutation_controlled(
            control,
            &meta,
            || self.put_policy_internal(p.clone()),
            || self.restore_policy_put(&policy_id, previous, was_enabled),
        )
    }

    pub fn delete_policy_with_control_events(
        &self,
        id: &str,
        control: &PolicyMutationControl<'_>,
    ) -> Result<(), AuthError> {
        let existing = self.get_policy(id);
        let meta = PolicyEventMeta {
            kind: EventKind::PolicyDelete,
            action: "policy:drop",
            policy_id: id,
            policy: existing.as_deref(),
            principal: None,
        };
        self.check_managed_policy_gate(control, &meta, PolicyOp::Drop)?;
        let (user_attachments, group_attachments) = self.snapshot_policy_attachments();
        let was_enabled = self.iam_authorization_enabled();
        self.run_policy_mutation_controlled(
            control,
            &meta,
            || self.delete_policy(id),
            || {
                if let Some(policy) = existing.clone() {
                    self.restore_policy_delete(
                        id,
                        policy,
                        user_attachments,
                        group_attachments,
                        was_enabled,
                    );
                }
            },
        )
    }

    pub fn attach_policy_with_control_events(
        &self,
        principal: PrincipalRef,
        policy_id: &str,
        control: &PolicyMutationControl<'_>,
    ) -> Result<(), AuthError> {
        let existing = self.get_policy(policy_id);
        let meta = PolicyEventMeta {
            kind: EventKind::PolicyAttach,
            action: "policy:attach",
            policy_id,
            policy: existing.as_deref(),
            principal: Some(&principal),
        };
        self.check_managed_policy_gate(control, &meta, PolicyOp::Attach)?;
        if let Some(err_msg) = self.check_self_lock_invariant_for_attach(policy_id) {
            let _ = self.emit_policy_event(
                control,
                &meta,
                Outcome::Denied,
                Some(err_msg.clone()),
                None,
                None,
            );
            return Err(AuthError::Forbidden(err_msg));
        }
        let (user_attachments, group_attachments) = self.snapshot_policy_attachments();
        self.run_policy_mutation_controlled(
            control,
            &meta,
            || self.attach_policy(principal.clone(), policy_id),
            || self.restore_policy_attachments(user_attachments, group_attachments),
        )
    }

    pub fn detach_policy_with_control_events(
        &self,
        principal: PrincipalRef,
        policy_id: &str,
        control: &PolicyMutationControl<'_>,
    ) -> Result<(), AuthError> {
        let existing = self.get_policy(policy_id);
        let meta = PolicyEventMeta {
            kind: EventKind::PolicyDetach,
            action: "policy:detach",
            policy_id,
            policy: existing.as_deref(),
            principal: Some(&principal),
        };
        self.check_managed_policy_gate(control, &meta, PolicyOp::Detach)?;
        if existing.is_none() {
            let err = AuthError::Forbidden(format!("policy `{policy_id}` not found"));
            let _ = self.emit_policy_event(
                control,
                &meta,
                Outcome::Error,
                Some(err.to_string()),
                None,
                None,
            );
            return Err(err);
        }
        let (user_attachments, group_attachments) = self.snapshot_policy_attachments();
        self.run_policy_mutation_controlled(
            control,
            &meta,
            || self.detach_policy(principal.clone(), policy_id),
            || self.restore_policy_attachments(user_attachments, group_attachments),
        )
    }

    fn check_managed_policy_gate(
        &self,
        control: &PolicyMutationControl<'_>,
        meta: &PolicyEventMeta<'_>,
        op: PolicyOp,
    ) -> Result<(), AuthError> {
        if let Some(ManagedPolicyDecision::Deny {
            entry_id,
            matched_action,
            matched_resource,
            reason,
            ..
        }) = self.managed_policy_decision(meta.policy_id, op, control)
        {
            let reason_str = reason.to_string();
            let _ = self.emit_policy_event(
                control,
                meta,
                Outcome::Denied,
                Some(reason_str.clone()),
                Some(entry_id),
                Some((matched_action, matched_resource)),
            );
            return Err(Self::managed_policy_error(meta.policy_id, &reason_str));
        }
        Ok(())
    }

    fn run_policy_mutation_controlled(
        &self,
        control: &PolicyMutationControl<'_>,
        meta: &PolicyEventMeta<'_>,
        mutate: impl FnOnce() -> Result<(), AuthError>,
        rollback: impl FnOnce(),
    ) -> Result<(), AuthError> {
        match mutate() {
            Ok(()) => {
                match self.emit_policy_event(control, meta, Outcome::Allowed, None, None, None) {
                    Ok(()) => Ok(()),
                    Err(err) => {
                        rollback();
                        Err(err)
                    }
                }
            }
            Err(err) => {
                let _ = self.emit_policy_event(
                    control,
                    meta,
                    Outcome::Error,
                    Some(err.to_string()),
                    None,
                    None,
                );
                Err(err)
            }
        }
    }

    fn snapshot_policy_attachments(
        &self,
    ) -> (HashMap<UserId, Vec<String>>, HashMap<String, Vec<String>>) {
        (
            self.user_attachments
                .read()
                .map(|m| m.clone())
                .unwrap_or_default(),
            self.group_attachments
                .read()
                .map(|m| m.clone())
                .unwrap_or_default(),
        )
    }

    fn managed_policy_decision(
        &self,
        policy_id: &str,
        op: PolicyOp,
        control: &PolicyMutationControl<'_>,
    ) -> Option<ManagedPolicyDecision> {
        control.registry.map(|registry| {
            ManagedPolicyGate::new(registry).check_mutation(
                self,
                control.actor,
                control.eval_ctx,
                policy_id,
                op,
            )
        })
    }

    /// Run the [`crate::auth::self_lock_guard`] invariant against the
    /// current policy set. Returns `Some(error_message)` when an attach
    /// must be refused, `None` when the system would remain unlockable.
    ///
    /// `_policy_id` is informational — the invariant is on the full
    /// graph and doesn't currently special-case the new entry.
    fn check_self_lock_invariant_for_attach(&self, _policy_id: &str) -> Option<String> {
        use crate::auth::self_lock_guard::{
            check_self_lock_invariant, format_block_error, InvariantOutcome,
        };
        let policies: Vec<Arc<Policy>> = match self.policies.read() {
            Ok(map) => map.values().cloned().collect(),
            Err(_) => return None,
        };
        let outcome = check_self_lock_invariant(&policies);
        match &outcome {
            InvariantOutcome::Ok => None,
            InvariantOutcome::Blocked { .. } => format_block_error(&outcome),
        }
    }

    fn managed_policy_error(policy_id: &str, reason: &str) -> AuthError {
        AuthError::Forbidden(format!(
            "managed policy mutation blocked for `{policy_id}`: {reason}"
        ))
    }

    fn emit_policy_event(
        &self,
        control: &PolicyMutationControl<'_>,
        meta: &PolicyEventMeta<'_>,
        outcome: Outcome,
        reason: Option<String>,
        matched_policy_id: Option<String>,
        matched: Option<(String, String)>,
    ) -> Result<(), AuthError> {
        let mut fields = policy_control_fields(meta.policy_id, meta.policy, meta.principal);
        if let Some((matched_action, matched_resource)) = matched {
            fields.insert(
                "matched_action".to_string(),
                Sensitivity::raw(matched_action),
            );
            fields.insert(
                "matched_resource".to_string(),
                Sensitivity::raw(matched_resource),
            );
        }
        let event = ControlEvent {
            kind: meta.kind,
            outcome,
            action: Cow::Borrowed(meta.action),
            resource: Some(format!("policy:{}", meta.policy_id)),
            reason,
            matched_policy_id,
            fields,
        };
        match control.ledger.emit(control.ctx, event) {
            Ok(_) => Ok(()),
            Err(err) if outcome == Outcome::Allowed && control.config.require_persistence() => {
                Err(AuthError::Internal(err.to_string()))
            }
            Err(_) => Ok(()),
        }
    }

    fn clear_iam_caches_and_persist(&self) {
        rw_write(&self.iam_effective_cache).clear();
        self.invalidate_visible_collections_cache();
        self.persist_iam_to_kv();
    }

    fn restore_policy_put(
        &self,
        policy_id: &str,
        previous: Option<Arc<Policy>>,
        was_enabled: bool,
    ) {
        {
            let mut policies = rw_write(&self.policies);
            match previous {
                Some(policy) => {
                    policies.insert(policy_id.to_string(), policy);
                }
                None => {
                    policies.remove(policy_id);
                }
            }
        }
        self.iam_authorization_enabled
            .store(was_enabled, Ordering::Release);
        self.clear_iam_caches_and_persist();
    }

    fn restore_policy_delete(
        &self,
        policy_id: &str,
        policy: Arc<Policy>,
        user_attachments: HashMap<UserId, Vec<String>>,
        group_attachments: HashMap<String, Vec<String>>,
        was_enabled: bool,
    ) {
        rw_write(&self.policies).insert(policy_id.to_string(), policy);
        self.iam_authorization_enabled
            .store(was_enabled, Ordering::Release);
        self.restore_policy_attachments(user_attachments, group_attachments);
    }

    fn restore_policy_attachments(
        &self,
        user_attachments: HashMap<UserId, Vec<String>>,
        group_attachments: HashMap<String, Vec<String>>,
    ) {
        *rw_write(&self.user_attachments) = user_attachments;
        *rw_write(&self.group_attachments) = group_attachments;
        self.clear_iam_caches_and_persist();
    }

    /// Insert or replace a policy by id. Rejects synthetic ids
    /// (`_grant_*` / `_default_*`) so callers can't hand-write them
    /// from the public API. Use `put_policy_internal` for synthetic
    /// inserts.
    pub fn put_policy(&self, p: Policy) -> Result<(), AuthError> {
        if p.id.starts_with("_grant_") || p.id.starts_with("_default_") {
            return Err(AuthError::Forbidden(format!(
                "policy id `{}` is reserved",
                p.id
            )));
        }
        self.put_policy_internal(p)
    }

    /// Internal put bypassing the synthetic-namespace guard. Used by
    /// the GRANT translation layer; exposed publicly so integration
    /// tests can register synthetic `_grant_*` policies without going
    /// through the SQL frontend.
    pub fn put_policy_internal(&self, p: Policy) -> Result<(), AuthError> {
        self.store_policy(p, true)
    }

    /// Keep an existing operator-authored definition intact on a name collision.
    pub(crate) fn ensure_rest_insert_policy(&self, p: Policy) -> Result<(), AuthError> {
        self.store_policy(p, false)
    }

    fn store_policy(&self, p: Policy, replace: bool) -> Result<(), AuthError> {
        p.validate()
            .map_err(|e| AuthError::Forbidden(format!("invalid policy `{}`: {e}", p.id)))?;
        let id = p.id.clone();
        {
            let mut policies = rw_write(&self.policies);
            if !replace {
                if let Some(existing) = policies.get(&id) {
                    return if existing.to_json_string() == p.to_json_string() {
                        Ok(())
                    } else {
                        Err(AuthError::Forbidden(format!(
                            "policy {id} already has a different definition"
                        )))
                    };
                }
            }
            policies.insert(id, Arc::new(p));
        }
        self.iam_authorization_enabled
            .store(true, Ordering::Release);
        // Issue #119: a policy mutation can change the visible-collections
        // answer for any (tenant, role), so blow the whole cache.
        self.clear_iam_caches_and_persist();
        Ok(())
    }

    /// Whether the IAM evaluator should be authoritative for runtime
    /// authorization. This flips on the first policy write and remains
    /// on after deletes so dropping all policies leaves the instance in
    /// default-deny rather than silently returning to role fallback.
    pub fn iam_authorization_enabled(&self) -> bool {
        self.iam_authorization_enabled.load(Ordering::Acquire)
    }

    /// Remove a policy and any attachments referencing it.
    pub fn delete_policy(&self, id: &str) -> Result<(), AuthError> {
        if rw_write(&self.policies).remove(id).is_none() {
            return Err(AuthError::Forbidden(format!("policy `{id}` not found")));
        }
        // Detach from every user / group.
        fn prune_policy<K: Eq + std::hash::Hash>(lock: &RwLock<HashMap<K, Vec<String>>>, id: &str) {
            if let Ok(mut map) = lock.write() {
                for ids in map.values_mut() {
                    ids.retain(|p| p != id);
                }
                map.retain(|_, v| !v.is_empty());
            }
        }
        prune_policy(&self.user_attachments, id);
        prune_policy(&self.group_attachments, id);
        // Issue #119: dropping a policy can shrink any caller's visible
        // set; clear the (tenant, role) cache so AI commands re-resolve.
        self.clear_iam_caches_and_persist();
        Ok(())
    }

    /// List all policies (id-sorted for deterministic output).
    pub fn list_policies(&self) -> Vec<Arc<Policy>> {
        let map = match self.policies.read() {
            Ok(g) => g,
            Err(_) => return Vec::new(),
        };
        let mut out: Vec<Arc<Policy>> = map.values().cloned().collect();
        out.sort_by(|a, b| a.id.cmp(&b.id));
        out
    }

    /// Fetch a single policy by id.
    pub fn get_policy(&self, id: &str) -> Option<Arc<Policy>> {
        self.policies.read().ok().and_then(|m| m.get(id).cloned())
    }

    /// List policies directly attached to a group.
    pub fn group_policies(&self, group: &str) -> Vec<Arc<Policy>> {
        let policies = self.policies.read();
        let attachments = self.group_attachments.read();
        let mut out = Vec::new();
        if let (Ok(p_map), Ok(ga_map)) = (policies, attachments) {
            if let Some(ids) = ga_map.get(group) {
                for id in ids {
                    if let Some(p) = p_map.get(id) {
                        out.push(p.clone());
                    }
                }
            }
        }
        out.sort_by(|a, b| a.id.cmp(&b.id));
        out
    }

    /// Delete synthetic policies produced by SQL GRANT translation.
    /// REVOKE uses this to keep the IAM lane and the legacy grant table
    /// in lock-step.
    pub fn delete_synthetic_grant_policies(
        &self,
        principal: &GrantPrincipal,
        resource: &Resource,
        actions: &[Action],
    ) -> usize {
        let attached = match principal {
            GrantPrincipal::User(uid) => self
                .user_attachments
                .read()
                .ok()
                .and_then(|m| m.get(uid).cloned())
                .unwrap_or_default(),
            GrantPrincipal::Group(group) => self
                .group_attachments
                .read()
                .ok()
                .and_then(|m| m.get(group).cloned())
                .unwrap_or_default(),
            GrantPrincipal::Public => self
                .group_attachments
                .read()
                .ok()
                .and_then(|m| m.get(PUBLIC_IAM_GROUP).cloned())
                .unwrap_or_default(),
        };
        if attached.is_empty() {
            return 0;
        }

        let mut delete_ids = Vec::new();
        if let Ok(policies) = self.policies.read() {
            for id in attached {
                let Some(policy) = policies.get(&id) else {
                    continue;
                };
                if !policy.id.starts_with("_grant_") {
                    continue;
                }
                if synthetic_grant_matches(policy, resource, actions) {
                    delete_ids.push(policy.id.clone());
                }
            }
        }

        let mut deleted = 0usize;
        for id in delete_ids {
            if self.delete_policy(&id).is_ok() {
                deleted += 1;
            }
        }
        deleted
    }

    /// Apply the `REDDB_POLICY_BREAK_GLASS` recovery path: install or
    /// refresh the unlock policy, ensure the synthetic platform-owner
    /// user record exists, rebind the unlock policy to it, and emit a
    /// `policy.break_glass` audit event. Idempotent across reboots.
    ///
    /// `boot_ts_ms` is recorded in the audit event so operators can
    /// correlate the recovery with the boot transcript.
    pub fn apply_policy_break_glass(&self, boot_ts_ms: u128) -> Result<(), AuthError> {
        use crate::auth::self_lock_guard::{
            break_glass_audit_fields, unlock_policy, PLATFORM_OWNER_UNLOCK_POLICY_ID,
            PLATFORM_OWNER_USERNAME,
        };

        // (1) Install or refresh the unlock policy. `put_policy_internal`
        // bypasses the synthetic-namespace guard, lets us replace any
        // tampered persisted copy, and persists to vault on success.
        let policy = unlock_policy();
        self.put_policy_internal(policy)?;

        // (2) Ensure the synthetic platform-owner user record exists.
        // We bypass the public user-creation API to keep this user
        // immutable, disabled, and absent from operator listings even
        // if our filter ever regresses.
        let owner_id = UserId::platform(PLATFORM_OWNER_USERNAME);
        {
            let mut users = self.users.write().unwrap_or_else(|e| e.into_inner());
            users.entry(owner_id.clone()).or_insert_with(|| User {
                username: PLATFORM_OWNER_USERNAME.to_string(),
                tenant_id: None,
                // No usable password; even if `authenticate` were
                // wired to accept the principal it would fail
                // verification. Defence in depth: `enabled = false`
                // and the username filter both block it.
                password_hash: String::new(),
                scram_verifier: None,
                role: Role::Admin,
                api_keys: Vec::new(),
                created_at: boot_ts_ms,
                updated_at: boot_ts_ms,
                enabled: false,
            });
        }

        // (3) Rebind the unlock policy to the synthetic principal.
        // `attach_policy` is idempotent (the helper checks for an
        // existing binding before appending).
        self.attach_policy(
            PrincipalRef::User(owner_id.clone()),
            PLATFORM_OWNER_UNLOCK_POLICY_ID,
        )?;

        // (4) Emit a loud audit event. If the control-event ledger
        // isn't configured (e.g. unit tests without runtime wiring),
        // log a warn and proceed — recovery must not depend on audit
        // wiring being live.
        let fields: HashMap<String, Sensitivity> = break_glass_audit_fields(boot_ts_ms)
            .into_iter()
            .map(|(k, v)| (k, Sensitivity::raw(v)))
            .collect();
        if let Some(configured) = self.configured_control_events() {
            let ctx = lifecycle_ctx(crate::runtime::control_events::ActorRef::System(
                "break_glass",
            ));
            let event = ControlEvent {
                kind: EventKind::PolicyBreakGlass,
                outcome: Outcome::Allowed,
                action: Cow::Borrowed("policy:break_glass"),
                resource: Some(format!("policy:{PLATFORM_OWNER_UNLOCK_POLICY_ID}")),
                reason: Some("REDDB_POLICY_BREAK_GLASS=1 at boot".into()),
                matched_policy_id: None,
                fields,
            };
            let _ = configured.ledger.emit(&ctx, event);
        }
        tracing::warn!(
            policy_id = PLATFORM_OWNER_UNLOCK_POLICY_ID,
            principal = PLATFORM_OWNER_USERNAME,
            boot_ts_ms = %boot_ts_ms,
            "REDDB_POLICY_BREAK_GLASS=1 — installed/refreshed platform-owner unlock policy and rebound to synthetic principal"
        );
        Ok(())
    }

    /// Attach a policy to a user or group. Returns an error if the
    /// policy id doesn't exist.
    pub fn attach_policy(&self, principal: PrincipalRef, policy_id: &str) -> Result<(), AuthError> {
        if !self
            .policies
            .read()
            .map(|m| m.contains_key(policy_id))
            .unwrap_or(false)
        {
            return Err(AuthError::Forbidden(format!(
                "policy `{policy_id}` not found"
            )));
        }
        fn insert_attachment<K: Eq + std::hash::Hash>(
            lock: &RwLock<HashMap<K, Vec<String>>>,
            key: K,
            policy_id: &str,
        ) {
            let mut map = rw_write(lock);
            let list = map.entry(key).or_default();
            if !list.iter().any(|p| p == policy_id) {
                list.push(policy_id.to_string());
            }
        }
        match &principal {
            PrincipalRef::User(uid) => {
                insert_attachment(&self.user_attachments, uid.clone(), policy_id);
                self.invalidate_iam_cache(Some(uid));
            }
            PrincipalRef::Group(g) => {
                insert_attachment(&self.group_attachments, g.clone(), policy_id);
                self.invalidate_iam_cache(None);
            }
        }
        self.persist_iam_to_kv();
        Ok(())
    }

    /// Remove a policy attachment from a user or group.
    pub fn detach_policy(&self, principal: PrincipalRef, policy_id: &str) -> Result<(), AuthError> {
        fn remove_attachment<K: Eq + std::hash::Hash>(
            lock: &RwLock<HashMap<K, Vec<String>>>,
            key: &K,
            policy_id: &str,
        ) {
            if let Ok(mut map) = lock.write() {
                if let Some(list) = map.get_mut(key) {
                    list.retain(|p| p != policy_id);
                    if list.is_empty() {
                        map.remove(key);
                    }
                }
            }
        }
        match &principal {
            PrincipalRef::User(uid) => {
                remove_attachment(&self.user_attachments, uid, policy_id);
                self.invalidate_iam_cache(Some(uid));
            }
            PrincipalRef::Group(g) => {
                remove_attachment(&self.group_attachments, g, policy_id);
                self.invalidate_iam_cache(None);
            }
        }
        self.persist_iam_to_kv();
        Ok(())
    }

    /// Resolve the ordered list of effective policies for a user:
    /// group attachments first (least specific), then user
    /// attachments (most specific). Cached per user.
    pub fn effective_policies(&self, user: &UserId) -> Vec<Arc<Policy>> {
        use crate::runtime::execution_context::{VisitorInsert, VISITOR_GROUP};
        if VisitorInsert::active() {
            return if user.username == VISITOR_GROUP && user.tenant.is_some() {
                self.group_policies(VISITOR_GROUP)
            } else {
                Vec::new()
            };
        }
        if let Ok(cache) = self.iam_effective_cache.read() {
            if let Some(hit) = cache.get(user) {
                return hit.clone();
            }
        }
        let policies = self.policies.read();
        let user_attachments = self.user_attachments.read();
        let group_attachments = self.group_attachments.read();
        let mut groups = self
            .user_attributes
            .read()
            .ok()
            .and_then(|m| m.get(user).map(|attrs| attrs.groups.clone()))
            .unwrap_or_default();
        groups.insert(0, PUBLIC_IAM_GROUP.to_string());
        let mut out: Vec<Arc<Policy>> = Vec::new();
        if let (Ok(p_map), Ok(ua_map), Ok(ga_map)) = (policies, user_attachments, group_attachments)
        {
            for group in groups {
                if let Some(ids) = ga_map.get(&group) {
                    for id in ids {
                        if let Some(p) = p_map.get(id) {
                            out.push(p.clone());
                        }
                    }
                }
            }
            if let Some(ids) = ua_map.get(user) {
                for id in ids {
                    if let Some(p) = p_map.get(id) {
                        out.push(p.clone());
                    }
                }
            }
        }
        if let Ok(mut cache) = self.iam_effective_cache.write() {
            cache.insert(user.clone(), out.clone());
        }
        out
    }

    /// Run the policy simulator for a principal. Synthesises an
    /// `EvalContext` from the user record + caller-supplied extras.
    pub fn simulate(
        &self,
        principal: &UserId,
        action: &str,
        resource: &ResourceRef,
        ctx_extras: SimCtx,
    ) -> SimulationOutcome {
        let user_role = self
            .users
            .read()
            .ok()
            .and_then(|u| u.get(principal).map(|u| u.role));
        let principal_is_admin_role = user_role == Some(Role::Admin);
        let now = ctx_extras.now_ms.unwrap_or_else(now_ms);
        let ctx = EvalContext {
            principal_tenant: principal.tenant.clone(),
            current_tenant: ctx_extras.current_tenant,
            peer_ip: ctx_extras.peer_ip,
            mfa_present: ctx_extras.mfa_present,
            now_ms: now,
            principal_is_admin_role,
            principal_is_platform_scoped: principal.tenant.is_none(),
        };
        let pols = self.effective_policies(principal);
        let refs: Vec<&Policy> = pols.iter().map(|p| p.as_ref()).collect();
        iam_policies::simulate(&refs, action, resource, &ctx)
    }

    /// Production hot-path policy evaluation. Returns `true` on Allow
    /// / AdminBypass, `false` on Deny / DefaultDeny.
    ///
    /// This entry point is **strict**: it never consults the
    /// [`PolicyEnforcementMode`] fallback. Governance APIs that gate
    /// admin-tier mutations (managed-config writes, registry
    /// supersedes, managed-policy lifecycle) call this so they cannot
    /// accidentally pick up the lenient `LegacyRbac` posture. Runtime
    /// hot-path callers that should respect the mode call
    /// [`AuthStore::check_policy_authz_with_role`] instead.
    pub fn check_policy_authz(
        &self,
        principal: &UserId,
        action: &str,
        resource: &ResourceRef,
        ctx: &EvalContext,
    ) -> bool {
        let pols = self.effective_policies(principal);
        let refs: Vec<&Policy> = pols.iter().map(|p| p.as_ref()).collect();
        let decision = iam_policies::evaluate(&refs, action, resource, ctx);
        matches!(
            decision,
            iam_policies::Decision::Allow { .. } | iam_policies::Decision::AdminBypass
        )
    }

    /// Mode-aware policy evaluation for runtime SQL/HTTP/wire surfaces.
    ///
    /// Returns `true` on `Allow`/`AdminBypass`, `false` on an explicit
    /// `Deny`. On `DefaultDeny` (no statement matched) the result
    /// depends on the active [`PolicyEnforcementMode`]:
    ///
    /// * `LegacyRbac` — defer to
    ///   [`legacy_rbac_decision`][super::enforcement_mode::legacy_rbac_decision]
    ///   using the caller's `role`. This preserves the pre-#712
    ///   behaviour where a principal with no attached policy is gated
    ///   only by their role.
    /// * `PolicyOnly` — return `false`. A principal needs an explicit
    ///   matching `Allow` to be authorized.
    ///
    /// An explicit `Deny` always wins, irrespective of mode and role.
    pub fn check_policy_authz_with_role(
        &self,
        principal: &UserId,
        action: &str,
        resource: &ResourceRef,
        ctx: &EvalContext,
        role: Role,
    ) -> bool {
        use crate::runtime::execution_context::VisitorInsert;
        if VisitorInsert::active() {
            return action == "insert"
                && matches!(resource.kind.as_str(), "collection" | "table")
                && VisitorInsert::permits(&resource.name)
                && self.check_policy_authz(principal, action, resource, ctx);
        }
        let pols = self.effective_policies(principal);
        let refs: Vec<&Policy> = pols.iter().map(|p| p.as_ref()).collect();
        let decision = iam_policies::evaluate(&refs, action, resource, ctx);
        match decision {
            iam_policies::Decision::Allow { .. } | iam_policies::Decision::AdminBypass => true,
            iam_policies::Decision::Deny { .. } => false,
            iam_policies::Decision::DefaultDeny => match self.enforcement_mode() {
                PolicyEnforcementMode::LegacyRbac => legacy_rbac_decision(role, action),
                PolicyEnforcementMode::PolicyOnly => false,
            },
        }
    }

    // -----------------------------------------------------------------
    // PolicyEnforcementMode (#712)
    // -----------------------------------------------------------------

    /// Read the active enforcement mode. Cheap (a single `RwLock` read);
    /// safe to call on the hot path.
    pub fn enforcement_mode(&self) -> PolicyEnforcementMode {
        *self
            .enforcement_mode
            .read()
            .unwrap_or_else(|e| e.into_inner())
    }

    /// Overwrite the active enforcement mode and persist it to the
    /// vault KV so the new value survives a restart. Returns the
    /// previous value so callers logging a transition (e.g. the
    /// boot-time loader, the S5B migration command) can record the
    /// before/after.
    pub fn set_enforcement_mode(&self, mode: PolicyEnforcementMode) -> PolicyEnforcementMode {
        let prev = {
            let mut guard = self
                .enforcement_mode
                .write()
                .unwrap_or_else(|e| e.into_inner());
            let prev = *guard;
            *guard = mode;
            prev
        };
        self.vault_kv_set(
            "red.config.policy.enforcement_mode".to_string(),
            mode.as_str().to_string(),
        );
        prev
    }

    /// Claim the "emit the one-time legacy-RBAC boot warning" token.
    /// Returns `true` on the first call after construction (or after a
    /// process restart) **iff** the active mode is `LegacyRbac`;
    /// returns `false` on every subsequent call so the boot path can
    /// guarantee the warning is logged at most once per boot.
    pub fn take_legacy_rbac_warn_once(&self) -> bool {
        if self.enforcement_mode() != PolicyEnforcementMode::LegacyRbac {
            return false;
        }
        !self
            .legacy_rbac_boot_warn_emitted
            .swap(true, Ordering::AcqRel)
    }

    /// Evaluate a resolved table projection through the column policy
    /// gate. Query paths should pass already-resolved column names; this
    /// helper intentionally does not parse SQL projection syntax.
    pub fn check_column_projection_authz(
        &self,
        principal: &UserId,
        request: &ColumnAccessRequest,
        ctx: &EvalContext,
    ) -> ColumnPolicyOutcome {
        let pols = self.effective_policies(principal);
        let refs: Vec<&Policy> = pols.iter().map(|p| p.as_ref()).collect();
        ColumnPolicyGate::new(&refs).evaluate(request, ctx)
    }

    fn invalidate_iam_cache(&self, uid: Option<&UserId>) {
        if let Ok(mut cache) = self.iam_effective_cache.write() {
            match uid {
                Some(u) => {
                    cache.remove(u);
                }
                None => cache.clear(),
            }
        }
    }

    /// Drop every effective-policy cache entry. Called from execution
    /// paths that mutate policies/attachments without knowing which
    /// users will be affected.
    pub fn invalidate_all_iam_cache(&self) {
        self.invalidate_iam_cache(None);
    }

    // -----------------------------------------------------------------
    // IAM persistence — vault_kv backed under `red.iam.*` keys
    // -----------------------------------------------------------------

    fn parse_kv_json_object(
        &self,
        key: &str,
    ) -> Option<crate::serde_json::Map<String, crate::serde_json::Value>> {
        let blob = self.vault_kv_get(key)?;
        match crate::serde_json::from_str::<crate::serde_json::Value>(&blob) {
            Ok(crate::serde_json::Value::Object(obj)) => Some(obj),
            _ => None,
        }
    }

    /// Reload IAM state (policies + attachments) from the vault KV.
    /// Replaces the legacy `rehydrate_acl` reader — pre-1.0 we drop
    /// the old `red.acl.*` blob format entirely.
    pub fn rehydrate_iam(&self) {
        let mut enabled = self
            .vault_kv_get("red.iam.enabled")
            .map(|v| v == "true")
            .unwrap_or(false);
        if let Some(obj) = self.parse_kv_json_object("red.iam.policies") {
            let map: HashMap<String, Arc<Policy>> = obj
                .into_iter()
                .filter_map(|(id, body)| {
                    Policy::from_json_str(&body.to_string_compact())
                        .ok()
                        .map(|p| (id, Arc::new(p)))
                })
                .collect();
            if !map.is_empty() {
                enabled = true;
            }
            *rw_write(&self.policies) = map;
        }
        fn decode_attachments<K: Eq + std::hash::Hash>(
            obj: crate::serde_json::Map<String, crate::serde_json::Value>,
            decode_key: impl Fn(String) -> Option<K>,
        ) -> HashMap<K, Vec<String>> {
            obj.into_iter()
                .filter_map(|(k, v)| {
                    let key = decode_key(k)?;
                    let ids = v
                        .as_array()?
                        .iter()
                        .filter_map(|s| s.as_str().map(str::to_string))
                        .collect();
                    Some((key, ids))
                })
                .collect()
        }
        if let Some(obj) = self.parse_kv_json_object("red.iam.attachments.users") {
            *rw_write(&self.user_attachments) = decode_attachments(obj, |k| decode_uid(&k));
        }
        if let Some(obj) = self.parse_kv_json_object("red.iam.attachments.groups") {
            *rw_write(&self.group_attachments) = decode_attachments(obj, Some);
        }
        self.iam_authorization_enabled
            .store(enabled, Ordering::Release);
        self.invalidate_iam_cache(None);

        // #712 / S5A: load persisted enforcement mode, if any. Absence
        // of the key means an existing install upgrading past #712 —
        // stay on the lenient default written at construction time.
        if let Some(mode) = self
            .vault_kv_get("red.config.policy.enforcement_mode")
            .and_then(|stored| PolicyEnforcementMode::parse(&stored))
        {
            *rw_write(&self.enforcement_mode) = mode;
        }

        // #712 / S5A: legacy_rbac is a transitional posture; emit one
        // boot-time warning so operators see the migration nudge in
        // their logs.
        if self.take_legacy_rbac_warn_once() {
            tracing::warn!(
                target: "reddb::auth::enforcement_mode",
                mode = "legacy_rbac",
                hard_version = crate::auth::enforcement_mode::POLICY_ONLY_HARD_VERSION,
                "policy enforcement_mode=legacy_rbac (transitional). Run \
                 `MIGRATE POLICY MODE TO 'policy_only'` (next slice S5B) \
                 before {} to flip this install over to the strict posture.",
                crate::auth::enforcement_mode::POLICY_ONLY_HARD_VERSION,
            );
        }
    }

    /// Snapshot policies + attachments into the vault KV. Called
    /// after every mutation.
    fn persist_iam_to_kv(&self) {
        let enabled = if self.iam_authorization_enabled() {
            "true"
        } else {
            "false"
        };
        self.vault_kv_set("red.iam.enabled".to_string(), enabled.to_string());

        // Policies: `{ "<id>": <policy_json>, ... }`
        let policies_obj = {
            let map = rw_read(&self.policies);
            let mut obj = crate::serde_json::Map::new();
            for (id, p) in map.iter() {
                if let Ok(v) =
                    crate::serde_json::from_str::<crate::serde_json::Value>(&p.to_json_string())
                {
                    obj.insert(id.clone(), v);
                }
            }
            crate::serde_json::Value::Object(obj).to_string_compact()
        };
        self.vault_kv_set("red.iam.policies".to_string(), policies_obj);

        fn encode_attachments<K>(
            lock: &RwLock<HashMap<K, Vec<String>>>,
            encode_key: impl Fn(&K) -> String,
        ) -> String {
            let map = rw_read(lock);
            let mut obj = crate::serde_json::Map::new();
            for (k, ids) in map.iter() {
                let arr = crate::serde_json::Value::Array(
                    ids.iter()
                        .map(|s| crate::serde_json::Value::String(s.clone()))
                        .collect(),
                );
                obj.insert(encode_key(k), arr);
            }
            crate::serde_json::Value::Object(obj).to_string_compact()
        }
        self.vault_kv_set(
            "red.iam.attachments.users".to_string(),
            encode_attachments(&self.user_attachments, encode_uid),
        );
        self.vault_kv_set(
            "red.iam.attachments.groups".to_string(),
            encode_attachments(&self.group_attachments, Clone::clone),
        );
    }
}

fn synthetic_grant_matches(policy: &Policy, resource: &Resource, actions: &[Action]) -> bool {
    policy.statements.iter().any(|st| {
        st.effect == crate::auth::policies::Effect::Allow
            && st.condition.is_none()
            && grant_actions_overlap(&st.actions, actions)
            && grant_resource_matches(&st.resources, resource)
    })
}

fn grant_actions_overlap(
    patterns: &[crate::auth::policies::ActionPattern],
    actions: &[Action],
) -> bool {
    if actions.contains(&Action::All) {
        return true;
    }
    patterns.iter().any(|pat| match pat {
        crate::auth::policies::ActionPattern::Wildcard => true,
        crate::auth::policies::ActionPattern::Exact(s) => {
            actions.iter().any(|a| s.eq_ignore_ascii_case(a.as_str()))
        }
        crate::auth::policies::ActionPattern::Prefix(_) => false,
    })
}

fn grant_resource_matches(
    patterns: &[crate::auth::policies::ResourcePattern],
    resource: &Resource,
) -> bool {
    let expected = grant_resource_pattern(resource);
    patterns.iter().any(|pat| pat == &expected)
}

fn grant_resource_pattern(resource: &Resource) -> crate::auth::policies::ResourcePattern {
    use crate::auth::policies::ResourcePattern;

    match resource {
        Resource::Database => ResourcePattern::Glob("table:*".to_string()),
        Resource::Schema(s) => ResourcePattern::Glob(format!("table:{s}.*")),
        Resource::Table { schema, table } => ResourcePattern::Exact {
            kind: "table".to_string(),
            name: match schema {
                Some(s) => format!("{s}.{table}"),
                None => table.clone(),
            },
        },
        Resource::Function { schema, name } => ResourcePattern::Exact {
            kind: "function".to_string(),
            name: match schema {
                Some(s) => format!("{s}.{name}"),
                None => name.clone(),
            },
        },
    }
}

// ===========================================================================
// ACL serialization helpers — line-oriented, human-readable so an
// operator inspecting the vault dump can spot misconfigurations.
//
// Format (one record per line):
//   GRANT|<resource>|<actions_csv>|<with_grant_option>|<tenant_or_*>|<granted_by>|<granted_at>
//   ATTR|<valid_until>|<connection_limit>|<search_path>
//
// Resources are encoded as:
//   db                          → Database
//   schema:<name>               → Schema(name)
//   table:<schema_or_*>:<name>  → Table { schema, table }
//   func:<schema_or_*>:<name>   → Function { schema, name }
// ===========================================================================

fn encode_uid(uid: &UserId) -> String {
    match &uid.tenant {
        Some(t) => format!("{}/{}", t, uid.username),
        None => format!("*/{}", uid.username),
    }
}

fn decode_uid(s: &str) -> Option<UserId> {
    let (tenant, username) = s.split_once('/')?;
    Some(if tenant == "*" {
        UserId::platform(username)
    } else {
        UserId::scoped(tenant, username)
    })
}

fn encode_resource(r: &Resource) -> String {
    match r {
        Resource::Database => "db".into(),
        Resource::Schema(s) => format!("schema:{}", s),
        Resource::Table { schema, table } => {
            format!("table:{}:{}", schema.as_deref().unwrap_or("*"), table)
        }
        Resource::Function { schema, name } => {
            format!("func:{}:{}", schema.as_deref().unwrap_or("*"), name)
        }
    }
}

fn non_wildcard(s: &str) -> Option<&str> {
    (s != "*").then_some(s)
}

fn decode_resource(s: &str) -> Option<Resource> {
    if s == "db" {
        return Some(Resource::Database);
    }
    if let Some(rest) = s.strip_prefix("schema:") {
        return Some(Resource::Schema(rest.to_string()));
    }
    if let Some(rest) = s.strip_prefix("table:") {
        let (schema, table) = rest.split_once(':')?;
        return Some(Resource::Table {
            schema: non_wildcard(schema).map(str::to_string),
            table: table.to_string(),
        });
    }
    if let Some(rest) = s.strip_prefix("func:") {
        let (schema, name) = rest.split_once(':')?;
        return Some(Resource::Function {
            schema: non_wildcard(schema).map(str::to_string),
            name: name.to_string(),
        });
    }
    None
}

fn encode_grants_blob(grants: &[Grant]) -> String {
    let mut out = String::new();
    for g in grants {
        let actions: Vec<&str> = g.actions.iter().map(|a| a.as_str()).collect();
        out.push_str(&format!(
            "GRANT|{}|{}|{}|{}|{}|{}\n",
            encode_resource(&g.resource),
            actions.join(","),
            g.with_grant_option,
            g.tenant.as_deref().unwrap_or("*"),
            g.granted_by,
            g.granted_at,
        ));
    }
    out
}

fn decode_grants_blob(s: &str) -> Option<Vec<Grant>> {
    let mut out = Vec::new();
    for line in s.lines() {
        if line.is_empty() {
            continue;
        }
        let parts: Vec<&str> = line.split('|').collect();
        if parts.len() != 7 || parts[0] != "GRANT" {
            return None;
        }
        let resource = decode_resource(parts[1])?;
        let mut actions = std::collections::BTreeSet::new();
        for token in parts[2].split(',') {
            if let Some(a) = Action::from_keyword(token) {
                actions.insert(a);
            }
        }
        let with_grant_option = parts[3] == "true";
        let tenant = if parts[4] == "*" {
            None
        } else {
            Some(parts[4].to_string())
        };
        let granted_by = parts[5].to_string();
        let granted_at: u128 = parts[6].parse().unwrap_or(0);
        out.push(Grant {
            // Principal field is reconstructed by the loader from the
            // storage-key prefix; default to `Public` here.
            principal: GrantPrincipal::Public,
            resource,
            actions,
            with_grant_option,
            granted_by,
            granted_at,
            tenant,
            columns: None,
        });
    }
    Some(out)
}

fn encode_attrs_blob(a: &UserAttributes) -> String {
    let valid = a.valid_until.map_or_else(|| "*".into(), |t| t.to_string());
    let limit = a
        .connection_limit
        .map_or_else(|| "*".into(), |l| l.to_string());
    let path = a.search_path.as_deref().unwrap_or("*");
    let groups = if a.groups.is_empty() {
        "*".to_string()
    } else {
        a.groups.join(",")
    };
    format!("ATTR|{}|{}|{}|{}\n", valid, limit, path, groups)
}

fn decode_attrs_blob(s: &str) -> Option<UserAttributes> {
    let parts: Vec<&str> = s.lines().next()?.split('|').collect();
    if !(parts.len() == 4 || parts.len() == 5) || parts[0] != "ATTR" {
        return None;
    }
    let groups = parts
        .get(4)
        .copied()
        .and_then(non_wildcard)
        .map(|g| {
            g.split(',')
                .filter(|s| !s.is_empty())
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default();
    Some(UserAttributes {
        valid_until: non_wildcard(parts[1]).and_then(|v| v.parse().ok()),
        connection_limit: non_wildcard(parts[2]).and_then(|v| v.parse().ok()),
        search_path: non_wildcard(parts[3]).map(str::to_string),
        groups,
    })
}

// ===========================================================================
// Password hashing
// ===========================================================================

/// Derive a SCRAM-SHA-256 verifier for a fresh user / password
/// rotation. Salt is 16 random bytes; iter is the engine default
/// (`scram::DEFAULT_ITER`). Stored alongside the Argon2 password
/// hash so HTTP login + v2 SCRAM can both authenticate the same
/// user.
fn make_scram_verifier(password: &str) -> crate::auth::scram::ScramVerifier {
    let salt = random_bytes(16);
    crate::auth::scram::ScramVerifier::from_password(
        password,
        salt,
        crate::auth::scram::DEFAULT_ITER,
    )
}

/// Argon2id cost parameters for password hashing, at the OWASP floor
/// (19 MiB, t=2, p=1). The previous in-tree KDF ran at 4 MiB / t=3, which
/// is below that floor; the parameters are encoded in the PHC string so
/// they can be raised again without another format change.
const PASSWORD_M_COST_KIB: u32 = 19 * 1024;
const PASSWORD_T_COST: u32 = 2;
const PASSWORD_P_COST: u32 = 1;
const PASSWORD_TAG_LEN: usize = 32;

static DUMMY_PASSWORD_HASH: OnceLock<String> = OnceLock::new();

/// Longest username a password login accepts.
pub(crate) const MAX_LOGIN_USERNAME_BYTES: usize = 256;
/// Longest tenant id a password login accepts.
pub(crate) const MAX_LOGIN_TENANT_BYTES: usize = 128;

fn dummy_password_hash() -> &'static str {
    DUMMY_PASSWORD_HASH
        .get_or_init(|| hash_password("reddb-invalid-login-dummy"))
        .as_str()
}

fn password_hasher() -> argon2::Argon2<'static> {
    let params = argon2::Params::new(
        PASSWORD_M_COST_KIB,
        PASSWORD_T_COST,
        PASSWORD_P_COST,
        Some(PASSWORD_TAG_LEN),
    )
    .expect("Argon2id parameters are constant and valid");
    argon2::Argon2::new(argon2::Algorithm::Argon2id, argon2::Version::V0x13, params)
}

/// Hash a password with Argon2id (RFC 9106) via the RustCrypto `argon2`
/// crate, encoded as a PHC string:
/// `$argon2id$v=19$m=19456,t=2,p=1$<salt_b64>$<hash_b64>`.
///
/// The previous in-tree implementation was not RFC 9106 — its `G` mixing
/// function added the block indices where the specification calls for the
/// `2·lo32(a)·lo32(b)` term, and its compression function was ad hoc — so
/// its memory-hardness was unknown. Hashes in the old
/// `argon2id$<salt_hex>$<hash_hex>` form still verify (see
/// [`verify_password`]) and are transparently upgraded on the owner's next
/// successful login.
pub(crate) fn hash_password(password: &str) -> String {
    use argon2::PasswordHasher;
    // The salt comes from the OS CSPRNG inside the hasher and, like
    // `random_bytes`, fails closed rather than degrading.
    password_hasher()
        .hash_password(password.as_bytes())
        .expect("Argon2id hashing cannot fail for valid parameters and a working CSPRNG")
        .to_string()
}

/// Whether `stored_hash` was produced by the retired in-tree KDF and should
/// be re-hashed the next time its owner authenticates.
pub(crate) fn password_hash_needs_upgrade(stored_hash: &str) -> bool {
    stored_hash.starts_with("argon2id$")
}

/// Verify a password against either encoding: the current PHC string, or a
/// legacy `argon2id$<salt_hex>$<hash_hex>` produced by the retired in-tree
/// KDF. Legacy hashes stay verifiable so an upgrade does not lock every
/// account out; [`password_hash_needs_upgrade`] drives the rehash.
pub(crate) fn verify_password(password: &str, stored_hash: &str) -> bool {
    if let Some(rest) = stored_hash.strip_prefix("argon2id$") {
        return verify_legacy_password(password, rest);
    }
    use argon2::{PasswordHash, PasswordVerifier};
    let Ok(parsed) = stored_hash.parse::<PasswordHash>() else {
        return false;
    };
    password_hasher()
        .verify_password(password.as_bytes(), &parsed)
        .is_ok()
}

/// Verify against the retired in-tree KDF, whose stored form is
/// `<salt_hex>$<hash_hex>` (the `argon2id$` prefix is already stripped).
fn verify_legacy_password(password: &str, salt_and_hash: &str) -> bool {
    let Some((salt_hex, hash_hex)) = salt_and_hash.split_once('$') else {
        return false;
    };
    let (Ok(salt), Ok(expected)) = (hex::decode(salt_hex), hex::decode(hash_hex)) else {
        return false;
    };
    let computed = derive_key(password.as_bytes(), &salt, &auth_argon2_params());
    constant_time_eq(&computed, &expected)
}

/// Constant-time byte comparison — one implementation for the crate.
fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    crate::crypto::constant_time_eq(a, b)
}

// ===========================================================================
// Token generation
// ===========================================================================

fn generate_session_token() -> String {
    format!("rs_{}", hex::encode(random_bytes(32)))
}

fn generate_api_key() -> String {
    format!("rk_{}", hex::encode(random_bytes(32)))
}

/// Generate `n` random bytes and return as a hex string.
fn random_hex(n: usize) -> String {
    hex::encode(random_bytes(n))
}

/// Generate `n` cryptographically random bytes using the OS CSPRNG,
/// then mix with SHA-256 for domain separation.
pub(crate) fn random_bytes(n: usize) -> Vec<u8> {
    let mut buf = vec![0u8; n.max(32)];
    // Fail closed: these bytes become session tokens, API keys, salts and
    // AES-GCM nonces. A predictable fallback (the old time-derived seed)
    // is strictly worse than refusing the operation.
    if let Err(err) = os_random::fill_bytes(&mut buf) {
        panic!("OS CSPRNG unavailable; refusing to generate credential material: {err}");
    }
    // SHA-256 mix to ensure uniform distribution.
    let digest = sha256(&buf);
    if n <= 32 {
        digest[..n].to_vec()
    } else {
        // Chain SHA-256 for longer outputs (unusual but supported).
        let mut out = Vec::with_capacity(n);
        let mut prev = digest;
        while out.len() < n {
            out.extend_from_slice(&prev[..std::cmp::min(32, n - out.len())]);
            prev = sha256(&prev);
        }
        out
    }
}

// ===========================================================================
// Helpers
// ===========================================================================

fn lock_err<T>(_: T) -> AuthError {
    AuthError::Internal("lock poisoned".to_string())
}

// ===========================================================================
// Tests
// ===========================================================================

#[cfg(test)]
mod tests {
    use super::*;

    fn test_config() -> AuthConfig {
        AuthConfig {
            enabled: true,
            session_ttl_secs: 60,
            require_auth: true,
            auto_encrypt_storage: false,
            vault_enabled: false,
            cert: Default::default(),
            oauth: Default::default(),
        }
    }

    fn test_store() -> AuthStore {
        AuthStore::new(test_config())
    }

    fn put_policy_json(store: &AuthStore, json: &str) {
        store
            .put_policy(Policy::from_json_str(json).unwrap())
            .unwrap();
    }

    fn attach_user_policy_json(store: &AuthStore, uid: &UserId, id: &str, json: &str) {
        put_policy_json(store, json);
        store
            .attach_policy(PrincipalRef::User(uid.clone()), id)
            .unwrap();
    }

    #[test]
    fn test_create_and_list_users() {
        let store = test_store();
        store.create_user("alice", "pass1", Role::Admin).unwrap();
        store.create_user("bob", "pass2", Role::Read).unwrap();
        let users = store.list_users();
        assert_eq!(users.len(), 2);
        // Password hashes should be redacted.
        for u in &users {
            assert!(u.password_hash.is_empty());
        }
    }

    #[test]
    fn test_create_duplicate_user() {
        let store = test_store();
        store.create_user("alice", "pass", Role::Admin).unwrap();
        let err = store.create_user("alice", "pass2", Role::Read).unwrap_err();
        assert!(matches!(err, AuthError::UserExists(_)));
    }

    struct RecordingLedger(std::sync::Mutex<Vec<(String, String)>>);

    impl crate::runtime::control_events::ControlEventLedger for RecordingLedger {
        fn emit(
            &self,
            _ctx: &ControlEventCtx<'_>,
            event: ControlEvent,
        ) -> Result<
            crate::runtime::control_events::EventId,
            crate::runtime::control_events::ControlEventError,
        > {
            self.0.lock().unwrap().push((
                event.kind.as_str().to_string(),
                event.outcome.as_str().to_string(),
            ));
            Ok(crate::runtime::control_events::EventId("evt".to_string()))
        }
    }

    fn attach_recording_ledger(store: &AuthStore) -> Arc<RecordingLedger> {
        let ledger = Arc::new(RecordingLedger(std::sync::Mutex::new(Vec::new())));
        store.configure_control_events(
            ledger.clone(),
            crate::runtime::control_events::ControlEventConfig::default(),
        );
        ledger
    }

    #[test]
    fn logins_land_in_the_control_event_ledger() {
        let store = test_store();
        store.create_user("dave", "pw", Role::Read).unwrap();
        let ledger = attach_recording_ledger(&store);
        store.authenticate("dave", "pw").expect("login");
        store
            .authenticate("dave", "nope")
            .expect_err("bad password");
        store
            .authenticate("nobody", "pw")
            .expect_err("unknown user");
        let seen = ledger.0.lock().unwrap().clone();
        let allowed = Outcome::Allowed.as_str().to_string();
        let denied = Outcome::Denied.as_str().to_string();
        assert!(
            seen.contains(&("auth.login".to_string(), allowed)),
            "success not recorded: {seen:?}"
        );
        assert_eq!(
            seen.iter()
                .filter(|(k, o)| k == "auth.login_failed" && *o == denied)
                .count(),
            2,
            "both refusals must be recorded: {seen:?}"
        );
    }

    #[test]
    fn api_keys_are_hashed_at_rest_and_expire() {
        let store = test_store();
        store.create_user("erin", "pw", Role::Write).unwrap();
        let key = store
            .create_api_key_in_tenant_expiring(None, "erin", "ci", Role::Read, Some(now_ms() + 60))
            .unwrap();
        assert!(key.key.starts_with("rk_"));
        let stored = store
            .users
            .read()
            .unwrap()
            .get(&UserId::from_parts(None, "erin"))
            .unwrap()
            .api_keys[0]
            .clone();
        assert!(stored.key.starts_with("rkh_"), "{}", stored.key);
        assert_ne!(stored.key, key.key, "the secret must not be stored");
        assert_eq!(stored.key, api_key_credential_id(&key.key));
        assert!(store.validate_token(&key.key).is_some());
        std::thread::sleep(std::time::Duration::from_millis(80));
        assert!(
            store.validate_token(&key.key).is_none(),
            "an expired key must not validate"
        );
        // Revocation accepts the stored id as well as the secret.
        store.revoke_api_key(&stored.key).unwrap();
        assert!(store.revoke_api_key(&key.key).is_err());
    }

    #[test]
    fn revoke_is_clamped_to_the_granter_tenant() {
        use crate::auth::privileges::{Action, GrantPrincipal, Resource};
        let store = test_store();
        let acme_admin = UserId::from_parts(Some("acme"), "adm");
        let globex_user = UserId::from_parts(Some("globex"), "u");
        let orders = Resource::table_from_name("orders");
        let err = store
            .revoke(
                &acme_admin,
                Role::Admin,
                &GrantPrincipal::User(globex_user.clone()),
                &orders,
                &[Action::Select],
            )
            .expect_err("a tenant admin must not touch another tenant's grants");
        assert!(err.to_string().contains("cross-tenant"), "{err}");
        // Platform admin may.
        store
            .revoke(
                &UserId::from_parts(None, "platform"),
                Role::Admin,
                &GrantPrincipal::User(globex_user),
                &orders,
                &[Action::Select],
            )
            .expect("platform admin revokes anywhere");
    }

    #[test]
    fn role_change_revokes_sessions_minted_under_the_old_role() {
        let store = test_store();
        store.create_user("carol", "pw", Role::Write).unwrap();
        let session = store.authenticate("carol", "pw").unwrap();
        assert!(store.validate_token(&session.token).is_some());
        store.change_role("carol", Role::Read).unwrap();
        assert!(
            store.validate_token(&session.token).is_none(),
            "a demotion must not keep riding on the old session"
        );
    }

    #[test]
    fn test_authenticate_and_validate() {
        let store = test_store();
        store.create_user("alice", "secret", Role::Write).unwrap();
        let session = store.authenticate("alice", "secret").unwrap();
        assert!(session.token.starts_with("rs_"));
        let (username, role) = store.validate_token(&session.token).unwrap();
        assert_eq!((username.as_str(), role), ("alice", Role::Write));
    }

    #[test]
    fn test_authenticate_wrong_password() {
        let store = test_store();
        store.create_user("alice", "secret", Role::Read).unwrap();
        assert!(matches!(
            store.authenticate("alice", "wrong"),
            Err(AuthError::InvalidCredentials)
        ));
    }

    #[test]
    fn unknown_disabled_and_wrong_password_logins_share_the_public_error() {
        let store = test_store();
        store.create_user("alice", "secret", Role::Read).unwrap();
        store.create_user("disabled", "secret", Role::Read).unwrap();
        store
            .set_user_enabled(&UserId::platform("disabled"), false)
            .unwrap();
        for result in [
            store.authenticate("unknown", "secret"),
            store.authenticate("alice", "wrong"),
            store.authenticate("disabled", "secret"),
        ] {
            assert!(matches!(result, Err(AuthError::InvalidCredentials)));
        }
    }

    #[test]
    fn test_api_key_lifecycle() {
        let store = test_store();
        store.create_user("alice", "pass", Role::Admin).unwrap();
        let key = store
            .create_api_key("alice", "ci-token", Role::Write)
            .unwrap();
        assert!(key.key.starts_with("rk_"));
        let (username, role) = store.validate_token(&key.key).unwrap();
        assert_eq!((username.as_str(), role), ("alice", Role::Write));
        store.revoke_api_key(&key.key).unwrap();
        assert!(store.validate_token(&key.key).is_none());
    }

    #[test]
    fn test_api_key_role_exceeded() {
        let store = test_store();
        store.create_user("bob", "pass", Role::Read).unwrap();
        assert!(matches!(
            store.create_api_key("bob", "escalate", Role::Admin),
            Err(AuthError::RoleExceeded { .. })
        ));
    }

    #[test]
    fn test_change_password() {
        let store = test_store();
        store.create_user("alice", "old", Role::Write).unwrap();
        store.change_password("alice", "old", "new").unwrap();
        assert!(store.authenticate("alice", "old").is_err());
        assert!(store.authenticate("alice", "new").is_ok());
    }

    #[test]
    fn test_change_role() {
        let store = test_store();
        store.create_user("alice", "pass", Role::Admin).unwrap();
        store.create_api_key("alice", "key1", Role::Admin).unwrap();
        store.change_role("alice", Role::Read).unwrap();
        let users = store.list_users();
        let alice = users.iter().find(|u| u.username == "alice").unwrap();
        assert_eq!(alice.role, Role::Read);
        assert_eq!(alice.api_keys[0].role, Role::Read);
    }

    #[test]
    fn test_admin_user_mutations_are_policy_controlled_not_flag_guarded() {
        let store = test_store();
        store
            .create_admin_user("system", "pass", Role::Admin, None)
            .unwrap();
        let uid = UserId::platform("system");
        store.change_password("system", "pass", "new").unwrap();
        store.change_role("system", Role::Read).unwrap();
        store.set_user_enabled(&uid, false).unwrap();
        let key = store
            .create_api_key("system", "rotation", Role::Read)
            .unwrap();
        // Disabled account's credentials (API keys included) must stop validating.
        assert!(store.validate_token(&key.key).is_none());
        store.set_user_enabled(&uid, true).unwrap();
        assert!(store.validate_token(&key.key).is_some());
        store.revoke_api_key(&key.key).unwrap();
        assert!(store.validate_token(&key.key).is_none());
        store.delete_user("system").unwrap();
    }

    #[test]
    fn test_user_lifecycle_deny_policy_blocks_cloud_admin_deletion() {
        let store = test_store();
        store
            .create_user("cloud-admin", "pass", Role::Admin)
            .unwrap();
        store
            .create_user("customer-admin", "pass", Role::Admin)
            .unwrap();
        let customer = UserId::platform("customer-admin");
        attach_user_policy_json(
            &store,
            &customer,
            "customer-admin-allow-all",
            r#"{"id":"customer-admin-allow-all","version":1,"statements":[{"effect":"allow","actions":["*"],"resources":["*"]}]}"#,
        );
        attach_user_policy_json(
            &store,
            &customer,
            "cloud-admin-protection",
            r#"{"id":"cloud-admin-protection","version":1,"statements":[{"effect":"deny","actions":["user:delete","user:disable","user:password:change","user:role:update"],"resources":["user:cloud-admin"]}]}"#,
        );
        let cloud_admin = UserId::platform("cloud-admin");
        for action in [
            "user:delete",
            "user:disable",
            "user:password:change",
            "user:role:update",
        ] {
            assert!(!store.check_user_lifecycle_authz(
                &customer,
                Role::Admin,
                action,
                &cloud_admin
            ));
        }
        let another_user = UserId::platform("someone-else");
        assert!(store.check_user_lifecycle_authz(
            &customer,
            Role::Admin,
            "user:delete",
            &another_user
        ));
    }

    #[test]
    fn admin_user_lifecycle_keeps_role_baseline_in_policy_only_mode() {
        let store = test_store();
        store.set_enforcement_mode(PolicyEnforcementMode::PolicyOnly);
        store.create_user("admin", "pass", Role::Admin).unwrap();
        store.create_user("alice", "pass", Role::Read).unwrap();
        assert!(store.check_user_lifecycle_authz(
            &UserId::platform("admin"),
            Role::Admin,
            "user:update",
            &UserId::platform("alice"),
        ));
    }

    #[test]
    fn test_regular_user_mutations_still_work() {
        let store = test_store();
        store.create_user("alice", "old", Role::Admin).unwrap();
        let uid = UserId::platform("alice");
        store.set_user_enabled(&uid, false).unwrap();
        assert!(matches!(
            store.authenticate("alice", "old"),
            Err(AuthError::InvalidCredentials)
        ));
        store.set_user_enabled(&uid, true).unwrap();
        store.change_password("alice", "old", "new").unwrap();
        store.change_role("alice", Role::Read).unwrap();
        store.delete_user("alice").unwrap();
        assert!(matches!(
            store.authenticate("alice", "new"),
            Err(AuthError::InvalidCredentials)
        ));
    }

    #[test]
    fn test_delete_user() {
        let store = test_store();
        store.create_user("alice", "pass", Role::Admin).unwrap();
        let key = store.create_api_key("alice", "key1", Role::Read).unwrap();
        let session = store.authenticate("alice", "pass").unwrap();
        store.delete_user("alice").unwrap();
        assert!(store.validate_token(&key.key).is_none());
        assert!(store.validate_token(&session.token).is_none());
        assert!(store.list_users().is_empty());
    }

    #[test]
    fn test_revoke_session() {
        let store = test_store();
        store.create_user("alice", "pass", Role::Read).unwrap();
        let session = store.authenticate("alice", "pass").unwrap();
        store.revoke_session(&session.token).unwrap();
        assert!(store.validate_token(&session.token).is_none());
    }

    #[test]
    fn test_password_hash_format() {
        let hash = hash_password("test");
        assert!(
            hash.starts_with("$argon2id$v=19$"),
            "expected PHC Argon2id hash, got: {hash}"
        );
        assert!(
            hash.contains(&format!(
                "m={PASSWORD_M_COST_KIB},t={PASSWORD_T_COST},p={PASSWORD_P_COST}"
            )),
            "the PHC string must carry the cost parameters: {hash}"
        );
        assert!(verify_password("test", &hash));
        assert!(!verify_password("wrong", &hash));
        assert!(
            !password_hash_needs_upgrade(&hash),
            "fresh hash must not need upgrade"
        );
    }

    #[test]
    fn legacy_password_hashes_still_verify_and_upgrade_on_login() {
        let legacy = {
            let salt = random_bytes(16);
            let hash = derive_key(b"hunter2", &salt, &auth_argon2_params());
            format!("argon2id${}${}", hex::encode(&salt), hex::encode(&hash))
        };
        assert!(verify_password("hunter2", &legacy));
        assert!(!verify_password("wrong", &legacy));
        assert!(password_hash_needs_upgrade(&legacy));

        let store = test_store();
        store
            .create_user("erin", "placeholder", Role::Write)
            .unwrap();
        store
            .users
            .write()
            .unwrap()
            .get_mut(&UserId::platform("erin"))
            .unwrap()
            .password_hash = legacy;
        store
            .authenticate("erin", "hunter2")
            .expect("a legacy hash must still authenticate");
        let stored = store
            .users
            .read()
            .unwrap()
            .get(&UserId::platform("erin"))
            .unwrap()
            .password_hash
            .clone();
        assert!(
            stored.starts_with("$argon2id$v=19$"),
            "login must upgrade stored hash, got: {stored}"
        );
        assert!(store.authenticate("erin", "hunter2").is_ok());
    }

    #[test]
    fn test_constant_time_eq() {
        assert!(constant_time_eq(b"hello", b"hello"));
        assert!(!constant_time_eq(b"hello", b"world"));
        assert!(!constant_time_eq(b"short", b"longer"));
    }

    #[test]
    fn test_bootstrap_seals_permanently() {
        let store = test_store();
        assert!(store.needs_bootstrap() && !store.is_bootstrapped());
        let br = store.bootstrap("admin", "secret").unwrap();
        assert_eq!(
            (br.user.username.as_str(), br.user.role),
            ("admin", Role::Admin)
        );
        assert!(br.api_key.key.starts_with("rk_") && br.certificate.is_none());
        assert!(!store.needs_bootstrap() && store.is_bootstrapped());
        let err = store.bootstrap("admin2", "secret2").unwrap_err();
        assert!(err.to_string().contains("sealed permanently"));
        assert_eq!(store.list_users().len(), 1);
        assert_eq!(store.list_users()[0].username, "admin");
    }

    #[test]
    fn certificate_delivery_failure_precedes_vault_activation() {
        use crate::storage::engine::pager::PagerConfig;
        use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let id = COUNTER.fetch_add(1, AtomicOrdering::Relaxed);
        let directory = std::env::temp_dir().join(format!(
            "reddb-auth-delivery-failure-{}-{id}",
            std::process::id()
        ));
        std::fs::create_dir_all(&directory).expect("temp directory");
        let pager = Arc::new(
            Pager::open(directory.join("test.rdb"), PagerConfig::default()).expect("pager"),
        );
        let mut config = test_config();
        config.vault_enabled = true;
        let store = AuthStore::with_vault_optional_certificate(config, Arc::clone(&pager), None)
            .expect("fresh vault store");
        let error = store
            .bootstrap_with_certificate_delivery("admin", "secret", |_| {
                Err(AuthError::Internal(
                    "simulated delivery failure".to_string(),
                ))
            })
            .expect_err("delivery failure must abort bootstrap");
        assert!(error.to_string().contains("simulated delivery failure"));
        assert!(
            store.needs_bootstrap()
                && store.list_users().is_empty()
                && !Vault::has_saved_state(&pager)
        );
        drop(store);
        drop(pager);
        let _ = std::fs::remove_dir_all(directory);
    }

    #[test]
    fn test_bootstrap_after_manual_user_creation() {
        let store = test_store();
        store.create_user("existing", "pass", Role::Read).unwrap();
        assert!(!store.needs_bootstrap());
    }

    // Tenant scoping
    #[test]
    fn test_same_username_two_tenants_distinct() {
        let store = test_store();
        store
            .create_user_in_tenant(Some("acme"), "alice", "pw-acme", Role::Write)
            .unwrap();
        store
            .create_user_in_tenant(Some("globex"), "alice", "pw-globex", Role::Read)
            .unwrap();
        assert_eq!(store.list_users().len(), 2);
        assert!(store
            .authenticate_in_tenant(Some("acme"), "alice", "pw-acme")
            .is_ok());
        assert!(store
            .authenticate_in_tenant(Some("globex"), "alice", "pw-globex")
            .is_ok());
        assert!(store
            .authenticate_in_tenant(Some("acme"), "alice", "pw-globex")
            .is_err());
        assert!(store
            .authenticate_in_tenant(Some("globex"), "alice", "pw-acme")
            .is_err());
    }

    #[test]
    fn test_session_carries_tenant() {
        let store = test_store();
        store
            .create_user_in_tenant(Some("acme"), "alice", "pw", Role::Admin)
            .unwrap();
        let session = store
            .authenticate_in_tenant(Some("acme"), "alice", "pw")
            .unwrap();
        assert_eq!(session.tenant_id.as_deref(), Some("acme"));
        let (id, role) = store.validate_token_full(&session.token).unwrap();
        assert_eq!(
            (id.tenant.as_deref(), id.username.as_str(), role),
            (Some("acme"), "alice", Role::Admin)
        );
    }

    #[test]
    fn test_platform_user_has_no_tenant() {
        let store = test_store();
        store.create_user("admin", "pw", Role::Admin).unwrap();
        let session = store.authenticate("admin", "pw").unwrap();
        assert!(session.tenant_id.is_none());
        assert!(store
            .validate_token_full(&session.token)
            .unwrap()
            .0
            .tenant
            .is_none());
    }

    #[test]
    fn test_lookup_scram_verifier_global_resolves_platform() {
        let store = test_store();
        store.create_user("admin", "pw", Role::Admin).unwrap();
        store
            .create_user_in_tenant(Some("acme"), "admin", "pw", Role::Admin)
            .unwrap();
        let v = store.lookup_scram_verifier_global("admin").unwrap();
        let v_acme = store
            .lookup_scram_verifier(&UserId::scoped("acme", "admin"))
            .unwrap();
        assert_ne!(v.salt, v_acme.salt);
    }

    #[test]
    fn test_delete_in_tenant_does_not_touch_other_tenant() {
        let store = test_store();
        store
            .create_user_in_tenant(Some("acme"), "alice", "pw", Role::Admin)
            .unwrap();
        store
            .create_user_in_tenant(Some("globex"), "alice", "pw", Role::Admin)
            .unwrap();
        store.delete_user_in_tenant(Some("acme"), "alice").unwrap();
        assert!(store
            .authenticate_in_tenant(Some("globex"), "alice", "pw")
            .is_ok());
        assert!(store
            .authenticate_in_tenant(Some("acme"), "alice", "pw")
            .is_err());
    }

    #[test]
    fn test_user_id_display() {
        assert_eq!(UserId::platform("admin").to_string(), "admin");
        assert_eq!(UserId::scoped("acme", "alice").to_string(), "acme/alice");
    }

    // PolicyEnforcementMode wiring (#712 / S5A)
    fn enforcement_eval_ctx(role: Role) -> EvalContext {
        EvalContext {
            principal_tenant: None,
            current_tenant: None,
            peer_ip: None,
            mfa_present: false,
            now_ms: 1_700_000_000_000,
            principal_is_admin_role: role == Role::Admin,
            principal_is_platform_scoped: true,
        }
    }

    fn install_unrelated_policy(store: &AuthStore) {
        put_policy_json(
            store,
            r#"{"id":"p-unrelated","version":1,"statements":[{"effect":"allow","actions":["select"],"resources":["table:public.other"]}]}"#,
        );
    }

    #[test]
    fn enforcement_mode_default_for_new_store_is_legacy_rbac() {
        assert_eq!(
            test_store().enforcement_mode(),
            PolicyEnforcementMode::LegacyRbac
        );
    }

    #[test]
    fn enforcement_mode_set_round_trips_and_returns_previous() {
        let store = test_store();
        assert_eq!(
            store.set_enforcement_mode(PolicyEnforcementMode::PolicyOnly),
            PolicyEnforcementMode::LegacyRbac
        );
        assert_eq!(store.enforcement_mode(), PolicyEnforcementMode::PolicyOnly);
        assert_eq!(
            store.set_enforcement_mode(PolicyEnforcementMode::LegacyRbac),
            PolicyEnforcementMode::PolicyOnly
        );
    }

    #[test]
    fn policy_only_mode_treats_no_matching_policy_as_deny() {
        let store = test_store();
        store.create_user("alice", "p", Role::Admin).unwrap();
        install_unrelated_policy(&store);
        store.set_enforcement_mode(PolicyEnforcementMode::PolicyOnly);
        assert!(!store.check_policy_authz_with_role(
            &UserId::platform("alice"),
            "select",
            &ResourceRef::new("table", "public.t"),
            &enforcement_eval_ctx(Role::Admin),
            Role::Admin,
        ));
    }

    #[test]
    fn legacy_rbac_mode_falls_back_to_role_decision() {
        let store = test_store();
        store.create_user("alice", "p", Role::Read).unwrap();
        let uid = UserId::platform("alice");
        install_unrelated_policy(&store);
        store.set_enforcement_mode(PolicyEnforcementMode::LegacyRbac);
        let table = ResourceRef::new("table", "public.t");
        for (role, action, expected) in [
            (Role::Read, "select", true),
            (Role::Read, "insert", false),
            (Role::Admin, "insert", true),
        ] {
            assert_eq!(
                store.check_policy_authz_with_role(
                    &uid,
                    action,
                    &table,
                    &enforcement_eval_ctx(role),
                    role
                ),
                expected
            );
        }
    }

    #[test]
    fn explicit_deny_wins_irrespective_of_mode_or_role() {
        let store = test_store();
        store.create_user("alice", "p", Role::Admin).unwrap();
        let uid = UserId::platform("alice");
        attach_user_policy_json(
            &store,
            &uid,
            "p-deny-select",
            r#"{"id":"p-deny-select","version":1,"statements":[{"effect":"deny","actions":["select"],"resources":["table:public.t"]}]}"#,
        );
        let resource = ResourceRef::new("table", "public.t");
        for mode in [
            PolicyEnforcementMode::LegacyRbac,
            PolicyEnforcementMode::PolicyOnly,
        ] {
            store.set_enforcement_mode(mode);
            assert!(
                !store.check_policy_authz_with_role(
                    &uid,
                    "select",
                    &resource,
                    &enforcement_eval_ctx(Role::Admin),
                    Role::Admin
                ),
                "explicit deny must win under mode {mode:?}"
            );
        }
    }

    #[test]
    fn explicit_allow_wins_irrespective_of_mode_or_role() {
        let store = test_store();
        store.create_user("alice", "p", Role::Read).unwrap();
        let uid = UserId::platform("alice");
        attach_user_policy_json(
            &store,
            &uid,
            "p-allow-create",
            r#"{"id":"p-allow-create","version":1,"statements":[{"effect":"allow","actions":["create"],"resources":["table:public.t"]}]}"#,
        );
        store.set_enforcement_mode(PolicyEnforcementMode::PolicyOnly);
        assert!(store.check_policy_authz_with_role(
            &uid,
            "create",
            &ResourceRef::new("table", "public.t"),
            &enforcement_eval_ctx(Role::Read),
            Role::Read,
        ));
    }

    #[test]
    fn take_legacy_rbac_warn_once_is_at_most_once_per_boot() {
        let store = test_store();
        assert!(store.take_legacy_rbac_warn_once());
        for _ in 0..3 {
            assert!(!store.take_legacy_rbac_warn_once());
        }
    }

    #[test]
    fn take_legacy_rbac_warn_once_is_silent_under_policy_only() {
        let store = test_store();
        store.set_enforcement_mode(PolicyEnforcementMode::PolicyOnly);
        assert!(!store.take_legacy_rbac_warn_once());
        store.set_enforcement_mode(PolicyEnforcementMode::LegacyRbac);
        assert!(store.take_legacy_rbac_warn_once());
        assert!(!store.take_legacy_rbac_warn_once());
    }

    #[test]
    fn strict_check_policy_authz_ignores_enforcement_mode() {
        let store = test_store();
        store.create_user("alice", "p", Role::Admin).unwrap();
        install_unrelated_policy(&store);
        store.set_enforcement_mode(PolicyEnforcementMode::LegacyRbac);
        assert!(!store.check_policy_authz(
            &UserId::platform("alice"),
            "select",
            &ResourceRef::new("table", "public.t"),
            &enforcement_eval_ctx(Role::Admin),
        ));
    }

    #[test]
    fn disabling_a_user_invalidates_its_api_keys_and_sessions() {
        let store = test_store();
        store.create_user("carol", "pw", Role::Write).unwrap();
        let key = store
            .create_api_key("carol", "ci", Role::Write)
            .unwrap()
            .key;
        let session = store.authenticate("carol", "pw").unwrap();
        assert!(
            store.validate_token(&key).is_some() && store.validate_token(&session.token).is_some()
        );
        let uid = UserId::platform("carol");
        store.set_user_enabled(&uid, false).unwrap();
        assert!(
            store.validate_token(&key).is_none(),
            "API key must stop working when owner is disabled"
        );
        assert!(
            store.validate_token(&session.token).is_none(),
            "live sessions must not survive disable"
        );
        assert!(
            store.lookup_scram_verifier(&uid).is_none(),
            "SCRAM must not authenticate disabled account"
        );
    }

    #[test]
    fn admin_password_reset_applies_and_revokes_sessions() {
        let store = test_store();
        store.create_user("dave", "old", Role::Write).unwrap();
        let session = store.authenticate("dave", "old").unwrap();
        store
            .set_password_by_admin(&UserId::platform("dave"), "rotated")
            .expect("admin reset");
        assert!(
            store.authenticate("dave", "old").is_err(),
            "old password must fail"
        );
        assert!(
            store.authenticate("dave", "rotated").is_ok(),
            "new password must work"
        );
        assert!(
            store.validate_token(&session.token).is_none(),
            "password rotation must revoke live sessions"
        );
    }

    // Review of #3270: the password is verified outside the user-map lock.
    fn shared_store(durable: bool) -> Arc<AuthStore> {
        let store = Arc::new(test_store());
        if durable {
            *store.credential_registry.write() = Some(Arc::new(CredentialRegistry::memory()));
        }
        store
    }

    fn login_racing_with(
        store: &Arc<AuthStore>,
        username: &'static str,
        password: &'static str,
        change: impl FnOnce(&AuthStore),
    ) -> Result<Session, AuthError> {
        let before = store.password_verification_count();
        let racing = Arc::clone(store);
        let login = std::thread::spawn(move || racing.authenticate(username, password));
        while store.password_verification_count() == before {
            std::hint::spin_loop();
        }
        change(store);
        login.join().expect("login thread")
    }

    #[test]
    fn role_change_during_password_verification_is_reflected() {
        for durable in [false, true] {
            let store = shared_store(durable);
            store.create_user("alice", "pw", Role::Write).unwrap();
            let session = login_racing_with(&store, "alice", "pw", |s| {
                s.change_role("alice", Role::Read).unwrap();
            })
            .expect("login still succeeds");
            assert_eq!(
                session.role,
                Role::Read,
                "stale role issued (durable={durable})"
            );
            if let Some((_, role)) = store.validate_token(&session.token) {
                assert_eq!(role, Role::Read);
            }
        }
    }

    #[test]
    fn delete_and_recreate_during_password_verification_issues_no_stale_role() {
        for durable in [false, true] {
            let store = shared_store(durable);
            store.create_user("bob", "pw", Role::Admin).unwrap();
            if let Ok(session) = login_racing_with(&store, "bob", "pw", |s| {
                s.delete_user("bob").unwrap();
                s.create_user("bob", "pw", Role::Read).unwrap();
            }) {
                assert_eq!(
                    session.role,
                    Role::Read,
                    "stale Admin issued (durable={durable})"
                );
            }
        }
    }

    #[test]
    fn password_reset_during_password_verification_leaves_no_usable_session() {
        for durable in [false, true] {
            let store = shared_store(durable);
            store.create_user("carol", "old", Role::Write).unwrap();
            let id = UserId::from_parts(None, "carol");
            if let Ok(session) = login_racing_with(&store, "carol", "old", |s| {
                s.set_password_by_admin(&id, "new").unwrap();
            }) {
                assert!(
                    store.validate_token(&session.token).is_none(),
                    "session minted with the old password survives (durable={durable})"
                );
            }
        }
    }

    #[test]
    fn overlong_login_names_are_refused_before_the_buckets() {
        let store = test_store();
        let long_name = "u".repeat(MAX_LOGIN_USERNAME_BYTES + 1);
        assert!(matches!(
            store.admit_login(None, &long_name, None),
            Err(AuthError::InvalidCredentials)
        ));
        let long_tenant = "t".repeat(MAX_LOGIN_TENANT_BYTES + 1);
        assert!(matches!(
            store.admit_login(Some(&long_tenant), "alice", None),
            Err(AuthError::InvalidCredentials)
        ));
        let limiter = store.login_rate_limiter();
        use crate::auth::login_rate_limit::LoginRateScope;
        assert_eq!(limiter.tracked_keys(LoginRateScope::Principal), 0);
        store
            .admit_login(None, &"u".repeat(MAX_LOGIN_USERNAME_BYTES), None)
            .expect("limit accepted");
        assert_eq!(limiter.tracked_keys(LoginRateScope::Principal), 1);
    }

    /// Failed-login guard wired into the store: refusals happen before the
    /// Argon2 verification and the ledger, successes are never punished,
    /// one ledger event per ban, and unknown accounts look like known ones.
    mod login_guard_integration {
        use super::*;
        use crate::auth::login_guard::{
            AccountDelayMode, AccountGuardConfig, LoginGuard, LoginGuardConfig, SourceBanConfig,
        };
        use crate::auth::login_rate_limit::tests::ManualClock;
        use crate::auth::login_rate_limit::{
            BucketLimit, LoginRateLimitConfig, LoginRateLimiter, LoginRateScope,
        };
        use std::net::{IpAddr, Ipv4Addr};
        use std::time::Duration;

        fn src(last: u8) -> Option<IpAddr> {
            Some(IpAddr::V4(Ipv4Addr::new(198, 51, 100, last)))
        }

        fn store_with_guard(
            clock: Arc<ManualClock>,
            source_max_retry: u32,
            delay_threshold: u32,
        ) -> (AuthStore, Arc<RecordingLedger>) {
            let store = test_store();
            store.create_user("alice", "right", Role::Read).unwrap();
            store.create_user("bob", "right", Role::Read).unwrap();
            // Volume buckets off: this module tests the failure layer alone.
            store.set_login_rate_limiter(LoginRateLimiter::new(LoginRateLimitConfig {
                principal: BucketLimit {
                    burst: 0,
                    refill_per_sec: 0.0,
                },
                ..LoginRateLimitConfig::default()
            }));
            store.set_login_guard(LoginGuard::with_clock(
                LoginGuardConfig {
                    source: SourceBanConfig {
                        enabled: source_max_retry > 0,
                        max_retry: source_max_retry,
                        ..SourceBanConfig::default()
                    },
                    account: AccountGuardConfig {
                        delay_mode: AccountDelayMode::On,
                        delay_threshold,
                        ..AccountGuardConfig::default()
                    },
                    ..LoginGuardConfig::default()
                },
                clock,
            ));
            let ledger = attach_recording_ledger(&store);
            (store, ledger)
        }

        fn login(
            store: &AuthStore,
            user: &str,
            password: &str,
            source: Option<IpAddr>,
        ) -> Result<Session, AuthError> {
            store.guarded_password_login(None, user, source, || {
                store.authenticate_active(None, user, password)
            })
        }

        fn refusal_scope<T>(result: Result<T, AuthError>) -> Option<LoginRateScope> {
            match result {
                Err(AuthError::RateLimited(limited)) => Some(limited.scope),
                _ => None,
            }
        }

        #[test]
        fn account_delay_refuses_before_the_hash_and_the_ledger() {
            let clock = ManualClock::new();
            let (store, ledger) = store_with_guard(clock.clone(), 0, 2);
            for _ in 0..2 {
                assert!(matches!(
                    login(&store, "alice", "wrong", src(1)),
                    Err(AuthError::InvalidCredentials)
                ));
            }
            let hashes = store.password_verification_count();
            let events = ledger.0.lock().unwrap().len();
            for _ in 0..20 {
                assert_eq!(
                    refusal_scope(login(&store, "alice", "right", src(1))),
                    Some(LoginRateScope::AccountDelay)
                );
            }
            assert_eq!(store.password_verification_count(), hashes, "no Argon2");
            assert_eq!(ledger.0.lock().unwrap().len(), events, "no ledger append");
            clock.advance(Duration::from_secs(1));
            login(&store, "alice", "right", src(1)).expect("delay served");
            login(&store, "alice", "right", src(1)).expect("cleared by success");
        }

        #[test]
        fn successful_logins_are_never_punished() {
            let (store, _) = store_with_guard(ManualClock::new(), 3, 3);
            for _ in 0..20 {
                login(&store, "alice", "right", src(1)).expect("success never counts");
            }
            assert_eq!(
                store
                    .login_guard()
                    .counter(crate::auth::login_guard::LoginGuardCounter::Failures),
                0
            );
        }

        #[test]
        fn source_ban_spans_accounts_and_is_audited_once() {
            let clock = ManualClock::new();
            let (store, ledger) = store_with_guard(clock.clone(), 3, 0);
            for user in ["alice", "bob", "nobody"] {
                assert!(matches!(
                    login(&store, user, "guess", src(7)),
                    Err(AuthError::InvalidCredentials)
                ));
            }
            let hashes = store.password_verification_count();
            for _ in 0..50 {
                assert_eq!(
                    refusal_scope(login(&store, "bob", "right", src(7))),
                    Some(LoginRateScope::SourceBan)
                );
            }
            assert_eq!(store.password_verification_count(), hashes);
            let bans = ledger
                .0
                .lock()
                .unwrap()
                .iter()
                .filter(|(kind, _)| kind == "auth.login_ban")
                .count();
            assert_eq!(bans, 1, "one audit event per ban, not per refusal");
            login(&store, "bob", "right", src(8)).expect("other source");
            clock.advance(Duration::from_secs(600));
            login(&store, "bob", "right", src(7)).expect("ban expired");
        }

        #[test]
        fn unknown_accounts_are_delayed_exactly_like_existing_ones() {
            let (store, _) = store_with_guard(ManualClock::new(), 0, 3);
            let trace = |user: &str| {
                (0..6)
                    .map(|_| refusal_scope(login(&store, user, "wrong", None)))
                    .collect::<Vec<_>>()
            };
            assert_eq!(trace("alice"), trace("nobody"));
        }

        #[test]
        fn errors_other_than_bad_credentials_are_not_failures() {
            let (store, _) = store_with_guard(ManualClock::new(), 1, 1);
            for _ in 0..5 {
                for err in [
                    AuthError::Internal("ledger down".into()),
                    AuthError::Forbidden("expired".into()),
                ] {
                    let attempt = store.admit_login(None, "alice", src(1)).unwrap();
                    store.record_login_outcome::<()>(attempt, &Err(err));
                }
            }
            login(&store, "alice", "right", src(1)).expect("nothing counted");
        }

        /// Second round of the #3281 review, inverted: SCRAM pools are not
        /// throttled, and attempts that end without a credential verdict
        /// never count as failures.
        mod review_3281_delta {
            use super::*;
            use crate::auth::login_guard::LoginGuardCounter;

            const SRC: Option<IpAddr> = Some(IpAddr::V4(Ipv4Addr::new(198, 51, 100, 9)));

            fn store(bucket_burst: u32) -> AuthStore {
                let store = test_store();
                store.create_user("svc", "right", Role::Read).unwrap();
                store.set_login_rate_limiter(LoginRateLimiter::new(LoginRateLimitConfig {
                    principal: BucketLimit {
                        burst: bucket_burst,
                        refill_per_sec: 0.0001,
                    },
                    ..LoginRateLimitConfig::default()
                }));
                store.set_login_guard(LoginGuard::new(LoginGuardConfig {
                    source: SourceBanConfig {
                        enabled: true,
                        ..SourceBanConfig::default()
                    },
                    ..LoginGuardConfig::default()
                }));
                store
            }

            #[test]
            fn review_scram_pool_vs_default_bucket() {
                let store = test_store();
                store.create_user("svc", "right", Role::Read).unwrap();
                for _round in 0..20 {
                    let pool: Vec<LoginAttempt> = (0..50)
                        .filter_map(|_| store.admit_scram_login(None, "svc", None).ok())
                        .collect();
                    assert_eq!(pool.len(), 50);
                    for attempt in pool {
                        store.record_login_outcome::<()>(attempt, &Ok(()));
                    }
                }
                let mut failures = 0;
                while let Ok(attempt) = store.admit_scram_login(None, "svc", None) {
                    store.record_login_outcome::<()>(attempt, &Err(AuthError::InvalidCredentials));
                    failures += 1;
                }
                let burst = crate::auth::login_rate_limit::DEFAULT_SCRAM_BURST;
                assert!((burst..burst + 3).contains(&failures), "{failures}");
            }

            #[test]
            fn review_pool_refused_by_its_own_in_flight_attempts() {
                let store = store(1000);
                let admitted = (0..20)
                    .filter_map(|_| store.admit_login(None, "svc", SRC).ok())
                    .count();
                assert_eq!(admitted, 20);
            }

            #[test]
            fn review_phantom_pending_from_bucket_refusals() {
                let store = store(1);
                assert!(login(&store, "svc", "right", SRC).is_ok());
                for _ in 0..8 {
                    assert_eq!(
                        refusal_scope(store.admit_login(None, "svc", SRC)),
                        Some(LoginRateScope::Principal)
                    );
                }
                assert_eq!(store.login_guard().counter(LoginGuardCounter::Failures), 0);
            }

            #[test]
            fn review_phantom_pending_from_non_credential_errors() {
                let store = store(1000);
                let attempt = store.admit_login(None, "svc", SRC).unwrap();
                store.record_login_outcome::<()>(attempt, &Err(AuthError::InvalidCredentials));
                for _ in 0..50 {
                    let attempt = store
                        .admit_login(None, "svc", SRC)
                        .expect("only one real failure");
                    store.record_login_outcome::<()>(
                        attempt,
                        &Err(AuthError::Forbidden("connection limit".into())),
                    );
                }
                for _ in 0..50 {
                    drop(store.admit_scram_login(None, "svc", SRC).expect("released"));
                }
            }

            #[test]
            fn adv_parallel_burst_below_threshold_then_reset() {
                let store = test_store();
                store.set_login_guard(LoginGuard::new(LoginGuardConfig {
                    account: AccountGuardConfig {
                        delay_mode: AccountDelayMode::On,
                        ..AccountGuardConfig::default()
                    },
                    ..LoginGuardConfig::default()
                }));
                let burst = crate::auth::login_rate_limit::DEFAULT_PRINCIPAL_BURST as usize;
                let pool: Vec<LoginAttempt> = (0..1_000)
                    .filter_map(|_| store.admit_login(None, "alice", None).ok())
                    .collect();
                assert_eq!(pool.len(), burst, "first burst bounded by the bucket");
                for attempt in pool {
                    store.record_login_outcome::<()>(attempt, &Err(AuthError::InvalidCredentials));
                }
                let later = (0..1_000)
                    .filter_map(|_| store.admit_login(None, "alice", None).ok())
                    .count();
                assert_eq!(later, 0, "delay after the burst");
            }
        }

        #[test]
        fn tenant_and_platform_namesakes_never_share_guard_state() {
            let (store, _) = store_with_guard(ManualClock::new(), 0, 2);
            store
                .create_user("acme/alice", "right", Role::Read)
                .unwrap();
            store
                .create_user_in_tenant(Some("acme"), "alice", "right", Role::Read)
                .unwrap();
            let tenant_login = |password: &str| {
                store.guarded_password_login(Some("acme"), "alice", None, || {
                    store.authenticate_active(Some("acme"), "alice", password)
                })
            };
            assert!(tenant_login("wrong").is_err());
            assert!(tenant_login("wrong").is_err());
            assert!(matches!(
                tenant_login("right"),
                Err(AuthError::RateLimited(_))
            ));
            login(&store, "acme/alice", "right", None).expect("platform namesake");
            assert!(matches!(
                tenant_login("right"),
                Err(AuthError::RateLimited(_))
            ));
        }
    }

    #[test]
    fn create_user_refuses_names_that_could_never_log_in() {
        let store = test_store();
        let long_name = "u".repeat(MAX_LOGIN_USERNAME_BYTES + 1);
        assert!(matches!(
            store.create_user(&long_name, "pw", Role::Read),
            Err(AuthError::Forbidden(_))
        ));
        let long_tenant = "t".repeat(MAX_LOGIN_TENANT_BYTES + 1);
        assert!(matches!(
            store.create_user_in_tenant(Some(&long_tenant), "alice", "pw", Role::Read),
            Err(AuthError::Forbidden(_))
        ));
        store
            .create_user(&"u".repeat(MAX_LOGIN_USERNAME_BYTES), "pw", Role::Read)
            .expect("limit accepted");
    }

    /// Review of #3270: revocations that land between the login's read of
    /// the account and its out-of-lock grant write.
    mod out_of_lock_grant_races {
        use super::*;
        use crate::storage::backend::{
            AtomicRemoteBackend, BackendError, BackendObjectVersion, ConditionalDelete,
            ConditionalPut, LocalBackend, RemoteBackend,
        };
        use std::path::Path;
        use std::sync::{Condvar, Mutex};

        #[derive(Default)]
        struct Gate {
            state: Mutex<(bool, bool)>,
            cv: Condvar,
        }
        struct Gated(Arc<Gate>);

        impl RemoteBackend for Gated {
            fn name(&self) -> &str {
                "gated"
            }
            fn download(&self, k: &str, p: &Path) -> Result<bool, BackendError> {
                LocalBackend.download(k, p)
            }
            fn upload(&self, p: &Path, k: &str) -> Result<(), BackendError> {
                LocalBackend.upload(p, k)
            }
            fn exists(&self, k: &str) -> Result<bool, BackendError> {
                LocalBackend.exists(k)
            }
            fn delete(&self, k: &str) -> Result<(), BackendError> {
                LocalBackend.delete(k)
            }
            fn list(&self, p: &str) -> Result<Vec<String>, BackendError> {
                LocalBackend.list(p)
            }
        }
        impl AtomicRemoteBackend for Gated {
            fn read_control_record(&self, k: &str) -> Result<Option<Vec<u8>>, BackendError> {
                LocalBackend.read_control_record(k)
            }
            fn object_version(
                &self,
                k: &str,
            ) -> Result<Option<BackendObjectVersion>, BackendError> {
                LocalBackend.object_version(k)
            }
            fn upload_conditional(
                &self,
                p: &Path,
                k: &str,
                c: ConditionalPut,
            ) -> Result<BackendObjectVersion, BackendError> {
                if std::thread::current().name() == Some("racing-login") {
                    let mut st = self.0.state.lock().unwrap();
                    if !st.1 {
                        st.0 = true;
                        self.0.cv.notify_all();
                        while !st.1 {
                            st = self.0.cv.wait(st).unwrap();
                        }
                    }
                }
                LocalBackend.upload_conditional(p, k, c)
            }
            fn delete_conditional(
                &self,
                k: &str,
                c: ConditionalDelete,
            ) -> Result<(), BackendError> {
                LocalBackend.delete_conditional(k, c)
            }
        }

        fn run_race(
            user: &'static str,
            role: Role,
            while_parked: impl FnOnce(&AuthStore),
            after_join: impl FnOnce(&AuthStore, &Session),
        ) {
            let dir = tempfile::tempdir().unwrap();
            let gate = Arc::new(Gate::default());
            let store = Arc::new(test_store());
            let root = dir.path().join("creds").to_str().unwrap().to_string();
            *store.credential_registry.write() = Some(Arc::new(CredentialRegistry::Shared(
                Arc::new(Gated(Arc::clone(&gate))),
                root,
            )));
            store.create_user(user, "pw", role).unwrap();
            let s = Arc::clone(&store);
            let h = std::thread::Builder::new()
                .name("racing-login".into())
                .spawn(move || s.authenticate(user, "pw"))
                .unwrap();
            {
                let mut st = gate.state.lock().unwrap();
                while !st.0 {
                    st = gate.cv.wait(st).unwrap();
                }
            }
            while_parked(&store);
            gate.state.lock().unwrap().1 = true;
            gate.cv.notify_all();
            if let Ok(session) = h.join().unwrap() {
                after_join(&store, &session);
            }
        }

        #[test]
        fn disable_between_read_and_write_does_not_resurrect_after_enable() {
            let id = UserId::from_parts(None, "dave");
            run_race(
                "dave",
                Role::Write,
                |s| s.set_user_enabled(&id, false).unwrap(),
                |s, session| {
                    assert!(
                        s.validate_token(&session.token).is_none(),
                        "valid while disabled"
                    );
                    s.set_user_enabled(&id, true).unwrap();
                    assert!(
                        s.validate_token(&session.token).is_none(),
                        "resurrected after re-enable"
                    );
                },
            );
        }

        #[test]
        fn role_flip_between_read_and_write_does_not_resurrect_old_grant() {
            run_race(
                "erin",
                Role::Admin,
                |s| s.change_role("erin", Role::Read).unwrap(),
                |s, session| {
                    assert!(
                        s.validate_token(&session.token).is_none(),
                        "valid after demotion"
                    );
                    s.change_role("erin", Role::Admin).unwrap();
                    assert!(
                        s.validate_token(&session.token).is_none(),
                        "resurrected after re-promotion"
                    );
                },
            );
        }

        #[test]
        fn password_change_between_read_and_write_keeps_late_grant_dead() {
            run_race(
                "fay",
                Role::Write,
                |s| s.change_password("fay", "pw", "new").unwrap(),
                |s, session| assert!(s.validate_token(&session.token).is_none()),
            );
        }
    }
}
