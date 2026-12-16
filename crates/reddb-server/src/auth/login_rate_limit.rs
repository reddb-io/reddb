//! Token-bucket throttling for password logins.
//!
//! Every password login runs an Argon2id verification (~20 ms of CPU) and
//! appends an auth event to the control-event ledger. A caller that logs in
//! on a hot loop therefore burns the engine's CPU no matter whether its
//! passwords are right. This limiter runs *before* the hash and the ledger
//! append and refuses with a cheap `429` once a bucket is empty.
//!
//! Two independent buckets gate each attempt, and both must hold a token:
//!
//! * **principal** — keyed by a 16-byte BLAKE3 digest of `(tenant,
//!   username)` as presented, so an attacker-chosen name costs a fixed
//!   amount of memory. Bounds a single account, which is what both a
//!   looping service client and an online password-guessing run against
//!   one account look like. On by default.
//! * **source** — keyed by the transport peer address (never a forwarded
//!   header, which the caller controls), IPv4-mapped IPv6 folded to IPv4
//!   and IPv6 masked to its /64. Bounds one client spraying many usernames.
//!   **Off by default**: behind a gateway that does not preserve client
//!   addresses every caller shares the gateway's address, and one abuser
//!   would starve every login of the database.
//!
//! The source bucket is consulted first, so an attempt it refuses never
//! creates a principal bucket.
//!
//! Successful and failed attempts consume a token alike: admission happens
//! before the outcome is known. A refused attempt consumes nothing, so a
//! client that honours `Retry-After` is admitted on its next try. Nothing is
//! ever banned — an empty bucket refills on its own.
//!
//! Memory is bounded: a bucket that has refilled to its burst is
//! indistinguishable from a missing one, so idle buckets are dropped on a
//! periodic sweep, and the map is capped at `max_tracked_keys` per scope.

use reddb_types::encoding::hex;
use std::collections::HashMap;
use std::hash::Hash;
use std::net::{IpAddr, Ipv6Addr};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::Mutex;

/// Default burst for one principal: a service that restarts a handful of
/// pods at once still logs every pod in without a refusal.
pub const DEFAULT_PRINCIPAL_BURST: u32 = 10;
/// Default refill for one principal (tokens per second). A service that
/// reuses its session token logs in about once per pod per hour; 60 per
/// minute leaves ample room for that and still caps one account at about
/// 2% of a core of Argon2 work.
pub const DEFAULT_PRINCIPAL_REFILL_PER_SEC: f64 = 1.0;
/// Default burst for one source address: `0`, the source scope is opt-in.
/// Behind a gateway without client-address preservation (PROXY protocol)
/// every caller shares one peer address. Operators that see real client
/// addresses can enable it, e.g. with a burst of 20.
pub const DEFAULT_SOURCE_BURST: u32 = 0;
/// Refill for one source address (tokens per second) once its burst is set.
pub const DEFAULT_SOURCE_REFILL_PER_SEC: f64 = 2.0;
/// Default burst for SCRAM logins of one principal. SCRAM costs the server
/// a few HMACs, not Argon2, and a connection pool opens all its
/// connections at once; a successful exchange refunds its token, so only
/// failures drain this bucket.
pub const DEFAULT_SCRAM_BURST: u32 = 100;
/// Refill for SCRAM logins of one principal (tokens per second): the
/// sustained rate of failed SCRAM proofs one account accepts.
pub const DEFAULT_SCRAM_REFILL_PER_SEC: f64 = 1.0;
/// Default cap on tracked keys per scope.
pub const DEFAULT_MAX_TRACKED_KEYS: usize = 10_000;
/// Minimum spacing between two warnings for the same key.
pub const DEFAULT_WARN_INTERVAL: Duration = Duration::from_secs(60);
/// How often idle (full) buckets are swept out of the maps.
const SWEEP_INTERVAL: Duration = Duration::from_secs(60);

pub const ENV_PRINCIPAL_BURST: &str = "REDDB_AUTH_LOGIN_PRINCIPAL_BURST";
pub const ENV_PRINCIPAL_REFILL_PER_SEC: &str = "REDDB_AUTH_LOGIN_PRINCIPAL_REFILL_PER_SEC";
pub const ENV_SOURCE_BURST: &str = "REDDB_AUTH_LOGIN_SOURCE_BURST";
pub const ENV_SOURCE_REFILL_PER_SEC: &str = "REDDB_AUTH_LOGIN_SOURCE_REFILL_PER_SEC";
pub const ENV_SCRAM_BURST: &str = "REDDB_AUTH_LOGIN_SCRAM_BURST";
pub const ENV_SCRAM_REFILL_PER_SEC: &str = "REDDB_AUTH_LOGIN_SCRAM_REFILL_PER_SEC";
pub const ENV_MAX_TRACKED_KEYS: &str = "REDDB_AUTH_LOGIN_RATE_MAX_KEYS";

/// Stable machine-readable code carried by every throttled login.
pub const LOGIN_RATE_LIMITED_CODE: &str = "AUTH_LOGIN_RATE_LIMITED";

/// One bucket's shape. `burst == 0` or `refill_per_sec <= 0` disables it.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct BucketLimit {
    pub burst: u32,
    pub refill_per_sec: f64,
}

impl BucketLimit {
    pub fn is_enabled(&self) -> bool {
        self.burst > 0 && self.refill_per_sec > 0.0 && self.refill_per_sec.is_finite()
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct LoginRateLimitConfig {
    pub principal: BucketLimit,
    pub source: BucketLimit,
    /// SCRAM logins per principal, refunded on success.
    pub scram: BucketLimit,
    pub max_tracked_keys: usize,
    pub warn_interval: Duration,
}

impl Default for LoginRateLimitConfig {
    fn default() -> Self {
        Self {
            principal: BucketLimit {
                burst: DEFAULT_PRINCIPAL_BURST,
                refill_per_sec: DEFAULT_PRINCIPAL_REFILL_PER_SEC,
            },
            source: BucketLimit {
                burst: DEFAULT_SOURCE_BURST,
                refill_per_sec: DEFAULT_SOURCE_REFILL_PER_SEC,
            },
            scram: BucketLimit {
                burst: DEFAULT_SCRAM_BURST,
                refill_per_sec: DEFAULT_SCRAM_REFILL_PER_SEC,
            },
            max_tracked_keys: DEFAULT_MAX_TRACKED_KEYS,
            warn_interval: DEFAULT_WARN_INTERVAL,
        }
    }
}

impl LoginRateLimitConfig {
    /// Defaults overridden by the `REDDB_AUTH_LOGIN_*` environment.
    pub fn from_env() -> Self {
        Self::from_lookup(|name| std::env::var(name).ok())
    }

    /// Defaults overridden by `lookup`. An unparsable or negative value
    /// keeps the default and logs a warning instead of failing the boot.
    pub fn from_lookup(lookup: impl Fn(&str) -> Option<String>) -> Self {
        let mut config = Self::default();
        let read = |name: &str| lookup(name).map(|v| v.trim().to_string());
        if let Some(value) = read(ENV_PRINCIPAL_BURST) {
            override_value(&mut config.principal.burst, ENV_PRINCIPAL_BURST, &value);
        }
        if let Some(value) = read(ENV_PRINCIPAL_REFILL_PER_SEC) {
            override_rate(
                &mut config.principal.refill_per_sec,
                ENV_PRINCIPAL_REFILL_PER_SEC,
                &value,
            );
        }
        if let Some(value) = read(ENV_SOURCE_BURST) {
            override_value(&mut config.source.burst, ENV_SOURCE_BURST, &value);
        }
        if let Some(value) = read(ENV_SOURCE_REFILL_PER_SEC) {
            override_rate(
                &mut config.source.refill_per_sec,
                ENV_SOURCE_REFILL_PER_SEC,
                &value,
            );
        }
        if let Some(value) = read(ENV_SCRAM_BURST) {
            override_value(&mut config.scram.burst, ENV_SCRAM_BURST, &value);
        }
        if let Some(value) = read(ENV_SCRAM_REFILL_PER_SEC) {
            override_rate(
                &mut config.scram.refill_per_sec,
                ENV_SCRAM_REFILL_PER_SEC,
                &value,
            );
        }
        if let Some(value) = read(ENV_MAX_TRACKED_KEYS) {
            override_value(&mut config.max_tracked_keys, ENV_MAX_TRACKED_KEYS, &value);
            config.max_tracked_keys = config.max_tracked_keys.max(1);
        }
        config
    }
}

fn override_value<T: std::str::FromStr>(slot: &mut T, name: &str, value: &str) {
    match value.parse::<T>() {
        Ok(parsed) => *slot = parsed,
        Err(_) => tracing::warn!(
            target: "reddb::security",
            knob = name,
            value,
            "ignoring invalid login rate-limit setting"
        ),
    }
}

fn override_rate(slot: &mut f64, name: &str, value: &str) {
    match value.parse::<f64>() {
        Ok(parsed) if parsed.is_finite() && parsed >= 0.0 => *slot = parsed,
        _ => tracing::warn!(
            target: "reddb::security",
            knob = name,
            value,
            "ignoring invalid login rate-limit setting"
        ),
    }
}

/// What refused an attempt: one of this module's token buckets, or one of
/// the failure-driven scopes of [`super::login_guard`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LoginRateScope {
    Principal,
    Source,
    /// The source address is banned after repeated failed logins.
    SourceBan,
    /// The account is in its progressive delay after consecutive failures.
    AccountDelay,
    /// The account is locked after consecutive failures (opt-in).
    AccountLock,
}

impl LoginRateScope {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Principal => "principal",
            Self::Source => "source",
            Self::SourceBan => "source_ban",
            Self::AccountDelay => "account_delay",
            Self::AccountLock => "account_lock",
        }
    }
}

/// A refused attempt: which bucket was empty and when it holds a token
/// again (whole seconds, rounded up, at least 1).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LoginRateLimited {
    pub scope: LoginRateScope,
    pub retry_after_secs: u64,
}

/// Monotonic time source, injectable for tests.
pub trait LoginClock: Send + Sync {
    fn now(&self) -> Instant;
}

#[derive(Debug, Default)]
pub struct SystemLoginClock;

impl LoginClock for SystemLoginClock {
    fn now(&self) -> Instant {
        Instant::now()
    }
}

#[derive(Debug, Clone)]
struct Bucket {
    tokens: f64,
    updated: Instant,
    last_warn: Option<Instant>,
    suppressed: u64,
}

impl Bucket {
    fn full(limit: BucketLimit, now: Instant) -> Self {
        Self {
            tokens: f64::from(limit.burst),
            updated: now,
            last_warn: None,
            suppressed: 0,
        }
    }

    fn refill(&mut self, limit: BucketLimit, now: Instant) {
        let elapsed = now.saturating_duration_since(self.updated).as_secs_f64();
        self.tokens = (self.tokens + elapsed * limit.refill_per_sec).min(f64::from(limit.burst));
        self.updated = now;
    }

    fn is_full_at(&self, limit: BucketLimit, now: Instant) -> bool {
        let elapsed = now.saturating_duration_since(self.updated).as_secs_f64();
        self.tokens + elapsed * limit.refill_per_sec >= f64::from(limit.burst)
    }

    fn retry_after_secs(&self, limit: BucketLimit) -> u64 {
        let missing = (1.0 - self.tokens).max(0.0);
        let secs = (missing / limit.refill_per_sec).ceil();
        if secs.is_finite() {
            (secs as u64).max(1)
        } else {
            u64::MAX
        }
    }
}

struct BucketMap<K> {
    limit: BucketLimit,
    buckets: HashMap<K, Bucket>,
    last_sweep: Instant,
}

impl<K: Eq + Hash + Clone> BucketMap<K> {
    fn new(limit: BucketLimit, now: Instant) -> Self {
        Self {
            limit,
            buckets: HashMap::new(),
            last_sweep: now,
        }
    }

    /// Refill (creating if needed) and return the bucket for `key`.
    fn bucket(&mut self, key: &K, now: Instant, max_keys: usize) -> &mut Bucket {
        if now.saturating_duration_since(self.last_sweep) >= SWEEP_INTERVAL {
            self.sweep_full(now);
        }
        if !self.buckets.contains_key(key) && self.buckets.len() >= max_keys {
            self.make_room(now, max_keys);
        }
        let limit = self.limit;
        let bucket = self
            .buckets
            .entry(key.clone())
            .or_insert_with(|| Bucket::full(limit, now));
        bucket.refill(limit, now);
        bucket
    }

    fn sweep_full(&mut self, now: Instant) {
        let limit = self.limit;
        self.buckets.retain(|_, b| !b.is_full_at(limit, now));
        self.last_sweep = now;
    }

    /// Free room for one more key: drop refilled buckets first (lossless),
    /// then the least recently touched eighth of the map.
    fn make_room(&mut self, now: Instant, max_keys: usize) {
        self.sweep_full(now);
        if self.buckets.len() < max_keys {
            return;
        }
        let mut ages: Vec<Instant> = self.buckets.values().map(|b| b.updated).collect();
        let evict = (ages.len() / 8).max(1);
        let (_, cutoff, _) = ages.select_nth_unstable(evict - 1);
        let cutoff = *cutoff;
        let mut removed = 0usize;
        self.buckets.retain(|_, b| {
            if removed < evict && b.updated <= cutoff {
                removed += 1;
                false
            } else {
                true
            }
        });
    }
}

/// Fixed-size digest of the presented `(tenant, username)`.
pub(crate) type PrincipalKey = [u8; 16];

/// The principal string the login limiters key on. Unambiguous, unlike
/// `UserId`'s `tenant/user` rendering: `(None, "acme/alice")` and
/// `(Some("acme"), "alice")` must never share a bucket, because a success
/// on one account would otherwise clear the other's failures.
pub fn login_principal(tenant: Option<&str>, username: &str) -> String {
    match tenant {
        Some(tenant) => format!("t{}:{tenant}{username}", tenant.len()),
        None => format!("p:{username}"),
    }
}

/// Keyed with a per-process random key, so a digest shown in a log or the
/// admin listing cannot be reversed with a dictionary of likely names (or
/// of passwords typed into the username field).
pub(crate) fn principal_key(principal: &str) -> PrincipalKey {
    static KEY: std::sync::OnceLock<[u8; 32]> = std::sync::OnceLock::new();
    let key = KEY.get_or_init(|| {
        let mut key = [0u8; 32];
        if crate::crypto::os_random::fill_bytes(&mut key).is_err() {
            // No OS randomness: still unpredictable enough to defeat a
            // precomputed dictionary, and never a reason to refuse logins.
            let seed = format!("{:?}{}", Instant::now(), std::process::id());
            key = *blake3::hash(seed.as_bytes()).as_bytes();
        }
        key
    });
    let digest = blake3::keyed_hash(key, principal.as_bytes());
    let mut out = [0u8; 16];
    out.copy_from_slice(&digest.as_bytes()[..16]);
    out
}

/// One source bucket per IPv4 address and per IPv6 /64 (what a single
/// host or customer usually controls); IPv4-mapped IPv6 counts as IPv4.
pub(crate) fn source_key(ip: IpAddr) -> IpAddr {
    match ip {
        IpAddr::V4(_) => ip,
        IpAddr::V6(v6) => match v6.to_ipv4_mapped() {
            Some(v4) => IpAddr::V4(v4),
            None => IpAddr::V6(Ipv6Addr::from(u128::from(v6) & !u128::from(u64::MAX))),
        },
    }
}

struct Maps {
    principals: BucketMap<PrincipalKey>,
    sources: BucketMap<IpAddr>,
    scram: BucketMap<PrincipalKey>,
}

pub struct LoginRateLimiter {
    /// Swapped whole by [`LoginRateLimiter::reconfigure`].
    config: parking_lot::RwLock<Arc<LoginRateLimitConfig>>,
    clock: Arc<dyn LoginClock>,
    maps: Mutex<Maps>,
    rejected_principal: AtomicU64,
    rejected_source: AtomicU64,
}

impl std::fmt::Debug for LoginRateLimiter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LoginRateLimiter")
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

impl LoginRateLimiter {
    pub fn new(config: LoginRateLimitConfig) -> Self {
        Self::with_clock(config, Arc::new(SystemLoginClock))
    }

    pub fn with_clock(config: LoginRateLimitConfig, clock: Arc<dyn LoginClock>) -> Self {
        let now = clock.now();
        Self {
            maps: Mutex::new(Maps {
                principals: BucketMap::new(config.principal, now),
                scram: BucketMap::new(config.scram, now),
                sources: BucketMap::new(config.source, now),
            }),
            config: parking_lot::RwLock::new(Arc::new(config)),
            clock,
            rejected_principal: AtomicU64::new(0),
            rejected_source: AtomicU64::new(0),
        }
    }

    /// The configuration in force.
    pub fn config(&self) -> Arc<LoginRateLimitConfig> {
        Arc::clone(&self.config.read())
    }

    /// Apply new limits without dropping buckets: a bucket keeps its tokens,
    /// capped at the new burst on its next refill, and refills at the new
    /// rate from then on.
    pub fn reconfigure(&self, config: LoginRateLimitConfig) {
        let mut maps = self.maps.lock();
        maps.principals.limit = config.principal;
        maps.sources.limit = config.source;
        maps.scram.limit = config.scram;
        *self.config.write() = Arc::new(config);
    }

    /// Refusals since process start for `scope`. The failure-driven scopes
    /// are counted by [`super::login_guard::LoginGuard`], not here.
    pub fn rejected_total(&self, scope: LoginRateScope) -> u64 {
        match scope {
            LoginRateScope::Principal => self.rejected_principal.load(Ordering::Relaxed),
            LoginRateScope::Source => self.rejected_source.load(Ordering::Relaxed),
            _ => 0,
        }
    }

    /// Number of buckets currently held for `scope`. Observability only.
    pub fn tracked_keys(&self, scope: LoginRateScope) -> usize {
        let maps = self.maps.lock();
        match scope {
            LoginRateScope::Principal => maps.principals.buckets.len(),
            LoginRateScope::Source => maps.sources.buckets.len(),
            _ => 0,
        }
    }

    /// Admit one login attempt for `principal` from `source`. Consumes one
    /// token from each enabled bucket when both have one; otherwise refuses
    /// without consuming anything. The source bucket is checked first, so
    /// an attempt it refuses leaves no principal bucket behind.
    pub fn check(&self, principal: &str, source: Option<IpAddr>) -> Result<(), LoginRateLimited> {
        let cfg = self.config();
        let source = source.filter(|_| cfg.source.is_enabled()).map(source_key);
        let principal = cfg.principal.is_enabled().then(|| principal_key(principal));
        if principal.is_none() && source.is_none() {
            return Ok(());
        }
        let now = self.clock.now();
        let max_keys = cfg.max_tracked_keys.max(1);
        let warn_interval = cfg.warn_interval;
        let mut guard = self.maps.lock();
        let maps = &mut *guard;

        if let Some(ip) = source {
            let limit = maps.sources.limit;
            let bucket = maps.sources.bucket(&ip, now, max_keys);
            if bucket.tokens < 1.0 {
                let mut retry_after_secs = bucket.retry_after_secs(limit);
                // Report the later of the two waits, so a client that honours
                // Retry-After is not refused again by the principal bucket.
                // Peek only: a source refusal never creates a principal bucket.
                if let Some(key) = &principal {
                    let principal_limit = maps.principals.limit;
                    if let Some(existing) = maps.principals.buckets.get(key) {
                        let mut peek = existing.clone();
                        peek.refill(principal_limit, now);
                        if peek.tokens < 1.0 {
                            retry_after_secs =
                                retry_after_secs.max(peek.retry_after_secs(principal_limit));
                        }
                    }
                }
                let bucket = maps
                    .sources
                    .buckets
                    .get_mut(&ip)
                    .expect("bucket was just refilled");
                let refused = LoginRateLimited {
                    scope: LoginRateScope::Source,
                    retry_after_secs,
                };
                self.rejected_source.fetch_add(1, Ordering::Relaxed);
                warn_throttled(bucket, now, warn_interval, refused, &ip.to_string());
                return Err(refused);
            }
        }
        if let Some(key) = principal {
            let limit = maps.principals.limit;
            let bucket = maps.principals.bucket(&key, now, max_keys);
            if bucket.tokens < 1.0 {
                let refused = LoginRateLimited {
                    scope: LoginRateScope::Principal,
                    retry_after_secs: bucket.retry_after_secs(limit),
                };
                self.rejected_principal.fetch_add(1, Ordering::Relaxed);
                // Log the digest, never the attacker-chosen name.
                warn_throttled(bucket, now, warn_interval, refused, &hex::encode(key));
                return Err(refused);
            }
            bucket.tokens -= 1.0;
        }
        if let Some(ip) = source {
            if let Some(bucket) = maps.sources.buckets.get_mut(&ip) {
                bucket.tokens -= 1.0;
            }
        }
        Ok(())
    }
}

impl LoginRateLimiter {
    /// Admit one SCRAM exchange for `principal`: one token from its SCRAM
    /// bucket. The source bucket does not apply (it bounds Argon2 work,
    /// and the failed-login guard bans sources by failures). Refund the
    /// token with [`Self::refund_scram`] when the exchange succeeds.
    pub fn check_scram(&self, principal: &str) -> Result<(), LoginRateLimited> {
        let cfg = self.config();
        if !cfg.scram.is_enabled() {
            return Ok(());
        }
        let key = principal_key(principal);
        let now = self.clock.now();
        let max_keys = cfg.max_tracked_keys.max(1);
        let warn_interval = cfg.warn_interval;
        let mut maps = self.maps.lock();
        let limit = maps.scram.limit;
        let bucket = maps.scram.bucket(&key, now, max_keys);
        if bucket.tokens < 1.0 {
            let refused = LoginRateLimited {
                scope: LoginRateScope::Principal,
                retry_after_secs: bucket.retry_after_secs(limit),
            };
            self.rejected_principal.fetch_add(1, Ordering::Relaxed);
            warn_throttled(bucket, now, warn_interval, refused, &hex::encode(key));
            return Err(refused);
        }
        bucket.tokens -= 1.0;
        Ok(())
    }

    /// Give back the token of a SCRAM exchange that succeeded, so a pool's
    /// successful connections never drain the bucket; only failures do.
    pub fn refund_scram(&self, principal: &str) {
        if !self.config().scram.is_enabled() {
            return;
        }
        let key = principal_key(principal);
        let mut maps = self.maps.lock();
        let burst = f64::from(maps.scram.limit.burst);
        if let Some(bucket) = maps.scram.buckets.get_mut(&key) {
            bucket.tokens = (bucket.tokens + 1.0).min(burst);
        }
    }
}

/// One warning per key per `interval`; refusals in between are counted and
/// reported with the next warning instead of logged one by one.
fn warn_throttled(
    bucket: &mut Bucket,
    now: Instant,
    interval: Duration,
    refused: LoginRateLimited,
    key: &str,
) {
    let due = bucket
        .last_warn
        .is_none_or(|last| now.saturating_duration_since(last) >= interval);
    if !due {
        bucket.suppressed = bucket.suppressed.saturating_add(1);
        return;
    }
    tracing::warn!(
        target: "reddb::security",
        scope = refused.scope.as_str(),
        key = %key,
        retry_after_secs = refused.retry_after_secs,
        suppressed_since_last_warn = bucket.suppressed,
        "login throttled: rate limit exceeded"
    );
    bucket.last_warn = Some(now);
    bucket.suppressed = 0;
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use std::net::Ipv4Addr;

    /// Manually advanced clock.
    pub(crate) struct ManualClock(Mutex<Instant>);

    impl ManualClock {
        pub(crate) fn new() -> Arc<Self> {
            Arc::new(Self(Mutex::new(Instant::now())))
        }
        pub(crate) fn advance(&self, by: Duration) {
            *self.0.lock() += by;
        }
    }

    impl LoginClock for ManualClock {
        fn now(&self) -> Instant {
            *self.0.lock()
        }
    }

    fn config(principal: (u32, f64), source: (u32, f64)) -> LoginRateLimitConfig {
        LoginRateLimitConfig {
            principal: BucketLimit {
                burst: principal.0,
                refill_per_sec: principal.1,
            },
            source: BucketLimit {
                burst: source.0,
                refill_per_sec: source.1,
            },
            ..LoginRateLimitConfig::default()
        }
    }

    fn ip(last: u8) -> Option<IpAddr> {
        Some(IpAddr::V4(Ipv4Addr::new(10, 0, 0, last)))
    }

    #[test]
    fn burst_then_refusal_with_ceiled_retry_after() {
        let clock = ManualClock::new();
        let limiter = LoginRateLimiter::with_clock(config((3, 0.5), (0, 0.0)), clock.clone());
        for _ in 0..3 {
            limiter.check("svc", ip(1)).expect("within burst");
        }
        let refused = limiter.check("svc", ip(1)).expect_err("burst exhausted");
        assert_eq!(refused.scope, LoginRateScope::Principal);
        // One token at 0.5/s takes 2 s.
        assert_eq!(refused.retry_after_secs, 2);
        clock.advance(Duration::from_millis(500));
        // 0.25 token now: 0.75 missing / 0.5 per s = 1.5 s -> ceil 2.
        assert_eq!(limiter.check("svc", ip(1)).unwrap_err().retry_after_secs, 2);
        clock.advance(Duration::from_millis(600));
        // 0.55 token: 0.45 / 0.5 = 0.9 s -> ceil 1.
        assert_eq!(limiter.check("svc", ip(1)).unwrap_err().retry_after_secs, 1);
        assert_eq!(limiter.rejected_total(LoginRateScope::Principal), 3);
    }

    #[test]
    fn bucket_refills_over_time_and_refusals_consume_nothing() {
        let clock = ManualClock::new();
        let limiter = LoginRateLimiter::with_clock(config((2, 1.0), (0, 0.0)), clock.clone());
        limiter.check("svc", None).unwrap();
        limiter.check("svc", None).unwrap();
        // Hammering while empty must not push the next admission further out.
        for _ in 0..50 {
            assert!(limiter.check("svc", None).is_err());
        }
        clock.advance(Duration::from_secs(1));
        limiter.check("svc", None).expect("one token refilled");
        assert!(limiter.check("svc", None).is_err());
        clock.advance(Duration::from_secs(60));
        // Refill is capped at the burst.
        limiter.check("svc", None).unwrap();
        limiter.check("svc", None).unwrap();
        assert!(limiter.check("svc", None).is_err());
    }

    #[test]
    fn sources_are_isolated_from_each_other() {
        let clock = ManualClock::new();
        let limiter = LoginRateLimiter::with_clock(config((0, 0.0), (2, 1.0)), clock);
        limiter.check("a", ip(1)).unwrap();
        limiter.check("b", ip(1)).unwrap();
        let refused = limiter.check("c", ip(1)).expect_err("source 1 exhausted");
        assert_eq!(refused.scope, LoginRateScope::Source);
        assert_eq!(refused.retry_after_secs, 1);
        // Another address is unaffected, for any principal.
        limiter
            .check("c", ip(2))
            .expect("source 2 has its own bucket");
        limiter
            .check("a", ip(2))
            .expect("source 2 has its own bucket");
        assert_eq!(limiter.rejected_total(LoginRateScope::Source), 1);
        assert_eq!(limiter.rejected_total(LoginRateScope::Principal), 0);
    }

    #[test]
    fn principals_are_isolated_and_a_source_refusal_spends_no_principal_token() {
        let clock = ManualClock::new();
        let limiter = LoginRateLimiter::with_clock(config((1, 1.0), (1, 1.0)), clock);
        limiter.check("alice", ip(1)).unwrap();
        // ip(1) is empty: bob is refused by source and keeps his token.
        assert_eq!(
            limiter.check("bob", ip(1)).unwrap_err().scope,
            LoginRateScope::Source
        );
        limiter
            .check("bob", ip(2))
            .expect("bob's principal token unspent");
        assert_eq!(
            limiter.check("alice", ip(3)).unwrap_err().scope,
            LoginRateScope::Principal
        );
    }

    #[test]
    fn disabled_scopes_admit_everything() {
        let limiter = LoginRateLimiter::new(config((0, 1.0), (5, 0.0)));
        for _ in 0..1_000 {
            limiter.check("svc", ip(1)).unwrap();
        }
        assert_eq!(limiter.tracked_keys(LoginRateScope::Principal), 0);
        assert_eq!(limiter.tracked_keys(LoginRateScope::Source), 0);
    }

    #[test]
    fn idle_buckets_are_swept_and_the_map_is_capped() {
        let clock = ManualClock::new();
        let mut cfg = config((2, 1.0), (2, 1.0));
        cfg.max_tracked_keys = 64;
        let limiter = LoginRateLimiter::with_clock(cfg, clock.clone());
        for i in 0..1_000u32 {
            let source = Some(IpAddr::V4(Ipv4Addr::from(0x0a00_0000 + i)));
            limiter.check(&format!("user-{i}"), source).unwrap();
        }
        assert!(limiter.tracked_keys(LoginRateScope::Principal) <= 64);
        assert!(limiter.tracked_keys(LoginRateScope::Source) <= 64);
        // After everything refilled, the next sweep drops all idle buckets.
        clock.advance(SWEEP_INTERVAL + Duration::from_secs(5));
        limiter.check("fresh", ip(9)).unwrap();
        assert_eq!(limiter.tracked_keys(LoginRateScope::Principal), 1);
        assert_eq!(limiter.tracked_keys(LoginRateScope::Source), 1);
    }

    #[test]
    fn reconfigure_keeps_buckets_and_caps_them_at_the_new_burst() {
        let clock = ManualClock::new();
        let limiter = LoginRateLimiter::with_clock(config((2, 0.5), (0, 0.0)), clock.clone());
        limiter.check("svc", None).unwrap();
        limiter.check("svc", None).unwrap();
        assert!(limiter.check("svc", None).is_err());
        // A bigger burst hands out no fresh tokens.
        limiter.reconfigure(config((100, 0.5), (0, 0.0)));
        assert!(limiter.check("svc", None).is_err());
        clock.advance(Duration::from_secs(2));
        limiter.check("svc", None).expect("refilled at 0.5/s");
        // A smaller burst caps what refills.
        limiter.reconfigure(config((1, 0.5), (0, 0.0)));
        clock.advance(Duration::from_secs(600));
        limiter.check("svc", None).unwrap();
        assert!(limiter.check("svc", None).is_err());
        assert_eq!(limiter.config().principal.burst, 1);
    }

    #[test]
    fn config_reads_overrides_and_ignores_garbage() {
        let env: HashMap<&str, &str> = [
            (ENV_PRINCIPAL_BURST, "3"),
            (ENV_PRINCIPAL_REFILL_PER_SEC, "0.25"),
            (ENV_SOURCE_BURST, "not-a-number"),
            (ENV_SOURCE_REFILL_PER_SEC, "-4"),
            (ENV_MAX_TRACKED_KEYS, "500"),
        ]
        .into_iter()
        .collect();
        let cfg = LoginRateLimitConfig::from_lookup(|k| env.get(k).map(|v| v.to_string()));
        assert_eq!(cfg.principal.burst, 3);
        assert_eq!(cfg.principal.refill_per_sec, 0.25);
        assert_eq!(cfg.source.burst, DEFAULT_SOURCE_BURST);
        assert_eq!(cfg.source.refill_per_sec, DEFAULT_SOURCE_REFILL_PER_SEC);
        assert_eq!(cfg.max_tracked_keys, 500);
        assert_eq!(
            LoginRateLimitConfig::from_lookup(|_| None),
            LoginRateLimitConfig::default()
        );
    }

    /// Review of #3270: a refused-by-source attempt used to insert and keep
    /// a principal bucket keyed by the full attacker-chosen username.
    #[test]
    fn source_refusal_leaves_no_principal_bucket_and_keys_are_fixed_size() {
        let clock = ManualClock::new();
        let mut cfg = config((10, 1.0), (1, 0.001));
        cfg.max_tracked_keys = 10_000;
        let limiter = LoginRateLimiter::with_clock(cfg, clock);
        let mut admitted = 0;
        for i in 0..1_000u32 {
            let name = format!("{i:08}{}", "x".repeat(64 * 1024));
            if limiter.check(&name, ip(1)).is_ok() {
                admitted += 1;
            }
        }
        assert_eq!(
            admitted, 1,
            "only the first attempt passes the source bucket"
        );
        assert_eq!(limiter.tracked_keys(LoginRateScope::Principal), 1);
        assert_eq!(std::mem::size_of::<PrincipalKey>(), 16);
    }

    /// Review of #3270: behind a gateway every peer is the gateway address.
    /// With the default (source scope off) one abuser spraying usernames
    /// cannot starve the other principals.
    #[test]
    fn default_config_does_not_let_a_shared_gateway_address_starve_logins() {
        let clock = ManualClock::new();
        let limiter = LoginRateLimiter::with_clock(LoginRateLimitConfig::default(), clock.clone());
        assert!(!limiter.config().source.is_enabled());
        let gateway = ip(254);
        for i in 0..20 {
            limiter.check(&format!("junk-{i}"), gateway).unwrap();
        }
        let mut legit_ok = 0;
        for t in 0..300 {
            clock.advance(Duration::from_millis(500));
            let _ = limiter.check(&format!("junk-x{t}"), gateway);
            if limiter.check(&format!("legit-{}", t % 50), gateway).is_ok() {
                legit_ok += 1;
            }
        }
        assert_eq!(legit_ok, 300);
        assert_eq!(limiter.tracked_keys(LoginRateScope::Source), 0);
    }

    /// Review of #3270: one IPv6 /64 must not yield unlimited source
    /// buckets, and IPv4-mapped IPv6 shares the IPv4 bucket.
    #[test]
    fn ipv6_is_masked_to_64_and_mapped_ipv4_is_folded() {
        use std::net::Ipv6Addr;
        let limiter = LoginRateLimiter::new(config((0, 0.0), (1, 0.001)));
        let base = 0x2001_0db8_0000_0001u128 << 64;
        limiter
            .check("x", Some(IpAddr::V6(Ipv6Addr::from(base | 1))))
            .unwrap();
        assert_eq!(
            limiter
                .check("x", Some(IpAddr::V6(Ipv6Addr::from(base | 0xffff))))
                .unwrap_err()
                .scope,
            LoginRateScope::Source
        );
        limiter
            .check("x", Some(IpAddr::V6(Ipv6Addr::from(base + (1u128 << 64)))))
            .expect("the next /64 has its own bucket");

        limiter.check("x", ip(9)).unwrap();
        let mapped = Ipv4Addr::new(10, 0, 0, 9).to_ipv6_mapped();
        assert!(limiter.check("x", Some(IpAddr::V6(mapped))).is_err());
    }

    /// Review of #3270: a flood refused by the source bucket must not evict
    /// (and so reset) a drained victim principal.
    #[test]
    fn refused_flood_does_not_reset_a_drained_principal() {
        let clock = ManualClock::new();
        let mut cfg = config((10, 1.0), (1, 0.0001));
        cfg.max_tracked_keys = 1_000;
        let limiter = LoginRateLimiter::with_clock(cfg, clock.clone());
        for _ in 0..10 {
            let _ = limiter.check("victim", None);
        }
        assert!(limiter.check("victim", None).is_err());
        clock.advance(Duration::from_millis(10));
        for i in 0..20_000 {
            let _ = limiter.check(&format!("spray-{i}"), ip(3));
        }
        assert!(limiter.check("victim", None).is_err());
    }

    #[test]
    fn source_refusal_reports_the_later_of_both_waits() {
        let clock = ManualClock::new();
        let limiter = LoginRateLimiter::with_clock(config((1, 0.1), (1, 1.0)), clock.clone());
        limiter.check("svc", ip(1)).unwrap();
        // Principal empty for 10 s, source for 1 s: the source refuses, but
        // the client must wait for the principal too.
        let refused = limiter.check("svc", ip(1)).unwrap_err();
        assert_eq!(refused.scope, LoginRateScope::Source);
        assert_eq!(refused.retry_after_secs, 10);
        // A principal without a bucket is not created by the peek.
        assert!(limiter.check("other", ip(1)).is_err());
        assert_eq!(limiter.tracked_keys(LoginRateScope::Principal), 1);
    }
}
