//! Failure-driven login guard: source bans and a per-account delay.
//!
//! [`super::login_rate_limit`] bounds the *volume* of password logins,
//! successful or not. This guard looks only at *failed* logins (wrong
//! password, unknown or disabled account) and adds two independent layers.
//! A successful login never counts against either.
//!
//! * **Source ban** (fail2ban `maxretry` / `findtime` / `bantime`):
//!   `max_retry` failures from one source within `find_time` ban that source
//!   for `ban_time`. Each further ban of the same source within the history
//!   window lasts twice as long as the previous one (fail2ban's
//!   `bantime.increment` formula, `ban_time * factor * 2^(n-1)`), capped at
//!   `max_time`. A source banned `recidive_max_bans` times within
//!   `recidive_find_time` gets the recidive ban (`recidive_ban_time`, a week
//!   by default), like fail2ban's `recidive` jail. A success from the same
//!   source does not clear its failures: an attacker who owns one valid
//!   account cannot launder failures against other accounts with it.
//!   **Off by default**: the key is the transport peer, and behind a gateway
//!   that does not preserve client addresses every caller shares the
//!   gateway's address, so one abuser would ban everybody.
//! * **Account delay** (MySQL `connection_control`): from the
//!   `delay_threshold`-th consecutive failure on one account, the next
//!   attempt is admitted no earlier than
//!   `min_delay * (failures - threshold + 1)`, capped at `max_delay`. An
//!   early attempt is refused with
//!   `Retry-After` instead of being held, so a delayed login costs no worker
//!   thread, no lock and no connection slot. While the delay is active only
//!   one attempt per delay window is admitted, so parallel connections do
//!   not multiply the guessing rate. A success resets the account. The
//!   delay is bounded, so a third party who knows a victim's username can
//!   slow the victim's logins but never lock the account out. On by
//!   default.
//! * **Account lock** (MySQL `FAILED_LOGIN_ATTEMPTS` / `PASSWORD_LOCK_TIME`):
//!   `lock_failures` consecutive failures lock the account for `lock_time`;
//!   even the right password is refused until it expires. Off by default,
//!   because anyone who knows a username can lock its owner out.
//!
//! Account state is keyed by the same 16-byte BLAKE3 digest of the presented
//! `(tenant, username)` as the rate limiter, for existing and unknown
//! accounts alike, so neither the delay nor the lock tells an attacker
//! whether an account exists.
//!
//! The check runs before the Argon2 verification and the ledger append, and
//! takes no entry: only a recorded failure creates one. State is in memory,
//! per node, and bounded by `max_tracked_keys` per scope; expired entries
//! are swept, and when a map is full the oldest inactive entries go first.

use std::collections::{HashMap, VecDeque};
use std::hash::Hash;
use std::net::{IpAddr, Ipv6Addr};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::Mutex;

use super::login_rate_limit::{
    principal_key, source_key, LoginClock, LoginRateLimited, LoginRateScope, PrincipalKey,
    SystemLoginClock,
};

/// fail2ban's shipped `maxretry`. The source ban is opt-in; this is the
/// value it uses once enabled with `REDDB_AUTH_BAN_SOURCE=on`.
pub const DEFAULT_SOURCE_MAX_RETRY: u32 = 5;
/// fail2ban's shipped `findtime` (10 minutes).
pub const DEFAULT_SOURCE_FIND_TIME: Duration = Duration::from_secs(600);
/// fail2ban's shipped `bantime` (10 minutes).
pub const DEFAULT_SOURCE_BAN_TIME: Duration = Duration::from_secs(600);
/// fail2ban's `bantime.factor` default.
pub const DEFAULT_SOURCE_BAN_FACTOR: f64 = 1.0;
/// Cap for the doubling ban time (fail2ban leaves `bantime.maxtime` unset).
pub const DEFAULT_SOURCE_MAX_TIME: Duration = Duration::from_secs(24 * 3600);
/// fail2ban's `recidive` jail inherits `maxretry = 5`.
pub const DEFAULT_RECIDIVE_MAX_BANS: u32 = 5;
/// fail2ban's `recidive` `findtime` (1 day). Also how long a source's past
/// bans are remembered for the doubling.
pub const DEFAULT_RECIDIVE_FIND_TIME: Duration = Duration::from_secs(24 * 3600);
/// fail2ban's `recidive` `bantime` (1 week).
pub const DEFAULT_RECIDIVE_BAN_TIME: Duration = Duration::from_secs(7 * 24 * 3600);
/// Sources never banned by default: loopback (local tools and sidecars).
pub const DEFAULT_IGNORE_CIDRS: &str = "127.0.0.0/8,::1/128";
/// Consecutive failures before the account delay starts. MySQL ships 3; a
/// little more slack here because the delay is on by default.
pub const DEFAULT_ACCOUNT_DELAY_THRESHOLD: u32 = 5;
/// MySQL's `connection_control_min_connection_delay` (1 s).
pub const DEFAULT_ACCOUNT_MIN_DELAY: Duration = Duration::from_secs(1);
/// Cap on the account delay. MySQL leaves it effectively unbounded; a low
/// cap is what keeps the delay from becoming a third-party lockout.
pub const DEFAULT_ACCOUNT_MAX_DELAY: Duration = Duration::from_secs(30);
/// Consecutive failures are forgotten after this long without a failure.
pub const DEFAULT_ACCOUNT_FAILURE_RESET: Duration = Duration::from_secs(900);
/// Account lock is opt-in.
pub const DEFAULT_ACCOUNT_LOCK_FAILURES: u32 = 0;
/// Lock duration once enabled.
pub const DEFAULT_ACCOUNT_LOCK_TIME: Duration = Duration::from_secs(900);
/// Default cap on tracked entries per scope.
pub const DEFAULT_MAX_TRACKED_KEYS: usize = 10_000;

/// Upper bound on `max_retry`: it sizes a per-source ring of timestamps.
const MAX_SOURCE_MAX_RETRY: u32 = 1_000;
/// Past bans remembered per source (enough for 2^63 doubling).
const MAX_REMEMBERED_BANS: usize = 64;
/// Ban audit events: at most this many in a burst, then one per 10 s.
const BAN_AUDIT_BURST: f64 = 30.0;
const BAN_AUDIT_REFILL_PER_SEC: f64 = 0.1;
const SWEEP_INTERVAL: Duration = Duration::from_secs(60);

pub const ENV_SOURCE_BAN: &str = "REDDB_AUTH_BAN_SOURCE";
pub const ENV_SOURCE_MAX_RETRY: &str = "REDDB_AUTH_BAN_MAXRETRY";
pub const ENV_SOURCE_FIND_TIME_SECS: &str = "REDDB_AUTH_BAN_FINDTIME_SECS";
pub const ENV_SOURCE_BAN_TIME_SECS: &str = "REDDB_AUTH_BAN_BANTIME_SECS";
pub const ENV_SOURCE_BAN_FACTOR: &str = "REDDB_AUTH_BAN_FACTOR";
pub const ENV_SOURCE_MAX_TIME_SECS: &str = "REDDB_AUTH_BAN_MAXTIME_SECS";
pub const ENV_RECIDIVE_MAX_BANS: &str = "REDDB_AUTH_BAN_RECIDIVE_MAXBANS";
pub const ENV_RECIDIVE_FIND_TIME_SECS: &str = "REDDB_AUTH_BAN_RECIDIVE_FINDTIME_SECS";
pub const ENV_RECIDIVE_BAN_TIME_SECS: &str = "REDDB_AUTH_BAN_RECIDIVE_BANTIME_SECS";
pub const ENV_IGNORE_CIDRS: &str = "REDDB_AUTH_BAN_IGNORE_CIDRS";
pub const ENV_ACCOUNT_DELAY_THRESHOLD: &str = "REDDB_AUTH_ACCOUNT_DELAY_THRESHOLD";
pub const ENV_ACCOUNT_MIN_DELAY_MS: &str = "REDDB_AUTH_ACCOUNT_DELAY_MIN_MS";
pub const ENV_ACCOUNT_MAX_DELAY_MS: &str = "REDDB_AUTH_ACCOUNT_DELAY_MAX_MS";
pub const ENV_ACCOUNT_FAILURE_RESET_SECS: &str = "REDDB_AUTH_ACCOUNT_FAILURE_RESET_SECS";
pub const ENV_ACCOUNT_LOCK_FAILURES: &str = "REDDB_AUTH_ACCOUNT_LOCK_FAILURES";
pub const ENV_ACCOUNT_LOCK_SECS: &str = "REDDB_AUTH_ACCOUNT_LOCK_SECS";
pub const ENV_MAX_TRACKED_KEYS: &str = "REDDB_AUTH_LOGIN_GUARD_MAX_KEYS";

/// An IPv4 or IPv6 network. IPv4-mapped IPv6 addresses match IPv4 networks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IpCidr {
    network: IpAddr,
    prefix: u8,
}

impl IpCidr {
    /// `addr/prefix`, or a bare address (a host network).
    pub fn parse(text: &str) -> Option<Self> {
        let (addr, prefix) = match text.trim().split_once('/') {
            Some((addr, prefix)) => (addr.trim(), Some(prefix.trim().parse::<u8>().ok()?)),
            None => (text.trim(), None),
        };
        let network = fold_mapped(addr.parse::<IpAddr>().ok()?);
        let max = if network.is_ipv4() { 32 } else { 128 };
        let prefix = prefix.unwrap_or(max);
        (prefix <= max).then(|| Self {
            network: mask(network, prefix),
            prefix,
        })
    }

    pub fn contains(&self, ip: IpAddr) -> bool {
        let ip = fold_mapped(ip);
        ip.is_ipv4() == self.network.is_ipv4() && mask(ip, self.prefix) == self.network
    }
}

impl std::fmt::Display for IpCidr {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}/{}", self.network, self.prefix)
    }
}

fn fold_mapped(ip: IpAddr) -> IpAddr {
    match ip {
        IpAddr::V6(v6) => v6.to_ipv4_mapped().map_or(ip, IpAddr::V4),
        IpAddr::V4(_) => ip,
    }
}

fn mask(ip: IpAddr, prefix: u8) -> IpAddr {
    match ip {
        IpAddr::V4(v4) => {
            let bits = u32::from(v4);
            let mask = u32::MAX.checked_shl(32 - u32::from(prefix)).unwrap_or(0);
            IpAddr::V4((bits & mask).into())
        }
        IpAddr::V6(v6) => {
            let bits = u128::from(v6);
            let mask = u128::MAX.checked_shl(128 - u32::from(prefix)).unwrap_or(0);
            IpAddr::V6(Ipv6Addr::from(bits & mask))
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct SourceBanConfig {
    pub enabled: bool,
    pub max_retry: u32,
    pub find_time: Duration,
    pub ban_time: Duration,
    pub factor: f64,
    pub max_time: Duration,
    /// `0` disables the recidive tier.
    pub recidive_max_bans: u32,
    /// Window for the recidive count, and how long past bans are remembered
    /// for the doubling.
    pub recidive_find_time: Duration,
    pub recidive_ban_time: Duration,
    /// Sources that are never banned and whose failures are not counted.
    pub ignore: Vec<IpCidr>,
}

impl SourceBanConfig {
    pub fn is_enabled(&self) -> bool {
        self.enabled && self.max_retry > 0 && !self.ban_time.is_zero()
    }

    fn is_ignored(&self, ip: IpAddr) -> bool {
        self.ignore.iter().any(|cidr| cidr.contains(ip))
    }

    /// Length of the `n`-th ban (1-based) within the history window.
    fn ban_duration(&self, n: u32) -> (Duration, bool) {
        let doubling = 2f64.powi(n.saturating_sub(1).min(20) as i32);
        let mut secs = self.ban_time.as_secs_f64() * self.factor * doubling;
        if !self.max_time.is_zero() {
            secs = secs.min(self.max_time.as_secs_f64());
        }
        let mut duration = Duration::from_secs_f64(secs.max(1.0));
        let recidive = self.recidive_max_bans > 0 && n >= self.recidive_max_bans;
        if recidive {
            duration = duration.max(self.recidive_ban_time);
        }
        (duration, recidive)
    }
}

impl Default for SourceBanConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            max_retry: DEFAULT_SOURCE_MAX_RETRY,
            find_time: DEFAULT_SOURCE_FIND_TIME,
            ban_time: DEFAULT_SOURCE_BAN_TIME,
            factor: DEFAULT_SOURCE_BAN_FACTOR,
            max_time: DEFAULT_SOURCE_MAX_TIME,
            recidive_max_bans: DEFAULT_RECIDIVE_MAX_BANS,
            recidive_find_time: DEFAULT_RECIDIVE_FIND_TIME,
            recidive_ban_time: DEFAULT_RECIDIVE_BAN_TIME,
            ignore: parse_cidrs(DEFAULT_IGNORE_CIDRS),
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct AccountGuardConfig {
    /// `0` disables the delay.
    pub delay_threshold: u32,
    pub min_delay: Duration,
    pub max_delay: Duration,
    pub failure_reset: Duration,
    /// `0` disables the lock.
    pub lock_failures: u32,
    pub lock_time: Duration,
}

impl AccountGuardConfig {
    fn delay_enabled(&self) -> bool {
        self.delay_threshold > 0 && !self.min_delay.is_zero()
    }

    fn lock_enabled(&self) -> bool {
        self.lock_failures > 0 && !self.lock_time.is_zero()
    }

    fn is_enabled(&self) -> bool {
        self.delay_enabled() || self.lock_enabled()
    }

    /// Wait after the `failures`-th consecutive failure; zero below the
    /// threshold. Grows by `min_delay` per failure, capped at `max_delay`.
    fn delay_after(&self, failures: u32) -> Duration {
        if !self.delay_enabled() || failures < self.delay_threshold {
            return Duration::ZERO;
        }
        let steps = failures - self.delay_threshold + 1;
        self.min_delay
            .saturating_mul(steps)
            .min(self.max_delay.max(self.min_delay))
    }

    /// Never forget failures while a delay could still be running.
    fn effective_reset(&self) -> Duration {
        self.failure_reset.max(self.max_delay)
    }
}

impl Default for AccountGuardConfig {
    fn default() -> Self {
        Self {
            delay_threshold: DEFAULT_ACCOUNT_DELAY_THRESHOLD,
            min_delay: DEFAULT_ACCOUNT_MIN_DELAY,
            max_delay: DEFAULT_ACCOUNT_MAX_DELAY,
            failure_reset: DEFAULT_ACCOUNT_FAILURE_RESET,
            lock_failures: DEFAULT_ACCOUNT_LOCK_FAILURES,
            lock_time: DEFAULT_ACCOUNT_LOCK_TIME,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct LoginGuardConfig {
    pub source: SourceBanConfig,
    pub account: AccountGuardConfig,
    pub max_tracked_keys: usize,
}

impl Default for LoginGuardConfig {
    fn default() -> Self {
        Self {
            source: SourceBanConfig::default(),
            account: AccountGuardConfig::default(),
            max_tracked_keys: DEFAULT_MAX_TRACKED_KEYS,
        }
    }
}

impl LoginGuardConfig {
    /// Defaults overridden by the environment.
    pub fn from_env() -> Self {
        Self::from_lookup(|name| std::env::var(name).ok())
    }

    /// Defaults overridden by `lookup`. An invalid value keeps the default
    /// and logs a warning instead of failing the boot.
    pub fn from_lookup(lookup: impl Fn(&str) -> Option<String>) -> Self {
        let mut config = Self::default();
        let read = |name: &str| lookup(name).map(|v| v.trim().to_string());
        let source = &mut config.source;
        if let Some(value) = read(ENV_SOURCE_BAN) {
            match value.to_ascii_lowercase().as_str() {
                "on" | "true" | "1" => source.enabled = true,
                "off" | "false" | "0" => source.enabled = false,
                _ => warn_invalid(ENV_SOURCE_BAN, &value),
            }
        }
        if let Some(value) = read(ENV_SOURCE_MAX_RETRY) {
            parse_into(&mut source.max_retry, ENV_SOURCE_MAX_RETRY, &value);
            source.max_retry = source.max_retry.min(MAX_SOURCE_MAX_RETRY);
        }
        read_secs(&read, ENV_SOURCE_FIND_TIME_SECS, &mut source.find_time);
        read_secs(&read, ENV_SOURCE_BAN_TIME_SECS, &mut source.ban_time);
        if let Some(value) = read(ENV_SOURCE_BAN_FACTOR) {
            match value.parse::<f64>() {
                Ok(f) if f.is_finite() && f > 0.0 => source.factor = f,
                _ => warn_invalid(ENV_SOURCE_BAN_FACTOR, &value),
            }
        }
        read_secs(&read, ENV_SOURCE_MAX_TIME_SECS, &mut source.max_time);
        if let Some(value) = read(ENV_RECIDIVE_MAX_BANS) {
            parse_into(&mut source.recidive_max_bans, ENV_RECIDIVE_MAX_BANS, &value);
        }
        read_secs(
            &read,
            ENV_RECIDIVE_FIND_TIME_SECS,
            &mut source.recidive_find_time,
        );
        read_secs(
            &read,
            ENV_RECIDIVE_BAN_TIME_SECS,
            &mut source.recidive_ban_time,
        );
        if let Some(value) = read(ENV_IGNORE_CIDRS) {
            source.ignore = parse_cidrs(&value);
        }

        let account = &mut config.account;
        if let Some(value) = read(ENV_ACCOUNT_DELAY_THRESHOLD) {
            parse_into(
                &mut account.delay_threshold,
                ENV_ACCOUNT_DELAY_THRESHOLD,
                &value,
            );
        }
        read_millis(&read, ENV_ACCOUNT_MIN_DELAY_MS, &mut account.min_delay);
        read_millis(&read, ENV_ACCOUNT_MAX_DELAY_MS, &mut account.max_delay);
        read_secs(
            &read,
            ENV_ACCOUNT_FAILURE_RESET_SECS,
            &mut account.failure_reset,
        );
        if let Some(value) = read(ENV_ACCOUNT_LOCK_FAILURES) {
            parse_into(
                &mut account.lock_failures,
                ENV_ACCOUNT_LOCK_FAILURES,
                &value,
            );
        }
        read_secs(&read, ENV_ACCOUNT_LOCK_SECS, &mut account.lock_time);

        if let Some(value) = read(ENV_MAX_TRACKED_KEYS) {
            parse_into(&mut config.max_tracked_keys, ENV_MAX_TRACKED_KEYS, &value);
            config.max_tracked_keys = config.max_tracked_keys.max(1);
        }
        config
    }
}

fn warn_invalid(name: &str, value: &str) {
    tracing::warn!(
        target: "reddb::security",
        knob = name,
        value,
        "ignoring invalid login guard setting"
    );
}

fn parse_into<T: std::str::FromStr>(slot: &mut T, name: &str, value: &str) {
    match value.parse::<T>() {
        Ok(parsed) => *slot = parsed,
        Err(_) => warn_invalid(name, value),
    }
}

fn read_secs(read: &impl Fn(&str) -> Option<String>, name: &str, slot: &mut Duration) {
    if let Some(value) = read(name) {
        let mut secs = slot.as_secs();
        parse_into(&mut secs, name, &value);
        *slot = Duration::from_secs(secs);
    }
}

fn read_millis(read: &impl Fn(&str) -> Option<String>, name: &str, slot: &mut Duration) {
    if let Some(value) = read(name) {
        let mut millis = u64::try_from(slot.as_millis()).unwrap_or(u64::MAX);
        parse_into(&mut millis, name, &value);
        *slot = Duration::from_millis(millis);
    }
}

fn parse_cidrs(text: &str) -> Vec<IpCidr> {
    text.split(|c: char| c == ',' || c.is_whitespace())
        .filter(|item| !item.is_empty())
        .filter_map(|item| {
            let parsed = IpCidr::parse(item);
            if parsed.is_none() {
                warn_invalid(ENV_IGNORE_CIDRS, item);
            }
            parsed
        })
        .collect()
}

/// What a ban applies to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LoginBanTarget {
    /// The source key: an IPv4 address or an IPv6 /64.
    Source(IpAddr),
    /// The account whose failure was just recorded.
    Account,
}

/// A ban started by a recorded failure.
#[derive(Debug, Clone, PartialEq)]
pub struct LoginBan {
    pub target: LoginBanTarget,
    pub duration: Duration,
    /// Bans of this target within the history window, this one included.
    pub ban_number: u32,
    pub recidive: bool,
    /// Whether this ban should reach the audit ledger. Ban audits share one
    /// global token bucket so a flood of bans cannot flood the ledger.
    pub audit: bool,
    /// Bans not audited since the previous audited one.
    pub audit_suppressed: u64,
}

#[derive(Debug, Clone)]
struct SourceEntry {
    /// Failures within `find_time`, oldest first, at most `max_retry`.
    failures: VecDeque<Instant>,
    /// Ban starts within `recidive_find_time`, oldest first.
    bans: VecDeque<Instant>,
    banned_until: Option<Instant>,
    last_activity: Instant,
}

impl SourceEntry {
    fn new(now: Instant) -> Self {
        Self {
            failures: VecDeque::new(),
            bans: VecDeque::new(),
            banned_until: None,
            last_activity: now,
        }
    }

    fn is_banned(&self, now: Instant) -> bool {
        self.banned_until.is_some_and(|until| until > now)
    }

    fn is_idle(&self, config: &SourceBanConfig, now: Instant) -> bool {
        !self.is_banned(now)
            && self
                .failures
                .back()
                .is_none_or(|last| now.saturating_duration_since(*last) >= config.find_time)
            && self.bans.back().is_none_or(|last| {
                now.saturating_duration_since(*last) >= config.recidive_find_time
            })
    }
}

#[derive(Debug, Clone)]
struct AccountEntry {
    consecutive: u32,
    last_failure: Instant,
    not_before: Option<Instant>,
    locked_until: Option<Instant>,
}

impl AccountEntry {
    fn is_locked(&self, now: Instant) -> bool {
        self.locked_until.is_some_and(|until| until > now)
    }

    fn is_idle(&self, config: &AccountGuardConfig, now: Instant) -> bool {
        !self.is_locked(now)
            && self.not_before.is_none_or(|t| t <= now)
            && now.saturating_duration_since(self.last_failure) >= config.effective_reset()
    }

    /// Forget a served lock and stale failures before using the entry.
    fn expire(&mut self, config: &AccountGuardConfig, now: Instant) {
        let lock_served = self.locked_until.is_some_and(|until| until <= now);
        let stale = now.saturating_duration_since(self.last_failure) >= config.effective_reset();
        if lock_served || stale {
            self.consecutive = 0;
            self.not_before = None;
            self.locked_until = None;
        }
    }
}

struct State {
    sources: HashMap<IpAddr, SourceEntry>,
    accounts: HashMap<PrincipalKey, AccountEntry>,
    last_sweep: Instant,
    audit_tokens: f64,
    audit_updated: Instant,
    audit_suppressed: u64,
}

/// One tracked source, for the admin listing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourceView {
    pub source: IpAddr,
    pub banned_for_secs: Option<u64>,
    pub recent_failures: usize,
    pub recent_bans: usize,
}

/// One tracked account, for the admin listing. Accounts are kept by digest
/// only; the name is never stored.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AccountView {
    pub key: String,
    pub consecutive_failures: u32,
    pub delayed_for_secs: Option<u64>,
    pub locked_for_secs: Option<u64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LoginGuardCounter {
    /// Failed logins recorded.
    Failures,
    RefusedSourceBan,
    RefusedAccountDelay,
    RefusedAccountLock,
    SourceBans,
    RecidiveBans,
    AccountLocks,
    /// Bans not written to the ledger because of the audit rate limit.
    BanAuditsSuppressed,
}

#[derive(Default)]
struct Counters {
    failures: AtomicU64,
    refused_source_ban: AtomicU64,
    refused_account_delay: AtomicU64,
    refused_account_lock: AtomicU64,
    source_bans: AtomicU64,
    recidive_bans: AtomicU64,
    account_locks: AtomicU64,
    ban_audits_suppressed: AtomicU64,
}

impl Counters {
    fn get(&self, counter: LoginGuardCounter) -> &AtomicU64 {
        match counter {
            LoginGuardCounter::Failures => &self.failures,
            LoginGuardCounter::RefusedSourceBan => &self.refused_source_ban,
            LoginGuardCounter::RefusedAccountDelay => &self.refused_account_delay,
            LoginGuardCounter::RefusedAccountLock => &self.refused_account_lock,
            LoginGuardCounter::SourceBans => &self.source_bans,
            LoginGuardCounter::RecidiveBans => &self.recidive_bans,
            LoginGuardCounter::AccountLocks => &self.account_locks,
            LoginGuardCounter::BanAuditsSuppressed => &self.ban_audits_suppressed,
        }
    }

    fn bump(&self, counter: LoginGuardCounter) {
        self.get(counter).fetch_add(1, Ordering::Relaxed);
    }
}

pub struct LoginGuard {
    config: LoginGuardConfig,
    clock: Arc<dyn LoginClock>,
    state: Mutex<State>,
    counters: Counters,
}

impl std::fmt::Debug for LoginGuard {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LoginGuard")
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

fn ceil_secs(duration: Duration) -> u64 {
    let secs = duration.as_secs();
    let secs = if duration.subsec_nanos() > 0 {
        secs.saturating_add(1)
    } else {
        secs
    };
    secs.max(1)
}

impl LoginGuard {
    pub fn new(config: LoginGuardConfig) -> Self {
        Self::with_clock(config, Arc::new(SystemLoginClock))
    }

    pub fn with_clock(config: LoginGuardConfig, clock: Arc<dyn LoginClock>) -> Self {
        let now = clock.now();
        Self {
            state: Mutex::new(State {
                sources: HashMap::new(),
                accounts: HashMap::new(),
                last_sweep: now,
                audit_tokens: BAN_AUDIT_BURST,
                audit_updated: now,
                audit_suppressed: 0,
            }),
            config,
            clock,
            counters: Counters::default(),
        }
    }

    pub fn config(&self) -> &LoginGuardConfig {
        &self.config
    }

    pub fn counter(&self, counter: LoginGuardCounter) -> u64 {
        self.counters.get(counter).load(Ordering::Relaxed)
    }

    /// The source key this guard tracks for `source`, or `None` when the
    /// source scope is off, the address is unknown or it is ignored.
    fn tracked_source(&self, source: Option<IpAddr>) -> Option<IpAddr> {
        let ip = source?;
        let config = &self.config.source;
        (config.is_enabled() && !config.is_ignored(ip)).then(|| source_key(ip))
    }

    fn tracked_account(&self, principal: &str) -> Option<PrincipalKey> {
        self.config
            .account
            .is_enabled()
            .then(|| principal_key(principal))
    }

    /// Admit one login attempt. Refuses a banned source, a locked account,
    /// or an account still inside its delay window, before any credential
    /// work. Never creates an entry. While an account's delay is active,
    /// admitting an attempt reserves the next window, so concurrent
    /// attempts are refused until this one's outcome is recorded.
    pub fn check(&self, principal: &str, source: Option<IpAddr>) -> Result<(), LoginRateLimited> {
        let source = self.tracked_source(source);
        let account = self.tracked_account(principal);
        if source.is_none() && account.is_none() {
            return Ok(());
        }
        let now = self.clock.now();
        let mut state = self.state.lock();
        if let Some(ip) = source {
            if let Some(until) = state
                .sources
                .get(&ip)
                .and_then(|entry| entry.banned_until)
                .filter(|until| *until > now)
            {
                self.counters.bump(LoginGuardCounter::RefusedSourceBan);
                return Err(LoginRateLimited {
                    scope: LoginRateScope::SourceBan,
                    retry_after_secs: ceil_secs(until - now),
                });
            }
        }
        let Some(key) = account else {
            return Ok(());
        };
        let config = &self.config.account;
        let Some(entry) = state.accounts.get_mut(&key) else {
            return Ok(());
        };
        entry.expire(config, now);
        if let Some(until) = entry.locked_until.filter(|until| *until > now) {
            self.counters.bump(LoginGuardCounter::RefusedAccountLock);
            return Err(LoginRateLimited {
                scope: LoginRateScope::AccountLock,
                retry_after_secs: ceil_secs(until - now),
            });
        }
        let delay = config.delay_after(entry.consecutive);
        if delay.is_zero() {
            return Ok(());
        }
        if let Some(not_before) = entry.not_before.filter(|t| *t > now) {
            self.counters.bump(LoginGuardCounter::RefusedAccountDelay);
            return Err(LoginRateLimited {
                scope: LoginRateScope::AccountDelay,
                retry_after_secs: ceil_secs(not_before - now),
            });
        }
        entry.not_before = Some(now + delay);
        Ok(())
    }

    /// Record a failed login (bad password, unknown or disabled account).
    /// Returns the bans it started, at most one per scope.
    pub fn record_failure(&self, principal: &str, source: Option<IpAddr>) -> Vec<LoginBan> {
        let source = self.tracked_source(source);
        let account = self.tracked_account(principal);
        if source.is_none() && account.is_none() {
            return Vec::new();
        }
        self.counters.bump(LoginGuardCounter::Failures);
        let now = self.clock.now();
        let max_keys = self.config.max_tracked_keys.max(1);
        let mut state = self.state.lock();
        if now.saturating_duration_since(state.last_sweep) >= SWEEP_INTERVAL {
            self.sweep(&mut state, now);
        }
        let mut bans = Vec::new();
        if let Some(ip) = source {
            if let Some(ban) = self.source_failure(&mut state, ip, now, max_keys) {
                bans.push(ban);
            }
        }
        if let Some(key) = account {
            if let Some(ban) = self.account_failure(&mut state, key, now, max_keys) {
                bans.push(ban);
            }
        }
        for ban in &mut bans {
            self.gate_audit(&mut state, ban, now);
        }
        bans
    }

    /// Record a successful login: the account's consecutive failures, delay
    /// and reservation are cleared. The source's failures are kept.
    pub fn record_success(&self, principal: &str) {
        if let Some(key) = self.tracked_account(principal) {
            self.state.lock().accounts.remove(&key);
        }
    }

    fn source_failure(
        &self,
        state: &mut State,
        ip: IpAddr,
        now: Instant,
        max_keys: usize,
    ) -> Option<LoginBan> {
        let config = &self.config.source;
        if !state.sources.contains_key(&ip) && state.sources.len() >= max_keys {
            make_room(
                &mut state.sources,
                max_keys,
                |e| e.is_idle(config, now),
                |e| (e.is_banned(now), e.last_activity),
            );
        }
        let entry = state
            .sources
            .entry(ip)
            .or_insert_with(|| SourceEntry::new(now));
        entry.last_activity = now;
        if entry.is_banned(now) {
            // Admitted before the ban started; the ban already covers it.
            return None;
        }
        while entry
            .failures
            .front()
            .is_some_and(|t| now.saturating_duration_since(*t) >= config.find_time)
        {
            entry.failures.pop_front();
        }
        entry.failures.push_back(now);
        while entry.failures.len() > config.max_retry as usize {
            entry.failures.pop_front();
        }
        if entry.failures.len() < config.max_retry as usize {
            return None;
        }
        entry.failures.clear();
        while entry
            .bans
            .front()
            .is_some_and(|t| now.saturating_duration_since(*t) >= config.recidive_find_time)
        {
            entry.bans.pop_front();
        }
        entry.bans.push_back(now);
        if entry.bans.len() > MAX_REMEMBERED_BANS {
            entry.bans.pop_front();
        }
        let ban_number = u32::try_from(entry.bans.len()).unwrap_or(u32::MAX);
        let (duration, recidive) = config.ban_duration(ban_number);
        entry.banned_until = Some(now + duration);
        self.counters.bump(LoginGuardCounter::SourceBans);
        if recidive {
            self.counters.bump(LoginGuardCounter::RecidiveBans);
        }
        Some(LoginBan {
            target: LoginBanTarget::Source(ip),
            duration,
            ban_number,
            recidive,
            audit: false,
            audit_suppressed: 0,
        })
    }

    fn account_failure(
        &self,
        state: &mut State,
        key: PrincipalKey,
        now: Instant,
        max_keys: usize,
    ) -> Option<LoginBan> {
        let config = &self.config.account;
        if !state.accounts.contains_key(&key) && state.accounts.len() >= max_keys {
            make_room(
                &mut state.accounts,
                max_keys,
                |e| e.is_idle(config, now),
                |e| {
                    let delayed = config.delay_enabled() && e.consecutive >= config.delay_threshold;
                    let active = e.is_locked(now) || delayed;
                    (active, e.last_failure)
                },
            );
        }
        let entry = state.accounts.entry(key).or_insert(AccountEntry {
            consecutive: 0,
            last_failure: now,
            not_before: None,
            locked_until: None,
        });
        entry.expire(config, now);
        if entry.is_locked(now) {
            return None;
        }
        entry.consecutive = entry.consecutive.saturating_add(1);
        entry.last_failure = now;
        let delay = config.delay_after(entry.consecutive);
        entry.not_before = (!delay.is_zero()).then(|| now + delay);
        if !config.lock_enabled() || entry.consecutive < config.lock_failures {
            return None;
        }
        entry.locked_until = Some(now + config.lock_time);
        self.counters.bump(LoginGuardCounter::AccountLocks);
        Some(LoginBan {
            target: LoginBanTarget::Account,
            duration: config.lock_time,
            ban_number: 1,
            recidive: false,
            audit: false,
            audit_suppressed: 0,
        })
    }

    fn gate_audit(&self, state: &mut State, ban: &mut LoginBan, now: Instant) {
        let elapsed = now
            .saturating_duration_since(state.audit_updated)
            .as_secs_f64();
        state.audit_tokens =
            (state.audit_tokens + elapsed * BAN_AUDIT_REFILL_PER_SEC).min(BAN_AUDIT_BURST);
        state.audit_updated = now;
        if state.audit_tokens >= 1.0 {
            state.audit_tokens -= 1.0;
            ban.audit = true;
            ban.audit_suppressed = std::mem::take(&mut state.audit_suppressed);
        } else {
            state.audit_suppressed = state.audit_suppressed.saturating_add(1);
            self.counters.bump(LoginGuardCounter::BanAuditsSuppressed);
        }
    }

    fn sweep(&self, state: &mut State, now: Instant) {
        let source = &self.config.source;
        let account = &self.config.account;
        state.sources.retain(|_, e| !e.is_idle(source, now));
        state.accounts.retain(|_, e| !e.is_idle(account, now));
        state.last_sweep = now;
    }

    /// Entries held per scope: `(sources, accounts)`.
    pub fn tracked_keys(&self) -> (usize, usize) {
        let state = self.state.lock();
        (state.sources.len(), state.accounts.len())
    }

    /// Bans in force now: `(sources, locked accounts)`.
    pub fn active_bans(&self) -> (usize, usize) {
        let now = self.clock.now();
        let state = self.state.lock();
        (
            state.sources.values().filter(|e| e.is_banned(now)).count(),
            state.accounts.values().filter(|e| e.is_locked(now)).count(),
        )
    }

    /// Every tracked entry that still restricts or counts against a caller.
    pub fn snapshot(&self) -> (Vec<SourceView>, Vec<AccountView>) {
        let now = self.clock.now();
        let state = self.state.lock();
        let remaining = |until: Option<Instant>| {
            until
                .filter(|until| *until > now)
                .map(|until| ceil_secs(until - now))
        };
        let mut sources: Vec<SourceView> = state
            .sources
            .iter()
            .filter(|(_, e)| !e.is_idle(&self.config.source, now))
            .map(|(ip, e)| SourceView {
                source: *ip,
                banned_for_secs: remaining(e.banned_until),
                recent_failures: e.failures.len(),
                recent_bans: e.bans.len(),
            })
            .collect();
        sources.sort_by_key(|v| std::cmp::Reverse(v.banned_for_secs));
        let mut accounts: Vec<AccountView> = state
            .accounts
            .iter()
            .filter(|(_, e)| !e.is_idle(&self.config.account, now))
            .map(|(key, e)| AccountView {
                key: hex::encode(key),
                consecutive_failures: e.consecutive,
                delayed_for_secs: remaining(e.not_before),
                locked_for_secs: remaining(e.locked_until),
            })
            .collect();
        accounts.sort_by_key(|v| std::cmp::Reverse((v.locked_for_secs, v.consecutive_failures)));
        (sources, accounts)
    }

    /// Lift a source's ban and forget its failures and ban history.
    pub fn release_source(&self, ip: IpAddr) -> bool {
        self.state.lock().sources.remove(&source_key(ip)).is_some()
    }

    /// Lift an account's delay or lock and forget its failures.
    pub fn release_account(&self, principal: &str) -> bool {
        self.state
            .lock()
            .accounts
            .remove(&principal_key(principal))
            .is_some()
    }

    /// Forget everything. Returns how many entries were dropped.
    pub fn release_all(&self) -> usize {
        let mut state = self.state.lock();
        let dropped = state.sources.len() + state.accounts.len();
        state.sources.clear();
        state.accounts.clear();
        dropped
    }
}

/// Free room for one more key: drop idle entries first (lossless), then the
/// eighth of the map that ranks lowest by `(active, last activity)`, so
/// inactive entries go before bans and delays, oldest first.
fn make_room<K: Eq + Hash + Clone, V>(
    map: &mut HashMap<K, V>,
    max_keys: usize,
    idle: impl Fn(&V) -> bool,
    rank: impl Fn(&V) -> (bool, Instant),
) {
    map.retain(|_, v| !idle(v));
    if map.len() < max_keys {
        return;
    }
    let mut ranks: Vec<(bool, Instant)> = map.values().map(&rank).collect();
    let evict = (ranks.len() / 8).max(1);
    let (_, cutoff, _) = ranks.select_nth_unstable(evict - 1);
    let cutoff = *cutoff;
    let mut removed = 0usize;
    map.retain(|_, v| {
        if removed < evict && rank(v) <= cutoff {
            removed += 1;
            false
        } else {
            true
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::login_rate_limit::tests::ManualClock;
    use std::net::Ipv4Addr;

    fn ip(last: u8) -> Option<IpAddr> {
        Some(IpAddr::V4(Ipv4Addr::new(203, 0, 113, last)))
    }

    fn source_config(max_retry: u32) -> LoginGuardConfig {
        LoginGuardConfig {
            source: SourceBanConfig {
                enabled: true,
                max_retry,
                find_time: Duration::from_secs(600),
                ban_time: Duration::from_secs(600),
                factor: 1.0,
                max_time: Duration::from_secs(4 * 3600),
                recidive_max_bans: 4,
                recidive_find_time: Duration::from_secs(24 * 3600),
                recidive_ban_time: Duration::from_secs(7 * 24 * 3600),
                ignore: parse_cidrs(DEFAULT_IGNORE_CIDRS),
            },
            account: AccountGuardConfig {
                delay_threshold: 0,
                lock_failures: 0,
                ..AccountGuardConfig::default()
            },
            max_tracked_keys: DEFAULT_MAX_TRACKED_KEYS,
        }
    }

    fn account_config(threshold: u32, lock: u32) -> LoginGuardConfig {
        LoginGuardConfig {
            source: SourceBanConfig::default(),
            account: AccountGuardConfig {
                delay_threshold: threshold,
                min_delay: Duration::from_secs(1),
                max_delay: Duration::from_secs(5),
                failure_reset: Duration::from_secs(900),
                lock_failures: lock,
                lock_time: Duration::from_secs(300),
            },
            max_tracked_keys: DEFAULT_MAX_TRACKED_KEYS,
        }
    }

    fn fail(guard: &LoginGuard, principal: &str, source: Option<IpAddr>) -> Vec<LoginBan> {
        guard.check(principal, source).expect("admitted");
        guard.record_failure(principal, source)
    }

    #[test]
    fn defaults_keep_source_bans_off_and_account_delay_on() {
        let cfg = LoginGuardConfig::default();
        assert!(!cfg.source.is_enabled());
        assert!(cfg.account.delay_enabled());
        assert!(!cfg.account.lock_enabled());
        assert_eq!(LoginGuardConfig::from_lookup(|_| None), cfg);
        // Behind a shared gateway address nothing is ever banned by source.
        let guard = LoginGuard::new(cfg);
        for i in 0..100 {
            let _ = guard.check(&format!("junk-{i}"), ip(1));
            guard.record_failure(&format!("junk-{i}"), ip(1));
        }
        guard
            .check("legit", ip(1))
            .expect("gateway address not banned");
        assert_eq!(guard.tracked_keys().0, 0);
    }

    #[test]
    fn max_retry_failures_within_find_time_ban_the_source() {
        let clock = ManualClock::new();
        let guard = LoginGuard::with_clock(source_config(3), clock.clone());
        assert!(fail(&guard, "a", ip(1)).is_empty());
        assert!(fail(&guard, "b", ip(1)).is_empty());
        let bans = fail(&guard, "c", ip(1));
        assert_eq!(bans.len(), 1);
        assert_eq!(bans[0].target, LoginBanTarget::Source(ip(1).unwrap()));
        assert_eq!(bans[0].duration, Duration::from_secs(600));
        assert!(bans[0].audit);
        let refused = guard.check("anyone", ip(1)).unwrap_err();
        assert_eq!(refused.scope, LoginRateScope::SourceBan);
        assert_eq!(refused.retry_after_secs, 600);
        // Another source is unaffected.
        guard.check("anyone", ip(2)).expect("other source admitted");
        clock.advance(Duration::from_secs(600));
        guard.check("anyone", ip(1)).expect("ban expired");
        assert_eq!(guard.counter(LoginGuardCounter::SourceBans), 1);
        assert_eq!(guard.counter(LoginGuardCounter::RefusedSourceBan), 1);
    }

    #[test]
    fn failures_outside_find_time_do_not_add_up() {
        let clock = ManualClock::new();
        let guard = LoginGuard::with_clock(source_config(3), clock.clone());
        for _ in 0..10 {
            fail(&guard, "a", ip(1));
            fail(&guard, "a", ip(1));
            clock.advance(Duration::from_secs(601));
        }
        guard.check("a", ip(1)).expect("never 3 failures in 10 min");
        assert_eq!(guard.counter(LoginGuardCounter::SourceBans), 0);
    }

    #[test]
    fn successes_are_never_punished_and_do_not_launder_failures() {
        let clock = ManualClock::new();
        let guard = LoginGuard::with_clock(source_config(3), clock);
        for _ in 0..1_000 {
            guard.check("svc", ip(1)).expect("successes never ban");
            guard.record_success("svc");
        }
        fail(&guard, "victim", ip(1));
        fail(&guard, "victim", ip(1));
        // A valid login on the attacker's own account in between does not
        // reset the source's failure count.
        guard.check("mine", ip(1)).unwrap();
        guard.record_success("mine");
        assert_eq!(fail(&guard, "victim", ip(1)).len(), 1);
        assert!(guard.check("mine", ip(1)).is_err());
    }

    #[test]
    fn repeated_bans_double_up_to_max_time_then_recidive() {
        let clock = ManualClock::new();
        let guard = LoginGuard::with_clock(source_config(2), clock.clone());
        let mut durations = Vec::new();
        for _ in 0..4 {
            fail(&guard, "x", ip(7));
            let ban = fail(&guard, "x", ip(7)).pop().expect("ban");
            durations.push((ban.duration.as_secs(), ban.ban_number, ban.recidive));
            clock.advance(ban.duration);
        }
        assert_eq!(
            durations,
            vec![
                (600, 1, false),
                (1200, 2, false),
                (2400, 3, false),
                // recidive_max_bans = 4: the 4th ban within a day is a week.
                (7 * 24 * 3600, 4, true),
            ]
        );
        assert_eq!(guard.counter(LoginGuardCounter::RecidiveBans), 1);
    }

    #[test]
    fn ban_time_is_capped_and_history_expires() {
        let clock = ManualClock::new();
        let mut cfg = source_config(1);
        cfg.source.recidive_max_bans = 0;
        cfg.source.max_time = Duration::from_secs(1_000);
        let guard = LoginGuard::with_clock(cfg, clock.clone());
        let first = fail(&guard, "x", ip(1)).pop().unwrap();
        clock.advance(first.duration);
        let second = fail(&guard, "x", ip(1)).pop().unwrap();
        assert_eq!(second.duration.as_secs(), 1_000, "1200 s capped");
        // A day after the last ban the history is gone: back to the base.
        clock.advance(Duration::from_secs(24 * 3600));
        let fresh = fail(&guard, "x", ip(1)).pop().unwrap();
        assert_eq!((fresh.duration.as_secs(), fresh.ban_number), (600, 1));
    }

    #[test]
    fn ignored_and_unknown_sources_are_never_banned() {
        let guard = LoginGuard::new(source_config(1));
        let loopback = Some(IpAddr::V4(Ipv4Addr::LOCALHOST));
        for _ in 0..10 {
            fail(&guard, "x", loopback);
            fail(&guard, "x", None);
        }
        assert_eq!(guard.counter(LoginGuardCounter::SourceBans), 0);
        assert_eq!(guard.tracked_keys().0, 0);
    }

    #[test]
    fn ipv6_bans_cover_the_whole_64() {
        let guard = LoginGuard::new(source_config(2));
        let base = 0x2001_0db8_0000_0001u128 << 64;
        fail(&guard, "x", Some(IpAddr::V6(Ipv6Addr::from(base | 1))));
        fail(&guard, "x", Some(IpAddr::V6(Ipv6Addr::from(base | 2))));
        assert!(guard
            .check("x", Some(IpAddr::V6(Ipv6Addr::from(base | 0xffff))))
            .is_err());
        guard
            .check("x", Some(IpAddr::V6(Ipv6Addr::from(base + (1 << 64)))))
            .expect("next /64 is a different source");
    }

    #[test]
    fn account_delay_grows_linearly_is_capped_and_reset_by_success() {
        let clock = ManualClock::new();
        let guard = LoginGuard::with_clock(account_config(3, 0), clock.clone());
        fail(&guard, "alice", None);
        fail(&guard, "alice", None);
        guard.check("alice", None).expect("below the threshold");
        guard.record_failure("alice", None);
        // Third failure: 1 s.
        let refused = guard.check("alice", None).unwrap_err();
        assert_eq!(refused.scope, LoginRateScope::AccountDelay);
        assert_eq!(refused.retry_after_secs, 1);
        let mut waits = Vec::new();
        for _ in 0..8 {
            let wait = guard.check("alice", None).unwrap_err().retry_after_secs;
            waits.push(wait);
            clock.advance(Duration::from_secs(wait));
            fail(&guard, "alice", None);
        }
        assert_eq!(waits, vec![1, 2, 3, 4, 5, 5, 5, 5]);
        // Other accounts are unaffected.
        guard.check("bob", None).expect("bob admitted");
        // The right password after the wait clears everything.
        clock.advance(Duration::from_secs(5));
        guard.check("alice", None).expect("delay served");
        guard.record_success("alice");
        guard.check("alice", None).expect("reset by success");
        assert_eq!(guard.tracked_keys().1, 0);
    }

    #[test]
    fn an_active_delay_admits_one_attempt_per_window() {
        let clock = ManualClock::new();
        let guard = LoginGuard::with_clock(account_config(1, 0), clock.clone());
        fail(&guard, "alice", None);
        clock.advance(Duration::from_secs(1));
        guard
            .check("alice", None)
            .expect("first attempt after the wait");
        // Concurrent attempts before the first one's outcome is recorded.
        for _ in 0..50 {
            assert_eq!(
                guard.check("alice", None).unwrap_err().scope,
                LoginRateScope::AccountDelay
            );
        }
    }

    #[test]
    fn failures_are_forgotten_after_the_reset_window() {
        let clock = ManualClock::new();
        let guard = LoginGuard::with_clock(account_config(3, 0), clock.clone());
        fail(&guard, "alice", None);
        fail(&guard, "alice", None);
        clock.advance(Duration::from_secs(900));
        fail(&guard, "alice", None);
        guard.check("alice", None).expect("only one recent failure");
    }

    #[test]
    fn opt_in_lock_refuses_even_the_right_password_until_it_expires() {
        let clock = ManualClock::new();
        let guard = LoginGuard::with_clock(account_config(0, 3), clock.clone());
        assert!(fail(&guard, "alice", None).is_empty());
        assert!(fail(&guard, "alice", None).is_empty());
        let bans = fail(&guard, "alice", None);
        assert_eq!(bans.len(), 1);
        assert_eq!(bans[0].target, LoginBanTarget::Account);
        let refused = guard.check("alice", None).unwrap_err();
        assert_eq!(refused.scope, LoginRateScope::AccountLock);
        assert_eq!(refused.retry_after_secs, 300);
        clock.advance(Duration::from_secs(300));
        guard.check("alice", None).expect("lock served");
        // The served lock starts a fresh count.
        assert!(fail(&guard, "alice", None).is_empty());
        guard
            .check("alice", None)
            .expect("one failure after the lock");
        assert_eq!(guard.counter(LoginGuardCounter::AccountLocks), 1);
    }

    #[test]
    fn unknown_and_existing_accounts_behave_the_same() {
        // The guard never sees whether an account exists: it is keyed by
        // the presented name, so delay and lock look identical for both.
        let clock = ManualClock::new();
        let guard = LoginGuard::with_clock(account_config(2, 4), clock);
        let mut seen = Vec::new();
        for name in ["exists", "does-not-exist"] {
            let mut trace = Vec::new();
            for _ in 0..6 {
                let refusal = guard.check(name, None).err();
                if refusal.is_none() {
                    guard.record_failure(name, None);
                }
                trace.push(refusal);
            }
            seen.push(trace);
        }
        assert_eq!(seen[0], seen[1]);
    }

    #[test]
    fn refused_attempts_create_no_entries() {
        let guard = LoginGuard::new(source_config(1));
        fail(&guard, "x", ip(1));
        for i in 0..10_000 {
            assert!(guard.check(&format!("spray-{i}"), ip(1)).is_err());
        }
        assert_eq!(guard.tracked_keys(), (1, 0));
    }

    #[test]
    fn memory_stays_bounded_and_a_refused_flood_evicts_nobody() {
        let clock = ManualClock::new();
        let mut cfg = source_config(1);
        cfg.account = account_config(1, 0).account;
        cfg.max_tracked_keys = 256;
        let guard = LoginGuard::with_clock(cfg, clock.clone());
        // A flood of failures from distinct sources and names: every one
        // bans its source and delays its account.
        for i in 0..50_000u32 {
            let source = Some(IpAddr::V4(Ipv4Addr::from(0x0a00_0000 + i)));
            let name = format!("{i:08}{}", "x".repeat(1024));
            if guard.check(&name, source).is_ok() {
                guard.record_failure(&name, source);
            }
        }
        let (sources, accounts) = guard.tracked_keys();
        assert!(sources <= 256 && accounts <= 256, "{sources} {accounts}");
        // Attempts refused by a ban create nothing, so they cannot push a
        // ban out of the map.
        let guard = LoginGuard::with_clock(source_config(1), clock.clone());
        fail(&guard, "victim", ip(200));
        for i in 0..50_000u32 {
            let _ = guard.check(&format!("spray-{i}"), ip(200));
        }
        assert!(guard.check("victim", ip(200)).is_err());
    }

    #[test]
    fn eviction_prefers_inactive_entries() {
        let clock = ManualClock::new();
        let mut cfg = source_config(2);
        cfg.max_tracked_keys = 64;
        let guard = LoginGuard::with_clock(cfg, clock.clone());
        // An old ban...
        fail(&guard, "x", ip(200));
        fail(&guard, "x", ip(200));
        clock.advance(Duration::from_secs(1));
        // ...and many newer sources with one failure each (not banned).
        for i in 0..10_000u32 {
            guard.record_failure("x", Some(IpAddr::V4(Ipv4Addr::from(0x0a00_0000 + i))));
        }
        assert!(guard.tracked_keys().0 <= 64);
        assert!(
            guard.check("x", ip(200)).is_err(),
            "ban kept over newer idle-ish entries"
        );
    }

    #[test]
    fn ban_audits_are_rate_limited_globally() {
        let clock = ManualClock::new();
        let guard = LoginGuard::with_clock(source_config(1), clock.clone());
        let mut audited = 0;
        for i in 0..100u32 {
            let source = Some(IpAddr::V4(Ipv4Addr::from(0x0a00_0000 + i)));
            let ban = guard.record_failure("x", source).pop().unwrap();
            if ban.audit {
                audited += 1;
            }
        }
        assert_eq!(audited, BAN_AUDIT_BURST as u32);
        assert_eq!(guard.counter(LoginGuardCounter::BanAuditsSuppressed), 70);
        clock.advance(Duration::from_secs(10));
        let next = guard
            .record_failure("x", Some(IpAddr::V4(Ipv4Addr::new(10, 9, 9, 9))))
            .pop()
            .unwrap();
        assert!(next.audit);
        assert_eq!(next.audit_suppressed, 70);
    }

    #[test]
    fn admin_release_and_snapshot() {
        let guard = LoginGuard::new({
            let mut cfg = source_config(1);
            cfg.account = account_config(1, 0).account;
            cfg
        });
        fail(&guard, "alice", ip(9));
        let (sources, accounts) = guard.snapshot();
        assert_eq!(sources.len(), 1);
        assert_eq!(sources[0].banned_for_secs, Some(600));
        assert_eq!(accounts.len(), 1);
        assert_eq!(accounts[0].key, hex::encode(principal_key("alice")));
        assert!(guard.release_source(ip(9).unwrap()));
        assert!(guard.release_account("alice"));
        guard.check("alice", ip(9)).expect("released");
        fail(&guard, "bob", ip(10));
        assert_eq!(guard.release_all(), 2);
    }

    #[test]
    fn config_reads_overrides_and_ignores_garbage() {
        let env: HashMap<&str, &str> = [
            (ENV_SOURCE_BAN, "on"),
            (ENV_SOURCE_MAX_RETRY, "8"),
            (ENV_SOURCE_BAN_TIME_SECS, "30"),
            (ENV_SOURCE_BAN_FACTOR, "-2"),
            (ENV_RECIDIVE_MAX_BANS, "0"),
            (ENV_IGNORE_CIDRS, "10.0.0.0/8, fd00::/8 not-a-cidr"),
            (ENV_ACCOUNT_DELAY_THRESHOLD, "x"),
            (ENV_ACCOUNT_MAX_DELAY_MS, "60000"),
            (ENV_ACCOUNT_LOCK_FAILURES, "10"),
            (ENV_MAX_TRACKED_KEYS, "0"),
        ]
        .into_iter()
        .collect();
        let cfg = LoginGuardConfig::from_lookup(|k| env.get(k).map(|v| v.to_string()));
        assert!(cfg.source.is_enabled());
        assert_eq!(cfg.source.max_retry, 8);
        assert_eq!(cfg.source.ban_time, Duration::from_secs(30));
        assert_eq!(cfg.source.factor, DEFAULT_SOURCE_BAN_FACTOR);
        assert_eq!(cfg.source.recidive_max_bans, 0);
        assert_eq!(cfg.source.ignore.len(), 2);
        assert!(cfg.source.is_ignored("10.2.3.4".parse().unwrap()));
        assert!(cfg.source.is_ignored("fd12::1".parse().unwrap()));
        assert!(!cfg.source.is_ignored("127.0.0.1".parse().unwrap()));
        assert_eq!(cfg.account.delay_threshold, DEFAULT_ACCOUNT_DELAY_THRESHOLD);
        assert_eq!(cfg.account.max_delay, Duration::from_secs(60));
        assert_eq!(cfg.account.lock_failures, 10);
        assert_eq!(cfg.max_tracked_keys, 1);
    }

    #[test]
    fn cidr_matching() {
        let v4 = IpCidr::parse("192.168.1.77/24").unwrap();
        assert_eq!(v4.to_string(), "192.168.1.0/24");
        assert!(v4.contains("192.168.1.200".parse().unwrap()));
        assert!(v4.contains(IpAddr::V6(Ipv4Addr::new(192, 168, 1, 9).to_ipv6_mapped())));
        assert!(!v4.contains("192.168.2.1".parse().unwrap()));
        assert!(!v4.contains("::1".parse().unwrap()));
        assert!(IpCidr::parse("0.0.0.0/0")
            .unwrap()
            .contains("8.8.8.8".parse().unwrap()));
        assert!(IpCidr::parse("::1")
            .unwrap()
            .contains("::1".parse().unwrap()));
        assert!(IpCidr::parse("10.0.0.0/33").is_none());
        assert!(IpCidr::parse("nope").is_none());
    }
}
