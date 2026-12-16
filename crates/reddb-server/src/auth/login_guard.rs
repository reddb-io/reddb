//! Failure-driven login guard: source bans and a per-account delay.
//!
//! [`super::login_rate_limit`] bounds the *volume* of logins, successful or
//! not. This guard looks only at *failed* logins (wrong password or SCRAM
//! proof, unknown or disabled account). A successful login never counts
//! against anyone.
//!
//! Everything here depends on whether the transport peer address is the
//! real client. Behind a gateway that does not preserve client addresses,
//! every caller shares the gateway's address. `REDDB_AUTH_BAN_SOURCE=on`
//! declares that peer addresses are real clients, and turns on:
//!
//! * **Source ban** (fail2ban `maxretry` / `findtime` / `bantime`):
//!   `max_retry` failures from one source within `find_time` ban that source
//!   for `ban_time`. Each further ban of the same source within the history
//!   window lasts twice as long as the previous one (fail2ban's
//!   `bantime.increment` formula, `ban_time * factor * 2^(n-1)`), capped at
//!   `max_time`. A source banned `recidive_max_bans` times within
//!   `recidive_find_time` gets the recidive ban, which is `max_time` unless
//!   `recidive_ban_time` is configured. A success from the same source does
//!   not clear its failures: an attacker who owns one valid account cannot
//!   launder failures against other accounts with it.
//!
//! * **Account delay** (MySQL `connection_control`), keyed by
//!   *(account, source)*: from the `delay_threshold`-th consecutive failure
//!   of one account from one source, the next attempt from that source is
//!   admitted no earlier than `min_delay * (failures - threshold + 1)`,
//!   capped at `max_delay`. An early attempt is refused with `Retry-After`
//!   instead of being held, so a delayed login costs no thread, lock or
//!   connection slot. Once the key has failed, an attempt in flight counts
//!   as a failure until its outcome arrives or it is released, so parallel
//!   attempts cannot run ahead of the delay; the first burst before any
//!   failure is bounded by the rate limit. Because the key includes the
//!   source, an attacker
//!   slows only their own attempts: the owner logging in from elsewhere is
//!   not affected.
//!
//! * **Account-wide delay**: a distributed attacker gets `threshold`
//!   attempts per source. Once one account has `all_sources_threshold`
//!   consecutive failures from all sources together, the same delay applies
//!   to every source that has not logged in to that account successfully
//!   within `known_source_ttl`. Known sources live in their own map, which
//!   only successful logins fill, so failures cannot evict them.
//!
//! Without trusted peer addresses (the default), keying by source is
//! meaningless and keying by account alone would let anyone who knows a
//! username keep its owner out, by taking each admission slot the moment it
//! opens. So the account delay is off unless the operator opts in with
//! `REDDB_AUTH_ACCOUNT_DELAY=on`, which keys it by account alone and accepts
//! that risk.
//!
//! * **Account lock** (MySQL `FAILED_LOGIN_ATTEMPTS` / `PASSWORD_LOCK_TIME`):
//!   `lock_failures` consecutive failures lock the account for `lock_time`,
//!   and even the right password is refused. Off by default, for the same
//!   third-party reason.
//!
//! Accounts are keyed by a keyed BLAKE3 digest of the presented
//! `(tenant, username)`, for existing and unknown accounts alike, so no
//! refusal tells an attacker whether an account exists. The check runs
//! before the Argon2 verification, the SCRAM exchange and the ledger append.
//! State is in memory, per node, and bounded by `max_tracked_keys` per map.
//! Expired entries are swept. When a map is full, inactive entries go first,
//! then those with the fewest failures, then the oldest.

use reddb_types::encoding::hex;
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

/// fail2ban's shipped `maxretry`, used once source bans are enabled.
pub const DEFAULT_SOURCE_MAX_RETRY: u32 = 5;
/// fail2ban's shipped `findtime` (10 minutes).
pub const DEFAULT_SOURCE_FIND_TIME: Duration = Duration::from_secs(600);
/// fail2ban's shipped `bantime` (10 minutes).
pub const DEFAULT_SOURCE_BAN_TIME: Duration = Duration::from_secs(600);
/// fail2ban's `bantime.factor` default.
pub const DEFAULT_SOURCE_BAN_FACTOR: f64 = 1.0;
/// Cap for the doubling ban time and, unless configured, for the recidive
/// ban (fail2ban leaves `bantime.maxtime` unset).
pub const DEFAULT_SOURCE_MAX_TIME: Duration = Duration::from_secs(24 * 3600);
/// fail2ban's `recidive` jail inherits `maxretry = 5`.
pub const DEFAULT_RECIDIVE_MAX_BANS: u32 = 5;
/// fail2ban's `recidive` `findtime` (1 day). Also how long a source's past
/// bans are remembered for the doubling.
pub const DEFAULT_RECIDIVE_FIND_TIME: Duration = Duration::from_secs(24 * 3600);
/// Sources never banned by default: loopback (local tools and sidecars).
pub const DEFAULT_IGNORE_CIDRS: &str = "127.0.0.0/8,::1/128";
/// Consecutive failures from one source before its account delay starts.
pub const DEFAULT_ACCOUNT_DELAY_THRESHOLD: u32 = 5;
/// MySQL's `connection_control_min_connection_delay` (1 s).
pub const DEFAULT_ACCOUNT_MIN_DELAY: Duration = Duration::from_secs(1);
/// Cap on the account delay.
pub const DEFAULT_ACCOUNT_MAX_DELAY: Duration = Duration::from_secs(30);
/// Consecutive failures are forgotten after this long without a failure.
pub const DEFAULT_ACCOUNT_FAILURE_RESET: Duration = Duration::from_secs(900);
/// Consecutive failures from all sources before unknown sources are delayed.
pub const DEFAULT_ALL_SOURCES_THRESHOLD: u32 = 50;
/// How long a source stays known after a successful login.
pub const DEFAULT_KNOWN_SOURCE_TTL: Duration = Duration::from_secs(30 * 24 * 3600);
/// Account lock is opt-in.
pub const DEFAULT_ACCOUNT_LOCK_FAILURES: u32 = 0;
/// Lock duration once enabled.
pub const DEFAULT_ACCOUNT_LOCK_TIME: Duration = Duration::from_secs(900);
/// Default cap on tracked entries per map.
pub const DEFAULT_MAX_TRACKED_KEYS: usize = 10_000;

/// Upper bound on every configured duration, so `now + duration` can never
/// overflow an `Instant`.
const MAX_DURATION: Duration = Duration::from_secs(366 * 24 * 3600);
/// Upper bound on `max_retry`: it sizes a per-source ring of timestamps.
const MAX_SOURCE_MAX_RETRY: u32 = 1_000;
/// Past bans remembered per source (enough for 2^63 doubling).
const MAX_REMEMBERED_BANS: usize = 64;
/// Known sources remembered per account.
const MAX_KNOWN_SOURCES: usize = 8;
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
pub const ENV_ACCOUNT_DELAY: &str = "REDDB_AUTH_ACCOUNT_DELAY";
pub const ENV_ACCOUNT_DELAY_THRESHOLD: &str = "REDDB_AUTH_ACCOUNT_DELAY_THRESHOLD";
pub const ENV_ACCOUNT_MIN_DELAY_MS: &str = "REDDB_AUTH_ACCOUNT_DELAY_MIN_MS";
pub const ENV_ACCOUNT_MAX_DELAY_MS: &str = "REDDB_AUTH_ACCOUNT_DELAY_MAX_MS";
pub const ENV_ACCOUNT_FAILURE_RESET_SECS: &str = "REDDB_AUTH_ACCOUNT_FAILURE_RESET_SECS";
pub const ENV_ALL_SOURCES_THRESHOLD: &str = "REDDB_AUTH_ACCOUNT_DELAY_ALL_SOURCES_THRESHOLD";
pub const ENV_KNOWN_SOURCE_TTL_SECS: &str = "REDDB_AUTH_KNOWN_SOURCE_TTL_SECS";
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

/// `now + duration`, with the duration capped so it cannot overflow.
fn deadline(now: Instant, duration: Duration) -> Instant {
    now + duration.min(MAX_DURATION)
}

#[derive(Debug, Clone, PartialEq)]
pub struct SourceBanConfig {
    /// Peer addresses are real client addresses: enables source bans, and
    /// keys the account delay by `(account, source)`.
    pub enabled: bool,
    pub max_retry: u32,
    pub find_time: Duration,
    pub ban_time: Duration,
    pub factor: f64,
    /// Cap on the doubling ban time; zero means `MAX_DURATION`.
    pub max_time: Duration,
    /// `0` disables the recidive tier.
    pub recidive_max_bans: u32,
    /// Window for the recidive count, and how long past bans are remembered
    /// for the doubling.
    pub recidive_find_time: Duration,
    /// Recidive ban length. `None` caps it at `max_time`: behind a carrier
    /// NAT one address is many customers, and a week-long ban by default
    /// would punish all of them for one abuser.
    pub recidive_ban_time: Option<Duration>,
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

    fn max_time(&self) -> Duration {
        if self.max_time.is_zero() {
            MAX_DURATION
        } else {
            self.max_time.min(MAX_DURATION)
        }
    }

    /// Length of the `n`-th ban (1-based) within the history window.
    fn ban_duration(&self, n: u32) -> (Duration, bool) {
        let doubling = 2f64.powi(n.saturating_sub(1).min(20) as i32);
        let secs = self.ban_time.as_secs_f64() * self.factor * doubling;
        let secs = secs.clamp(1.0, self.max_time().as_secs_f64());
        let mut duration = Duration::from_secs_f64(secs);
        let recidive = self.recidive_max_bans > 0 && n >= self.recidive_max_bans;
        if recidive {
            let recidive_time = self.recidive_ban_time.unwrap_or(self.max_time());
            duration = duration.max(recidive_time.min(MAX_DURATION));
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
            recidive_ban_time: None,
            ignore: parse_cidrs(DEFAULT_IGNORE_CIDRS),
        }
    }
}

/// When the account delay applies.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AccountDelayMode {
    /// Only with trusted peer addresses, keyed by `(account, source)`.
    Auto,
    /// Also without them, keyed by account alone. Anyone who knows a
    /// username can then keep its owner waiting.
    On,
    Off,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AccountGuardConfig {
    pub delay_mode: AccountDelayMode,
    /// `0` disables the delay.
    pub delay_threshold: u32,
    pub min_delay: Duration,
    pub max_delay: Duration,
    pub failure_reset: Duration,
    /// Account-wide tier with trusted sources; `0` disables it.
    pub all_sources_threshold: u32,
    pub known_source_ttl: Duration,
    /// `0` disables the lock.
    pub lock_failures: u32,
    pub lock_time: Duration,
}

impl AccountGuardConfig {
    fn lock_enabled(&self) -> bool {
        self.lock_failures > 0 && !self.lock_time.is_zero()
    }

    /// Wait after `failures` consecutive failures against `threshold`; zero
    /// below it. Grows by `min_delay` per failure, capped at `max_delay`.
    fn delay_after(&self, threshold: u32, failures: u32) -> Duration {
        if threshold == 0 || self.min_delay.is_zero() || failures < threshold {
            return Duration::ZERO;
        }
        let steps = failures - threshold + 1;
        self.min_delay
            .saturating_mul(steps)
            .min(self.max_delay.max(self.min_delay))
            .min(MAX_DURATION)
    }

    /// Never forget failures while a delay could still be running.
    fn effective_reset(&self) -> Duration {
        self.failure_reset.max(self.max_delay).min(MAX_DURATION)
    }
}

impl Default for AccountGuardConfig {
    fn default() -> Self {
        Self {
            delay_mode: AccountDelayMode::Auto,
            delay_threshold: DEFAULT_ACCOUNT_DELAY_THRESHOLD,
            min_delay: DEFAULT_ACCOUNT_MIN_DELAY,
            max_delay: DEFAULT_ACCOUNT_MAX_DELAY,
            failure_reset: DEFAULT_ACCOUNT_FAILURE_RESET,
            all_sources_threshold: DEFAULT_ALL_SOURCES_THRESHOLD,
            known_source_ttl: DEFAULT_KNOWN_SOURCE_TTL,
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
    /// and logs a warning instead of failing the boot. Durations are capped
    /// at a year.
    pub fn from_lookup(lookup: impl Fn(&str) -> Option<String>) -> Self {
        let mut config = Self::default();
        let read = |name: &str| lookup(name).map(|v| v.trim().to_string());
        let source = &mut config.source;
        if let Some(value) = read(ENV_SOURCE_BAN) {
            match parse_switch(&value) {
                Some(on) => source.enabled = on,
                None => warn_invalid(ENV_SOURCE_BAN, &value),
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
        if read(ENV_RECIDIVE_BAN_TIME_SECS).is_some() {
            let mut recidive = source.max_time;
            read_secs(&read, ENV_RECIDIVE_BAN_TIME_SECS, &mut recidive);
            source.recidive_ban_time = Some(recidive);
        }
        if let Some(value) = read(ENV_IGNORE_CIDRS) {
            source.ignore = parse_cidrs(&value);
        }

        let account = &mut config.account;
        if let Some(value) = read(ENV_ACCOUNT_DELAY) {
            match value.to_ascii_lowercase().as_str() {
                "auto" => account.delay_mode = AccountDelayMode::Auto,
                _ => match parse_switch(&value) {
                    Some(true) => account.delay_mode = AccountDelayMode::On,
                    Some(false) => account.delay_mode = AccountDelayMode::Off,
                    None => warn_invalid(ENV_ACCOUNT_DELAY, &value),
                },
            }
        }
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
        if let Some(value) = read(ENV_ALL_SOURCES_THRESHOLD) {
            parse_into(
                &mut account.all_sources_threshold,
                ENV_ALL_SOURCES_THRESHOLD,
                &value,
            );
        }
        read_secs(
            &read,
            ENV_KNOWN_SOURCE_TTL_SECS,
            &mut account.known_source_ttl,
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

fn parse_switch(value: &str) -> Option<bool> {
    match value.to_ascii_lowercase().as_str() {
        "on" | "true" | "1" => Some(true),
        "off" | "false" | "0" => Some(false),
        _ => None,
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
        *slot = Duration::from_secs(secs).min(MAX_DURATION);
    }
}

fn read_millis(read: &impl Fn(&str) -> Option<String>, name: &str, slot: &mut Duration) {
    if let Some(value) = read(name) {
        let mut millis = u64::try_from(slot.as_millis()).unwrap_or(u64::MAX);
        parse_into(&mut millis, name, &value);
        *slot = Duration::from_millis(millis).min(MAX_DURATION);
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

/// The delay key: an account, and the trusted source the attempt came from
/// (`None` without one).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct PairKey {
    account: PrincipalKey,
    source: Option<IpAddr>,
}

/// Consecutive failures and the delay they impose, for one
/// `(account, source)` or for one account across all sources.
#[derive(Debug, Clone)]
struct DelayEntry {
    consecutive: u32,
    /// Admitted attempts still in flight, each presumed to fail until its
    /// outcome arrives. Only counted once the key has a real failure.
    pending: u32,
    last_failure: Instant,
    not_before: Option<Instant>,
    /// Account lock; only used by the account-wide entry.
    locked_until: Option<Instant>,
}

impl DelayEntry {
    fn new(now: Instant) -> Self {
        Self {
            consecutive: 0,
            pending: 0,
            last_failure: now,
            not_before: None,
            locked_until: None,
        }
    }

    fn is_delayed(&self, now: Instant) -> bool {
        self.not_before.is_some_and(|t| t > now)
    }

    fn is_locked(&self, now: Instant) -> bool {
        self.locked_until.is_some_and(|until| until > now)
    }

    /// Forget a served lock and failures past the reset window.
    fn expire(&mut self, config: &AccountGuardConfig, now: Instant) {
        let lock_served = self.locked_until.is_some_and(|until| until <= now);
        let stale = now.saturating_duration_since(self.last_failure) >= config.effective_reset();
        if lock_served || (stale && self.pending == 0 && !self.is_locked(now)) {
            self.consecutive = 0;
            self.not_before = None;
            self.locked_until = None;
        }
    }

    fn is_idle(&self, config: &AccountGuardConfig, now: Instant) -> bool {
        let mut probe = self.clone();
        probe.expire(config, now);
        probe.consecutive == 0 && probe.pending == 0 && !probe.is_locked(now)
    }

    /// Delay after `consecutive + pending` presumed failures, from `base`.
    fn delay_from(
        &self,
        config: &AccountGuardConfig,
        threshold: u32,
        base: Instant,
    ) -> Option<Instant> {
        let presumed = self.consecutive.saturating_add(self.pending);
        let delay = config.delay_after(threshold, presumed);
        (!delay.is_zero()).then(|| deadline(base, delay))
    }

    /// Admit one attempt: refused inside the window; otherwise, once the
    /// key has failed before, counted as in flight and the window pushed
    /// out as if it failed. Returns whether it was counted.
    fn admit(
        &mut self,
        config: &AccountGuardConfig,
        threshold: u32,
        now: Instant,
    ) -> Result<bool, Instant> {
        if let Some(not_before) = self.not_before.filter(|t| *t > now) {
            return Err(not_before);
        }
        if self.consecutive == 0 {
            return Ok(false);
        }
        self.pending = self.pending.saturating_add(1);
        if let Some(next) = self.delay_from(config, threshold, now) {
            self.not_before = Some(self.not_before.map_or(next, |t| t.max(next)));
        }
        Ok(true)
    }

    fn fail(&mut self, config: &AccountGuardConfig, threshold: u32, counted: bool, now: Instant) {
        if counted {
            self.pending = self.pending.saturating_sub(1);
        }
        self.consecutive = self.consecutive.saturating_add(1);
        self.last_failure = now;
        if let Some(next) = self.delay_from(config, threshold, now) {
            self.not_before = Some(self.not_before.map_or(next, |t| t.max(next)));
        }
    }

    /// An attempt ended without a credential verdict: it no longer counts,
    /// and the window shrinks back to what the real failures impose.
    fn release(&mut self, config: &AccountGuardConfig, threshold: u32) {
        self.pending = self.pending.saturating_sub(1);
        self.not_before = self.delay_from(config, threshold, self.last_failure);
    }
}

/// The in-flight counters an admitted attempt incremented, by key. Hand it
/// back with the outcome (or to [`LoginGuard::release`]) so exactly those
/// entries are decremented, even if a reload changed how attempts are keyed
/// in between.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Reservation {
    pair: Option<PairKey>,
    account: Option<PrincipalKey>,
}

impl Reservation {
    /// No in-flight counter (an outcome recorded without an admission).
    pub const NONE: Self = Self {
        pair: None,
        account: None,
    };
}

/// Stop counting a reservation's attempts as in flight, without touching
/// the delay windows (the caller records the outcome next).
fn unreserve(state: &mut State, reservation: Reservation) {
    if let Some(entry) = reservation.pair.and_then(|key| state.pairs.get_mut(&key)) {
        entry.pending = entry.pending.saturating_sub(1);
    }
    if let Some(entry) = reservation
        .account
        .and_then(|key| state.accounts.get_mut(&key))
    {
        entry.pending = entry.pending.saturating_sub(1);
    }
}

/// Sources that logged in successfully to one account, with when.
type KnownSources = Vec<(IpAddr, Instant)>;

struct State {
    sources: HashMap<IpAddr, SourceEntry>,
    pairs: HashMap<PairKey, DelayEntry>,
    accounts: HashMap<PrincipalKey, DelayEntry>,
    /// Kept apart from `accounts` so a spray of failures cannot evict an
    /// owner's known sources.
    known: HashMap<PrincipalKey, KnownSources>,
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

/// One tracked account, or one `(account, source)`, for the admin listing.
/// Accounts appear by keyed digest only; the name is never stored.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AccountView {
    pub key: String,
    /// The source of a per-source entry; `None` for the account-wide entry
    /// and for attempts without a trusted source.
    pub source: Option<IpAddr>,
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
    /// Swapped whole by [`LoginGuard::reconfigure`]; each call works on one
    /// snapshot.
    config: parking_lot::RwLock<Arc<LoginGuardConfig>>,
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

/// What one attempt is keyed by.
struct Subject {
    /// Trusted source key, if the peer is a real client and not ignored.
    source: Option<IpAddr>,
    account: PrincipalKey,
    /// Per-`(account, source)` delay applies.
    pair: bool,
    /// Account-wide state (all-sources tier, known sources, lock) applies.
    account_wide: bool,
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
                pairs: HashMap::new(),
                accounts: HashMap::new(),
                known: HashMap::new(),
                last_sweep: now,
                audit_tokens: BAN_AUDIT_BURST,
                audit_updated: now,
                audit_suppressed: 0,
            }),
            config: parking_lot::RwLock::new(Arc::new(config)),
            clock,
            counters: Counters::default(),
        }
    }

    /// The configuration in force.
    pub fn config(&self) -> Arc<LoginGuardConfig> {
        Arc::clone(&self.config.read())
    }

    /// Apply a new configuration without touching tracked state: bans,
    /// failures and delays already recorded stay, and the new limits apply
    /// from the next attempt.
    pub fn reconfigure(&self, config: LoginGuardConfig) {
        *self.config.write() = Arc::new(config);
    }

    pub fn counter(&self, counter: LoginGuardCounter) -> u64 {
        self.counters.get(counter).load(Ordering::Relaxed)
    }

    fn trusted_sources(cfg: &LoginGuardConfig) -> bool {
        cfg.source.is_enabled()
    }

    /// The source key for `source`, or `None` when peer addresses are not
    /// trusted, the address is unknown or it is ignored.
    fn tracked_source(cfg: &LoginGuardConfig, source: Option<IpAddr>) -> Option<IpAddr> {
        let ip = source?;
        (Self::trusted_sources(cfg) && !cfg.source.is_ignored(ip)).then(|| source_key(ip))
    }

    fn subject(cfg: &LoginGuardConfig, principal: &str, source: Option<IpAddr>) -> Option<Subject> {
        let config = &cfg.account;
        let trusted = Self::trusted_sources(cfg);
        let delay_on = config.delay_threshold > 0
            && match config.delay_mode {
                AccountDelayMode::Auto => trusted,
                AccountDelayMode::On => true,
                AccountDelayMode::Off => false,
            };
        let account_wide = Self::all_sources_threshold(cfg) > 0 || config.lock_enabled();
        (delay_on || account_wide).then(|| Subject {
            source: Self::tracked_source(cfg, source),
            account: principal_key(principal),
            pair: delay_on,
            account_wide,
        })
    }

    fn all_sources_threshold(cfg: &LoginGuardConfig) -> u32 {
        let config = &cfg.account;
        let delay_on = config.delay_threshold > 0 && config.delay_mode != AccountDelayMode::Off;
        if Self::trusted_sources(cfg) && delay_on {
            config.all_sources_threshold
        } else {
            0
        }
    }

    fn is_known(
        state: &State,
        subject: &Subject,
        config: &AccountGuardConfig,
        now: Instant,
    ) -> bool {
        let Some(ip) = subject.source else {
            return false;
        };
        state.known.get(&subject.account).is_some_and(|known| {
            known.iter().any(|(known, at)| {
                *known == ip && now.saturating_duration_since(*at) < config.known_source_ttl
            })
        })
    }

    /// Admit one login attempt. Refuses a banned source, a locked account,
    /// or an attempt inside its delay window, before any credential work.
    /// Once a key has failed, an admitted attempt counts as in flight (a
    /// presumed failure) until its outcome or [`Self::release`] hands the
    /// returned [`Reservation`] back, so parallel attempts cannot run ahead
    /// of the delay. Creates no entry.
    pub fn check(
        &self,
        principal: &str,
        source: Option<IpAddr>,
    ) -> Result<Reservation, LoginRateLimited> {
        let cfg = self.config();
        let banned_source = Self::tracked_source(&cfg, source);
        let subject = Self::subject(&cfg, principal, source);
        if banned_source.is_none() && subject.is_none() {
            return Ok(Reservation::NONE);
        }
        let now = self.clock.now();
        let config = &cfg.account;
        let mut state = self.state.lock();
        if let Some(ip) = banned_source {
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
        let Some(subject) = subject else {
            return Ok(Reservation::NONE);
        };
        let refuse = |counters: &Counters, scope, until: Instant| {
            counters.bump(match scope {
                LoginRateScope::AccountLock => LoginGuardCounter::RefusedAccountLock,
                _ => LoginGuardCounter::RefusedAccountDelay,
            });
            Err(LoginRateLimited {
                scope,
                retry_after_secs: ceil_secs(until - now),
            })
        };
        let pair_key = PairKey {
            account: subject.account,
            source: subject.source,
        };
        // Look at every tier before reserving any, so a refusal leaves no
        // in-flight count behind.
        let known = Self::is_known(&state, &subject, config, now);
        let all_sources = Self::all_sources_threshold(&cfg);
        if subject.account_wide {
            if let Some(entry) = state.accounts.get_mut(&subject.account) {
                entry.expire(config, now);
                if let Some(until) = entry.locked_until.filter(|until| *until > now) {
                    return refuse(&self.counters, LoginRateScope::AccountLock, until);
                }
                if let Some(until) = entry.not_before.filter(|t| *t > now && !known) {
                    return refuse(&self.counters, LoginRateScope::AccountDelay, until);
                }
            }
        }
        if subject.pair {
            if let Some(entry) = state.pairs.get_mut(&pair_key) {
                entry.expire(config, now);
                if let Some(until) = entry.not_before.filter(|t| *t > now) {
                    return refuse(&self.counters, LoginRateScope::AccountDelay, until);
                }
            }
        }
        let mut reservation = Reservation::NONE;
        if subject.pair {
            if let Some(entry) = state.pairs.get_mut(&pair_key) {
                let threshold = config.delay_threshold;
                if entry.admit(config, threshold, now).unwrap_or(false) {
                    reservation.pair = Some(pair_key);
                }
            }
        }
        if subject.account_wide && all_sources > 0 && !known {
            if let Some(entry) = state.accounts.get_mut(&subject.account) {
                if entry.admit(config, all_sources, now).unwrap_or(false) {
                    reservation.account = Some(subject.account);
                }
            }
        }
        Ok(reservation)
    }

    /// Record a failed login (bad password or proof, unknown or disabled
    /// account). `reservation` is what [`Self::check`] returned for it.
    /// Returns the bans it started, at most one per scope.
    pub fn record_failure(
        &self,
        principal: &str,
        source: Option<IpAddr>,
        reservation: Reservation,
    ) -> Vec<LoginBan> {
        let cfg = self.config();
        let banned_source = Self::tracked_source(&cfg, source);
        let subject = Self::subject(&cfg, principal, source);
        if banned_source.is_none() && subject.is_none() {
            return Vec::new();
        }
        self.counters.bump(LoginGuardCounter::Failures);
        let now = self.clock.now();
        let max_keys = cfg.max_tracked_keys.max(1);
        let mut state = self.state.lock();
        if now.saturating_duration_since(state.last_sweep) >= SWEEP_INTERVAL {
            self.sweep(&cfg, &mut state, now);
        }
        unreserve(&mut state, reservation);
        let mut bans = Vec::new();
        if let Some(ip) = banned_source {
            if let Some(ban) = self.source_failure(&cfg, &mut state, ip, now, max_keys) {
                bans.push(ban);
            }
        }
        if let Some(subject) = subject {
            let config = &cfg.account;
            if subject.pair {
                let key = PairKey {
                    account: subject.account,
                    source: subject.source,
                };
                let entry = delay_entry(&mut state.pairs, key, config, now, max_keys);
                entry.expire(config, now);
                entry.fail(config, config.delay_threshold, false, now);
            }
            if subject.account_wide {
                if let Some(ban) =
                    self.account_failure(&cfg, &mut state, subject.account, now, max_keys)
                {
                    bans.push(ban);
                }
            }
        }
        for ban in &mut bans {
            self.gate_audit(&mut state, ban, now);
        }
        bans
    }

    /// Record a successful login: the `(account, source)` delay and the
    /// account's consecutive failures are cleared, and a trusted source
    /// becomes known to the account. The source's ban failures are kept.
    pub fn record_success(
        &self,
        principal: &str,
        source: Option<IpAddr>,
        reservation: Reservation,
    ) {
        let cfg = self.config();
        let Some(subject) = Self::subject(&cfg, principal, source) else {
            return;
        };
        let now = self.clock.now();
        let max_keys = cfg.max_tracked_keys.max(1);
        let config = &cfg.account;
        let mut state = self.state.lock();
        unreserve(&mut state, reservation);
        if let Some(key) = reservation.pair {
            state.pairs.remove(&key);
        }
        state.pairs.remove(&PairKey {
            account: subject.account,
            source: subject.source,
        });
        if !subject.account_wide {
            return;
        }
        if let Some(entry) = state.accounts.get_mut(&subject.account) {
            entry.expire(config, now);
            entry.consecutive = 0;
            entry.not_before = None;
        }
        let Some(ip) = subject.source else {
            return;
        };
        if Self::all_sources_threshold(&cfg) == 0 {
            return;
        }
        if !state.known.contains_key(&subject.account) && state.known.len() >= max_keys {
            // Only successes create known sources: drop the stalest owner.
            let ttl = config.known_source_ttl;
            state.known.retain(|_, known| {
                known.retain(|(_, at)| now.saturating_duration_since(*at) < ttl);
                !known.is_empty()
            });
            if state.known.len() >= max_keys {
                let stalest = state
                    .known
                    .iter()
                    .min_by_key(|(_, known)| known.iter().map(|(_, at)| *at).max())
                    .map(|(key, _)| *key);
                if let Some(key) = stalest {
                    state.known.remove(&key);
                }
            }
        }
        let known = state.known.entry(subject.account).or_default();
        known.retain(|(known, _)| *known != ip);
        if known.len() >= MAX_KNOWN_SOURCES {
            known.remove(0);
        }
        known.push((ip, now));
    }

    /// An admitted attempt ended without a credential verdict (refused by
    /// the rate limit, account expired, connection limit, ledger outage,
    /// client hung up): it stops counting as in flight.
    pub fn release(&self, reservation: Reservation) {
        if reservation == Reservation::NONE {
            return;
        }
        let cfg = self.config();
        let config = &cfg.account;
        let mut state = self.state.lock();
        if let Some(entry) = reservation.pair.and_then(|key| state.pairs.get_mut(&key)) {
            entry.release(config, config.delay_threshold);
        }
        let threshold = Self::all_sources_threshold(&cfg);
        if let Some(entry) = reservation
            .account
            .and_then(|key| state.accounts.get_mut(&key))
        {
            entry.release(config, threshold);
        }
    }

    fn source_failure(
        &self,
        cfg: &LoginGuardConfig,
        state: &mut State,
        ip: IpAddr,
        now: Instant,
        max_keys: usize,
    ) -> Option<LoginBan> {
        let config = &cfg.source;
        if !state.sources.contains_key(&ip) && state.sources.len() >= max_keys {
            make_room(
                &mut state.sources,
                max_keys,
                |e| e.is_idle(config, now),
                |e| (e.is_banned(now), 0, e.last_activity),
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
        entry.banned_until = Some(deadline(now, duration));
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
        cfg: &LoginGuardConfig,
        state: &mut State,
        key: PrincipalKey,
        now: Instant,
        max_keys: usize,
    ) -> Option<LoginBan> {
        let config = &cfg.account;
        let all_sources = Self::all_sources_threshold(cfg);
        let entry = delay_entry(&mut state.accounts, key, config, now, max_keys);
        entry.expire(config, now);
        if entry.is_locked(now) {
            return None;
        }
        entry.fail(config, all_sources, false, now);
        if !config.lock_enabled() || entry.consecutive < config.lock_failures {
            return None;
        }
        let lock_time = config.lock_time.min(MAX_DURATION);
        entry.locked_until = Some(deadline(now, lock_time));
        self.counters.bump(LoginGuardCounter::AccountLocks);
        Some(LoginBan {
            target: LoginBanTarget::Account,
            duration: lock_time,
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

    fn sweep(&self, cfg: &LoginGuardConfig, state: &mut State, now: Instant) {
        let source = &cfg.source;
        let account = &cfg.account;
        state.sources.retain(|_, e| !e.is_idle(source, now));
        state.pairs.retain(|_, e| !e.is_idle(account, now));
        state.accounts.retain(|_, e| !e.is_idle(account, now));
        let ttl = account.known_source_ttl;
        state.known.retain(|_, known| {
            known.retain(|(_, at)| now.saturating_duration_since(*at) < ttl);
            !known.is_empty()
        });
        state.last_sweep = now;
    }

    /// Entries held: `(sources, accounts)`, where accounts counts the
    /// per-source and the account-wide entries.
    pub fn tracked_keys(&self) -> (usize, usize) {
        let state = self.state.lock();
        (
            state.sources.len(),
            state.pairs.len() + state.accounts.len(),
        )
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
        let cfg = self.config();
        let now = self.clock.now();
        let state = self.state.lock();
        let config = &cfg.account;
        let remaining = |until: Option<Instant>| {
            until
                .filter(|until| *until > now)
                .map(|until| ceil_secs(until - now))
        };
        let mut sources: Vec<SourceView> = state
            .sources
            .iter()
            .filter(|(_, e)| !e.is_idle(&cfg.source, now))
            .map(|(ip, e)| SourceView {
                source: *ip,
                banned_for_secs: remaining(e.banned_until),
                recent_failures: e.failures.len(),
                recent_bans: e.bans.len(),
            })
            .collect();
        sources.sort_by_key(|v| std::cmp::Reverse(v.banned_for_secs));
        let pairs = state
            .pairs
            .iter()
            .filter(|(_, e)| !e.is_idle(config, now))
            .map(|(key, e)| (key.account, key.source, e));
        let accounts = state
            .accounts
            .iter()
            .filter(|(_, e)| !e.is_idle(config, now))
            .map(|(key, e)| (*key, None, e));
        let mut accounts: Vec<AccountView> = pairs
            .chain(accounts)
            .map(|(key, source, e)| AccountView {
                key: hex::encode(key),
                source,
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

    /// Lift an account's delays (from every source) and lock, and forget
    /// its failures. Known sources are kept.
    pub fn release_account(&self, principal: &str) -> usize {
        let key = principal_key(principal);
        let mut state = self.state.lock();
        let before = state.pairs.len();
        state.pairs.retain(|pair, _| pair.account != key);
        let released = before - state.pairs.len();
        released + usize::from(state.accounts.remove(&key).is_some())
    }

    /// Forget everything, known sources included. Returns how many entries
    /// were dropped.
    pub fn release_all(&self) -> usize {
        let mut state = self.state.lock();
        let dropped = state.sources.len() + state.pairs.len() + state.accounts.len();
        state.sources.clear();
        state.pairs.clear();
        state.accounts.clear();
        state.known.clear();
        dropped
    }
}

fn delay_entry<'a, K: Eq + Hash + Clone>(
    map: &'a mut HashMap<K, DelayEntry>,
    key: K,
    config: &AccountGuardConfig,
    now: Instant,
    max_keys: usize,
) -> &'a mut DelayEntry {
    if !map.contains_key(&key) && map.len() >= max_keys {
        make_room(
            map,
            max_keys,
            |e| e.is_idle(config, now),
            |e| {
                let active = e.is_locked(now) || e.is_delayed(now) || e.pending > 0;
                (active, e.consecutive, e.last_failure)
            },
        );
    }
    map.entry(key).or_insert_with(|| DelayEntry::new(now))
}

/// Free room for one more key: drop idle entries first (lossless), then the
/// eighth of the map that ranks lowest by `(active, failures, last
/// activity)`. Bans and delays outlive inactive entries, and among them the
/// entries with the most failures (a victim under attack) are evicted last,
/// so a spray of cheap failures cannot reset them.
fn make_room<K: Eq + Hash + Clone, V>(
    map: &mut HashMap<K, V>,
    max_keys: usize,
    idle: impl Fn(&V) -> bool,
    rank: impl Fn(&V) -> (bool, u32, Instant),
) {
    map.retain(|_, v| !idle(v));
    if map.len() < max_keys {
        return;
    }
    let mut ranks: Vec<(bool, u32, Instant)> = map.values().map(&rank).collect();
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
    use crate::auth::login_rate_limit::login_principal;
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
                recidive_ban_time: Some(Duration::from_secs(7 * 24 * 3600)),
                ignore: parse_cidrs(DEFAULT_IGNORE_CIDRS),
            },
            account: AccountGuardConfig {
                delay_mode: AccountDelayMode::Off,
                lock_failures: 0,
                ..AccountGuardConfig::default()
            },
            max_tracked_keys: DEFAULT_MAX_TRACKED_KEYS,
        }
    }

    /// Account delay keyed by account alone (no trusted sources).
    fn account_config(threshold: u32, lock: u32) -> LoginGuardConfig {
        LoginGuardConfig {
            source: SourceBanConfig::default(),
            account: AccountGuardConfig {
                delay_mode: AccountDelayMode::On,
                delay_threshold: threshold,
                min_delay: Duration::from_secs(1),
                max_delay: Duration::from_secs(5),
                failure_reset: Duration::from_secs(900),
                lock_failures: lock,
                lock_time: Duration::from_secs(300),
                ..AccountGuardConfig::default()
            },
            max_tracked_keys: DEFAULT_MAX_TRACKED_KEYS,
        }
    }

    /// Trusted sources (bans effectively off) with the default delay.
    fn trusted_config() -> LoginGuardConfig {
        let mut cfg = LoginGuardConfig::default();
        cfg.source.enabled = true;
        cfg.source.max_retry = 1_000;
        cfg
    }

    fn fail(guard: &LoginGuard, principal: &str, source: Option<IpAddr>) -> Vec<LoginBan> {
        let reservation = guard.check(principal, source).expect("admitted");
        guard.record_failure(principal, source, reservation)
    }

    fn succeed(guard: &LoginGuard, principal: &str, source: Option<IpAddr>) {
        let reservation = guard.check(principal, source).expect("admitted");
        guard.record_success(principal, source, reservation);
    }

    #[test]
    fn defaults_keep_everything_off_without_trusted_sources() {
        let cfg = LoginGuardConfig::default();
        assert!(!cfg.source.is_enabled());
        assert_eq!(cfg.account.delay_mode, AccountDelayMode::Auto);
        assert!(!cfg.account.lock_enabled());
        assert_eq!(LoginGuardConfig::from_lookup(|_| None), cfg);
        // Behind a shared gateway address nothing is banned or delayed.
        let guard = LoginGuard::new(cfg);
        for i in 0..100 {
            let _ = guard.check("svc", ip(1));
            guard.record_failure("svc", ip(1), Reservation::NONE);
            guard.record_failure(&format!("junk-{i}"), ip(1), Reservation::NONE);
        }
        guard
            .check("svc", ip(1))
            .expect("gateway address not banned");
        assert_eq!(guard.tracked_keys(), (0, 0));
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
            succeed(&guard, "svc", ip(1));
        }
        fail(&guard, "victim", ip(1));
        fail(&guard, "victim", ip(1));
        // A valid login on the attacker's own account in between does not
        // reset the source's failure count.
        succeed(&guard, "mine", ip(1));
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
                // recidive_max_bans = 4 with an explicit week.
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
        clock.advance(Duration::from_secs(24 * 3600));
        let fresh = fail(&guard, "x", ip(1)).pop().unwrap();
        assert_eq!((fresh.duration.as_secs(), fresh.ban_number), (600, 1));
    }

    #[test]
    fn extreme_durations_never_overflow() {
        let clock = ManualClock::new();
        let mut cfg = source_config(1);
        cfg.source.max_time = Duration::ZERO;
        cfg.source.factor = 1e300;
        cfg.source.ban_time = Duration::MAX;
        cfg.source.recidive_ban_time = Some(Duration::MAX);
        cfg.account = AccountGuardConfig {
            delay_mode: AccountDelayMode::On,
            delay_threshold: 1,
            min_delay: Duration::MAX,
            max_delay: Duration::MAX,
            failure_reset: Duration::MAX,
            lock_failures: 1,
            lock_time: Duration::MAX,
            ..AccountGuardConfig::default()
        };
        let guard = LoginGuard::with_clock(cfg, clock);
        let bans = fail(&guard, "x", ip(1));
        assert!(bans.iter().all(|ban| ban.duration <= MAX_DURATION));
        assert!(guard.check("x", ip(1)).is_err());
        let cfg = LoginGuardConfig::from_lookup(|name| {
            (name == ENV_SOURCE_BAN_TIME_SECS).then(|| u64::MAX.to_string())
        });
        assert_eq!(cfg.source.ban_time, MAX_DURATION);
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
        fail(&guard, "alice", None);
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
        guard.check("bob", None).expect("bob admitted");
        clock.advance(Duration::from_secs(5));
        succeed(&guard, "alice", None);
        guard.check("alice", None).expect("reset by success");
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
        for _ in 0..50 {
            assert_eq!(
                guard.check("alice", None).unwrap_err().scope,
                LoginRateScope::AccountDelay
            );
        }
    }

    #[test]
    fn released_attempts_stop_counting_as_in_flight() {
        let clock = ManualClock::new();
        let guard = LoginGuard::with_clock(account_config(3, 0), clock.clone());
        fail(&guard, "alice", None);
        // Two in-flight attempts on top of a real failure reach the
        // threshold: the next one waits.
        let first = guard.check("alice", None).unwrap();
        let second = guard.check("alice", None).unwrap();
        assert!(guard.check("alice", None).is_err(), "presumed failures");
        // Both end without a verdict (rate limit, connection limit, hang-up).
        guard.release(first);
        guard.release(second);
        guard
            .check("alice", None)
            .expect("only the real failure counts");
    }

    #[test]
    fn a_reservation_is_released_on_the_entry_it_was_taken_from() {
        // Security review of the #3281 follow-up: release recomputed the key
        // from the current configuration, so a reload in between leaked the
        // in-flight count on the original entry.
        let mut trusted = trusted_config();
        trusted.account.delay_threshold = 2;
        let guard = LoginGuard::new(trusted.clone());
        fail(&guard, "alice", ip(66));
        let reservation = guard.check("alice", ip(66)).expect("second attempt");
        assert!(guard.check("alice", ip(66)).is_err(), "in flight");
        // Reload: sources no longer trusted, attempts keyed by account alone.
        let mut untrusted = trusted.clone();
        untrusted.source.enabled = false;
        untrusted.account.delay_mode = AccountDelayMode::On;
        guard.reconfigure(untrusted);
        guard.release(reservation);
        guard.reconfigure(trusted);
        guard
            .check("alice", ip(66))
            .expect("the in-flight count was released where it was taken");
    }

    #[test]
    fn attempts_before_any_failure_are_not_in_flight() {
        // A pool opening many connections at once with the right password
        // is never delayed by its own attempts.
        let guard = LoginGuard::new(trusted_config());
        for _ in 0..100 {
            assert_eq!(guard.check("svc", ip(7)), Ok(Reservation::NONE));
        }
        assert_eq!(guard.tracked_keys(), (0, 0));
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
        assert!(guard
            .record_failure("alice", None, Reservation::NONE)
            .is_empty());
        guard
            .check("alice", None)
            .expect("one failure after the lock");
        assert_eq!(guard.counter(LoginGuardCounter::AccountLocks), 1);
    }

    #[test]
    fn unknown_and_existing_accounts_behave_the_same() {
        let clock = ManualClock::new();
        let guard = LoginGuard::with_clock(account_config(2, 4), clock);
        let mut seen = Vec::new();
        for name in ["exists", "does-not-exist"] {
            let mut trace = Vec::new();
            for _ in 0..6 {
                let refusal = match guard.check(name, None) {
                    Ok(reservation) => {
                        guard.record_failure(name, None, reservation);
                        None
                    }
                    Err(refused) => Some(refused),
                };
                trace.push(refusal);
            }
            seen.push(trace);
        }
        assert_eq!(seen[0], seen[1]);
    }

    #[test]
    fn trusted_sources_key_the_delay_by_account_and_source() {
        let clock = ManualClock::new();
        let guard = LoginGuard::with_clock(trusted_config(), clock);
        for _ in 0..DEFAULT_ACCOUNT_DELAY_THRESHOLD {
            fail(&guard, "alice", ip(66));
        }
        assert_eq!(
            guard.check("alice", ip(66)).unwrap_err().scope,
            LoginRateScope::AccountDelay
        );
        // The owner elsewhere, and other accounts from the attacker, are fine.
        succeed(&guard, "alice", ip(7));
        succeed(&guard, "bob", ip(66));
    }

    #[test]
    fn all_sources_tier_delays_unknown_sources_but_not_known_ones() {
        let clock = ManualClock::new();
        let guard = LoginGuard::with_clock(trusted_config(), clock);
        succeed(&guard, "alice", ip(7));
        // A distributed attacker: one failure per address, no per-source
        // delay ever starts.
        for i in 0..DEFAULT_ALL_SOURCES_THRESHOLD {
            let source = Some(IpAddr::V4(Ipv4Addr::from(0x0a00_0000 + i)));
            fail(&guard, "alice", source);
        }
        assert_eq!(
            guard.check("alice", ip(99)).unwrap_err().scope,
            LoginRateScope::AccountDelay,
            "unknown source delayed"
        );
        succeed(&guard, "alice", ip(7));
        // The owner's success cleared the account-wide count.
        guard.check("alice", ip(99)).expect("cleared");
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
        let mut cfg = trusted_config();
        cfg.source.max_retry = 1;
        cfg.max_tracked_keys = 256;
        let guard = LoginGuard::with_clock(cfg, clock.clone());
        for i in 0..50_000u32 {
            let source = Some(IpAddr::V4(Ipv4Addr::from(0x0a00_0000 + i)));
            let name = format!("{i:08}{}", "x".repeat(1024));
            if let Ok(reservation) = guard.check(&name, source) {
                guard.record_failure(&name, source, reservation);
            }
        }
        let (sources, accounts) = guard.tracked_keys();
        assert!(sources <= 256 && accounts <= 512, "{sources} {accounts}");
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
        fail(&guard, "x", ip(200));
        fail(&guard, "x", ip(200));
        clock.advance(Duration::from_secs(1));
        for i in 0..10_000u32 {
            guard.record_failure(
                "x",
                Some(IpAddr::V4(Ipv4Addr::from(0x0a00_0000 + i))),
                Reservation::NONE,
            );
        }
        assert!(guard.tracked_keys().0 <= 64);
        assert!(guard.check("x", ip(200)).is_err(), "ban kept");
    }

    #[test]
    fn ban_audits_are_rate_limited_globally() {
        let clock = ManualClock::new();
        let guard = LoginGuard::with_clock(source_config(1), clock.clone());
        let mut audited = 0;
        for i in 0..100u32 {
            let source = Some(IpAddr::V4(Ipv4Addr::from(0x0a00_0000 + i)));
            let ban = guard
                .record_failure("x", source, Reservation::NONE)
                .pop()
                .unwrap();
            if ban.audit {
                audited += 1;
            }
        }
        assert_eq!(audited, BAN_AUDIT_BURST as u32);
        assert_eq!(guard.counter(LoginGuardCounter::BanAuditsSuppressed), 70);
        clock.advance(Duration::from_secs(10));
        let next = guard
            .record_failure(
                "x",
                Some(IpAddr::V4(Ipv4Addr::new(10, 9, 9, 9))),
                Reservation::NONE,
            )
            .pop()
            .unwrap();
        assert!(next.audit);
        assert_eq!(next.audit_suppressed, 70);
    }

    #[test]
    fn admin_release_and_snapshot() {
        let mut cfg = trusted_config();
        cfg.source.max_retry = 1;
        cfg.account.delay_threshold = 1;
        let guard = LoginGuard::new(cfg);
        fail(&guard, "alice", ip(9));
        let (sources, accounts) = guard.snapshot();
        assert_eq!(sources.len(), 1);
        assert_eq!(sources[0].banned_for_secs, Some(600));
        let pair = accounts
            .iter()
            .find(|view| view.source == ip(9))
            .expect("pair entry");
        assert_eq!(pair.key, hex::encode(principal_key("alice")));
        assert!(guard.release_source(ip(9).unwrap()));
        assert!(guard.release_account("alice") >= 1);
        guard.check("alice", ip(9)).expect("released");
        fail(&guard, "bob", ip(10));
        assert!(guard.release_all() >= 2);
    }

    #[test]
    fn reconfigure_keeps_bans_and_failures() {
        let clock = ManualClock::new();
        let guard = LoginGuard::with_clock(source_config(1), clock);
        fail(&guard, "x", ip(1));
        assert!(guard.check("x", ip(1)).is_err());
        // New limits do not shorten a ban already in force...
        let mut shorter = source_config(100);
        shorter.source.ban_time = Duration::from_secs(1);
        guard.reconfigure(shorter);
        assert_eq!(guard.check("x", ip(1)).unwrap_err().retry_after_secs, 600);
        // ...switching bans off admits, and switching them back on finds the
        // ban where it was.
        let mut off = source_config(1);
        off.source.enabled = false;
        guard.reconfigure(off);
        guard.check("x", ip(1)).expect("bans off");
        guard.reconfigure(source_config(1));
        assert!(guard.check("x", ip(1)).is_err());
        assert_eq!(guard.tracked_keys().0, 1);
    }

    #[test]
    fn config_reads_overrides_and_ignores_garbage() {
        let env: HashMap<&str, &str> = [
            (ENV_SOURCE_BAN, "on"),
            (ENV_SOURCE_MAX_RETRY, "8"),
            (ENV_SOURCE_BAN_TIME_SECS, "30"),
            (ENV_SOURCE_BAN_FACTOR, "-2"),
            (ENV_RECIDIVE_MAX_BANS, "0"),
            (ENV_RECIDIVE_BAN_TIME_SECS, "604800"),
            (ENV_IGNORE_CIDRS, "10.0.0.0/8, fd00::/8 not-a-cidr"),
            (ENV_ACCOUNT_DELAY, "on"),
            (ENV_ACCOUNT_DELAY_THRESHOLD, "x"),
            (ENV_ACCOUNT_MAX_DELAY_MS, "60000"),
            (ENV_ALL_SOURCES_THRESHOLD, "0"),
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
        assert_eq!(
            cfg.source.recidive_ban_time,
            Some(Duration::from_secs(604_800))
        );
        assert_eq!(cfg.source.ignore.len(), 2);
        assert!(cfg.source.is_ignored("10.2.3.4".parse().unwrap()));
        assert!(cfg.source.is_ignored("fd12::1".parse().unwrap()));
        assert!(!cfg.source.is_ignored("127.0.0.1".parse().unwrap()));
        assert_eq!(cfg.account.delay_mode, AccountDelayMode::On);
        assert_eq!(cfg.account.delay_threshold, DEFAULT_ACCOUNT_DELAY_THRESHOLD);
        assert_eq!(cfg.account.max_delay, Duration::from_secs(60));
        assert_eq!(cfg.account.all_sources_threshold, 0);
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

    /// Adversarial cases from the security review of #3281, inverted: each
    /// asserts the fixed behaviour.
    mod review_adversarial {
        use super::*;

        /// Once a key has failed, a parallel burst gets no more attempts
        /// through than the threshold allows: in-flight attempts count as
        /// failures. (The first burst before any failure is bounded by the
        /// rate limit; see `adv_parallel_burst_below_threshold_then_reset`
        /// in the store tests.)
        #[test]
        fn adv_parallel_burst_after_a_failure_is_bounded() {
            let clock = ManualClock::new();
            let mut cfg = LoginGuardConfig::default();
            cfg.account.delay_mode = AccountDelayMode::On;
            let g = LoginGuard::with_clock(cfg, clock.clone());
            let mut guesses = 0u64;
            for _cycle in 0..4 {
                fail(&g, "alice", None);
                let reservations: Vec<Reservation> = (0..1_000)
                    .filter_map(|_| g.check("alice", None).ok())
                    .collect();
                for reservation in &reservations {
                    g.record_failure("alice", None, *reservation);
                }
                guesses += 1 + reservations.len() as u64;
                assert!(g.check("alice", None).is_err(), "delay after the burst");
                clock.advance(DEFAULT_ACCOUNT_FAILURE_RESET + Duration::from_secs(1));
            }
            assert_eq!(guesses, 4 * u64::from(DEFAULT_ACCOUNT_DELAY_THRESHOLD));
        }

        /// Default config: nobody can take the owner's slot, because without
        /// trusted sources there is no account-keyed delay at all.
        #[test]
        fn adv_slot_racing_locks_owner_out() {
            let clock = ManualClock::new();
            let g = LoginGuard::with_clock(LoginGuardConfig::default(), clock.clone());
            for _ in 0..40 {
                let reservation = g.check("svc", None).unwrap_or_default();
                g.record_failure("svc", None, reservation);
                clock.advance(Duration::from_secs(31));
            }
            let mut owner_ok = 0;
            for _ in 0..120 {
                if let Ok(reservation) = g.check("svc", None) {
                    g.record_failure("svc", None, reservation);
                }
                clock.advance(Duration::from_millis(1));
                if g.check("svc", None).is_ok() {
                    owner_ok += 1;
                }
                clock.advance(Duration::from_secs(30) - Duration::from_millis(1));
            }
            assert_eq!(owner_ok, 120);
        }

        /// With trusted sources the attacker's delay is theirs alone: the
        /// owner from a known address gets in every time.
        #[test]
        fn adv_slot_racing_with_trusted_sources_spares_the_owner() {
            let clock = ManualClock::new();
            let g = LoginGuard::with_clock(trusted_config(), clock.clone());
            let attacker = ip(66);
            let owner = ip(7);
            succeed(&g, "svc", owner);
            for _ in 0..40 {
                let reservation = g.check("svc", attacker).unwrap_or_default();
                g.record_failure("svc", attacker, reservation);
                clock.advance(Duration::from_secs(31));
            }
            let mut owner_ok = 0;
            let mut attacker_admitted = 0;
            for _ in 0..120 {
                if let Ok(reservation) = g.check("svc", attacker) {
                    attacker_admitted += 1;
                    g.record_failure("svc", attacker, reservation);
                }
                clock.advance(Duration::from_millis(1));
                if let Ok(reservation) = g.check("svc", owner) {
                    owner_ok += 1;
                    g.record_success("svc", owner, reservation);
                }
                clock.advance(Duration::from_secs(30) - Duration::from_millis(1));
            }
            assert_eq!(owner_ok, 120);
            assert!(attacker_admitted <= 120);
        }

        /// Cheap failures spread over many accounts cannot evict a victim
        /// with more failures.
        #[test]
        fn adv_eviction_resets_victim_delay() {
            let clock = ManualClock::new();
            let mut cfg = LoginGuardConfig::default();
            cfg.account.delay_mode = AccountDelayMode::On;
            let g = LoginGuard::with_clock(cfg, clock.clone());
            for _ in 0..40 {
                g.record_failure("victim", None, Reservation::NONE);
            }
            assert!(g.check("victim", None).is_err());
            for i in 0..20_000u32 {
                let name = format!("spray-{i}");
                for _ in 0..DEFAULT_ACCOUNT_DELAY_THRESHOLD {
                    clock.advance(Duration::from_micros(1));
                    g.record_failure(&name, None, Reservation::NONE);
                }
            }
            assert!(g.check("victim", None).is_err(), "victim's delay kept");
        }

        /// `(None, "acme/alice")` and `(Some("acme"), "alice")` are different
        /// principals and never share guard state.
        #[test]
        fn adv_tenant_separator_collision_shares_state() {
            let clock = ManualClock::new();
            let mut cfg = LoginGuardConfig::default();
            cfg.account.delay_mode = AccountDelayMode::On;
            let g = LoginGuard::with_clock(cfg, clock);
            let platform = login_principal(None, "acme/alice");
            let tenant = login_principal(Some("acme"), "alice");
            assert_ne!(platform, tenant);
            for _ in 0..10 {
                g.record_failure(&tenant, None, Reservation::NONE);
            }
            assert!(g.check(&tenant, None).is_err());
            g.record_success(&platform, None, Reservation::NONE);
            assert!(g.check(&tenant, None).is_err(), "victim delay kept");
        }

        /// A shared NAT address (source bans enabled) is never banned for
        /// more than `max_time` unless a recidive ban time is configured.
        #[test]
        fn adv_shared_address_recidive_week() {
            let clock = ManualClock::new();
            let mut cfg = LoginGuardConfig::default();
            cfg.source.enabled = true;
            let g = LoginGuard::with_clock(cfg, clock.clone());
            let nat = Some(IpAddr::V4(Ipv4Addr::new(100, 64, 0, 1)));
            let mut longest = Duration::ZERO;
            for _ban in 0..5 {
                for _ in 0..5 {
                    for ban in g.record_failure("junk", nat, Reservation::NONE) {
                        longest = longest.max(ban.duration);
                    }
                }
                clock.advance(longest + Duration::from_secs(1));
            }
            assert_eq!(longest, DEFAULT_SOURCE_MAX_TIME);
        }
    }

    /// Second round of the #3281 review, inverted.
    mod review_delta_known_source {
        use super::*;

        fn nth(n: u32) -> Option<IpAddr> {
            Some(IpAddr::V4(Ipv4Addr::from(0x0a00_0000 + n)))
        }

        /// A spray of one-failure accounts cannot evict the owner's known
        /// source: the all-sources tier still exempts it.
        #[test]
        fn review_known_source_evicted_then_owner_delayed() {
            let clock = ManualClock::new();
            let mut cfg = LoginGuardConfig {
                max_tracked_keys: 1_000,
                ..LoginGuardConfig::default()
            };
            cfg.source.enabled = true;
            let g = LoginGuard::with_clock(cfg, clock.clone());
            let victim_ip = nth(1);
            succeed(&g, "p:victim", victim_ip);
            let mut n = 10;
            for i in 0..2_000u32 {
                clock.advance(Duration::from_micros(1));
                n += 1;
                let name = format!("p:spray-{i}");
                if let Ok(reservation) = g.check(&name, nth(n)) {
                    g.record_failure(&name, nth(n), reservation);
                }
            }
            for _ in 0..DEFAULT_ALL_SOURCES_THRESHOLD {
                n += 1;
                clock.advance(Duration::from_micros(1));
                if let Ok(reservation) = g.check("p:victim", nth(n)) {
                    g.record_failure("p:victim", nth(n), reservation);
                }
            }
            assert!(
                g.check("p:victim", nth(n + 1)).is_err(),
                "unknown sources are delayed"
            );
            g.check("p:victim", victim_ip)
                .expect("the owner's known source survived the spray");
        }

        /// The all-sources tier reserves its window: when it opens, one
        /// fresh source gets in, not all of them.
        #[test]
        fn review_all_sources_tier_parallel_at_window_open() {
            let clock = ManualClock::new();
            let mut cfg = LoginGuardConfig::default();
            cfg.source.enabled = true;
            let g = LoginGuard::with_clock(cfg, clock.clone());
            let mut n = 100;
            for _ in 0..DEFAULT_ALL_SOURCES_THRESHOLD + 30 {
                n += 1;
                if let Ok(reservation) = g.check("p:victim", nth(n)) {
                    g.record_failure("p:victim", nth(n), reservation);
                }
                clock.advance(Duration::from_secs(31));
            }
            clock.advance(Duration::from_secs(31));
            let admitted = (0..500u32)
                .filter(|k| g.check("p:victim", nth(10_000 + k)).is_ok())
                .count();
            assert_eq!(admitted, 1);
        }
    }
}
