//! Per-caller QPS quotas via token bucket (PLAN.md Phase 4.4).
//!
//! Operator-visible knobs:
//!   * `RED_MAX_QPS_PER_CALLER` — sustained tokens-per-second
//!     refilled into each principal's bucket. `0` / unset disables
//!     the quota entirely (back-compat).
//!   * `RED_QPS_BURST` — bucket capacity. Defaults to
//!     `RED_MAX_QPS_PER_CALLER` so a steady-state caller never
//!     trips the gate; spikes drain the burst then get throttled.
//!
//! ## Principal resolution
//!
//! Every way in counts its requests, with a label per caller:
//!   * HTTP and gRPC with a token → `bearer:<sha256-prefix>` (don't log
//!     the raw token).
//!   * PostgreSQL and RedWire with a login → `user:<sha256-prefix>` of the
//!     user, because the metrics show the label. All connections of a user
//!     count together.
//!   * Anonymous → `anon`.
//!
//! Each unique principal gets its own bucket. A bucket that is full again
//! and unused for `EVICT_AFTER` is removed, and there are never more than
//! `MAX_BUCKETS`: a new principal then replaces those that were quiet longest.

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

const EVICT_AFTER: Duration = Duration::from_secs(300);
const MAX_BUCKETS: usize = 10_000;

#[derive(Debug)]
struct Bucket {
    /// Current token count, may go fractional during refill.
    tokens: f64,
    /// Last refill timestamp.
    last_refill: Instant,
    /// Total denials this bucket has issued — surfaced via
    /// `reddb_quota_rejected_total{principal}`.
    rejected: u64,
}

#[derive(Debug)]
pub struct QuotaBucket {
    /// Tokens refilled per second. `0.0` disables the quota
    /// (every consume returns `Granted`).
    rate_per_sec: f64,
    /// Bucket capacity (max burst).
    burst: f64,
    buckets: Mutex<HashMap<String, Bucket>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QuotaOutcome {
    /// Token consumed; caller may proceed.
    Granted,
    /// Bucket empty. Caller should return 429 with `Retry-After`
    /// roughly equal to `1 / rate_per_sec` seconds.
    Throttled,
    /// Quota disabled entirely (operator didn't set
    /// `RED_MAX_QPS_PER_CALLER`).
    NotConfigured,
}

/// The label of a caller with this token.
pub(crate) fn token_caller(token: &str) -> String {
    let digest = crate::crypto::sha256(token.as_bytes());
    format!("bearer:{}", crate::utils::to_hex_prefix(&digest, 8))
}

/// The label of a user who logged in on a connection.
pub(crate) fn user_caller(tenant: Option<&str>, username: &str) -> String {
    let user = crate::auth::UserId::from_parts(tenant, username).to_string();
    let digest = crate::crypto::sha256(user.as_bytes());
    format!("user:{}", crate::utils::to_hex_prefix(&digest, 8))
}

pub(crate) const ANONYMOUS_CALLER: &str = "anon";

/// Whether `sql` only ends a transaction. It never waits for the quota: the
/// transaction would keep its locks.
pub(crate) fn ends_transaction(sql: &str) -> bool {
    let sql = sql.trim_matches(|c: char| c.is_whitespace() || c == ';' || c == '\0');
    let mut words = sql.split_ascii_whitespace();
    let is = |word: Option<&str>, names: &[&str]| {
        word.is_some_and(|word| names.iter().any(|name| word.eq_ignore_ascii_case(name)))
    };
    let first = words.next();
    let second = words.next();
    is(first, &["COMMIT", "ROLLBACK", "END", "ABORT"])
        && (second.is_none() || is(second, &["WORK", "TRANSACTION"]))
        && words.next().is_none()
}

impl QuotaBucket {
    /// `Err` with a message for the client when `caller` has to wait.
    pub(crate) fn admit(&self, caller: &str) -> Result<(), String> {
        match self.consume(caller) {
            QuotaOutcome::Throttled => Err(format!(
                "rate limited: try again in {} s; retryable=true",
                self.retry_after_secs()
            )),
            QuotaOutcome::Granted | QuotaOutcome::NotConfigured => Ok(()),
        }
    }

    pub fn new(rate_per_sec: f64, burst: f64) -> Self {
        let rate_per_sec = rate_per_sec.max(0.0);
        let burst = if burst > 0.0 { burst } else { rate_per_sec };
        Self {
            rate_per_sec,
            burst,
            buckets: Mutex::new(HashMap::new()),
        }
    }

    pub fn from_env() -> Self {
        let rate = std::env::var("RED_MAX_QPS_PER_CALLER")
            .ok()
            .and_then(|v| v.trim().parse::<f64>().ok())
            .filter(|v| *v > 0.0)
            .unwrap_or(0.0);
        let burst = std::env::var("RED_QPS_BURST")
            .ok()
            .and_then(|v| v.trim().parse::<f64>().ok())
            .filter(|v| *v > 0.0)
            .unwrap_or(rate);
        Self::new(rate, burst)
    }

    pub fn is_configured(&self) -> bool {
        self.rate_per_sec > 0.0
    }

    /// Try to consume one token for `principal`. Returns the
    /// outcome; the caller maps it to HTTP 429 / wire backoff.
    pub fn consume(&self, principal: &str) -> QuotaOutcome {
        if !self.is_configured() {
            return QuotaOutcome::NotConfigured;
        }
        let now = Instant::now();
        let mut buckets = self.buckets.lock().expect("quota bucket mutex");
        if buckets.len() >= MAX_BUCKETS && !buckets.contains_key(principal) {
            // A tenth at once, so that this does not run for every request.
            let mut used: Vec<_> = buckets.values().map(|b| b.last_refill).collect();
            let (_, oldest, _) = used.select_nth_unstable(MAX_BUCKETS / 10);
            let oldest = *oldest;
            buckets.retain(|_, b| b.last_refill > oldest);
        }
        let bucket = buckets.entry(principal.to_string()).or_insert(Bucket {
            tokens: self.burst,
            last_refill: now,
            rejected: 0,
        });
        let elapsed = now
            .saturating_duration_since(bucket.last_refill)
            .as_secs_f64();
        bucket.tokens = (bucket.tokens + elapsed * self.rate_per_sec).min(self.burst);
        bucket.last_refill = now;

        if bucket.tokens >= 1.0 {
            bucket.tokens -= 1.0;
            QuotaOutcome::Granted
        } else {
            bucket.rejected = bucket.rejected.saturating_add(1);
            QuotaOutcome::Throttled
        }
    }

    /// `(principal, rejected_total)` snapshot for /metrics.
    pub fn rejection_snapshot(&self) -> Vec<(String, u64)> {
        let buckets = self.buckets.lock().expect("quota bucket mutex");
        let mut v: Vec<(String, u64)> = buckets
            .iter()
            .map(|(k, b)| (k.clone(), b.rejected))
            .collect();
        v.sort_by(|a, b| a.0.cmp(&b.0));
        v
    }

    /// Drop bucket entries that have been at capacity for at least
    /// `EVICT_AFTER`. Called opportunistically by the metrics
    /// handler to bound the map size on long-lived processes.
    pub fn evict_idle(&self) {
        self.evict_idle_at(Instant::now());
    }

    fn evict_idle_at(&self, now: Instant) {
        let mut buckets = self.buckets.lock().expect("quota bucket mutex");
        buckets.retain(|_, b| {
            let idle = now.saturating_duration_since(b.last_refill);
            idle < EVICT_AFTER || b.tokens + idle.as_secs_f64() * self.rate_per_sec < self.burst
        });
    }

    /// Recommended `Retry-After` value (whole seconds) for a 429
    /// response. Caller can use this in the header.
    pub fn retry_after_secs(&self) -> u64 {
        if self.rate_per_sec <= 0.0 {
            return 1;
        }
        (1.0 / self.rate_per_sec).ceil() as u64
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unconfigured_bucket_grants_everything() {
        let q = QuotaBucket::new(0.0, 0.0);
        for _ in 0..1_000 {
            assert_eq!(q.consume("alice"), QuotaOutcome::NotConfigured);
        }
    }

    #[test]
    fn drains_burst_then_throttles() {
        let q = QuotaBucket::new(10.0, 5.0);
        for _ in 0..5 {
            assert_eq!(q.consume("bob"), QuotaOutcome::Granted);
        }
        // 6th call: burst exhausted, no time has passed for refill.
        assert_eq!(q.consume("bob"), QuotaOutcome::Throttled);
    }

    #[test]
    fn refills_at_configured_rate() {
        let q = QuotaBucket::new(100.0, 1.0);
        assert_eq!(q.consume("c"), QuotaOutcome::Granted);
        assert_eq!(q.consume("c"), QuotaOutcome::Throttled);
        std::thread::sleep(Duration::from_millis(20));
        // 100 tokens/sec * 0.020s = 2 tokens; bucket caps at burst=1.
        assert_eq!(q.consume("c"), QuotaOutcome::Granted);
    }

    #[test]
    fn principals_isolate() {
        let q = QuotaBucket::new(10.0, 1.0);
        assert_eq!(q.consume("alice"), QuotaOutcome::Granted);
        assert_eq!(q.consume("alice"), QuotaOutcome::Throttled);
        // bob has his own bucket; alice's exhaustion doesn't affect him.
        assert_eq!(q.consume("bob"), QuotaOutcome::Granted);
    }

    #[test]
    fn rejection_snapshot_counts_throttled_calls() {
        let q = QuotaBucket::new(1.0, 1.0);
        assert_eq!(q.consume("d"), QuotaOutcome::Granted);
        assert_eq!(q.consume("d"), QuotaOutcome::Throttled);
        assert_eq!(q.consume("d"), QuotaOutcome::Throttled);
        let snap = q.rejection_snapshot();
        assert_eq!(snap, vec![("d".to_string(), 2)]);
    }

    #[test]
    fn a_used_bucket_is_removed_when_it_is_full_again() {
        let q = QuotaBucket::new(1.0, 1_000.0);
        for _ in 0..1_000 {
            q.consume("busy");
        }
        q.consume("quiet");
        let now = Instant::now();
        q.evict_idle_at(now + Duration::from_secs(200));
        assert_eq!(q.rejection_snapshot().len(), 2);
        q.evict_idle_at(now + Duration::from_secs(400));
        assert_eq!(q.rejection_snapshot(), vec![("busy".to_string(), 0)]);
        q.evict_idle_at(now + Duration::from_secs(1_100));
        assert_eq!(q.rejection_snapshot(), vec![]);
    }

    #[test]
    fn the_number_of_buckets_has_a_limit() {
        let q = QuotaBucket::new(0.001, 1.0);
        assert_eq!(q.consume("first"), QuotaOutcome::Granted);
        for number in 0..3 * MAX_BUCKETS {
            q.consume(&format!("caller {number}"));
            if number % 100 == 0 {
                // Someone who keeps coming stays, and stays limited.
                assert_eq!(q.consume("first"), QuotaOutcome::Throttled);
            }
        }
        assert!(q.rejection_snapshot().len() <= MAX_BUCKETS);
    }

    #[test]
    fn the_label_of_a_user_hides_the_name_and_keeps_tenants_apart() {
        let label = user_caller(Some("acme"), "alice");
        assert!(
            label.starts_with("user:") && !label.contains("alice"),
            "{label}"
        );
        assert_eq!(label, user_caller(Some("acme"), "alice"));
        assert_ne!(label, user_caller(None, "alice"));
        assert_ne!(label, user_caller(Some("globex"), "alice"));
    }

    #[test]
    fn only_the_plain_end_of_a_transaction_is_free() {
        for sql in [
            "COMMIT",
            " rollback; ",
            "END\0",
            "Commit Work;",
            "ABORT TRANSACTION",
        ] {
            assert!(ends_transaction(sql), "{sql}");
        }
        for sql in [
            "",
            "BEGIN",
            "COMMIT; SELECT 1",
            "ROLLBACK TO SAVEPOINT a",
            "COMMIT PREPARED 'x'",
            "SELECT 1",
        ] {
            assert!(!ends_transaction(sql), "{sql}");
        }
    }

    #[test]
    fn retry_after_inverse_of_rate() {
        assert_eq!(QuotaBucket::new(1.0, 1.0).retry_after_secs(), 1);
        assert_eq!(QuotaBucket::new(0.5, 1.0).retry_after_secs(), 2);
        assert_eq!(QuotaBucket::new(100.0, 100.0).retry_after_secs(), 1); // ceil(0.01) = 1
    }
}
