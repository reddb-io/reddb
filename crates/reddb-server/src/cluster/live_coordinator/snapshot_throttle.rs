use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use parking_lot::Mutex;

/// Default snapshot streaming/apply bandwidth limit in bytes/sec (`0` = unlimited).
pub const DEFAULT_SNAPSHOT_MAX_BYTES_PER_SEC: u64 = 0;

/// Default token-bucket burst allowance in bytes (8 MiB).
pub const DEFAULT_SNAPSHOT_BURST_BYTES: u64 = 8 * 1024 * 1024;

/// Lower clamp bound for environment-configured burst bytes (64 KiB).
pub const MIN_SNAPSHOT_BURST_BYTES: u64 = 64 * 1024;

/// Upper clamp bound for token-bucket burst bytes (256 MiB).
pub const MAX_SNAPSHOT_BURST_BYTES: u64 = 256 * 1024 * 1024;

/// Default maximum concurrent inbound snapshot applies.
pub const DEFAULT_SNAPSHOT_MAX_CONCURRENT_APPLIES: usize = 2;

/// Minimum allowed concurrent inbound snapshot applies.
pub const MIN_SNAPSHOT_CONCURRENT_APPLIES: usize = 1;

/// Maximum allowed concurrent inbound snapshot applies.
pub const MAX_SNAPSHOT_CONCURRENT_APPLIES: usize = 16;

pub const ENV_SNAPSHOT_MAX_BYTES_PER_SEC: &str = "REDDB_CLUSTER_SNAPSHOT_MAX_BYTES_PER_SEC";
pub const ENV_SNAPSHOT_BURST_BYTES: &str = "REDDB_CLUSTER_SNAPSHOT_BURST_BYTES";
pub const ENV_SNAPSHOT_MAX_CONCURRENT_APPLIES: &str =
    "REDDB_CLUSTER_SNAPSHOT_MAX_CONCURRENT_APPLIES";

const NS_PER_SEC_U128: u128 = 1_000_000_000;
const NS_PER_SEC_I128: i128 = 1_000_000_000;
const NS_PER_MS_U128: u128 = 1_000_000;
const BLOCKING_SLEEP_SLICE: Duration = Duration::from_millis(25);

const _: () = assert!(MIN_SNAPSHOT_BURST_BYTES > 0);
const _: () = assert!(DEFAULT_SNAPSHOT_BURST_BYTES >= MIN_SNAPSHOT_BURST_BYTES);
const _: () = assert!(DEFAULT_SNAPSHOT_BURST_BYTES <= MAX_SNAPSHOT_BURST_BYTES);
const _: () = assert!(MIN_SNAPSHOT_CONCURRENT_APPLIES >= 1);
const _: () = assert!(DEFAULT_SNAPSHOT_MAX_CONCURRENT_APPLIES >= MIN_SNAPSHOT_CONCURRENT_APPLIES);
const _: () = assert!(DEFAULT_SNAPSHOT_MAX_CONCURRENT_APPLIES <= MAX_SNAPSHOT_CONCURRENT_APPLIES);

pub(super) fn clamp_max_concurrent_applies(raw: usize) -> usize {
    raw.clamp(
        MIN_SNAPSHOT_CONCURRENT_APPLIES,
        MAX_SNAPSHOT_CONCURRENT_APPLIES,
    )
}

fn clamp_env_burst_bytes(raw: u64) -> u64 {
    raw.clamp(MIN_SNAPSHOT_BURST_BYTES, MAX_SNAPSHOT_BURST_BYTES)
}

fn effective_burst_bytes(configured: u64) -> u64 {
    if configured == 0 {
        DEFAULT_SNAPSHOT_BURST_BYTES
    } else {
        configured.min(MAX_SNAPSHOT_BURST_BYTES)
    }
}

fn duration_from_nanos_u128(wait_ns: u128) -> Duration {
    let secs = u64::try_from(wait_ns / NS_PER_SEC_U128).unwrap_or(u64::MAX);
    if secs == u64::MAX {
        return Duration::from_secs(u64::MAX);
    }
    let nanos = u32::try_from(wait_ns % NS_PER_SEC_U128)
        .expect("invariant: remainder modulo 1_000_000_000 always fits u32");
    Duration::new(secs, nanos)
}

fn duration_to_wait_ms(delay: Duration) -> u64 {
    if delay.is_zero() {
        return 0;
    }
    let ms = delay.as_nanos().div_ceil(NS_PER_MS_U128);
    u64::try_from(ms).unwrap_or(u64::MAX)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SnapshotThrottleConfig {
    pub max_bytes_per_sec: u64,
    pub burst_bytes: u64,
    pub max_concurrent_applies: usize,
}

impl Default for SnapshotThrottleConfig {
    fn default() -> Self {
        Self {
            max_bytes_per_sec: DEFAULT_SNAPSHOT_MAX_BYTES_PER_SEC,
            burst_bytes: DEFAULT_SNAPSHOT_BURST_BYTES,
            max_concurrent_applies: DEFAULT_SNAPSHOT_MAX_CONCURRENT_APPLIES,
        }
    }
}

impl SnapshotThrottleConfig {
    pub fn from_env() -> Self {
        Self::from_lookup(|key| std::env::var(key).ok())
    }

    pub(crate) fn from_lookup(lookup: impl Fn(&str) -> Option<String>) -> Self {
        let mut cfg = Self::default();
        if let Some(raw) = lookup(ENV_SNAPSHOT_MAX_BYTES_PER_SEC) {
            if let Ok(parsed) = raw.trim().parse::<u64>() {
                cfg.max_bytes_per_sec = parsed;
            }
        }
        if let Some(raw) = lookup(ENV_SNAPSHOT_BURST_BYTES) {
            if let Ok(parsed) = raw.trim().parse::<u64>() {
                cfg.burst_bytes = clamp_env_burst_bytes(parsed);
            }
        }
        if let Some(raw) = lookup(ENV_SNAPSHOT_MAX_CONCURRENT_APPLIES) {
            if let Ok(parsed) = raw.trim().parse::<usize>() {
                cfg.max_concurrent_applies = clamp_max_concurrent_applies(parsed);
            }
        }
        cfg
    }

    pub fn clamped_max_concurrent_applies(&self) -> usize {
        clamp_max_concurrent_applies(self.max_concurrent_applies)
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SnapshotThrottleMetrics {
    pub max_bytes_per_sec: u64,
    pub bytes_passed_total: u64,
    pub chunks_paced_total: u64,
    pub wait_ms_total: u64,
}

struct TokenBucketState {
    /// Signed token balance scaled by 1e9 (1 byte = 1_000_000_000 nano-bytes).
    /// Non-negative values represent available burst capacity; negative values
    /// represent debt owed by already-admitted chunks sleeping to honor rate.
    tokens_nano: i128,
    last_refill: Option<Instant>,
}

/// Thread-safe token-bucket bandwidth limiter for snapshot streaming and apply.
///
/// Performance sketch: one 4 MiB snapshot chunk at 128 MiB/s consumes ~31.25 ms
/// of token budget (~32 lock acquisitions/sec), keeping mutex overhead negligible
/// while preventing background snapshot transfers from saturating disk or NICs.
pub struct SnapshotBandwidthLimiter {
    max_bytes_per_sec: u64,
    burst_bytes: u64,
    state: Mutex<TokenBucketState>,
    bytes_passed_total: AtomicU64,
    chunks_paced_total: AtomicU64,
    wait_ms_total: AtomicU64,
}

impl SnapshotBandwidthLimiter {
    pub fn new(config: SnapshotThrottleConfig) -> Self {
        let burst_bytes = effective_burst_bytes(config.burst_bytes);
        let initial_tokens = i128::from(burst_bytes) * NS_PER_SEC_I128;
        Self {
            max_bytes_per_sec: config.max_bytes_per_sec,
            burst_bytes,
            state: Mutex::new(TokenBucketState {
                tokens_nano: initial_tokens,
                last_refill: None,
            }),
            bytes_passed_total: AtomicU64::new(0),
            chunks_paced_total: AtomicU64::new(0),
            wait_ms_total: AtomicU64::new(0),
        }
    }

    pub fn max_bytes_per_sec(&self) -> u64 {
        self.max_bytes_per_sec
    }

    pub fn burst_bytes(&self) -> u64 {
        self.burst_bytes
    }

    /// Pure deterministic token-bucket reservation.
    ///
    /// Refills tokens for elapsed time since the previous observation (capped at
    /// `burst_bytes`), deducts `bytes`, and returns the wait duration needed to
    /// clear any resulting deficit. Chunks larger than `burst_bytes` are admitted
    /// via proportional debt rather than deadlocking.
    pub fn reserve_delay(&self, bytes: u64, now: Instant) -> Duration {
        if self.max_bytes_per_sec == 0 || bytes == 0 {
            return Duration::ZERO;
        }
        let burst_nano = i128::from(self.burst_bytes) * NS_PER_SEC_I128;
        let cost_nano = i128::from(bytes) * NS_PER_SEC_I128;
        let rate_u128 = u128::from(self.max_bytes_per_sec);

        let tokens_after = {
            let mut state = self.state.lock();
            match state.last_refill {
                Some(prev) => {
                    let elapsed_ns = now.saturating_duration_since(prev).as_nanos();
                    if elapsed_ns > 0 {
                        let added_nano = elapsed_ns.saturating_mul(rate_u128);
                        let added_i128 = i128::try_from(added_nano).unwrap_or(i128::MAX);
                        state.tokens_nano =
                            state.tokens_nano.saturating_add(added_i128).min(burst_nano);
                        state.last_refill = Some(now);
                    }
                }
                None => {
                    state.tokens_nano = burst_nano;
                    state.last_refill = Some(now);
                }
            }
            state.tokens_nano = state.tokens_nano.saturating_sub(cost_nano);
            state.tokens_nano
        };

        if tokens_after >= 0 {
            return Duration::ZERO;
        }
        let deficit_nano = tokens_after.unsigned_abs();
        let wait_ns = deficit_nano.div_ceil(rate_u128);
        duration_from_nanos_u128(wait_ns)
    }

    pub async fn acquire(&self, bytes: u64) {
        if bytes == 0 {
            return;
        }
        if self.max_bytes_per_sec == 0 {
            self.bytes_passed_total.fetch_add(bytes, Ordering::Relaxed);
            return;
        }
        let delay = self.reserve_delay(bytes, Instant::now());
        self.bytes_passed_total.fetch_add(bytes, Ordering::Relaxed);
        if !delay.is_zero() {
            let wait_ms = duration_to_wait_ms(delay);
            self.chunks_paced_total.fetch_add(1, Ordering::Relaxed);
            self.wait_ms_total.fetch_add(wait_ms, Ordering::Relaxed);
            tokio::time::sleep(delay).await;
        }
    }

    pub fn acquire_blocking(&self, bytes: u64, stopped: impl Fn() -> bool) {
        if bytes == 0 || stopped() {
            return;
        }
        if self.max_bytes_per_sec == 0 {
            self.bytes_passed_total.fetch_add(bytes, Ordering::Relaxed);
            return;
        }
        let delay = self.reserve_delay(bytes, Instant::now());
        self.bytes_passed_total.fetch_add(bytes, Ordering::Relaxed);
        if delay.is_zero() {
            return;
        }
        let wait_ms = duration_to_wait_ms(delay);
        self.chunks_paced_total.fetch_add(1, Ordering::Relaxed);
        self.wait_ms_total.fetch_add(wait_ms, Ordering::Relaxed);
        if let Some(deadline) = Instant::now().checked_add(delay) {
            while !stopped() {
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    break;
                }
                std::thread::sleep(remaining.min(BLOCKING_SLEEP_SLICE));
            }
        } else {
            while !stopped() {
                std::thread::sleep(BLOCKING_SLEEP_SLICE);
            }
        }
    }

    pub fn snapshot_metrics(&self) -> SnapshotThrottleMetrics {
        SnapshotThrottleMetrics {
            max_bytes_per_sec: self.max_bytes_per_sec,
            bytes_passed_total: self.bytes_passed_total.load(Ordering::Relaxed),
            chunks_paced_total: self.chunks_paced_total.load(Ordering::Relaxed),
            wait_ms_total: self.wait_ms_total.load(Ordering::Relaxed),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::atomic::AtomicBool;
    use std::sync::Arc;

    use super::*;

    #[tokio::test]
    async fn unlimited_rate_returns_zero_delay_and_tracks_bytes() {
        let limiter = SnapshotBandwidthLimiter::new(SnapshotThrottleConfig::default());
        let t0 = Instant::now();
        assert_eq!(limiter.max_bytes_per_sec(), 0);
        assert_eq!(limiter.reserve_delay(16 * 1024 * 1024, t0), Duration::ZERO);

        limiter.acquire(4 * 1024 * 1024).await;
        limiter.acquire_blocking(2 * 1024 * 1024, || false);
        limiter.acquire(0).await;

        let metrics = limiter.snapshot_metrics();
        assert_eq!(metrics.max_bytes_per_sec, 0);
        assert_eq!(metrics.bytes_passed_total, 6 * 1024 * 1024);
        assert_eq!(metrics.chunks_paced_total, 0);
        assert_eq!(metrics.wait_ms_total, 0);
    }

    #[test]
    fn burst_passes_immediately_then_paces_at_configured_rate() {
        let cfg = SnapshotThrottleConfig {
            max_bytes_per_sec: 1_000_000,
            burst_bytes: 2_000_000,
            max_concurrent_applies: 2,
        };
        let limiter = SnapshotBandwidthLimiter::new(cfg);
        let t0 = Instant::now();

        assert_eq!(limiter.reserve_delay(1_000_000, t0), Duration::ZERO);
        assert_eq!(limiter.reserve_delay(1_000_000, t0), Duration::ZERO);
        assert_eq!(
            limiter.reserve_delay(500_000, t0),
            Duration::from_millis(500)
        );
        assert_eq!(
            limiter.reserve_delay(1_000_000, t0),
            Duration::from_millis(1_500)
        );
    }

    #[test]
    fn refill_over_elapsed_time_restores_tokens_capped_at_burst() {
        let cfg = SnapshotThrottleConfig {
            max_bytes_per_sec: 1_000_000,
            burst_bytes: 2_000_000,
            max_concurrent_applies: 2,
        };
        let limiter = SnapshotBandwidthLimiter::new(cfg);
        let t0 = Instant::now();

        // Drain full burst at t0.
        assert_eq!(limiter.reserve_delay(2_000_000, t0), Duration::ZERO);

        // After 500 ms, 500_000 bytes refill; requesting 500_000 passes immediately.
        let t1 = t0 + Duration::from_millis(500);
        assert_eq!(limiter.reserve_delay(500_000, t1), Duration::ZERO);

        // After 60 seconds idle, bucket is capped at burst_bytes (2_000_000), not 60_000_000.
        let t2 = t1 + Duration::from_secs(60);
        assert_eq!(limiter.reserve_delay(2_000_000, t2), Duration::ZERO);
        assert_eq!(limiter.reserve_delay(1_000_000, t2), Duration::from_secs(1));
    }

    #[test]
    fn oversized_chunk_pays_proportional_debt_without_deadlock() {
        let cfg = SnapshotThrottleConfig {
            max_bytes_per_sec: 1_000_000,
            burst_bytes: 500_000,
            max_concurrent_applies: 2,
        };
        let limiter = SnapshotBandwidthLimiter::new(cfg);
        let t0 = Instant::now();

        // 2_000_000 bytes with 500_000 burst leaves 1_500_000 bytes of debt -> 1.5s delay.
        assert_eq!(
            limiter.reserve_delay(2_000_000, t0),
            Duration::from_millis(1_500)
        );

        // After 1.5s, debt is paid off exactly (tokens == 0); next 1_000_000 B costs 1.0s.
        let t1 = t0 + Duration::from_millis(1_500);
        assert_eq!(limiter.reserve_delay(1_000_000, t1), Duration::from_secs(1));
    }

    #[test]
    fn env_var_parsing_and_clamping() {
        let defaults = SnapshotThrottleConfig::from_lookup(|_| None);
        assert_eq!(defaults, SnapshotThrottleConfig::default());
        assert_eq!(defaults.max_bytes_per_sec, 0);
        assert_eq!(defaults.burst_bytes, 8 * 1024 * 1024);
        assert_eq!(defaults.max_concurrent_applies, 2);

        let low_map = HashMap::from([
            (ENV_SNAPSHOT_MAX_BYTES_PER_SEC, "134217728".to_string()),
            (ENV_SNAPSHOT_BURST_BYTES, "0".to_string()),
            (ENV_SNAPSHOT_MAX_CONCURRENT_APPLIES, "0".to_string()),
        ]);
        let low = SnapshotThrottleConfig::from_lookup(|k| low_map.get(k).cloned());
        assert_eq!(low.max_bytes_per_sec, 134_217_728);
        assert_eq!(low.burst_bytes, MIN_SNAPSHOT_BURST_BYTES);
        assert_eq!(low.max_concurrent_applies, MIN_SNAPSHOT_CONCURRENT_APPLIES);

        let high_map = HashMap::from([
            (ENV_SNAPSHOT_BURST_BYTES, "999999999999".to_string()),
            (ENV_SNAPSHOT_MAX_CONCURRENT_APPLIES, "999".to_string()),
        ]);
        let high = SnapshotThrottleConfig::from_lookup(|k| high_map.get(k).cloned());
        assert_eq!(high.burst_bytes, MAX_SNAPSHOT_BURST_BYTES);
        assert_eq!(high.max_concurrent_applies, MAX_SNAPSHOT_CONCURRENT_APPLIES);

        let bad_map = HashMap::from([
            (ENV_SNAPSHOT_MAX_BYTES_PER_SEC, "not-a-number".to_string()),
            (ENV_SNAPSHOT_BURST_BYTES, "-5".to_string()),
            (ENV_SNAPSHOT_MAX_CONCURRENT_APPLIES, "abc".to_string()),
        ]);
        let bad = SnapshotThrottleConfig::from_lookup(|k| bad_map.get(k).cloned());
        assert_eq!(bad, SnapshotThrottleConfig::default());
    }

    #[tokio::test]
    async fn async_acquire_paces_and_records_telemetry() {
        let cfg = SnapshotThrottleConfig {
            max_bytes_per_sec: 100_000,
            burst_bytes: 1_000,
            max_concurrent_applies: 2,
        };
        let limiter = SnapshotBandwidthLimiter::new(cfg);

        // First 1_000 B consumes burst with zero wait.
        limiter.acquire(1_000).await;
        let after_burst = limiter.snapshot_metrics();
        assert_eq!(after_burst.bytes_passed_total, 1_000);
        assert_eq!(after_burst.chunks_paced_total, 0);
        assert_eq!(after_burst.wait_ms_total, 0);

        // Next 6_000 B at 100_000 B/s with 1_000 B burst cap incurs at least 50 ms wait
        // even if the scheduler pauses arbitrarily between calls.
        let started = Instant::now();
        limiter.acquire(6_000).await;
        assert!(started.elapsed() >= Duration::from_millis(30));

        let after_paced = limiter.snapshot_metrics();
        assert_eq!(after_paced.max_bytes_per_sec, 100_000);
        assert_eq!(after_paced.bytes_passed_total, 7_000);
        assert_eq!(after_paced.chunks_paced_total, 1);
        assert!(after_paced.wait_ms_total >= 50);
    }

    #[tokio::test]
    async fn snapshot_throttle_survives_oversized_chunk_and_kill_recovery_without_deadlock() {
        // 1. Oversized chunk (8x burst) must compute finite proportional delay without deadlocking.
        let cfg = SnapshotThrottleConfig {
            max_bytes_per_sec: 1_000,
            burst_bytes: 500,
            max_concurrent_applies: 2,
        };
        let limiter = Arc::new(SnapshotBandwidthLimiter::new(cfg));
        let t0 = Instant::now();
        let delay = limiter.reserve_delay(4_000, t0);
        assert_eq!(delay, Duration::from_millis(3_500));

        // 2. Kill/stop signal interrupts blocking wait promptly without hanging for multi-second debt.
        let kill_limiter = Arc::new(SnapshotBandwidthLimiter::new(SnapshotThrottleConfig {
            max_bytes_per_sec: 1_000,
            burst_bytes: 500,
            max_concurrent_applies: 2,
        }));
        let stopped = Arc::new(AtomicBool::new(false));
        let stop_bg = Arc::clone(&stopped);
        let lim_bg = Arc::clone(&kill_limiter);
        let started = Instant::now();
        let handle = std::thread::spawn(move || {
            lim_bg.acquire_blocking(20_000, || stop_bg.load(Ordering::Acquire));
        });
        std::thread::sleep(Duration::from_millis(40));
        stopped.store(true, Ordering::Release);
        handle.join().expect("blocking acquire thread joined");
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "blocking acquire must exit promptly when node stop/kill is signalled"
        );

        // 3. Aborting an async acquire mid-sleep (simulated killed RPC) leaves no lock held
        // and allows subsequent recovery acquisitions on a fresh limiter or after refill.
        let async_limiter = Arc::new(SnapshotBandwidthLimiter::new(SnapshotThrottleConfig {
            max_bytes_per_sec: 1_000,
            burst_bytes: 500,
            max_concurrent_applies: 2,
        }));
        let aborted =
            tokio::time::timeout(Duration::from_millis(20), async_limiter.acquire(10_000)).await;
        assert!(
            aborted.is_err(),
            "oversized chunk sleep should time out when aborted"
        );

        // Mutex is released and usable immediately after cancellation.
        let metrics = async_limiter.snapshot_metrics();
        assert_eq!(metrics.bytes_passed_total, 10_000);
        assert_eq!(metrics.chunks_paced_total, 1);
        assert!(metrics.wait_ms_total >= 9_000);

        // A recovered node instantiating a fresh limiter after restart starts with full burst.
        let recovered = SnapshotBandwidthLimiter::new(cfg);
        assert_eq!(recovered.reserve_delay(500, Instant::now()), Duration::ZERO);
    }
}
