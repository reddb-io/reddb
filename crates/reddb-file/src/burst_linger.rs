//! Lock-free, cache-line-padded EWMA burst predictor for WAL group commit.
//!
//! Solves the classic group-commit tradeoff between single-writer latency and
//! multi-writer disk write amplification:
//!
//! - **Lone writer / idle session**: pays **0 µs** linger (`Duration::ZERO`).
//! - **Fast NVMe/SSD (`ewma_fsync_us < 800 µs`)**: pays **0 µs** artificial
//!   timer linger (`Duration::ZERO`) — natural in-flight `fdatasync`
//!   piggybacking already coalesces closed-loop concurrent writers without
//!   injecting Little's Law idle wait or kernel timer slack.
//! - **Slow media (`ewma_fsync_us >= 800 µs`, e.g. microSD, HDD, network)**:
//!   during an active concurrent burst, opens a bounded adaptive window scaled
//!   to `ewma_fsync_us / 3` (up to `3 ms`) and exits **immediately** as soon
//!   as either the predicted concurrent writer count (`target_statements`) or
//!   a full 4 KiB physical sector (`target_bytes`) is staged.
//! - **Burst decay**: smoothly decays back to `0 µs` within 2–3 solitary
//!   flushes or after a brief idle gap (`>= 5 ms`).
//!
//! Uses only 64-bit atomics (with `portable-atomic` fallback on 32-bit MCU
//! targets lacking native 64-bit atomics) and `#[repr(align(64))]` layout to
//! avoid cross-core L1/L2 false sharing.

#[cfg(not(target_has_atomic = "64"))]
use portable_atomic::{AtomicU64, Ordering};
#[cfg(target_has_atomic = "64")]
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::OnceLock;
use std::time::{Duration, Instant};

/// Fixed-point unit (`1.0` writer = `256`).
const WRITER_FP_ONE: u64 = 256;
/// Threshold above which the predictor treats the lane as experiencing
/// concurrent writes (`1.25` writers).
const BURST_WRITER_THRESHOLD_FP: u64 = 320;
/// Cap on predicted concurrent writer width so an outlier spike never stalls
/// normal waves.
const MAX_PREDICTED_WRITERS: usize = 32;
/// Default physical NVMe/ext4 sector target (4 KiB): once staged WAL bytes
/// fill a full sector, flush immediately without lingering further.
pub const DEFAULT_SECTOR_TARGET_BYTES: u64 = 4096;

const MIN_ADAPTIVE_LINGER_US: u64 = 60;
const MAX_SLOW_ADAPTIVE_LINGER_US: u64 = 3_000;
/// Below 800 µs per `fdatasync` (NVMe / fast local SSD), in-flight flush
/// piggybacking already coalesces closed-loop concurrent writers for free;
/// artificial timer sleeps only add dead idle latency and kernel timer slack.
const FAST_NVME_NO_LINGER_FSYNC_US: u64 = 800;
const ADAPTIVE_WINDOW_CEILING: Duration = Duration::from_millis(3);

const MIN_BURST_HOLD_NS: u64 = 5_000_000; // 5 ms
const MAX_BURST_HOLD_NS: u64 = 250_000_000; // 250 ms

static MONOTONIC_EPOCH: OnceLock<Instant> = OnceLock::new();

#[inline]
fn monotonic_ns(now: Instant) -> u64 {
    let epoch = *MONOTONIC_EPOCH.get_or_init(Instant::now);
    let elapsed = now
        .saturating_duration_since(epoch)
        .as_nanos()
        .min((u64::MAX - 1) as u128) as u64;
    // Shift by +1 so `0` is always reserved as the "inactive / unset" sentinel.
    elapsed.saturating_add(1)
}

/// Output of [`BurstLingerPredictor::decide`] for one group-commit leader wave.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LingerDecision {
    /// Early-exit statement count: flush immediately once this many statements
    /// are staged in the WAL queue.
    pub target_statements: usize,
    /// Early-exit byte count: flush immediately once this many WAL bytes are
    /// staged (typically one full 4 KiB physical sector).
    pub target_bytes: u64,
    /// Maximum time the leader may linger waiting for returning peers.
    /// `Duration::ZERO` means flush immediately with zero wait.
    pub max_linger: Duration,
}

impl LingerDecision {
    #[inline]
    pub const fn immediate() -> Self {
        Self {
            target_statements: 1,
            target_bytes: 1,
            max_linger: Duration::ZERO,
        }
    }
}

/// 128-byte cache-line-pair padded, lock-free EWMA burst predictor for WAL
/// group commit (eliminates x86 adjacent-line prefetcher and ARM64 128B L2
/// false sharing across concurrent commit threads).
#[repr(align(128))]
#[derive(Debug)]
pub struct BurstLingerPredictor {
    /// Exponentially weighted moving average of observed overlapping writers
    /// (`flushed + waiting_after_drain`), scaled by [`WRITER_FP_ONE`] (`256`).
    ewma_writers_x256: AtomicU64,
    /// Exponentially weighted moving average of WAL write+fsync latency in µs.
    /// `0` until the first flush completes.
    ewma_fsync_us: AtomicU64,
    /// Exponentially weighted moving average of inter-flush arrival interval in µs.
    ewma_arrival_us: AtomicU64,
    /// Monotonic timestamp (ns, +1 offset) when the last flush finished (`0` = none).
    last_flush_end_ns: AtomicU64,
    /// Monotonic timestamp (ns, +1 offset) until which burst prediction stays
    /// active (`0` = idle / lone-writer mode).
    active_burst_until_ns: AtomicU64,
}

impl Default for BurstLingerPredictor {
    fn default() -> Self {
        Self::new()
    }
}

impl BurstLingerPredictor {
    pub const fn new() -> Self {
        Self {
            ewma_writers_x256: AtomicU64::new(WRITER_FP_ONE),
            ewma_fsync_us: AtomicU64::new(0),
            ewma_arrival_us: AtomicU64::new(0),
            last_flush_end_ns: AtomicU64::new(0),
            active_burst_until_ns: AtomicU64::new(0),
        }
    }

    /// Clear burst memory back to idle lone-writer state (e.g. after an I/O
    /// error or WAL reset).
    pub fn reset(&self) {
        self.ewma_writers_x256
            .store(WRITER_FP_ONE, Ordering::Relaxed);
        self.active_burst_until_ns.store(0, Ordering::Relaxed);
        self.last_flush_end_ns.store(0, Ordering::Relaxed);
    }

    /// Compute the linger ceiling and early-exit watermarks for the current wave.
    ///
    /// - `window_cap == Duration::ZERO` explicitly disables lingering.
    /// - Lone writers outside an active burst always receive `Duration::ZERO`.
    /// - Waves that already satisfy `target_statements` or `target_bytes`
    ///   receive `Duration::ZERO` and flush immediately.
    pub fn decide(
        &self,
        now: Instant,
        pending_statements: usize,
        pending_bytes: u64,
        max_statements: usize,
        max_wal_bytes: u64,
        window_cap: Duration,
    ) -> LingerDecision {
        if window_cap.is_zero() {
            return LingerDecision::immediate();
        }
        let max_statements = max_statements.max(1);
        let max_wal_bytes = max_wal_bytes.max(1);
        let now_ns = monotonic_ns(now);
        let burst_until = self.active_burst_until_ns.load(Ordering::Relaxed);
        let burst_active = burst_until != 0 && now_ns <= burst_until;
        let writers_fp = self.ewma_writers_x256.load(Ordering::Relaxed);

        // Lone-writer zero-stall guarantee: if no recent concurrent burst is
        // active (or concurrency decayed back to ~1 writer) and only a single
        // statement is pending, flush immediately with 0 µs linger.
        if pending_statements <= 1 && (!burst_active || writers_fp <= BURST_WRITER_THRESHOLD_FP) {
            return LingerDecision::immediate();
        }

        let predicted = ((writers_fp.saturating_add(WRITER_FP_ONE / 2)) >> 8) as usize;
        let upper_statements = max_statements.min(MAX_PREDICTED_WRITERS);
        let target_statements = predicted.max(2).min(upper_statements).max(1);
        let target_bytes = DEFAULT_SECTOR_TARGET_BYTES.min(max_wal_bytes);

        if pending_statements >= target_statements || pending_bytes >= target_bytes {
            return LingerDecision {
                target_statements,
                target_bytes,
                max_linger: Duration::ZERO,
            };
        }

        let max_linger = if window_cap > ADAPTIVE_WINDOW_CEILING {
            // Explicit multi-millisecond operator/test window: honor the full
            // ceiling while preserving lone-writer 0 µs bypass and early exit.
            window_cap
        } else {
            let cap_us = window_cap.as_micros().min(u64::MAX as u128) as u64;
            let fsync_us = self.ewma_fsync_us.load(Ordering::Relaxed);
            if fsync_us < FAST_NVME_NO_LINGER_FSYNC_US {
                // Fast NVMe/SSD (`< 800 µs` or unmeasured cold wave): natural
                // in-flight `fdatasync` piggybacking coalesces concurrent
                // writers without adding timer-slack idle stalls.
                Duration::ZERO
            } else {
                // Slow microSD/HDD/network mount (`>= 800 µs` fsync): amortize
                // concurrent bursts across a bounded adaptive window
                // (`fsync_us / 3`, capped by `MAX_SLOW_ADAPTIVE_LINGER_US` and
                // the caller's window cap).
                let linger_us = (fsync_us / 3)
                    .clamp(MIN_ADAPTIVE_LINGER_US, MAX_SLOW_ADAPTIVE_LINGER_US)
                    .min(cap_us);
                Duration::from_micros(linger_us)
            }
        };

        LingerDecision {
            target_statements,
            target_bytes,
            max_linger,
        }
    }

    /// Record a completed WAL write+fsync wave and update the lock-free EWMAs.
    pub fn record_flush(
        &self,
        flushed_statements: usize,
        waiting_after_drain: usize,
        flush_duration: Duration,
        finished_at: Instant,
    ) {
        let observed = flushed_statements
            .saturating_add(waiting_after_drain)
            .clamp(1, 64) as u64;
        let sample_writers_fp = observed.saturating_mul(WRITER_FP_ONE);
        let prev_writers_fp = self.ewma_writers_x256.load(Ordering::Relaxed);
        let next_writers_fp = if observed > 1 {
            // Fast ramp-up (`alpha = 1/2`) so even the very first concurrent
            // wave engages burst coalescing for its returning peers.
            prev_writers_fp.saturating_add(sample_writers_fp) / 2
        } else {
            // Rapid decay (`alpha = 3/4`) when an entire flush completes with
            // zero overlap, snapping back to 0 µs lone-writer mode within 2–3
            // flushes while tolerating a single transient quiet wave.
            prev_writers_fp.saturating_add(sample_writers_fp.saturating_mul(3)) / 4
        };
        self.ewma_writers_x256
            .store(next_writers_fp, Ordering::Relaxed);

        let sample_fsync_us = flush_duration.as_micros().clamp(1, 1_000_000) as u64;
        let prev_fsync_us = self.ewma_fsync_us.load(Ordering::Relaxed);
        let next_fsync_us = if prev_fsync_us == 0 {
            sample_fsync_us
        } else {
            (prev_fsync_us
                .saturating_mul(3)
                .saturating_add(sample_fsync_us))
                / 4
        };
        self.ewma_fsync_us.store(next_fsync_us, Ordering::Relaxed);

        let now_ns = monotonic_ns(finished_at);
        let prev_end_ns = self.last_flush_end_ns.swap(now_ns, Ordering::Relaxed);
        if prev_end_ns != 0 && now_ns > prev_end_ns {
            let gap_us = ((now_ns - prev_end_ns) / 1_000).min(1_000_000);
            let prev_arrival_us = self.ewma_arrival_us.load(Ordering::Relaxed);
            let next_arrival_us = if prev_arrival_us == 0 {
                gap_us
            } else {
                (prev_arrival_us.saturating_mul(3).saturating_add(gap_us)) / 4
            };
            self.ewma_arrival_us
                .store(next_arrival_us, Ordering::Relaxed);
        }

        if observed > 1 {
            let hold_ns = flush_duration
                .as_nanos()
                .saturating_mul(4)
                .clamp(MIN_BURST_HOLD_NS as u128, MAX_BURST_HOLD_NS as u128)
                as u64;
            self.active_burst_until_ns
                .store(now_ns.saturating_add(hold_ns), Ordering::Relaxed);
        } else if next_writers_fp <= BURST_WRITER_THRESHOLD_FP {
            self.active_burst_until_ns.store(0, Ordering::Relaxed);
        }
    }

    /// Smoothed estimate of concurrent overlapping writers (rounded).
    pub fn predicted_writers(&self) -> usize {
        let fp = self.ewma_writers_x256.load(Ordering::Relaxed);
        (((fp.saturating_add(WRITER_FP_ONE / 2)) >> 8) as usize).max(1)
    }

    /// Smoothed estimate of WAL fsync latency in microseconds (`0` before first flush).
    pub fn ewma_fsync_us(&self) -> u64 {
        self.ewma_fsync_us.load(Ordering::Relaxed)
    }

    /// Smoothed inter-flush arrival interval in microseconds (`0` before two flushes).
    pub fn ewma_arrival_us(&self) -> u64 {
        self.ewma_arrival_us.load(Ordering::Relaxed)
    }

    #[cfg(test)]
    pub(crate) fn set_burst_state_for_test(&self, writers: usize, until: Instant) {
        let now = Instant::now();
        let fp = (writers.clamp(1, 64) as u64).saturating_mul(WRITER_FP_ONE);
        self.ewma_writers_x256.store(fp, Ordering::Relaxed);
        if until <= now {
            self.active_burst_until_ns.store(0, Ordering::Relaxed);
        } else {
            self.active_burst_until_ns
                .store(monotonic_ns(until), Ordering::Relaxed);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn predictor_is_128_byte_cache_line_aligned() {
        assert_eq!(std::mem::align_of::<BurstLingerPredictor>(), 128);
    }

    #[test]
    fn lone_writer_always_gets_zero_linger() {
        let predictor = BurstLingerPredictor::new();
        let now = Instant::now();
        let decision = predictor.decide(now, 1, 256, 128, 1024 * 1024, Duration::from_micros(200));
        assert_eq!(decision.max_linger, Duration::ZERO);
        assert_eq!(decision.target_statements, 1);

        // Repeated solitary flushes never enable linger.
        for i in 0..8 {
            let t = now + Duration::from_micros(400 * (i + 1));
            predictor.record_flush(1, 0, Duration::from_micros(350), t);
            let next = predictor.decide(t, 1, 256, 128, 1024 * 1024, Duration::from_micros(200));
            assert_eq!(next.max_linger, Duration::ZERO);
        }
        assert_eq!(predictor.ewma_fsync_us(), 350);
    }

    #[test]
    fn fast_nvme_skips_artificial_timer_linger_while_slow_media_exits_early_at_sector_or_target() {
        // 1. Fast NVMe (360 µs < 800 µs): natural in-flight piggybacking only -> 0 µs timer linger.
        let nvme = BurstLingerPredictor::new();
        let start = Instant::now();
        nvme.record_flush(1, 7, Duration::from_micros(360), start);
        assert!(nvme.predicted_writers() >= 4);
        assert_eq!(nvme.ewma_fsync_us(), 360);
        let d_nvme = nvme.decide(
            start + Duration::from_micros(50),
            1,
            256,
            128,
            1024 * 1024,
            Duration::from_micros(200),
        );
        assert!(d_nvme.target_statements >= 4);
        assert_eq!(d_nvme.target_bytes, DEFAULT_SECTOR_TARGET_BYTES);
        assert_eq!(d_nvme.max_linger, Duration::ZERO);

        // 2. Slower media (1200 µs >= 800 µs): adaptive linger engages and exits
        // immediately once either 4 KiB or target_statements is staged.
        let slow = BurstLingerPredictor::new();
        slow.record_flush(1, 7, Duration::from_micros(1_200), start);
        let d1 = slow.decide(
            start + Duration::from_micros(50),
            1,
            256,
            128,
            1024 * 1024,
            Duration::from_micros(1_000),
        );
        assert!(d1.target_statements >= 4);
        assert_eq!(d1.target_bytes, DEFAULT_SECTOR_TARGET_BYTES);
        assert_eq!(d1.max_linger, Duration::from_micros(400));

        // Once 4 KiB sector is filled, flush immediately even before target_statements.
        let d_sector = slow.decide(
            start + Duration::from_micros(60),
            2,
            DEFAULT_SECTOR_TARGET_BYTES,
            128,
            1024 * 1024,
            Duration::from_micros(1_000),
        );
        assert_eq!(d_sector.max_linger, Duration::ZERO);

        // Once target_statements is reached, flush immediately even with small bytes.
        let d_stmts = slow.decide(
            start + Duration::from_micros(60),
            d1.target_statements,
            512,
            128,
            1024 * 1024,
            Duration::from_micros(1_000),
        );
        assert_eq!(d_stmts.max_linger, Duration::ZERO);
    }

    #[test]
    fn burst_decays_back_to_zero_linger_after_idle_or_solitary_flushes() {
        let predictor = BurstLingerPredictor::new();
        let t0 = Instant::now();
        predictor.record_flush(8, 0, Duration::from_micros(1_500), t0);

        // Active burst on slow media (> 800 µs) initially requests adaptive linger.
        let during_burst = predictor.decide(
            t0 + Duration::from_micros(100),
            1,
            256,
            128,
            1024 * 1024,
            Duration::from_micros(1_000),
        );
        assert!(during_burst.max_linger > Duration::ZERO);

        // Idle past hold window -> immediate lone-writer 0 µs.
        let after_idle = predictor.decide(
            t0 + Duration::from_millis(20),
            1,
            256,
            128,
            1024 * 1024,
            Duration::from_micros(1_000),
        );
        assert_eq!(after_idle.max_linger, Duration::ZERO);

        // Sustained solitary flushes also decay back to 0 µs within a few waves.
        predictor.record_flush(8, 0, Duration::from_micros(1_500), t0);
        let mut t = t0;
        for _ in 0..4 {
            t += Duration::from_micros(1_600);
            predictor.record_flush(1, 0, Duration::from_micros(1_500), t);
        }
        let decayed = predictor.decide(t, 1, 256, 128, 1024 * 1024, Duration::from_micros(1_000));
        assert_eq!(decayed.max_linger, Duration::ZERO);
    }

    #[test]
    fn slow_microsd_scales_wider_linger_while_zero_window_disables_linger() {
        let predictor = BurstLingerPredictor::new();
        let t0 = Instant::now();
        // MicroSD 6 ms fsync with 4 concurrent writers.
        predictor.record_flush(4, 0, Duration::from_micros(6_000), t0);

        let microsd = predictor.decide(
            t0 + Duration::from_micros(100),
            1,
            256,
            128,
            1024 * 1024,
            Duration::from_micros(1_500),
        );
        assert_eq!(microsd.max_linger, Duration::from_micros(1_500));

        // Explicit zero window always disables lingering.
        let disabled = predictor.decide(
            t0 + Duration::from_micros(100),
            1,
            256,
            128,
            1024 * 1024,
            Duration::ZERO,
        );
        assert_eq!(disabled.max_linger, Duration::ZERO);
    }
}
