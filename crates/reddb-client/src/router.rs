//! Health-aware routing shared by the remote clients (issue #171).
//!
//! Replaces modulo round-robin with a
//! deep module that owns three orthogonal pieces of state per
//! endpoint:
//!
//! 1. EWMA of recent RTTs (proxy for "how loaded is this replica?").
//! 2. Consecutive-timeout counter (binary "is the wire dead?" signal).
//! 3. Healthy bit, flipped via the consecutive-timeout counter and
//!    re-admitted by a background probe.
//!
//! Endpoint selection runs the inverse-RTT distribution across the
//! healthy set with a floor so a momentary spike doesn't starve a
//! replica permanently. When every replica is unhealthy, we fall back
//! to the primary index unconditionally — writes need a target, and
//! reads degrade rather than fail.
//!
//! ## Time source
//!
//! Probes run on a configurable cadence (default 10s). To keep the
//! proptest fast and deterministic, time is abstracted behind the
//! [`Clock`] trait. Production code uses [`SystemClock`]; tests use
//! [`FakeClock`].
//!
//! ## Concurrency
//!
//! Per-endpoint state is wrapped in a `Mutex` because the proptest
//! drives it from a single thread and the production caller flips
//! state at low frequency (one observe per RPC, low contention even
//! at high QPS — RPCs themselves are far heavier than the lock).
//! Atomics would shave nanoseconds we don't need.
//!
//! ## Integration
//!
//! The router does NOT own the `Endpoint` pool itself; it answers
//! "which endpoint index should the next read hit?" so the existing
//! [`crate::grpc::Endpoint`] type stays unchanged. See
//! [`HealthAwareRouter::pick_read_index`].

use std::collections::hash_map::RandomState;
use std::hash::{BuildHasher, Hasher};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

use crate::topology::ClusterMembership;

/// Process-unique base combined with a monotonic per-instance counter so
/// independent `HealthAwareRouter` instances stagger evenly within one
/// process (`base + 0, base + 1, ...`) and start at independent offsets
/// across separate processes without hitting replica 0 in lockstep.
fn next_phase_offset() -> usize {
    static PROCESS_BASE: OnceLock<usize> = OnceLock::new();
    static INSTANCE_SEQ: AtomicUsize = AtomicUsize::new(0);
    let base = *PROCESS_BASE.get_or_init(|| {
        let mut hasher = RandomState::new().build_hasher();
        hasher.write_u32(std::process::id());
        hasher.finish() as usize
    });
    base.wrapping_add(INSTANCE_SEQ.fetch_add(1, Ordering::Relaxed))
}

/// EWMA smoothing factor. New samples get 20% weight; the existing
/// average keeps 80%. This corresponds to a soft window of ~5
/// samples for trend tracking; the formal "100 calls" window from the
/// spec is enforced indirectly because after ~100 samples the EWMA
/// has converged within < 1% of the true mean.
const EWMA_ALPHA: f64 = 0.20;

/// Fixed-point integer scale for smooth weighted round-robin credits (`B-61`).
/// `12_000` is divisible by 2, 3, 4, 5, 6, 8, 10, 12, 15, 20, 24, 30, 40, 60,
/// and 120 so common weight ratios (1:1, 1:1:1, 2:1, 3:1, etc.) return to
/// exact zero credit every cycle without IEEE-754 rounding drift.
const WEIGHT_SCALE: i64 = 12_000;

/// Minimum weight floor as a fraction of the median weight. Even a
/// slow replica gets at least this share of traffic so we keep
/// observing its RTT and don't strand it.
const WEIGHT_FLOOR_FRACTION: f64 = 0.10;

/// Default consecutive-timeout threshold for flipping unhealthy.
pub const DEFAULT_TIMEOUT_THRESHOLD: u32 = 3;

/// Default probe cadence for the health checker.
pub const DEFAULT_PROBE_INTERVAL: Duration = Duration::from_secs(10);

/// Result of an RPC the router cares about. Either we measured an
/// RTT (success) or the call hit a timeout (failure that contributes
/// to the circuit breaker).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    /// RPC completed, here is the elapsed time.
    Rtt(Duration),
    /// RPC timed out (or failed in a way the caller treats as a
    /// dead-wire signal). Increments the consecutive-timeout counter.
    Timeout,
}

/// Abstract time source. Production wires [`SystemClock`]; tests
/// drive [`FakeClock`] explicitly.
pub trait Clock: Send + Sync + 'static {
    fn now(&self) -> Instant;
}

/// Real time. Cheap zero-sized struct.
#[derive(Debug, Default, Clone, Copy)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now(&self) -> Instant {
        Instant::now()
    }
}

/// Fake clock for tests. Wraps a `Mutex<Instant>` so test code can
/// `advance(...)` without touching real time.
#[derive(Debug)]
pub struct FakeClock {
    inner: Mutex<Instant>,
}

impl FakeClock {
    pub fn new() -> Self {
        Self {
            inner: Mutex::new(Instant::now()),
        }
    }

    pub fn advance(&self, d: Duration) {
        let mut guard = self.inner.lock().unwrap();
        *guard += d;
    }
}

impl Default for FakeClock {
    fn default() -> Self {
        Self::new()
    }
}

impl Clock for FakeClock {
    fn now(&self) -> Instant {
        *self.inner.lock().unwrap()
    }
}

/// Per-endpoint health/latency state. Accessed under `Mutex`.
#[derive(Debug, Clone)]
struct EndpointHealth {
    url: String,
    /// EWMA of observed RTTs in seconds. `None` until we get our
    /// first sample.
    ewma_rtt_secs: Option<f64>,
    /// Total observation count (capped — we don't need a true count,
    /// just enough to know if we have any samples yet).
    samples: u64,
    /// Consecutive timeout count. Resets on any successful Rtt.
    consecutive_timeouts: u32,
    /// Healthy bit. False means the circuit breaker is open.
    healthy: bool,
    /// Last time we attempted a probe against this endpoint. Only
    /// meaningful when `healthy == false`.
    last_probe: Option<Instant>,
    /// Nginx-style smooth weighted round-robin credit in fixed-point
    /// `WEIGHT_SCALE` units (`sum(eff_weights) ≈ WEIGHT_SCALE`).
    current_weight: i64,
}

impl EndpointHealth {
    fn new(url: String) -> Self {
        Self {
            url,
            ewma_rtt_secs: None,
            samples: 0,
            consecutive_timeouts: 0,
            healthy: true,
            last_probe: None,
            current_weight: 0,
        }
    }

    fn record_rtt(&mut self, rtt: Duration) {
        let secs = rtt.as_secs_f64().max(1e-6);
        self.ewma_rtt_secs = Some(match self.ewma_rtt_secs {
            None => secs,
            Some(prev) => EWMA_ALPHA * secs + (1.0 - EWMA_ALPHA) * prev,
        });
        self.samples = self.samples.saturating_add(1);
        self.consecutive_timeouts = 0;
    }

    fn record_timeout(&mut self, threshold: u32) {
        self.consecutive_timeouts = self.consecutive_timeouts.saturating_add(1);
        if self.consecutive_timeouts >= threshold {
            self.healthy = false;
        }
    }

    /// Reset state on probe success — back into rotation.
    fn admit(&mut self) {
        self.healthy = true;
        self.consecutive_timeouts = 0;
        self.current_weight = 0;
    }
}

/// Configuration knobs. Defaults match the issue spec.
#[derive(Debug, Clone)]
pub struct RouterConfig {
    pub timeout_threshold: u32,
    pub probe_interval: Duration,
}

impl Default for RouterConfig {
    fn default() -> Self {
        Self {
            timeout_threshold: DEFAULT_TIMEOUT_THRESHOLD,
            probe_interval: DEFAULT_PROBE_INTERVAL,
        }
    }
}

/// Health-aware endpoint router.
///
/// Index 0 is always the primary. Indices `1..=replicas.len()` are
/// replicas in declaration order. `pick_read_index` returns one of
/// these; callers map it back onto their `Endpoint` pool.
pub struct HealthAwareRouter {
    /// Per-endpoint state, length == membership.len(). Index 0 is
    /// the primary.
    endpoints: Mutex<Vec<EndpointHealth>>,
    config: RouterConfig,
    clock: Box<dyn Clock>,
    /// `force_primary` short-circuits everything to index 0. Mirrors
    /// the existing `?route=primary` opt-out.
    force_primary: bool,
    /// Per-instance tie-break phase offset so independent routers do not
    /// herd onto replica 0 in lockstep at `t = 0`.
    phase_offset: usize,
}

impl std::fmt::Debug for HealthAwareRouter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let endpoints = self.endpoints.lock().unwrap();
        f.debug_struct("HealthAwareRouter")
            .field("endpoints", &*endpoints)
            .field("config", &self.config)
            .field("force_primary", &self.force_primary)
            .field("phase_offset", &self.phase_offset)
            .finish()
    }
}

impl HealthAwareRouter {
    /// Build a router from a membership snapshot using
    /// [`SystemClock`] and default config.
    pub fn new(membership: ClusterMembership) -> Self {
        Self::with_config(membership, RouterConfig::default(), Box::new(SystemClock))
    }

    /// Like [`new`] but with explicit force-primary (mirrors the
    /// existing `force_primary` flag on `GrpcClient`).
    pub fn with_force_primary(membership: ClusterMembership, force_primary: bool) -> Self {
        let mut r = Self::new(membership);
        r.force_primary = force_primary;
        r
    }

    /// Override the initial tie-break phase offset (useful for deterministic
    /// tests).
    pub fn with_phase_offset(mut self, phase_offset: usize) -> Self {
        self.phase_offset = phase_offset;
        self
    }

    /// Test-friendly constructor.
    pub fn with_config(
        membership: ClusterMembership,
        config: RouterConfig,
        clock: Box<dyn Clock>,
    ) -> Self {
        let endpoints: Vec<EndpointHealth> = membership
            .endpoint_addrs()
            .into_iter()
            .map(EndpointHealth::new)
            .collect();
        Self {
            endpoints: Mutex::new(endpoints),
            config,
            clock,
            force_primary: false,
            phase_offset: next_phase_offset(),
        }
    }

    /// Number of endpoints (primary + replicas).
    pub fn len(&self) -> usize {
        self.endpoints.lock().unwrap().len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Whether `force_primary` is set.
    pub fn force_primary(&self) -> bool {
        self.force_primary
    }

    /// Pick the index of the next endpoint to serve a read.
    ///
    /// - If `force_primary` is set or the only endpoint is the
    ///   primary, returns 0.
    /// - Otherwise selects a healthy replica using smooth weighted
    ///   round-robin over inverse-RTT weights with a starvation floor.
    /// - Falls back to 0 (primary) when every replica is unhealthy.
    pub fn pick_read_index(&self) -> usize {
        self.pick_read_index_where(|_| true)
    }

    /// Pick the index of the next healthy replica matching `eligible`, using
    /// smooth weighted round-robin strictly over the eligible subset (`B-61`).
    ///
    /// Returns `0` (primary) if `force_primary` is set, there are no replicas,
    /// or no healthy replica satisfies `eligible`.
    pub fn pick_read_index_where<F>(&self, eligible: F) -> usize
    where
        F: FnMut(&str) -> bool,
    {
        let mut endpoints = self.endpoints.lock().unwrap();
        self.pick_read_index_locked(&mut endpoints, eligible)
    }

    /// Pick the URL of the next healthy replica matching `eligible` under a
    /// single lock, or `None` when the read should route to the primary.
    pub fn pick_read_url_where<F>(&self, eligible: F) -> Option<String>
    where
        F: FnMut(&str) -> bool,
    {
        let mut endpoints = self.endpoints.lock().unwrap();
        let idx = self.pick_read_index_locked(&mut endpoints, eligible);
        if idx == 0 {
            None
        } else {
            endpoints.get(idx).map(|ep| ep.url.clone())
        }
    }

    fn pick_read_index_locked<F>(&self, endpoints: &mut [EndpointHealth], mut eligible: F) -> usize
    where
        F: FnMut(&str) -> bool,
    {
        if self.force_primary || endpoints.len() <= 1 {
            return 0;
        }
        // Replica indices: 1..endpoints.len(), filtered strictly BEFORE
        // weighted selection so excluded replicas never skew eligible shares.
        let eligible_indices: Vec<usize> = (1..endpoints.len())
            .filter(|&i| endpoints[i].healthy && eligible(&endpoints[i].url))
            .collect();
        if eligible_indices.is_empty() {
            // All-unhealthy or zero-eligible fallback: route to primary.
            return 0;
        }
        if eligible_indices.len() == 1 {
            return eligible_indices[0];
        }

        let (eff_weights, total_weight) = scaled_effective_weights(endpoints, &eligible_indices);
        let count = eligible_indices.len();
        let start = self.phase_offset % count;
        let mut best_pos = start;
        let mut best_weight = i64::MIN;
        for step in 0..count {
            let pos = (start + step) % count;
            let ep_idx = eligible_indices[pos];
            let cw = endpoints[ep_idx]
                .current_weight
                .saturating_add(eff_weights[pos]);
            endpoints[ep_idx].current_weight = cw;
            if cw > best_weight {
                best_weight = cw;
                best_pos = pos;
            }
        }
        let chosen_idx = eligible_indices[best_pos];
        endpoints[chosen_idx].current_weight = endpoints[chosen_idx]
            .current_weight
            .saturating_sub(total_weight);

        // Guard against credit offset drift across changing eligible subsets.
        let max_abs = eligible_indices
            .iter()
            .map(|&i| endpoints[i].current_weight.saturating_abs())
            .max()
            .unwrap_or(0);
        if max_abs > 4 * WEIGHT_SCALE {
            let sum: i128 = eligible_indices
                .iter()
                .map(|&i| i128::from(endpoints[i].current_weight))
                .sum();
            let mean = (sum / (count as i128)) as i64;
            for &ep_idx in &eligible_indices {
                endpoints[ep_idx].current_weight =
                    endpoints[ep_idx].current_weight.saturating_sub(mean);
            }
        }
        chosen_idx
    }

    /// Record an outcome against an endpoint identified by index.
    /// Index 0 is the primary; replicas are 1..=n.
    pub fn observe_index(&self, index: usize, outcome: Outcome) {
        let mut endpoints = self.endpoints.lock().unwrap();
        if let Some(ep) = endpoints.get_mut(index) {
            match outcome {
                Outcome::Rtt(rtt) => ep.record_rtt(rtt),
                Outcome::Timeout => ep.record_timeout(self.config.timeout_threshold),
            }
        }
    }

    /// Record an outcome against an endpoint identified by URL.
    /// Convenience for callers that don't track indices.
    pub fn observe_url(&self, url: &str, outcome: Outcome) {
        let mut endpoints = self.endpoints.lock().unwrap();
        if let Some(ep) = endpoints.iter_mut().find(|ep| ep.url == url) {
            match outcome {
                Outcome::Rtt(rtt) => ep.record_rtt(rtt),
                Outcome::Timeout => ep.record_timeout(self.config.timeout_threshold),
            }
        }
    }

    /// Indices of endpoints that are due for a health probe.
    /// "Due" means: marked unhealthy AND last_probe is `None` or
    /// `>= probe_interval` ago.
    ///
    /// The caller (background task) walks this list, issues a
    /// lightweight RPC against each, and reports back via
    /// [`record_probe_result`]. Decoupling the policy from the
    /// transport keeps this module testable without a tonic server.
    pub fn endpoints_due_for_probe(&self) -> Vec<ProbeTarget> {
        let endpoints = self.endpoints.lock().unwrap();
        let now = self.clock.now();
        endpoints
            .iter()
            .enumerate()
            .filter(|(_, ep)| !ep.healthy)
            .filter(|(_, ep)| match ep.last_probe {
                None => true,
                Some(t) => now.duration_since(t) >= self.config.probe_interval,
            })
            .map(|(i, ep)| ProbeTarget {
                index: i,
                url: ep.url.clone(),
            })
            .collect()
    }

    /// Report the result of a probe attempt. Stamps `last_probe` so
    /// we don't hammer the endpoint, and on success flips it back to
    /// healthy.
    pub fn record_probe_result(&self, index: usize, success: bool) {
        let mut endpoints = self.endpoints.lock().unwrap();
        if let Some(ep) = endpoints.get_mut(index) {
            ep.last_probe = Some(self.clock.now());
            if success {
                ep.admit();
            }
        }
    }

    /// Refresh membership. Endpoints whose URL is unchanged keep
    /// their accumulated state; new URLs start fresh; URLs that
    /// disappear are dropped.
    pub fn update_membership(&mut self, new_membership: ClusterMembership) {
        let mut endpoints = self.endpoints.lock().unwrap();
        let new_urls = new_membership.endpoint_addrs();
        let mut next: Vec<EndpointHealth> = Vec::with_capacity(new_urls.len());
        for url in new_urls {
            if let Some(existing) = endpoints.iter().find(|ep| ep.url == url) {
                next.push(existing.clone());
            } else {
                next.push(EndpointHealth::new(url));
            }
        }
        *endpoints = next;
    }

    /// Snapshot a single endpoint's URL by index. For diagnostics +
    /// the gRPC integration's debug formatting.
    pub fn endpoint_url(&self, index: usize) -> Option<String> {
        self.endpoints
            .lock()
            .unwrap()
            .get(index)
            .map(|ep| ep.url.clone())
    }

    /// Test/diagnostic snapshot of an endpoint's health state.
    #[cfg(test)]
    fn snapshot(&self, index: usize) -> Option<EndpointHealth> {
        self.endpoints.lock().unwrap().get(index).cloned()
    }
}

/// Description of an endpoint that is due for a probe call. Returned
/// by [`HealthAwareRouter::endpoints_due_for_probe`].
#[derive(Debug, Clone)]
pub struct ProbeTarget {
    pub index: usize,
    pub url: String,
}

/// Compute fixed-point integer effective weights (`sum == total_weight`) for
/// `eligible_indices`.
///
/// Sampled replicas use inverse EWMA RTT (`1.0 / rtt_secs`). Unsampled replicas
/// inherit the median weight of sampled eligible replicas (or `1.0` when all
/// eligible replicas are cold) so the first fast sample on replica 0 never
/// starves unsampled peers during cold start or replica join (`B-61`).
fn scaled_effective_weights(
    endpoints: &[EndpointHealth],
    eligible_indices: &[usize],
) -> (Vec<i64>, i64) {
    let mut sampled: Vec<f64> = eligible_indices
        .iter()
        .filter_map(|&i| endpoints[i].ewma_rtt_secs.map(|rtt| 1.0 / rtt.max(1e-6)))
        .collect();
    let neutral_weight = if sampled.is_empty() {
        1.0
    } else {
        sampled.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
        sampled[sampled.len() / 2]
    };
    let raw: Vec<f64> = eligible_indices
        .iter()
        .map(|&i| match endpoints[i].ewma_rtt_secs {
            Some(rtt) => 1.0 / rtt.max(1e-6),
            None => neutral_weight,
        })
        .collect();
    let floored = apply_floor(&raw);
    let total: f64 = floored.iter().sum();
    if total <= 0.0 || !total.is_finite() {
        let uniform = (WEIGHT_SCALE / (eligible_indices.len() as i64)).max(1);
        let weights = vec![uniform; eligible_indices.len()];
        let sum = uniform.saturating_mul(eligible_indices.len() as i64);
        return (weights, sum);
    }
    let scale = WEIGHT_SCALE as f64;
    let weights: Vec<i64> = floored
        .into_iter()
        .map(|w| ((w / total) * scale).round().max(1.0) as i64)
        .collect();
    let sum: i64 = weights.iter().copied().sum();
    (weights, sum)
}

/// Apply the starvation floor. Any weight below
/// `WEIGHT_FLOOR_FRACTION * median(weights)` is lifted to that
/// floor, so even slow replicas keep getting the occasional probe
/// call.
fn apply_floor(weights: &[f64]) -> Vec<f64> {
    if weights.is_empty() {
        return Vec::new();
    }
    let mut sorted = weights.to_vec();
    sorted.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    let median = sorted[sorted.len() / 2];
    let floor = WEIGHT_FLOOR_FRACTION * median;
    weights.iter().map(|w| w.max(floor)).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn membership(primary: &str, replicas: &[&str]) -> ClusterMembership {
        ClusterMembership::from_uri_addresses(
            primary.to_string(),
            replicas.iter().map(|s| s.to_string()).collect(),
        )
    }

    #[test]
    fn single_endpoint_always_returns_primary() {
        let router = HealthAwareRouter::new(membership("primary", &[]));
        for _ in 0..50 {
            assert_eq!(router.pick_read_index(), 0);
        }
    }

    #[test]
    fn force_primary_short_circuits() {
        let router = HealthAwareRouter::with_force_primary(membership("p", &["r1", "r2"]), true);
        for _ in 0..50 {
            assert_eq!(router.pick_read_index(), 0);
        }
    }

    #[test]
    fn cold_start_distributes_across_replicas() {
        let router = HealthAwareRouter::new(membership("p", &["r1", "r2", "r3"]));
        let mut hits: HashMap<usize, u32> = HashMap::new();
        for _ in 0..3000 {
            *hits.entry(router.pick_read_index()).or_insert(0) += 1;
        }
        // Primary should NEVER be hit when replicas are healthy.
        assert_eq!(hits.get(&0).copied().unwrap_or(0), 0);
        // Each replica should get roughly 1/3 of traffic.
        for idx in 1..=3 {
            let n = hits.get(&idx).copied().unwrap_or(0);
            assert!(n > 800 && n < 1200, "replica {idx} got {n} hits");
        }
    }

    #[test]
    fn circuit_breaker_opens_after_k_consecutive_timeouts() {
        let router = HealthAwareRouter::new(membership("p", &["r1", "r2"]));
        // Three timeouts on r1 (index 1).
        for _ in 0..DEFAULT_TIMEOUT_THRESHOLD {
            router.observe_index(1, Outcome::Timeout);
        }
        // Now every read should pick r2 (index 2).
        for _ in 0..200 {
            assert_eq!(router.pick_read_index(), 2);
        }
        let snap = router.snapshot(1).unwrap();
        assert!(!snap.healthy);
        assert_eq!(snap.consecutive_timeouts, DEFAULT_TIMEOUT_THRESHOLD);
    }

    #[test]
    fn rtt_observation_resets_consecutive_timeouts() {
        let router = HealthAwareRouter::new(membership("p", &["r1"]));
        router.observe_index(1, Outcome::Timeout);
        router.observe_index(1, Outcome::Timeout);
        router.observe_index(1, Outcome::Rtt(Duration::from_millis(5)));
        let snap = router.snapshot(1).unwrap();
        assert_eq!(snap.consecutive_timeouts, 0);
        assert!(snap.healthy);
    }

    #[test]
    fn all_unhealthy_replicas_fall_back_to_primary() {
        let router = HealthAwareRouter::new(membership("p", &["r1", "r2"]));
        for _ in 0..DEFAULT_TIMEOUT_THRESHOLD {
            router.observe_index(1, Outcome::Timeout);
            router.observe_index(2, Outcome::Timeout);
        }
        for _ in 0..50 {
            assert_eq!(router.pick_read_index(), 0);
        }
    }

    #[test]
    fn probe_readmits_endpoint() {
        let clock = std::sync::Arc::new(FakeClock::new());
        let router = HealthAwareRouter::with_config(
            membership("p", &["r1", "r2"]),
            RouterConfig::default(),
            Box::new(FakeClockHandle(clock.clone())),
        );
        for _ in 0..DEFAULT_TIMEOUT_THRESHOLD {
            router.observe_index(1, Outcome::Timeout);
        }
        // r1 unhealthy, all reads go to r2.
        assert_eq!(router.pick_read_index(), 2);

        // First call: r1 is due immediately (last_probe is None).
        let due = router.endpoints_due_for_probe();
        assert_eq!(due.len(), 1);
        assert_eq!(due[0].index, 1);

        // Probe succeeds. r1 should be re-admitted.
        router.record_probe_result(1, true);
        let snap = router.snapshot(1).unwrap();
        assert!(snap.healthy);
    }

    #[test]
    fn probe_cadence_respects_interval_under_fake_clock() {
        let clock = std::sync::Arc::new(FakeClock::new());
        let router = HealthAwareRouter::with_config(
            membership("p", &["r1"]),
            RouterConfig {
                timeout_threshold: 1,
                probe_interval: Duration::from_secs(10),
            },
            Box::new(FakeClockHandle(clock.clone())),
        );
        router.observe_index(1, Outcome::Timeout);
        // Due immediately.
        assert_eq!(router.endpoints_due_for_probe().len(), 1);
        // Probe fails -> stays unhealthy, but last_probe stamped.
        router.record_probe_result(1, false);
        // Not due again until 10s elapse.
        assert!(router.endpoints_due_for_probe().is_empty());
        clock.advance(Duration::from_secs(5));
        assert!(router.endpoints_due_for_probe().is_empty());
        clock.advance(Duration::from_secs(6));
        assert_eq!(router.endpoints_due_for_probe().len(), 1);
    }

    #[test]
    fn membership_update_preserves_known_endpoints() {
        let mut router = HealthAwareRouter::new(membership("p", &["r1", "r2"]));
        router.observe_index(1, Outcome::Rtt(Duration::from_millis(10)));
        let prev_samples = router.snapshot(1).unwrap().samples;
        assert_eq!(prev_samples, 1);

        router.update_membership(membership("p", &["r1", "r3"]));
        // r1 retained its sample count; r3 is fresh.
        assert_eq!(router.snapshot(1).unwrap().samples, 1);
        assert_eq!(router.snapshot(2).unwrap().samples, 0);
        assert_eq!(router.snapshot(2).unwrap().url, "r3");
    }

    #[test]
    fn weighted_distribution_favours_faster_replicas() {
        let router = HealthAwareRouter::new(membership("p", &["fast", "slow"]));
        // Seed many samples — fast: 1ms EWMA, slow: 10ms EWMA.
        for _ in 0..200 {
            router.observe_index(1, Outcome::Rtt(Duration::from_millis(1)));
            router.observe_index(2, Outcome::Rtt(Duration::from_millis(10)));
        }
        let mut hits: HashMap<usize, u32> = HashMap::new();
        for _ in 0..10_000 {
            *hits.entry(router.pick_read_index()).or_insert(0) += 1;
        }
        let fast = hits.get(&1).copied().unwrap_or(0) as f64;
        let slow = hits.get(&2).copied().unwrap_or(0) as f64;
        // Inverse-RTT weights: fast gets 10x weight, so ratio
        // ~10:1. With the 10% floor on slow, the floor lifts slow
        // up to ~10% of fast's weight => ratio shifts toward 10:1
        // exactly. Allow ±10% slack.
        let ratio = fast / slow;
        assert!(
            (9.0..=11.0).contains(&ratio),
            "expected ~10:1 fast/slow ratio, got {ratio}"
        );
    }

    fn run_stats(picks: &[usize], replica_count: usize) -> (Vec<usize>, usize, usize) {
        let mut counts = vec![0usize; replica_count];
        let mut last = 0usize;
        let mut run = 0usize;
        let mut max_run = 0usize;
        for &id in picks {
            assert!(id >= 1 && id <= replica_count, "unexpected index {id}");
            counts[id - 1] += 1;
            run = if id == last { run + 1 } else { 1 };
            last = id;
            max_run = max_run.max(run);
        }
        let first64_r1 = picks.iter().take(64).filter(|&&id| id == 1).count();
        (counts, max_run, first64_r1)
    }

    #[test]
    fn b61_warm_equal_latencies_balanced_with_max_run_one() {
        for us in [250u64, 1_000, 5_000] {
            let router =
                HealthAwareRouter::new(membership("p", &["r1", "r2"])).with_phase_offset(0);
            router.observe_index(1, Outcome::Rtt(Duration::from_micros(us)));
            router.observe_index(2, Outcome::Rtt(Duration::from_micros(us)));
            let mut picks = Vec::with_capacity(10_000);
            for _ in 0..10_000 {
                let idx = router.pick_read_index();
                router.observe_index(idx, Outcome::Rtt(Duration::from_micros(us)));
                picks.push(idx);
            }
            let (counts, max_run, first64_r1) = run_stats(&picks, 2);
            assert_eq!(counts, vec![5_000, 5_000], "warm_{us}us counts");
            assert_eq!(max_run, 1, "warm_{us}us max_run");
            assert_eq!(first64_r1, 32, "warm_{us}us first64");
        }
    }

    #[test]
    fn b61_cold_start_explores_all_replicas_without_skew() {
        let router = HealthAwareRouter::new(membership("p", &["r1", "r2"])).with_phase_offset(0);
        let mut picks = Vec::with_capacity(256);
        for _ in 0..256 {
            let idx = router.pick_read_index();
            router.observe_index(idx, Outcome::Rtt(Duration::from_micros(1_000)));
            picks.push(idx);
        }
        let (counts, max_run, first64_r1) = run_stats(&picks, 2);
        assert_eq!(counts, vec![128, 128], "cold_1000us must split 128/128");
        assert_eq!(max_run, 1, "cold_1000us max_run must be 1");
        assert_eq!(first64_r1, 32, "cold_1000us first64");

        // Three-replica cold start also probes all three peers immediately.
        let router3 =
            HealthAwareRouter::new(membership("p", &["r1", "r2", "r3"])).with_phase_offset(0);
        let mut picks3 = Vec::with_capacity(300);
        for _ in 0..300 {
            let idx = router3.pick_read_index();
            router3.observe_index(idx, Outcome::Rtt(Duration::from_micros(1_000)));
            picks3.push(idx);
        }
        let (counts3, max_run3, _) = run_stats(&picks3, 3);
        assert_eq!(counts3, vec![100, 100, 100]);
        assert_eq!(max_run3, 1);
    }

    #[test]
    fn b61_asymmetric_1ms_2ms_proportional_and_smooth() {
        let router = HealthAwareRouter::new(membership("p", &["r1", "r2"])).with_phase_offset(0);
        router.observe_index(1, Outcome::Rtt(Duration::from_micros(1_000)));
        router.observe_index(2, Outcome::Rtt(Duration::from_micros(2_000)));
        let mut picks = Vec::with_capacity(6_000);
        for _ in 0..6_000 {
            let idx = router.pick_read_index();
            let us = if idx == 1 { 1_000 } else { 2_000 };
            router.observe_index(idx, Outcome::Rtt(Duration::from_micros(us)));
            picks.push(idx);
        }
        let (counts, max_run, first64_r1) = run_stats(&picks, 2);
        assert_eq!(counts, vec![4_000, 2_000], "warm_1ms_2ms must split 2:1");
        assert!(max_run <= 2, "warm_1ms_2ms max_run={max_run} must be <= 2");
        assert_eq!(first64_r1, 43, "warm_1ms_2ms first64");
    }

    #[test]
    fn b61_jitter_1ms_stays_balanced_without_burst_runs() {
        let router = HealthAwareRouter::new(membership("p", &["r1", "r2"])).with_phase_offset(0);
        router.observe_index(1, Outcome::Rtt(Duration::from_micros(1_000)));
        router.observe_index(2, Outcome::Rtt(Duration::from_micros(1_000)));
        let mut rng = 47u64;
        let mut picks = Vec::with_capacity(10_000);
        for _ in 0..10_000 {
            rng = rng.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
            let jitter = (rng >> 32) % 401;
            let rtt_us = 1_000 + jitter - 200;
            let idx = router.pick_read_index();
            router.observe_index(idx, Outcome::Rtt(Duration::from_micros(rtt_us)));
            picks.push(idx);
        }
        let (counts, max_run, first64_r1) = run_stats(&picks, 2);
        let diff = counts[0].abs_diff(counts[1]);
        assert!(
            diff <= 200,
            "jitter_1ms should stay balanced: counts={counts:?}"
        );
        assert!(max_run <= 2, "jitter_1ms max_run={max_run} must be <= 2");
        assert!(
            (28..=36).contains(&first64_r1),
            "jitter_1ms first64_r1={first64_r1}"
        );
    }

    #[test]
    fn preferred_pair_tracks_inverse_rtt_over_sixty_reads() {
        for (east_1, east_2, expected, longest) in [
            (1_000, 1_000, [30, 30, 0], 1),
            (4_900, 1_100, [11, 49, 0], 5),
            (1_100, 4_900, [49, 11, 0], 5),
            (100_000, 1_000, [5, 55, 0], 10),
        ] {
            for phase in 0..2 {
                let router = HealthAwareRouter::new(membership("p", &["r1", "r2", "r3"]))
                    .with_phase_offset(phase);
                for (index, micros) in [(1, east_1), (2, east_2), (3, 1)] {
                    router.observe_index(index, Outcome::Rtt(Duration::from_micros(micros)));
                }
                let picks: Vec<_> = (0..60)
                    .map(|_| router.pick_read_index_where(|url| matches!(url, "r1" | "r2")))
                    .collect();
                let (counts, max_run, _) = run_stats(&picks, 3);
                assert_eq!(counts, expected, "RTTs {east_1}/{east_2}, phase {phase}");
                assert_eq!(max_run, longest, "RTTs {east_1}/{east_2}, phase {phase}");
            }
        }
    }

    #[test]
    fn b61_eligible_subset_two_of_three_one_of_two_and_zero_eligible() {
        // two_of_three: 3 healthy replicas, only r1 & r2 eligible -> exact 3000:3000:0, max_run=1.
        let router =
            HealthAwareRouter::new(membership("p", &["r1", "r2", "r3"])).with_phase_offset(0);
        for idx in 1..=3 {
            router.observe_index(idx, Outcome::Rtt(Duration::from_micros(1_000)));
        }
        let mut picks = Vec::with_capacity(6_000);
        for _ in 0..6_000 {
            let idx = router.pick_read_index_where(|url| url == "r1" || url == "r2");
            router.observe_index(idx, Outcome::Rtt(Duration::from_micros(1_000)));
            picks.push(idx);
        }
        let (counts, max_run, first64_r1) = run_stats(&picks, 3);
        assert_eq!(
            counts,
            vec![3_000, 3_000, 0],
            "two_of_three must split 50/50 without remapping skew"
        );
        assert_eq!(max_run, 1, "two_of_three max_run must be 1");
        assert_eq!(first64_r1, 32, "two_of_three first64");

        // one_of_two: only r2 eligible -> exact 0:2000.
        let router2 = HealthAwareRouter::new(membership("p", &["r1", "r2"])).with_phase_offset(0);
        router2.observe_index(1, Outcome::Rtt(Duration::from_micros(1_000)));
        router2.observe_index(2, Outcome::Rtt(Duration::from_micros(1_000)));
        let mut one_picks = Vec::with_capacity(2_000);
        for _ in 0..2_000 {
            let idx = router2.pick_read_index_where(|url| url == "r2");
            one_picks.push(idx);
        }
        let (one_counts, one_max_run, _) = run_stats(&one_picks, 2);
        assert_eq!(one_counts, vec![0, 2_000]);
        assert_eq!(one_max_run, 2_000);

        // zero_eligible: predicate excludes every replica -> falls back to primary (0 / None).
        assert_eq!(router.pick_read_index_where(|_| false), 0);
        assert_eq!(router.pick_read_url_where(|_| false), None);

        // Eligible replicas circuit-broken while excluded r3 stays healthy -> falls back to primary,
        // never remapping onto unhealthy r1/r2 or excluded r3.
        for _ in 0..DEFAULT_TIMEOUT_THRESHOLD {
            router.observe_index(1, Outcome::Timeout);
            router.observe_index(2, Outcome::Timeout);
        }
        assert_eq!(
            router.pick_read_index_where(|url| url == "r1" || url == "r2"),
            0
        );
        assert_eq!(
            router.pick_read_url_where(|url| url == "r1" || url == "r2"),
            None
        );
        assert_eq!(
            router.pick_read_url_where(|url| url == "r3").as_deref(),
            Some("r3")
        );
    }

    #[test]
    fn b61_independent_router_instances_phase_offset_initial_picks() {
        // Deterministic sequential phase offsets split exactly 4:4 (2 replicas) and 2:2:2:2 (4 replicas).
        let mut det_two = [0usize; 2];
        let mut det_four = [0usize; 4];
        for i in 0..8 {
            let r2 = HealthAwareRouter::new(membership("p", &["r1", "r2"])).with_phase_offset(i);
            det_two[r2.pick_read_index() - 1] += 1;
            let r4 = HealthAwareRouter::new(membership("p", &["r1", "r2", "r3", "r4"]))
                .with_phase_offset(i);
            det_four[r4.pick_read_index() - 1] += 1;
        }
        assert_eq!(det_two, [4, 4]);
        assert_eq!(det_four, [2, 2, 2, 2]);

        // Default `HealthAwareRouter::new` auto-staggers independent instances so they
        // never all herd onto replica 1 in lockstep at t = 0 (tolerate concurrent test
        // threads advancing the global sequence by checking balanced spread over 16 instances).
        let mut two_counts = [0usize; 2];
        for _ in 0..16 {
            let r = HealthAwareRouter::new(membership("p", &["r1", "r2"]));
            let first = r.pick_read_index();
            assert!(first == 1 || first == 2);
            two_counts[first - 1] += 1;
        }
        assert!(
            two_counts[0] >= 5 && two_counts[1] >= 5,
            "independent routers must stagger initial picks across 2 replicas: {two_counts:?}"
        );

        let mut four_counts = [0usize; 4];
        for _ in 0..16 {
            let r = HealthAwareRouter::new(membership("p", &["r1", "r2", "r3", "r4"]));
            let first = r.pick_read_index();
            assert!((1..=4).contains(&first));
            four_counts[first - 1] += 1;
        }
        assert!(
            four_counts.iter().all(|&c| c >= 2),
            "independent routers must stagger initial picks across 4 replicas: {four_counts:?}"
        );
    }

    /// Wrapper so `Box<dyn Clock>` can hold a clone-able handle to
    /// the `Arc<FakeClock>` that test code retains for `advance()`.
    struct FakeClockHandle(std::sync::Arc<FakeClock>);
    impl Clock for FakeClockHandle {
        fn now(&self) -> Instant {
            self.0.now()
        }
    }
}

#[cfg(test)]
mod proptest_router {
    use super::*;
    use proptest::prelude::*;
    use std::collections::HashMap;

    proptest! {
        // Steady-state: with all healthy and known EWMA values, the
        // observed frequency tracks the inverse-RTT distribution
        // within ±15%.
        #[test]
        fn weighted_distribution_tracks_inverse_rtt(
            rtts in proptest::collection::vec(1u64..50u64, 2..6usize),
        ) {
            let names: Vec<String> = (0..rtts.len()).map(|i| format!("r{i}")).collect();
            let replicas: Vec<&str> = names.iter().map(|s| s.as_str()).collect();
            let router = HealthAwareRouter::new(
                ClusterMembership::from_uri_addresses(
                    "primary".to_string(),
                    replicas.iter().map(|s| s.to_string()).collect(),
                )
            );
            // Seed RTTs.
            for (i, &rtt_ms) in rtts.iter().enumerate() {
                let idx = i + 1;
                for _ in 0..200 {
                    router.observe_index(idx, Outcome::Rtt(Duration::from_millis(rtt_ms)));
                }
            }
            let n_calls = 10_000usize;
            let mut hits: HashMap<usize, u32> = HashMap::new();
            for _ in 0..n_calls {
                *hits.entry(router.pick_read_index()).or_insert(0) += 1;
            }
            // Compute expected weights with the floor applied.
            let raw_weights: Vec<f64> = rtts.iter().map(|&r| 1.0 / (r as f64 / 1000.0)).collect();
            let expected_weights = apply_floor(&raw_weights);
            let total: f64 = expected_weights.iter().sum();
            for (i, &w) in expected_weights.iter().enumerate() {
                let idx = i + 1;
                let expected = (w / total) * (n_calls as f64);
                let actual = hits.get(&idx).copied().unwrap_or(0) as f64;
                let slack = 0.15 * expected + 50.0;
                prop_assert!(
                    (actual - expected).abs() <= slack,
                    "replica {idx}: expected ~{expected:.0}, got {actual} (slack {slack:.0}); rtts={rtts:?}"
                );
            }
        }

        // Circuit breaker convergence: K consecutive timeouts MUST
        // open the breaker, and any successful Rtt before the K-th
        // MUST reset the counter.
        #[test]
        fn circuit_breaker_open_on_k_consecutive(
            seq in proptest::collection::vec(any::<bool>(), 1..40usize),
        ) {
            let router = HealthAwareRouter::with_config(
                ClusterMembership::from_uri_addresses("p".to_string(), vec!["r1".into()]),
                RouterConfig { timeout_threshold: DEFAULT_TIMEOUT_THRESHOLD, probe_interval: DEFAULT_PROBE_INTERVAL },
                Box::new(SystemClock),
            );
            let mut consecutive = 0u32;
            let mut should_be_unhealthy = false;
            for &is_timeout in &seq {
                if is_timeout {
                    router.observe_index(1, Outcome::Timeout);
                    consecutive += 1;
                    if consecutive >= DEFAULT_TIMEOUT_THRESHOLD {
                        should_be_unhealthy = true;
                    }
                } else {
                    router.observe_index(1, Outcome::Rtt(Duration::from_millis(2)));
                    consecutive = 0;
                    // Successful Rtt does NOT auto-readmit; the
                    // breaker stays open until a probe succeeds.
                    // But it does reset the counter so further
                    // timeouts need K MORE in a row.
                }
            }
            let snap = router.snapshot(1).unwrap();
            if should_be_unhealthy {
                prop_assert!(!snap.healthy);
            }
            // Counter invariant: after a successful Rtt the
            // counter is 0; otherwise it equals trailing timeouts.
            let trailing = seq.iter().rev().take_while(|&&b| b).count() as u32;
            prop_assert_eq!(snap.consecutive_timeouts, trailing);
        }
    }
}
