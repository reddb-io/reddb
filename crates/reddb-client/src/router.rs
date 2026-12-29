use std::collections::hash_map::RandomState;
use std::hash::{BuildHasher, Hasher};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

use crate::topology::ClusterMembership;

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

const EWMA_ALPHA: f64 = 0.20;

const WEIGHT_SCALE: i64 = 12_000;

const WEIGHT_FLOOR_FRACTION: f64 = 0.10;

pub const DEFAULT_TIMEOUT_THRESHOLD: u32 = 3;

pub const DEFAULT_PROBE_INTERVAL: Duration = Duration::from_secs(10);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    Rtt(Duration),
    Timeout,
}

pub trait Clock: Send + Sync + 'static {
    fn now(&self) -> Instant;
}

#[derive(Debug, Default, Clone, Copy)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now(&self) -> Instant {
        Instant::now()
    }
}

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

#[derive(Debug, Clone)]
struct EndpointHealth {
    url: String,
    ewma_rtt_secs: Option<f64>,
    samples: u64,
    consecutive_timeouts: u32,
    healthy: bool,
    last_probe: Option<Instant>,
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

    fn admit(&mut self) {
        self.healthy = true;
        self.consecutive_timeouts = 0;
        self.current_weight = 0;
    }
}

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

pub struct HealthAwareRouter {
    endpoints: Mutex<Vec<EndpointHealth>>,
    config: RouterConfig,
    clock: Box<dyn Clock>,
    force_primary: bool,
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
    pub fn new(membership: ClusterMembership) -> Self {
        Self::with_config(membership, RouterConfig::default(), Box::new(SystemClock))
    }

    pub fn with_force_primary(membership: ClusterMembership, force_primary: bool) -> Self {
        let mut r = Self::new(membership);
        r.force_primary = force_primary;
        r
    }

    pub fn with_phase_offset(mut self, phase_offset: usize) -> Self {
        self.phase_offset = phase_offset;
        self
    }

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

    pub fn len(&self) -> usize {
        self.endpoints.lock().unwrap().len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn force_primary(&self) -> bool {
        self.force_primary
    }

    pub fn pick_read_index(&self) -> usize {
        self.pick_read_index_where(|_| true)
    }

    pub fn pick_read_index_where<F>(&self, eligible: F) -> usize
    where
        F: FnMut(&str) -> bool,
    {
        let mut endpoints = self.endpoints.lock().unwrap();
        self.pick_read_index_locked(&mut endpoints, eligible)
    }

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
        let eligible_indices: Vec<usize> = (1..endpoints.len())
            .filter(|&i| endpoints[i].healthy && eligible(&endpoints[i].url))
            .collect();
        if eligible_indices.is_empty() {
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

    pub fn observe_index(&self, index: usize, outcome: Outcome) {
        let mut endpoints = self.endpoints.lock().unwrap();
        if let Some(ep) = endpoints.get_mut(index) {
            match outcome {
                Outcome::Rtt(rtt) => ep.record_rtt(rtt),
                Outcome::Timeout => ep.record_timeout(self.config.timeout_threshold),
            }
        }
    }

    pub fn observe_url(&self, url: &str, outcome: Outcome) {
        let mut endpoints = self.endpoints.lock().unwrap();
        if let Some(ep) = endpoints.iter_mut().find(|ep| ep.url == url) {
            match outcome {
                Outcome::Rtt(rtt) => ep.record_rtt(rtt),
                Outcome::Timeout => ep.record_timeout(self.config.timeout_threshold),
            }
        }
    }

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

    pub fn record_probe_result(&self, index: usize, success: bool) {
        let mut endpoints = self.endpoints.lock().unwrap();
        if let Some(ep) = endpoints.get_mut(index) {
            ep.last_probe = Some(self.clock.now());
            if success {
                ep.admit();
            }
        }
    }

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

    pub fn endpoint_url(&self, index: usize) -> Option<String> {
        self.endpoints
            .lock()
            .unwrap()
            .get(index)
            .map(|ep| ep.url.clone())
    }

    #[cfg(test)]
    fn snapshot(&self, index: usize) -> Option<EndpointHealth> {
        self.endpoints.lock().unwrap().get(index).cloned()
    }
}

#[derive(Debug, Clone)]
pub struct ProbeTarget {
    pub index: usize,
    pub url: String,
}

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
        assert_eq!(hits.get(&0).copied().unwrap_or(0), 0);
        for idx in 1..=3 {
            let n = hits.get(&idx).copied().unwrap_or(0);
            assert!(n > 800 && n < 1200, "replica {idx} got {n} hits");
        }
    }

    #[test]
    fn circuit_breaker_opens_after_k_consecutive_timeouts() {
        let router = HealthAwareRouter::new(membership("p", &["r1", "r2"]));
        for _ in 0..DEFAULT_TIMEOUT_THRESHOLD {
            router.observe_index(1, Outcome::Timeout);
        }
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
        assert_eq!(router.pick_read_index(), 2);

        let due = router.endpoints_due_for_probe();
        assert_eq!(due.len(), 1);
        assert_eq!(due[0].index, 1);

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
        assert_eq!(router.endpoints_due_for_probe().len(), 1);
        router.record_probe_result(1, false);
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
        assert_eq!(router.snapshot(1).unwrap().samples, 1);
        assert_eq!(router.snapshot(2).unwrap().samples, 0);
        assert_eq!(router.snapshot(2).unwrap().url, "r3");
    }

    #[test]
    fn weighted_distribution_favours_faster_replicas() {
        let router = HealthAwareRouter::new(membership("p", &["fast", "slow"]));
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

        assert_eq!(router.pick_read_index_where(|_| false), 0);
        assert_eq!(router.pick_read_url_where(|_| false), None);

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
                }
            }
            let snap = router.snapshot(1).unwrap();
            if should_be_unhealthy {
                prop_assert!(!snap.healthy);
            }
            let trailing = seq.iter().rev().take_while(|&&b| b).count() as u32;
            prop_assert_eq!(snap.consecutive_timeouts, trailing);
        }
    }
}
