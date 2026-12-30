//! Bounded, deterministic windowed demand and passive RTT telemetry collector (ADR 0089 Step 7).
//!
//! This module is pure (no network, disk, or wall-clock I/O) and lives strictly off the
//! ADR 0073 cluster gossip path. Callers inject deterministic millisecond timestamps
//! (`now_ms`) and feed per-range write origins, fresh-read origins, intra/cross-region
//! byte counters, size/skew snapshots, and passive inter-region RTT observations.
//!
//! Passive-only invariant: [`RttMatrix`] is fed STRICTLY from passive gossip/heartbeat
//! round-trip observations. It spawns zero active ping threads, zero background timers,
//! and performs zero network or wall-clock I/O.
//!
//! Memory is strictly bounded by [`MAX_TRACKED_RANGES`], [`MAX_TRACKED_REGIONS`],
//! [`MAX_WINDOWS_RETAINED`], [`MAX_RTT_SAMPLES_PER_PAIR`], and [`MAX_TRACKED_REGION_PAIRS`]
//! so unbounded or untrusted workloads can never exhaust RAM.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use serde::{Deserialize, Serialize};

/// Hard ceiling on simultaneously tracked `(collection, range_id)` pairs.
pub const MAX_TRACKED_RANGES: usize = 4_096;

/// Hard ceiling on simultaneously tracked distinct region labels.
pub const MAX_TRACKED_REGIONS: usize = 64;

/// Hard ceiling on completed time windows retained per tracked range.
pub const MAX_WINDOWS_RETAINED: usize = 16;

/// Hard ceiling on passive RTT observations retained per directed `(source, target)` pair.
pub const MAX_RTT_SAMPLES_PER_PAIR: usize = 64;

/// Hard ceiling on simultaneously tracked directed `(source_region, target_region)` pairs.
pub const MAX_TRACKED_REGION_PAIRS: usize = 256;

/// Default maximum age (5 minutes) for passive RTT observations before stale eviction.
pub const DEFAULT_RTT_SAMPLE_MAX_AGE_MS: u64 = 5 * 60 * 1_000;

/// Observation mode marker proving [`RttMatrix`] performs zero active probing.
pub const RTT_OBSERVATION_MODE_PASSIVE: &str = "passive_only";

/// Permille scale (`1_000` = 100.0%).
pub const PERMILLE_SCALE: u16 = 1_000;

/// Default EWMA smoothing factor in permille (`250` = alpha 0.25).
pub const DEFAULT_RTT_EWMA_ALPHA_PERMILLE: u16 = 250;

/// Default intra-region RTT estimate when no explicit same-region probe was recorded.
pub const DEFAULT_SELF_REGION_RTT_MS: f64 = 1.0;

/// Default telemetry aggregation window length (60 seconds).
pub const DEFAULT_WINDOW_DURATION_MS: u64 = 60_000;

const _: () = assert!(MAX_TRACKED_RANGES > 0);
const _: () = assert!(MAX_TRACKED_REGIONS > 0);
const _: () = assert!(MAX_WINDOWS_RETAINED > 0);
const _: () = assert!(MAX_RTT_SAMPLES_PER_PAIR > 0);
const _: () = assert!(MAX_TRACKED_REGION_PAIRS > 0);
const _: () = assert!(DEFAULT_RTT_SAMPLE_MAX_AGE_MS > 0);
const _: () = assert!(PERMILLE_SCALE == 1_000);
const _: () = assert!(DEFAULT_RTT_EWMA_ALPHA_PERMILLE > 0);
const _: () = assert!(DEFAULT_RTT_EWMA_ALPHA_PERMILLE <= PERMILLE_SCALE);
const _: () = assert!(DEFAULT_WINDOW_DURATION_MS > 0);

/// Per-window demand and traffic breakdown for one `(collection, range_id)`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RangeDemandSample {
    /// Inclusive window start timestamp in milliseconds.
    pub window_start_ms: u64,
    /// Exclusive window end timestamp in milliseconds.
    pub window_end_ms: u64,
    /// Write operation counts grouped by client/origin region.
    pub writes_by_origin_region: BTreeMap<String, u64>,
    /// Fresh-read operation counts grouped by client/origin region.
    pub fresh_reads_by_origin_region: BTreeMap<String, u64>,
    /// Data volume transferred within the owner's region during this window.
    pub intra_region_bytes: u64,
    /// Data volume crossing the WAN during this window.
    pub cross_region_wan_bytes: u64,
    /// Last reported on-disk size of the range during this window.
    pub range_size_bytes: u64,
    /// Dominant hot-key/subrange skew in permille (`0..=1000`).
    pub key_skew_ratio_permille: u16,
}

impl RangeDemandSample {
    /// Total write operations across all origin regions in this window.
    pub fn total_writes(&self) -> u64 {
        self.writes_by_origin_region
            .values()
            .copied()
            .fold(0_u64, u64::saturating_add)
    }

    /// Total fresh-read operations across all origin regions in this window.
    pub fn total_fresh_reads(&self) -> u64 {
        self.fresh_reads_by_origin_region
            .values()
            .copied()
            .fold(0_u64, u64::saturating_add)
    }

    /// Total write plus fresh-read operations in this window.
    pub fn total_ops(&self) -> u64 {
        self.total_writes().saturating_add(self.total_fresh_reads())
    }

    /// Total intra-region plus cross-region bytes accounted in this window.
    pub fn total_bytes(&self) -> u64 {
        self.intra_region_bytes
            .saturating_add(self.cross_region_wan_bytes)
    }

    /// Write count originating in `region`.
    pub fn writes_from_region(&self, region: &str) -> u64 {
        self.writes_by_origin_region
            .get(region)
            .copied()
            .unwrap_or(0)
    }

    /// Fresh-read count originating in `region`.
    pub fn fresh_reads_from_region(&self, region: &str) -> u64 {
        self.fresh_reads_by_origin_region
            .get(region)
            .copied()
            .unwrap_or(0)
    }

    /// Total writes plus fresh reads originating in `region`.
    pub fn ops_from_region(&self, region: &str) -> u64 {
        self.writes_from_region(region)
            .saturating_add(self.fresh_reads_from_region(region))
    }

    /// Sorted set of all origin regions that generated traffic in this window.
    pub fn origin_regions(&self) -> BTreeSet<&str> {
        let mut regions = BTreeSet::new();
        for region in self.writes_by_origin_region.keys() {
            regions.insert(region.as_str());
        }
        for region in self.fresh_reads_by_origin_region.keys() {
            regions.insert(region.as_str());
        }
        regions
    }

    /// Origin region with the highest total operations (deterministic tie-break by name).
    pub fn dominant_origin_region(&self) -> Option<(&str, u64)> {
        let mut best: Option<(&str, u64)> = None;
        for region in self.origin_regions() {
            let ops = self.ops_from_region(region);
            if ops == 0 {
                continue;
            }
            if best.is_none_or(|(_, best_ops)| ops > best_ops) {
                best = Some((region, ops));
            }
        }
        best
    }
}

/// Deterministic summary statistics for one directed `(source_region, target_region)` pair.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct RttPairStats {
    /// Number of retained passive RTT observations in the pair's bounded ring buffer.
    pub sample_count: usize,
    /// Exponentially weighted moving average RTT in milliseconds.
    pub ewma_ms: f64,
    /// Median (50th percentile) RTT across retained observations in milliseconds.
    pub p50_ms: f64,
    /// 95th percentile RTT across retained observations in milliseconds.
    pub p95_ms: f64,
    /// Timestamp in milliseconds of the newest retained observation for this pair.
    pub last_observed_ms: u64,
}

/// Deterministic JSON-ready summary entry for one directed region pair in [`RttMatrixSnapshot`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RttPairSnapshotEntry {
    pub source_region: String,
    pub target_region: String,
    pub sample_count: usize,
    pub ewma_ms: f64,
    pub p50_ms: f64,
    pub p95_ms: f64,
    pub last_observed_ms: u64,
    pub age_ms: u64,
}

/// Deterministic point-in-time summary of a passive [`RttMatrix`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RttMatrixSnapshot {
    pub mode: String,
    pub generated_at_ms: u64,
    pub ewma_alpha_permille: u16,
    pub self_region_rtt_ms: f64,
    pub tracked_region_count: usize,
    pub tracked_pair_count: usize,
    pub tracked_regions_max: usize,
    pub tracked_pairs_max: usize,
    pub samples_per_pair_max: usize,
    pub pairs: Vec<RttPairSnapshotEntry>,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
struct RttObservation {
    rtt_ms: f64,
    observed_at_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct DirectedRttPairState {
    ewma_ms: f64,
    last_observed_ms: u64,
    samples: VecDeque<RttObservation>,
}

impl DirectedRttPairState {
    fn new(rtt_ms: f64, observed_at_ms: u64) -> Self {
        let mut samples = VecDeque::with_capacity(1);
        samples.push_back(RttObservation {
            rtt_ms,
            observed_at_ms,
        });
        Self {
            ewma_ms: rtt_ms,
            last_observed_ms: observed_at_ms,
            samples,
        }
    }

    fn push_observation(
        &mut self,
        rtt_ms: f64,
        observed_at_ms: u64,
        ewma_alpha_permille: u16,
        samples_max: usize,
    ) {
        let alpha = f64::from(ewma_alpha_permille) / f64::from(PERMILLE_SCALE);
        let updated = alpha * rtt_ms + (1.0 - alpha) * self.ewma_ms;
        assert!(
            updated.is_finite() && updated >= 0.0,
            "invariant: updated EWMA RTT must remain finite and non-negative"
        );
        self.ewma_ms = updated;
        self.last_observed_ms = self.last_observed_ms.max(observed_at_ms);
        if self.samples.len() >= samples_max {
            self.samples.pop_front();
        }
        self.samples.push_back(RttObservation {
            rtt_ms,
            observed_at_ms,
        });
        assert!(
            self.samples.len() <= samples_max,
            "invariant: per-pair RTT ring buffer must stay within bound"
        );
    }

    fn evict_stale(&mut self, now_ms: u64, max_age_ms: u64, ewma_alpha_permille: u16) -> usize {
        let before = self.samples.len();
        self.samples
            .retain(|obs| now_ms.saturating_sub(obs.observed_at_ms) <= max_age_ms);
        let evicted = before.saturating_sub(self.samples.len());
        if evicted > 0 && !self.samples.is_empty() {
            let alpha = f64::from(ewma_alpha_permille) / f64::from(PERMILLE_SCALE);
            let mut iter = self.samples.iter();
            let first = iter
                .next()
                .expect("invariant: non-empty RTT sample ring has first element");
            let mut ewma = first.rtt_ms;
            let mut latest_ms = first.observed_at_ms;
            for obs in iter {
                ewma = alpha * obs.rtt_ms + (1.0 - alpha) * ewma;
                latest_ms = latest_ms.max(obs.observed_at_ms);
            }
            assert!(
                ewma.is_finite() && ewma >= 0.0,
                "invariant: recomputed EWMA RTT must remain finite and non-negative"
            );
            self.ewma_ms = ewma;
            self.last_observed_ms = latest_ms;
        }
        evicted
    }

    fn stats(&self) -> Option<RttPairStats> {
        if self.samples.is_empty() {
            return None;
        }
        let mut sorted: Vec<f64> = self.samples.iter().map(|obs| obs.rtt_ms).collect();
        sorted.sort_by(f64::total_cmp);
        let p50_ms = percentile_nearest_rank(&sorted, 500);
        let p95_ms = percentile_nearest_rank(&sorted, 950);
        assert!(
            p50_ms <= p95_ms,
            "invariant: p50 RTT must never exceed p95 RTT"
        );
        Some(RttPairStats {
            sample_count: self.samples.len(),
            ewma_ms: self.ewma_ms,
            p50_ms,
            p95_ms,
            last_observed_ms: self.last_observed_ms,
        })
    }
}

/// Bounded passive inter-region RTT matrix with per-pair ring buffers and stale eviction.
///
/// Passive-only invariant: fed STRICTLY from passive gossip or heartbeat round-trip
/// observations via [`RttMatrix::observe_passive_rtt`] (zero active ping threads, zero
/// background timers, zero network sockets, zero wall-clock reads).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RttMatrix {
    ewma_alpha_permille: u16,
    self_region_rtt_ms: f64,
    tracked_regions_max: usize,
    tracked_pairs_max: usize,
    samples_per_pair_max: usize,
    tracked_pair_count: usize,
    rejected_observation_count: u64,
    known_regions: BTreeSet<String>,
    directed_pairs: BTreeMap<String, BTreeMap<String, DirectedRttPairState>>,
}

impl Default for RttMatrix {
    fn default() -> Self {
        Self::new(DEFAULT_RTT_EWMA_ALPHA_PERMILLE, DEFAULT_SELF_REGION_RTT_MS)
    }
}

impl RttMatrix {
    /// Construct an RTT matrix with explicit EWMA alpha (permille `1..=1000`) and
    /// default intra-region RTT in milliseconds.
    pub fn new(ewma_alpha_permille: u16, self_region_rtt_ms: f64) -> Self {
        Self::with_max_regions(ewma_alpha_permille, self_region_rtt_ms, MAX_TRACKED_REGIONS)
    }

    /// Construct an RTT matrix with an explicit upper bound on tracked regions
    /// (`1..=MAX_TRACKED_REGIONS`) and default pair/sample ring bounds.
    pub fn with_max_regions(
        ewma_alpha_permille: u16,
        self_region_rtt_ms: f64,
        tracked_regions_max: usize,
    ) -> Self {
        Self::with_bounds(
            ewma_alpha_permille,
            self_region_rtt_ms,
            tracked_regions_max,
            MAX_TRACKED_REGION_PAIRS,
            MAX_RTT_SAMPLES_PER_PAIR,
        )
    }

    /// Construct an RTT matrix with explicit region, directed-pair, and per-pair ring bounds.
    pub fn with_bounds(
        ewma_alpha_permille: u16,
        self_region_rtt_ms: f64,
        tracked_regions_max: usize,
        tracked_pairs_max: usize,
        samples_per_pair_max: usize,
    ) -> Self {
        assert!(
            (1..=PERMILLE_SCALE).contains(&ewma_alpha_permille),
            "invariant: ewma_alpha_permille must be in 1..=1000"
        );
        assert!(
            self_region_rtt_ms.is_finite() && self_region_rtt_ms >= 0.0,
            "invariant: self_region_rtt_ms must be finite and non-negative"
        );
        assert!(
            (1..=MAX_TRACKED_REGIONS).contains(&tracked_regions_max),
            "invariant: tracked_regions_max must be in 1..=MAX_TRACKED_REGIONS"
        );
        assert!(
            (1..=MAX_TRACKED_REGION_PAIRS).contains(&tracked_pairs_max),
            "invariant: tracked_pairs_max must be in 1..=MAX_TRACKED_REGION_PAIRS"
        );
        assert!(
            (1..=MAX_RTT_SAMPLES_PER_PAIR).contains(&samples_per_pair_max),
            "invariant: samples_per_pair_max must be in 1..=MAX_RTT_SAMPLES_PER_PAIR"
        );
        Self {
            ewma_alpha_permille,
            self_region_rtt_ms,
            tracked_regions_max,
            tracked_pairs_max,
            samples_per_pair_max,
            tracked_pair_count: 0,
            rejected_observation_count: 0,
            known_regions: BTreeSet::new(),
            directed_pairs: BTreeMap::new(),
        }
    }

    /// Structurally proves this matrix performs zero active network probing.
    pub fn is_passive_only(&self) -> bool {
        true
    }

    /// Configured EWMA smoothing factor in permille (`1..=1000`).
    pub fn ewma_alpha_permille(&self) -> u16 {
        self.ewma_alpha_permille
    }

    /// Configured default intra-region RTT in milliseconds.
    pub fn self_region_rtt_ms(&self) -> f64 {
        self.self_region_rtt_ms
    }

    /// Number of distinct regions currently registered in the matrix.
    pub fn tracked_region_count(&self) -> usize {
        self.known_regions.len()
    }

    /// Number of directed `(source_region, target_region)` pairs currently tracked.
    pub fn tracked_pair_count(&self) -> usize {
        self.tracked_pair_count
    }

    /// Configured ceiling on simultaneously tracked directed region pairs.
    pub fn tracked_pairs_max(&self) -> usize {
        self.tracked_pairs_max
    }

    /// Configured ceiling on retained samples per directed region pair.
    pub fn samples_per_pair_max(&self) -> usize {
        self.samples_per_pair_max
    }

    /// Cumulative count of passive observations rejected due to invalid input or capacity bounds.
    pub fn rejected_observation_count(&self) -> u64 {
        self.rejected_observation_count
    }

    /// Record a passive gossip/heartbeat RTT observation for `(source_region, target_region)`.
    ///
    /// Fail-closed without panicking: returns `false` if either region name is blank,
    /// `rtt_ms` is NaN/Inf/negative, or admitting an unseen region or pair would exceed
    /// `tracked_regions_max` or `tracked_pairs_max`.
    pub fn observe_passive_rtt(
        &mut self,
        source_region: &str,
        target_region: &str,
        rtt_ms: f64,
        observed_at_ms: u64,
    ) -> bool {
        if !is_valid_rtt_input(source_region, target_region, rtt_ms) {
            self.rejected_observation_count = self.rejected_observation_count.saturating_add(1);
            return false;
        }
        let normalized_rtt_ms = normalize_zero_rtt_ms(rtt_ms);
        if !self.admit_directed_pairs(&[(source_region, target_region)]) {
            return false;
        }
        self.record_directed_observation(
            source_region,
            target_region,
            normalized_rtt_ms,
            observed_at_ms,
        );
        self.assert_bounds();
        true
    }

    /// Record a passive symmetric RTT observation for both `(region_a, region_b)` and
    /// `(region_b, region_a)` atomically (updating once when `region_a == region_b`).
    pub fn observe_passive_rtt_symmetric(
        &mut self,
        region_a: &str,
        region_b: &str,
        rtt_ms: f64,
        observed_at_ms: u64,
    ) -> bool {
        if !is_valid_rtt_input(region_a, region_b, rtt_ms) {
            self.rejected_observation_count = self.rejected_observation_count.saturating_add(1);
            return false;
        }
        let normalized_rtt_ms = normalize_zero_rtt_ms(rtt_ms);
        let admitted = if region_a == region_b {
            self.admit_directed_pairs(&[(region_a, region_b)])
        } else {
            self.admit_directed_pairs(&[(region_a, region_b), (region_b, region_a)])
        };
        if !admitted {
            return false;
        }
        self.record_directed_observation(region_a, region_b, normalized_rtt_ms, observed_at_ms);
        if region_a != region_b {
            self.record_directed_observation(region_b, region_a, normalized_rtt_ms, observed_at_ms);
        }
        self.assert_bounds();
        true
    }

    /// Record a directed RTT sample from `from_region` to `to_region` (timestamp `0`).
    ///
    /// Returns `false` if either region name is blank, `rtt_ms` is negative or non-finite,
    /// or adding unseen regions/pairs would exceed bounds.
    pub fn record_sample(&mut self, from_region: &str, to_region: &str, rtt_ms: f64) -> bool {
        self.observe_passive_rtt(from_region, to_region, rtt_ms, 0)
    }

    /// Record a symmetric RTT sample for both `(region_a, region_b)` and
    /// `(region_b, region_a)` (timestamp `0`, updating only once when `region_a == region_b`).
    pub fn record_symmetric_sample(&mut self, region_a: &str, region_b: &str, rtt_ms: f64) -> bool {
        self.observe_passive_rtt_symmetric(region_a, region_b, rtt_ms, 0)
    }

    /// Evict all retained observations strictly older than `max_age_ms` relative to `now_ms`.
    ///
    /// Recomputes EWMA over remaining fresh samples for partially evicted pairs, drops pairs
    /// whose sample rings become empty, and prunes orphaned region labels. Returns the total
    /// number of observations evicted.
    pub fn evict_stale(&mut self, now_ms: u64, max_age_ms: u64) -> usize {
        let mut evicted_total: usize = 0;
        let alpha_permille = self.ewma_alpha_permille;

        for targets in self.directed_pairs.values_mut() {
            for state in targets.values_mut() {
                let evicted = state.evict_stale(now_ms, max_age_ms, alpha_permille);
                evicted_total = evicted_total.saturating_add(evicted);
            }
            targets.retain(|_, state| !state.samples.is_empty());
        }
        self.directed_pairs.retain(|_, targets| !targets.is_empty());

        let mut active_pair_count: usize = 0;
        let mut active_regions = BTreeSet::new();
        for (src, targets) in &self.directed_pairs {
            active_regions.insert(src.clone());
            for dst in targets.keys() {
                active_regions.insert(dst.clone());
                active_pair_count += 1;
            }
        }
        self.tracked_pair_count = active_pair_count;
        self.known_regions = active_regions;
        self.assert_bounds();
        evicted_total
    }

    /// Strict directed EWMA RTT lookup without reverse-direction fallback.
    pub fn directed_rtt_ms(&self, from_region: &str, to_region: &str) -> Option<f64> {
        self.directed_pairs
            .get(from_region)
            .and_then(|targets| targets.get(to_region))
            .filter(|state| !state.samples.is_empty())
            .map(|state| state.ewma_ms)
    }

    /// Deterministic summary stats for one directed `(src, dst)` region pair.
    pub fn region_pair_stats(&self, src: &str, dst: &str) -> Option<RttPairStats> {
        if src.trim().is_empty() || dst.trim().is_empty() {
            return None;
        }
        self.directed_pairs
            .get(src)
            .and_then(|targets| targets.get(dst))
            .and_then(DirectedRttPairState::stats)
    }

    /// Estimated RTT from `from_region` to `to_region`.
    ///
    /// Resolution order:
    /// 1. Explicit directed sample `(from_region, to_region)`.
    /// 2. Default `self_region_rtt_ms` when `from_region == to_region`.
    /// 3. Reverse directed sample `(to_region, from_region)` for symmetric matrices.
    pub fn rtt_ms(&self, from_region: &str, to_region: &str) -> Option<f64> {
        if from_region.trim().is_empty() || to_region.trim().is_empty() {
            return None;
        }
        if let Some(direct) = self.directed_rtt_ms(from_region, to_region) {
            return Some(direct);
        }
        if from_region == to_region {
            return Some(self.self_region_rtt_ms);
        }
        self.directed_rtt_ms(to_region, from_region)
    }

    /// Deterministic typed snapshot of all currently tracked passive RTT pairs at `now_ms`.
    pub fn snapshot(&self, now_ms: u64) -> RttMatrixSnapshot {
        let mut pairs = Vec::with_capacity(self.tracked_pair_count);
        for (src, targets) in &self.directed_pairs {
            for (dst, state) in targets {
                let Some(stats) = state.stats() else {
                    continue;
                };
                pairs.push(RttPairSnapshotEntry {
                    source_region: src.clone(),
                    target_region: dst.clone(),
                    sample_count: stats.sample_count,
                    ewma_ms: stats.ewma_ms,
                    p50_ms: stats.p50_ms,
                    p95_ms: stats.p95_ms,
                    last_observed_ms: stats.last_observed_ms,
                    age_ms: now_ms.saturating_sub(stats.last_observed_ms),
                });
            }
        }
        assert_eq!(
            pairs.len(),
            self.tracked_pair_count,
            "invariant: snapshot pair count must match tracked_pair_count"
        );
        RttMatrixSnapshot {
            mode: RTT_OBSERVATION_MODE_PASSIVE.to_owned(),
            generated_at_ms: now_ms,
            ewma_alpha_permille: self.ewma_alpha_permille,
            self_region_rtt_ms: self.self_region_rtt_ms,
            tracked_region_count: self.known_regions.len(),
            tracked_pair_count: self.tracked_pair_count,
            tracked_regions_max: self.tracked_regions_max,
            tracked_pairs_max: self.tracked_pairs_max,
            samples_per_pair_max: self.samples_per_pair_max,
            pairs,
        }
    }

    /// Deterministic JSON snapshot of the passive RTT matrix at `now_ms`.
    pub fn snapshot_json(&self, now_ms: u64) -> serde_json::Value {
        serde_json::to_value(self.snapshot(now_ms))
            .expect("invariant: finite RttMatrixSnapshot serializes to JSON")
    }

    fn admit_directed_pairs(&mut self, pairs: &[(&str, &str)]) -> bool {
        let mut new_regions: BTreeSet<&str> = BTreeSet::new();
        let mut new_pair_count: usize = 0;
        let mut seen_new_pairs: BTreeSet<(&str, &str)> = BTreeSet::new();

        for &(src, dst) in pairs {
            if !self.known_regions.contains(src) {
                new_regions.insert(src);
            }
            if !self.known_regions.contains(dst) {
                new_regions.insert(dst);
            }
            let exists = self
                .directed_pairs
                .get(src)
                .is_some_and(|targets| targets.contains_key(dst));
            if !exists && seen_new_pairs.insert((src, dst)) {
                new_pair_count += 1;
            }
        }

        if self.known_regions.len().saturating_add(new_regions.len()) > self.tracked_regions_max {
            self.rejected_observation_count = self.rejected_observation_count.saturating_add(1);
            return false;
        }
        if self.tracked_pair_count.saturating_add(new_pair_count) > self.tracked_pairs_max {
            self.rejected_observation_count = self.rejected_observation_count.saturating_add(1);
            return false;
        }

        for region in new_regions {
            self.known_regions.insert(region.to_owned());
        }
        true
    }

    fn record_directed_observation(
        &mut self,
        from_region: &str,
        to_region: &str,
        rtt_ms: f64,
        observed_at_ms: u64,
    ) {
        let alpha_permille = self.ewma_alpha_permille;
        let samples_max = self.samples_per_pair_max;
        let targets = self
            .directed_pairs
            .entry(from_region.to_owned())
            .or_default();
        if let Some(state) = targets.get_mut(to_region) {
            state.push_observation(rtt_ms, observed_at_ms, alpha_permille, samples_max);
        } else {
            targets.insert(
                to_region.to_owned(),
                DirectedRttPairState::new(rtt_ms, observed_at_ms),
            );
            self.tracked_pair_count += 1;
        }
    }

    fn assert_bounds(&self) {
        assert!(
            self.known_regions.len() <= self.tracked_regions_max,
            "invariant: RTT matrix region count must stay within bound"
        );
        assert!(
            self.tracked_pair_count <= self.tracked_pairs_max,
            "invariant: RTT matrix pair count must stay within bound"
        );
    }
}

fn is_valid_rtt_input(from_region: &str, to_region: &str, rtt_ms: f64) -> bool {
    !from_region.trim().is_empty()
        && !to_region.trim().is_empty()
        && rtt_ms.is_finite()
        && rtt_ms >= 0.0
}

fn normalize_zero_rtt_ms(rtt_ms: f64) -> f64 {
    if rtt_ms == 0.0 {
        0.0
    } else {
        rtt_ms
    }
}

fn percentile_nearest_rank(sorted: &[f64], percentile_permille: u16) -> f64 {
    assert!(
        !sorted.is_empty(),
        "invariant: percentile requires at least one observation"
    );
    assert!(
        (1..=PERMILLE_SCALE).contains(&percentile_permille),
        "invariant: percentile_permille must be in 1..=1000"
    );
    let rank_1_based = sorted
        .len()
        .saturating_mul(usize::from(percentile_permille))
        .div_ceil(usize::from(PERMILLE_SCALE));
    let index = rank_1_based.saturating_sub(1).min(sorted.len() - 1);
    sorted[index]
}

/// Per-origin-region demand summary paired with passive RTT estimates.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RegionalDemandSummary {
    pub origin_region: String,
    pub write_ops: u64,
    pub fresh_read_ops: u64,
    pub total_ops: u64,
    pub share_permille: u16,
    pub passive_rtt_ms: Option<f64>,
    pub passive_rtt_stats: Option<RttPairStats>,
}

/// Windowed demand telemetry summary for one `(collection, range_id)` paired with passive RTT.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RangeDemandTelemetrySnapshot {
    pub collection: String,
    pub range_id: String,
    pub completed_window_count: usize,
    pub total_writes: u64,
    pub total_fresh_reads: u64,
    pub total_ops: u64,
    pub intra_region_bytes: u64,
    pub cross_region_wan_bytes: u64,
    pub latest_range_size_bytes: u64,
    pub latest_key_skew_ratio_permille: u16,
    pub dominant_origin_region: Option<String>,
    pub regional_demand: Vec<RegionalDemandSummary>,
}

/// Combined point-in-time snapshot of regional demand telemetry and passive RTT estimates.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DemandTelemetrySnapshot {
    pub generated_at_ms: u64,
    pub active_window_start_ms: u64,
    pub window_duration_ms: u64,
    pub tracked_range_count: usize,
    pub tracked_region_count: usize,
    pub evicted_range_count: u64,
    pub dropped_region_sample_count: u64,
    pub ranges: Vec<RangeDemandTelemetrySnapshot>,
    pub rtt_matrix: RttMatrixSnapshot,
}

/// Configuration for [`DemandTelemetryCollector`] enforcing explicit memory bounds.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DemandTelemetryConfig {
    /// Length of each aggregation window in milliseconds.
    pub window_duration_ms: u64,
    /// Maximum `(collection, range_id)` pairs retained (`1..=MAX_TRACKED_RANGES`).
    pub tracked_ranges_max: usize,
    /// Maximum distinct origin regions retained (`1..=MAX_TRACKED_REGIONS`).
    pub tracked_regions_max: usize,
    /// Maximum completed windows retained per range (`1..=MAX_WINDOWS_RETAINED`).
    pub windows_retained_max: usize,
}

impl Default for DemandTelemetryConfig {
    fn default() -> Self {
        Self {
            window_duration_ms: DEFAULT_WINDOW_DURATION_MS,
            tracked_ranges_max: MAX_TRACKED_RANGES,
            tracked_regions_max: MAX_TRACKED_REGIONS,
            windows_retained_max: MAX_WINDOWS_RETAINED,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct RangeTelemetryHistory {
    active: RangeDemandSample,
    completed: Vec<RangeDemandSample>,
    last_touch_seq: u64,
}

/// Bounded, deterministic windowed collector of per-range demand and WAN telemetry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DemandTelemetryCollector {
    config: DemandTelemetryConfig,
    active_window_start_ms: u64,
    touch_seq_next: u64,
    tracked_range_count: usize,
    evicted_range_count: u64,
    dropped_region_sample_count: u64,
    known_regions: BTreeSet<String>,
    ranges: BTreeMap<String, BTreeMap<String, RangeTelemetryHistory>>,
}

impl DemandTelemetryCollector {
    /// Construct a collector with default memory bounds and explicit window duration.
    pub fn new(window_duration_ms: u64, initial_now_ms: u64) -> Self {
        let config = DemandTelemetryConfig {
            window_duration_ms,
            ..DemandTelemetryConfig::default()
        };
        Self::with_config(config, initial_now_ms)
    }

    /// Construct a collector with custom bounded configuration and deterministic start time.
    pub fn with_config(config: DemandTelemetryConfig, initial_now_ms: u64) -> Self {
        assert!(
            config.window_duration_ms > 0,
            "invariant: window_duration_ms must be > 0"
        );
        assert!(
            (1..=MAX_TRACKED_RANGES).contains(&config.tracked_ranges_max),
            "invariant: tracked_ranges_max must be in 1..=MAX_TRACKED_RANGES"
        );
        assert!(
            (1..=MAX_TRACKED_REGIONS).contains(&config.tracked_regions_max),
            "invariant: tracked_regions_max must be in 1..=MAX_TRACKED_REGIONS"
        );
        assert!(
            (1..=MAX_WINDOWS_RETAINED).contains(&config.windows_retained_max),
            "invariant: windows_retained_max must be in 1..=MAX_WINDOWS_RETAINED"
        );
        Self {
            config,
            active_window_start_ms: initial_now_ms,
            touch_seq_next: 1,
            tracked_range_count: 0,
            evicted_range_count: 0,
            dropped_region_sample_count: 0,
            known_regions: BTreeSet::new(),
            ranges: BTreeMap::new(),
        }
    }

    /// Active window start timestamp in milliseconds.
    pub fn active_window_start_ms(&self) -> u64 {
        self.active_window_start_ms
    }

    /// Configured window duration in milliseconds.
    pub fn window_duration_ms(&self) -> u64 {
        self.config.window_duration_ms
    }

    /// Number of currently tracked `(collection, range_id)` entries.
    pub fn tracked_range_count(&self) -> usize {
        self.tracked_range_count
    }

    /// Number of distinct origin regions currently tracked.
    pub fn tracked_region_count(&self) -> usize {
        self.known_regions.len()
    }

    /// Cumulative count of ranges evicted due to `tracked_ranges_max`.
    pub fn evicted_range_count(&self) -> u64 {
        self.evicted_range_count
    }

    /// Cumulative count of region samples dropped due to `tracked_regions_max`.
    pub fn dropped_region_sample_count(&self) -> u64 {
        self.dropped_region_sample_count
    }

    /// Record `count` write operations originating in `origin_region` for `(collection, range_id)`.
    ///
    /// Returns `false` if any identifier is empty or `origin_region` exceeds `tracked_regions_max`.
    pub fn record_write(
        &mut self,
        collection: &str,
        range_id: &str,
        origin_region: &str,
        count: u64,
    ) -> bool {
        if collection.is_empty() || range_id.is_empty() || origin_region.is_empty() {
            return false;
        }
        if !self.admit_region(origin_region) {
            return false;
        }
        let regions_max = self.config.tracked_regions_max;
        let history = self.touch_or_insert_range(collection, range_id);
        if count > 0 {
            let entry = history
                .active
                .writes_by_origin_region
                .entry(origin_region.to_owned())
                .or_insert(0);
            *entry = entry.saturating_add(count);
        }
        assert!(
            history.active.writes_by_origin_region.len() <= regions_max,
            "invariant: per-range write regions must stay within bound"
        );
        true
    }

    /// Record `count` fresh-read operations originating in `origin_region` for
    /// `(collection, range_id)`.
    ///
    /// Returns `false` if any identifier is empty or `origin_region` exceeds `tracked_regions_max`.
    pub fn record_fresh_read(
        &mut self,
        collection: &str,
        range_id: &str,
        origin_region: &str,
        count: u64,
    ) -> bool {
        if collection.is_empty() || range_id.is_empty() || origin_region.is_empty() {
            return false;
        }
        if !self.admit_region(origin_region) {
            return false;
        }
        let regions_max = self.config.tracked_regions_max;
        let history = self.touch_or_insert_range(collection, range_id);
        if count > 0 {
            let entry = history
                .active
                .fresh_reads_by_origin_region
                .entry(origin_region.to_owned())
                .or_insert(0);
            *entry = entry.saturating_add(count);
        }
        assert!(
            history.active.fresh_reads_by_origin_region.len() <= regions_max,
            "invariant: per-range read regions must stay within bound"
        );
        true
    }

    /// Record intra-region and cross-region WAN byte volumes for `(collection, range_id)`.
    pub fn record_wan_bytes(
        &mut self,
        collection: &str,
        range_id: &str,
        intra_region_bytes: u64,
        cross_region_wan_bytes: u64,
    ) -> bool {
        if collection.is_empty() || range_id.is_empty() {
            return false;
        }
        let history = self.touch_or_insert_range(collection, range_id);
        history.active.intra_region_bytes = history
            .active
            .intra_region_bytes
            .saturating_add(intra_region_bytes);
        history.active.cross_region_wan_bytes = history
            .active
            .cross_region_wan_bytes
            .saturating_add(cross_region_wan_bytes);
        true
    }

    /// Record the latest range size and dominant hot-key/subrange skew (`0..=1000` permille)
    /// for `(collection, range_id)` in the active window.
    pub fn record_range_stats(
        &mut self,
        collection: &str,
        range_id: &str,
        range_size_bytes: u64,
        key_skew_ratio_permille: u16,
    ) -> bool {
        if collection.is_empty() || range_id.is_empty() || key_skew_ratio_permille > PERMILLE_SCALE
        {
            return false;
        }
        let history = self.touch_or_insert_range(collection, range_id);
        history.active.range_size_bytes = range_size_bytes;
        history.active.key_skew_ratio_permille = key_skew_ratio_permille;
        true
    }

    /// Advance the deterministic clock to `now_ms`, sealing completed windows into each
    /// tracked range's bounded ring buffer.
    ///
    /// Returns the number of windows rolled (`0` if `now_ms` has not reached the next
    /// window boundary or moved backwards). Large forward jumps execute in bounded
    /// `O(tracked_ranges * windows_retained_max)` work.
    pub fn roll_window(&mut self, now_ms: u64) -> u64 {
        let Some(next_boundary_ms) = self
            .active_window_start_ms
            .checked_add(self.config.window_duration_ms)
        else {
            return 0;
        };
        if now_ms < next_boundary_ms {
            return 0;
        }

        let elapsed_ms = now_ms - self.active_window_start_ms;
        let windows_elapsed = elapsed_ms / self.config.window_duration_ms;
        assert!(
            windows_elapsed >= 1,
            "invariant: boundary check guarantees at least one elapsed window"
        );

        let duration_ms = self.config.window_duration_ms;
        let retained_max = self.config.windows_retained_max;
        let retained_max_u64 =
            u64::try_from(retained_max).expect("invariant: windows_retained_max fits in u64");
        let start_ms = self.active_window_start_ms;
        let new_active_start_ms =
            start_ms.saturating_add(windows_elapsed.saturating_mul(duration_ms));

        for by_range in self.ranges.values_mut() {
            for history in by_range.values_mut() {
                roll_range_history(
                    history,
                    start_ms,
                    new_active_start_ms,
                    duration_ms,
                    windows_elapsed,
                    retained_max,
                    retained_max_u64,
                );
            }
        }

        self.active_window_start_ms = new_active_start_ms;
        windows_elapsed
    }

    /// Contiguous chronological slice `[oldest, ..., newest]` of completed windows for
    /// `(collection, range_id)`. Returns an empty slice if the range is untracked or has
    /// no completed windows yet.
    pub fn recent_windows(&self, collection: &str, range_id: &str) -> &[RangeDemandSample] {
        self.ranges
            .get(collection)
            .and_then(|by_range| by_range.get(range_id))
            .map_or(&[], |history| history.completed.as_slice())
    }

    /// Inspect the currently open (unsealed) window sample for `(collection, range_id)`.
    pub fn active_window_sample(
        &self,
        collection: &str,
        range_id: &str,
    ) -> Option<&RangeDemandSample> {
        self.ranges
            .get(collection)
            .and_then(|by_range| by_range.get(range_id))
            .map(|history| &history.active)
    }

    /// Summarize per-origin-region read/write demand for `(collection, range_id)` paired
    /// with passive RTT estimates toward `owner_region`.
    ///
    /// Aggregates all retained completed windows when present, or the active window if no
    /// completed windows have been sealed yet. Results are deterministically ordered by
    /// descending `total_ops` then ascending `origin_region`.
    pub fn regional_demand_summary(
        &self,
        collection: &str,
        range_id: &str,
        owner_region: &str,
        rtt: &RttMatrix,
    ) -> Vec<RegionalDemandSummary> {
        let Some(history) = self
            .ranges
            .get(collection)
            .and_then(|by_range| by_range.get(range_id))
        else {
            return Vec::new();
        };
        let windows = select_summary_windows(history);
        let owner = (!owner_region.trim().is_empty()).then_some(owner_region);
        build_regional_demand_summary(windows, owner, rtt)
    }

    /// Build a deterministic point-in-time snapshot pairing all tracked range demand
    /// windows with the passive [`RttMatrix`] summary at `now_ms`.
    pub fn snapshot_with_rtt(&self, now_ms: u64, rtt: &RttMatrix) -> DemandTelemetrySnapshot {
        self.build_snapshot(now_ms, None, rtt)
    }

    /// Build a deterministic snapshot pairing every tracked range's origin demand with
    /// passive RTT estimates toward `reference_owner_region`.
    pub fn snapshot_for_owner_region(
        &self,
        now_ms: u64,
        reference_owner_region: &str,
        rtt: &RttMatrix,
    ) -> DemandTelemetrySnapshot {
        let owner = (!reference_owner_region.trim().is_empty()).then_some(reference_owner_region);
        self.build_snapshot(now_ms, owner, rtt)
    }

    /// Serialize [`DemandTelemetryCollector::snapshot_with_rtt`] directly to deterministic JSON.
    pub fn snapshot_json(&self, now_ms: u64, rtt: &RttMatrix) -> serde_json::Value {
        serde_json::to_value(self.snapshot_with_rtt(now_ms, rtt))
            .expect("invariant: finite DemandTelemetrySnapshot serializes to JSON")
    }

    fn build_snapshot(
        &self,
        now_ms: u64,
        reference_owner_region: Option<&str>,
        rtt: &RttMatrix,
    ) -> DemandTelemetrySnapshot {
        let mut ranges = Vec::with_capacity(self.tracked_range_count);
        for (collection, by_range) in &self.ranges {
            for (range_id, history) in by_range {
                ranges.push(summarize_range_history(
                    collection,
                    range_id,
                    history,
                    reference_owner_region,
                    rtt,
                ));
            }
        }
        assert_eq!(
            ranges.len(),
            self.tracked_range_count,
            "invariant: snapshot range count must match tracked_range_count"
        );
        DemandTelemetrySnapshot {
            generated_at_ms: now_ms,
            active_window_start_ms: self.active_window_start_ms,
            window_duration_ms: self.config.window_duration_ms,
            tracked_range_count: self.tracked_range_count,
            tracked_region_count: self.known_regions.len(),
            evicted_range_count: self.evicted_range_count,
            dropped_region_sample_count: self.dropped_region_sample_count,
            ranges,
            rtt_matrix: rtt.snapshot(now_ms),
        }
    }

    fn admit_region(&mut self, region: &str) -> bool {
        if self.known_regions.contains(region) {
            return true;
        }
        if self.known_regions.len() >= self.config.tracked_regions_max {
            self.dropped_region_sample_count = self.dropped_region_sample_count.saturating_add(1);
            return false;
        }
        self.known_regions.insert(region.to_owned());
        assert!(
            self.known_regions.len() <= self.config.tracked_regions_max,
            "invariant: collector region count must stay within bound"
        );
        true
    }

    fn touch_or_insert_range(
        &mut self,
        collection: &str,
        range_id: &str,
    ) -> &mut RangeTelemetryHistory {
        let already_exists = self
            .ranges
            .get(collection)
            .is_some_and(|by_range| by_range.contains_key(range_id));
        if !already_exists && self.tracked_range_count >= self.config.tracked_ranges_max {
            self.evict_least_recently_touched_range();
        }

        let seq = self.touch_seq_next;
        self.touch_seq_next = self.touch_seq_next.saturating_add(1);

        if !self.ranges.contains_key(collection) {
            self.ranges.insert(collection.to_owned(), BTreeMap::new());
        }
        let by_range = self
            .ranges
            .get_mut(collection)
            .expect("invariant: collection entry exists");
        if !by_range.contains_key(range_id) {
            by_range.insert(
                range_id.to_owned(),
                RangeTelemetryHistory {
                    active: RangeDemandSample::default(),
                    completed: Vec::new(),
                    last_touch_seq: seq,
                },
            );
            self.tracked_range_count += 1;
        }
        assert!(
            self.tracked_range_count <= self.config.tracked_ranges_max,
            "invariant: tracked_range_count must not exceed tracked_ranges_max"
        );

        let history = by_range
            .get_mut(range_id)
            .expect("invariant: range was verified or inserted above");
        history.last_touch_seq = seq;
        history
    }

    fn evict_least_recently_touched_range(&mut self) {
        let mut victim: Option<(&str, &str, u64)> = None;
        for (collection, by_range) in &self.ranges {
            for (range_id, history) in by_range {
                if victim.is_none_or(|(_, _, best_seq)| history.last_touch_seq < best_seq) {
                    victim = Some((
                        collection.as_str(),
                        range_id.as_str(),
                        history.last_touch_seq,
                    ));
                }
            }
        }
        let Some((collection, range_id)) = victim.map(|(c, r, _)| (c.to_owned(), r.to_owned()))
        else {
            return;
        };
        let mut remove_collection = false;
        if let Some(by_range) = self.ranges.get_mut(&collection) {
            let removed = by_range.remove(&range_id);
            assert!(
                removed.is_some(),
                "invariant: selected eviction victim must exist"
            );
            remove_collection = by_range.is_empty();
        }
        if remove_collection {
            self.ranges.remove(&collection);
        }
        self.tracked_range_count = self.tracked_range_count.saturating_sub(1);
        self.evicted_range_count = self.evicted_range_count.saturating_add(1);
    }
}

fn roll_range_history(
    history: &mut RangeTelemetryHistory,
    start_ms: u64,
    new_active_start_ms: u64,
    duration_ms: u64,
    windows_elapsed: u64,
    retained_max: usize,
    retained_max_u64: u64,
) {
    if windows_elapsed > retained_max_u64 {
        history.active = RangeDemandSample::default();
        history.completed.clear();
        for offset_from_end in (1..=retained_max_u64).rev() {
            let win_start =
                new_active_start_ms.saturating_sub(offset_from_end.saturating_mul(duration_ms));
            let win_end = win_start.saturating_add(duration_ms);
            history.completed.push(RangeDemandSample {
                window_start_ms: win_start,
                window_end_ms: win_end,
                ..RangeDemandSample::default()
            });
        }
    } else {
        let mut sealed = std::mem::take(&mut history.active);
        sealed.window_start_ms = start_ms;
        sealed.window_end_ms = start_ms.saturating_add(duration_ms);
        history.completed.push(sealed);

        for gap_index in 1..windows_elapsed {
            let win_start = start_ms.saturating_add(gap_index.saturating_mul(duration_ms));
            let win_end = win_start.saturating_add(duration_ms);
            history.completed.push(RangeDemandSample {
                window_start_ms: win_start,
                window_end_ms: win_end,
                ..RangeDemandSample::default()
            });
        }

        if history.completed.len() > retained_max {
            let excess = history.completed.len() - retained_max;
            history.completed.drain(0..excess);
        }
    }

    assert!(
        history.completed.len() <= retained_max,
        "invariant: retained window ring must not exceed windows_retained_max"
    );
}

fn select_summary_windows(history: &RangeTelemetryHistory) -> &[RangeDemandSample] {
    if !history.completed.is_empty() {
        history.completed.as_slice()
    } else if history.active.total_ops() > 0 {
        std::slice::from_ref(&history.active)
    } else {
        &[]
    }
}

fn summarize_range_history(
    collection: &str,
    range_id: &str,
    history: &RangeTelemetryHistory,
    reference_owner_region: Option<&str>,
    rtt: &RttMatrix,
) -> RangeDemandTelemetrySnapshot {
    let windows = select_summary_windows(history);
    let mut total_writes: u64 = 0;
    let mut total_fresh_reads: u64 = 0;
    let mut intra_region_bytes: u64 = 0;
    let mut cross_region_wan_bytes: u64 = 0;

    for sample in windows {
        total_writes = total_writes.saturating_add(sample.total_writes());
        total_fresh_reads = total_fresh_reads.saturating_add(sample.total_fresh_reads());
        intra_region_bytes = intra_region_bytes.saturating_add(sample.intra_region_bytes);
        cross_region_wan_bytes =
            cross_region_wan_bytes.saturating_add(sample.cross_region_wan_bytes);
    }

    let latest = windows.last().unwrap_or(&history.active);
    let regional_demand = build_regional_demand_summary(windows, reference_owner_region, rtt);
    let dominant_origin_region = regional_demand
        .first()
        .map(|entry| entry.origin_region.clone());

    RangeDemandTelemetrySnapshot {
        collection: collection.to_owned(),
        range_id: range_id.to_owned(),
        completed_window_count: history.completed.len(),
        total_writes,
        total_fresh_reads,
        total_ops: total_writes.saturating_add(total_fresh_reads),
        intra_region_bytes,
        cross_region_wan_bytes,
        latest_range_size_bytes: latest.range_size_bytes,
        latest_key_skew_ratio_permille: latest.key_skew_ratio_permille,
        dominant_origin_region,
        regional_demand,
    }
}

fn build_regional_demand_summary(
    windows: &[RangeDemandSample],
    reference_owner_region: Option<&str>,
    rtt: &RttMatrix,
) -> Vec<RegionalDemandSummary> {
    let mut writes_by_region: BTreeMap<&str, u64> = BTreeMap::new();
    let mut reads_by_region: BTreeMap<&str, u64> = BTreeMap::new();
    let mut origins: BTreeSet<&str> = BTreeSet::new();

    for sample in windows {
        for (origin, &count) in &sample.writes_by_origin_region {
            if count > 0 {
                origins.insert(origin.as_str());
                let entry = writes_by_region.entry(origin.as_str()).or_insert(0);
                *entry = entry.saturating_add(count);
            }
        }
        for (origin, &count) in &sample.fresh_reads_by_origin_region {
            if count > 0 {
                origins.insert(origin.as_str());
                let entry = reads_by_region.entry(origin.as_str()).or_insert(0);
                *entry = entry.saturating_add(count);
            }
        }
    }

    let total_ops: u64 = origins
        .iter()
        .map(|origin| {
            let w = writes_by_region.get(origin).copied().unwrap_or(0);
            let r = reads_by_region.get(origin).copied().unwrap_or(0);
            w.saturating_add(r)
        })
        .fold(0_u64, u64::saturating_add);
    if total_ops == 0 {
        return Vec::new();
    }

    let mut summary = Vec::with_capacity(origins.len());
    for origin in origins {
        let write_ops = writes_by_region.get(origin).copied().unwrap_or(0);
        let fresh_read_ops = reads_by_region.get(origin).copied().unwrap_or(0);
        let ops = write_ops.saturating_add(fresh_read_ops);
        if ops == 0 {
            continue;
        }
        let share_permille = u16::try_from(
            (u128::from(ops).saturating_mul(u128::from(PERMILLE_SCALE))) / u128::from(total_ops),
        )
        .unwrap_or(PERMILLE_SCALE);
        let passive_rtt_ms = reference_owner_region.and_then(|owner| rtt.rtt_ms(origin, owner));
        let passive_rtt_stats =
            reference_owner_region.and_then(|owner| rtt.region_pair_stats(origin, owner));
        summary.push(RegionalDemandSummary {
            origin_region: origin.to_owned(),
            write_ops,
            fresh_read_ops,
            total_ops: ops,
            share_permille,
            passive_rtt_ms,
            passive_rtt_stats,
        });
    }

    summary.sort_by(|left, right| {
        right
            .total_ops
            .cmp(&left.total_ops)
            .then_with(|| left.origin_region.cmp(&right.origin_region))
    });
    summary
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn demand_collector_rolls_windows_and_preserves_origin_and_wan_accounting() {
        let mut collector = DemandTelemetryCollector::new(10_000, 1_000);

        assert!(collector.record_write("orders", "r-0", "eu-west", 120));
        assert!(collector.record_write("orders", "r-0", "us-east", 30));
        assert!(collector.record_fresh_read("orders", "r-0", "eu-west", 80));
        assert!(collector.record_wan_bytes("orders", "r-0", 2_048, 8_192));
        assert!(collector.record_range_stats("orders", "r-0", 64 * 1024 * 1024, 650));

        // Before window boundary: no rollover and no completed windows yet.
        assert_eq!(collector.roll_window(10_999), 0);
        assert!(collector.recent_windows("orders", "r-0").is_empty());
        assert_eq!(
            collector
                .active_window_sample("orders", "r-0")
                .expect("invariant: active sample exists")
                .total_ops(),
            230
        );

        // At exact boundary (1_000 + 10_000 = 11_000): seals first window cleanly.
        assert_eq!(collector.roll_window(11_000), 1);
        assert_eq!(collector.active_window_start_ms(), 11_000);

        let completed = collector.recent_windows("orders", "r-0");
        assert_eq!(completed.len(), 1);
        let first = &completed[0];
        assert_eq!(first.window_start_ms, 1_000);
        assert_eq!(first.window_end_ms, 11_000);
        assert_eq!(first.total_writes(), 150);
        assert_eq!(first.total_fresh_reads(), 80);
        assert_eq!(first.total_ops(), 230);
        assert_eq!(first.writes_from_region("eu-west"), 120);
        assert_eq!(first.fresh_reads_from_region("eu-west"), 80);
        assert_eq!(first.ops_from_region("eu-west"), 200);
        assert_eq!(first.ops_from_region("us-east"), 30);
        assert_eq!(first.dominant_origin_region(), Some(("eu-west", 200)));
        assert_eq!(first.intra_region_bytes, 2_048);
        assert_eq!(first.cross_region_wan_bytes, 8_192);
        assert_eq!(first.total_bytes(), 10_240);
        assert_eq!(first.range_size_bytes, 64 * 1024 * 1024);
        assert_eq!(first.key_skew_ratio_permille, 650);

        // Backwards clock regression is a safe no-op.
        assert_eq!(collector.roll_window(5_000), 0);
        assert_eq!(collector.active_window_start_ms(), 11_000);

        // Reject malformed inputs cleanly without corrupting state.
        assert!(!collector.record_write("", "r-0", "eu-west", 10));
        assert!(!collector.record_fresh_read("orders", "", "eu-west", 10));
        assert!(!collector.record_write("orders", "r-0", "", 10));
        assert!(!collector.record_range_stats("orders", "r-0", 1_024, 1_001));
    }

    #[test]
    fn demand_collector_enforces_bounded_windows_ranges_and_regions() {
        let config = DemandTelemetryConfig {
            window_duration_ms: 1_000,
            tracked_ranges_max: 2,
            tracked_regions_max: 2,
            windows_retained_max: 3,
        };
        let mut collector = DemandTelemetryCollector::with_config(config, 0);

        // Register 2 regions; a 3rd region is rejected rather than growing unboundedly.
        assert!(collector.record_write("c", "r1", "us-east", 10));
        assert!(collector.record_write("c", "r2", "eu-west", 20));
        assert!(!collector.record_write("c", "r1", "ap-south", 99));
        assert_eq!(collector.tracked_region_count(), 2);
        assert_eq!(collector.dropped_region_sample_count(), 1);

        // Touch r1 again so r2 becomes the least-recently-touched range, then add r3.
        assert!(collector.record_fresh_read("c", "r1", "us-east", 5));
        assert!(collector.record_write("c", "r3", "eu-west", 30));
        assert_eq!(collector.tracked_range_count(), 2);
        assert_eq!(collector.evicted_range_count(), 1);
        assert!(collector.active_window_sample("c", "r2").is_none());
        assert!(collector.active_window_sample("c", "r1").is_some());
        assert!(collector.active_window_sample("c", "r3").is_some());

        // Roll 5 windows one by one; only the latest 3 are retained in chronological order.
        for window_index in 1_u64..=5 {
            assert!(collector.record_write("c", "r1", "us-east", window_index * 10));
            assert_eq!(collector.roll_window(window_index * 1_000), 1);
        }
        let retained = collector.recent_windows("c", "r1");
        assert_eq!(retained.len(), 3);
        assert_eq!(retained[0].window_start_ms, 2_000);
        assert_eq!(retained[0].total_writes(), 30);
        assert_eq!(retained[1].window_start_ms, 3_000);
        assert_eq!(retained[1].total_writes(), 40);
        assert_eq!(retained[2].window_start_ms, 4_000);
        assert_eq!(retained[2].total_writes(), 50);

        // Huge forward clock jump stays bounded and fills retained ring with empty gap windows.
        assert_eq!(collector.roll_window(10_005_500), 10_000);
        let after_gap = collector.recent_windows("c", "r1");
        assert_eq!(after_gap.len(), 3);
        assert_eq!(after_gap[0].window_start_ms, 10_002_000);
        assert_eq!(after_gap[2].window_end_ms, 10_005_000);
        assert!(after_gap.iter().all(|sample| sample.total_ops() == 0));
    }

    #[test]
    fn rtt_matrix_converges_ewma_and_respects_bounds_and_self_default() {
        let mut rtt = RttMatrix::with_max_regions(500, 1.5, 3);

        // Self-region defaults to configured intra-region RTT even before probing.
        let self_rtt = rtt
            .rtt_ms("us-east", "us-east")
            .expect("invariant: self-region default RTT exists");
        assert!((self_rtt - 1.5).abs() < 1e-9);
        assert_eq!(rtt.rtt_ms("us-east", "eu-west"), None);

        // First probe initializes exact value; subsequent probes converge via EWMA (alpha=0.5).
        assert!(rtt.record_sample("us-east", "eu-west", 100.0));
        let initial = rtt
            .directed_rtt_ms("us-east", "eu-west")
            .expect("invariant: directed sample recorded");
        assert!((initial - 100.0).abs() < 1e-9);

        // Symmetric fallback resolves reverse direction when only one direction is recorded.
        let fallback = rtt
            .rtt_ms("eu-west", "us-east")
            .expect("invariant: symmetric fallback resolves reverse direction");
        assert!((fallback - 100.0).abs() < 1e-9);

        // Explicit reverse sample allows asymmetric RTT paths.
        assert!(rtt.record_sample("eu-west", "us-east", 120.0));
        assert!(
            (rtt.rtt_ms("eu-west", "us-east")
                .expect("invariant: reverse recorded")
                - 120.0)
                .abs()
                < 1e-9
        );

        // EWMA convergence toward 60ms: 100 -> 80 -> 70 -> 65 -> 62.5.
        for _ in 0..4 {
            assert!(rtt.record_sample("us-east", "eu-west", 60.0));
        }
        let converged = rtt
            .rtt_ms("us-east", "eu-west")
            .expect("invariant: converged RTT exists");
        assert!((converged - 62.5).abs() < 1e-9);

        // Symmetric helper updates both directions atomically.
        assert!(rtt.record_symmetric_sample("us-east", "ap-south", 210.0));
        assert_eq!(rtt.tracked_region_count(), 3);
        assert!(
            (rtt.directed_rtt_ms("ap-south", "us-east")
                .expect("invariant: symmetric reverse recorded")
                - 210.0)
                .abs()
                < 1e-9
        );

        // 4th distinct region rejected by bound; NaN / negative / empty rejected cleanly.
        assert!(!rtt.record_sample("us-east", "sa-east", 150.0));
        assert!(!rtt.record_sample("us-east", "eu-west", -5.0));
        assert!(!rtt.record_sample("us-east", "eu-west", f64::NAN));
        assert!(!rtt.record_sample("us-east", "eu-west", f64::INFINITY));
        assert!(!rtt.record_sample("", "eu-west", 10.0));
        assert_eq!(rtt.tracked_region_count(), 3);
    }

    #[test]
    fn passive_rtt_matrix_ring_buffer_percentiles_and_bounds() {
        let mut rtt = RttMatrix::default();
        assert!(rtt.is_passive_only());
        assert_eq!(rtt.samples_per_pair_max(), MAX_RTT_SAMPLES_PER_PAIR);
        assert_eq!(rtt.tracked_pairs_max(), MAX_TRACKED_REGION_PAIRS);

        // Feed 100 passive observations (> MAX_RTT_SAMPLES_PER_PAIR = 64):
        // ring buffer keeps strictly the latest 64 values (37.0..=100.0).
        for step in 1_u64..=100 {
            let sample_ms = f64::from(u32::try_from(step).expect("invariant: step fits in u32"));
            assert!(rtt.observe_passive_rtt("us-east", "eu-west", sample_ms, step * 1_000));
        }

        let stats = rtt
            .region_pair_stats("us-east", "eu-west")
            .expect("invariant: pair stats exist after observations");
        assert_eq!(stats.sample_count, MAX_RTT_SAMPLES_PER_PAIR);
        assert_eq!(stats.last_observed_ms, 100_000);
        // Sorted 64 values are 37..=100:
        // p50 -> rank ceil(64 * 500 / 1000) = 32 -> index 31 -> 37 + 31 = 68.0
        // p95 -> rank ceil(64 * 950 / 1000) = 61 -> index 60 -> 37 + 60 = 97.0
        assert!((stats.p50_ms - 68.0).abs() < 1e-9);
        assert!((stats.p95_ms - 97.0).abs() < 1e-9);
        assert!(stats.ewma_ms.is_finite() && stats.ewma_ms > 90.0 && stats.ewma_ms <= 100.0);

        // Blank region names and invalid RTTs fail closed without panicking.
        assert!(!rtt.observe_passive_rtt("   ", "eu-west", 10.0, 101_000));
        assert!(!rtt.observe_passive_rtt("us-east", "\t\n", 10.0, 101_000));
        assert!(!rtt.observe_passive_rtt("us-east", "eu-west", -0.01, 101_000));
        assert!(!rtt.observe_passive_rtt("us-east", "eu-west", f64::NAN, 101_000));
        assert!(!rtt.observe_passive_rtt("us-east", "eu-west", f64::INFINITY, 101_000));
        assert!(!rtt.observe_passive_rtt("us-east", "eu-west", f64::NEG_INFINITY, 101_000));
        assert_eq!(rtt.rejected_observation_count(), 6);
        assert_eq!(
            rtt.region_pair_stats("us-east", "eu-west")
                .expect("invariant: valid stats remain intact")
                .last_observed_ms,
            100_000
        );

        // Enforce MAX_TRACKED_REGION_PAIRS bound with a tight custom matrix.
        let mut bounded = RttMatrix::with_bounds(500, 1.0, 8, 2, 4);
        assert!(bounded.observe_passive_rtt("r1", "r2", 20.0, 1_000));
        assert!(bounded.observe_passive_rtt("r2", "r3", 30.0, 2_000));
        // Existing pair updates remain allowed even at pair capacity.
        assert!(bounded.observe_passive_rtt("r1", "r2", 25.0, 3_000));
        // 3rd distinct directed pair fails closed.
        assert!(!bounded.observe_passive_rtt("r3", "r4", 40.0, 4_000));
        assert_eq!(bounded.tracked_pair_count(), 2);
        assert_eq!(bounded.rejected_observation_count(), 1);
        assert!(bounded.region_pair_stats("r3", "r4").is_none());
    }

    #[test]
    fn passive_rtt_matrix_evicts_stale_samples_and_recomputes_stats() {
        let mut rtt = RttMatrix::new(500, 1.0);

        // Early stale spike on us-east -> eu-west, plus two fresh observations.
        assert!(rtt.observe_passive_rtt("us-east", "eu-west", 500.0, 1_000));
        assert!(rtt.observe_passive_rtt("us-east", "eu-west", 40.0, 50_000));
        assert!(rtt.observe_passive_rtt("us-east", "eu-west", 44.0, 55_000));
        // Separate pair with only a stale observation.
        assert!(rtt.observe_passive_rtt("us-east", "ap-south", 210.0, 2_000));
        assert_eq!(rtt.tracked_pair_count(), 2);
        assert_eq!(rtt.tracked_region_count(), 3);

        // At now_ms = 60_000 with max_age_ms = 20_000:
        // Cutoff is 40_000; observations at 1_000 and 2_000 expire, 50_000 & 55_000 stay.
        let evicted = rtt.evict_stale(60_000, 20_000);
        assert_eq!(evicted, 2);
        assert_eq!(rtt.tracked_pair_count(), 1);
        assert_eq!(rtt.tracked_region_count(), 2);
        assert!(rtt.region_pair_stats("us-east", "ap-south").is_none());
        assert!(rtt.rtt_ms("us-east", "ap-south").is_none());

        let fresh = rtt
            .region_pair_stats("us-east", "eu-west")
            .expect("invariant: fresh pair survives eviction");
        assert_eq!(fresh.sample_count, 2);
        assert_eq!(fresh.last_observed_ms, 55_000);
        // Recomputed EWMA with alpha=0.5 over [40.0, 44.0] -> 42.0 (spike gone!).
        assert!((fresh.ewma_ms - 42.0).abs() < 1e-9);
        assert!((fresh.p50_ms - 40.0).abs() < 1e-9);
        assert!((fresh.p95_ms - 44.0).abs() < 1e-9);

        // Advance past all remaining observations -> matrix empties cleanly.
        let evicted_all = rtt.evict_stale(100_000, 20_000);
        assert_eq!(evicted_all, 2);
        assert_eq!(rtt.tracked_pair_count(), 0);
        assert_eq!(rtt.tracked_region_count(), 0);
        assert!(rtt.region_pair_stats("us-east", "eu-west").is_none());
    }

    #[test]
    fn passive_rtt_matrix_snapshot_json_is_deterministic_and_passive_only() {
        let mut rtt = RttMatrix::new(500, 1.0);
        assert!(rtt.observe_passive_rtt("us-east", "eu-west", 80.0, 10_000));
        assert!(rtt.observe_passive_rtt("us-east", "eu-west", 100.0, 20_000));
        assert!(rtt.observe_passive_rtt("ap-south", "us-east", 170.0, 15_000));

        let snap_a = rtt.snapshot_json(25_000);
        let snap_b = rtt.snapshot_json(25_000);
        assert_eq!(snap_a.to_string(), snap_b.to_string());
        assert_eq!(
            snap_a.get("mode").and_then(serde_json::Value::as_str),
            Some(RTT_OBSERVATION_MODE_PASSIVE)
        );
        assert_eq!(
            snap_a
                .get("generated_at_ms")
                .and_then(serde_json::Value::as_u64),
            Some(25_000)
        );
        assert_eq!(
            snap_a
                .get("tracked_pair_count")
                .and_then(serde_json::Value::as_u64),
            Some(2)
        );

        let pairs = snap_a
            .get("pairs")
            .and_then(serde_json::Value::as_array)
            .expect("invariant: snapshot JSON includes pairs array");
        assert_eq!(pairs.len(), 2);
        // Deterministic lexicographical ordering: ap-south -> us-east before us-east -> eu-west.
        assert_eq!(
            pairs[0]
                .get("source_region")
                .and_then(serde_json::Value::as_str),
            Some("ap-south")
        );
        assert_eq!(
            pairs[0].get("age_ms").and_then(serde_json::Value::as_u64),
            Some(10_000)
        );
        assert_eq!(
            pairs[1]
                .get("source_region")
                .and_then(serde_json::Value::as_str),
            Some("us-east")
        );
        assert_eq!(
            pairs[1].get("age_ms").and_then(serde_json::Value::as_u64),
            Some(5_000)
        );
    }

    #[test]
    fn demand_collector_pairs_regional_demand_with_passive_rtt_snapshot() {
        let mut collector = DemandTelemetryCollector::new(10_000, 0);
        let mut rtt = RttMatrix::new(500, 1.0);
        assert!(rtt.observe_passive_rtt("eu-west", "us-east", 90.0, 5_000));
        assert!(rtt.observe_passive_rtt("eu-west", "us-east", 94.0, 9_000));

        assert!(collector.record_write("orders", "r-0", "eu-west", 540));
        assert!(collector.record_fresh_read("orders", "r-0", "eu-west", 360));
        assert!(collector.record_write("orders", "r-0", "us-east", 60));
        assert!(collector.record_fresh_read("orders", "r-0", "us-east", 40));
        assert!(collector.record_wan_bytes("orders", "r-0", 1_024, 9_216));
        assert_eq!(collector.roll_window(10_000), 1);

        let regional = collector.regional_demand_summary("orders", "r-0", "us-east", &rtt);
        assert_eq!(regional.len(), 2);
        assert_eq!(regional[0].origin_region, "eu-west");
        assert_eq!(regional[0].total_ops, 900);
        assert_eq!(regional[0].share_permille, 900);
        let eu_rtt = regional[0]
            .passive_rtt_ms
            .expect("invariant: passive RTT present for eu-west -> us-east");
        assert!((eu_rtt - 92.0).abs() < 1e-9);
        assert_eq!(
            regional[0]
                .passive_rtt_stats
                .expect("invariant: passive stats present")
                .sample_count,
            2
        );

        assert_eq!(regional[1].origin_region, "us-east");
        assert_eq!(regional[1].share_permille, 100);
        assert!(
            (regional[1]
                .passive_rtt_ms
                .expect("invariant: self-region default RTT present")
                - 1.0)
                .abs()
                < 1e-9
        );

        let snap = collector.snapshot_for_owner_region(12_000, "us-east", &rtt);
        assert_eq!(snap.tracked_range_count, 1);
        assert_eq!(
            snap.ranges[0].dominant_origin_region.as_deref(),
            Some("eu-west")
        );
        assert_eq!(snap.rtt_matrix.mode, RTT_OBSERVATION_MODE_PASSIVE);
        assert_eq!(snap.rtt_matrix.tracked_pair_count, 1);

        let json = collector.snapshot_json(12_000, &rtt);
        assert_eq!(
            json.get("tracked_range_count")
                .and_then(serde_json::Value::as_u64),
            Some(1)
        );
        assert_eq!(
            json.get("rtt_matrix")
                .and_then(|v| v.get("mode"))
                .and_then(serde_json::Value::as_str),
            Some(RTT_OBSERVATION_MODE_PASSIVE)
        );
    }
}
