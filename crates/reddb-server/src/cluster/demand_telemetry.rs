//! Bounded, deterministic windowed demand and RTT telemetry collector (ADR 0089 Step 7).
//!
//! This module is pure (no network, disk, or wall-clock I/O) and lives strictly off the
//! ADR 0073 cluster gossip path. Callers inject deterministic millisecond timestamps
//! (`now_ms`) and feed per-range write origins, fresh-read origins, intra/cross-region
//! byte counters, size/skew snapshots, and inter-region RTT probes.
//!
//! Memory is strictly bounded by [`MAX_TRACKED_RANGES`], [`MAX_TRACKED_REGIONS`], and
//! [`MAX_WINDOWS_RETAINED`] so unbounded or untrusted workloads can never exhaust RAM.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

/// Hard ceiling on simultaneously tracked `(collection, range_id)` pairs.
pub const MAX_TRACKED_RANGES: usize = 4_096;

/// Hard ceiling on simultaneously tracked distinct region labels.
pub const MAX_TRACKED_REGIONS: usize = 64;

/// Hard ceiling on completed time windows retained per tracked range.
pub const MAX_WINDOWS_RETAINED: usize = 16;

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

/// Bounded symmetric/directed inter-region EWMA round-trip time tracker.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RttMatrix {
    ewma_alpha_permille: u16,
    self_region_rtt_ms: f64,
    tracked_regions_max: usize,
    known_regions: BTreeSet<String>,
    directed_ewma_ms: BTreeMap<String, BTreeMap<String, f64>>,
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
    /// (`1..=MAX_TRACKED_REGIONS`).
    pub fn with_max_regions(
        ewma_alpha_permille: u16,
        self_region_rtt_ms: f64,
        tracked_regions_max: usize,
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
        Self {
            ewma_alpha_permille,
            self_region_rtt_ms,
            tracked_regions_max,
            known_regions: BTreeSet::new(),
            directed_ewma_ms: BTreeMap::new(),
        }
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

    /// Record a directed RTT probe sample from `from_region` to `to_region`.
    ///
    /// Returns `false` if either region name is empty, `rtt_ms` is negative or non-finite,
    /// or adding unseen regions would exceed `tracked_regions_max`.
    pub fn record_sample(&mut self, from_region: &str, to_region: &str, rtt_ms: f64) -> bool {
        if !is_valid_rtt_input(from_region, to_region, rtt_ms) {
            return false;
        }
        if !self.admit_region_pair(from_region, to_region) {
            return false;
        }
        self.update_directed_ewma(from_region, to_region, rtt_ms);
        assert!(
            self.known_regions.len() <= self.tracked_regions_max,
            "invariant: RTT matrix region count must stay within bound"
        );
        true
    }

    /// Record a symmetric RTT probe sample for both `(region_a, region_b)` and
    /// `(region_b, region_a)` (updating only once when `region_a == region_b`).
    pub fn record_symmetric_sample(&mut self, region_a: &str, region_b: &str, rtt_ms: f64) -> bool {
        if !is_valid_rtt_input(region_a, region_b, rtt_ms) {
            return false;
        }
        if !self.admit_region_pair(region_a, region_b) {
            return false;
        }
        self.update_directed_ewma(region_a, region_b, rtt_ms);
        if region_a != region_b {
            self.update_directed_ewma(region_b, region_a, rtt_ms);
        }
        assert!(
            self.known_regions.len() <= self.tracked_regions_max,
            "invariant: RTT matrix region count must stay within bound"
        );
        true
    }

    /// Strict directed EWMA RTT lookup without reverse-direction fallback.
    pub fn directed_rtt_ms(&self, from_region: &str, to_region: &str) -> Option<f64> {
        self.directed_ewma_ms
            .get(from_region)
            .and_then(|targets| targets.get(to_region))
            .copied()
    }

    /// Estimated RTT from `from_region` to `to_region`.
    ///
    /// Resolution order:
    /// 1. Explicit directed sample `(from_region, to_region)`.
    /// 2. Default `self_region_rtt_ms` when `from_region == to_region`.
    /// 3. Reverse directed sample `(to_region, from_region)` for symmetric matrices.
    pub fn rtt_ms(&self, from_region: &str, to_region: &str) -> Option<f64> {
        if from_region.is_empty() || to_region.is_empty() {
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

    fn admit_region_pair(&mut self, region_a: &str, region_b: &str) -> bool {
        let mut needed: usize = 0;
        if !self.known_regions.contains(region_a) {
            needed += 1;
        }
        if region_b != region_a && !self.known_regions.contains(region_b) {
            needed += 1;
        }
        if self.known_regions.len().saturating_add(needed) > self.tracked_regions_max {
            return false;
        }
        if !self.known_regions.contains(region_a) {
            self.known_regions.insert(region_a.to_owned());
        }
        if !self.known_regions.contains(region_b) {
            self.known_regions.insert(region_b.to_owned());
        }
        true
    }

    fn update_directed_ewma(&mut self, from_region: &str, to_region: &str, rtt_ms: f64) {
        let alpha = f64::from(self.ewma_alpha_permille) / f64::from(PERMILLE_SCALE);
        let targets = self
            .directed_ewma_ms
            .entry(from_region.to_owned())
            .or_default();
        if let Some(previous) = targets.get_mut(to_region) {
            let updated = alpha * rtt_ms + (1.0 - alpha) * *previous;
            assert!(
                updated.is_finite() && updated >= 0.0,
                "invariant: updated EWMA RTT must remain finite and non-negative"
            );
            *previous = updated;
        } else {
            targets.insert(to_region.to_owned(), rtt_ms);
        }
    }
}

fn is_valid_rtt_input(from_region: &str, to_region: &str, rtt_ms: f64) -> bool {
    !from_region.is_empty() && !to_region.is_empty() && rtt_ms.is_finite() && rtt_ms >= 0.0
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
}
