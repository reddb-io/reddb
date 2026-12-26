//! Opt-in TimeSeries Adaptive Moving-Window Regions (`B-78a`) and separate
//! opt-in dense HyperLogLog window acceleration (`B-78b`).
//!
//! Off by default (`AdaptiveRegionMode::Off`). Operators can opt in at runtime
//! via `SET CONFIG runtime.timeseries.adaptive_regions.mode = 'shadow' | 'opt_in'`
//! (aliases `'reference'` for `'off'` and `'candidate'` for `'opt_in'`).
//!
//! Design invariants:
//! - Zero write-path hooks: incremental suffix-append and destructive revision
//!   invalidation reuse `SegmentManager::checkpoint_revisions()` and
//!   `checkpoint_mutations_since()`.
//! - Zero mutexes held across source scans.
//! - Exact parity on `CREATE TIMESERIES`, `CREATE HYPERTABLE`, and mutable
//!   `CREATE TABLE` sources: falls back strictly to raw scan on uncertain
//!   revisions, active transactions, SSI, branches, TTL, policies/masking,
//!   non-integer/NULL numeric inputs, or sparse HLL below `hll_min_rows`.
//! - Dense HLL never replaces exact `COUNT(DISTINCT)` and never subtracts
//!   sketches.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Weak};

use parking_lot::{Mutex, RwLock};
use reddb_engine::storage::manager::SegmentManager;
use reddb_engine::transaction::read::entity_visibility_check;
use reddb_types::Value;

use crate::api::{RedDBError, RedDBResult};
use crate::storage::primitives::HyperLogLog;
use crate::storage::unified::entity::{EntityData, EntityId, RowData, UnifiedEntity};
use crate::storage::unified::store::UnifiedStore;
use crate::RedDB;

/// One-minute ring segment granularity in nanoseconds.
pub const ADAPTIVE_SEGMENT_NS: u64 = 60_000_000_000;
/// Number of 1-minute slots retained in each series circular ring (1 hour).
pub const ADAPTIVE_RING_SLOTS: usize = 60;
/// Default bounded slot count across series.
pub const DEFAULT_ADAPTIVE_SLOTS: usize = 2;
/// Default bounded resident memory budget across adaptive region state (4 MiB).
pub const DEFAULT_ADAPTIVE_BYTES_CAP: usize = 4 * 1024 * 1024;
/// Minimum full-minute rows required before admitting a dense HLL region.
pub const DEFAULT_DENSE_HLL_MIN_ROWS: u64 = 8_192;
/// Fixed storage HLL precision for opt-in dense HLL moving windows (`p14`).
pub const DEFAULT_DENSE_HLL_PRECISION: u8 = 14;
/// 3-of-8 tick admission threshold with recency-2 guard.
pub const OBSERVATION_THRESHOLD: u32 = 3;
pub const LOOKBACK_STEPS: u64 = 8;
pub const PREVIOUS_RECENCY: u64 = 2;
/// Hard bound on tracked candidate observer entries to prevent churn leaks.
const MAX_OBSERVER_ENTRIES: usize = 256;
/// Maximum EntityId span to probe directly before falling back to a single
/// collection pass for a missing/dirty minute.
const MAX_DIRECT_EID_SPAN: u64 = 32_768;
/// Maximum exact integer magnitude representable without f64 precision loss.
const MAX_EXACT_F64_INT: i128 = 1i128 << 53;
/// Per-scan entity byte limit matching continuous aggregate scans.
const SCAN_READ_LIMIT_BYTES: usize = 16 * 1024 * 1024;

pub const CONFIG_MODE_KEY: &str = "runtime.timeseries.adaptive_regions.mode";
pub const CONFIG_SLOTS_KEY: &str = "runtime.timeseries.adaptive_regions.slots";
pub const CONFIG_BYTES_CAP_KEY: &str = "runtime.timeseries.adaptive_regions.bytes_cap";
pub const CONFIG_HLL_ENABLED_KEY: &str = "runtime.timeseries.adaptive_regions.hll_enabled";
pub const CONFIG_HLL_MIN_ROWS_KEY: &str = "runtime.timeseries.adaptive_regions.hll_min_rows";

/// Execution mode for adaptive moving-window regions.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum AdaptiveRegionMode {
    /// Disabled (default / `reference` arm): completely bypassed.
    #[default]
    Off,
    /// Observe + compare candidate against raw answer, always serving raw.
    Shadow,
    /// Opt-in serving (`candidate` arm): serve admitted windows with strict
    /// fail-closed fallback to raw scan on any uncertainty.
    OptIn,
}

impl AdaptiveRegionMode {
    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "off" | "reference" | "disabled" | "false" | "0" => Some(Self::Off),
            "shadow" => Some(Self::Shadow),
            "opt_in" | "opt-in" | "candidate" | "on" | "enabled" | "true" | "1" => {
                Some(Self::OptIn)
            }
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Off => "off",
            Self::Shadow => "shadow",
            Self::OptIn => "opt_in",
        }
    }

    pub fn arm_str(self) -> &'static str {
        match self {
            Self::Off => "reference",
            Self::Shadow => "shadow",
            Self::OptIn => "candidate",
        }
    }

    pub fn metric_value(self) -> u8 {
        match self {
            Self::Off => 0,
            Self::Shadow => 1,
            Self::OptIn => 2,
        }
    }
}

/// Runtime configuration resolved from `red.config`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AdaptiveRegionConfig {
    pub mode: AdaptiveRegionMode,
    pub slots: usize,
    pub bytes_cap: usize,
    pub hll_enabled: bool,
    pub hll_min_rows: u64,
}

impl Default for AdaptiveRegionConfig {
    fn default() -> Self {
        Self {
            mode: AdaptiveRegionMode::Off,
            slots: DEFAULT_ADAPTIVE_SLOTS,
            bytes_cap: DEFAULT_ADAPTIVE_BYTES_CAP,
            hll_enabled: false,
            hll_min_rows: DEFAULT_DENSE_HLL_MIN_ROWS,
        }
    }
}

/// Kind of window aggregation requested.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum AdaptiveWindowKind {
    Numeric,
    DenseHll { precision: u8 },
}

/// Canonical series predicate literal used in region identity.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum SeriesFilterValue {
    Integer(i64),
    Text(String),
}

impl SeriesFilterValue {
    pub fn from_value(v: &Value) -> Option<Self> {
        match v {
            Value::Integer(n) | Value::BigInt(n) => Some(Self::Integer(*n)),
            Value::UnsignedInteger(n) => i64::try_from(*n).ok().map(Self::Integer),
            Value::Text(s) => Some(Self::Text(s.to_string())),
            _ => None,
        }
    }

    #[inline]
    pub fn matches(&self, v: &Value) -> bool {
        match (self, v) {
            (Self::Integer(expected), Value::Integer(actual) | Value::BigInt(actual)) => {
                *expected == *actual
            }
            (Self::Integer(expected), Value::UnsignedInteger(actual)) => {
                i64::try_from(*actual).ok() == Some(*expected)
            }
            (Self::Text(expected), Value::Text(actual)) => expected.as_str() == actual.as_ref(),
            _ => false,
        }
    }
}

/// Source column `Value` variant preserved for exact `MIN`/`MAX` parity.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum NumericValueKind {
    #[default]
    Integer,
    BigInt,
    Float,
}

impl NumericValueKind {
    pub fn to_value(self, v: i64) -> Value {
        match self {
            Self::Integer => Value::Integer(v),
            Self::BigInt => Value::BigInt(v),
            Self::Float => Value::Float(v as f64),
        }
    }

    fn merge(self, other: Self) -> Self {
        match (self, other) {
            (Self::Float, _) | (_, Self::Float) => Self::Float,
            (Self::BigInt, _) | (_, Self::BigInt) => Self::BigInt,
            _ => Self::Integer,
        }
    }
}

/// Exact numeric summary over a moving window of integer values.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct NumericWindowValue {
    pub n: u64,
    pub total: i128,
    pub minimum: Option<i64>,
    pub maximum: Option<i64>,
    pub value_kind: NumericValueKind,
}

impl NumericWindowValue {
    pub fn empty() -> Self {
        Self {
            n: 0,
            total: 0,
            minimum: None,
            maximum: None,
            value_kind: NumericValueKind::Integer,
        }
    }

    pub fn average(&self) -> Option<f64> {
        (self.n > 0).then(|| self.total as f64 / self.n as f64)
    }

    #[inline]
    fn push(&mut self, value: i64, kind: NumericValueKind) -> bool {
        let next_total = match self.total.checked_add(i128::from(value)) {
            Some(v) if v.abs() <= MAX_EXACT_F64_INT => v,
            _ => return false,
        };
        if self.n == 0 {
            self.value_kind = kind;
        } else {
            self.value_kind = self.value_kind.merge(kind);
        }
        self.n += 1;
        self.total = next_total;
        self.minimum = Some(self.minimum.map_or(value, |cur| cur.min(value)));
        self.maximum = Some(self.maximum.map_or(value, |cur| cur.max(value)));
        true
    }

    #[inline]
    fn merge(&mut self, other: &NumericWindowValue) -> bool {
        if other.n == 0 {
            return true;
        }
        let next_total = match self.total.checked_add(other.total) {
            Some(v) if v.abs() <= MAX_EXACT_F64_INT => v,
            _ => return false,
        };
        if self.n == 0 {
            self.value_kind = other.value_kind;
        } else {
            self.value_kind = self.value_kind.merge(other.value_kind);
        }
        self.n += other.n;
        self.total = next_total;
        if let Some(min) = other.minimum {
            self.minimum = Some(self.minimum.map_or(min, |cur| cur.min(min)));
        }
        if let Some(max) = other.maximum {
            self.maximum = Some(self.maximum.map_or(max, |cur| cur.max(max)));
        }
        true
    }

    pub fn to_json_value(&self) -> crate::serde_json::Value {
        crate::serde_json::json!({
            "n": self.n,
            "total": self.total as i64,
            "minimum": self.minimum,
            "maximum": self.maximum,
            "average": self.average(),
        })
    }
}

/// Opt-in storage HyperLogLog summary over a moving window.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HllWindowValue {
    pub precision: u8,
    pub estimate: u64,
    pub digest: String,
}

impl HllWindowValue {
    pub fn from_hll(hll: &HyperLogLog) -> Self {
        Self {
            precision: hll.precision(),
            estimate: hll.count(),
            digest: hll.register_digest_hex(),
        }
    }

    pub fn to_json_value(&self) -> crate::serde_json::Value {
        crate::serde_json::json!({
            "precision": self.precision,
            "estimate": self.estimate,
            "digest": self.digest,
        })
    }
}

/// Evaluated moving-window value.
#[derive(Debug, Clone, PartialEq)]
pub enum AdaptiveWindowValue {
    Numeric(NumericWindowValue),
    Hll(HllWindowValue),
}

impl AdaptiveWindowValue {
    pub fn to_json_value(&self) -> crate::serde_json::Value {
        match self {
            Self::Numeric(v) => v.to_json_value(),
            Self::Hll(v) => v.to_json_value(),
        }
    }
}

/// Full outcome + telemetry returned by a moving-window evaluation.
#[derive(Debug, Clone)]
pub struct AdaptiveWindowOutcome {
    pub value: AdaptiveWindowValue,
    pub window: [u64; 2],
    pub served: &'static str,
    pub shadow: Option<AdaptiveWindowValue>,
    pub fallback: bool,
    pub source_revision_confirmed: bool,
    pub slots: usize,
    pub bytes: usize,
}

impl AdaptiveWindowOutcome {
    pub fn to_json_value(&self) -> crate::serde_json::Value {
        crate::serde_json::json!({
            "value": self.value.to_json_value(),
            "window": self.window.as_slice(),
            "served": self.served,
            "shadow": self.shadow.as_ref().map(AdaptiveWindowValue::to_json_value),
            "fallback": self.fallback,
            "source_revision_confirmed": self.source_revision_confirmed,
            "slots": self.slots,
            "bytes": self.bytes,
        })
    }
}

/// Request specification for a moving-window query.
#[derive(Debug, Clone)]
pub struct AdaptiveWindowQuery {
    pub table: String,
    pub tenant: Option<String>,
    pub ts_column: String,
    pub series_column: Option<String>,
    pub series_value: Option<SeriesFilterValue>,
    pub value_column: String,
    pub start_ns: u64,
    pub end_ns: u64,
    pub kind: AdaptiveWindowKind,
}

/// Logical identity of a cached adaptive moving-window region.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct RegionKey {
    table: String,
    manager_ptr: usize,
    tenant: Option<String>,
    ts_column: String,
    series_column: Option<String>,
    series_value: Option<SeriesFilterValue>,
    value_column: String,
    kind: AdaptiveWindowKind,
}

#[derive(Debug, Clone, Default)]
struct ObserverState {
    recent_ticks: Vec<u64>,
    last_tick: u64,
}

impl ObserverState {
    fn observe_and_check(&mut self, tick: u64) -> bool {
        let cutoff = tick.saturating_sub(LOOKBACK_STEPS.saturating_sub(1));
        self.recent_ticks.retain(|&t| t >= cutoff);
        let recent = self
            .recent_ticks
            .iter()
            .any(|&t| tick.saturating_sub(t) <= PREVIOUS_RECENCY);
        self.recent_ticks.push(tick);
        self.last_tick = tick;
        (self.recent_ticks.len() as u32) >= OBSERVATION_THRESHOLD && recent
    }
}

#[derive(Debug, Clone)]
enum RingPayload {
    Numeric(NumericWindowValue),
    Hll { rows: u64, hll: HyperLogLog },
}

impl RingPayload {
    fn empty(kind: AdaptiveWindowKind) -> Self {
        match kind {
            AdaptiveWindowKind::Numeric => Self::Numeric(NumericWindowValue::empty()),
            AdaptiveWindowKind::DenseHll { precision } => Self::Hll {
                rows: 0,
                hll: HyperLogLog::with_precision(precision).unwrap_or_default(),
            },
        }
    }

    fn clear(&mut self) {
        match self {
            Self::Numeric(v) => *v = NumericWindowValue::empty(),
            Self::Hll { rows, hll } => {
                *rows = 0;
                hll.clear();
            }
        }
    }

    fn heap_bytes(&self) -> usize {
        match self {
            Self::Numeric(_) => 0,
            Self::Hll { hll, .. } => hll.as_bytes().len(),
        }
    }
}

#[derive(Debug, Clone)]
struct RingSlot {
    minute_idx: u64,
    valid: bool,
    revision: u64,
    min_eid: u64,
    max_eid: u64,
    extra_eids: Vec<u64>,
    payload: RingPayload,
}

impl RingSlot {
    fn empty(kind: AdaptiveWindowKind) -> Self {
        Self {
            minute_idx: u64::MAX,
            valid: false,
            revision: 0,
            min_eid: u64::MAX,
            max_eid: 0,
            extra_eids: Vec::new(),
            payload: RingPayload::empty(kind),
        }
    }

    fn reset_for_minute(&mut self, minute_idx: u64) {
        self.minute_idx = minute_idx;
        self.valid = true;
        self.revision = self.revision.wrapping_add(1);
        self.min_eid = u64::MAX;
        self.max_eid = 0;
        self.extra_eids.clear();
        self.payload.clear();
    }

    fn invalidate(&mut self) {
        self.valid = false;
        self.revision = self.revision.wrapping_add(1);
    }

    fn record_eid_build(&mut self, eid: u64) {
        if eid < self.min_eid {
            self.min_eid = eid;
        }
        if eid > self.max_eid {
            self.max_eid = eid;
        }
    }

    fn record_eid_extra(&mut self, eid: u64) {
        if self.min_eid == u64::MAX {
            self.min_eid = eid;
            self.max_eid = eid;
        } else if eid < self.min_eid || eid > self.max_eid {
            self.extra_eids.push(eid);
        }
    }

    fn contains_eid(&self, eid: u64) -> bool {
        (self.min_eid != u64::MAX && eid >= self.min_eid && eid <= self.max_eid)
            || self.extra_eids.contains(&eid)
    }

    fn estimated_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
            + self.payload.heap_bytes()
            + self.extra_eids.len() * std::mem::size_of::<u64>()
    }
}

#[derive(Debug, Clone, Copy)]
struct EdgePoint {
    ts_ns: u64,
    value: i64,
    value_kind: NumericValueKind,
}

#[derive(Debug, Clone)]
struct EdgeMinute {
    points: Vec<EdgePoint>,
    min_eid: u64,
    max_eid: u64,
    extra_eids: Vec<u64>,
}

impl EdgeMinute {
    fn new() -> Self {
        Self {
            points: Vec::new(),
            min_eid: u64::MAX,
            max_eid: 0,
            extra_eids: Vec::new(),
        }
    }

    fn push_build(&mut self, eid: u64, pt: EdgePoint) {
        if eid < self.min_eid {
            self.min_eid = eid;
        }
        if eid > self.max_eid {
            self.max_eid = eid;
        }
        self.points.push(pt);
    }

    fn push_append(&mut self, eid: u64, pt: EdgePoint) {
        if self.min_eid == u64::MAX {
            self.min_eid = eid;
            self.max_eid = eid;
        } else if eid < self.min_eid || eid > self.max_eid {
            self.extra_eids.push(eid);
        }
        self.points.push(pt);
    }

    fn estimated_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
            + self.points.len() * std::mem::size_of::<EdgePoint>()
            + self.extra_eids.len() * std::mem::size_of::<u64>()
    }
}

#[derive(Debug, Clone)]
struct CachedRegion {
    manager_weak: Weak<SegmentManager>,
    kind: AdaptiveWindowKind,
    backing_revision: u64,
    checkpoint_revisions: Vec<(u64, u64)>,
    source_count: usize,
    next_eid_watermark: u64,
    max_entity_id: u64,
    /// Highest minute index observed across all committed visible rows
    /// matching this region's series filter. Any minute strictly greater than
    /// `max_seen_minute` is proven empty in the source up to the region's
    /// revision watermark, enabling O(Δ) forward minute creation without
    /// rescanning the collection.
    max_seen_minute: Option<u64>,
    last_used_tick: u64,
    ring: Vec<RingSlot>,
    /// Exact points cached ONLY for active boundary minutes (current left edge,
    /// current right edge, and at most one upcoming tail minute receiving
    /// concurrent appends).
    edge_minutes: BTreeMap<u64, EdgeMinute>,
}

impl CachedRegion {
    fn new(
        manager: &Arc<SegmentManager>,
        kind: AdaptiveWindowKind,
        backing_revision: u64,
        checkpoint_revisions: Vec<(u64, u64)>,
        source_count: usize,
        next_eid_watermark: u64,
        last_used_tick: u64,
    ) -> Self {
        let mut ring = Vec::with_capacity(ADAPTIVE_RING_SLOTS);
        for _ in 0..ADAPTIVE_RING_SLOTS {
            ring.push(RingSlot::empty(kind));
        }
        Self {
            manager_weak: Arc::downgrade(manager),
            kind,
            backing_revision,
            checkpoint_revisions,
            source_count,
            next_eid_watermark,
            max_entity_id: 0,
            max_seen_minute: None,
            last_used_tick,
            ring,
            edge_minutes: BTreeMap::new(),
        }
    }

    fn record_seen_minute(&mut self, minute_idx: u64) {
        self.max_seen_minute = Some(
            self.max_seen_minute
                .map_or(minute_idx, |cur| cur.max(minute_idx)),
        );
    }

    fn estimated_bytes(&self) -> usize {
        let ring_bytes: usize = self.ring.iter().map(RingSlot::estimated_bytes).sum();
        let edge_bytes: usize = self
            .edge_minutes
            .values()
            .map(EdgeMinute::estimated_bytes)
            .sum();
        std::mem::size_of::<Self>()
            + self.checkpoint_revisions.len() * std::mem::size_of::<(u64, u64)>()
            + ring_bytes
            + edge_bytes
    }

    fn slot_mut(&mut self, minute_idx: u64) -> &mut RingSlot {
        &mut self.ring[(minute_idx as usize) % ADAPTIVE_RING_SLOTS]
    }

    fn slot(&self, minute_idx: u64) -> &RingSlot {
        &self.ring[(minute_idx as usize) % ADAPTIVE_RING_SLOTS]
    }

    fn retain_active_edges(
        &mut self,
        left_edge: Option<u64>,
        right_edge: Option<u64>,
        upcoming_tail: u64,
    ) {
        self.edge_minutes.retain(|&m, edge| {
            Some(m) == left_edge
                || Some(m) == right_edge
                || (m == upcoming_tail && !edge.points.is_empty())
        });
    }
}

#[derive(Debug, Default)]
struct EngineCounters {
    observations: AtomicU64,
    admissions: AtomicU64,
    evictions: AtomicU64,
    hits: AtomicU64,
    fallbacks: AtomicU64,
    shadow_checks: AtomicU64,
    shadow_divergences: AtomicU64,
    suffix_updates: AtomicU64,
    destructive_rebuilds: AtomicU64,
    hll_hits: AtomicU64,
    hll_sparse_skips: AtomicU64,
}

impl EngineCounters {
    fn reset(&self) {
        self.observations.store(0, Ordering::Relaxed);
        self.admissions.store(0, Ordering::Relaxed);
        self.evictions.store(0, Ordering::Relaxed);
        self.hits.store(0, Ordering::Relaxed);
        self.fallbacks.store(0, Ordering::Relaxed);
        self.shadow_checks.store(0, Ordering::Relaxed);
        self.shadow_divergences.store(0, Ordering::Relaxed);
        self.suffix_updates.store(0, Ordering::Relaxed);
        self.destructive_rebuilds.store(0, Ordering::Relaxed);
        self.hll_hits.store(0, Ordering::Relaxed);
        self.hll_sparse_skips.store(0, Ordering::Relaxed);
    }
}

/// Process-wide Prometheus metrics backing counters.
static GLOBAL_COUNTERS: LazyLock<EngineCounters> = LazyLock::new(EngineCounters::default);

/// Snapshot of runtime adaptive-region state and counters.
#[derive(Debug, Clone)]
pub struct AdaptiveRegionStatsSnapshot {
    pub config: AdaptiveRegionConfig,
    pub active_slots: usize,
    pub bytes_used: usize,
    pub observations: u64,
    pub admissions: u64,
    pub evictions: u64,
    pub hits: u64,
    pub fallbacks: u64,
    pub shadow_checks: u64,
    pub shadow_divergences: u64,
    pub suffix_updates: u64,
    pub destructive_rebuilds: u64,
    pub hll_hits: u64,
    pub hll_sparse_skips: u64,
    pub last_query: Option<AdaptiveWindowOutcome>,
}

impl AdaptiveRegionStatsSnapshot {
    pub fn to_json_value(&self) -> crate::serde_json::Value {
        crate::serde_json::json!({
            "mode": self.config.mode.as_str(),
            "arm": self.config.mode.arm_str(),
            "slots": self.config.slots,
            "bytes_cap": self.config.bytes_cap,
            "segment_ns": ADAPTIVE_SEGMENT_NS,
            "hll_enabled": self.config.hll_enabled,
            "hll_min_rows": self.config.hll_min_rows,
            "active_slots": self.active_slots,
            "bytes_used": self.bytes_used,
            "observations": self.observations,
            "admissions": self.admissions,
            "evictions": self.evictions,
            "hits": self.hits,
            "fallbacks": self.fallbacks,
            "shadow_checks": self.shadow_checks,
            "shadow_divergences": self.shadow_divergences,
            "suffix_updates": self.suffix_updates,
            "destructive_rebuilds": self.destructive_rebuilds,
            "hll_hits": self.hll_hits,
            "hll_sparse_skips": self.hll_sparse_skips,
            "last_query": self.last_query.as_ref().map(AdaptiveWindowOutcome::to_json_value),
        })
    }
}

#[derive(Debug, Clone)]
struct CachedConfigEntry {
    red_config_ptr: usize,
    backing_revision: u64,
    checkpoint_revisions: Vec<(u64, u64)>,
    config: AdaptiveRegionConfig,
}

#[derive(Default)]
struct EngineState {
    tick: u64,
    last_window: Option<(u64, u64)>,
    observers: HashMap<RegionKey, ObserverState>,
    slots: HashMap<RegionKey, CachedRegion>,
    bytes_used: usize,
    last_query: Option<AdaptiveWindowOutcome>,
}

impl EngineState {
    fn recompute_bytes(&mut self) {
        self.bytes_used = self.slots.values().map(CachedRegion::estimated_bytes).sum();
    }

    fn evict_for_budget(&mut self, max_slots: usize, bytes_cap: usize, counters: &EngineCounters) {
        while self.slots.len() > max_slots
            || (self.bytes_used > bytes_cap && !self.slots.is_empty())
        {
            let Some(victim_key) = self
                .slots
                .iter()
                .min_by_key(|(_, region)| region.last_used_tick)
                .map(|(k, _)| k.clone())
            else {
                break;
            };
            self.slots.remove(&victim_key);
            self.recompute_bytes();
            counters.evictions.fetch_add(1, Ordering::Relaxed);
            GLOBAL_COUNTERS.evictions.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn enforce_observer_cap(&mut self) {
        if self.observers.len() <= MAX_OBSERVER_ENTRIES {
            return;
        }
        if let Some(victim) = self
            .observers
            .iter()
            .min_by_key(|(_, obs)| obs.last_tick)
            .map(|(k, _)| k.clone())
        {
            self.observers.remove(&victim);
        }
    }
}

struct AdaptiveRegionEngine {
    config_cache: Mutex<Option<CachedConfigEntry>>,
    state: Mutex<EngineState>,
    counters: EngineCounters,
}

impl AdaptiveRegionEngine {
    fn new() -> Self {
        Self {
            config_cache: Mutex::new(None),
            state: Mutex::new(EngineState::default()),
            counters: EngineCounters::default(),
        }
    }
}

struct StoreEngineEntry {
    store_weak: Weak<UnifiedStore>,
    engine: Arc<AdaptiveRegionEngine>,
}

static STORE_ENGINES: LazyLock<RwLock<HashMap<usize, StoreEngineEntry>>> =
    LazyLock::new(|| RwLock::new(HashMap::new()));

fn engine_for_store(store: &Arc<UnifiedStore>) -> Arc<AdaptiveRegionEngine> {
    let key = Arc::as_ptr(store) as usize;
    {
        let read = STORE_ENGINES.read();
        if let Some(entry) = read.get(&key) {
            if entry.store_weak.upgrade().is_some() {
                return Arc::clone(&entry.engine);
            }
        }
    }
    let mut write = STORE_ENGINES.write();
    write.retain(|_, entry| entry.store_weak.upgrade().is_some());
    let entry = write.entry(key).or_insert_with(|| StoreEngineEntry {
        store_weak: Arc::downgrade(store),
        engine: Arc::new(AdaptiveRegionEngine::new()),
    });
    Arc::clone(&entry.engine)
}

/// Resolve the active `AdaptiveRegionConfig` for `db` with fast `red.config`
/// revision caching so `Off` mode incurs negligible per-query overhead.
pub fn current_config(db: &RedDB) -> AdaptiveRegionConfig {
    let store = db.store();
    let engine = engine_for_store(&store);
    resolve_config(&store, &engine)
}

fn resolve_config(
    store: &Arc<UnifiedStore>,
    engine: &AdaptiveRegionEngine,
) -> AdaptiveRegionConfig {
    let red_cfg_mgr = store.get_collection("red.config");
    let rev_sig = red_cfg_mgr.as_ref().map(|m| {
        (
            Arc::as_ptr(m) as usize,
            m.backing_revision(),
            m.checkpoint_revisions(),
        )
    });
    if let Some((ptr, backing_rev, ref ckpt_revs)) = rev_sig {
        let guard = engine.config_cache.lock();
        if let Some(cached) = guard.as_ref() {
            if cached.red_config_ptr == ptr
                && cached.backing_revision == backing_rev
                && cached.checkpoint_revisions == *ckpt_revs
            {
                return cached.config;
            }
        }
    }

    let mut cfg = AdaptiveRegionConfig::default();
    if let Some(val) = store.get_config(CONFIG_MODE_KEY) {
        match val {
            Value::Text(s) => {
                if let Some(mode) = AdaptiveRegionMode::parse(&s) {
                    cfg.mode = mode;
                }
            }
            Value::Boolean(b) => {
                cfg.mode = if b {
                    AdaptiveRegionMode::OptIn
                } else {
                    AdaptiveRegionMode::Off
                };
            }
            _ => {}
        }
    }
    if let Some(val) = store.get_config(CONFIG_SLOTS_KEY) {
        if let Some(n) = value_to_u64(&val) {
            cfg.slots = n as usize;
        }
    }
    if let Some(val) = store.get_config(CONFIG_BYTES_CAP_KEY) {
        if let Some(n) = value_to_u64(&val) {
            cfg.bytes_cap = n as usize;
        }
    }
    if let Some(val) = store.get_config(CONFIG_HLL_ENABLED_KEY) {
        match val {
            Value::Boolean(b) => cfg.hll_enabled = b,
            Value::Text(s) => {
                cfg.hll_enabled =
                    matches!(s.trim().to_ascii_lowercase().as_str(), "true" | "1" | "on");
            }
            Value::Integer(n) | Value::BigInt(n) => cfg.hll_enabled = n != 0,
            Value::UnsignedInteger(n) => cfg.hll_enabled = n != 0,
            _ => {}
        }
    }
    if let Some(val) = store.get_config(CONFIG_HLL_MIN_ROWS_KEY) {
        if let Some(n) = value_to_u64(&val) {
            cfg.hll_min_rows = n;
        }
    }

    if let Some((ptr, backing_rev, ckpt_revs)) = rev_sig {
        *engine.config_cache.lock() = Some(CachedConfigEntry {
            red_config_ptr: ptr,
            backing_revision: backing_rev,
            checkpoint_revisions: ckpt_revs,
            config: cfg,
        });
    }
    cfg
}

fn value_to_u64(v: &Value) -> Option<u64> {
    match v {
        Value::Integer(i) | Value::BigInt(i) => u64::try_from(*i).ok(),
        Value::UnsignedInteger(u) => Some(*u),
        Value::Float(f) if f.is_finite() && *f >= 0.0 => Some(*f as u64),
        Value::Text(s) => s.trim().parse::<u64>().ok(),
        _ => None,
    }
}

/// Reset all cached slots, observers, and per-runtime counters for `db`.
pub fn reset_for_db(db: &RedDB) {
    let store = db.store();
    let engine = engine_for_store(&store);
    *engine.config_cache.lock() = None;
    let mut state = engine.state.lock();
    *state = EngineState::default();
    engine.counters.reset();
}

/// Snapshot live runtime stats & config for `TS_ADAPTIVE_STATS()` and `/metrics`.
pub fn stats_snapshot_for_db(db: &RedDB) -> AdaptiveRegionStatsSnapshot {
    let store = db.store();
    let engine = engine_for_store(&store);
    let config = resolve_config(&store, &engine);
    let state = engine.state.lock();
    AdaptiveRegionStatsSnapshot {
        config,
        active_slots: state.slots.len(),
        bytes_used: state.bytes_used,
        observations: engine.counters.observations.load(Ordering::Relaxed),
        admissions: engine.counters.admissions.load(Ordering::Relaxed),
        evictions: engine.counters.evictions.load(Ordering::Relaxed),
        hits: engine.counters.hits.load(Ordering::Relaxed),
        fallbacks: engine.counters.fallbacks.load(Ordering::Relaxed),
        shadow_checks: engine.counters.shadow_checks.load(Ordering::Relaxed),
        shadow_divergences: engine.counters.shadow_divergences.load(Ordering::Relaxed),
        suffix_updates: engine.counters.suffix_updates.load(Ordering::Relaxed),
        destructive_rebuilds: engine.counters.destructive_rebuilds.load(Ordering::Relaxed),
        hll_hits: engine.counters.hll_hits.load(Ordering::Relaxed),
        hll_sparse_skips: engine.counters.hll_sparse_skips.load(Ordering::Relaxed),
        last_query: state.last_query.clone(),
    }
}

/// Process-wide counters snapshot for Prometheus `/metrics` export.
pub fn global_metrics_snapshot(db: &RedDB) -> AdaptiveRegionStatsSnapshot {
    let local = stats_snapshot_for_db(db);
    AdaptiveRegionStatsSnapshot {
        config: local.config,
        active_slots: local.active_slots,
        bytes_used: local.bytes_used,
        observations: GLOBAL_COUNTERS.observations.load(Ordering::Relaxed),
        admissions: GLOBAL_COUNTERS.admissions.load(Ordering::Relaxed),
        evictions: GLOBAL_COUNTERS.evictions.load(Ordering::Relaxed),
        hits: GLOBAL_COUNTERS.hits.load(Ordering::Relaxed),
        fallbacks: GLOBAL_COUNTERS.fallbacks.load(Ordering::Relaxed),
        shadow_checks: GLOBAL_COUNTERS.shadow_checks.load(Ordering::Relaxed),
        shadow_divergences: GLOBAL_COUNTERS.shadow_divergences.load(Ordering::Relaxed),
        suffix_updates: GLOBAL_COUNTERS.suffix_updates.load(Ordering::Relaxed),
        destructive_rebuilds: GLOBAL_COUNTERS.destructive_rebuilds.load(Ordering::Relaxed),
        hll_hits: GLOBAL_COUNTERS.hll_hits.load(Ordering::Relaxed),
        hll_sparse_skips: GLOBAL_COUNTERS.hll_sparse_skips.load(Ordering::Relaxed),
        last_query: None,
    }
}

fn inc(local: &AtomicU64, global: &AtomicU64) {
    local.fetch_add(1, Ordering::Relaxed);
    global.fetch_add(1, Ordering::Relaxed);
}

#[derive(Clone, Copy)]
struct ColumnIndices {
    ts: Option<usize>,
    series: Option<usize>,
    val: Option<usize>,
}

fn resolve_columns(
    schema: Option<&[String]>,
    ts_col: &str,
    series_col: Option<&str>,
    val_col: &str,
) -> ColumnIndices {
    let find = |name: &str| schema.and_then(|cols| cols.iter().position(|c| c == name));
    ColumnIndices {
        ts: find(ts_col),
        series: series_col.and_then(find),
        val: find(val_col),
    }
}

#[inline]
fn read_row_field<'a>(row: &'a RowData, idx: Option<usize>, name: &str) -> Option<&'a Value> {
    row.get_field_at(idx, name)
}

#[inline]
fn extract_ts_ns(val: &Value) -> Option<u64> {
    match val {
        Value::Integer(n) | Value::BigInt(n) => u64::try_from(*n).ok(),
        Value::UnsignedInteger(n) => Some(*n),
        _ => None,
    }
}

#[inline]
fn extract_exact_i64(val: &Value) -> Option<(i64, NumericValueKind)> {
    match val {
        Value::Integer(n) => {
            (i128::from(*n).abs() <= MAX_EXACT_F64_INT).then_some((*n, NumericValueKind::Integer))
        }
        Value::BigInt(n) => {
            (i128::from(*n).abs() <= MAX_EXACT_F64_INT).then_some((*n, NumericValueKind::BigInt))
        }
        Value::UnsignedInteger(n) => i64::try_from(*n)
            .ok()
            .filter(|v| i128::from(*v).abs() <= MAX_EXACT_F64_INT)
            .map(|v| (v, NumericValueKind::Integer)),
        _ => None,
    }
}

#[inline]
fn add_hll_value(hll: &mut HyperLogLog, val: &Value) -> bool {
    match val {
        Value::Integer(n) | Value::BigInt(n) => {
            if let Ok(u) = u64::try_from(*n) {
                hll.add_u64_decimal(u);
                true
            } else {
                hll.add(n.to_string().as_bytes());
                true
            }
        }
        Value::UnsignedInteger(u) => {
            hll.add_u64_decimal(*u);
            true
        }
        Value::Text(s) => {
            hll.add(s.as_bytes());
            true
        }
        Value::Null => false,
        _ => false,
    }
}

#[inline]
fn extract_hll_u64_or_reject(val: &Value) -> Option<i64> {
    match val {
        Value::Integer(n) | Value::BigInt(n) => Some(*n),
        Value::UnsignedInteger(u) => i64::try_from(*u).ok(),
        _ => None,
    }
}

/// Extract timestamp and check optional series filter across BOTH relational
/// `EntityData::Row` (`CREATE TABLE` / `CREATE HYPERTABLE`) and native
/// `EntityData::TimeSeries` (`CREATE TIMESERIES`).
#[inline]
fn extract_entity_ts_if_matching(
    entity: &UnifiedEntity,
    req: &AdaptiveWindowQuery,
    cols: ColumnIndices,
) -> Result<Option<u64>, ()> {
    match &entity.data {
        EntityData::Row(row) => {
            if let (Some(scol), Some(sval)) = (&req.series_column, &req.series_value) {
                let Some(actual) = read_row_field(row, cols.series, scol) else {
                    return Ok(None);
                };
                if !sval.matches(actual) {
                    return Ok(None);
                }
            }
            let Some(ts_val) = read_row_field(row, cols.ts, &req.ts_column) else {
                return Ok(None);
            };
            extract_ts_ns(ts_val).map(Some).ok_or(())
        }
        EntityData::TimeSeries(ts) => {
            if let (Some(scol), Some(sval)) = (&req.series_column, &req.series_value) {
                let matched = match (scol.as_str(), sval) {
                    ("metric", SeriesFilterValue::Text(expected)) => ts.metric == *expected,
                    // Native TimeSeries `metric` is strictly TEXT; never fall through
                    // into `ts.tags["metric"]` when an integer argument is supplied.
                    ("metric", SeriesFilterValue::Integer(_)) => false,
                    (tag_col, SeriesFilterValue::Text(expected)) => {
                        ts.tags.get(tag_col).is_some_and(|v| v == expected)
                    }
                    (tag_col, SeriesFilterValue::Integer(expected)) => {
                        ts.tags.get(tag_col).and_then(|v| v.parse::<i64>().ok()) == Some(*expected)
                    }
                };
                if !matched {
                    return Ok(None);
                }
            }
            match req.ts_column.as_str() {
                "timestamp" | "timestamp_ns" | "time" => Ok(Some(ts.timestamp_ns)),
                _ => Err(()),
            }
        }
        _ => Ok(None),
    }
}

#[inline]
fn extract_entity_ts_any(
    entity: &UnifiedEntity,
    req: &AdaptiveWindowQuery,
    cols: ColumnIndices,
) -> Option<u64> {
    match &entity.data {
        EntityData::Row(row) => {
            read_row_field(row, cols.ts, &req.ts_column).and_then(extract_ts_ns)
        }
        EntityData::TimeSeries(ts) => match req.ts_column.as_str() {
            "timestamp" | "timestamp_ns" | "time" => Some(ts.timestamp_ns),
            _ => None,
        },
        _ => None,
    }
}

#[inline]
fn extract_entity_numeric_i64(
    entity: &UnifiedEntity,
    req: &AdaptiveWindowQuery,
    cols: ColumnIndices,
) -> Option<(i64, NumericValueKind)> {
    match &entity.data {
        EntityData::Row(row) => {
            read_row_field(row, cols.val, &req.value_column).and_then(extract_exact_i64)
        }
        EntityData::TimeSeries(ts) => {
            if req.value_column == "value" {
                let v = ts.value;
                if v.is_finite() && v.fract() == 0.0 && v.abs() <= MAX_EXACT_F64_INT as f64 {
                    Some((v as i64, NumericValueKind::Float))
                } else {
                    None
                }
            } else {
                ts.tags
                    .get(&req.value_column)
                    .and_then(|s| s.parse::<i64>().ok())
                    .filter(|n| i128::from(*n).abs() <= MAX_EXACT_F64_INT)
                    .map(|n| (n, NumericValueKind::Integer))
            }
        }
        _ => None,
    }
}

#[inline]
fn add_entity_hll_value(
    hll: &mut HyperLogLog,
    entity: &UnifiedEntity,
    req: &AdaptiveWindowQuery,
    cols: ColumnIndices,
) -> bool {
    match &entity.data {
        EntityData::Row(row) => {
            read_row_field(row, cols.val, &req.value_column).is_some_and(|v| add_hll_value(hll, v))
        }
        EntityData::TimeSeries(ts) => {
            if req.value_column == "value" {
                let v = ts.value;
                if v.is_finite() && v.fract() == 0.0 && v >= 0.0 && v <= MAX_EXACT_F64_INT as f64 {
                    hll.add_u64_decimal(v as u64);
                    true
                } else {
                    false
                }
            } else if let Some(tag_val) = ts.tags.get(&req.value_column) {
                hll.add(tag_val.as_bytes());
                true
            } else {
                false
            }
        }
        _ => false,
    }
}

#[inline]
fn extract_entity_hll_edge_i64(
    entity: &UnifiedEntity,
    req: &AdaptiveWindowQuery,
    cols: ColumnIndices,
) -> Option<i64> {
    match &entity.data {
        EntityData::Row(row) => {
            read_row_field(row, cols.val, &req.value_column).and_then(extract_hll_u64_or_reject)
        }
        EntityData::TimeSeries(ts) => {
            if req.value_column == "value" {
                let v = ts.value;
                if v.is_finite() && v.fract() == 0.0 && v.abs() <= MAX_EXACT_F64_INT as f64 {
                    Some(v as i64)
                } else {
                    None
                }
            } else {
                ts.tags
                    .get(&req.value_column)
                    .and_then(|s| s.parse::<i64>().ok())
            }
        }
        _ => None,
    }
}

/// Evaluate whether the current execution context is eligible for adaptive
/// moving-window acceleration (strict fail-closed).
fn eligibility_check(db: &RedDB, req: &AdaptiveWindowQuery, config: &AdaptiveRegionConfig) -> bool {
    if req.end_ns <= req.start_ns {
        return false;
    }
    let window_ns = req.end_ns - req.start_ns;
    // Window must fit cleanly inside the 60-minute ring (<= 60 full minutes).
    if window_ns > ADAPTIVE_SEGMENT_NS * (ADAPTIVE_RING_SLOTS as u64) {
        return false;
    }
    if matches!(req.kind, AdaptiveWindowKind::DenseHll { .. }) && !config.hll_enabled {
        return false;
    }
    // Reject if explicit transaction, SSI, branch, or active own XIDs exist.
    let snapshot = crate::runtime::impl_core::capture_current_snapshot();
    if let Some(ctx) = snapshot.as_ref() {
        if ctx.serializable_reader.is_some()
            || ctx.branch.is_some()
            || !ctx.own_xids.is_empty()
            || ctx.requires_index_fallback
        {
            return false;
        }
    }
    if let Some(rt) = db.runtime.get().and_then(|w| w.upgrade()) {
        if rt.current_xid().is_some() {
            return false;
        }
        if crate::runtime::impl_core::rls_is_enabled(&rt, &req.table) {
            return false;
        }
    }
    if crate::runtime::masking::active_table_has_masking(&req.table) {
        return false;
    }
    // Reject collections with TTL or retention policies (rows can expire
    // asynchronously without mutating SegmentManager revisions).
    if db.collection_default_ttl_ms(&req.table).is_some() {
        return false;
    }
    if db
        .hypertables()
        .get(&req.table)
        .is_some_and(|spec| spec.default_ttl_ns.is_some())
    {
        return false;
    }
    true
}

#[inline]
fn entity_is_visible(
    entity: &UnifiedEntity,
    snapshot: Option<&reddb_engine::transaction::read::SnapshotContext>,
) -> bool {
    if crate::runtime::ai::moderation::entity_moderation_hidden(entity) {
        return false;
    }
    match snapshot {
        Some(ctx) => entity_visibility_check(ctx, entity),
        None => entity_visible_under_current_snapshot_fast(entity),
    }
}

#[inline]
fn entity_visible_under_current_snapshot_fast(entity: &UnifiedEntity) -> bool {
    crate::runtime::execution_context::entity_visible_under_current_snapshot(entity)
}

/// A shared region claims the whole source revision, including rows outside
/// this window. A visible predecessor with a newer deletion is unsafe too.
fn cacheable_version(
    entity: &UnifiedEntity,
    snapshot: Option<&reddb_engine::transaction::read::SnapshotContext>,
    snapshot_mgr: Option<&reddb_engine::transaction::snapshot::SnapshotManager>,
) -> bool {
    if snapshot_mgr.is_some_and(|sm| {
        (entity.xmin != 0 && sm.is_active(entity.xmin))
            || (entity.xmax != 0 && sm.is_active(entity.xmax))
    }) {
        return false;
    }
    if entity.xmax == 0 {
        return entity_is_visible(entity, snapshot);
    }
    // A committed tombstone is safe to omit only if the statement sees
    // both the insertion and deletion. Otherwise it may still need the row.
    snapshot.is_some_and(|ctx| {
        ctx.snapshot.sees(entity.xmin, 0)
            && ctx.snapshot.sees(entity.xmax, 0)
            && !ctx.manager.is_aborted(entity.xmin)
            && !ctx.manager.is_aborted(entity.xmax)
    })
}

/// Raw oracle scan over `manager` for exact window `[start_ns, end_ns)`.
/// Returns `Ok(None)` if a row fails exact numeric/HLL eligibility (e.g. float
/// or NULL in numeric mode) so SQL callers can fall back seamlessly to the
/// general aggregate executor.
fn raw_window_scan(
    manager: &SegmentManager,
    req: &AdaptiveWindowQuery,
    snapshot: Option<&reddb_engine::transaction::read::SnapshotContext>,
) -> RedDBResult<Option<AdaptiveWindowValue>> {
    let schema = manager.column_schema();
    let cols = resolve_columns(
        schema.as_deref().map(Vec::as_slice),
        &req.ts_column,
        req.series_column.as_deref(),
        &req.value_column,
    );
    let cancel = crate::runtime::query_budget::QueryCancellationHandle::capture();
    cancel.check()?;
    let mut seen = 0u64;
    let mut cancelled = false;
    let mut unsupported_value = false;

    match req.kind {
        AdaptiveWindowKind::Numeric => {
            let mut agg = NumericWindowValue::empty();
            manager
                .rows(crate::storage::Versions::All)
                .at_most_bytes(SCAN_READ_LIMIT_BYTES)
                .each(|entity| {
                    if cancel.is_active() && (seen & 1023) == 0 && cancel.check().is_err() {
                        cancelled = true;
                        return false;
                    }
                    seen += 1;
                    if !entity_is_visible(entity, snapshot) {
                        return true;
                    }
                    let ts = match extract_entity_ts_if_matching(entity, req, cols) {
                        Ok(Some(ts)) => ts,
                        Ok(None) => return true,
                        Err(()) => {
                            unsupported_value = true;
                            return false;
                        }
                    };
                    if ts < req.start_ns || ts >= req.end_ns {
                        return true;
                    }
                    let Some((n, kind)) = extract_entity_numeric_i64(entity, req, cols) else {
                        unsupported_value = true;
                        return false;
                    };
                    if !agg.push(n, kind) {
                        unsupported_value = true;
                        return false;
                    }
                    true
                })
                .map_err(RedDBError::from)?;
            if cancelled {
                cancel.check()?;
            }
            if unsupported_value {
                return Ok(None);
            }
            Ok(Some(AdaptiveWindowValue::Numeric(agg)))
        }
        AdaptiveWindowKind::DenseHll { precision } => {
            let mut hll = HyperLogLog::with_precision(precision)
                .ok_or_else(|| RedDBError::Query(format!("invalid HLL precision {precision}")))?;
            manager
                .rows(crate::storage::Versions::All)
                .at_most_bytes(SCAN_READ_LIMIT_BYTES)
                .each(|entity| {
                    if cancel.is_active() && (seen & 1023) == 0 && cancel.check().is_err() {
                        cancelled = true;
                        return false;
                    }
                    seen += 1;
                    if !entity_is_visible(entity, snapshot) {
                        return true;
                    }
                    let ts = match extract_entity_ts_if_matching(entity, req, cols) {
                        Ok(Some(ts)) => ts,
                        Ok(None) => return true,
                        Err(()) => {
                            unsupported_value = true;
                            return false;
                        }
                    };
                    if ts < req.start_ns || ts >= req.end_ns {
                        return true;
                    }
                    if !add_entity_hll_value(&mut hll, entity, req, cols) {
                        unsupported_value = true;
                        return false;
                    }
                    true
                })
                .map_err(RedDBError::from)?;
            if cancelled {
                cancel.check()?;
            }
            if unsupported_value {
                return Ok(None);
            }
            Ok(Some(AdaptiveWindowValue::Hll(HllWindowValue::from_hll(
                &hll,
            ))))
        }
    }
}

/// Window boundary decomposition into full 1-minute ring indices and optional
/// partial left/right edge minutes.
#[derive(Debug, Clone, Copy)]
struct WindowDecomposition {
    first_full_min: u64,
    last_full_min: u64,
    left_edge_min: Option<u64>,
    right_edge_min: Option<u64>,
}

fn decompose_window(start_ns: u64, end_ns: u64) -> WindowDecomposition {
    let start_min = start_ns / ADAPTIVE_SEGMENT_NS;
    let end_min = end_ns / ADAPTIVE_SEGMENT_NS;
    if start_min == end_min {
        return WindowDecomposition {
            first_full_min: end_min,
            last_full_min: end_min,
            left_edge_min: Some(start_min),
            right_edge_min: None,
        };
    }
    let left_edge_min = (!start_ns.is_multiple_of(ADAPTIVE_SEGMENT_NS)).then_some(start_min);
    let first_full_min = if left_edge_min.is_some() {
        start_min + 1
    } else {
        start_min
    };
    let right_edge_min = (!end_ns.is_multiple_of(ADAPTIVE_SEGMENT_NS)).then_some(end_min);
    let last_full_min = end_min;
    WindowDecomposition {
        first_full_min,
        last_full_min,
        left_edge_min,
        right_edge_min,
    }
}

#[derive(Debug)]
struct BuildResult {
    region: CachedRegion,
    full_minute_rows: u64,
}

/// Build a fresh `CachedRegion` covering all full minutes and edge minutes of
/// `req` in a single scan with ZERO locks held on `EngineState`.
#[allow(clippy::too_many_arguments)]
fn build_region_from_source(
    store: &UnifiedStore,
    manager: &Arc<SegmentManager>,
    req: &AdaptiveWindowQuery,
    decomp: WindowDecomposition,
    tick: u64,
    snapshot: Option<&reddb_engine::transaction::read::SnapshotContext>,
    snapshot_mgr: Option<&reddb_engine::transaction::snapshot::SnapshotManager>,
) -> RedDBResult<Option<BuildResult>> {
    let backing_rev = manager.backing_revision();
    let ckpt_revs = manager.checkpoint_revisions();
    let source_count = manager.count();
    let next_eid_watermark = store.next_entity_id_snapshot();
    let mut region = CachedRegion::new(
        manager,
        req.kind,
        backing_rev,
        ckpt_revs.clone(),
        source_count,
        next_eid_watermark,
        tick,
    );

    let lo_min = decomp.left_edge_min.unwrap_or(decomp.first_full_min);
    let hi_min = decomp
        .right_edge_min
        .unwrap_or_else(|| decomp.last_full_min.saturating_sub(1));
    let upcoming_tail_min = decomp
        .right_edge_min
        .map(|m| m.saturating_add(1))
        .unwrap_or(decomp.last_full_min);

    // Pre-initialize ring slots for the full minutes in this window so even
    // empty minutes are marked valid for this minute_idx.
    for m in decomp.first_full_min..decomp.last_full_min {
        region.slot_mut(m).reset_for_minute(m);
    }
    if let Some(m) = decomp.left_edge_min {
        region.edge_minutes.insert(m, EdgeMinute::new());
    }
    if let Some(m) = decomp.right_edge_min {
        region.edge_minutes.insert(m, EdgeMinute::new());
    }
    region
        .edge_minutes
        .entry(upcoming_tail_min)
        .or_insert_with(EdgeMinute::new);

    let schema = manager.column_schema();
    let cols = resolve_columns(
        schema.as_deref().map(Vec::as_slice),
        &req.ts_column,
        req.series_column.as_deref(),
        &req.value_column,
    );
    let cancel = crate::runtime::query_budget::QueryCancellationHandle::capture();
    cancel.check()?;
    let mut seen = 0u64;
    let mut cancelled = false;
    let mut abort_build = false;
    let mut full_minute_rows = 0u64;
    let mut max_eid = 0u64;

    manager
        .rows(crate::storage::Versions::All)
        .at_most_bytes(SCAN_READ_LIMIT_BYTES)
        .each(|entity| {
            if cancel.is_active() && (seen & 1023) == 0 && cancel.check().is_err() {
                cancelled = true;
                return false;
            }
            seen += 1;
            // Skipping even one invisible row would mark its revision as consumed.
            if !cacheable_version(entity, snapshot, snapshot_mgr) {
                abort_build = true;
                return false;
            }
            let raw_id = entity.id.raw();
            max_eid = max_eid.max(raw_id);
            if entity.xmax != 0 {
                return true;
            }
            let ts = match extract_entity_ts_if_matching(entity, req, cols) {
                Ok(Some(ts)) => ts,
                Ok(None) => return true,
                Err(()) => {
                    abort_build = true;
                    return false;
                }
            };
            let m = ts / ADAPTIVE_SEGMENT_NS;
            region.record_seen_minute(m);
            if m < lo_min || (m > hi_min && m != upcoming_tail_min) {
                return true;
            }

            if m >= decomp.first_full_min && m < decomp.last_full_min {
                let slot = region.slot_mut(m);
                slot.record_eid_build(raw_id);
                match &mut slot.payload {
                    RingPayload::Numeric(num) => {
                        let Some((n, is_float)) = extract_entity_numeric_i64(entity, req, cols)
                        else {
                            abort_build = true;
                            return false;
                        };
                        if !num.push(n, is_float) {
                            abort_build = true;
                            return false;
                        }
                    }
                    RingPayload::Hll { rows, hll } => {
                        if !add_entity_hll_value(hll, entity, req, cols) {
                            abort_build = true;
                            return false;
                        }
                        *rows += 1;
                    }
                }
                full_minute_rows += 1;
            }
            if let Some(edge) = region.edge_minutes.get_mut(&m) {
                let Some((n, value_kind)) = (match req.kind {
                    AdaptiveWindowKind::Numeric => extract_entity_numeric_i64(entity, req, cols),
                    AdaptiveWindowKind::DenseHll { .. } => {
                        extract_entity_hll_edge_i64(entity, req, cols)
                            .map(|n| (n, NumericValueKind::Integer))
                    }
                }) else {
                    abort_build = true;
                    return false;
                };
                edge.push_build(
                    raw_id,
                    EdgePoint {
                        ts_ns: ts,
                        value: n,
                        value_kind,
                    },
                );
            }
            true
        })
        .map_err(RedDBError::from)?;

    if cancelled {
        cancel.check()?;
    }
    if abort_build {
        return Ok(None);
    }
    // Drop the speculative upcoming-tail entry if no rows landed in it yet so
    // bytes accounting matches active edge minutes cleanly.
    region.retain_active_edges(
        decomp.left_edge_min,
        decomp.right_edge_min,
        upcoming_tail_min,
    );
    // Confirm source revision did not undergo an unseen pre-cutoff change
    // during our scan. If concurrent post-cutoff appends happened, verify all
    // new entities are strictly >= end_ns or leave checkpoint_revisions at
    // `ckpt_revs` so the next delta sync picks them up!
    if manager.backing_revision() != backing_rev {
        return Ok(None);
    }
    if manager.checkpoint_revisions() != ckpt_revs {
        // Verify whether any concurrent mutation during the scan touched
        // rows < end_ns; if so, do not cache this build!
        let Some(during) = manager.checkpoint_mutations_since(&ckpt_revs) else {
            return Ok(None);
        };
        for eid in during {
            let Ok(Some(ent)) = manager.try_get(eid, SCAN_READ_LIMIT_BYTES) else {
                return Ok(None);
            };
            let Some(ts) = extract_entity_ts_any(&ent, req, cols) else {
                return Ok(None);
            };
            if ts < req.end_ns || ent.xmax != 0 || eid.raw() <= max_eid {
                return Ok(None);
            }
        }
    }
    region.max_entity_id = max_eid;
    Ok(Some(BuildResult {
        region,
        full_minute_rows,
    }))
}

/// Compute total segment revision delta between `before` and `after`.
/// Returns `None` if any previously observed segment disappeared or regressed.
fn segment_revision_delta(before: &[(u64, u64)], after: &[(u64, u64)]) -> Option<u64> {
    let prev: HashMap<u64, u64> = before.iter().copied().collect();
    if prev.len() != before.len() {
        return None;
    }
    let mut retained = 0usize;
    let mut delta = 0u64;
    for &(seg_id, rev) in after {
        if let Some(&old_rev) = prev.get(&seg_id) {
            retained += 1;
            if rev < old_rev {
                return None;
            }
            delta = delta.checked_add(rev - old_rev)?;
        } else {
            delta = delta.checked_add(rev)?;
        }
    }
    (retained == prev.len()).then_some(delta)
}

/// Promote a complete cached `EdgeMinute` directly into its ring slot in
/// O(points in minute) without rescanning the source collection (`B-78c`).
fn promote_edge_to_ring_slot(slot: &mut RingSlot, minute_idx: u64, edge: &EdgeMinute) -> bool {
    slot.reset_for_minute(minute_idx);
    slot.min_eid = edge.min_eid;
    slot.max_eid = edge.max_eid;
    slot.extra_eids = edge.extra_eids.clone();
    match &mut slot.payload {
        RingPayload::Numeric(num) => {
            for pt in &edge.points {
                if !num.push(pt.value, pt.value_kind) {
                    slot.invalidate();
                    return false;
                }
            }
        }
        RingPayload::Hll { rows, hll } => {
            for pt in &edge.points {
                if let Ok(u) = u64::try_from(pt.value) {
                    hll.add_u64_decimal(u);
                } else {
                    hll.add(pt.value.to_string().as_bytes());
                }
                *rows += 1;
            }
        }
    }
    true
}

/// Synchronize an existing `CachedRegion` against `manager` using
/// `checkpoint_mutations_since` (or proven append-only `EntityId` watermark
/// delta probing when segment mutation journals are off or after an
/// append-only checkpoint advances `backing_revision`), applying O(Δ)
/// suffix-appends for new rows, O(minute_points) edge-to-ring promotion on
/// minute rollover, and targeted per-minute invalidation/rebuild for
/// destructive mutations. Runs with ZERO lock held on `EngineState`.
#[allow(clippy::too_many_arguments)]
fn sync_and_evaluate_region(
    db: &RedDB,
    store: &UnifiedStore,
    region: &mut CachedRegion,
    manager: &Arc<SegmentManager>,
    req: &AdaptiveWindowQuery,
    decomp: WindowDecomposition,
    snapshot: Option<&reddb_engine::transaction::read::SnapshotContext>,
    snapshot_mgr: Option<&reddb_engine::transaction::snapshot::SnapshotManager>,
    counters: &EngineCounters,
) -> RedDBResult<Option<AdaptiveWindowValue>> {
    let backing_rev = manager.backing_revision();
    let backing_changed = backing_rev != region.backing_revision;
    let current_ckpts = manager.checkpoint_revisions();
    let current_count = manager.count();
    let current_next_eid = store.next_entity_id_snapshot();
    let schema = manager.column_schema();
    let cols = resolve_columns(
        schema.as_deref().map(Vec::as_slice),
        &req.ts_column,
        req.series_column.as_deref(),
        &req.value_column,
    );

    let tail_edge_start = decomp.right_edge_min.unwrap_or(decomp.last_full_min);
    let upcoming_tail_min = decomp
        .right_edge_min
        .map(|m| m.saturating_add(1))
        .unwrap_or(decomp.last_full_min);

    let mut new_max_eid = region.max_entity_id;

    if backing_changed || current_ckpts != region.checkpoint_revisions {
        let mut prefetched_entities: Option<Vec<(EntityId, Option<UnifiedEntity>)>> = None;
        let changed_ids = if !backing_changed {
            if let Some(ids) = manager.checkpoint_mutations_since(&region.checkpoint_revisions) {
                ids
            } else {
                // Segment mutation journals are off (e.g. in-memory or
                // pre-checkpoint standalone segments). Prove strictly whether
                // every mutation since `region.checkpoint_revisions` was a
                // pure append (`rev_delta == count_delta > 0`): any UPDATE or
                // DELETE strictly forces `rev_delta > count_delta`.
                let rev_delta =
                    segment_revision_delta(&region.checkpoint_revisions, &current_ckpts);
                let count_delta = current_count as isize - region.source_count as isize;
                let append_only_proven = rev_delta
                    .is_some_and(|d| d > 0 && count_delta == d as isize)
                    && current_next_eid > region.next_eid_watermark
                    && (current_next_eid - region.next_eid_watermark) <= MAX_DIRECT_EID_SPAN;
                if !append_only_proven {
                    // Destructive UPDATE/DELETE or large span: record rebuild
                    // and fall back cleanly to `build_region_from_source`.
                    inc(
                        &counters.destructive_rebuilds,
                        &GLOBAL_COUNTERS.destructive_rebuilds,
                    );
                    return Ok(None);
                }
                let expected_new = count_delta as usize;
                let mut found = Vec::with_capacity(expected_new);
                let mut fetched = Vec::with_capacity(expected_new);
                for raw_id in region.next_eid_watermark..current_next_eid {
                    let eid = EntityId::new(raw_id);
                    if let Some(entity) = manager
                        .try_get(eid, SCAN_READ_LIMIT_BYTES)
                        .map_err(RedDBError::from)?
                    {
                        found.push(eid);
                        fetched.push((eid, Some(entity)));
                    }
                }
                if found.len() != expected_new {
                    // An EntityId was allocated before the watermark or a
                    // concurrent race occurred; fail closed to clean rebuild.
                    inc(
                        &counters.destructive_rebuilds,
                        &GLOBAL_COUNTERS.destructive_rebuilds,
                    );
                    return Ok(None);
                }
                prefetched_entities = Some(fetched);
                found
            }
        } else {
            // `backing_revision()` bumped (e.g. volume-delta checkpoint moved
            // resident segments to paged B-tree storage). On strictly
            // append-only collections (`CREATE HYPERTABLE` / `CREATE TIMESERIES`)
            // with zero backing removals and non-shrinking count, prove via
            // bounded EntityId watermark probing that EVERY delta entity is a
            // newly appended row above `next_eid_watermark` (pigeonhole check:
            // `found.len() == current_count - region.source_count`). Fail closed
            // to a clean rebuild on mutable tables, deletes, chunk drops, or
            // concurrent revision races (`B-78c`).
            let append_only_contract = db
                .collection_contract(&req.table)
                .is_some_and(|c| c.append_only);
            let append_only_ckpt_proven = append_only_contract
                && manager.backing_removed_rows().is_empty()
                && current_count >= region.source_count
                && current_next_eid >= region.next_eid_watermark
                && (current_next_eid - region.next_eid_watermark) <= MAX_DIRECT_EID_SPAN;
            if !append_only_ckpt_proven {
                return Ok(None);
            }
            let expected_new = current_count - region.source_count;
            let mut found = Vec::with_capacity(expected_new);
            let mut fetched = Vec::with_capacity(expected_new);
            for raw_id in region.next_eid_watermark..current_next_eid {
                let eid = EntityId::new(raw_id);
                if let Some(entity) = manager
                    .try_get(eid, SCAN_READ_LIMIT_BYTES)
                    .map_err(RedDBError::from)?
                {
                    found.push(eid);
                    fetched.push((eid, Some(entity)));
                }
            }
            if found.len() != expected_new
                || manager.backing_revision() != backing_rev
                || !manager.backing_removed_rows().is_empty()
            {
                return Ok(None);
            }
            prefetched_entities = Some(fetched);
            found
        };

        let mut suffix_applied = false;
        let items: Vec<(EntityId, Option<UnifiedEntity>)> = match prefetched_entities {
            Some(fetched) => fetched,
            None => {
                let mut out = Vec::with_capacity(changed_ids.len());
                for eid in changed_ids {
                    let ent_opt = manager
                        .try_get(eid, SCAN_READ_LIMIT_BYTES)
                        .map_err(RedDBError::from)?;
                    out.push((eid, ent_opt));
                }
                out
            }
        };

        // Validate the entire suffix before mutating any slot or watermark.
        // A writer may already have committed but still be hidden by this read.
        if items.iter().any(|(_, entity)| {
            entity
                .as_ref()
                .is_some_and(|row| !cacheable_version(row, snapshot, snapshot_mgr))
        }) {
            return Ok(None);
        }

        for (eid, ent_opt) in items {
            let raw_id = eid.raw();
            let Some(entity) = ent_opt else {
                // Entity physically gone: invalidate any ring slot or edge
                // that might have contained it (conservative).
                for slot in &mut region.ring {
                    if slot.valid && slot.contains_eid(raw_id) {
                        slot.invalidate();
                    }
                }
                region.edge_minutes.clear();
                continue;
            };

            let ts = match extract_entity_ts_if_matching(&entity, req, cols) {
                Ok(Some(ts)) => ts,
                Ok(None) => continue,
                Err(()) => return Ok(None),
            };
            let m = ts / ADAPTIVE_SEGMENT_NS;

            if raw_id > region.max_entity_id && entity.xmax == 0 {
                if raw_id > new_max_eid {
                    new_max_eid = raw_id;
                }
                // Fold into ring slot if that minute is currently valid in our ring.
                let slot = region.slot_mut(m);
                if slot.valid && slot.minute_idx == m {
                    slot.record_eid_extra(raw_id);
                    match &mut slot.payload {
                        RingPayload::Numeric(num) => {
                            let Some((n, is_float)) =
                                extract_entity_numeric_i64(&entity, req, cols)
                            else {
                                return Ok(None);
                            };
                            if !num.push(n, is_float) {
                                return Ok(None);
                            }
                        }
                        RingPayload::Hll { rows, hll } => {
                            if !add_entity_hll_value(hll, &entity, req, cols) {
                                return Ok(None);
                            }
                            *rows += 1;
                        }
                    }
                    suffix_applied = true;
                } else if slot.minute_idx == m {
                    // Already invalidated (dirty); record eid so targeted
                    // rebuild still sees this new version.
                    slot.record_eid_extra(raw_id);
                }

                // Fold into active edge minute, OR create a proven-empty new
                // forward edge minute when `m` is strictly beyond every
                // previously observed minute (`B-78c`).
                let can_create_forward_edge = !region.edge_minutes.contains_key(&m)
                    && m >= tail_edge_start
                    && m <= upcoming_tail_min
                    && region.max_seen_minute.is_none_or(|seen| m > seen);
                if can_create_forward_edge {
                    region.edge_minutes.insert(m, EdgeMinute::new());
                }
                if let Some(edge) = region.edge_minutes.get_mut(&m) {
                    let Some((n, value_kind)) = (match req.kind {
                        AdaptiveWindowKind::Numeric => {
                            extract_entity_numeric_i64(&entity, req, cols)
                        }
                        AdaptiveWindowKind::DenseHll { .. } => {
                            extract_entity_hll_edge_i64(&entity, req, cols)
                                .map(|n| (n, NumericValueKind::Integer))
                        }
                    }) else {
                        return Ok(None);
                    };
                    edge.push_append(
                        raw_id,
                        EdgePoint {
                            ts_ns: ts,
                            value: n,
                            value_kind,
                        },
                    );
                    suffix_applied = true;
                }
                region.record_seen_minute(m);
            } else {
                // Destructive mutation (`UPDATE` / `DELETE` / tombstone) or
                // modified existing entity: invalidate ONLY minute `m`!
                if backing_changed {
                    return Ok(None);
                }
                if raw_id > new_max_eid {
                    new_max_eid = raw_id;
                }
                let slot = region.slot_mut(m);
                if slot.minute_idx == m {
                    slot.invalidate();
                    slot.record_eid_extra(raw_id);
                }
                region.edge_minutes.remove(&m);
                region.record_seen_minute(m);
            }
        }
        if suffix_applied {
            inc(&counters.suffix_updates, &GLOBAL_COUNTERS.suffix_updates);
        }
        region.backing_revision = backing_rev;
        region.checkpoint_revisions = current_ckpts;
        region.source_count = current_count;
        region.next_eid_watermark = current_next_eid;
        region.max_entity_id = new_max_eid;
    }

    // Determine which full minutes in `[first_full_min, last_full_min)` are
    // missing or invalidated, promoting completed `edge_minutes` directly into
    // ring slots in O(minute_points) instead of full-scanning (`B-78c`).
    let mut missing_full: HashSet<u64> = HashSet::new();
    for m in decomp.first_full_min..decomp.last_full_min {
        let slot = region.slot(m);
        if !slot.valid || slot.minute_idx != m {
            if let Some(edge) = region.edge_minutes.get(&m).cloned() {
                if !promote_edge_to_ring_slot(region.slot_mut(m), m, &edge) {
                    return Ok(None);
                }
            } else if region.max_seen_minute.is_none_or(|seen| m > seen) {
                // Proven empty minute strictly past all observed data.
                region.slot_mut(m).reset_for_minute(m);
            } else {
                missing_full.insert(m);
            }
        }
    }
    let mut missing_edges: HashSet<u64> = HashSet::new();
    if let Some(m) = decomp.left_edge_min {
        if !region.edge_minutes.contains_key(&m) {
            if region.max_seen_minute.is_none_or(|seen| m > seen) {
                region.edge_minutes.insert(m, EdgeMinute::new());
            } else {
                missing_edges.insert(m);
            }
        }
    }
    if let Some(m) = decomp.right_edge_min {
        if !region.edge_minutes.contains_key(&m) {
            if region.max_seen_minute.is_none_or(|seen| m > seen) {
                region.edge_minutes.insert(m, EdgeMinute::new());
            } else {
                missing_edges.insert(m);
            }
        }
    }

    if !missing_full.is_empty() || !missing_edges.is_empty() {
        // Fast path: if ONLY a single known clean minute needs edge loading
        // (e.g. left_edge_min rolling from M0 -> M1 where M1 was already a
        // valid ring slot with bounded min_eid..=max_eid!), probe ONLY that
        // minute's EntityId range instead of scanning the whole collection!
        let mut probed_edges = HashSet::new();
        for &m in &missing_edges {
            if missing_full.contains(&m) {
                continue;
            }
            let slot = region.slot(m);
            if slot.valid && slot.minute_idx == m {
                if slot.min_eid == u64::MAX {
                    // Proven empty minute!
                    region.edge_minutes.insert(m, EdgeMinute::new());
                    probed_edges.insert(m);
                } else if slot.max_eid.saturating_sub(slot.min_eid) <= MAX_DIRECT_EID_SPAN {
                    if let Some(edge) = probe_minute_edge_by_eids(
                        manager,
                        req,
                        cols,
                        m,
                        slot.min_eid,
                        slot.max_eid,
                        &slot.extra_eids,
                        snapshot,
                    )? {
                        region.edge_minutes.insert(m, edge);
                        probed_edges.insert(m);
                    }
                }
            }
        }
        for m in probed_edges {
            missing_edges.remove(&m);
        }

        // If any full minutes or edge minutes are still missing, rebuild them
        // in ONE pass over `manager`.
        if !missing_full.is_empty() || !missing_edges.is_empty() {
            if !missing_full.is_empty() {
                inc(
                    &counters.destructive_rebuilds,
                    &GLOBAL_COUNTERS.destructive_rebuilds,
                );
            }
            let ok = refill_minutes_from_source(
                region,
                manager,
                req,
                cols,
                &missing_full,
                &missing_edges,
                snapshot,
            )?;
            if !ok {
                return Ok(None);
            }
        }
        // An edge probe or refill may have raced a change after the suffix
        // was validated. Do not combine data from two different revisions.
        if manager.backing_revision() != region.backing_revision
            || manager.checkpoint_revisions() != region.checkpoint_revisions
        {
            return Ok(None);
        }
    }

    region.retain_active_edges(
        decomp.left_edge_min,
        decomp.right_edge_min,
        upcoming_tail_min,
    );

    // Combine full minutes from the ring + filtered boundary points from
    // `edge_minutes`.
    combine_window(region, req, decomp)
}

#[allow(clippy::too_many_arguments)]
fn probe_minute_edge_by_eids(
    manager: &SegmentManager,
    req: &AdaptiveWindowQuery,
    cols: ColumnIndices,
    minute_idx: u64,
    min_eid: u64,
    max_eid: u64,
    extra_eids: &[u64],
    snapshot: Option<&reddb_engine::transaction::read::SnapshotContext>,
) -> RedDBResult<Option<EdgeMinute>> {
    let mut edge = EdgeMinute::new();
    let mut visit = |raw_id: u64| -> RedDBResult<bool> {
        let Some(entity) = manager
            .try_get(EntityId::new(raw_id), SCAN_READ_LIMIT_BYTES)
            .map_err(RedDBError::from)?
        else {
            return Ok(true);
        };
        if !entity_is_visible(&entity, snapshot) {
            return Ok(true);
        }
        let ts = match extract_entity_ts_if_matching(&entity, req, cols) {
            Ok(Some(ts)) => ts,
            Ok(None) => return Ok(true),
            Err(()) => return Ok(false),
        };
        if ts / ADAPTIVE_SEGMENT_NS != minute_idx {
            return Ok(true);
        }
        let Some((n, value_kind)) = (match req.kind {
            AdaptiveWindowKind::Numeric => extract_entity_numeric_i64(&entity, req, cols),
            AdaptiveWindowKind::DenseHll { .. } => extract_entity_hll_edge_i64(&entity, req, cols)
                .map(|n| (n, NumericValueKind::Integer)),
        }) else {
            return Ok(false);
        };
        edge.push_build(
            raw_id,
            EdgePoint {
                ts_ns: ts,
                value: n,
                value_kind,
            },
        );
        Ok(true)
    };
    for raw_id in min_eid..=max_eid {
        if !visit(raw_id)? {
            return Ok(None);
        }
    }
    for &raw_id in extra_eids {
        if raw_id >= min_eid && raw_id <= max_eid {
            continue;
        }
        if !visit(raw_id)? {
            return Ok(None);
        }
    }
    Ok(Some(edge))
}

#[allow(clippy::too_many_arguments)]
fn refill_minutes_from_source(
    region: &mut CachedRegion,
    manager: &SegmentManager,
    req: &AdaptiveWindowQuery,
    cols: ColumnIndices,
    missing_full: &HashSet<u64>,
    missing_edges: &HashSet<u64>,
    snapshot: Option<&reddb_engine::transaction::read::SnapshotContext>,
) -> RedDBResult<bool> {
    for &m in missing_full {
        region.slot_mut(m).reset_for_minute(m);
    }
    for &m in missing_edges {
        region.edge_minutes.insert(m, EdgeMinute::new());
    }
    let cancel = crate::runtime::query_budget::QueryCancellationHandle::capture();
    cancel.check()?;
    let mut seen = 0u64;
    let mut cancelled = false;
    let mut abort = false;

    manager
        .rows(crate::storage::Versions::All)
        .at_most_bytes(SCAN_READ_LIMIT_BYTES)
        .each(|entity| {
            if cancel.is_active() && (seen & 1023) == 0 && cancel.check().is_err() {
                cancelled = true;
                return false;
            }
            seen += 1;
            if !entity_is_visible(entity, snapshot) {
                return true;
            }
            let ts = match extract_entity_ts_if_matching(entity, req, cols) {
                Ok(Some(ts)) => ts,
                Ok(None) => return true,
                Err(()) => {
                    abort = true;
                    return false;
                }
            };
            let m = ts / ADAPTIVE_SEGMENT_NS;
            region.record_seen_minute(m);
            let want_full = missing_full.contains(&m);
            let want_edge = missing_edges.contains(&m);
            if !want_full && !want_edge {
                return true;
            }
            if want_full {
                let slot = region.slot_mut(m);
                slot.record_eid_build(entity.id.raw());
                match &mut slot.payload {
                    RingPayload::Numeric(num) => {
                        let Some((n, is_float)) = extract_entity_numeric_i64(entity, req, cols)
                        else {
                            abort = true;
                            return false;
                        };
                        if !num.push(n, is_float) {
                            abort = true;
                            return false;
                        }
                    }
                    RingPayload::Hll { rows, hll } => {
                        if !add_entity_hll_value(hll, entity, req, cols) {
                            abort = true;
                            return false;
                        }
                        *rows += 1;
                    }
                }
            }
            if want_edge {
                let Some((n, value_kind)) = (match req.kind {
                    AdaptiveWindowKind::Numeric => extract_entity_numeric_i64(entity, req, cols),
                    AdaptiveWindowKind::DenseHll { .. } => {
                        extract_entity_hll_edge_i64(entity, req, cols)
                            .map(|n| (n, NumericValueKind::Integer))
                    }
                }) else {
                    abort = true;
                    return false;
                };
                if let Some(edge) = region.edge_minutes.get_mut(&m) {
                    edge.push_build(
                        entity.id.raw(),
                        EdgePoint {
                            ts_ns: ts,
                            value: n,
                            value_kind,
                        },
                    );
                }
            }
            true
        })
        .map_err(RedDBError::from)?;

    if cancelled {
        cancel.check()?;
    }
    Ok(!abort)
}

fn combine_window(
    region: &CachedRegion,
    req: &AdaptiveWindowQuery,
    decomp: WindowDecomposition,
) -> RedDBResult<Option<AdaptiveWindowValue>> {
    match region.kind {
        AdaptiveWindowKind::Numeric => {
            let mut acc = NumericWindowValue::empty();
            for m in decomp.first_full_min..decomp.last_full_min {
                let slot = region.slot(m);
                if !slot.valid || slot.minute_idx != m {
                    return Ok(None);
                }
                let RingPayload::Numeric(bucket) = &slot.payload else {
                    return Ok(None);
                };
                if !acc.merge(bucket) {
                    return Ok(None);
                }
            }
            for edge_min in [decomp.left_edge_min, decomp.right_edge_min]
                .into_iter()
                .flatten()
            {
                let Some(edge) = region.edge_minutes.get(&edge_min) else {
                    return Ok(None);
                };
                for pt in &edge.points {
                    if pt.ts_ns >= req.start_ns
                        && pt.ts_ns < req.end_ns
                        && !acc.push(pt.value, pt.value_kind)
                    {
                        return Ok(None);
                    }
                }
            }
            Ok(Some(AdaptiveWindowValue::Numeric(acc)))
        }
        AdaptiveWindowKind::DenseHll { precision } => {
            let mut merged = HyperLogLog::with_precision(precision)
                .ok_or_else(|| RedDBError::Query(format!("invalid HLL precision {precision}")))?;
            for m in decomp.first_full_min..decomp.last_full_min {
                let slot = region.slot(m);
                if !slot.valid || slot.minute_idx != m {
                    return Ok(None);
                }
                let RingPayload::Hll { hll, .. } = &slot.payload else {
                    return Ok(None);
                };
                merged.merge(hll);
            }
            for edge_min in [decomp.left_edge_min, decomp.right_edge_min]
                .into_iter()
                .flatten()
            {
                let Some(edge) = region.edge_minutes.get(&edge_min) else {
                    return Ok(None);
                };
                for pt in &edge.points {
                    if pt.ts_ns >= req.start_ns && pt.ts_ns < req.end_ns {
                        if let Ok(u) = u64::try_from(pt.value) {
                            merged.add_u64_decimal(u);
                        } else {
                            merged.add(pt.value.to_string().as_bytes());
                        }
                    }
                }
            }
            Ok(Some(AdaptiveWindowValue::Hll(HllWindowValue::from_hll(
                &merged,
            ))))
        }
    }
}

/// Evaluate a moving-window query under the active `AdaptiveRegionConfig`
/// (`Off` / `Shadow` / `OptIn`).
///
/// Returns `Ok(None)` when the underlying rows contain unsupported values
/// (e.g. floats/NULLs in numeric mode) so SQL callers can fall back seamlessly
/// to the general aggregate executor.
pub fn evaluate_window(
    db: &RedDB,
    req: &AdaptiveWindowQuery,
) -> RedDBResult<Option<AdaptiveWindowOutcome>> {
    let store = db.store();
    let Some(manager) = store.get_collection(&req.table) else {
        return Ok(None);
    };
    let engine = engine_for_store(&store);
    let config = resolve_config(&store, &engine);
    let snapshot = crate::runtime::impl_core::capture_current_snapshot();
    #[cfg(test)]
    b78c_tests::pause_after_snapshot();
    let snapshot_mgr = db
        .runtime
        .get()
        .and_then(|w| w.upgrade())
        .map(|rt| rt.snapshot_manager().clone());

    // Reference / Off mode: completely bypass adaptive regions with 0 slots
    // and 0 shadow checks.
    if config.mode == AdaptiveRegionMode::Off {
        let Some(raw) = raw_window_scan(&manager, req, snapshot.as_ref())? else {
            return Ok(None);
        };
        return Ok(Some(AdaptiveWindowOutcome {
            value: raw,
            window: [req.start_ns, req.end_ns],
            served: "raw",
            shadow: None,
            fallback: false,
            source_revision_confirmed: true,
            slots: 0,
            bytes: 0,
        }));
    }

    // Strict fail-closed eligibility gate.
    if !eligibility_check(db, req, &config) {
        inc(&engine.counters.fallbacks, &GLOBAL_COUNTERS.fallbacks);
        let Some(raw) = raw_window_scan(&manager, req, snapshot.as_ref())? else {
            return Ok(None);
        };
        let mut st = engine.state.lock();
        let outcome = AdaptiveWindowOutcome {
            value: raw,
            window: [req.start_ns, req.end_ns],
            served: "raw",
            shadow: None,
            fallback: true,
            source_revision_confirmed: false,
            slots: st.slots.len(),
            bytes: st.bytes_used,
        };
        st.last_query = Some(outcome.clone());
        return Ok(Some(outcome));
    }

    let key = RegionKey {
        table: req.table.clone(),
        manager_ptr: Arc::as_ptr(&manager) as usize,
        tenant: req.tenant.clone(),
        ts_column: req.ts_column.clone(),
        series_column: req.series_column.clone(),
        series_value: req.series_value.clone(),
        value_column: req.value_column.clone(),
        kind: req.kind,
    };
    let decomp = decompose_window(req.start_ns, req.end_ns);

    // Step 1: Under short lock, observe tick + check whether a cached slot
    // already exists or whether this observation satisfies 3-of-8 admission.
    // All series visited within the same moving window `[start_ns, end_ns)`
    // share the same step tick; advancing the window (or re-querying the same
    // region within the same window) advances the step tick by 1.
    // Remove the cached slot temporarily so we NEVER hold the mutex during
    // source scans!
    inc(&engine.counters.observations, &GLOBAL_COUNTERS.observations);
    let (tick, existing_slot, admitted_now) = {
        let mut st = engine.state.lock();
        let win = (req.start_ns, req.end_ns);
        let already_observed_this_tick = st
            .observers
            .get(&key)
            .is_some_and(|obs| obs.last_tick == st.tick && st.tick > 0);
        if st.tick == 0 || st.last_window != Some(win) || already_observed_this_tick {
            st.tick = st.tick.saturating_add(1);
            st.last_window = Some(win);
        }
        let tick = st.tick;
        st.evict_for_budget(config.slots, config.bytes_cap, &engine.counters);
        let obs = st.observers.entry(key.clone()).or_default();
        let qualified = obs.observe_and_check(tick);
        st.enforce_observer_cap();

        let existing = st.slots.remove(&key).filter(|region| {
            region
                .manager_weak
                .upgrade()
                .is_some_and(|m| Arc::ptr_eq(&m, &manager))
        });
        st.recompute_bytes();
        let existing_is_none = existing.is_none();
        (
            tick,
            existing,
            existing_is_none && qualified && config.slots > 0,
        )
    };

    // Step 2: Outside any lock, evaluate candidate (sync existing OR build
    // newly admitted region).
    let mut candidate_region: Option<CachedRegion> = None;
    let mut candidate_value: Option<AdaptiveWindowValue> = None;
    let mut used_fallback = false;
    let mut revision_confirmed = true;

    // Another reader can publish a newer slot after our snapshot, leaving
    // no suffix to inspect. Check after taking the slot, outside the engine
    // lock. Reserved autocommit IDs can be issued below the snapshot's xid.
    let stale_snapshot = existing_slot.is_some()
        && snapshot.as_ref().is_some_and(|ctx| {
            ctx.manager.peek_next_xid().saturating_sub(1) > ctx.snapshot.xid
                || ctx.manager.snapshot_hides_writers(&ctx.snapshot)
        });
    if stale_snapshot {
        candidate_region = existing_slot;
        used_fallback = true;
        revision_confirmed = false;
    } else if let Some(mut region) = existing_slot {
        region.last_used_tick = tick;
        match sync_and_evaluate_region(
            db,
            &store,
            &mut region,
            &manager,
            req,
            decomp,
            snapshot.as_ref(),
            snapshot_mgr.as_deref(),
            &engine.counters,
        )? {
            Some(val) => {
                candidate_value = Some(val);
                candidate_region = Some(region);
            }
            None => {
                // Revision/journal uncertain or backing rotated: rebuild
                // cleanly once before falling back.
                if let Some(built) = build_region_from_source(
                    &store,
                    &manager,
                    req,
                    decomp,
                    tick,
                    snapshot.as_ref(),
                    snapshot_mgr.as_deref(),
                )? {
                    if let Some(val) = combine_window(&built.region, req, decomp)? {
                        candidate_value = Some(val);
                        candidate_region = Some(built.region);
                    } else {
                        used_fallback = true;
                        revision_confirmed = false;
                    }
                } else {
                    used_fallback = true;
                    revision_confirmed = false;
                }
            }
        }
    } else if admitted_now {
        if let Some(built) = build_region_from_source(
            &store,
            &manager,
            req,
            decomp,
            tick,
            snapshot.as_ref(),
            snapshot_mgr.as_deref(),
        )? {
            let hll_sparse_blocked = matches!(req.kind, AdaptiveWindowKind::DenseHll { .. })
                && built.full_minute_rows < config.hll_min_rows;
            if hll_sparse_blocked {
                inc(
                    &engine.counters.hll_sparse_skips,
                    &GLOBAL_COUNTERS.hll_sparse_skips,
                );
            } else if built.region.estimated_bytes() <= config.bytes_cap {
                if let Some(val) = combine_window(&built.region, req, decomp)? {
                    inc(&engine.counters.admissions, &GLOBAL_COUNTERS.admissions);
                    candidate_value = Some(val);
                    candidate_region = Some(built.region);
                }
            }
        } else {
            used_fallback = true;
            revision_confirmed = false;
        }
    }

    // Step 3: Re-insert cached region under short lock and enforce strict
    // slot + byte budgets.
    let (active_slots, bytes_used) = {
        let mut st = engine.state.lock();
        if let Some(region) = candidate_region {
            if region.estimated_bytes() <= config.bytes_cap && config.slots > 0 {
                st.slots.insert(key, region);
                st.recompute_bytes();
                st.evict_for_budget(config.slots, config.bytes_cap, &engine.counters);
            }
        }
        (st.slots.len(), st.bytes_used)
    };

    // Step 4: Finalize according to `Shadow` vs `OptIn`.
    let outcome = match config.mode {
        AdaptiveRegionMode::Off => unreachable!(),
        AdaptiveRegionMode::Shadow => {
            let Some(raw) = raw_window_scan(&manager, req, snapshot.as_ref())? else {
                return Ok(None);
            };
            if let Some(ref shadow_val) = candidate_value {
                inc(
                    &engine.counters.shadow_checks,
                    &GLOBAL_COUNTERS.shadow_checks,
                );
                if *shadow_val != raw {
                    inc(
                        &engine.counters.shadow_divergences,
                        &GLOBAL_COUNTERS.shadow_divergences,
                    );
                }
            }
            if used_fallback {
                inc(&engine.counters.fallbacks, &GLOBAL_COUNTERS.fallbacks);
            }
            AdaptiveWindowOutcome {
                value: raw,
                window: [req.start_ns, req.end_ns],
                served: "raw",
                shadow: candidate_value,
                fallback: used_fallback,
                source_revision_confirmed: revision_confirmed,
                slots: active_slots,
                bytes: bytes_used,
            }
        }
        AdaptiveRegionMode::OptIn => {
            if let Some(val) = candidate_value {
                inc(&engine.counters.hits, &GLOBAL_COUNTERS.hits);
                if matches!(req.kind, AdaptiveWindowKind::DenseHll { .. }) {
                    inc(&engine.counters.hll_hits, &GLOBAL_COUNTERS.hll_hits);
                }
                AdaptiveWindowOutcome {
                    value: val,
                    window: [req.start_ns, req.end_ns],
                    served: "candidate",
                    shadow: None,
                    fallback: false,
                    source_revision_confirmed: true,
                    slots: active_slots,
                    bytes: bytes_used,
                }
            } else {
                if used_fallback {
                    inc(&engine.counters.fallbacks, &GLOBAL_COUNTERS.fallbacks);
                }
                let Some(raw) = raw_window_scan(&manager, req, snapshot.as_ref())? else {
                    return Ok(None);
                };
                AdaptiveWindowOutcome {
                    value: raw,
                    window: [req.start_ns, req.end_ns],
                    served: "raw",
                    shadow: None,
                    fallback: used_fallback,
                    source_revision_confirmed: revision_confirmed,
                    slots: active_slots,
                    bytes: bytes_used,
                }
            }
        }
    };

    engine.state.lock().last_query = Some(outcome.clone());
    Ok(Some(outcome))
}

/// Encode a byte slice as lowercase hexadecimal without external crate dependencies.
pub fn encode_hex_lower(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

/// Evaluate a storage `HyperLogLog` merge + bit-trick finalizer probe across
/// two unsigned integer streams (`B-78b`), returning precision, estimate,
/// lowercase hex raw registers, and BLAKE3 register digest.
pub fn evaluate_hll_merge_probe(
    a_items: &[u64],
    b_items: &[u64],
    precision: u8,
) -> Option<crate::serde_json::Value> {
    let mut a = HyperLogLog::with_precision(precision)?;
    let mut b = HyperLogLog::with_precision(precision)?;
    for &item in a_items {
        a.add_u64_decimal(item);
    }
    for &item in b_items {
        b.add_u64_decimal(item);
    }
    a.merge(&b);
    let estimate = a.count();
    let digest = a.register_digest_hex();
    let registers_hex = encode_hex_lower(a.as_bytes());
    Some(crate::serde_json::json!({
        "precision": precision,
        "estimate": estimate,
        "digest": digest,
        "registers_hex": registers_hex,
    }))
}

#[cfg(test)]
mod b78c_tests {
    use super::*;
    use crate::api::RedDBOptions;
    use crate::RedDBRuntime;

    fn exec(rt: &RedDBRuntime, sql: &str) -> crate::runtime::RuntimeQueryResult {
        rt.execute_query(sql)
            .unwrap_or_else(|e| panic!("SQL failed: {sql}\nerr: {e}"))
    }

    fn canonical_json(v: crate::serde_json::Value) -> crate::serde_json::Value {
        let s = crate::serde_json::to_string(&v).expect("serialize canonical json");
        crate::serde_json::from_str(&s).expect("parse canonical json")
    }

    fn query_adaptive_json(rt: &RedDBRuntime, sql: &str) -> crate::serde_json::Value {
        let res = exec(rt, sql);
        let text = match res.result.records.first().and_then(|r| r.get("j")) {
            Some(Value::Text(s)) => s.to_string(),
            other => panic!("unexpected adaptive cell: {other:?} for {sql}"),
        };
        crate::serde_json::from_str(&text)
            .unwrap_or_else(|e| panic!("invalid JSON from {sql}: {e}\n{text}"))
    }

    fn configure_adaptive(rt: &RedDBRuntime, mode: &str, hll_enabled: bool, hll_min_rows: u64) {
        exec(rt, &format!("SET CONFIG {CONFIG_MODE_KEY} = '{mode}'"));
        exec(rt, &format!("SET CONFIG {CONFIG_SLOTS_KEY} = 2"));
        exec(rt, &format!("SET CONFIG {CONFIG_BYTES_CAP_KEY} = 4194304"));
        exec(
            rt,
            &format!("SET CONFIG {CONFIG_HLL_ENABLED_KEY} = {hll_enabled}"),
        );
        exec(
            rt,
            &format!("SET CONFIG {CONFIG_HLL_MIN_ROWS_KEY} = {hll_min_rows}"),
        );
        exec(rt, "SELECT TS_ADAPTIVE_RESET() AS j");
    }

    use std::sync::mpsc::{channel, Receiver, Sender};
    use std::time::Duration;

    thread_local! {
        static SNAPSHOT_PAUSE: std::cell::Cell<Option<(Sender<()>, Receiver<()>)>> =
            const { std::cell::Cell::new(None) };
    }

    pub(super) fn pause_after_snapshot() {
        if let Some((ready, resume)) = SNAPSHOT_PAUSE.take() {
            ready.send(()).expect("writer waiting");
            resume
                .recv_timeout(Duration::from_secs(10))
                .expect("writer committed");
        }
    }

    fn race_window(mode: &str, kind: &str, warm: usize, mutation: &str) {
        let rt = RedDBRuntime::in_memory().expect("runtime");
        // Repeated SQL must reach the adaptive engine on every observation.
        exec(&rt, "SET CONFIG runtime.result_cache.enabled = false");
        exec(
            &rt,
            "CREATE TABLE samples (id INT PRIMARY KEY, series INT, ts BIGINT, val INT)",
        );
        exec(&rt, "INSERT INTO samples (id,series,ts,val) VALUES (1,0,61000000000,11),(2,0,121000000000,22)");
        configure_adaptive(&rt, mode, true, 1);
        let query = |end: u64| {
            format!(
                "SELECT TS_ADAPTIVE_WINDOW('samples','ts','series',0,'val',\
                 60000000000,{end},'{kind}',14) AS j"
            )
        };
        let sql = query(135_000_000_000);
        let next = query(165_000_000_000);
        let mut before = query_adaptive_json(&rt, &sql);
        for _ in 1..warm {
            before = query_adaptive_json(&rt, &sql);
        }
        assert_eq!(before["slots"].as_u64(), Some(u64::from(warm == 3)));

        // A real SQL reader retains the old statement snapshot while the writer
        // commits. No sleeps or process-wide hooks shared with unrelated tests.
        let paused = std::thread::scope(|scope| {
            let (ready, wait) = channel();
            let (resume, committed) = channel();
            let reader = scope.spawn(|| {
                SNAPSHOT_PAUSE.set(Some((ready, committed)));
                query_adaptive_json(&rt, &sql)
            });
            wait.recv_timeout(Duration::from_secs(10))
                .expect("reader took snapshot");
            match mutation {
                "ttl" => rt.db().set_collection_default_ttl_ms("samples", 60_000),
                "newer reader" => {
                    exec(&rt, APPEND);
                    let advanced = query_adaptive_json(&rt, &sql);
                    assert_eq!(advanced["served"].as_str(), Some("candidate"));
                    assert_eq!(advanced["value"]["n"].as_u64(), Some(3));
                }
                sql => {
                    exec(&rt, sql);
                }
            }
            resume.send(()).expect("resume reader");
            reader.join().expect("reader completed")
        });
        let fresh = query_adaptive_json(&rt, &next);
        let repeated = query_adaptive_json(&rt, &next);
        configure_adaptive(&rt, "off", true, 1);
        let oracle = query_adaptive_json(&rt, &next);
        assert_eq!(
            paused["value"], before["value"],
            "statement snapshot: {mutation}"
        );
        for result in [&fresh, &repeated] {
            assert_eq!(result["value"], oracle["value"], "fresh read: {mutation}");
            if result["shadow"] != crate::serde_json::Value::Null {
                assert_eq!(result["shadow"], oracle["value"], "shadow: {mutation}");
            }
        }
        assert_eq!(paused["served"].as_str(), Some("raw"), "{mutation}");
        assert_eq!(paused["fallback"].as_bool(), Some(true), "{mutation}");
        assert_eq!(paused["shadow"], crate::serde_json::Value::Null);
        assert_eq!(paused["source_revision_confirmed"].as_bool(), Some(false));
        assert_eq!(paused["slots"], before["slots"], "keep the proven cut");
        if mutation == APPEND || mutation == "newer reader" {
            if mode == "shadow" {
                assert_ne!(repeated["shadow"], crate::serde_json::Value::Null);
            } else {
                assert_eq!(repeated["served"].as_str(), Some("candidate"));
            }
        }
        if mutation == "ttl" {
            assert_eq!(repeated["served"].as_str(), Some("raw"));
        }
    }

    const APPEND: &str = "INSERT INTO samples (id,series,ts,val) VALUES (3,0,130000000000,33)";

    #[test]
    fn b142_admission_rejects_invisible_append() {
        race_window("opt_in", "numeric", 2, APPEND);
    }

    #[test]
    fn b142_hit_rejects_invisible_append_and_future_edge() {
        race_window("opt_in", "numeric", 3, APPEND);
        race_window(
            "opt_in",
            "numeric",
            3,
            "INSERT INTO samples (id,series,ts,val) VALUES (3,0,145000000000,33)",
        );
    }

    #[test]
    fn b142_old_reader_cannot_reuse_a_newer_readers_slot() {
        race_window("opt_in", "numeric", 3, "newer reader");
    }

    #[test]
    fn b142_shadow_and_hll_reject_invisible_versions() {
        race_window("shadow", "numeric", 3, APPEND);
        race_window("shadow", "hll", 2, APPEND);
        race_window("opt_in", "hll", 3, APPEND);
    }

    #[test]
    fn b142_update_delete_and_ttl_fail_closed() {
        for mutation in [
            "UPDATE samples SET val = 77 WHERE id = 1",
            "DELETE FROM samples WHERE id = 2",
            "ttl",
        ] {
            race_window("opt_in", "numeric", 3, mutation);
        }
    }

    #[test]
    fn b78c_minute_rollover_zero_destructive_rebuilds_numeric_and_hll() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("b78c_rollover.rdb");
        let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).unwrap();
        exec(
            &rt,
            "CREATE HYPERTABLE panel TIME_COLUMN ts CHUNK_INTERVAL '1m'",
        );

        let t0: u64 = 1_797_721_200_000_000_000; // aligned to 60s
        let step_ns: u64 = 15_000_000_000;
        let window_ns: u64 = 60 * ADAPTIVE_SEGMENT_NS;

        // Seed 60 minutes (1 point every 5s per series = 720 pts/series, 12 pts/min).
        let mut id = 1i64;
        for series in 0..2i64 {
            let mut batch = Vec::new();
            for i in 0..720u64 {
                let ts = t0 + i * 5_000_000_000;
                let val = ((i * 7 + (series as u64) * 13) % 97 + 1) as i64;
                let user_id = ((i * 17 + (series as u64) * 19) % 30011) as i64;
                batch.push(format!("({id},{series},{ts},{val},{user_id})"));
                id += 1;
                if batch.len() == 120 {
                    exec(
                        &rt,
                        &format!(
                            "INSERT INTO panel (id,series,ts,val,user_id) VALUES {}",
                            batch.join(",")
                        ),
                    );
                    batch.clear();
                }
            }
        }

        let db = rt.db();
        let manager = db.store().get_collection("panel").unwrap();

        // Test BOTH Numeric and DenseHll across 12 x 15s steps (3 full minute rollovers).
        for (kind_str, col, hll_on, hll_min) in [
            ("numeric", "val", false, 8192u64),
            ("hll", "user_id", true, 128u64),
        ] {
            configure_adaptive(&rt, "opt_in", hll_on, hll_min);
            let mut next_ts_offset = 3600u64; // seconds after t0

            for step in 0..12u64 {
                let hi = t0 + window_ns + step * step_ns;
                let lo = hi - window_ns;

                // Alternate inserting before vs after the step read to exercise
                // both upcoming-tail capture and just-in-time forward-edge creation.
                if step % 2 == 1 {
                    let mut vals = Vec::new();
                    for series in 0..2i64 {
                        for k in 0..3u64 {
                            let ts = t0 + (next_ts_offset + k * 5) * 1_000_000_000;
                            let val = ((id as u64 * 7 + series as u64 * 13) % 97 + 1) as i64;
                            let uid = ((id as u64 * 17 + series as u64 * 19) % 30011) as i64;
                            vals.push(format!("({id},{series},{ts},{val},{uid})"));
                            id += 1;
                        }
                    }
                    next_ts_offset += 15;
                    exec(
                        &rt,
                        &format!(
                            "INSERT INTO panel (id,series,ts,val,user_id) VALUES {}",
                            vals.join(",")
                        ),
                    );
                }

                for series in 0..2i64 {
                    let sql = format!(
                        "SELECT TS_ADAPTIVE_WINDOW('panel', 'ts', 'series', {series}, '{col}', {lo}, {hi}, '{kind_str}', 14) AS j"
                    );
                    let out = query_adaptive_json(&rt, &sql);
                    if step >= 2 {
                        assert_eq!(
                            out["served"].as_str(),
                            Some("candidate"),
                            "step={step} kind={kind_str}"
                        );
                    }
                    // Compare directly against raw oracle scan.
                    let req = AdaptiveWindowQuery {
                        table: "panel".into(),
                        tenant: None,
                        ts_column: "ts".into(),
                        series_column: Some("series".into()),
                        series_value: Some(SeriesFilterValue::Integer(series)),
                        value_column: col.into(),
                        start_ns: lo,
                        end_ns: hi,
                        kind: if hll_on {
                            AdaptiveWindowKind::DenseHll { precision: 14 }
                        } else {
                            AdaptiveWindowKind::Numeric
                        },
                    };
                    let raw = canonical_json(
                        raw_window_scan(&manager, &req, None)
                            .unwrap()
                            .unwrap()
                            .to_json_value(),
                    );
                    assert_eq!(
                        out["value"], raw,
                        "parity mismatch at step={step} series={series} kind={kind_str}"
                    );
                }

                if step % 2 == 0 {
                    let mut vals = Vec::new();
                    for series in 0..2i64 {
                        for k in 0..3u64 {
                            let ts = t0 + (next_ts_offset + k * 5) * 1_000_000_000;
                            let val = ((id as u64 * 7 + series as u64 * 13) % 97 + 1) as i64;
                            let uid = ((id as u64 * 17 + series as u64 * 19) % 30011) as i64;
                            vals.push(format!("({id},{series},{ts},{val},{uid})"));
                            id += 1;
                        }
                    }
                    next_ts_offset += 15;
                    exec(
                        &rt,
                        &format!(
                            "INSERT INTO panel (id,series,ts,val,user_id) VALUES {}",
                            vals.join(",")
                        ),
                    );
                }
            }

            let stats = stats_snapshot_for_db(&db);
            assert_eq!(
                stats.destructive_rebuilds, 0,
                "kind={kind_str}: minute rollover must NOT trigger destructive_rebuilds"
            );
            assert!(
                stats.suffix_updates > 0,
                "kind={kind_str}: expected O(delta) suffix_updates > 0, got 0"
            );
            assert_eq!(stats.fallbacks, 0, "kind={kind_str}: unexpected fallback");
            assert_eq!(
                stats.hits, 20,
                "kind={kind_str}: expected 10 steps x 2 series hits"
            );
            if hll_on {
                assert_eq!(stats.hll_hits, 20);
            }
        }
    }

    #[test]
    fn b78c_append_only_checkpoint_survives_backing_revision_bump() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("b78c_ckpt.rdb");
        let opts = RedDBOptions::persistent(&path)
            .with_memory_budget(128 * 1024 * 1024)
            .with_bounded_disk_residency(true);
        let rt = RedDBRuntime::with_options(opts).unwrap();
        exec(
            &rt,
            "CREATE HYPERTABLE panel TIME_COLUMN ts CHUNK_INTERVAL '1m'",
        );

        let t0: u64 = 1_797_721_200_000_000_000;
        let step_ns: u64 = 15_000_000_000;
        let window_ns: u64 = 60 * ADAPTIVE_SEGMENT_NS;

        let mut id = 1i64;
        let mut batch = Vec::new();
        for i in 0..360u64 {
            let ts = t0 + i * 10_000_000_000;
            let val = ((i * 11) % 97 + 1) as i64;
            let uid = ((i * 23) % 10007) as i64;
            batch.push(format!("({id},0,{ts},{val},{uid})"));
            id += 1;
        }
        exec(
            &rt,
            &format!(
                "INSERT INTO panel (id,series,ts,val,user_id) VALUES {}",
                batch.join(",")
            ),
        );
        // Initial checkpoint to establish paged backing.
        rt.checkpoint().unwrap();

        let db = rt.db();
        let manager = db.store().get_collection("panel").unwrap();
        assert!(
            manager.has_backing(),
            "expected paged backing after checkpoint"
        );

        configure_adaptive(&rt, "opt_in", true, 100);

        // Admit BOTH numeric and HLL slots over steps 0..3.
        for step in 0..3u64 {
            let hi = t0 + window_ns + step * step_ns;
            let lo = hi - window_ns;
            let out_num = query_adaptive_json(
                &rt,
                &format!("SELECT TS_ADAPTIVE_WINDOW('panel','ts','series',0,'val',{lo},{hi},'numeric',14) AS j"),
            );
            let out_hll = query_adaptive_json(
                &rt,
                &format!("SELECT TS_ADAPTIVE_WINDOW('panel','ts','series',0,'user_id',{lo},{hi},'hll',14) AS j"),
            );
            if step == 2 {
                assert_eq!(out_num["served"].as_str(), Some("candidate"));
                assert_eq!(out_hll["served"].as_str(), Some("candidate"));
            }
        }

        let backing_rev_before = manager.backing_revision();
        let admissions_before = stats_snapshot_for_db(&db).admissions;

        // Append rows across the next minute AND force a checkpoint that bumps `backing_revision`.
        for step in 3..8u64 {
            let mut vals = Vec::new();
            for k in 0..3u64 {
                let ts = t0 + window_ns + (step - 3) * step_ns + k * 5_000_000_000;
                let val = ((id as u64 * 13) % 97 + 1) as i64;
                let uid = ((id as u64 * 29) % 10007) as i64;
                vals.push(format!("({id},0,{ts},{val},{uid})"));
                id += 1;
            }
            exec(
                &rt,
                &format!(
                    "INSERT INTO panel (id,series,ts,val,user_id) VALUES {}",
                    vals.join(",")
                ),
            );
            if step == 4 || step == 6 {
                rt.checkpoint().unwrap();
            }

            let hi = t0 + window_ns + step * step_ns;
            let lo = hi - window_ns;
            for (kind_str, col, kind) in [
                ("numeric", "val", AdaptiveWindowKind::Numeric),
                (
                    "hll",
                    "user_id",
                    AdaptiveWindowKind::DenseHll { precision: 14 },
                ),
            ] {
                let out = query_adaptive_json(
                    &rt,
                    &format!("SELECT TS_ADAPTIVE_WINDOW('panel','ts','series',0,'{col}',{lo},{hi},'{kind_str}',14) AS j"),
                );
                assert_eq!(
                    out["served"].as_str(),
                    Some("candidate"),
                    "step={step} kind={kind_str}"
                );
                let req = AdaptiveWindowQuery {
                    table: "panel".into(),
                    tenant: None,
                    ts_column: "ts".into(),
                    series_column: Some("series".into()),
                    series_value: Some(SeriesFilterValue::Integer(0)),
                    value_column: col.into(),
                    start_ns: lo,
                    end_ns: hi,
                    kind,
                };
                let raw = canonical_json(
                    raw_window_scan(&manager, &req, None)
                        .unwrap()
                        .unwrap()
                        .to_json_value(),
                );
                assert_eq!(
                    out["value"], raw,
                    "parity mismatch post-checkpoint step={step}"
                );
            }
        }

        assert!(
            manager.backing_revision() > backing_rev_before,
            "checkpoint must advance backing_revision"
        );
        let stats = stats_snapshot_for_db(&db);
        assert_eq!(stats.admissions, admissions_before);
        assert_eq!(stats.destructive_rebuilds, 0);
        assert_eq!(stats.fallbacks, 0);
        assert!(stats.suffix_updates > 0);
        assert!(stats.hits >= 12);
    }

    #[test]
    fn b78c_negative_controls_late_arrival_dml_and_open_tx_zero_divergence() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("b78c_neg.rdb");
        let opts = RedDBOptions::persistent(&path)
            .with_memory_budget(128 * 1024 * 1024)
            .with_bounded_disk_residency(true);
        let rt = RedDBRuntime::with_options(opts).unwrap();
        exec(
            &rt,
            "CREATE TABLE mutable_ts (id INT PRIMARY KEY, series INT, ts BIGINT, val INT)",
        );

        let t0: u64 = 1_797_721_200_000_000_000;
        let step_ns: u64 = 15_000_000_000;
        let window_ns: u64 = 60 * ADAPTIVE_SEGMENT_NS;

        let mut id = 1i64;
        let mut batch = Vec::new();
        for i in 0..360u64 {
            let ts = t0 + i * 10_000_000_000;
            let val = ((i * 5) % 89 + 1) as i64;
            batch.push(format!("({id},0,{ts},{val})"));
            id += 1;
        }
        exec(
            &rt,
            &format!(
                "INSERT INTO mutable_ts (id,series,ts,val) VALUES {}",
                batch.join(",")
            ),
        );
        rt.checkpoint().unwrap();

        configure_adaptive(&rt, "opt_in", false, 8192);

        let assert_exact = |lo: u64, hi: u64, label: &str| {
            let out = query_adaptive_json(
                &rt,
                &format!("SELECT TS_ADAPTIVE_WINDOW('mutable_ts','ts','series',0,'val',{lo},{hi},'numeric',14) AS j"),
            );
            let sql_res = exec(
                &rt,
                &format!(
                    "SELECT val FROM mutable_ts WHERE series = 0 AND ts >= {lo} AND ts < {hi}"
                ),
            );
            let mut n = 0i64;
            let mut total = 0i64;
            let mut min_v = i64::MAX;
            let mut max_v = i64::MIN;
            for rec in &sql_res.result.records {
                let v = match rec.get("val") {
                    Some(Value::Integer(v)) | Some(Value::BigInt(v)) => *v,
                    other => panic!("unexpected val={other:?} during {label}"),
                };
                n += 1;
                total += v;
                min_v = min_v.min(v);
                max_v = max_v.max(v);
            }
            assert_eq!(
                out["value"]["n"].as_i64(),
                Some(n),
                "n divergence during {label}"
            );
            assert_eq!(
                out["value"]["total"].as_i64(),
                Some(total),
                "total divergence during {label}"
            );
            assert_eq!(
                out["value"]["minimum"].as_i64(),
                Some(min_v),
                "min divergence during {label}"
            );
            assert_eq!(
                out["value"]["maximum"].as_i64(),
                Some(max_v),
                "max divergence during {label}"
            );
            out
        };

        // Admit slot over 3 steps.
        for step in 0..3u64 {
            let hi = t0 + window_ns + step * step_ns;
            let out = assert_exact(hi - window_ns, hi, "admission");
            if step == 2 {
                assert_eq!(out["served"].as_str(), Some("candidate"));
            }
        }

        // (a) Late arrival into a historical full minute + into left edge minute.
        let late_ts_full = t0 + 10 * ADAPTIVE_SEGMENT_NS + 5_000_000_000;
        let late_ts_edge = t0 + 35_000_000_000;
        exec(
            &rt,
            &format!(
                "INSERT INTO mutable_ts (id,series,ts,val) VALUES ({id},0,{late_ts_full},777),({},0,{late_ts_edge},888)",
                id + 1
            ),
        );
        id += 2;
        let hi3 = t0 + window_ns + 3 * step_ns;
        assert_exact(hi3 - window_ns, hi3, "late_arrival_before_rollover");

        // (b) Destructive UPDATE + DELETE on mutable table, then checkpoint (backing_revision bump).
        exec(&rt, "UPDATE mutable_ts SET val = 999 WHERE id = 150");
        exec(&rt, "DELETE FROM mutable_ts WHERE id = 151");
        let hi4 = t0 + window_ns + 4 * step_ns;
        assert_exact(hi4 - window_ns, hi4, "after_update_delete");

        // Checkpoint on mutable table MUST NOT assume append-only survival; exact parity required.
        rt.checkpoint().unwrap();
        exec(&rt, "UPDATE mutable_ts SET val = 555 WHERE id = 160");
        rt.checkpoint().unwrap();
        let hi5 = t0 + window_ns + 5 * step_ns;
        assert_exact(hi5 - window_ns, hi5, "after_mutable_checkpoint_update");

        // (c) Open explicit transaction with uncommitted INSERT + ROLLBACK.
        exec(&rt, "BEGIN");
        let tx_ts = t0 + 20 * ADAPTIVE_SEGMENT_NS + 1_000_000_000;
        exec(
            &rt,
            &format!("INSERT INTO mutable_ts (id,series,ts,val) VALUES ({id},0,{tx_ts},12345)"),
        );
        // Inside open tx, eligibility_check fails closed to raw (seeing own tx write).
        let hi6 = t0 + window_ns + 6 * step_ns;
        let in_tx_out = query_adaptive_json(
            &rt,
            &format!("SELECT TS_ADAPTIVE_WINDOW('mutable_ts','ts','series',0,'val',{}, {hi6}, 'numeric', 14) AS j", hi6 - window_ns),
        );
        assert_eq!(in_tx_out["served"].as_str(), Some("raw"));
        assert_eq!(in_tx_out["fallback"].as_bool(), Some(true));
        exec(&rt, "ROLLBACK");

        // After ROLLBACK, cached region must NOT contain the rolled-back row.
        assert_exact(hi6 - window_ns, hi6, "after_rollback");
    }

    #[test]
    fn b116_ts_adaptive_window_preserves_numeric_looking_text_keys_literal_param_and_modes() {
        use crate::runtime::query_request::{
            ParamValue, PreparedRegistry, QueryRequest, QueryRequestExecutor,
        };

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("b116_numeric_text.rdb");
        let opts = RedDBOptions::persistent(&path)
            .with_memory_budget(128 * 1024 * 1024)
            .with_bounded_disk_residency(true);
        let rt = RedDBRuntime::with_options(opts).unwrap();
        exec(&rt, "SET CONFIG runtime.result_cache.enabled = false");

        // 1. Native CREATE TIMESERIES + 2. TEXT TABLE + 3. INT control TABLE
        exec(&rt, "CREATE TIMESERIES b116_ts");
        exec(
            &rt,
            "CREATE TABLE b116_text_tbl (id INT PRIMARY KEY, series TEXT, ts BIGINT, val INT)",
        );
        exec(
            &rt,
            "CREATE TABLE b116_int_tbl (id INT PRIMARY KEY, series INT, ts BIGINT, val INT)",
        );

        let t0: u64 = 1_797_721_200_000_000_000;
        let step_ns: u64 = 15_000_000_000;
        let window_ns: u64 = 60 * ADAPTIVE_SEGMENT_NS;

        // Distinct per-key multipliers so any coercion ('0' vs '00' vs '01' vs '1') is immediately caught.
        let text_series: [(&str, i64); 5] =
            [("0", 11), ("00", 23), ("01", 37), ("1", 53), ("dev0", 71)];

        let mut text_id = 1i64;
        for (series, mult) in text_series {
            let mut text_rows = Vec::new();
            for i in 0..80u64 {
                let ts = t0 + i * 45_000_000_000;
                let val = mult + (i as i64 % 5);
                // Seed native TIMESERIES (include a distracting tag metric='1' on key 'dev0'
                // to verify an integer `1` on metric never accidentally matches ts.tags["metric"]!)
                let ts_sql = if series == "dev0" {
                    format!(
                        "INSERT INTO b116_ts (metric, timestamp, value, tags) VALUES ('{series}', {ts}, {val}, {{\"metric\": \"1\"}})"
                    )
                } else {
                    format!(
                        "INSERT INTO b116_ts (metric, timestamp, value) VALUES ('{series}', {ts}, {val})"
                    )
                };
                exec(&rt, &ts_sql);
                text_rows.push(format!("({text_id}, '{series}', {ts}, {val})"));
                text_id += 1;
            }
            exec(
                &rt,
                &format!(
                    "INSERT INTO b116_text_tbl (id, series, ts, val) VALUES {}",
                    text_rows.join(",")
                ),
            );
        }

        let mut int_id = 1i64;
        for (series, mult) in [(0i64, 101i64), (1i64, 211i64)] {
            let mut int_rows = Vec::new();
            for i in 0..80u64 {
                let ts = t0 + i * 45_000_000_000;
                let val = mult + (i as i64 % 7);
                int_rows.push(format!("({int_id}, {series}, {ts}, {val})"));
                int_id += 1;
            }
            exec(
                &rt,
                &format!(
                    "INSERT INTO b116_int_tbl (id, series, ts, val) VALUES {}",
                    int_rows.join(",")
                ),
            );
        }

        let sql_oracle_text = |table: &str,
                               ts_col: &str,
                               s_col: &str,
                               key: &str,
                               v_col: &str,
                               lo: u64,
                               hi: u64|
         -> (i64, i64) {
            let res = exec(
                &rt,
                &format!(
                    "SELECT COUNT(*) AS n, SUM({v_col}) AS total FROM {table} WHERE {s_col} = '{key}' AND {ts_col} >= {lo} AND {ts_col} < {hi}"
                ),
            );
            let rec = &res.result.records[0];
            let n = match rec.get("n") {
                Some(Value::Integer(v)) => *v,
                other => panic!("unexpected count {other:?}"),
            };
            let total = match rec.get("total") {
                Some(Value::Integer(v)) => *v,
                Some(Value::Float(f)) => *f as i64,
                Some(Value::Null) => 0,
                other => panic!("unexpected sum {other:?}"),
            };
            (n, total)
        };

        let sql_oracle_int = |key: i64, lo: u64, hi: u64| -> (i64, i64) {
            let res = exec(
                &rt,
                &format!(
                    "SELECT COUNT(*) AS n, SUM(val) AS total FROM b116_int_tbl WHERE series = {key} AND ts >= {lo} AND ts < {hi}"
                ),
            );
            let rec = &res.result.records[0];
            let n = match rec.get("n") {
                Some(Value::Integer(v)) => *v,
                other => panic!("unexpected count {other:?}"),
            };
            let total = match rec.get("total") {
                Some(Value::Integer(v)) => *v,
                Some(Value::Float(f)) => *f as i64,
                Some(Value::Null) => 0,
                other => panic!("unexpected sum {other:?}"),
            };
            (n, total)
        };

        let run_param_adaptive =
            |reg: &PreparedRegistry, sql: &str, params: Vec<ParamValue>| -> serde_json::Value {
                let res = QueryRequestExecutor::new(&rt, reg)
                    .execute(QueryRequest::sql(sql, params))
                    .expect("execute param TS_ADAPTIVE_WINDOW");
                match res.result.records[0].get("j") {
                    Some(Value::Text(s)) => serde_json::from_str(s).expect("valid json"),
                    other => panic!("expected json text, got {other:?}"),
                }
            };

        // Verify parity across ALL THREE adaptive modes: off, shadow, opt_in!
        for mode in ["off", "shadow", "opt_in"] {
            exec(&rt, "SELECT TS_ADAPTIVE_RESET()");
            configure_adaptive(&rt, mode, mode != "off", 100);

            let reg = PreparedRegistry::new();
            let param_ts_sql =
                "SELECT TS_ADAPTIVE_WINDOW('b116_ts', 'timestamp', 'metric', $1, 'value', $2, $3, 'numeric', 14) AS j";
            let param_text_sql =
                "SELECT TS_ADAPTIVE_WINDOW('b116_text_tbl', 'ts', 'series', $1, 'val', $2, $3, 'numeric', 14) AS j";
            let param_int_sql =
                "SELECT TS_ADAPTIVE_WINDOW('b116_int_tbl', 'ts', 'series', $1, 'val', $2, $3, 'numeric', 14) AS j";

            // Run 3 sliding steps so `opt_in` admits and serves from cached candidate regions!
            let mut saw_candidate_ts = false;
            let mut saw_candidate_text = false;
            for step in 0..3u64 {
                let hi = t0 + window_ns + step * step_ns;
                let lo = hi - window_ns;

                // Literal & parameterized checks for every numeric-looking TEXT key
                for &(key, _) in &text_series {
                    let (exp_ts_n, exp_ts_sum) =
                        sql_oracle_text("b116_ts", "timestamp", "metric", key, "value", lo, hi);
                    assert!(exp_ts_n > 0, "expected rows for ts key '{key}'");
                    let lit_ts = query_adaptive_json(
                        &rt,
                        &format!(
                            "SELECT TS_ADAPTIVE_WINDOW('b116_ts','timestamp','metric','{key}','value',{lo},{hi},'numeric',14) AS j"
                        ),
                    );
                    assert_eq!(
                        lit_ts["value"]["n"].as_i64(),
                        Some(exp_ts_n),
                        "mode={mode} step={step} ts literal n mismatch for '{key}'"
                    );
                    assert_eq!(
                        lit_ts["value"]["total"]
                            .as_f64()
                            .map(|v| v as i64)
                            .or_else(|| lit_ts["value"]["total"].as_i64()),
                        Some(exp_ts_sum),
                        "mode={mode} step={step} ts literal sum mismatch for '{key}'"
                    );
                    if mode == "opt_in" && lit_ts["served"].as_str() == Some("candidate") {
                        saw_candidate_ts = true;
                    }

                    let (exp_txt_n, exp_txt_sum) =
                        sql_oracle_text("b116_text_tbl", "ts", "series", key, "val", lo, hi);
                    assert_eq!((exp_txt_n, exp_txt_sum), (exp_ts_n, exp_ts_sum));
                    let lit_txt = query_adaptive_json(
                        &rt,
                        &format!(
                            "SELECT TS_ADAPTIVE_WINDOW('b116_text_tbl','ts','series','{key}','val',{lo},{hi},'numeric',14) AS j"
                        ),
                    );
                    assert_eq!(
                        lit_txt["value"]["n"].as_i64(),
                        Some(exp_txt_n),
                        "mode={mode} step={step} text_tbl literal n mismatch for '{key}'"
                    );
                    assert_eq!(
                        lit_txt["value"]["total"].as_i64(),
                        Some(exp_txt_sum),
                        "mode={mode} step={step} text_tbl literal sum mismatch for '{key}'"
                    );
                    if mode == "opt_in" && lit_txt["served"].as_str() == Some("candidate") {
                        saw_candidate_text = true;
                    }
                }

                // Reused prepared plan alternating `'01'` -> `'1'` -> `1` -> `'0'` -> `'00'` -> `'dev0'`!
                for key in ["01", "1", "0", "00", "dev0"] {
                    let (exp_n, exp_sum) =
                        sql_oracle_text("b116_ts", "timestamp", "metric", key, "value", lo, hi);
                    let p_ts = run_param_adaptive(
                        &reg,
                        param_ts_sql,
                        vec![
                            ParamValue::Text(key.to_string()),
                            ParamValue::Int64(lo as i64),
                            ParamValue::Int64(hi as i64),
                        ],
                    );
                    assert_eq!(
                        p_ts["value"]["n"].as_i64(),
                        Some(exp_n),
                        "param ts '{key}' mode={mode}"
                    );
                    assert_eq!(
                        p_ts["value"]["total"]
                            .as_f64()
                            .map(|v| v as i64)
                            .or_else(|| p_ts["value"]["total"].as_i64()),
                        Some(exp_sum),
                        "param ts sum '{key}' mode={mode}"
                    );

                    let p_txt = run_param_adaptive(
                        &reg,
                        param_text_sql,
                        vec![
                            ParamValue::Text(key.to_string()),
                            ParamValue::Int64(lo as i64),
                            ParamValue::Int64(hi as i64),
                        ],
                    );
                    assert_eq!(
                        p_txt["value"]["n"].as_i64(),
                        Some(exp_n),
                        "param text_tbl '{key}' mode={mode}"
                    );
                    assert_eq!(
                        p_txt["value"]["total"].as_i64(),
                        Some(exp_sum),
                        "param text_tbl sum '{key}' mode={mode}"
                    );
                }

                // Explicit integer `1` on TEXT table & native TIMESERIES `metric` MUST NOT coerce or fall into ts.tags["metric"]!
                let p_ts_int = run_param_adaptive(
                    &reg,
                    param_ts_sql,
                    vec![
                        ParamValue::Int64(1),
                        ParamValue::Int64(lo as i64),
                        ParamValue::Int64(hi as i64),
                    ],
                );
                assert_eq!(
                    p_ts_int["value"]["n"].as_i64(),
                    Some(0),
                    "integer 1 on native TIMESERIES metric must not match text '1' or tags['metric'] (mode={mode})"
                );
                let lit_ts_int = query_adaptive_json(
                    &rt,
                    &format!(
                        "SELECT TS_ADAPTIVE_WINDOW('b116_ts','timestamp','metric',1,'value',{lo},{hi},'numeric',14) AS j"
                    ),
                );
                assert_eq!(lit_ts_int["value"]["n"].as_i64(), Some(0));

                let p_txt_int = run_param_adaptive(
                    &reg,
                    param_text_sql,
                    vec![
                        ParamValue::Int64(1),
                        ParamValue::Int64(lo as i64),
                        ParamValue::Int64(hi as i64),
                    ],
                );
                assert_eq!(
                    p_txt_int["value"]["n"].as_i64(),
                    Some(0),
                    "integer 1 on TEXT column must not match '1' (mode={mode})"
                );

                // Control INT table: integer 0 and 1 MUST still match exact SQL oracle, while text '1' returns 0!
                for int_key in [0i64, 1i64] {
                    let (exp_n, exp_sum) = sql_oracle_int(int_key, lo, hi);
                    assert!(exp_n > 0);
                    let lit_int = query_adaptive_json(
                        &rt,
                        &format!(
                            "SELECT TS_ADAPTIVE_WINDOW('b116_int_tbl','ts','series',{int_key},'val',{lo},{hi},'numeric',14) AS j"
                        ),
                    );
                    assert_eq!(lit_int["value"]["n"].as_i64(), Some(exp_n));
                    assert_eq!(lit_int["value"]["total"].as_i64(), Some(exp_sum));

                    let p_int = run_param_adaptive(
                        &reg,
                        param_int_sql,
                        vec![
                            ParamValue::Int64(int_key),
                            ParamValue::Int64(lo as i64),
                            ParamValue::Int64(hi as i64),
                        ],
                    );
                    assert_eq!(p_int["value"]["n"].as_i64(), Some(exp_n));
                    assert_eq!(p_int["value"]["total"].as_i64(), Some(exp_sum));
                }
                let p_int_text = run_param_adaptive(
                    &reg,
                    param_int_sql,
                    vec![
                        ParamValue::Text("1".to_string()),
                        ParamValue::Int64(lo as i64),
                        ParamValue::Int64(hi as i64),
                    ],
                );
                assert_eq!(
                    p_int_text["value"]["n"].as_i64(),
                    Some(0),
                    "text '1' on INT column must not match integer 1 (mode={mode})"
                );
            }

            if mode == "opt_in" {
                // Run 3 consecutive sliding steps per series so the 3-of-8 / recency-2
                // observer admits BOTH native TIMESERIES and TEXT TABLE candidate regions
                // for numeric-looking text keys (`'01'` and `'1'`) and serves exact parity!
                exec(&rt, "SELECT TS_ADAPTIVE_RESET()");
                exec(
                    &rt,
                    "SET CONFIG runtime.timeseries.adaptive_regions.slots = 8",
                );
                for key in ["01", "1"] {
                    for step in 0..3u64 {
                        let hi = t0 + window_ns + step * step_ns;
                        let lo = hi - window_ns;
                        let (exp_n, exp_sum) =
                            sql_oracle_text("b116_ts", "timestamp", "metric", key, "value", lo, hi);
                        let out = query_adaptive_json(
                            &rt,
                            &format!(
                                "SELECT TS_ADAPTIVE_WINDOW('b116_ts','timestamp','metric','{key}','value',{lo},{hi},'numeric',14) AS j"
                            ),
                        );
                        assert_eq!(out["value"]["n"].as_i64(), Some(exp_n));
                        assert_eq!(
                            out["value"]["total"]
                                .as_f64()
                                .map(|v| v as i64)
                                .or_else(|| out["value"]["total"].as_i64()),
                            Some(exp_sum)
                        );
                        if step == 2 && out["served"].as_str() == Some("candidate") {
                            saw_candidate_ts = true;
                        }
                    }
                    for step in 0..3u64 {
                        let hi = t0 + window_ns + step * step_ns;
                        let lo = hi - window_ns;
                        let (exp_n, exp_sum) =
                            sql_oracle_text("b116_text_tbl", "ts", "series", key, "val", lo, hi);
                        let out = query_adaptive_json(
                            &rt,
                            &format!(
                                "SELECT TS_ADAPTIVE_WINDOW('b116_text_tbl','ts','series','{key}','val',{lo},{hi},'numeric',14) AS j"
                            ),
                        );
                        assert_eq!(out["value"]["n"].as_i64(), Some(exp_n));
                        assert_eq!(out["value"]["total"].as_i64(), Some(exp_sum));
                        if step == 2 && out["served"].as_str() == Some("candidate") {
                            saw_candidate_text = true;
                        }
                    }
                }
                assert!(
                    saw_candidate_ts,
                    "expected opt_in mode to admit and serve candidate region for native TIMESERIES"
                );
                assert!(
                    saw_candidate_text,
                    "expected opt_in mode to admit and serve candidate region for TEXT table"
                );
            }
        }
    }
}
