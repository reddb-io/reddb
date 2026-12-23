//! In-RAM adjunct subtree aggregation summary and bounded repair-on-read ring
//! over existing covering paged BTREE indexes (`B-74a`).
//!
//! Design invariants:
//! - Strictly in-RAM and zero disk bytes: never persisted to `.rdb` or WAL.
//! - Zero automatic index creation: attaches only to existing covering paged
//!   BTREE indexes when explicitly opted in.
//! - Zero inline tree updates on the write path: writes only push `(EntityId)`
//!   into a fixed `1,024`-entry (`8 KiB`) circular ring on `OverlayBtree` and
//!   pass the already-computed `old_key` pre-image on `DELETE`/`UPDATE`.
//! - Repair-on-read coalesces dirty `EntityId`s from the ring outside locks,
//!   invalidates `MIN`/`MAX` strictly on the affected leaf when an extreme is
//!   removed, and fails closed on ring overflow (`> 1,024` revisions),
//!   generation mismatch, high churn, or unsupported key types.
//! - Deferred-row checkpoint invariant: seeding a new generation ALWAYS applies
//!   ALL retained `overlay.touched` rows (including deferred `DELETE`/`UPDATE`
//!   entries with `revision <= cut`).

use std::cmp::Ordering as CmpOrdering;
use std::collections::{BTreeMap, HashMap};
use std::ops::Bound;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::storage::unified::store::secondary_index::SECONDARY_KEY_BYTES_MAX;
use crate::storage::{EntityId, StoreError};
use reddb_engine::storage::page_store::PageStore;
use reddb_engine::storage::secondary_index_read::SecondaryIndexRead;
use reddb_types::Value;

use super::{
    admits_a_key, decode_ordered_group_key, decode_ordered_numeric_at, encoded_prefix_len,
    successor, DecodedOrderedNumeric,
};

/// Fixed circular delta ring capacity on `OverlayBtree` (~8 KiB per active index).
pub(crate) const OVERLAY_DELTA_RING_CAPACITY: usize = 1_024;
/// Default postings per sealed leaf span (~16 KiB B-tree leaf equivalent).
pub(crate) const DEFAULT_SUBTREE_SPAN_CAPACITY: usize = 512;
/// Minimum covered leaf spans required before engaging subtree folding;
/// small ranges (`<= 2` spans) use direct scan without tree overhead.
pub(crate) const MIN_SPANS_FOR_SUBTREE_FOLD: usize = 3;
/// Maximum dirty overlay entries tolerated before failing closed under high churn.
pub(crate) const DEFAULT_MAX_OVERLAY_CHURN: usize = 1_024;

/// Pre-image of a dirty row relative to the immutable published base generation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum BasePriorKey {
    /// Row was freshly inserted in this generation (not present in `base_root`).
    Absent,
    /// Row existed in `base_root` with this exact ordered key.
    Known(Vec<u8>),
    /// Row's base image could not be proven on the write path (e.g. legacy
    /// `remove(id)` without `old_key`, or retained `rev > cut` across a
    /// concurrent checkpoint). Forces fail-closed fallback on incremental repair.
    Unknown,
}

impl BasePriorKey {
    pub(crate) fn heap_bytes(&self) -> usize {
        match self {
            Self::Known(k) => k.len(),
            Self::Absent | Self::Unknown => 0,
        }
    }
}

/// Fixed `1,024`-entry (`8 KiB`) circular ring of modified `EntityId`s indexed
/// by `overlay.revision % 1024` (`B-74f`).
///
/// Allocated lazily on first write so unused indexes pay `0` bytes.
#[derive(Debug, Clone, Default)]
pub(crate) struct OverlayDeltaRing {
    entries: Vec<EntityId>,
    latest_revision: u64,
    /// Earliest revision still safely readable from `entries`. Any caller with
    /// `applied_revision < floor_revision` has overflowed the ring and must
    /// fail closed.
    floor_revision: u64,
}

impl OverlayDeltaRing {
    /// Record `(revision, entity_id)` in O(1) with zero per-write allocation
    /// after initial lazy allocation of the 8 KiB ring.
    #[inline]
    pub(crate) fn record(&mut self, revision: u64, id: EntityId) {
        if self.entries.is_empty() {
            self.entries = vec![EntityId::new(0); OVERLAY_DELTA_RING_CAPACITY];
            self.floor_revision = revision.saturating_sub(1);
        }
        let slot = (revision as usize) & (OVERLAY_DELTA_RING_CAPACITY - 1);
        self.entries[slot] = id;
        self.latest_revision = revision;
        let min_retained = revision.saturating_sub(OVERLAY_DELTA_RING_CAPACITY as u64);
        if min_retained > self.floor_revision {
            self.floor_revision = min_retained;
        }
    }

    /// Return coalesced `EntityId`s modified strictly after `applied_revision`,
    /// or `None` if the ring overflowed or `applied_revision` is inconsistent.
    pub(crate) fn coalesced_ids_since(&self, applied_revision: u64) -> Option<Vec<EntityId>> {
        if self.latest_revision == applied_revision {
            return Some(Vec::new());
        }
        if applied_revision > self.latest_revision {
            return None;
        }
        if self.entries.is_empty() || applied_revision < self.floor_revision {
            return None;
        }
        let delta = self.latest_revision - applied_revision;
        if delta > OVERLAY_DELTA_RING_CAPACITY as u64 {
            return None;
        }
        let mut ids = Vec::with_capacity(delta as usize);
        for rev in (applied_revision + 1)..=self.latest_revision {
            let slot = (rev as usize) & (OVERLAY_DELTA_RING_CAPACITY - 1);
            ids.push(self.entries[slot]);
        }
        ids.sort_unstable();
        ids.dedup();
        Some(ids)
    }

    pub(crate) fn at_revision(revision: u64) -> Self {
        Self {
            entries: Vec::new(),
            latest_revision: revision,
            floor_revision: revision,
        }
    }

    pub(crate) fn memory_bytes(&self) -> usize {
        self.entries.len() * std::mem::size_of::<EntityId>()
    }
}

/// Ordered numeric scalar preserving exact `Value` variant (`Integer`, `BigInt`,
/// `UnsignedInteger`, `Float`).
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) enum NumericOrderedValue {
    Integer(i64),
    BigInt(i64),
    Unsigned(u64),
    Float(f64),
}

impl NumericOrderedValue {
    pub(crate) fn to_value(self) -> Value {
        match self {
            Self::Integer(v) => Value::Integer(v),
            Self::BigInt(v) => Value::BigInt(v),
            Self::Unsigned(v) => Value::UnsignedInteger(v),
            Self::Float(v) => Value::Float(v),
        }
    }

    fn as_f64(self) -> f64 {
        match self {
            Self::Integer(v) | Self::BigInt(v) => v as f64,
            Self::Unsigned(v) => v as f64,
            Self::Float(v) => v,
        }
    }

    fn cmp_numeric(self, other: Self) -> CmpOrdering {
        match (self, other) {
            (Self::Integer(a) | Self::BigInt(a), Self::Integer(b) | Self::BigInt(b)) => a.cmp(&b),
            (Self::Unsigned(a), Self::Unsigned(b)) => a.cmp(&b),
            (Self::Integer(a) | Self::BigInt(a), Self::Unsigned(b)) => {
                if a < 0 {
                    CmpOrdering::Less
                } else {
                    (a as u64).cmp(&b)
                }
            }
            (Self::Unsigned(a), Self::Integer(b) | Self::BigInt(b)) => {
                if b < 0 {
                    CmpOrdering::Greater
                } else {
                    a.cmp(&(b as u64))
                }
            }
            _ => self.as_f64().total_cmp(&other.as_f64()),
        }
    }

    fn eq_numeric(self, other: Self) -> bool {
        self.cmp_numeric(other) == CmpOrdering::Equal
    }
}

/// Exact integer sum (`i128`) or finite float sum (`f64`).
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) enum NumericSum {
    Int(i128),
    Float(f64),
}

impl Default for NumericSum {
    fn default() -> Self {
        Self::Int(0)
    }
}

impl NumericSum {
    pub(crate) fn to_f64(self) -> f64 {
        match self {
            Self::Int(v) => v as f64,
            Self::Float(v) => v,
        }
    }

    pub(crate) fn to_value(self) -> Value {
        match self {
            Self::Int(v) => {
                if let Ok(n) = i64::try_from(v) {
                    Value::Integer(n)
                } else {
                    Value::Float(v as f64)
                }
            }
            Self::Float(v) => Value::Float(v),
        }
    }

    fn add_value(&mut self, value: NumericOrderedValue) -> bool {
        match (*self, value) {
            (Self::Int(acc), NumericOrderedValue::Integer(v) | NumericOrderedValue::BigInt(v)) => {
                let Some(next) = acc.checked_add(i128::from(v)) else {
                    return false;
                };
                *self = Self::Int(next);
                true
            }
            (Self::Int(acc), NumericOrderedValue::Unsigned(v)) => {
                let Some(next) = acc.checked_add(i128::from(v)) else {
                    return false;
                };
                *self = Self::Int(next);
                true
            }
            (Self::Int(acc), NumericOrderedValue::Float(v)) => {
                let next = acc as f64 + v;
                if !next.is_finite() {
                    return false;
                }
                *self = Self::Float(next);
                true
            }
            (Self::Float(acc), other) => {
                let next = acc + other.as_f64();
                if !next.is_finite() {
                    return false;
                }
                *self = Self::Float(next);
                true
            }
        }
    }

    /// Subtract a previously added value. Returns `Some(true)` on exact
    /// subtraction (`Int`), `Some(false)` when float subtraction requires a
    /// targeted leaf-only sum recompute to avoid cancellation drift, or `None`
    /// on overflow.
    fn sub_value(&mut self, value: NumericOrderedValue) -> Option<bool> {
        match (*self, value) {
            (Self::Int(acc), NumericOrderedValue::Integer(v) | NumericOrderedValue::BigInt(v)) => {
                let next = acc.checked_sub(i128::from(v))?;
                *self = Self::Int(next);
                Some(true)
            }
            (Self::Int(acc), NumericOrderedValue::Unsigned(v)) => {
                let next = acc.checked_sub(i128::from(v))?;
                *self = Self::Int(next);
                Some(true)
            }
            (Self::Float(_), _) | (Self::Int(_), NumericOrderedValue::Float(_)) => Some(false),
        }
    }

    fn merge(&mut self, other: Self) -> bool {
        match (*self, other) {
            (Self::Int(a), Self::Int(b)) => {
                let Some(next) = a.checked_add(b) else {
                    return false;
                };
                *self = Self::Int(next);
                true
            }
            (a, b) => {
                let next = a.to_f64() + b.to_f64();
                if !next.is_finite() {
                    return false;
                }
                *self = Self::Float(next);
                true
            }
        }
    }
}

/// Exact numeric aggregation summary over one sealed leaf span or interior subtree.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub(crate) struct NumericSummaryCell {
    pub(crate) count: u64,
    pub(crate) non_null_count: u64,
    pub(crate) sum: NumericSum,
    pub(crate) min: Option<NumericOrderedValue>,
    pub(crate) max: Option<NumericOrderedValue>,
    /// True when an extreme (`min` or `max`) was deleted/replaced in this leaf
    /// or a descendant, requiring targeted leaf-only repair if `MIN`/`MAX` is requested.
    pub(crate) extremes_dirty: bool,
    /// True when a float value was deleted/replaced in this leaf or a descendant,
    /// requiring targeted leaf-only sum recompute if `SUM`/`AVG` is requested.
    pub(crate) sum_dirty: bool,
}

impl NumericSummaryCell {
    fn add_row(&mut self, val: Option<NumericOrderedValue>) -> bool {
        self.count += 1;
        if let Some(v) = val {
            if !self.sum.add_value(v) {
                return false;
            }
            self.non_null_count += 1;
            if !self.extremes_dirty {
                self.min = Some(match self.min {
                    None => v,
                    Some(cur) if v.cmp_numeric(cur) == CmpOrdering::Less => v,
                    Some(cur) => cur,
                });
                self.max = Some(match self.max {
                    None => v,
                    Some(cur) if v.cmp_numeric(cur) == CmpOrdering::Greater => v,
                    Some(cur) => cur,
                });
            }
        }
        true
    }

    fn remove_row(&mut self, val: Option<NumericOrderedValue>) -> bool {
        let Some(next_count) = self.count.checked_sub(1) else {
            return false;
        };
        self.count = next_count;
        if let Some(v) = val {
            let Some(next_nn) = self.non_null_count.checked_sub(1) else {
                return false;
            };
            self.non_null_count = next_nn;
            match self.sum.sub_value(v) {
                None => return false,
                Some(false) => self.sum_dirty = true,
                Some(true) => {}
            }
            if self.non_null_count == 0 {
                self.min = None;
                self.max = None;
                self.extremes_dirty = false;
                self.sum = NumericSum::Int(0);
                self.sum_dirty = false;
            } else if self.min.is_some_and(|cur| v.eq_numeric(cur))
                || self.max.is_some_and(|cur| v.eq_numeric(cur))
            {
                self.extremes_dirty = true;
            }
        }
        true
    }

    fn combine(lhs: &Self, rhs: &Self) -> Option<Self> {
        let count = lhs.count.checked_add(rhs.count)?;
        let non_null_count = lhs.non_null_count.checked_add(rhs.non_null_count)?;
        let sum_dirty = lhs.sum_dirty || rhs.sum_dirty;
        let mut sum = lhs.sum;
        if !sum_dirty && !sum.merge(rhs.sum) {
            return None;
        }
        let extremes_dirty = lhs.extremes_dirty || rhs.extremes_dirty;
        let min = if extremes_dirty {
            None
        } else {
            match (lhs.min, rhs.min) {
                (None, x) | (x, None) => x,
                (Some(a), Some(b)) => Some(if a.cmp_numeric(b) == CmpOrdering::Less {
                    a
                } else {
                    b
                }),
            }
        };
        let max = if extremes_dirty {
            None
        } else {
            match (lhs.max, rhs.max) {
                (None, x) | (x, None) => x,
                (Some(a), Some(b)) => Some(if a.cmp_numeric(b) == CmpOrdering::Greater {
                    a
                } else {
                    b
                }),
            }
        };
        Some(Self {
            count,
            non_null_count,
            sum,
            min,
            max,
            extremes_dirty,
            sum_dirty,
        })
    }

    pub(crate) fn avg(&self) -> Option<f64> {
        (self.non_null_count > 0).then(|| self.sum.to_f64() / self.non_null_count as f64)
    }
}

/// Reason a subtree range aggregation skipped the adjunct summary and fell back
/// cleanly to the standard scan path.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SubtreeFallbackReason {
    SmallGroup,
    GenerationMismatch,
    RingOverflow,
    ChurnGate,
    MissingBasePrior,
    IncompleteCoverage,
    UnsupportedTypeOrOverflow,
    ActiveTransaction,
}

impl SubtreeFallbackReason {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::SmallGroup => "small_group",
            Self::GenerationMismatch => "generation_mismatch",
            Self::RingOverflow => "ring_overflow",
            Self::ChurnGate => "churn_gate",
            Self::MissingBasePrior => "missing_base_prior",
            Self::IncompleteCoverage => "incomplete_coverage",
            Self::UnsupportedTypeOrOverflow => "unsupported_type_or_overflow",
            Self::ActiveTransaction => "active_transaction",
        }
    }
}

/// Per-query execution telemetry proving leaf-skipping and repair behavior.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct SubtreeAggTelemetry {
    pub(crate) leaves_total: usize,
    pub(crate) leaves_visited: usize,
    pub(crate) leaves_skipped: usize,
    pub(crate) repaired_rows: usize,
    pub(crate) repaired_extreme_leaves: usize,
    pub(crate) used_summary: bool,
    pub(crate) fallback_reason: Option<SubtreeFallbackReason>,
}

/// Lock-free process-wide observability counters for opt-in covering BTREE
/// subtree aggregation (`B-74c`).
pub struct SubtreeSummaryCounters {
    pub hits: AtomicU64,
    pub grouped_hits: AtomicU64,
    pub prefix_range_hits: AtomicU64,
    pub interior_leaves_skipped: AtomicU64,
    pub boundary_leaves_visited: AtomicU64,
    pub repaired_rows: AtomicU64,
    pub repaired_extreme_leaves: AtomicU64,
    pub fallback_small_group: AtomicU64,
    pub fallback_generation_mismatch: AtomicU64,
    pub fallback_ring_overflow: AtomicU64,
    pub fallback_churn_gate: AtomicU64,
    pub fallback_missing_base_prior: AtomicU64,
    pub fallback_incomplete_coverage: AtomicU64,
    pub fallback_unsupported_type_or_overflow: AtomicU64,
    pub fallback_active_transaction: AtomicU64,
}

static SUBTREE_SUMMARY_COUNTERS: SubtreeSummaryCounters = SubtreeSummaryCounters {
    hits: AtomicU64::new(0),
    grouped_hits: AtomicU64::new(0),
    prefix_range_hits: AtomicU64::new(0),
    interior_leaves_skipped: AtomicU64::new(0),
    boundary_leaves_visited: AtomicU64::new(0),
    repaired_rows: AtomicU64::new(0),
    repaired_extreme_leaves: AtomicU64::new(0),
    fallback_small_group: AtomicU64::new(0),
    fallback_generation_mismatch: AtomicU64::new(0),
    fallback_ring_overflow: AtomicU64::new(0),
    fallback_churn_gate: AtomicU64::new(0),
    fallback_missing_base_prior: AtomicU64::new(0),
    fallback_incomplete_coverage: AtomicU64::new(0),
    fallback_unsupported_type_or_overflow: AtomicU64::new(0),
    fallback_active_transaction: AtomicU64::new(0),
};

/// Point-in-time snapshot of process-wide covering BTREE subtree summary
/// observability counters (`B-74c`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SubtreeSummaryStatsSnapshot {
    pub hits: u64,
    pub grouped_hits: u64,
    pub prefix_range_hits: u64,
    pub interior_leaves_skipped: u64,
    pub boundary_leaves_visited: u64,
    pub repaired_rows: u64,
    pub repaired_extreme_leaves: u64,
    pub fallback_small_group: u64,
    pub fallback_generation_mismatch: u64,
    pub fallback_ring_overflow: u64,
    pub fallback_churn_gate: u64,
    pub fallback_missing_base_prior: u64,
    pub fallback_incomplete_coverage: u64,
    pub fallback_unsupported_type_or_overflow: u64,
    pub fallback_active_transaction: u64,
}

impl SubtreeSummaryStatsSnapshot {
    /// Returns all fallback counts keyed by stable reason name.
    pub fn fallbacks_by_reason(&self) -> [(&'static str, u64); 8] {
        [
            (
                SubtreeFallbackReason::SmallGroup.as_str(),
                self.fallback_small_group,
            ),
            (
                SubtreeFallbackReason::GenerationMismatch.as_str(),
                self.fallback_generation_mismatch,
            ),
            (
                SubtreeFallbackReason::RingOverflow.as_str(),
                self.fallback_ring_overflow,
            ),
            (
                SubtreeFallbackReason::ChurnGate.as_str(),
                self.fallback_churn_gate,
            ),
            (
                SubtreeFallbackReason::MissingBasePrior.as_str(),
                self.fallback_missing_base_prior,
            ),
            (
                SubtreeFallbackReason::IncompleteCoverage.as_str(),
                self.fallback_incomplete_coverage,
            ),
            (
                SubtreeFallbackReason::UnsupportedTypeOrOverflow.as_str(),
                self.fallback_unsupported_type_or_overflow,
            ),
            (
                SubtreeFallbackReason::ActiveTransaction.as_str(),
                self.fallback_active_transaction,
            ),
        ]
    }

    pub fn total_fallbacks(&self) -> u64 {
        self.fallback_small_group
            + self.fallback_generation_mismatch
            + self.fallback_ring_overflow
            + self.fallback_churn_gate
            + self.fallback_missing_base_prior
            + self.fallback_incomplete_coverage
            + self.fallback_unsupported_type_or_overflow
            + self.fallback_active_transaction
    }
}

/// Capture a lock-free snapshot of covering BTREE subtree summary counters.
pub fn subtree_summary_stats() -> SubtreeSummaryStatsSnapshot {
    SubtreeSummaryStatsSnapshot {
        hits: SUBTREE_SUMMARY_COUNTERS.hits.load(Ordering::Relaxed),
        grouped_hits: SUBTREE_SUMMARY_COUNTERS
            .grouped_hits
            .load(Ordering::Relaxed),
        prefix_range_hits: SUBTREE_SUMMARY_COUNTERS
            .prefix_range_hits
            .load(Ordering::Relaxed),
        interior_leaves_skipped: SUBTREE_SUMMARY_COUNTERS
            .interior_leaves_skipped
            .load(Ordering::Relaxed),
        boundary_leaves_visited: SUBTREE_SUMMARY_COUNTERS
            .boundary_leaves_visited
            .load(Ordering::Relaxed),
        repaired_rows: SUBTREE_SUMMARY_COUNTERS
            .repaired_rows
            .load(Ordering::Relaxed),
        repaired_extreme_leaves: SUBTREE_SUMMARY_COUNTERS
            .repaired_extreme_leaves
            .load(Ordering::Relaxed),
        fallback_small_group: SUBTREE_SUMMARY_COUNTERS
            .fallback_small_group
            .load(Ordering::Relaxed),
        fallback_generation_mismatch: SUBTREE_SUMMARY_COUNTERS
            .fallback_generation_mismatch
            .load(Ordering::Relaxed),
        fallback_ring_overflow: SUBTREE_SUMMARY_COUNTERS
            .fallback_ring_overflow
            .load(Ordering::Relaxed),
        fallback_churn_gate: SUBTREE_SUMMARY_COUNTERS
            .fallback_churn_gate
            .load(Ordering::Relaxed),
        fallback_missing_base_prior: SUBTREE_SUMMARY_COUNTERS
            .fallback_missing_base_prior
            .load(Ordering::Relaxed),
        fallback_incomplete_coverage: SUBTREE_SUMMARY_COUNTERS
            .fallback_incomplete_coverage
            .load(Ordering::Relaxed),
        fallback_unsupported_type_or_overflow: SUBTREE_SUMMARY_COUNTERS
            .fallback_unsupported_type_or_overflow
            .load(Ordering::Relaxed),
        fallback_active_transaction: SUBTREE_SUMMARY_COUNTERS
            .fallback_active_transaction
            .load(Ordering::Relaxed),
    }
}

#[inline]
pub(crate) fn record_subtree_hit(
    is_grouped: bool,
    is_prefix_range: bool,
    telemetry: &SubtreeAggTelemetry,
) {
    SUBTREE_SUMMARY_COUNTERS
        .hits
        .fetch_add(1, Ordering::Relaxed);
    if is_grouped {
        SUBTREE_SUMMARY_COUNTERS
            .grouped_hits
            .fetch_add(1, Ordering::Relaxed);
    }
    if is_prefix_range {
        SUBTREE_SUMMARY_COUNTERS
            .prefix_range_hits
            .fetch_add(1, Ordering::Relaxed);
    }
    SUBTREE_SUMMARY_COUNTERS
        .interior_leaves_skipped
        .fetch_add(telemetry.leaves_skipped as u64, Ordering::Relaxed);
    SUBTREE_SUMMARY_COUNTERS
        .boundary_leaves_visited
        .fetch_add(telemetry.leaves_visited as u64, Ordering::Relaxed);
    SUBTREE_SUMMARY_COUNTERS
        .repaired_rows
        .fetch_add(telemetry.repaired_rows as u64, Ordering::Relaxed);
    SUBTREE_SUMMARY_COUNTERS
        .repaired_extreme_leaves
        .fetch_add(telemetry.repaired_extreme_leaves as u64, Ordering::Relaxed);
}

#[inline]
pub(crate) fn record_subtree_fallback(reason: SubtreeFallbackReason) {
    match reason {
        SubtreeFallbackReason::SmallGroup => {
            SUBTREE_SUMMARY_COUNTERS
                .fallback_small_group
                .fetch_add(1, Ordering::Relaxed);
        }
        SubtreeFallbackReason::GenerationMismatch => {
            SUBTREE_SUMMARY_COUNTERS
                .fallback_generation_mismatch
                .fetch_add(1, Ordering::Relaxed);
        }
        SubtreeFallbackReason::RingOverflow => {
            SUBTREE_SUMMARY_COUNTERS
                .fallback_ring_overflow
                .fetch_add(1, Ordering::Relaxed);
        }
        SubtreeFallbackReason::ChurnGate => {
            SUBTREE_SUMMARY_COUNTERS
                .fallback_churn_gate
                .fetch_add(1, Ordering::Relaxed);
        }
        SubtreeFallbackReason::MissingBasePrior => {
            SUBTREE_SUMMARY_COUNTERS
                .fallback_missing_base_prior
                .fetch_add(1, Ordering::Relaxed);
        }
        SubtreeFallbackReason::IncompleteCoverage => {
            SUBTREE_SUMMARY_COUNTERS
                .fallback_incomplete_coverage
                .fetch_add(1, Ordering::Relaxed);
        }
        SubtreeFallbackReason::UnsupportedTypeOrOverflow => {
            SUBTREE_SUMMARY_COUNTERS
                .fallback_unsupported_type_or_overflow
                .fetch_add(1, Ordering::Relaxed);
        }
        SubtreeFallbackReason::ActiveTransaction => {
            SUBTREE_SUMMARY_COUNTERS
                .fallback_active_transaction
                .fetch_add(1, Ordering::Relaxed);
        }
    }
}

/// Result returned by a range aggregation over an existing covering paged BTREE.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct SubtreeAggResult {
    pub(crate) summary: NumericSummaryCell,
    pub(crate) telemetry: SubtreeAggTelemetry,
}

/// Result returned by a grouped `GROUP BY k` aggregation over an existing
/// covering paged BTREE (`B-74c`).
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct SubtreeGroupedResult {
    pub(crate) groups: Vec<(Value, NumericSummaryCell)>,
    pub(crate) telemetry: SubtreeAggTelemetry,
}

/// Configuration knobs for an adjunct subtree summary instance.
#[derive(Debug, Clone, Copy)]
pub(crate) struct SubtreeSummaryConfig {
    pub(crate) span_capacity: usize,
    pub(crate) max_overlay_churn: usize,
}

impl Default for SubtreeSummaryConfig {
    fn default() -> Self {
        Self {
            span_capacity: DEFAULT_SUBTREE_SPAN_CAPACITY,
            max_overlay_churn: DEFAULT_MAX_OVERLAY_CHURN,
        }
    }
}

#[derive(Debug, Clone)]
struct SealedLeafSpan {
    /// Immutable ordered key bounds of the base postings in this span.
    base_first_key: Vec<u8>,
    base_last_key: Vec<u8>,
    /// Live ordered key bounds (may extend beyond base bounds at span 0 or L-1).
    eff_first_key: Vec<u8>,
    eff_last_key: Vec<u8>,
    /// Current exact summary of base (minus overridden) + `overlay_added` in this span.
    summary: NumericSummaryCell,
    /// Live dirty rows inserted or moved into this span since `base_root`.
    overlay_added: BTreeMap<(Vec<u8>, EntityId), Option<NumericOrderedValue>>,
}

#[derive(Debug, Clone)]
struct AppliedRowOverride {
    /// `Some((span_idx, key, value))` if the row is currently live in the index;
    /// `None` if the row is currently deleted.
    live: Option<(usize, Vec<u8>, Option<NumericOrderedValue>)>,
}

/// Decode the numeric value at column position `agg_col_pos` inside a complete
/// ordered secondary index key.
/// Returns `Ok(None)` for SQL NULL, `Ok(Some(v))` for finite numeric, or
/// `Err(())` for unsupported / malformed / non-finite values.
pub(crate) fn decode_ordered_numeric_column(
    key: &[u8],
    agg_col_pos: usize,
) -> Result<Option<NumericOrderedValue>, ()> {
    let mut at = 0usize;
    for _ in 0..agg_col_pos {
        let step = encoded_prefix_len(key.get(at..).ok_or(())?, 1).ok_or(())?;
        at = at.checked_add(step).ok_or(())?;
    }
    let tag = *key.get(at).ok_or(())?;
    let mut cursor = at;
    let decoded = decode_ordered_numeric_at(key, &mut cursor).ok_or(())?;
    match decoded {
        DecodedOrderedNumeric::Null => Ok(None),
        DecodedOrderedNumeric::Int(v) => {
            if tag == 3 {
                Ok(Some(NumericOrderedValue::BigInt(v)))
            } else {
                Ok(Some(NumericOrderedValue::Integer(v)))
            }
        }
        DecodedOrderedNumeric::UInt(v) => Ok(Some(NumericOrderedValue::Unsigned(v))),
        DecodedOrderedNumeric::Float(v) => Ok(Some(NumericOrderedValue::Float(v))),
    }
}

/// Pure in-RAM adjunct binary segment tree over sealed leaf spans of a single
/// immutable published generation (`generation`, `root_page_id`, `agg_col_pos`).
#[derive(Debug, Clone)]
pub(crate) struct SubtreeSummaryTree {
    generation: u64,
    root_page_id: u32,
    agg_col_pos: usize,
    applied_revision: u64,
    config: SubtreeSummaryConfig,
    leaf_spans: Vec<SealedLeafSpan>,
    /// Iterative binary segment tree (`len = 2 * tree_size`), 1-indexed.
    tree_size: usize,
    nodes: Vec<NumericSummaryCell>,
    /// Tracks every `EntityId` overridden relative to `base_root` in this generation.
    applied_overrides: HashMap<EntityId, AppliedRowOverride>,
}

impl SubtreeSummaryTree {
    pub(crate) fn generation(&self) -> u64 {
        self.generation
    }

    pub(crate) fn root_page_id(&self) -> u32 {
        self.root_page_id
    }

    pub(crate) fn agg_col_pos(&self) -> usize {
        self.agg_col_pos
    }

    pub(crate) fn applied_revision(&self) -> u64 {
        self.applied_revision
    }

    pub(crate) fn span_capacity(&self) -> usize {
        self.config.span_capacity
    }

    pub(crate) fn memory_bytes(&self) -> usize {
        let spans_bytes: usize = self
            .leaf_spans
            .iter()
            .map(|s| {
                std::mem::size_of::<SealedLeafSpan>()
                    + s.base_first_key.len()
                    + s.base_last_key.len()
                    + s.eff_first_key.len()
                    + s.eff_last_key.len()
                    + s.overlay_added
                        .keys()
                        .map(|(k, _)| k.len() + 64)
                        .sum::<usize>()
            })
            .sum();
        let nodes_bytes = self.nodes.len() * std::mem::size_of::<NumericSummaryCell>();
        let overrides_bytes: usize = self
            .applied_overrides
            .values()
            .map(|ov| {
                std::mem::size_of::<(EntityId, AppliedRowOverride)>()
                    + ov.live.as_ref().map_or(0, |(_, k, _)| k.len())
            })
            .sum();
        std::mem::size_of::<Self>() + spans_bytes + nodes_bytes + overrides_bytes
    }

    /// Build a fresh adjunct subtree summary for `(generation, root_page_id)`
    /// by scanning `index` ONCE and seeding ALL retained `touched_seed` rows
    /// (CRITICAL P0 INVARIANT: includes deferred rows with `revision <= cut`!).
    pub(crate) fn build<P: PageStore>(
        index: &SecondaryIndexRead<P>,
        generation: u64,
        agg_col_pos: usize,
        seed_revision: u64,
        touched_seed: &HashMap<EntityId, Option<Vec<u8>>>,
        config: SubtreeSummaryConfig,
    ) -> Result<Option<Self>, StoreError> {
        let span_cap = config.span_capacity.max(1);
        let mut leaf_spans: Vec<SealedLeafSpan> = Vec::new();
        let mut cur_first: Option<Vec<u8>> = None;
        let mut cur_last: Vec<u8> = Vec::new();
        let mut cur_summary = NumericSummaryCell::default();
        let mut cur_raw_postings = 0usize;
        let mut unsupported = false;

        index.try_for_each(|key, eid| {
            if unsupported {
                return Ok(());
            }
            // Never split identical keys across adjacent spans so every base
            // key maps uniquely via `route_span_for_key` (`base_last_key[i] < base_first_key[i+1]`).
            if cur_raw_postings >= span_cap && cur_first.is_some() && key != cur_last.as_slice() {
                let first = cur_first.take().unwrap_or_default();
                let last = std::mem::take(&mut cur_last);
                leaf_spans.push(SealedLeafSpan {
                    eff_first_key: first.clone(),
                    eff_last_key: last.clone(),
                    base_first_key: first,
                    base_last_key: last,
                    summary: cur_summary,
                    overlay_added: BTreeMap::new(),
                });
                cur_summary = NumericSummaryCell::default();
                cur_raw_postings = 0;
            }
            if cur_first.is_none() {
                cur_first = Some(key.to_vec());
            }
            cur_last.clear();
            cur_last.extend_from_slice(key);
            cur_raw_postings += 1;

            // CRITICAL P0 INVARIANT: skip ANY base row present in `touched_seed`
            // (including deferred DELETE/UPDATE rows with `revision <= cut`!).
            if !touched_seed.contains_key(&eid) {
                match decode_ordered_numeric_column(key, agg_col_pos) {
                    Ok(val) => {
                        if !cur_summary.add_row(val) {
                            unsupported = true;
                            return Ok(());
                        }
                    }
                    Err(()) => {
                        unsupported = true;
                        return Ok(());
                    }
                }
            }
            Ok(())
        })?;

        if unsupported {
            return Ok(None);
        }

        if let Some(first) = cur_first.take() {
            leaf_spans.push(SealedLeafSpan {
                eff_first_key: first.clone(),
                eff_last_key: cur_last.clone(),
                base_first_key: first,
                base_last_key: cur_last,
                summary: cur_summary,
                overlay_added: BTreeMap::new(),
            });
        }

        let tree_size = leaf_spans.len().max(1).next_power_of_two();
        let nodes = vec![NumericSummaryCell::default(); tree_size * 2];
        let mut tree = Self {
            generation,
            root_page_id: index.root_page_id(),
            agg_col_pos,
            applied_revision: seed_revision,
            config,
            leaf_spans,
            tree_size,
            nodes,
            applied_overrides: HashMap::with_capacity(touched_seed.len()),
        };

        // Seed ALL retained `touched_seed` rows (both `rev <= cut` deferred
        // rows and `rev > cut` newer rows) into the appropriate spans!
        for (&eid, key_opt) in touched_seed {
            match key_opt {
                None => {
                    tree.applied_overrides
                        .insert(eid, AppliedRowOverride { live: None });
                }
                Some(key) => {
                    let Ok(val) = decode_ordered_numeric_column(key, agg_col_pos) else {
                        return Ok(None);
                    };
                    if tree.leaf_spans.is_empty() {
                        // Empty base tree with live dirty rows: create 1 synthetic span.
                        tree.leaf_spans.push(SealedLeafSpan {
                            base_first_key: key.clone(),
                            base_last_key: key.clone(),
                            eff_first_key: key.clone(),
                            eff_last_key: key.clone(),
                            summary: NumericSummaryCell::default(),
                            overlay_added: BTreeMap::new(),
                        });
                        tree.tree_size = 1;
                        tree.nodes = vec![NumericSummaryCell::default(); 2];
                    }
                    let span_idx = tree.route_span_for_key(key);
                    let span = &mut tree.leaf_spans[span_idx];
                    if key.as_slice() < span.eff_first_key.as_slice() {
                        span.eff_first_key = key.clone();
                    }
                    if key.as_slice() > span.eff_last_key.as_slice() {
                        span.eff_last_key = key.clone();
                    }
                    if !span.summary.add_row(val) {
                        return Ok(None);
                    }
                    span.overlay_added.insert((key.clone(), eid), val);
                    tree.applied_overrides.insert(
                        eid,
                        AppliedRowOverride {
                            live: Some((span_idx, key.clone(), val)),
                        },
                    );
                }
            }
        }

        if !tree.rebuild_interior_nodes() {
            return Ok(None);
        }
        Ok(Some(tree))
    }

    fn rebuild_interior_nodes(&mut self) -> bool {
        for i in 0..self.leaf_spans.len() {
            self.nodes[self.tree_size + i] = self.leaf_spans[i].summary;
        }
        for i in self.leaf_spans.len()..self.tree_size {
            self.nodes[self.tree_size + i] = NumericSummaryCell::default();
        }
        for idx in (1..self.tree_size).rev() {
            let Some(combined) =
                NumericSummaryCell::combine(&self.nodes[idx * 2], &self.nodes[idx * 2 + 1])
            else {
                return false;
            };
            self.nodes[idx] = combined;
        }
        true
    }

    fn update_node_path(&mut self, leaf_idx: usize) -> bool {
        let mut pos = self.tree_size + leaf_idx;
        self.nodes[pos] = self.leaf_spans[leaf_idx].summary;
        while pos > 1 {
            pos >>= 1;
            let Some(combined) =
                NumericSummaryCell::combine(&self.nodes[pos * 2], &self.nodes[pos * 2 + 1])
            else {
                return false;
            };
            self.nodes[pos] = combined;
        }
        true
    }

    /// Deterministically route any ordered key `key` to the unique leaf span
    /// responsible for it:
    /// - span `i` owns `[base_first_key[i], base_first_key[i+1])`
    /// - span `0` absorbs keys `< base_first_key[0]`
    /// - span `L-1` absorbs keys `>= base_first_key[L-1]`
    fn route_span_for_key(&self, key: &[u8]) -> usize {
        debug_assert!(!self.leaf_spans.is_empty());
        let pos = self
            .leaf_spans
            .partition_point(|span| span.base_first_key.as_slice() <= key);
        pos.saturating_sub(1).min(self.leaf_spans.len() - 1)
    }

    /// Apply a coalesced batch of `(entity_id, current_key_opt, base_prior_key)`
    /// captured from `OverlayBtree::delta_ring` + `touched` up to `new_revision`.
    /// Returns `Ok(repaired_count)` or `Err(reason)` if fail-closed fallback is required.
    pub(crate) fn apply_repair_batch(
        &mut self,
        new_revision: u64,
        deltas: &[(EntityId, Option<Vec<u8>>, BasePriorKey)],
    ) -> Result<usize, SubtreeFallbackReason> {
        if new_revision == self.applied_revision {
            return Ok(0);
        }
        if self.leaf_spans.is_empty() {
            return Err(SubtreeFallbackReason::SmallGroup);
        }
        if self.applied_overrides.len() + deltas.len() > self.config.max_overlay_churn * 2 {
            return Err(SubtreeFallbackReason::ChurnGate);
        }

        let mut dirty_leaves: Vec<usize> = Vec::new();
        let mut repaired = 0usize;

        for (eid, new_key_opt, base_prior) in deltas {
            // Step 1: Determine previous state currently folded into `self`.
            let prev_live: Option<(usize, Option<Vec<u8>>, Option<NumericOrderedValue>, bool)> =
                if let Some(existing) = self.applied_overrides.get(eid) {
                    existing
                        .live
                        .as_ref()
                        .map(|(s, k, v)| (*s, Some(k.clone()), *v, true))
                } else {
                    match base_prior {
                        BasePriorKey::Absent => None,
                        BasePriorKey::Known(old_key) => {
                            let val = decode_ordered_numeric_column(old_key, self.agg_col_pos)
                                .map_err(|()| SubtreeFallbackReason::UnsupportedTypeOrOverflow)?;
                            let span_idx = self.route_span_for_key(old_key);
                            Some((span_idx, Some(old_key.clone()), val, false))
                        }
                        BasePriorKey::Unknown => {
                            return Err(SubtreeFallbackReason::MissingBasePrior);
                        }
                    }
                };

            // Step 2: Subtract previous state from its span.
            if let Some((old_span_idx, old_key_opt, old_val, was_in_overlay)) = prev_live {
                let span = &mut self.leaf_spans[old_span_idx];
                if was_in_overlay {
                    if let Some(old_key) = old_key_opt {
                        span.overlay_added.remove(&(old_key, *eid));
                    }
                }
                if !span.summary.remove_row(old_val) {
                    return Err(SubtreeFallbackReason::UnsupportedTypeOrOverflow);
                }
                dirty_leaves.push(old_span_idx);
            }

            // Step 3: Add new state (if live) into its target span.
            let new_override = match new_key_opt {
                None => AppliedRowOverride { live: None },
                Some(new_key) => {
                    let val = decode_ordered_numeric_column(new_key, self.agg_col_pos)
                        .map_err(|()| SubtreeFallbackReason::UnsupportedTypeOrOverflow)?;
                    let span_idx = self.route_span_for_key(new_key);
                    let span = &mut self.leaf_spans[span_idx];
                    if new_key.as_slice() < span.eff_first_key.as_slice() {
                        span.eff_first_key = new_key.clone();
                    }
                    if new_key.as_slice() > span.eff_last_key.as_slice() {
                        span.eff_last_key = new_key.clone();
                    }
                    if !span.summary.add_row(val) {
                        return Err(SubtreeFallbackReason::UnsupportedTypeOrOverflow);
                    }
                    span.overlay_added.insert((new_key.clone(), *eid), val);
                    dirty_leaves.push(span_idx);
                    AppliedRowOverride {
                        live: Some((span_idx, new_key.clone(), val)),
                    }
                }
            };

            self.applied_overrides.insert(*eid, new_override);
            repaired += 1;
        }

        dirty_leaves.sort_unstable();
        dirty_leaves.dedup();
        for leaf_idx in dirty_leaves {
            if !self.update_node_path(leaf_idx) {
                return Err(SubtreeFallbackReason::UnsupportedTypeOrOverflow);
            }
        }
        self.applied_revision = new_revision;
        Ok(repaired)
    }

    /// Targeted single-leaf repair when an extreme `MIN`/`MAX` or float value
    /// was removed from `leaf_idx`. Scans ONLY that one span's base key slice
    /// merged with `span.overlay_added` and updates `O(log L)` ancestors.
    fn repair_single_leaf<P: PageStore>(
        &mut self,
        index: &SecondaryIndexRead<P>,
        leaf_idx: usize,
    ) -> Result<bool, StoreError> {
        let span = &self.leaf_spans[leaf_idx];
        let mut cursor = index.ordered_range(
            Bound::Included(span.base_first_key.as_slice()),
            Bound::Included(span.base_last_key.as_slice()),
        )?;
        let mut scratch = [0u8; SECONDARY_KEY_BYTES_MAX];
        let mut rebuilt = NumericSummaryCell::default();
        while let Some((len, eid)) = cursor.next_posting(&mut scratch)? {
            let key = &scratch[..len];
            // Disambiguate ties across adjacent spans that share a boundary key:
            // route strictly to this span if `route_span_for_key(key) == leaf_idx`
            // or key lies within this span's exact posting range.
            if self.applied_overrides.contains_key(&eid) {
                continue;
            }
            let Ok(val) = decode_ordered_numeric_column(key, self.agg_col_pos) else {
                return Ok(false);
            };
            if !rebuilt.add_row(val) {
                return Ok(false);
            }
        }
        for &val in self.leaf_spans[leaf_idx].overlay_added.values() {
            if !rebuilt.add_row(val) {
                return Ok(false);
            }
        }
        self.leaf_spans[leaf_idx].summary = rebuilt;
        Ok(self.update_node_path(leaf_idx))
    }

    /// Evaluate exact numeric range aggregate over `[lower, upper]` using
    /// `O(log L)` interior subtree nodes and scanning at most `<= 2` boundary
    /// leaf spans!
    pub(crate) fn query_range<P: PageStore>(
        &mut self,
        index: &SecondaryIndexRead<P>,
        lower: Bound<&[u8]>,
        upper: Bound<&[u8]>,
        need_extremes: bool,
        need_sum: bool,
        repaired_rows: usize,
    ) -> Result<Option<SubtreeAggResult>, StoreError> {
        let total_leaves = self.leaf_spans.len();
        if total_leaves == 0 {
            return Ok(Some(SubtreeAggResult {
                summary: NumericSummaryCell::default(),
                telemetry: SubtreeAggTelemetry {
                    leaves_total: 0,
                    used_summary: false,
                    fallback_reason: Some(SubtreeFallbackReason::SmallGroup),
                    repaired_rows,
                    ..Default::default()
                },
            }));
        }

        // Locate candidate span range `[first_span ..= last_span]` via binary search.
        let first_span = match lower {
            Bound::Unbounded => 0,
            Bound::Included(lo) => self
                .leaf_spans
                .partition_point(|s| s.eff_last_key.as_slice() < lo),
            Bound::Excluded(lo) => self
                .leaf_spans
                .partition_point(|s| s.eff_last_key.as_slice() <= lo),
        };
        let last_span_excl = match upper {
            Bound::Unbounded => total_leaves,
            Bound::Included(hi) => self
                .leaf_spans
                .partition_point(|s| s.eff_first_key.as_slice() <= hi),
            Bound::Excluded(hi) => self
                .leaf_spans
                .partition_point(|s| s.eff_first_key.as_slice() < hi),
        };

        if first_span >= last_span_excl {
            return Ok(Some(SubtreeAggResult {
                summary: NumericSummaryCell::default(),
                telemetry: SubtreeAggTelemetry {
                    leaves_total: total_leaves,
                    leaves_visited: 0,
                    leaves_skipped: 0,
                    repaired_rows,
                    repaired_extreme_leaves: 0,
                    used_summary: true,
                    fallback_reason: None,
                },
            }));
        }

        let last_span = last_span_excl - 1;
        let covered_spans = last_span - first_span + 1;

        // Small-group skip: ranges touching `<= 2` leaves use direct scan without
        // subtree summary overhead (`subtree-agg` falsification rule!).
        if covered_spans < MIN_SPANS_FOR_SUBTREE_FOLD {
            let Some(direct) = self.eval_direct_range(index, lower, upper)? else {
                return Ok(None);
            };
            return Ok(Some(SubtreeAggResult {
                summary: direct,
                telemetry: SubtreeAggTelemetry {
                    leaves_total: total_leaves,
                    leaves_visited: covered_spans,
                    leaves_skipped: 0,
                    repaired_rows,
                    repaired_extreme_leaves: 0,
                    used_summary: false,
                    fallback_reason: Some(SubtreeFallbackReason::SmallGroup),
                },
            }));
        }

        // Check whether first_span and last_span are strictly fully covered by
        // `[lower, upper]` (and don't share boundary keys with outside neighbors).
        let left_fully_covered = self.span_fully_above_lower(first_span, lower)
            && self.span_strictly_below_upper(first_span, upper)
            && (first_span == 0
                || self.leaf_spans[first_span - 1].base_last_key
                    < self.leaf_spans[first_span].base_first_key);
        let right_fully_covered = self.span_fully_above_lower(last_span, lower)
            && self.span_strictly_below_upper(last_span, upper)
            && (last_span + 1 == total_leaves
                || self.leaf_spans[last_span].base_last_key
                    < self.leaf_spans[last_span + 1].base_first_key);

        // Determine the strictly-interior span range `[full_lo ..= full_hi]`
        // that can be answered directly from the O(log L) segment tree!
        let mut full_lo = if left_fully_covered {
            first_span
        } else {
            first_span + 1
        };
        let mut full_hi = if right_fully_covered {
            last_span
        } else {
            last_span.saturating_sub(1)
        };

        // Guard against duplicate keys split across the exact boundary between
        // a partial boundary span and its neighbor interior span.
        while !left_fully_covered
            && full_lo <= full_hi
            && self.leaf_spans[full_lo - 1].base_last_key >= self.leaf_spans[full_lo].base_first_key
        {
            full_lo += 1;
        }
        while !right_fully_covered
            && full_lo <= full_hi
            && self.leaf_spans[full_hi].base_last_key >= self.leaf_spans[full_hi + 1].base_first_key
        {
            if full_hi == 0 {
                full_lo = 1;
                break;
            }
            full_hi -= 1;
        }

        if full_lo > full_hi {
            let Some(direct) = self.eval_direct_range(index, lower, upper)? else {
                return Ok(None);
            };
            return Ok(Some(SubtreeAggResult {
                summary: direct,
                telemetry: SubtreeAggTelemetry {
                    leaves_total: total_leaves,
                    leaves_visited: covered_spans,
                    leaves_skipped: 0,
                    repaired_rows,
                    repaired_extreme_leaves: 0,
                    used_summary: false,
                    fallback_reason: Some(SubtreeFallbackReason::SmallGroup),
                },
            }));
        }

        // Targeted leaf-only repair ONLY for interior leaves that actually have
        // dirty extremes (when MIN/MAX is requested) or dirty float sum (when SUM/AVG is requested).
        let mut repaired_extreme_leaves = 0usize;
        if need_extremes || need_sum {
            let mut dirty_interior = Vec::new();
            #[allow(clippy::needless_range_loop)]
            for leaf_idx in full_lo..=full_hi {
                let s = &self.leaf_spans[leaf_idx].summary;
                if (need_extremes && s.extremes_dirty) || (need_sum && s.sum_dirty) {
                    dirty_interior.push(leaf_idx);
                }
            }
            for leaf_idx in dirty_interior {
                // Only repair if this leaf has no duplicate key straddling neighbors.
                let clean_left = leaf_idx == 0
                    || self.leaf_spans[leaf_idx - 1].base_last_key
                        < self.leaf_spans[leaf_idx].base_first_key;
                let clean_right = leaf_idx + 1 == total_leaves
                    || self.leaf_spans[leaf_idx].base_last_key
                        < self.leaf_spans[leaf_idx + 1].base_first_key;
                if !clean_left || !clean_right {
                    return Ok(None);
                }
                if !self.repair_single_leaf(index, leaf_idx)? {
                    return Ok(None);
                }
                repaired_extreme_leaves += 1;
            }
        }

        // 1. Fold all strictly-interior spans `[full_lo ..= full_hi]` in O(log L)!
        let Some(mut acc) = self.fold_tree_range(full_lo, full_hi) else {
            return Ok(None);
        };
        let leaves_skipped = full_hi - full_lo + 1;
        let mut leaves_visited = 0usize;

        // 2. Scan ONLY the partial left boundary range (if any): `[lower, base_first_key[full_lo])`
        if full_lo > first_span {
            let left_upper = Bound::Excluded(self.leaf_spans[full_lo].base_first_key.as_slice());
            if super::admits_a_key(lower, left_upper) {
                let Some(left_part) =
                    self.eval_partial_boundary(index, lower, left_upper, first_span..full_lo)?
                else {
                    return Ok(None);
                };
                let Some(merged) = NumericSummaryCell::combine(&acc, &left_part) else {
                    return Ok(None);
                };
                acc = merged;
                leaves_visited += full_lo - first_span;
            }
        }

        // 3. Scan ONLY the partial right boundary range (if any): `[base_first_key[full_hi + 1], upper]`
        if full_hi < last_span {
            let right_lower =
                Bound::Included(self.leaf_spans[full_hi + 1].base_first_key.as_slice());
            if super::admits_a_key(right_lower, upper) {
                let Some(right_part) = self.eval_partial_boundary(
                    index,
                    right_lower,
                    upper,
                    (full_hi + 1)..=last_span,
                )?
                else {
                    return Ok(None);
                };
                let Some(merged) = NumericSummaryCell::combine(&acc, &right_part) else {
                    return Ok(None);
                };
                acc = merged;
                leaves_visited += last_span - full_hi;
            }
        }

        Ok(Some(SubtreeAggResult {
            summary: acc,
            telemetry: SubtreeAggTelemetry {
                leaves_total: total_leaves,
                leaves_visited,
                leaves_skipped,
                repaired_rows,
                repaired_extreme_leaves,
                used_summary: true,
                fallback_reason: None,
            },
        }))
    }

    fn span_fully_above_lower(&self, idx: usize, lower: Bound<&[u8]>) -> bool {
        let first = self.leaf_spans[idx].eff_first_key.as_slice();
        match lower {
            Bound::Unbounded => true,
            Bound::Included(lo) => first >= lo,
            Bound::Excluded(lo) => first > lo,
        }
    }

    fn span_strictly_below_upper(&self, idx: usize, upper: Bound<&[u8]>) -> bool {
        let last = self.leaf_spans[idx].eff_last_key.as_slice();
        match upper {
            Bound::Unbounded => true,
            Bound::Included(hi) => last <= hi,
            Bound::Excluded(hi) => last < hi,
        }
    }

    /// Standard iterative segment-tree range fold over inclusive `[left, right]` in `O(log L)`.
    fn fold_tree_range(&self, left: usize, right: usize) -> Option<NumericSummaryCell> {
        let mut l = left + self.tree_size;
        let mut r = right + self.tree_size;
        let mut acc = NumericSummaryCell::default();
        while l <= r {
            if (l & 1) == 1 {
                acc = NumericSummaryCell::combine(&acc, &self.nodes[l])?;
                l += 1;
            }
            if (r & 1) == 0 {
                acc = NumericSummaryCell::combine(&acc, &self.nodes[r])?;
                if r == 0 {
                    break;
                }
                r -= 1;
            }
            l >>= 1;
            r >>= 1;
        }
        Some(acc)
    }

    fn eval_partial_boundary<P: PageStore>(
        &self,
        index: &SecondaryIndexRead<P>,
        lower: Bound<&[u8]>,
        upper: Bound<&[u8]>,
        span_indices: impl IntoIterator<Item = usize>,
    ) -> Result<Option<NumericSummaryCell>, StoreError> {
        let mut acc = NumericSummaryCell::default();
        let mut cursor = index.ordered_range(lower, upper)?;
        let mut scratch = [0u8; SECONDARY_KEY_BYTES_MAX];
        while let Some((len, eid)) = cursor.next_posting(&mut scratch)? {
            if self.applied_overrides.contains_key(&eid) {
                continue;
            }
            let Ok(val) = decode_ordered_numeric_column(&scratch[..len], self.agg_col_pos) else {
                return Ok(None);
            };
            if !acc.add_row(val) {
                return Ok(None);
            }
        }
        for span_idx in span_indices {
            for ((k, _eid), &val) in &self.leaf_spans[span_idx].overlay_added {
                if key_in_bounds(k.as_slice(), lower, upper) && !acc.add_row(val) {
                    return Ok(None);
                }
            }
        }
        Ok(Some(acc))
    }

    fn eval_direct_range<P: PageStore>(
        &self,
        index: &SecondaryIndexRead<P>,
        lower: Bound<&[u8]>,
        upper: Bound<&[u8]>,
    ) -> Result<Option<NumericSummaryCell>, StoreError> {
        let mut acc = NumericSummaryCell::default();
        let mut cursor = index.ordered_range(lower, upper)?;
        let mut scratch = [0u8; SECONDARY_KEY_BYTES_MAX];
        while let Some((len, eid)) = cursor.next_posting(&mut scratch)? {
            if self.applied_overrides.contains_key(&eid) {
                continue;
            }
            let Ok(val) = decode_ordered_numeric_column(&scratch[..len], self.agg_col_pos) else {
                return Ok(None);
            };
            if !acc.add_row(val) {
                return Ok(None);
            }
        }
        for ov in self.applied_overrides.values() {
            if let Some((_, ref k, val)) = ov.live {
                if key_in_bounds(k.as_slice(), lower, upper) && !acc.add_row(val) {
                    return Ok(None);
                }
            }
        }
        Ok(Some(acc))
    }

    /// Locate the smallest live ordered key satisfying `seek` across the
    /// merged `(base_index - applied_overrides) U overlay_added` view by
    /// walking monotonically partitioned leaf spans and skipping empty spans
    /// in O(1) (`B-74c`).
    fn next_live_key_ge<P: PageStore>(
        &self,
        index: &SecondaryIndexRead<P>,
        seek: Bound<&[u8]>,
    ) -> Result<Option<Vec<u8>>, StoreError> {
        let total_leaves = self.leaf_spans.len();
        if total_leaves == 0 {
            return Ok(None);
        }
        let start_span = match seek {
            Bound::Unbounded => 0,
            Bound::Included(lo) => self
                .leaf_spans
                .partition_point(|s| s.eff_last_key.as_slice() < lo),
            Bound::Excluded(lo) => self
                .leaf_spans
                .partition_point(|s| s.eff_last_key.as_slice() <= lo),
        };
        let mut scratch = [0u8; SECONDARY_KEY_BYTES_MAX];
        for span_idx in start_span..total_leaves {
            let span = &self.leaf_spans[span_idx];
            if span.summary.count == 0 {
                continue;
            }
            // 1. Smallest live overlay key in this span satisfying `seek`.
            let overlay_cand: Option<&[u8]> = if span.overlay_added.is_empty() {
                None
            } else {
                match seek {
                    Bound::Unbounded => span.overlay_added.keys().next().map(|(k, _)| k.as_slice()),
                    Bound::Included(lo) => span
                        .overlay_added
                        .range((lo.to_vec(), EntityId::new(0))..)
                        .next()
                        .map(|((k, _), _)| k.as_slice()),
                    Bound::Excluded(lo) => span
                        .overlay_added
                        .range((lo.to_vec(), EntityId::new(u64::MAX))..)
                        .find(|((k, _), _)| k.as_slice() > lo)
                        .map(|((k, _), _)| k.as_slice()),
                }
            };

            // 2. Smallest live base key in this span satisfying `seek`.
            let base_lo = match seek {
                Bound::Unbounded => Bound::Included(span.base_first_key.as_slice()),
                Bound::Included(lo) => {
                    if lo > span.base_first_key.as_slice() {
                        Bound::Included(lo)
                    } else {
                        Bound::Included(span.base_first_key.as_slice())
                    }
                }
                Bound::Excluded(lo) => {
                    if lo >= span.base_first_key.as_slice() {
                        Bound::Excluded(lo)
                    } else {
                        Bound::Included(span.base_first_key.as_slice())
                    }
                }
            };
            let base_hi = Bound::Included(span.base_last_key.as_slice());
            let mut base_cand: Option<Vec<u8>> = None;
            if admits_a_key(base_lo, base_hi) {
                let mut cursor = index.ordered_range(base_lo, base_hi)?;
                while let Some((len, eid)) = cursor.next_posting(&mut scratch)? {
                    let key = &scratch[..len];
                    if let Some(ov) = overlay_cand {
                        if key >= ov {
                            break;
                        }
                    }
                    if !self.applied_overrides.contains_key(&eid) {
                        base_cand = Some(key.to_vec());
                        break;
                    }
                }
            }

            match (base_cand, overlay_cand) {
                (Some(b), Some(o)) => {
                    return Ok(Some(if b.as_slice() <= o { b } else { o.to_vec() }));
                }
                (Some(b), None) => return Ok(Some(b)),
                (None, Some(o)) => return Ok(Some(o.to_vec())),
                (None, None) => {}
            }
        }
        Ok(None)
    }

    /// Evaluate grouped `GROUP BY k` numeric aggregation (with optional
    /// column-1 inclusive `v_range = Some((lo, hi))`, `ORDER BY k ASC/DESC`,
    /// `NULLS FIRST/LAST`, `OFFSET`, and `LIMIT`) by skipping interior leaves
    /// of large groups in `O(log L)` while cleanly bypassing `<= 2`-leaf small
    /// groups via direct boundary scans (`B-74c`).
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn query_grouped<P: PageStore>(
        &mut self,
        index: &SecondaryIndexRead<P>,
        v_range: Option<(&[u8], &[u8])>,
        ascending: bool,
        nulls_first: bool,
        offset: usize,
        limit: Option<usize>,
        max_groups: usize,
        need_extremes: bool,
        need_sum: bool,
        repaired_rows: usize,
        cancel: &crate::runtime::query_budget::QueryCancellationHandle,
    ) -> crate::RedDBResult<Result<SubtreeGroupedResult, SubtreeFallbackReason>> {
        let total_leaves = self.leaf_spans.len();
        if total_leaves == 0 {
            return Ok(Ok(SubtreeGroupedResult {
                groups: Vec::new(),
                telemetry: SubtreeAggTelemetry {
                    leaves_total: 0,
                    repaired_rows,
                    used_summary: false,
                    fallback_reason: Some(SubtreeFallbackReason::SmallGroup),
                    ..Default::default()
                },
            }));
        }
        if limit == Some(0) {
            return Ok(Ok(SubtreeGroupedResult {
                groups: Vec::new(),
                telemetry: SubtreeAggTelemetry {
                    leaves_total: total_leaves,
                    repaired_rows,
                    used_summary: true,
                    fallback_reason: None,
                    ..Default::default()
                },
            }));
        }

        // Verify non-NULL group-key family homogeneity in O(log L) (2 seeks):
        // mixed non-NULL families fail closed so SQL ordering/equality stays exact.
        let first_non_null = self
            .next_live_key_ge(index, Bound::Included(&[1u8]))
            .map_err(crate::RedDBError::from)?;
        let first_non_null_tag = match first_non_null.as_ref().and_then(|k| k.first().copied()) {
            None => None,
            Some(tag @ (1 | 2 | 3 | 4 | 6)) => {
                let has_later_family = self
                    .next_live_key_ge(index, Bound::Included(&[tag + 1]))
                    .map_err(crate::RedDBError::from)?
                    .is_some();
                if has_later_family {
                    return Ok(Err(SubtreeFallbackReason::UnsupportedTypeOrOverflow));
                }
                Some(tag)
            }
            Some(_) => return Ok(Err(SubtreeFallbackReason::UnsupportedTypeOrOverflow)),
        };

        let effective_nulls_first = nulls_first;
        let mut total_leaves_skipped = 0usize;
        let mut total_leaves_visited = 0usize;
        let mut total_repaired_extreme = 0usize;

        // Helper closure: evaluate one group prefix `[g_bytes]` with optional `v_range`.
        let eval_group = |tree: &mut Self,
                          g_bytes: &[u8],
                          next_g: Option<&[u8]>,
                          skipped: &mut usize,
                          visited: &mut usize,
                          repaired_ext: &mut usize|
         -> crate::RedDBResult<Option<NumericSummaryCell>> {
            let res_opt = if let Some((v_lo, v_hi)) = v_range {
                let mut lo_buf = Vec::with_capacity(g_bytes.len() + v_lo.len());
                lo_buf.extend_from_slice(g_bytes);
                lo_buf.extend_from_slice(v_lo);
                let mut hi_raw = Vec::with_capacity(g_bytes.len() + v_hi.len());
                hi_raw.extend_from_slice(g_bytes);
                hi_raw.extend_from_slice(v_hi);
                let hi_excl = successor(hi_raw);
                tree.query_range(
                    index,
                    Bound::Included(lo_buf.as_slice()),
                    hi_excl
                        .as_deref()
                        .map(Bound::Excluded)
                        .unwrap_or(Bound::Unbounded),
                    need_extremes,
                    need_sum,
                    0,
                )
                .map_err(crate::RedDBError::from)?
            } else {
                tree.query_range(
                    index,
                    Bound::Included(g_bytes),
                    next_g.map(Bound::Excluded).unwrap_or(Bound::Unbounded),
                    need_extremes,
                    need_sum,
                    0,
                )
                .map_err(crate::RedDBError::from)?
            };
            let Some(res) = res_opt else {
                return Ok(None);
            };
            *skipped += res.telemetry.leaves_skipped;
            *visited += res.telemetry.leaves_visited;
            *repaired_ext += res.telemetry.repaired_extreme_leaves;
            Ok(Some(res.summary))
        };

        // Check whether a NULL group (`tag == 0`) exists before iterating non-NULL groups.
        let has_null_key = self
            .next_live_key_ge(index, Bound::Included(&[0u8]))
            .map_err(crate::RedDBError::from)?
            .is_some_and(|k| k.first() == Some(&0));

        let evaluate_null_group = |tree: &mut Self,
                                   skipped: &mut usize,
                                   visited: &mut usize,
                                   repaired_ext: &mut usize|
         -> crate::RedDBResult<
            Result<Option<(Value, NumericSummaryCell)>, SubtreeFallbackReason>,
        > {
            if !has_null_key {
                return Ok(Ok(None));
            }
            let Some(summary) =
                eval_group(tree, &[0u8], Some(&[1u8]), skipped, visited, repaired_ext)?
            else {
                return Ok(Err(SubtreeFallbackReason::UnsupportedTypeOrOverflow));
            };
            if summary.count == 0 {
                Ok(Ok(None))
            } else {
                Ok(Ok(Some((Value::Null, summary))))
            }
        };

        let mut results: Vec<(Value, NumericSummaryCell)>;

        if ascending {
            let target_groups = limit.map(|lim| offset.saturating_add(lim));
            results = Vec::with_capacity(limit.unwrap_or(64).min(1024));
            let mut groups_seen = 0usize;

            if effective_nulls_first {
                match evaluate_null_group(
                    self,
                    &mut total_leaves_skipped,
                    &mut total_leaves_visited,
                    &mut total_repaired_extreme,
                )? {
                    Ok(Some(ng)) => {
                        groups_seen += 1;
                        crate::runtime::materialization_limit::check(
                            "aggregation",
                            groups_seen,
                            max_groups,
                        )?;
                        if groups_seen > offset {
                            results.push(ng);
                        }
                    }
                    Ok(None) => {}
                    Err(reason) => return Ok(Err(reason)),
                }
            }

            if let Some(fam) = first_non_null_tag {
                let mut seek_key: Option<Vec<u8>> = Some(vec![fam]);
                while target_groups.is_none_or(|t| groups_seen < t) {
                    if cancel.is_active() {
                        cancel.check()?;
                    }
                    let Some(ref seek_slice) = seek_key else {
                        break;
                    };
                    let Some(first_key) = self
                        .next_live_key_ge(index, Bound::Included(seek_slice.as_slice()))
                        .map_err(crate::RedDBError::from)?
                    else {
                        break;
                    };
                    if first_key.first() != Some(&fam) {
                        break;
                    }
                    let Some(prefix_len) = encoded_prefix_len(&first_key, 1) else {
                        return Ok(Err(SubtreeFallbackReason::UnsupportedTypeOrOverflow));
                    };
                    let g_bytes = &first_key[..prefix_len];
                    let next_g = successor(g_bytes.to_vec());

                    // Fast O(log L) OFFSET skip when no `v_range` can filter a group empty.
                    if v_range.is_none() && groups_seen < offset {
                        groups_seen += 1;
                        crate::runtime::materialization_limit::check(
                            "aggregation",
                            groups_seen,
                            max_groups,
                        )?;
                        seek_key = next_g;
                        continue;
                    }

                    let Some(g_val) = decode_ordered_group_key(g_bytes) else {
                        return Ok(Err(SubtreeFallbackReason::UnsupportedTypeOrOverflow));
                    };
                    let Some(summary) = eval_group(
                        self,
                        g_bytes,
                        next_g.as_deref(),
                        &mut total_leaves_skipped,
                        &mut total_leaves_visited,
                        &mut total_repaired_extreme,
                    )?
                    else {
                        return Ok(Err(SubtreeFallbackReason::UnsupportedTypeOrOverflow));
                    };
                    if summary.count > 0 {
                        groups_seen += 1;
                        crate::runtime::materialization_limit::check(
                            "aggregation",
                            groups_seen,
                            max_groups,
                        )?;
                        if groups_seen > offset {
                            results.push((g_val, summary));
                        }
                    }
                    seek_key = next_g;
                }
            }

            if !effective_nulls_first && target_groups.is_none_or(|t| groups_seen < t) {
                match evaluate_null_group(
                    self,
                    &mut total_leaves_skipped,
                    &mut total_leaves_visited,
                    &mut total_repaired_extreme,
                )? {
                    Ok(Some(ng)) => {
                        groups_seen += 1;
                        crate::runtime::materialization_limit::check(
                            "aggregation",
                            groups_seen,
                            max_groups,
                        )?;
                        if groups_seen > offset {
                            results.push(ng);
                        }
                    }
                    Ok(None) => {}
                    Err(reason) => return Ok(Err(reason)),
                }
            }
        } else {
            // Descending `ORDER BY k DESC`: fold every group in O(log L), reverse,
            // position NULL per `effective_nulls_first`, then apply `OFFSET`/`LIMIT`.
            let mut non_null_groups: Vec<(Value, NumericSummaryCell)> = Vec::new();
            if let Some(fam) = first_non_null_tag {
                let mut seek_key: Option<Vec<u8>> = Some(vec![fam]);
                while let Some(ref seek_slice) = seek_key {
                    if cancel.is_active() {
                        cancel.check()?;
                    }
                    let Some(first_key) = self
                        .next_live_key_ge(index, Bound::Included(seek_slice.as_slice()))
                        .map_err(crate::RedDBError::from)?
                    else {
                        break;
                    };
                    if first_key.first() != Some(&fam) {
                        break;
                    }
                    let Some(prefix_len) = encoded_prefix_len(&first_key, 1) else {
                        return Ok(Err(SubtreeFallbackReason::UnsupportedTypeOrOverflow));
                    };
                    let g_bytes = &first_key[..prefix_len];
                    let next_g = successor(g_bytes.to_vec());
                    let Some(g_val) = decode_ordered_group_key(g_bytes) else {
                        return Ok(Err(SubtreeFallbackReason::UnsupportedTypeOrOverflow));
                    };
                    let Some(summary) = eval_group(
                        self,
                        g_bytes,
                        next_g.as_deref(),
                        &mut total_leaves_skipped,
                        &mut total_leaves_visited,
                        &mut total_repaired_extreme,
                    )?
                    else {
                        return Ok(Err(SubtreeFallbackReason::UnsupportedTypeOrOverflow));
                    };
                    if summary.count > 0 {
                        crate::runtime::materialization_limit::check(
                            "aggregation",
                            non_null_groups.len() + 1,
                            max_groups,
                        )?;
                        non_null_groups.push((g_val, summary));
                    }
                    seek_key = next_g;
                }
            }

            let null_group = match evaluate_null_group(
                self,
                &mut total_leaves_skipped,
                &mut total_leaves_visited,
                &mut total_repaired_extreme,
            )? {
                Ok(ng) => ng,
                Err(reason) => return Ok(Err(reason)),
            };
            let total_groups = non_null_groups.len() + usize::from(null_group.is_some());
            crate::runtime::materialization_limit::check("aggregation", total_groups, max_groups)?;
            non_null_groups.reverse();
            results = Vec::with_capacity(total_groups);
            if effective_nulls_first {
                if let Some(ng) = null_group {
                    results.push(ng);
                }
                results.extend(non_null_groups);
            } else {
                results.extend(non_null_groups);
                if let Some(ng) = null_group {
                    results.push(ng);
                }
            }
            let start = offset.min(results.len());
            let remaining = results.len() - start;
            let take = limit.unwrap_or(remaining).min(remaining);
            results.truncate(start + take);
            if start > 0 {
                results.drain(0..start);
            }
        }

        let used_summary = total_leaves_skipped > 0;
        let fallback_reason = (!used_summary).then_some(SubtreeFallbackReason::SmallGroup);
        Ok(Ok(SubtreeGroupedResult {
            groups: results,
            telemetry: SubtreeAggTelemetry {
                leaves_total: total_leaves,
                leaves_visited: total_leaves_visited,
                leaves_skipped: total_leaves_skipped,
                repaired_rows,
                repaired_extreme_leaves: total_repaired_extreme,
                used_summary,
                fallback_reason,
            },
        }))
    }
}

#[inline]
fn key_in_bounds(key: &[u8], lower: Bound<&[u8]>, upper: Bound<&[u8]>) -> bool {
    let above_lo = match lower {
        Bound::Unbounded => true,
        Bound::Included(lo) => key >= lo,
        Bound::Excluded(lo) => key > lo,
    };
    let below_hi = match upper {
        Bound::Unbounded => true,
        Bound::Included(hi) => key <= hi,
        Bound::Excluded(hi) => key < hi,
    };
    above_lo && below_hi
}
