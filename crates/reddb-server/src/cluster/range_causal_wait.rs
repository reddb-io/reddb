//! Per-range causal wait and lagging secondary/vector index watermark gate
//! (ADR 0089 Step 6).
//!
//! Tracks row-store applied watermarks per `(collection, range_id)` independently
//! from derived index watermarks (`SecondarySql`, `VectorAnn`, `ContextText`) so
//! causal read-your-writes sessions carrying an `rbm2` [`RangeCausalBookmark`]
//! never silently observe stale index results when a secondary or vector index
//! lags behind WAL replay or restarts below the required bookmark.
//!
//! Reuses [`LsnWaitRegistry`] directly for lock-free fast paths and targeted
//! wakeup without polling loops.

use std::collections::BTreeMap;
use std::fmt;
use std::future::Future as _;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::{Mutex, RwLock};
use reddb_wire::replication::range_bookmark::{
    decode_bookmark_compat, DecodedBookmark, RangeBookmarkError,
};
use reddb_wire::replication::RangeCausalBookmark;
use serde::{Deserialize, Serialize};

use crate::replication::lsn_wait::{LsnWaitRegistry, LsnWatermark, WaitParkOutcome};
use crate::runtime::vector_turbo_kind::TurboCollectionState;

/// Classification of a derived per-range index whose progress can lag behind
/// the authoritative row store.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IndexKind {
    SecondarySql,
    VectorAnn,
    ContextText,
}

impl IndexKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::SecondarySql => "secondary_sql",
            Self::VectorAnn => "vector_ann",
            Self::ContextText => "context_text",
        }
    }
}

impl fmt::Display for IndexKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Action taken when a causal wait expires and the local index still lags behind
/// the required bookmark.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CausalLagFallback {
    ForwardToCurrentPath,
    FailClosedUnavailable,
}

/// Explicit read freshness posture evaluated by [`RangeCausalWaitCoordinator`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReadFreshnessPolicy {
    /// Must serve from the current authoritative owner covering the required
    /// ownership epoch and LSN.
    StrongOwner,
    /// Wait up to `wait_timeout_ms` for local index progress to cover the
    /// bookmark; apply `fallback` if still lagging when the wait expires.
    Causal {
        bookmark: RangeCausalBookmark,
        wait_timeout_ms: u64,
        fallback: CausalLagFallback,
    },
    /// Serve locally only while observed lag stays within `max_lag_ms` and the
    /// local index covers any required watermark.
    BoundedStaleness { max_lag_ms: u64 },
    /// Opt-in stale snapshot read; stale responses are explicitly labeled in
    /// [`IndexReadGateDecision::ServeExplicitStale`].
    ExplicitStaleSnapshot,
}

/// Unique identity for one derived index watermark within a physical range.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct RangeIndexWatermarkKey {
    pub collection: String,
    pub range_id: u64,
    pub index_name: String,
    pub kind: IndexKind,
}

impl RangeIndexWatermarkKey {
    pub fn new(
        collection: impl Into<String>,
        range_id: u64,
        index_name: impl Into<String>,
        kind: IndexKind,
    ) -> Self {
        Self {
            collection: collection.into(),
            range_id,
            index_name: index_name.into(),
            kind,
        }
    }
}

/// Decision returned by [`RangeCausalWaitCoordinator::evaluate_index_read`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IndexReadGateDecision {
    /// Local index covers both the required ownership epoch and LSN.
    ServeLocalFresh { served_lsn: u64 },
    /// Caller explicitly opted into an older snapshot; metadata records the lag.
    ServeExplicitStale { served_lsn: u64, behind_by_lsn: u64 },
    /// Secondary SQL index lags, but the local row store already covers the
    /// required bookmark so an exact local row scan preserves causality.
    FallbackToExactRowScan {
        applied_lsn: u64,
        indexed_lsn: u64,
        reason: &'static str,
    },
    /// Local replica/index cannot satisfy freshness; forward to current owner.
    ForwardToCurrent {
        target_addr: String,
        reason: &'static str,
    },
    /// Fail-closed unavailability when freshness cannot be satisfied locally and
    /// no valid fallback path applies.
    UnavailableIndexLagging {
        index_name: String,
        required_lsn: u64,
        indexed_lsn: u64,
    },
}

impl IndexReadGateDecision {
    /// Returns `true` iff this decision explicitly serves a stale snapshot.
    pub fn is_stale(&self) -> bool {
        matches!(self, Self::ServeExplicitStale { .. })
    }
}

/// Outcome of awaiting row-store replay progress for one `(collection, range_id)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RangeAppliedWaitOutcome {
    Covered { epoch: u64, applied_lsn: u64 },
    TimedOut { epoch: u64, applied_lsn: u64 },
}

struct RangeAppliedSlot {
    update_lock: Mutex<()>,
    ownership_epoch: AtomicU64,
    applied_lsn: AtomicU64,
    lag_ms: AtomicU64,
    is_local_owner: AtomicBool,
    waiter: LsnWaitRegistry,
}

impl RangeAppliedSlot {
    fn new() -> Self {
        Self {
            update_lock: Mutex::new(()),
            ownership_epoch: AtomicU64::new(0),
            applied_lsn: AtomicU64::new(0),
            lag_ms: AtomicU64::new(0),
            is_local_owner: AtomicBool::new(false),
            waiter: LsnWaitRegistry::new(),
        }
    }

    fn snapshot(&self) -> (u64, u64) {
        match self.waiter.current() {
            Some(watermark) => (watermark.term, watermark.last_lsn),
            None => (
                self.ownership_epoch.load(Ordering::Acquire),
                self.applied_lsn.load(Ordering::Acquire),
            ),
        }
    }
}

struct RangeIndexSlot {
    update_lock: Mutex<()>,
    indexed_lsn: AtomicU64,
    raw_indexed_lsn: AtomicU64,
    injected_lag_ceiling_lsn: AtomicU64,
    waiter: LsnWaitRegistry,
}

impl RangeIndexSlot {
    fn new() -> Self {
        Self {
            update_lock: Mutex::new(()),
            indexed_lsn: AtomicU64::new(0),
            raw_indexed_lsn: AtomicU64::new(0),
            injected_lag_ceiling_lsn: AtomicU64::new(u64::MAX),
            waiter: LsnWaitRegistry::new(),
        }
    }
}

/// Coordinates per-range row-store and derived index watermarks for causal and
/// freshness-gated reads.
pub struct RangeCausalWaitCoordinator {
    ranges: RwLock<BTreeMap<(String, u64), Arc<RangeAppliedSlot>>>,
    indexes: RwLock<BTreeMap<RangeIndexWatermarkKey, Arc<RangeIndexSlot>>>,
}

impl Default for RangeCausalWaitCoordinator {
    fn default() -> Self {
        Self::new()
    }
}

impl RangeCausalWaitCoordinator {
    pub fn new() -> Self {
        Self {
            ranges: RwLock::new(BTreeMap::new()),
            indexes: RwLock::new(BTreeMap::new()),
        }
    }

    /// Advance the durable/applied row-store watermark for `(collection, range_id)`.
    ///
    /// Stale ownership epochs are ignored. When the ownership epoch advances,
    /// derived index waiters on the same range are woken to re-check freshness.
    pub fn advance_range_applied(
        &self,
        collection: &str,
        range_id: u64,
        epoch: u64,
        applied_lsn: u64,
    ) {
        let slot = self.get_or_create_range_slot(collection, range_id);
        let epoch_changed = {
            let _guard = slot.update_lock.lock();
            let cur_epoch = slot.ownership_epoch.load(Ordering::Acquire);
            let cur_lsn = slot.applied_lsn.load(Ordering::Acquire);
            if epoch < cur_epoch {
                return;
            }
            let next_lsn = if epoch == cur_epoch {
                cur_lsn.max(applied_lsn)
            } else {
                applied_lsn
            };
            if epoch == cur_epoch && next_lsn == cur_lsn {
                return;
            }
            slot.ownership_epoch.store(epoch, Ordering::Release);
            slot.applied_lsn.store(next_lsn, Ordering::Release);
            slot.waiter.publish(Some(LsnWatermark {
                term: epoch,
                first_lsn: 1,
                last_lsn: next_lsn,
            }));
            epoch > cur_epoch
        };
        if epoch_changed {
            self.wake_indexes_for_range(collection, range_id);
        }
    }

    /// Advance the derived index watermark for `key`, respecting any active
    /// deterministic lag ceiling injected via
    /// [`set_index_lag_ceiling`](Self::set_index_lag_ceiling).
    pub fn advance_index_lsn(&self, key: &RangeIndexWatermarkKey, indexed_lsn: u64) {
        let slot = self.get_or_create_index_slot(key);
        let _guard = slot.update_lock.lock();
        let prev_raw = slot.raw_indexed_lsn.load(Ordering::Acquire);
        let next_raw = prev_raw.max(indexed_lsn);
        slot.raw_indexed_lsn.store(next_raw, Ordering::Release);

        let ceiling = slot.injected_lag_ceiling_lsn.load(Ordering::Acquire);
        let effective = next_raw.min(ceiling);
        let prev_effective = slot.indexed_lsn.load(Ordering::Acquire);
        if effective > prev_effective {
            slot.indexed_lsn.store(effective, Ordering::Release);
            slot.waiter.publish(Some(LsnWatermark {
                term: 1,
                first_lsn: 1,
                last_lsn: effective,
            }));
        }
    }

    /// Deterministically cap visible index progress at `ceiling_lsn` (`Some`) or
    /// release the cap (`None`), immediately publishing buffered progress.
    pub fn set_index_lag_ceiling(&self, key: &RangeIndexWatermarkKey, ceiling_lsn: Option<u64>) {
        let slot = self.get_or_create_index_slot(key);
        let _guard = slot.update_lock.lock();
        let next_ceiling = ceiling_lsn.unwrap_or(u64::MAX);
        slot.injected_lag_ceiling_lsn
            .store(next_ceiling, Ordering::Release);
        let raw = slot.raw_indexed_lsn.load(Ordering::Acquire);
        let effective = raw.min(next_ceiling);
        let prev = slot.indexed_lsn.load(Ordering::Acquire);
        if effective != prev {
            slot.indexed_lsn.store(effective, Ordering::Release);
            if effective == 0 {
                slot.waiter.publish(None);
            } else {
                slot.waiter.publish(Some(LsnWatermark {
                    term: 1,
                    first_lsn: 1,
                    last_lsn: effective,
                }));
            }
        }
    }

    /// Record whether this node currently holds write ownership for `(collection, range_id)`.
    pub fn set_local_owner(&self, collection: &str, range_id: u64, is_owner: bool) {
        let slot = self.get_or_create_range_slot(collection, range_id);
        slot.is_local_owner.store(is_owner, Ordering::Release);
    }

    /// Record observed replication lag in milliseconds for `BoundedStaleness` checks.
    pub fn set_range_lag_ms(&self, collection: &str, range_id: u64, lag_ms: u64) {
        let slot = self.get_or_create_range_slot(collection, range_id);
        slot.lag_ms.store(lag_ms, Ordering::Release);
    }

    /// Snapshot `(ownership_epoch, applied_lsn)` for `(collection, range_id)`.
    pub fn range_applied_watermark(&self, collection: &str, range_id: u64) -> (u64, u64) {
        self.ranges
            .read()
            .get(&(collection.to_owned(), range_id))
            .map_or((0, 0), |slot| slot.snapshot())
    }

    /// Snapshot the visible `indexed_lsn` for `key`.
    pub fn index_watermark_lsn(&self, key: &RangeIndexWatermarkKey) -> u64 {
        self.indexes
            .read()
            .get(key)
            .map_or(0, |slot| slot.indexed_lsn.load(Ordering::Acquire))
    }

    /// Reset all in-memory watermarks after a node crash/restart, waking parked
    /// waiters so reads re-evaluate against cold post-restart state.
    pub fn reset_on_restart(&self) {
        let range_slots: Vec<Arc<RangeAppliedSlot>> =
            self.ranges.read().values().cloned().collect();
        for slot in range_slots {
            let _guard = slot.update_lock.lock();
            slot.ownership_epoch.store(0, Ordering::Release);
            slot.applied_lsn.store(0, Ordering::Release);
            slot.is_local_owner.store(false, Ordering::Release);
            slot.waiter.publish(None);
        }
        let index_slots: Vec<Arc<RangeIndexSlot>> = self.indexes.read().values().cloned().collect();
        for slot in index_slots {
            let _guard = slot.update_lock.lock();
            slot.raw_indexed_lsn.store(0, Ordering::Release);
            slot.indexed_lsn.store(0, Ordering::Release);
            slot.waiter.publish(None);
        }
    }

    /// Reset one index's in-memory progress back to `persisted_indexed_lsn`
    /// (e.g. after a replica kill where WAL survived ahead of an async index).
    pub fn reset_index_on_restart(&self, key: &RangeIndexWatermarkKey, persisted_indexed_lsn: u64) {
        let slot = self.get_or_create_index_slot(key);
        let _guard = slot.update_lock.lock();
        slot.raw_indexed_lsn
            .store(persisted_indexed_lsn, Ordering::Release);
        let ceiling = slot.injected_lag_ceiling_lsn.load(Ordering::Acquire);
        let effective = persisted_indexed_lsn.min(ceiling);
        slot.indexed_lsn.store(effective, Ordering::Release);
        slot.waiter.publish(None);
        if effective > 0 {
            slot.waiter.publish(Some(LsnWatermark {
                term: 1,
                first_lsn: 1,
                last_lsn: effective,
            }));
        }
    }

    /// Wait up to `timeout` for the row-store applied watermark of
    /// `(collection, range_id)` to cover `(required_epoch, required_lsn)`.
    pub fn wait_range_applied(
        &self,
        collection: &str,
        range_id: u64,
        required_epoch: u64,
        required_lsn: u64,
        timeout: Duration,
    ) -> RangeAppliedWaitOutcome {
        let slot = self.get_or_create_range_slot(collection, range_id);
        let (epoch, applied_lsn) = slot.snapshot();
        if epoch >= required_epoch && applied_lsn >= required_lsn {
            return RangeAppliedWaitOutcome::Covered { epoch, applied_lsn };
        }
        if timeout.is_zero() {
            return RangeAppliedWaitOutcome::TimedOut { epoch, applied_lsn };
        }
        let deadline = Instant::now() + timeout;
        loop {
            let registration = slot.waiter.register(required_lsn);
            let (epoch, applied_lsn) = slot.snapshot();
            if epoch >= required_epoch && applied_lsn >= required_lsn {
                return RangeAppliedWaitOutcome::Covered { epoch, applied_lsn };
            }
            let now = Instant::now();
            if now >= deadline {
                return RangeAppliedWaitOutcome::TimedOut { epoch, applied_lsn };
            }
            let outcome = registration.wait_for(deadline.saturating_duration_since(now));
            let (epoch, applied_lsn) = slot.snapshot();
            if epoch >= required_epoch && applied_lsn >= required_lsn {
                return RangeAppliedWaitOutcome::Covered { epoch, applied_lsn };
            }
            if outcome == WaitParkOutcome::TimedOut {
                return RangeAppliedWaitOutcome::TimedOut { epoch, applied_lsn };
            }
        }
    }

    /// Evaluate whether a derived index read on `key` may be served locally,
    /// must wait for causal catch-up, may fall back to an exact row scan, must
    /// forward to the current owner, or must fail closed.
    pub fn evaluate_index_read(
        &self,
        key: &RangeIndexWatermarkKey,
        required_epoch: u64,
        required_lsn: u64,
        policy: &ReadFreshnessPolicy,
        current_owner_addr: Option<&str>,
    ) -> IndexReadGateDecision {
        let (req_epoch, req_lsn) = effective_requirement(key, required_epoch, required_lsn, policy);
        let range_slot = self.get_or_create_range_slot(&key.collection, key.range_id);
        let index_slot = self.get_or_create_index_slot(key);
        let owner_addr = non_empty_addr(current_owner_addr);

        match policy {
            ReadFreshnessPolicy::StrongOwner => evaluate_strong_owner(
                key,
                req_epoch,
                req_lsn,
                &range_slot,
                &index_slot,
                owner_addr,
            ),
            ReadFreshnessPolicy::ExplicitStaleSnapshot => {
                evaluate_explicit_stale(req_epoch, req_lsn, &range_slot, &index_slot)
            }
            ReadFreshnessPolicy::BoundedStaleness { max_lag_ms } => evaluate_bounded_staleness(
                key,
                req_epoch,
                req_lsn,
                *max_lag_ms,
                &range_slot,
                &index_slot,
                owner_addr,
            ),
            ReadFreshnessPolicy::Causal {
                wait_timeout_ms,
                fallback,
                ..
            } => evaluate_causal(
                key,
                req_epoch,
                req_lsn,
                *wait_timeout_ms,
                *fallback,
                &range_slot,
                &index_slot,
                owner_addr,
            ),
        }
    }

    fn get_or_create_range_slot(&self, collection: &str, range_id: u64) -> Arc<RangeAppliedSlot> {
        let map_key = (collection.to_owned(), range_id);
        if let Some(slot) = self.ranges.read().get(&map_key) {
            return Arc::clone(slot);
        }
        let mut guard = self.ranges.write();
        Arc::clone(
            guard
                .entry(map_key)
                .or_insert_with(|| Arc::new(RangeAppliedSlot::new())),
        )
    }

    fn get_or_create_index_slot(&self, key: &RangeIndexWatermarkKey) -> Arc<RangeIndexSlot> {
        if let Some(slot) = self.indexes.read().get(key) {
            return Arc::clone(slot);
        }
        let mut guard = self.indexes.write();
        Arc::clone(
            guard
                .entry(key.clone())
                .or_insert_with(|| Arc::new(RangeIndexSlot::new())),
        )
    }

    fn wake_indexes_for_range(&self, collection: &str, range_id: u64) {
        let matching: Vec<Arc<RangeIndexSlot>> = self
            .indexes
            .read()
            .iter()
            .filter(|(k, _)| k.collection == collection && k.range_id == range_id)
            .map(|(_, slot)| Arc::clone(slot))
            .collect();
        for slot in matching {
            slot.waiter.wake_all();
        }
    }
}

fn non_empty_addr(addr: Option<&str>) -> Option<&str> {
    addr.map(str::trim).filter(|value| !value.is_empty())
}

fn effective_requirement(
    key: &RangeIndexWatermarkKey,
    required_epoch: u64,
    required_lsn: u64,
    policy: &ReadFreshnessPolicy,
) -> (u64, u64) {
    let mut epoch = required_epoch;
    let mut lsn = required_lsn;
    if let ReadFreshnessPolicy::Causal { bookmark, .. } = policy {
        if let Some(entry) = bookmark.entry_for(&key.collection, key.range_id) {
            if (entry.ownership_epoch, entry.range_lsn) > (epoch, lsn) {
                epoch = entry.ownership_epoch;
                lsn = entry.range_lsn;
            }
        }
    }
    (epoch, lsn)
}

fn evaluate_strong_owner(
    key: &RangeIndexWatermarkKey,
    req_epoch: u64,
    req_lsn: u64,
    range_slot: &RangeAppliedSlot,
    index_slot: &RangeIndexSlot,
    owner_addr: Option<&str>,
) -> IndexReadGateDecision {
    let is_owner = range_slot.is_local_owner.load(Ordering::Acquire);
    let (epoch, applied_lsn) = range_slot.snapshot();
    let indexed_lsn = index_slot.indexed_lsn.load(Ordering::Acquire);
    if is_owner && epoch >= req_epoch && indexed_lsn >= req_lsn {
        return IndexReadGateDecision::ServeLocalFresh {
            served_lsn: indexed_lsn,
        };
    }
    if is_owner
        && key.kind == IndexKind::SecondarySql
        && epoch >= req_epoch
        && applied_lsn >= req_lsn
    {
        return IndexReadGateDecision::FallbackToExactRowScan {
            applied_lsn,
            indexed_lsn,
            reason: "local secondary index behind strong owner requirement",
        };
    }
    if let Some(target_addr) = owner_addr {
        return IndexReadGateDecision::ForwardToCurrent {
            target_addr: target_addr.to_owned(),
            reason: "strong owner read requires authoritative owner",
        };
    }
    IndexReadGateDecision::UnavailableIndexLagging {
        index_name: key.index_name.clone(),
        required_lsn: req_lsn,
        indexed_lsn,
    }
}

fn evaluate_explicit_stale(
    req_epoch: u64,
    req_lsn: u64,
    range_slot: &RangeAppliedSlot,
    index_slot: &RangeIndexSlot,
) -> IndexReadGateDecision {
    let (epoch, _) = range_slot.snapshot();
    let indexed_lsn = index_slot.indexed_lsn.load(Ordering::Acquire);
    if epoch >= req_epoch && indexed_lsn >= req_lsn {
        return IndexReadGateDecision::ServeLocalFresh {
            served_lsn: indexed_lsn,
        };
    }
    IndexReadGateDecision::ServeExplicitStale {
        served_lsn: indexed_lsn,
        behind_by_lsn: req_lsn.saturating_sub(indexed_lsn),
    }
}

fn evaluate_bounded_staleness(
    key: &RangeIndexWatermarkKey,
    req_epoch: u64,
    req_lsn: u64,
    max_lag_ms: u64,
    range_slot: &RangeAppliedSlot,
    index_slot: &RangeIndexSlot,
    owner_addr: Option<&str>,
) -> IndexReadGateDecision {
    let (epoch, _) = range_slot.snapshot();
    let indexed_lsn = index_slot.indexed_lsn.load(Ordering::Acquire);
    let lag_ms = range_slot.lag_ms.load(Ordering::Acquire);
    if lag_ms <= max_lag_ms && epoch >= req_epoch && indexed_lsn >= req_lsn {
        return IndexReadGateDecision::ServeLocalFresh {
            served_lsn: indexed_lsn,
        };
    }
    if let Some(target_addr) = owner_addr {
        return IndexReadGateDecision::ForwardToCurrent {
            target_addr: target_addr.to_owned(),
            reason: "local replica exceeds bounded staleness",
        };
    }
    IndexReadGateDecision::UnavailableIndexLagging {
        index_name: key.index_name.clone(),
        required_lsn: req_lsn,
        indexed_lsn,
    }
}

fn evaluate_causal(
    key: &RangeIndexWatermarkKey,
    req_epoch: u64,
    req_lsn: u64,
    wait_timeout_ms: u64,
    fallback: CausalLagFallback,
    range_slot: &RangeAppliedSlot,
    index_slot: &RangeIndexSlot,
    owner_addr: Option<&str>,
) -> IndexReadGateDecision {
    let (epoch, _) = range_slot.snapshot();
    let indexed_lsn = index_slot.indexed_lsn.load(Ordering::Acquire);
    if epoch >= req_epoch && indexed_lsn >= req_lsn {
        return IndexReadGateDecision::ServeLocalFresh {
            served_lsn: indexed_lsn,
        };
    }

    if let Some(served_lsn) = wait_for_index_catchup(
        req_epoch,
        req_lsn,
        Duration::from_millis(wait_timeout_ms),
        range_slot,
        index_slot,
    ) {
        return IndexReadGateDecision::ServeLocalFresh { served_lsn };
    }

    let (epoch, applied_lsn) = range_slot.snapshot();
    let indexed_lsn = index_slot.indexed_lsn.load(Ordering::Acquire);
    if epoch >= req_epoch && indexed_lsn >= req_lsn {
        return IndexReadGateDecision::ServeLocalFresh {
            served_lsn: indexed_lsn,
        };
    }

    match fallback {
        CausalLagFallback::ForwardToCurrentPath => {
            if key.kind == IndexKind::SecondarySql && epoch >= req_epoch && applied_lsn >= req_lsn {
                return IndexReadGateDecision::FallbackToExactRowScan {
                    applied_lsn,
                    indexed_lsn,
                    reason: "local secondary index behind causal bookmark; \
                             row store covers bookmark",
                };
            }
            if let Some(target_addr) = owner_addr {
                return IndexReadGateDecision::ForwardToCurrent {
                    target_addr: target_addr.to_owned(),
                    reason: "local index behind causal bookmark",
                };
            }
            IndexReadGateDecision::UnavailableIndexLagging {
                index_name: key.index_name.clone(),
                required_lsn: req_lsn,
                indexed_lsn,
            }
        }
        CausalLagFallback::FailClosedUnavailable => {
            IndexReadGateDecision::UnavailableIndexLagging {
                index_name: key.index_name.clone(),
                required_lsn: req_lsn,
                indexed_lsn,
            }
        }
    }
}

fn wait_for_index_catchup(
    req_epoch: u64,
    req_lsn: u64,
    timeout: Duration,
    range_slot: &RangeAppliedSlot,
    index_slot: &RangeIndexSlot,
) -> Option<u64> {
    if timeout.is_zero() {
        return None;
    }
    let deadline = Instant::now() + timeout;
    loop {
        let registration = index_slot.waiter.register(req_lsn);
        let (epoch, _) = range_slot.snapshot();
        let indexed_lsn = index_slot.indexed_lsn.load(Ordering::Acquire);
        if epoch >= req_epoch && indexed_lsn >= req_lsn {
            return Some(indexed_lsn);
        }
        let now = Instant::now();
        if now >= deadline {
            return None;
        }
        let outcome = registration.wait_for(deadline.saturating_duration_since(now));
        let (epoch, _) = range_slot.snapshot();
        let indexed_lsn = index_slot.indexed_lsn.load(Ordering::Acquire);
        if epoch >= req_epoch && indexed_lsn >= req_lsn {
            return Some(indexed_lsn);
        }
        if outcome == WaitParkOutcome::TimedOut {
            return None;
        }
    }
}

/// Storage-layer provider of monotonic per-collection secondary/vector index
/// watermarks (implemented by `IndexStore` and testable mocks).
pub trait IndexedWatermarkProvider: Send + Sync {
    /// Highest WAL LSN currently reflected in the secondary index(es) of
    /// `collection` (`0` if unseen).
    fn collection_indexed_lsn(&self, collection: &str) -> u64;

    /// Event-driven notifier signaled whenever `collection`'s indexed LSN
    /// advances so causal readers wake immediately without polling.
    fn collection_indexed_notify(&self, collection: &str) -> Arc<tokio::sync::Notify>;
}

/// Point-in-time row-store (`applied_lsn`) and derived index (`indexed_lsn`)
/// watermarks observed for one `(collection, range_id)`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RangeWatermarkSnapshot {
    pub ownership_epoch: u64,
    pub applied_lsn: u64,
    pub indexed_lsn: u64,
}

impl RangeWatermarkSnapshot {
    /// Returns `true` iff this snapshot covers `(required_epoch, required_lsn)`
    /// under `requires_index`:
    /// - When `requires_index == false` (primary-key / direct store lookup),
    ///   row-store `applied_lsn >= required_lsn` is sufficient even if derived
    ///   indexes still lag.
    /// - When `requires_index == true` (secondary SQL / vector / hybrid read),
    ///   BOTH `applied_lsn >= required_lsn` AND `indexed_lsn >= required_lsn`
    ///   must hold so stale index hits are never returned.
    #[inline]
    pub fn satisfies(self, required_epoch: u64, required_lsn: u64, requires_index: bool) -> bool {
        if self.ownership_epoch < required_epoch || self.applied_lsn < required_lsn {
            return false;
        }
        if requires_index && self.indexed_lsn < required_lsn {
            return false;
        }
        true
    }
}

/// Read-only readiness probe over per-range row-store (`applied_lsn`) and
/// derived index (`indexed_lsn`) watermarks, plus event-driven notification
/// handles for zero-polling async causal waits.
pub trait RangeReadinessProbe: Send + Sync {
    /// Snapshot the current `(ownership_epoch, applied_lsn, indexed_lsn)` for
    /// `(collection, range_id)`.
    fn watermark_snapshot(&self, collection: &str, range_id: u64) -> RangeWatermarkSnapshot;

    /// Event-driven notifier(s) signaled whenever `(collection, range_id)`
    /// advances its `applied_lsn` or (when `requires_index` is true) its
    /// `indexed_lsn`, including delegated secondary/vector index providers.
    fn readiness_notifiers(
        &self,
        collection: &str,
        range_id: u64,
        requires_index: bool,
    ) -> Vec<Arc<tokio::sync::Notify>>;
}

/// Timeout disposition when an async causal read wait exceeds
/// `bookmark_wait_timeout_ms`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CausalReadTimeoutPolicy {
    /// Wait up to `bookmark_wait_timeout_ms`, then instruct the caller to
    /// forward the read to the authoritative range owner.
    WaitThenForward,
    /// Wait up to `bookmark_wait_timeout_ms`, then fail closed with
    /// [`CausalReadWaitError::Timeout`].
    FailClosed,
}

/// Parameters for an async per-range causal read wait.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CausalReadWaitRequest {
    pub collection: String,
    pub range_id: u64,
    pub min_bookmark: RangeCausalBookmark,
    pub requires_index: bool,
    pub bookmark_wait_timeout_ms: u64,
    pub timeout_policy: CausalReadTimeoutPolicy,
    pub owner_addr: Option<String>,
}

/// Outcome of an async causal read wait on a local range.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CausalReadWaitOutcome {
    /// Local row store (and derived index when `requires_index == true`) covers
    /// the requested causal bookmark.
    Ready { snapshot: RangeWatermarkSnapshot },
    /// Causal wait expired under [`CausalReadTimeoutPolicy::WaitThenForward`];
    /// caller must forward to the range owner instead of serving stale hits.
    ForwardToOwner {
        collection: String,
        range_id: u64,
        owner_addr: Option<String>,
        required_epoch: u64,
        required_lsn: u64,
        observed: RangeWatermarkSnapshot,
        requires_index: bool,
    },
}

/// Typed fail-closed errors from an async causal read wait.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CausalReadWaitError {
    /// Causal wait timed out under [`CausalReadTimeoutPolicy::FailClosed`]
    /// before local row-store and/or index watermarks covered the bookmark.
    Timeout {
        collection: String,
        range_id: u64,
        required_epoch: u64,
        required_lsn: u64,
        observed: RangeWatermarkSnapshot,
        requires_index: bool,
        timeout_ms: u64,
    },
    /// Wire bookmark token failed validation or decoding.
    InvalidBookmark(RangeBookmarkError),
}

impl fmt::Display for CausalReadWaitError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Timeout {
                collection,
                range_id,
                required_epoch,
                required_lsn,
                observed,
                requires_index,
                timeout_ms,
            } => write!(
                f,
                "causal read wait timed out after {timeout_ms}ms for \
                 {collection}[range {range_id}] (required epoch={required_epoch} \
                 lsn={required_lsn} requires_index={requires_index}; \
                 observed epoch={} applied_lsn={} indexed_lsn={})",
                observed.ownership_epoch, observed.applied_lsn, observed.indexed_lsn
            ),
            Self::InvalidBookmark(err) => write!(f, "invalid causal bookmark: {err}"),
        }
    }
}

impl std::error::Error for CausalReadWaitError {}

struct LocalRangeSlot {
    update_lock: Mutex<()>,
    ownership_epoch: AtomicU64,
    applied_lsn: AtomicU64,
    indexed_lsn: AtomicU64,
    notify: Arc<tokio::sync::Notify>,
}

impl LocalRangeSlot {
    fn new() -> Self {
        Self {
            update_lock: Mutex::new(()),
            ownership_epoch: AtomicU64::new(0),
            applied_lsn: AtomicU64::new(0),
            indexed_lsn: AtomicU64::new(0),
            notify: Arc::new(tokio::sync::Notify::new()),
        }
    }
}

/// Concrete per-`(collection, range_id)` row-store (`applied_lsn`) and derived
/// index (`indexed_lsn`) watermark tracker with event-driven
/// `tokio::sync::Notify` wakeups and optional delegation to storage-layer
/// secondary (`IndexedWatermarkProvider`, e.g. `IndexStore`) and vector
/// (`TurboCollectionState`) index watermarks (ADR 0089 Step 6).
pub struct LocalRangeWatermarkTracker {
    slots: RwLock<BTreeMap<(String, u64), Arc<LocalRangeSlot>>>,
    index_provider: RwLock<Option<Arc<dyn IndexedWatermarkProvider>>>,
    turbo_states: RwLock<BTreeMap<String, Arc<TurboCollectionState>>>,
}

impl Default for LocalRangeWatermarkTracker {
    fn default() -> Self {
        Self::new()
    }
}

impl LocalRangeWatermarkTracker {
    pub fn new() -> Self {
        Self {
            slots: RwLock::new(BTreeMap::new()),
            index_provider: RwLock::new(None),
            turbo_states: RwLock::new(BTreeMap::new()),
        }
    }

    /// Construct a tracker delegating per-collection secondary index progress
    /// to `provider` (e.g. `IndexStore`).
    pub fn with_index_provider(provider: Arc<dyn IndexedWatermarkProvider>) -> Self {
        Self {
            slots: RwLock::new(BTreeMap::new()),
            index_provider: RwLock::new(Some(provider)),
            turbo_states: RwLock::new(BTreeMap::new()),
        }
    }

    /// Attach or replace the delegated secondary-index watermark provider,
    /// waking any parked waiters so they pick up the new notifier.
    pub fn set_index_provider(&self, provider: Option<Arc<dyn IndexedWatermarkProvider>>) {
        *self.index_provider.write() = provider;
        self.wake_all_slots();
    }

    /// Attach a `vector.turbo` [`TurboCollectionState`] for `collection` so
    /// causal reads observe its `indexed_lsn` and wake on `indexed_notify`.
    pub fn attach_turbo_state(
        &self,
        collection: impl Into<String>,
        state: Arc<TurboCollectionState>,
    ) {
        let collection = collection.into();
        self.turbo_states.write().insert(collection.clone(), state);
        self.wake_collection_slots(&collection);
    }

    /// Detach any [`TurboCollectionState`] registered for `collection`.
    pub fn detach_turbo_state(&self, collection: &str) -> Option<Arc<TurboCollectionState>> {
        let removed = self.turbo_states.write().remove(collection);
        if removed.is_some() {
            self.wake_collection_slots(collection);
        }
        removed
    }

    /// Monotonically advance `applied_lsn` for `(collection, range_id)` in the
    /// current ownership epoch (defaulting epoch to `1` once `applied_lsn > 0`
    /// so single-epoch callers interoperate with `rbm2.` bookmarks).
    pub fn record_applied_lsn(&self, collection: &str, range_id: u64, applied_lsn: u64) {
        let slot = self.get_or_create_slot(collection, range_id);
        let changed = {
            let _guard = slot.update_lock.lock();
            let cur_epoch = slot.ownership_epoch.load(Ordering::Acquire);
            let cur_lsn = slot.applied_lsn.load(Ordering::Acquire);
            let next_epoch = if applied_lsn > 0 && cur_epoch == 0 {
                1
            } else {
                cur_epoch
            };
            let next_lsn = cur_lsn.max(applied_lsn);
            if next_epoch == cur_epoch && next_lsn == cur_lsn {
                false
            } else {
                slot.ownership_epoch.store(next_epoch, Ordering::Release);
                slot.applied_lsn.store(next_lsn, Ordering::Release);
                true
            }
        };
        if changed {
            std::sync::atomic::fence(Ordering::SeqCst);
            slot.notify.notify_waiters();
        }
    }

    /// Monotonically advance `(ownership_epoch, applied_lsn)` for
    /// `(collection, range_id)`. Stale ownership epochs are ignored.
    pub fn record_applied_watermark(
        &self,
        collection: &str,
        range_id: u64,
        ownership_epoch: u64,
        applied_lsn: u64,
    ) {
        let slot = self.get_or_create_slot(collection, range_id);
        let changed = {
            let _guard = slot.update_lock.lock();
            let cur_epoch = slot.ownership_epoch.load(Ordering::Acquire);
            let cur_lsn = slot.applied_lsn.load(Ordering::Acquire);
            if ownership_epoch < cur_epoch {
                return;
            }
            let next_lsn = if ownership_epoch == cur_epoch {
                cur_lsn.max(applied_lsn)
            } else {
                applied_lsn
            };
            if ownership_epoch == cur_epoch && next_lsn == cur_lsn {
                false
            } else {
                slot.ownership_epoch
                    .store(ownership_epoch, Ordering::Release);
                slot.applied_lsn.store(next_lsn, Ordering::Release);
                true
            }
        };
        if changed {
            std::sync::atomic::fence(Ordering::SeqCst);
            slot.notify.notify_waiters();
        }
    }

    /// Monotonically advance `indexed_lsn` for `(collection, range_id)` and
    /// immediately wake all causal readers waiting on this range.
    pub fn record_indexed_lsn(&self, collection: &str, range_id: u64, indexed_lsn: u64) {
        let slot = self.get_or_create_slot(collection, range_id);
        let prev = slot.indexed_lsn.fetch_max(indexed_lsn, Ordering::Release);
        if indexed_lsn > prev {
            std::sync::atomic::fence(Ordering::SeqCst);
            slot.notify.notify_waiters();
        }
    }

    /// Current applied row-store LSN for `(collection, range_id)`.
    pub fn applied_lsn(&self, collection: &str, range_id: u64) -> u64 {
        self.slots
            .read()
            .get(&(collection.to_owned(), range_id))
            .map_or(0, |slot| slot.applied_lsn.load(Ordering::Acquire))
    }

    /// Effective `indexed_lsn` for `(collection, range_id)`, combining the
    /// range slot's local watermark with any attached secondary-index provider
    /// and/or `TurboCollectionState`.
    ///
    /// When both a secondary-index provider and a `TurboCollectionState` are
    /// attached for `collection`, the delegated watermark is the `min` of both
    /// so hybrid/vector reads never observe a lagging index ahead of the other.
    pub fn indexed_lsn(&self, collection: &str, range_id: u64) -> u64 {
        let local = self
            .slots
            .read()
            .get(&(collection.to_owned(), range_id))
            .map_or(0, |slot| slot.indexed_lsn.load(Ordering::Acquire));
        let provider = self.index_provider.read().clone();
        let turbo = self.turbo_states.read().get(collection).cloned();
        let delegated = match (provider, turbo) {
            (None, None) => 0,
            (Some(p), None) => p.collection_indexed_lsn(collection),
            (None, Some(t)) => t.indexed_lsn(),
            (Some(p), Some(t)) => p.collection_indexed_lsn(collection).min(t.indexed_lsn()),
        };
        local.max(delegated)
    }

    /// Atomic snapshot of `(ownership_epoch, applied_lsn, indexed_lsn)` for
    /// `(collection, range_id)`.
    pub fn snapshot(&self, collection: &str, range_id: u64) -> RangeWatermarkSnapshot {
        let (ownership_epoch, applied_lsn) = self
            .slots
            .read()
            .get(&(collection.to_owned(), range_id))
            .map_or((0, 0), |slot| {
                (
                    slot.ownership_epoch.load(Ordering::Acquire),
                    slot.applied_lsn.load(Ordering::Acquire),
                )
            });
        RangeWatermarkSnapshot {
            ownership_epoch,
            applied_lsn,
            indexed_lsn: self.indexed_lsn(collection, range_id),
        }
    }

    /// Await causal readiness for `request` using event-driven notifications.
    pub async fn wait_for_causal_read(
        &self,
        request: &CausalReadWaitRequest,
    ) -> Result<CausalReadWaitOutcome, CausalReadWaitError> {
        wait_for_causal_read_with_probe(self, request).await
    }

    fn get_or_create_slot(&self, collection: &str, range_id: u64) -> Arc<LocalRangeSlot> {
        let map_key = (collection.to_owned(), range_id);
        if let Some(slot) = self.slots.read().get(&map_key) {
            return Arc::clone(slot);
        }
        let mut guard = self.slots.write();
        Arc::clone(
            guard
                .entry(map_key)
                .or_insert_with(|| Arc::new(LocalRangeSlot::new())),
        )
    }

    fn wake_all_slots(&self) {
        let slots: Vec<Arc<LocalRangeSlot>> = self.slots.read().values().cloned().collect();
        std::sync::atomic::fence(Ordering::SeqCst);
        for slot in slots {
            slot.notify.notify_waiters();
        }
    }

    fn wake_collection_slots(&self, collection: &str) {
        let slots: Vec<Arc<LocalRangeSlot>> = self
            .slots
            .read()
            .iter()
            .filter(|((name, _), _)| name == collection)
            .map(|(_, slot)| Arc::clone(slot))
            .collect();
        std::sync::atomic::fence(Ordering::SeqCst);
        for slot in slots {
            slot.notify.notify_waiters();
        }
    }
}

impl RangeReadinessProbe for LocalRangeWatermarkTracker {
    fn watermark_snapshot(&self, collection: &str, range_id: u64) -> RangeWatermarkSnapshot {
        self.snapshot(collection, range_id)
    }

    fn readiness_notifiers(
        &self,
        collection: &str,
        range_id: u64,
        requires_index: bool,
    ) -> Vec<Arc<tokio::sync::Notify>> {
        let slot = self.get_or_create_slot(collection, range_id);
        let mut notifiers = Vec::with_capacity(if requires_index { 3 } else { 1 });
        notifiers.push(Arc::clone(&slot.notify));
        if requires_index {
            if let Some(provider) = self.index_provider.read().clone() {
                notifiers.push(provider.collection_indexed_notify(collection));
            }
            if let Some(turbo) = self.turbo_states.read().get(collection).cloned() {
                notifiers.push(turbo.indexed_notify());
            }
        }
        notifiers
    }
}

/// Live `rbm2` causal read waiter adapter backed by any [`RangeReadinessProbe`]
/// (such as [`LocalRangeWatermarkTracker`]).
#[derive(Clone)]
pub struct RangeCausalWaiter {
    probe: Arc<dyn RangeReadinessProbe>,
}

impl RangeCausalWaiter {
    pub fn new(probe: Arc<dyn RangeReadinessProbe>) -> Self {
        Self { probe }
    }

    pub fn probe(&self) -> &Arc<dyn RangeReadinessProbe> {
        &self.probe
    }

    /// Await causal readiness for a decoded sharded `rbm2.` bookmark request.
    pub async fn wait_for_bookmark(
        &self,
        request: &CausalReadWaitRequest,
    ) -> Result<CausalReadWaitOutcome, CausalReadWaitError> {
        wait_for_causal_read_with_probe(self.probe.as_ref(), request).await
    }

    /// Decode an untrusted wire bookmark token (`rbm2.`, `rbm1.`, or numeric
    /// LSN) via [`decode_bookmark_compat`] and await local readiness for
    /// `(collection, range_id)`.
    pub async fn wait_for_raw_bookmark(
        &self,
        collection: &str,
        range_id: u64,
        raw_bookmark: &str,
        requires_index: bool,
        bookmark_wait_timeout_ms: u64,
        timeout_policy: CausalReadTimeoutPolicy,
        owner_addr: Option<&str>,
    ) -> Result<CausalReadWaitOutcome, CausalReadWaitError> {
        let decoded =
            decode_bookmark_compat(raw_bookmark).map_err(CausalReadWaitError::InvalidBookmark)?;
        let (required_epoch, required_lsn) = match decoded {
            DecodedBookmark::Sharded(bookmark) => match bookmark.entry_for(collection, range_id) {
                Some(entry) => (entry.ownership_epoch, entry.range_lsn),
                None => {
                    return Ok(CausalReadWaitOutcome::Ready {
                        snapshot: self.probe.watermark_snapshot(collection, range_id),
                    });
                }
            },
            DecodedBookmark::LegacyLsn(min_lsn) => (0, min_lsn),
        };
        wait_for_target_with_probe(
            self.probe.as_ref(),
            collection,
            range_id,
            required_epoch,
            required_lsn,
            requires_index,
            bookmark_wait_timeout_ms,
            timeout_policy,
            non_empty_addr(owner_addr).map(str::to_owned),
        )
        .await
    }
}

/// Await local range readiness for `request` against any [`RangeReadinessProbe`].
pub async fn wait_for_causal_read_with_probe(
    probe: &(impl RangeReadinessProbe + ?Sized),
    request: &CausalReadWaitRequest,
) -> Result<CausalReadWaitOutcome, CausalReadWaitError> {
    let Some(entry) = request
        .min_bookmark
        .entry_for(&request.collection, request.range_id)
    else {
        return Ok(CausalReadWaitOutcome::Ready {
            snapshot: probe.watermark_snapshot(&request.collection, request.range_id),
        });
    };
    let owner_addr = non_empty_addr(request.owner_addr.as_deref()).map(str::to_owned);
    wait_for_target_with_probe(
        probe,
        &request.collection,
        request.range_id,
        entry.ownership_epoch,
        entry.range_lsn,
        request.requires_index,
        request.bookmark_wait_timeout_ms,
        request.timeout_policy,
        owner_addr,
    )
    .await
}

async fn wait_for_target_with_probe(
    probe: &(impl RangeReadinessProbe + ?Sized),
    collection: &str,
    range_id: u64,
    required_epoch: u64,
    required_lsn: u64,
    requires_index: bool,
    bookmark_wait_timeout_ms: u64,
    timeout_policy: CausalReadTimeoutPolicy,
    owner_addr: Option<String>,
) -> Result<CausalReadWaitOutcome, CausalReadWaitError> {
    let snapshot = probe.watermark_snapshot(collection, range_id);
    if snapshot.satisfies(required_epoch, required_lsn, requires_index) {
        return Ok(CausalReadWaitOutcome::Ready { snapshot });
    }

    if bookmark_wait_timeout_ms > 0 {
        let wait_fut = wait_for_watermark_target(
            probe,
            collection,
            range_id,
            required_epoch,
            required_lsn,
            requires_index,
        );
        if let Ok(ready_snapshot) =
            tokio::time::timeout(Duration::from_millis(bookmark_wait_timeout_ms), wait_fut).await
        {
            return Ok(CausalReadWaitOutcome::Ready {
                snapshot: ready_snapshot,
            });
        }
    }

    let observed = probe.watermark_snapshot(collection, range_id);
    if observed.satisfies(required_epoch, required_lsn, requires_index) {
        return Ok(CausalReadWaitOutcome::Ready { snapshot: observed });
    }

    match timeout_policy {
        CausalReadTimeoutPolicy::WaitThenForward => Ok(CausalReadWaitOutcome::ForwardToOwner {
            collection: collection.to_owned(),
            range_id,
            owner_addr,
            required_epoch,
            required_lsn,
            observed,
            requires_index,
        }),
        CausalReadTimeoutPolicy::FailClosed => Err(CausalReadWaitError::Timeout {
            collection: collection.to_owned(),
            range_id,
            required_epoch,
            required_lsn,
            observed,
            requires_index,
            timeout_ms: bookmark_wait_timeout_ms,
        }),
    }
}

async fn wait_for_watermark_target(
    probe: &(impl RangeReadinessProbe + ?Sized),
    collection: &str,
    range_id: u64,
    required_epoch: u64,
    required_lsn: u64,
    requires_index: bool,
) -> RangeWatermarkSnapshot {
    loop {
        let snapshot = probe.watermark_snapshot(collection, range_id);
        if snapshot.satisfies(required_epoch, required_lsn, requires_index) {
            return snapshot;
        }
        let notifiers = probe.readiness_notifiers(collection, range_id, requires_index);
        let mut futures: Vec<_> = notifiers
            .iter()
            .map(|notify| Box::pin(notify.notified()))
            .collect();
        for fut in &mut futures {
            let _ = fut.as_mut().enable();
        }
        std::sync::atomic::fence(Ordering::SeqCst);
        let snapshot = probe.watermark_snapshot(collection, range_id);
        if snapshot.satisfies(required_epoch, required_lsn, requires_index) {
            return snapshot;
        }
        std::future::poll_fn(|cx| {
            for fut in &mut futures {
                if fut.as_mut().poll(cx).is_ready() {
                    return std::task::Poll::Ready(());
                }
            }
            std::task::Poll::Pending
        })
        .await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use reddb_wire::replication::RangeBookmarkEntry;
    use std::thread;

    fn make_bookmark(
        catalog_version: u64,
        collection: &str,
        range_id: u64,
        epoch: u64,
        lsn: u64,
    ) -> RangeCausalBookmark {
        let entry = RangeBookmarkEntry::for_collection(collection, range_id, epoch, lsn);
        RangeCausalBookmark::single(catalog_version, entry)
            .expect("invariant: test bookmark entry is valid")
    }

    #[test]
    fn agent_memory_cross_region_write_waits_for_lagging_vector_index() {
        // Region A write produces an rbm2 wire token.
        let region_a_bookmark = make_bookmark(12, "agent_memories", 7, 3, 150);
        let wire_token = region_a_bookmark.encode_token();

        // Region B decodes the token; its row store already applied LSN 150,
        // while the HNSW vector index is still catching up from LSN 90.
        let decoded = RangeCausalBookmark::decode_token(&wire_token)
            .expect("invariant: region B decodes rbm2 bookmark");
        let coordinator = Arc::new(RangeCausalWaitCoordinator::new());
        let vector_key = RangeIndexWatermarkKey::new(
            "agent_memories",
            7,
            "embedding_hnsw",
            IndexKind::VectorAnn,
        );
        coordinator.advance_range_applied("agent_memories", 7, 3, 150);
        coordinator.advance_index_lsn(&vector_key, 90);

        let bg_coordinator = Arc::clone(&coordinator);
        let bg_key = vector_key.clone();
        let indexer = thread::spawn(move || {
            thread::sleep(Duration::from_millis(25));
            bg_coordinator.advance_index_lsn(&bg_key, 150);
        });

        let policy = ReadFreshnessPolicy::Causal {
            bookmark: decoded,
            wait_timeout_ms: 2_000,
            fallback: CausalLagFallback::ForwardToCurrentPath,
        };
        let decision = coordinator.evaluate_index_read(
            &vector_key,
            3,
            150,
            &policy,
            Some("http://region-a-owner:55055"),
        );
        indexer.join().expect("invariant: indexer thread completed");

        assert_eq!(
            decision,
            IndexReadGateDecision::ServeLocalFresh { served_lsn: 150 }
        );
        assert!(!decision.is_stale());
    }

    #[test]
    fn lagging_vector_index_timeout_honors_forward_fail_closed_and_explicit_stale() {
        let coordinator = RangeCausalWaitCoordinator::new();
        let key =
            RangeIndexWatermarkKey::new("agent_memories", 11, "vec_idx", IndexKind::VectorAnn);
        coordinator.advance_range_applied("agent_memories", 11, 2, 120);
        // Inject deterministic lag ceiling at LSN 40 while background reports 120.
        coordinator.set_index_lag_ceiling(&key, Some(40));
        coordinator.advance_index_lsn(&key, 120);
        assert_eq!(coordinator.index_watermark_lsn(&key), 40);

        let bookmark = make_bookmark(8, "agent_memories", 11, 2, 100);

        // 1. ForwardToCurrentPath forwards to owner (never exact row scan for VectorAnn).
        let forward_policy = ReadFreshnessPolicy::Causal {
            bookmark: bookmark.clone(),
            wait_timeout_ms: 15,
            fallback: CausalLagFallback::ForwardToCurrentPath,
        };
        let decision = coordinator.evaluate_index_read(
            &key,
            2,
            100,
            &forward_policy,
            Some("http://owner-region-a:55055"),
        );
        assert_eq!(
            decision,
            IndexReadGateDecision::ForwardToCurrent {
                target_addr: "http://owner-region-a:55055".to_owned(),
                reason: "local index behind causal bookmark",
            }
        );

        // 2. FailClosedUnavailable fails closed with UnavailableIndexLagging.
        let fail_closed_policy = ReadFreshnessPolicy::Causal {
            bookmark,
            wait_timeout_ms: 15,
            fallback: CausalLagFallback::FailClosedUnavailable,
        };
        let decision = coordinator.evaluate_index_read(
            &key,
            2,
            100,
            &fail_closed_policy,
            Some("http://owner-region-a:55055"),
        );
        assert_eq!(
            decision,
            IndexReadGateDecision::UnavailableIndexLagging {
                index_name: "vec_idx".to_owned(),
                required_lsn: 100,
                indexed_lsn: 40,
            }
        );

        // 3. ExplicitStaleSnapshot serves explicitly labeled stale metadata.
        let decision = coordinator.evaluate_index_read(
            &key,
            2,
            100,
            &ReadFreshnessPolicy::ExplicitStaleSnapshot,
            Some("http://owner-region-a:55055"),
        );
        assert_eq!(
            decision,
            IndexReadGateDecision::ServeExplicitStale {
                served_lsn: 40,
                behind_by_lsn: 60,
            }
        );
        assert!(decision.is_stale());

        // 4. Releasing the lag ceiling immediately exposes buffered LSN 120.
        coordinator.set_index_lag_ceiling(&key, None);
        assert_eq!(coordinator.index_watermark_lsn(&key), 120);
        let decision = coordinator.evaluate_index_read(
            &key,
            2,
            100,
            &fail_closed_policy,
            Some("http://owner-region-a:55055"),
        );
        assert_eq!(
            decision,
            IndexReadGateDecision::ServeLocalFresh { served_lsn: 120 }
        );
    }

    #[test]
    fn secondary_sql_index_falls_back_to_exact_row_scan_only_when_row_store_covers_bookmark() {
        let coordinator = RangeCausalWaitCoordinator::new();
        let sql_key =
            RangeIndexWatermarkKey::new("orders", 3, "idx_customer_id", IndexKind::SecondarySql);
        let bookmark = make_bookmark(4, "orders", 3, 2, 100);
        let policy = ReadFreshnessPolicy::Causal {
            bookmark,
            wait_timeout_ms: 10,
            fallback: CausalLagFallback::ForwardToCurrentPath,
        };

        // Row store lags (80 < 100) AND secondary index lags (50 < 100): must forward.
        coordinator.advance_range_applied("orders", 3, 2, 80);
        coordinator.advance_index_lsn(&sql_key, 50);
        let decision = coordinator.evaluate_index_read(
            &sql_key,
            2,
            100,
            &policy,
            Some("http://owner-orders:55055"),
        );
        assert_eq!(
            decision,
            IndexReadGateDecision::ForwardToCurrent {
                target_addr: "http://owner-orders:55055".to_owned(),
                reason: "local index behind causal bookmark",
            }
        );

        // Once row store reaches 120 while secondary index stays at 50, exact
        // local row scan is safe and preserves causality.
        coordinator.advance_range_applied("orders", 3, 2, 120);
        let decision = coordinator.evaluate_index_read(
            &sql_key,
            2,
            100,
            &policy,
            Some("http://owner-orders:55055"),
        );
        assert_eq!(
            decision,
            IndexReadGateDecision::FallbackToExactRowScan {
                applied_lsn: 120,
                indexed_lsn: 50,
                reason: "local secondary index behind causal bookmark; row store covers bookmark",
            }
        );
    }

    #[test]
    fn range_causal_gate_rejects_stale_index_after_region_kill_until_caught_up() {
        let coordinator = RangeCausalWaitCoordinator::new();
        let key = RangeIndexWatermarkKey::new(
            "agent_memories",
            5,
            "context_bm25",
            IndexKind::ContextText,
        );
        let bookmark = make_bookmark(9, "agent_memories", 5, 4, 200);
        let fail_closed = ReadFreshnessPolicy::Causal {
            bookmark: bookmark.clone(),
            wait_timeout_ms: 15,
            fallback: CausalLagFallback::FailClosedUnavailable,
        };
        let forward = ReadFreshnessPolicy::Causal {
            bookmark,
            wait_timeout_ms: 15,
            fallback: CausalLagFallback::ForwardToCurrentPath,
        };

        // Healthy region B replica initially covers the bookmark.
        coordinator.advance_range_applied("agent_memories", 5, 4, 200);
        coordinator.advance_index_lsn(&key, 200);
        assert_eq!(
            coordinator.evaluate_index_read(
                &key,
                4,
                200,
                &fail_closed,
                Some("http://region-a:55055"),
            ),
            IndexReadGateDecision::ServeLocalFresh { served_lsn: 200 }
        );

        // Region B process kill wipes in-memory index progress back to persisted
        // checkpoint LSN 110 (below required LSN 200).
        coordinator.reset_index_on_restart(&key, 110);
        assert_eq!(coordinator.index_watermark_lsn(&key), 110);

        // Neither FailClosedUnavailable nor ForwardToCurrentPath silently serves stale.
        assert_eq!(
            coordinator.evaluate_index_read(
                &key,
                4,
                200,
                &fail_closed,
                Some("http://region-a:55055"),
            ),
            IndexReadGateDecision::UnavailableIndexLagging {
                index_name: "context_bm25".to_owned(),
                required_lsn: 200,
                indexed_lsn: 110,
            }
        );
        assert_eq!(
            coordinator.evaluate_index_read(&key, 4, 200, &forward, Some("http://region-a:55055"),),
            IndexReadGateDecision::ForwardToCurrent {
                target_addr: "http://region-a:55055".to_owned(),
                reason: "local index behind causal bookmark",
            }
        );

        // Cold kill wiping all in-memory state rejects causal reads too; only
        // explicit opt-in receives labeled stale results.
        coordinator.reset_on_restart();
        assert_eq!(
            coordinator.range_applied_watermark("agent_memories", 5),
            (0, 0)
        );
        assert_eq!(
            coordinator.evaluate_index_read(
                &key,
                4,
                200,
                &ReadFreshnessPolicy::ExplicitStaleSnapshot,
                Some("http://region-a:55055"),
            ),
            IndexReadGateDecision::ServeExplicitStale {
                served_lsn: 0,
                behind_by_lsn: 200,
            }
        );

        // After replay + re-indexing catches up, local fresh reads resume.
        coordinator.advance_range_applied("agent_memories", 5, 4, 200);
        coordinator.advance_index_lsn(&key, 200);
        assert_eq!(
            coordinator.evaluate_index_read(
                &key,
                4,
                200,
                &fail_closed,
                Some("http://region-a:55055"),
            ),
            IndexReadGateDecision::ServeLocalFresh { served_lsn: 200 }
        );
    }

    #[test]
    fn strong_owner_bounded_staleness_and_range_applied_wait_enforce_bounds() {
        let coordinator = Arc::new(RangeCausalWaitCoordinator::new());
        let key = RangeIndexWatermarkKey::new("events", 2, "vec_idx", IndexKind::VectorAnn);
        coordinator.advance_range_applied("events", 2, 1, 50);
        coordinator.advance_index_lsn(&key, 50);
        coordinator.set_range_lag_ms("events", 2, 250);

        // Non-owner rejects StrongOwner locally and forwards to owner.
        assert_eq!(
            coordinator.evaluate_index_read(
                &key,
                1,
                50,
                &ReadFreshnessPolicy::StrongOwner,
                Some("http://owner-1:55055"),
            ),
            IndexReadGateDecision::ForwardToCurrent {
                target_addr: "http://owner-1:55055".to_owned(),
                reason: "strong owner read requires authoritative owner",
            }
        );

        // BoundedStaleness rejects lag 250ms > 100ms, admits lag 250ms <= 500ms.
        assert_eq!(
            coordinator.evaluate_index_read(
                &key,
                1,
                50,
                &ReadFreshnessPolicy::BoundedStaleness { max_lag_ms: 100 },
                Some("http://owner-1:55055"),
            ),
            IndexReadGateDecision::ForwardToCurrent {
                target_addr: "http://owner-1:55055".to_owned(),
                reason: "local replica exceeds bounded staleness",
            }
        );
        assert_eq!(
            coordinator.evaluate_index_read(
                &key,
                1,
                50,
                &ReadFreshnessPolicy::BoundedStaleness { max_lag_ms: 500 },
                Some("http://owner-1:55055"),
            ),
            IndexReadGateDecision::ServeLocalFresh { served_lsn: 50 }
        );

        // Marking local node as owner admits StrongOwner.
        coordinator.set_local_owner("events", 2, true);
        assert_eq!(
            coordinator.evaluate_index_read(
                &key,
                1,
                50,
                &ReadFreshnessPolicy::StrongOwner,
                Some("http://owner-1:55055"),
            ),
            IndexReadGateDecision::ServeLocalFresh { served_lsn: 50 }
        );

        // Range-applied waiter wakes on background WAL apply.
        let bg = Arc::clone(&coordinator);
        let applier = thread::spawn(move || {
            thread::sleep(Duration::from_millis(20));
            bg.advance_range_applied("events", 2, 2, 95);
        });
        let outcome = coordinator.wait_range_applied("events", 2, 2, 95, Duration::from_secs(2));
        applier.join().expect("invariant: applier thread completed");
        assert_eq!(
            outcome,
            RangeAppliedWaitOutcome::Covered {
                epoch: 2,
                applied_lsn: 95,
            }
        );
    }

    struct StubIndexedProvider {
        lsns: RwLock<BTreeMap<String, (AtomicU64, Arc<tokio::sync::Notify>)>>,
    }

    impl StubIndexedProvider {
        fn new() -> Self {
            Self {
                lsns: RwLock::new(BTreeMap::new()),
            }
        }

        fn advance(&self, collection: &str, lsn: u64) {
            let mut guard = self.lsns.write();
            let (counter, notify) = guard
                .entry(collection.to_owned())
                .or_insert_with(|| (AtomicU64::new(0), Arc::new(tokio::sync::Notify::new())));
            let prev = counter.fetch_max(lsn, Ordering::Release);
            let notify = Arc::clone(notify);
            drop(guard);
            if lsn > prev {
                std::sync::atomic::fence(Ordering::SeqCst);
                notify.notify_waiters();
            }
        }
    }

    impl IndexedWatermarkProvider for StubIndexedProvider {
        fn collection_indexed_lsn(&self, collection: &str) -> u64 {
            self.lsns
                .read()
                .get(collection)
                .map_or(0, |(counter, _)| counter.load(Ordering::Acquire))
        }

        fn collection_indexed_notify(&self, collection: &str) -> Arc<tokio::sync::Notify> {
            let mut guard = self.lsns.write();
            let (_, notify) = guard
                .entry(collection.to_owned())
                .or_insert_with(|| (AtomicU64::new(0), Arc::new(tokio::sync::Notify::new())));
            Arc::clone(notify)
        }
    }

    #[tokio::test]
    async fn lagging_index_waits_despite_applied_lsn_and_wakes_on_indexed_lsn() {
        let tracker = Arc::new(LocalRangeWatermarkTracker::new());
        tracker.record_applied_lsn("orders", 7, 10);
        tracker.record_indexed_lsn("orders", 7, 7);

        let min_bookmark = make_bookmark(3, "orders", 7, 1, 10);

        // Primary-key / direct store read (`requires_index = false`) proceeds
        // immediately once applied_lsn >= 10, even though indexed_lsn == 7.
        let direct_request = CausalReadWaitRequest {
            collection: "orders".to_owned(),
            range_id: 7,
            min_bookmark: min_bookmark.clone(),
            requires_index: false,
            bookmark_wait_timeout_ms: 0,
            timeout_policy: CausalReadTimeoutPolicy::FailClosed,
            owner_addr: Some("http://owner-a:55055".to_owned()),
        };
        let direct_outcome = tracker
            .wait_for_causal_read(&direct_request)
            .await
            .expect("direct lookup must proceed once applied_lsn covers bookmark");
        assert_eq!(
            direct_outcome,
            CausalReadWaitOutcome::Ready {
                snapshot: RangeWatermarkSnapshot {
                    ownership_epoch: 1,
                    applied_lsn: 10,
                    indexed_lsn: 7,
                },
            }
        );

        // Indexed read (`requires_index = true`) MUST WAIT while indexed_lsn == 7
        // even though applied_lsn == 10, and wake immediately once indexed_lsn reaches 10.
        let waiter = RangeCausalWaiter::new(tracker.clone());
        let indexed_request = CausalReadWaitRequest {
            collection: "orders".to_owned(),
            range_id: 7,
            min_bookmark,
            requires_index: true,
            bookmark_wait_timeout_ms: 2_000,
            timeout_policy: CausalReadTimeoutPolicy::FailClosed,
            owner_addr: Some("http://owner-a:55055".to_owned()),
        };
        let wait_task =
            tokio::spawn(async move { waiter.wait_for_bookmark(&indexed_request).await });

        // Give the waiter task time to park; it must NOT resolve early with stale index hits.
        tokio::time::sleep(Duration::from_millis(25)).await;
        assert!(
            !wait_task.is_finished(),
            "causal read with requires_index=true must wait while indexed_lsn=7 < 10"
        );

        // Firing record_indexed_lsn(..., 10) wakes the waiter immediately.
        let wake_start = Instant::now();
        tracker.record_indexed_lsn("orders", 7, 10);
        let indexed_outcome = wait_task
            .await
            .expect("invariant: waiter task joined")
            .expect("waiter must return Ready once indexed_lsn catches up");
        assert!(
            wake_start.elapsed() < Duration::from_millis(500),
            "event-driven wakeup should complete promptly"
        );
        assert_eq!(
            indexed_outcome,
            CausalReadWaitOutcome::Ready {
                snapshot: RangeWatermarkSnapshot {
                    ownership_epoch: 1,
                    applied_lsn: 10,
                    indexed_lsn: 10,
                },
            }
        );
    }

    #[tokio::test]
    async fn lagging_index_timeout_returns_forward_to_owner_or_fail_closed_error() {
        let tracker = Arc::new(LocalRangeWatermarkTracker::new());
        tracker.record_applied_lsn("orders", 9, 10);
        tracker.record_indexed_lsn("orders", 9, 7);

        let min_bookmark = make_bookmark(4, "orders", 9, 1, 10);
        let waiter = RangeCausalWaiter::new(tracker);

        // WaitThenForward returns ForwardToOwner when indexed_lsn stays < 10 past timeout.
        let forward_request = CausalReadWaitRequest {
            collection: "orders".to_owned(),
            range_id: 9,
            min_bookmark: min_bookmark.clone(),
            requires_index: true,
            bookmark_wait_timeout_ms: 25,
            timeout_policy: CausalReadTimeoutPolicy::WaitThenForward,
            owner_addr: Some("http://owner-region-a:55055".to_owned()),
        };
        let forward_outcome = waiter
            .wait_for_bookmark(&forward_request)
            .await
            .expect("WaitThenForward returns Ok(ForwardToOwner)");
        assert_eq!(
            forward_outcome,
            CausalReadWaitOutcome::ForwardToOwner {
                collection: "orders".to_owned(),
                range_id: 9,
                owner_addr: Some("http://owner-region-a:55055".to_owned()),
                required_epoch: 1,
                required_lsn: 10,
                observed: RangeWatermarkSnapshot {
                    ownership_epoch: 1,
                    applied_lsn: 10,
                    indexed_lsn: 7,
                },
                requires_index: true,
            }
        );

        // FailClosed returns a typed CausalReadWaitError::Timeout error.
        let fail_closed_request = CausalReadWaitRequest {
            collection: "orders".to_owned(),
            range_id: 9,
            min_bookmark,
            requires_index: true,
            bookmark_wait_timeout_ms: 25,
            timeout_policy: CausalReadTimeoutPolicy::FailClosed,
            owner_addr: Some("http://owner-region-a:55055".to_owned()),
        };
        let err = waiter
            .wait_for_bookmark(&fail_closed_request)
            .await
            .expect_err("FailClosed must return typed timeout error");
        assert_eq!(
            err,
            CausalReadWaitError::Timeout {
                collection: "orders".to_owned(),
                range_id: 9,
                required_epoch: 1,
                required_lsn: 10,
                observed: RangeWatermarkSnapshot {
                    ownership_epoch: 1,
                    applied_lsn: 10,
                    indexed_lsn: 7,
                },
                requires_index: true,
                timeout_ms: 25,
            }
        );
    }

    #[tokio::test]
    async fn delegated_index_provider_and_turbo_state_wake_causal_raw_bookmark_waiter() {
        let provider = Arc::new(StubIndexedProvider::new());
        let turbo = Arc::new(TurboCollectionState::new(
            4,
            crate::storage::engine::distance::DistanceMetric::Cosine,
        ));
        let tracker = Arc::new(LocalRangeWatermarkTracker::with_index_provider(
            provider.clone(),
        ));
        tracker.attach_turbo_state("agent_memories", Arc::clone(&turbo));

        // Applied LSN reaches 10; secondary index reaches 10; turbo vector index lags at 7.
        tracker.record_applied_lsn("agent_memories", 4, 10);
        provider.advance("agent_memories", 10);
        assert_eq!(turbo.advance_indexed_lsn(7), 7);

        // Effective indexed_lsn is min(10, 7) == 7 so hybrid/vector causal read waits.
        assert_eq!(tracker.indexed_lsn("agent_memories", 4), 7);

        let wire_token = make_bookmark(6, "agent_memories", 4, 1, 10).encode_token();
        let waiter = RangeCausalWaiter::new(tracker);
        let waiter_task = {
            let waiter = waiter.clone();
            tokio::spawn(async move {
                waiter
                    .wait_for_raw_bookmark(
                        "agent_memories",
                        4,
                        &wire_token,
                        true,
                        2_000,
                        CausalReadTimeoutPolicy::FailClosed,
                        None,
                    )
                    .await
            })
        };

        tokio::time::sleep(Duration::from_millis(25)).await;
        assert!(
            !waiter_task.is_finished(),
            "hybrid causal read must wait while turbo vector index lags at 7"
        );

        assert_eq!(turbo.advance_indexed_lsn(10), 10);
        let outcome = waiter_task
            .await
            .expect("invariant: waiter task joined")
            .expect("waiter must return Ready once turbo catches up");
        assert_eq!(
            outcome,
            CausalReadWaitOutcome::Ready {
                snapshot: RangeWatermarkSnapshot {
                    ownership_epoch: 1,
                    applied_lsn: 10,
                    indexed_lsn: 10,
                },
            }
        );

        // Legacy numeric LSN works through the compat adapter; corrupt tokens fail closed.
        let legacy_ready = waiter
            .wait_for_raw_bookmark(
                "agent_memories",
                4,
                "10",
                true,
                0,
                CausalReadTimeoutPolicy::FailClosed,
                None,
            )
            .await
            .expect("legacy numeric bookmark covered at lsn 10");
        assert_eq!(
            legacy_ready,
            CausalReadWaitOutcome::Ready {
                snapshot: RangeWatermarkSnapshot {
                    ownership_epoch: 1,
                    applied_lsn: 10,
                    indexed_lsn: 10,
                },
            }
        );

        let bad_err = waiter
            .wait_for_raw_bookmark(
                "agent_memories",
                4,
                "not-a-bookmark",
                true,
                0,
                CausalReadTimeoutPolicy::FailClosed,
                None,
            )
            .await
            .expect_err("corrupt wire token must fail closed");
        assert_eq!(
            bad_err,
            CausalReadWaitError::InvalidBookmark(RangeBookmarkError::InvalidPrefix)
        );
    }
}
