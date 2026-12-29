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
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::{Mutex, RwLock};
use reddb_wire::replication::RangeCausalBookmark;
use serde::{Deserialize, Serialize};

use crate::replication::lsn_wait::{LsnWaitRegistry, LsnWatermark, WaitParkOutcome};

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
}
