//! Segment Manager
//!
//! Manages the lifecycle of unified segments: creation, sealing, consolidation,
//! and archival. Coordinates writes to growing segments and queries across
//! all segments.
//!
//! # Responsibilities
//!
//! - Route writes to the active growing segment
//! - Auto-seal segments when thresholds are met
//! - Coordinate queries across multiple segments
//! - Paced consolidation of sealed segments (ADR 0073 §5)
//! - Archive old segments to cold storage

#![allow(clippy::too_many_arguments)] // Relocated native host entrypoints.

mod backing;
pub use backing::{
    BackingRefusal, BackingReservation, BorrowedDocumentScanItem, BorrowedDocumentScanMetrics,
    CleanBackingCut, PagedEntityCursor, PinnedBackingView, ProjectedGroupScanItem,
};
mod graph_index_merge;

use parking_lot::RwLock;
use std::cell::UnsafeCell;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Weak};

use super::entity::{EntityId, EntityKind, UnifiedEntity};
use super::metadata::{Metadata, MetadataFields, MetadataFilter, MetadataValue};
use super::segment::{
    GraphEntityKind, GrowingSegment, ResidentSummary, SegmentConfig, SegmentError, SegmentId,
    SegmentScanCursor, SegmentState, UnifiedSegment, ZoneColPred,
};
use super::visibility_map::VisibilityMap;
use crate::storage::visibility::entity_visible_with_context;
use crate::transaction::read::SnapshotContext;

/// Fraction of a collection's sealed entities that must be tombstoned before
/// consolidation is worth its cost.
///
/// Tunable implementation constant, not a contract: it is surfaced read-only in
/// `red.stats` so an operator can see what the engine decided, and it may move
/// between releases without notice.
pub const CONSOLIDATION_TOMBSTONE_RATIO: f64 = 0.20;

/// Fraction of a collection's sealed bytes that consolidation would return to
/// the budget (dead entity payloads plus the tombstone sets that bury them)
/// before consolidation is worth its cost. See [`CONSOLIDATION_TOMBSTONE_RATIO`]
/// on tunability.
pub const CONSOLIDATION_FRAGMENTATION_RATIO: f64 = 0.30;

/// Entities copied into the merged segment per maintenance tick.
///
/// ADR 0038 §3: consolidation is paced. A tick copies at most this many
/// entities and returns; the half-built merged segment is carried to the next
/// tick. No consolidation ever runs to completion in one unbounded pass.
pub const CONSOLIDATION_ENTITIES_PER_TICK: usize = 4_096;

/// How long VACUUM waits in total for queries that read a segment in batches.
const SCAN_END_WAIT: std::time::Duration =
    std::time::Duration::from_millis(if cfg!(test) { 20 } else { 1_000 });
const SCAN_END_POLL: std::time::Duration = std::time::Duration::from_millis(5);

/// Configuration for the segment manager
#[derive(Debug, Clone)]
pub struct ManagerConfig {
    /// Segment configuration
    pub segment_config: SegmentConfig,
    /// Maximum number of sealed segments before consolidation
    pub max_sealed_segments: usize,
    /// Idle time (seconds) before auto-sealing
    pub idle_seal_secs: u64,
    /// Enable paced sealed-segment consolidation
    pub enable_consolidation: bool,
    /// Entities copied per maintenance tick while a consolidation is running
    pub consolidation_entities_per_tick: usize,
    /// Enable background archival
    pub enable_archival: bool,
    /// Age threshold for archival (seconds)
    pub archive_age_secs: u64,
    /// Track per-entity dirty revision logs for incremental paged checkpoints.
    /// Disabled automatically by non-paged (embedded/in-memory) stores.
    pub track_checkpoint_mutations: bool,
    /// Seal a full growing segment also between batches, not only between
    /// single rows. For stores whose rows never leave the memory: one segment
    /// with all rows needs a second copy of its tables to grow or to be cleaned
    /// (B-880).
    pub seal_between_batches: bool,
}

impl Default for ManagerConfig {
    fn default() -> Self {
        Self {
            segment_config: SegmentConfig::default(),
            max_sealed_segments: 10,
            idle_seal_secs: 300, // 5 minutes
            enable_consolidation: true,
            consolidation_entities_per_tick: CONSOLIDATION_ENTITIES_PER_TICK,
            enable_archival: true,
            archive_age_secs: 86400 * 7, // 7 days
            track_checkpoint_mutations: true,
            seal_between_batches: false,
        }
    }
}

/// Consolidation counters for one collection (ADR 0073 §5).
///
/// These replace the `compact_ops` counter, which only ever counted a
/// do-nothing branch.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ConsolidationStats {
    /// Consolidations that crossed a threshold and began copying.
    pub runs_started: u64,
    /// Consolidations that finished the swap.
    pub runs_completed: u64,
    /// Source segments retired by a completed swap.
    pub segments_merged: u64,
    /// Tombstones garbage-collected by completed swaps.
    pub tombstones_reclaimed: u64,
    /// Logical source-to-merged footprint reduction; readers may retain sources.
    pub bytes_reclaimed: u64,
}

/// Manager statistics
#[derive(Debug, Clone, Default)]
pub struct ManagerStats {
    /// Total entities across all segments
    pub total_entities: usize,
    /// Number of growing segments
    pub growing_count: usize,
    /// Number of sealed segments
    pub sealed_count: usize,
    /// Number of archived segments
    pub archived_count: usize,
    /// Total memory usage
    pub total_memory_bytes: usize,
    /// Number of seal operations
    pub seal_ops: u64,
    /// Consolidation counters
    pub consolidation: ConsolidationStats,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SegmentScanStats {
    pub segments_total: u64,
    pub segments_scanned: u64,
    pub segments_pruned: u64,
}

/// Lifecycle events for monitoring
#[derive(Debug, Clone)]
pub enum LifecycleEvent {
    SegmentCreated(SegmentId),
    SegmentSealed(SegmentId),
    SegmentConsolidated {
        source: Vec<SegmentId>,
        target: SegmentId,
    },
    SegmentArchived(SegmentId),
    EntityInserted(EntityId, SegmentId),
    EntityDeleted(EntityId, SegmentId),
}

/// A consolidation in flight, carried across maintenance ticks.
///
/// The merged segment is built off to the side and is invisible to readers
/// until the swap. Nothing here is durable: sealed segments are the truth (via
/// the normal checkpoint path), so a crash mid-consolidation simply drops this
/// state and the next boot starts over.
struct Consolidation {
    /// Source segments, frozen when the run started.
    sources: Vec<SourceProgress>,
    /// Id reserved for the merged segment.
    merged_id: SegmentId,
    /// The half-built merged segment.
    merged: GrowingSegment,
    /// Index into `sources` of the segment currently being copied.
    cursor: usize,
    /// Live ids of `sources[cursor]`, snapshotted when that source was opened.
    pending_ids: Vec<EntityId>,
    /// How many of `pending_ids` have been consumed.
    pending_cursor: usize,
    /// Entities copied so far, across every tick of this run.
    entities_copied: u64,
}

/// Per-source bookkeeping for a consolidation in flight.
struct SourceProgress {
    id: SegmentId,
    /// Ids copied out of this source into the merged segment.
    copied: Vec<EntityId>,
    /// The source's mutation counter when the run opened it, and `None` before
    /// that. The swap brings every row that was deleted or changed since then
    /// up to date.
    ///
    /// Recording this when the source is *opened*, not when it is drained, is
    /// what makes the check sound: a row deleted between two copy ticks would
    /// otherwise be invisible to the swap and get resurrected.
    revision_at_open: Option<u64>,
}

struct PhysicalRootCacheEntry {
    segments: Vec<(u64, u64)>,
    seed: u64,
    root: u64,
}

/// Resumable physical maintenance positions. Weak sources let consolidation
/// release retired payloads; a later sweep revisits any replacement segments.
#[doc(hidden)]
pub struct PhysicalScanCursor {
    sources: Vec<(Weak<ShardedRwLock<GrowingSegment>>, SegmentScanCursor)>,
    source: usize,
}

#[derive(Default)]
struct MetadataExpiryIndex {
    by_deadline: BTreeSet<(u64, EntityId)>,
    by_entity: HashMap<EntityId, u64>,
}

/// `RwLock<MetadataExpiryIndex>` paired with lock-free atomics synchronized
/// automatically on every write-guard drop so hot point-read paths check
/// `has_any_metadata_expiry_versions()` with zero locks (`M-14`, `B-95`).
///
/// `historical_retained` is stored with `Release` BEFORE `count` drops to `0`
/// on guard drop so lock-free readers checking `count != 0 || historical_retained`
/// can never observe a transient `(0, false)` window during a concurrent sweep.
#[derive(Default)]
struct TrackedMetadataExpiry {
    inner: RwLock<MetadataExpiryIndex>,
    count: AtomicUsize,
    historical_retained: AtomicBool,
}

struct TrackedMetadataExpiryWriteGuard<'a> {
    guard: parking_lot::RwLockWriteGuard<'a, MetadataExpiryIndex>,
    count: &'a AtomicUsize,
    historical_retained: &'a AtomicBool,
}

impl TrackedMetadataExpiryWriteGuard<'_> {
    #[inline]
    fn replace(&mut self, entity_id: EntityId, deadline_ms: Option<u64>) {
        let had_previous = self.guard.replace_inner(entity_id, deadline_ms);
        if deadline_ms.is_none() && had_previous {
            self.historical_retained.store(true, Ordering::Release);
        }
    }

    #[inline]
    fn mark_historical_retained(&self) {
        self.historical_retained.store(true, Ordering::Release);
    }

    #[inline]
    fn replace_all(&mut self, entries: &[(u64, EntityId)]) {
        self.guard.replace_all(entries);
    }
}

impl std::ops::Deref for TrackedMetadataExpiryWriteGuard<'_> {
    type Target = MetadataExpiryIndex;
    #[inline]
    fn deref(&self) -> &Self::Target {
        &self.guard
    }
}

impl std::ops::DerefMut for TrackedMetadataExpiryWriteGuard<'_> {
    #[inline]
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.guard
    }
}

impl Drop for TrackedMetadataExpiryWriteGuard<'_> {
    #[inline]
    fn drop(&mut self) {
        self.count
            .store(self.guard.by_entity.len(), Ordering::Release);
    }
}

impl TrackedMetadataExpiry {
    #[inline]
    fn read(&self) -> parking_lot::RwLockReadGuard<'_, MetadataExpiryIndex> {
        self.inner.read()
    }

    #[inline]
    fn write(&self) -> TrackedMetadataExpiryWriteGuard<'_> {
        TrackedMetadataExpiryWriteGuard {
            guard: self.inner.write(),
            count: &self.count,
            historical_retained: &self.historical_retained,
        }
    }

    #[inline]
    fn scheduled_count(&self) -> usize {
        self.count.load(Ordering::Acquire)
    }

    #[inline]
    fn has_any_or_historical(&self) -> bool {
        self.count.load(Ordering::Acquire) != 0 || self.historical_retained.load(Ordering::Acquire)
    }
}

impl MetadataExpiryIndex {
    fn replace_inner(&mut self, entity_id: EntityId, deadline_ms: Option<u64>) -> bool {
        let had_previous = if let Some(previous_ms) = self.by_entity.remove(&entity_id) {
            self.by_deadline.remove(&(previous_ms, entity_id));
            true
        } else {
            false
        };
        if let Some(deadline_ms) = deadline_ms {
            self.by_deadline.insert((deadline_ms, entity_id));
            self.by_entity.insert(entity_id, deadline_ms);
        }
        had_previous
    }

    fn expired(&self, now_ms: u64, limit: usize) -> Vec<EntityId> {
        if limit == 0 {
            return Vec::new();
        }
        self.by_deadline
            .range(..=(now_ms, EntityId::new(u64::MAX)))
            .map(|(_, entity_id)| *entity_id)
            .take(limit)
            .collect()
    }

    fn expired_entries_after(
        &self,
        now_ms: u64,
        after: Option<(u64, EntityId)>,
        limit: usize,
    ) -> Vec<(u64, EntityId)> {
        if limit == 0 {
            return Vec::new();
        }
        let upper = (now_ms, EntityId::new(u64::MAX));
        let start = match after {
            Some(cursor) => {
                if cursor >= upper {
                    return Vec::new();
                }
                std::ops::Bound::Excluded(cursor)
            }
            None => std::ops::Bound::Unbounded,
        };
        self.by_deadline
            .range((start, std::ops::Bound::Included(upper)))
            .copied()
            .take(limit)
            .collect()
    }

    fn deadline_for(&self, entity_id: EntityId) -> Option<u64> {
        self.by_entity.get(&entity_id).copied()
    }

    fn entries(&self) -> Vec<(u64, EntityId)> {
        self.by_deadline.iter().copied().collect()
    }

    fn replace_all(&mut self, entries: &[(u64, EntityId)]) {
        self.by_deadline.clear();
        self.by_entity.clear();
        for &(deadline_ms, entity_id) in entries {
            self.by_deadline.insert((deadline_ms, entity_id));
            self.by_entity.insert(entity_id, deadline_ms);
        }
    }
}

fn metadata_u64(value: &MetadataValue) -> Option<u64> {
    match value {
        MetadataValue::Int(value) if *value >= 0 => Some(*value as u64),
        MetadataValue::Timestamp(value) => Some(*value),
        MetadataValue::Float(value)
            if value.is_finite()
                && value.is_sign_positive()
                && value.fract().abs() < f64::EPSILON
                && *value <= u64::MAX as f64 =>
        {
            Some(value.trunc() as u64)
        }
        MetadataValue::String(value) => value.parse().ok(),
        _ => None,
    }
}

/// Calculate the absolute expiration deadline in unix milliseconds.
///
/// When `_expires_at` is present, it is the single authoritative millisecond
/// deadline anchored at write/renewal time — never clamped down by
/// whole-second `entity.created_at * 1000 + _ttl_ms` truncation. `_ttl_ms` and
/// `_ttl` remain as a legacy fallback for persisted rows that predate
/// authoritative `_expires_at` and continue to carry relative duration for
/// explicit TTL renewal.
pub fn metadata_expiry_deadline_ms(entity: &UnifiedEntity, metadata: &Metadata) -> Option<u64> {
    if let Some(absolute_ms) = metadata.get("_expires_at").and_then(metadata_u64) {
        return Some(absolute_ms);
    }
    let ttl_ms = metadata.get("_ttl_ms").and_then(metadata_u64).or_else(|| {
        metadata
            .get("_ttl")
            .and_then(metadata_u64)
            .and_then(|seconds| seconds.checked_mul(1_000))
    })?;
    Some(
        entity
            .created_at
            .saturating_mul(1_000)
            .saturating_add(ttl_ms),
    )
}

impl PhysicalScanCursor {
    #[doc(hidden)]
    pub fn finished(&self) -> bool {
        self.source == self.sources.len()
    }
}

/// Roughly 64 MiB of hint entries per collection at the cap.
const LIVE_ROW_VERSION_HINTS_MAX: usize = 2_000_000;

/// Where the live versions of replaced rows are: logical id to physical id.
/// Two halves bound it. When the newer half is full it takes the place of the
/// older one, so the rows written last keep their hints. One map that was
/// emptied when full sent the next readers of every row to a scan.
#[derive(Default)]
struct LiveRowVersionHints {
    newer: HashMap<EntityId, EntityId>,
    older: HashMap<EntityId, EntityId>,
}

impl LiveRowVersionHints {
    fn get(&self, logical_id: EntityId) -> Option<EntityId> {
        self.newer
            .get(&logical_id)
            .or_else(|| self.older.get(&logical_id))
            .copied()
    }

    fn remember(&mut self, logical_id: EntityId, physical_id: EntityId, max: usize) {
        if self.newer.len() >= max / 2 {
            self.older = std::mem::take(&mut self.newer);
        }
        self.newer.insert(logical_id, physical_id);
    }

    /// A hint that is already present was written with a newer version. Hints
    /// from a walk only use free room of the older half.
    fn remember_walked(&mut self, logical_id: EntityId, physical_id: EntityId, max: usize) -> bool {
        if self.older.len() >= max / 2 {
            return false;
        }
        if !self.newer.contains_key(&logical_id) {
            self.older.entry(logical_id).or_insert(physical_id);
        }
        true
    }
}

struct UuidCheck {
    signature: [u8; 32],
    segments: Vec<(u64, u64)>,
}

/// 128-byte cache-line-pair padded mutex preventing false sharing across
/// adjacent PK stripes on x86 adjacent-line prefetchers and ARM64 128B L2 lines.
#[repr(align(128))]
pub struct CachePaddedMutex(parking_lot::Mutex<()>);

impl CachePaddedMutex {
    pub const fn new() -> Self {
        Self(parking_lot::Mutex::new(()))
    }

    pub fn lock(&self) -> parking_lot::MutexGuard<'_, ()> {
        self.0.lock()
    }
}

impl Default for CachePaddedMutex {
    fn default() -> Self {
        Self::new()
    }
}

/// 128-byte cache-line-pair padded wrapper (`#[repr(align(128))]`) preventing
/// cross-core L1/L2 false sharing between write-hot atomic counters and
/// read-hot segment locks.
#[repr(align(128))]
struct CachePadded<T>(T);

impl<T> CachePadded<T> {
    const fn new(value: T) -> Self {
        Self(value)
    }
}

impl<T> std::ops::Deref for CachePadded<T> {
    type Target = T;

    #[inline]
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

/// Number of 128-byte-padded reader lock slots inside [`ShardedRwLock`].
/// Eliminates cross-core MESI cache-line bouncing across 2..=16 concurrent
/// reader threads on read-mostly segment structures (`M-14`).
const SHARDED_RWLOCK_SLOTS: usize = 16;

static NEXT_SHARDED_RWLOCK_THREAD_SLOT: AtomicUsize = AtomicUsize::new(0);

#[inline]
fn sharded_rwlock_thread_slot() -> usize {
    thread_local! {
        static SLOT: usize = NEXT_SHARDED_RWLOCK_THREAD_SLOT.fetch_add(1, Ordering::Relaxed)
            & (SHARDED_RWLOCK_SLOTS - 1);
    }
    SLOT.with(|s| *s)
}

#[repr(align(128))]
struct PaddedReadSlot(RwLock<()>);

/// Reader-sharded `RwLock` with 16 cache-line-pair-padded (`#[repr(align(128))]`)
/// reader slots. Readers only touch their own thread-assigned 128-byte cache line
/// (zero cross-core coherence traffic); writers acquire all 16 slots in strict
/// ascending order `0..16` (deadlock-free, strictly mutually exclusive).
struct ShardedRwLock<T> {
    slots: [PaddedReadSlot; SHARDED_RWLOCK_SLOTS],
    data: UnsafeCell<T>,
}

// SAFETY: Synchronizes shared `&T` access via per-slot read guards and exclusive
// `&mut T` access via all-slot write guards, matching `parking_lot::RwLock<T>`.
unsafe impl<T: Send> Send for ShardedRwLock<T> {}
unsafe impl<T: Send + Sync> Sync for ShardedRwLock<T> {}

struct ShardedRwLockReadGuard<'a, T> {
    _guard: parking_lot::RwLockReadGuard<'a, ()>,
    data: &'a T,
}

impl<T> std::ops::Deref for ShardedRwLockReadGuard<'_, T> {
    type Target = T;

    #[inline]
    fn deref(&self) -> &Self::Target {
        self.data
    }
}

struct ShardedRwLockWriteGuard<'a, T> {
    _guards: [parking_lot::RwLockWriteGuard<'a, ()>; SHARDED_RWLOCK_SLOTS],
    data: &'a mut T,
}

impl<T> std::ops::Deref for ShardedRwLockWriteGuard<'_, T> {
    type Target = T;

    #[inline]
    fn deref(&self) -> &Self::Target {
        self.data
    }
}

impl<T> std::ops::DerefMut for ShardedRwLockWriteGuard<'_, T> {
    #[inline]
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.data
    }
}

impl<T> ShardedRwLock<T> {
    fn new(value: T) -> Self {
        Self {
            slots: std::array::from_fn(|_| PaddedReadSlot(RwLock::new(()))),
            data: UnsafeCell::new(value),
        }
    }

    #[inline]
    fn read(&self) -> ShardedRwLockReadGuard<'_, T> {
        let guard = self.slots[sharded_rwlock_thread_slot()].0.read_recursive();
        // SAFETY: Holding any slot's read guard excludes all writers.
        ShardedRwLockReadGuard {
            _guard: guard,
            data: unsafe { &*self.data.get() },
        }
    }

    #[inline]
    fn read_recursive(&self) -> ShardedRwLockReadGuard<'_, T> {
        self.read()
    }

    #[inline]
    fn get_mut(&mut self) -> &mut T {
        self.data.get_mut()
    }

    #[inline]
    fn try_read(&self) -> Option<ShardedRwLockReadGuard<'_, T>> {
        let guard = self.slots[sharded_rwlock_thread_slot()]
            .0
            .try_read_recursive()?;
        // SAFETY: Holding any slot's read guard excludes all writers.
        Some(ShardedRwLockReadGuard {
            _guard: guard,
            data: unsafe { &*self.data.get() },
        })
    }

    #[inline]
    fn try_read_recursive(&self) -> Option<ShardedRwLockReadGuard<'_, T>> {
        self.try_read()
    }

    #[inline]
    fn write(&self) -> ShardedRwLockWriteGuard<'_, T> {
        let guards = std::array::from_fn(|i| self.slots[i].0.write());
        // SAFETY: Holding all 16 write guards in ascending order guarantees
        // exclusive access against all readers and all other writers.
        ShardedRwLockWriteGuard {
            _guards: guards,
            data: unsafe { &mut *self.data.get() },
        }
    }

    #[inline]
    fn try_write(&self) -> Option<ShardedRwLockWriteGuard<'_, T>> {
        let mut acquired: [Option<parking_lot::RwLockWriteGuard<'_, ()>>; SHARDED_RWLOCK_SLOTS] =
            std::array::from_fn(|_| None);
        for (i, slot) in self.slots.iter().enumerate() {
            match slot.0.try_write() {
                Some(guard) => acquired[i] = Some(guard),
                None => return None,
            }
        }
        let guards = acquired.map(|g| g.expect("all slots acquired"));
        // SAFETY: Holding all 16 write guards guarantees exclusive access.
        Some(ShardedRwLockWriteGuard {
            _guards: guards,
            data: unsafe { &mut *self.data.get() },
        })
    }

    #[inline]
    fn try_write_for(
        &self,
        timeout: std::time::Duration,
    ) -> Option<ShardedRwLockWriteGuard<'_, T>> {
        let mut deadline: Option<std::time::Instant> = None;
        let mut acquired: [Option<parking_lot::RwLockWriteGuard<'_, ()>>; SHARDED_RWLOCK_SLOTS] =
            std::array::from_fn(|_| None);
        for (i, slot) in self.slots.iter().enumerate() {
            if let Some(guard) = slot.0.try_write() {
                acquired[i] = Some(guard);
                continue;
            }
            let dl = match deadline {
                Some(dl) => dl,
                None => match std::time::Instant::now().checked_add(timeout) {
                    Some(dl) => *deadline.insert(dl),
                    None => {
                        acquired[i] = Some(slot.0.write());
                        continue;
                    }
                },
            };
            match slot.0.try_write_until(dl) {
                Some(guard) => acquired[i] = Some(guard),
                None => return None,
            }
        }
        let guards = acquired.map(|g| g.expect("all slots acquired"));
        // SAFETY: Holding all 16 write guards in ascending order guarantees
        // exclusive access against all readers and all other writers.
        Some(ShardedRwLockWriteGuard {
            _guards: guards,
            data: unsafe { &mut *self.data.get() },
        })
    }
}

impl UnifiedSegment for Arc<ShardedRwLock<GrowingSegment>> {
    fn id(&self) -> SegmentId {
        self.read().id()
    }

    fn state(&self) -> SegmentState {
        self.read().state()
    }

    fn collection(&self) -> &str {
        "unknown"
    }

    fn stats(&self) -> super::segment::SegmentStats {
        self.read().stats()
    }

    fn entity_count(&self) -> usize {
        self.read().entity_count()
    }

    fn contains(&self, id: EntityId) -> bool {
        self.read().contains(id)
    }

    fn get(&self, _id: EntityId) -> Option<&UnifiedEntity> {
        None
    }

    fn get_mut(&mut self, _id: EntityId) -> Option<&mut UnifiedEntity> {
        None
    }

    fn insert(&mut self, entity: UnifiedEntity) -> Result<EntityId, SegmentError> {
        self.write().insert(entity)
    }

    fn update(&mut self, entity: UnifiedEntity) -> Result<(), SegmentError> {
        self.write().update(entity)
    }

    fn update_hot(
        &mut self,
        entity: UnifiedEntity,
        modified_columns: &[String],
    ) -> Result<(), SegmentError> {
        self.write().update_hot(entity, modified_columns)
    }

    fn delete(&mut self, id: EntityId) -> Result<bool, SegmentError> {
        self.write().delete(id)
    }

    fn get_metadata(&self, id: EntityId) -> Option<Metadata> {
        self.read().get_metadata(id)
    }

    fn set_metadata(&mut self, id: EntityId, metadata: Metadata) -> Result<(), SegmentError> {
        self.write().set_metadata(id, metadata)
    }

    fn seal(&mut self) -> Result<(), SegmentError> {
        self.write().seal()
    }

    fn should_seal(&self, config: &SegmentConfig) -> bool {
        self.read().should_seal(config)
    }

    fn iter(&self) -> Box<dyn Iterator<Item = &UnifiedEntity> + '_> {
        Box::new(std::iter::empty())
    }

    fn iter_kind(&self, _kind_filter: &str) -> Box<dyn Iterator<Item = &UnifiedEntity> + '_> {
        Box::new(std::iter::empty())
    }

    fn filter_metadata(&self, filters: &[(String, MetadataFilter)]) -> Vec<EntityId> {
        self.read().filter_metadata(filters)
    }
}

/// Bounded cap on distinct observed custom row field names tracked per
/// collection for semi-structured (`FLEXIBLE`) missing-field evaluation.
const MAX_OBSERVED_EXTRA_ROW_FIELDS: usize = 4_096;

/// Number of primary-key hash stripes for single-row constraint admission.
/// Power of two so stripe selection is a single bitmask after hashing.
pub const ROW_CONSTRAINT_STRIPES: usize = 64;

/// Segment manager for a collection
pub struct SegmentManager {
    /// Statement-scoped constraint admission. Reentrant because SQL upserts
    /// invoke the same typed mutation APIs while holding this collection gate.
    row_constraint_lock: Arc<parking_lot::ReentrantMutex<()>>,
    /// Coordinates exclusive collection-wide constraint holders (`write`) with
    /// concurrent single-PK striped inserts (`read` + per-stripe mutex).
    row_constraint_stripe_gate: Arc<RwLock<()>>,
    row_constraint_stripes: Arc<[CachePaddedMutex; ROW_CONSTRAINT_STRIPES]>,
    row_update_gate: Arc<RwLock<()>>,
    /// Collection name
    collection: String,
    change_watches: Arc<super::change_watch::ChangeWatches>,
    /// Configuration
    config: ManagerConfig,
    /// Next segment ID counter
    next_segment_id: AtomicU64,
    /// Write-hot atomic counters isolated on dedicated 64-byte cache lines so
    /// concurrent inserts/deletes never bounce the L1 lines holding `growing`
    /// or `sealed` read locks.
    next_entity_id: CachePadded<AtomicU64>,
    next_sequence_id: CachePadded<AtomicU64>,
    /// Per-table auto-increment row ID (1, 2, 3... per collection)
    next_row_id: CachePadded<AtomicU64>,
    /// Hot-path entity counter — lock-free, updated by every insert/delete.
    /// Replaces stats.total_entities on the write path to eliminate a lock
    /// acquisition per row (from 4 lock ops per insert → 2).
    total_entities_atomic: CachePadded<AtomicU64>,
    sealed_row_count: Arc<parking_lot::Mutex<super::segment::SealedRowCount>>,
    /// Currently active growing segment (reader-sharded to eliminate cross-core
    /// MESI cache-line bouncing on concurrent point reads).
    growing: ShardedRwLock<Option<Arc<ShardedRwLock<GrowingSegment>>>>,
    /// Sealed segments (immutable, queryable, reader-sharded).
    sealed: ShardedRwLock<Vec<Arc<ShardedRwLock<GrowingSegment>>>>,
    /// Retired sources still owned by readers. Weak handles never prolong payload lifetime.
    retired: RwLock<Vec<Weak<ShardedRwLock<GrowingSegment>>>>,
    /// Segments a new base replaced, between `keep_replaced_rows` and
    /// `free_replaced_rows`. `None` while an installation frees them itself.
    replaced: parking_lot::Mutex<Option<Vec<Arc<ShardedRwLock<GrowingSegment>>>>>,
    /// Payload and resident bytes of the last sample `memory_usage` could
    /// take without waiting for a lock.
    memory_sample: (AtomicU64, AtomicU64),
    /// Archived segment IDs (stored externally)
    archived: RwLock<Vec<SegmentId>>,
    /// Entity to segment mapping (for fast lookups by individually-inserted entities).
    /// Bulk-inserted entities skip this map; their segment is found by sequential scan
    /// of growing + sealed segments in get()/update()/delete().
    entity_segment: RwLock<HashMap<EntityId, SegmentId>>,
    /// Hint only: logical row id -> physical id of the live version last
    /// inserted for it. Readers validate the hinted entity against storage, so
    /// a stale or missing entry costs the version scan, never a wrong row.
    live_row_version_hints: RwLock<LiveRowVersionHints>,
    /// Absolute deadlines derived from per-entity TTL metadata. Current paged
    /// files persist this projection in their resume trailer; older files
    /// rebuild it in bounded maintenance ticks. Sweeps are O(log N + batch).
    metadata_expiry: TrackedMetadataExpiry,
    /// False only while an older paged generation is being inventoried in
    /// bounded background ticks. New stores and versioned resume projections
    /// start complete, including the empty case.
    metadata_expiry_projection_ready: AtomicBool,
    /// Shared column schema: column_name → index in Vec<Value>.
    /// Populated on first bulk_insert. Enables columnar storage (Vec instead of HashMap per row).
    column_schema: RwLock<Option<Arc<Vec<String>>>>,
    /// True only when private snapshot recovery proved every resident row
    /// already shares `column_schema` by `Arc::ptr_eq` with `named == None`,
    /// allowing `compact_recovered_rows` to return in O(1) (`B-72c`). Cleared
    /// on any subsequent mutation or schema replacement.
    snapshot_rows_aligned: AtomicBool,
    /// Monotonic epoch incremented whenever `column_schema` changes so fast-path
    /// point lookups can validate their cached schema Arc with one atomic load.
    schema_epoch: CachePadded<AtomicU64>,
    // A bounded set of exact named-row shapes. Dynamic collections have no
    // declared schema; sharing their names must not invent a table contract.
    recovery_row_schemas: RwLock<Vec<Arc<Vec<String>>>>,
    /// Distinct named-row fields observed outside `column_schema` (used by
    /// `FLEXIBLE` / `SemiStructured` tables so sparse custom fields evaluate to
    /// `NULL` on rows that omit them without masking genuine column typos).
    extra_row_fields: RwLock<HashSet<String>>,
    /// Lock-free gate: false on homogeneous / positional tables (zero overhead).
    has_extra_row_fields: AtomicBool,
    /// Set if a collection exceeds `MAX_OBSERVED_EXTRA_ROW_FIELDS` distinct custom names.
    extra_row_fields_overflowed: AtomicBool,
    /// One-shot flag ensuring cold paged-reopen hydration from storage metadata
    /// runs at most once per collection open.
    custom_fields_metadata_hydrated: AtomicBool,
    /// Subset of undeclared custom fields already flushed to durable
    /// `red.storage.metadata` so repeat writes of the same custom fields avoid
    /// redundant metadata writes.
    persisted_custom_fields: RwLock<HashSet<String>>,
    /// Statistics (slow path — not updated on every insert).
    stats: RwLock<ManagerStats>,
    /// Consolidation in flight, if any. Only `run_maintenance` touches it, so
    /// at most one consolidation runs per collection at a time.
    consolidation: RwLock<Option<Consolidation>>,
    /// Event listeners (simplified - would be channels in production)
    events: RwLock<Vec<LifecycleEvent>>,
    /// Visibility map: sealed segment entity ranges marked as all-visible.
    /// Growing segment is never all-visible (writes are in-flight).
    /// Used by index-only scan decisions.
    visibility_map: VisibilityMap,
    uuid_check: parking_lot::Mutex<Option<UuidCheck>>,
    physical_root_cache: parking_lot::Mutex<Option<PhysicalRootCacheEntry>>,
    /// Another number each time the collection is opened.
    opening: u64,
    /// Disk-backed published collection view (reader-sharded to eliminate
    /// cross-core MESI cache-line bouncing on concurrent published point reads,
    /// `M-14`).
    backing: ShardedRwLock<Option<backing::BackingRead>>,
    backing_revision: AtomicU64,
    /// Removals whose WAL record was appended while a reader held the backing.
    /// The next holder of the backing lock folds them into its proof.
    unconfirmed_removals: parking_lot::Mutex<Vec<EntityId>>,
}

impl SegmentManager {
    /// Create a new segment manager
    pub fn new(collection: impl Into<String>) -> Self {
        Self::with_config(collection, ManagerConfig::default())
    }

    /// Create with custom configuration
    pub fn with_config(collection: impl Into<String>, config: ManagerConfig) -> Self {
        Self {
            row_constraint_lock: Arc::new(parking_lot::ReentrantMutex::new(())),
            row_constraint_stripe_gate: Arc::new(RwLock::new(())),
            row_constraint_stripes: Arc::new(std::array::from_fn(|_| CachePaddedMutex::new())),
            row_update_gate: Arc::new(RwLock::new(())),
            uuid_check: parking_lot::Mutex::new(None),
            physical_root_cache: parking_lot::Mutex::new(None),
            opening: std::hash::BuildHasher::hash_one(&std::hash::RandomState::new(), 0),
            backing: ShardedRwLock::new(None),
            backing_revision: AtomicU64::new(0),
            unconfirmed_removals: parking_lot::Mutex::new(Vec::new()),
            collection: collection.into(),
            change_watches: Default::default(),
            config,
            next_segment_id: AtomicU64::new(1),
            next_entity_id: CachePadded::new(AtomicU64::new(1)),
            next_sequence_id: CachePadded::new(AtomicU64::new(0)),
            next_row_id: CachePadded::new(AtomicU64::new(1)),
            total_entities_atomic: CachePadded::new(AtomicU64::new(0)),
            sealed_row_count: Default::default(),
            growing: ShardedRwLock::new(None),
            sealed: ShardedRwLock::new(Vec::new()),
            retired: RwLock::new(Vec::new()),
            replaced: parking_lot::Mutex::new(None),
            memory_sample: (AtomicU64::new(0), AtomicU64::new(0)),
            archived: RwLock::new(Vec::new()),
            entity_segment: RwLock::new(HashMap::new()),
            live_row_version_hints: RwLock::new(LiveRowVersionHints::default()),
            metadata_expiry: TrackedMetadataExpiry::default(),
            metadata_expiry_projection_ready: AtomicBool::new(true),
            column_schema: RwLock::new(None),
            snapshot_rows_aligned: AtomicBool::new(false),
            schema_epoch: CachePadded::new(AtomicU64::new(0)),
            recovery_row_schemas: RwLock::new(Vec::new()),
            extra_row_fields: RwLock::new(HashSet::new()),
            has_extra_row_fields: AtomicBool::new(false),
            extra_row_fields_overflowed: AtomicBool::new(false),
            custom_fields_metadata_hydrated: AtomicBool::new(false),
            persisted_custom_fields: RwLock::new(HashSet::new()),
            stats: RwLock::new(ManagerStats::default()),
            consolidation: RwLock::new(None),
            events: RwLock::new(Vec::new()),
            visibility_map: VisibilityMap::new(),
        }
    }

    /// For new rows in the place of `previous`: whoever waits for a lock of the
    /// old ones, or holds it, has the one of the new ones too.
    #[doc(hidden)]
    pub fn with_locks_of(mut self, previous: Option<&Self>) -> Self {
        if let Some(previous) = previous {
            self.row_constraint_lock = previous.row_constraint_lock();
            self.row_constraint_stripe_gate = previous.row_constraint_stripe_gate();
            self.row_constraint_stripes = previous.row_constraint_stripes();
            self.row_update_gate = previous.row_update_gate();
        }
        self
    }

    #[doc(hidden)]
    pub fn row_constraint_lock(&self) -> Arc<parking_lot::ReentrantMutex<()>> {
        Arc::clone(&self.row_constraint_lock)
    }

    #[doc(hidden)]
    pub fn row_constraint_stripe_gate(&self) -> Arc<RwLock<()>> {
        Arc::clone(&self.row_constraint_stripe_gate)
    }

    #[doc(hidden)]
    pub fn row_constraint_stripes(&self) -> Arc<[CachePaddedMutex; ROW_CONSTRAINT_STRIPES]> {
        Arc::clone(&self.row_constraint_stripes)
    }

    #[doc(hidden)]
    pub fn row_update_gate(&self) -> Arc<RwLock<()>> {
        Arc::clone(&self.row_update_gate)
    }

    /// Get or create the shared column schema from first row's named fields.
    pub fn get_or_init_schema(
        &self,
        named: &HashMap<String, reddb_types::Value>,
    ) -> Arc<Vec<String>> {
        {
            let schema = self.column_schema.read();
            if let Some(ref s) = *schema {
                return Arc::clone(s);
            }
        }
        let cols: Vec<String> = named.keys().cloned().collect();
        let arc = Arc::new(cols);
        *self.column_schema.write() = Some(Arc::clone(&arc));
        self.snapshot_rows_aligned.store(false, Ordering::Release);
        self.schema_epoch.fetch_add(1, Ordering::Release);
        arc
    }

    /// Monotonic upper bound of `(xmin, xmax)` across all resident segments
    /// (growing + sealed) in O(segments) without scanning entities (`B-72c`).
    pub fn resident_max_xid(&self) -> u64 {
        let mut max_xid = 0u64;
        if let Some(growing) = self.growing.read().as_ref() {
            max_xid = max_xid.max(growing.read().max_observed_xid());
        }
        for segment in self.sealed.read().iter() {
            max_xid = max_xid.max(segment.read().max_observed_xid());
        }
        max_xid
    }

    /// Get the column schema if it exists.
    pub fn column_schema(&self) -> Option<Arc<Vec<String>>> {
        self.column_schema.read().clone()
    }

    /// Lock-free monotonic epoch for `column_schema` validation on point reads.
    #[inline]
    pub fn column_schema_epoch(&self) -> u64 {
        self.schema_epoch.load(Ordering::Acquire)
    }

    /// Record any named or non-canonical schema row field names on `entity`
    /// into the bounded observed field set. Zero-cost no-op for non-row
    /// entities and positional rows matching `self.column_schema` by pointer.
    #[inline]
    fn record_observed_row_fields(&self, entity: &UnifiedEntity) {
        let super::entity::EntityData::Row(ref row) = entity.data else {
            return;
        };
        if self.extra_row_fields_overflowed.load(Ordering::Relaxed) {
            return;
        }
        if let Some(ref named) = row.named {
            if named.is_empty() {
                return;
            }
            if self.has_extra_row_fields.load(Ordering::Acquire) {
                let guard = self.extra_row_fields.read();
                if named.keys().all(|key| guard.contains(key)) {
                    return;
                }
            }
            let mut guard = self.extra_row_fields.write();
            let mut added = false;
            for key in named.keys() {
                if guard.contains(key) {
                    continue;
                }
                if guard.len() >= MAX_OBSERVED_EXTRA_ROW_FIELDS {
                    self.extra_row_fields_overflowed
                        .store(true, Ordering::Release);
                    break;
                }
                guard.insert(key.clone());
                added = true;
            }
            if added {
                self.has_extra_row_fields.store(true, Ordering::Release);
            }
        } else if let Some(ref row_schema) = row.schema {
            if row_schema.is_empty() {
                return;
            }
            // Fast path: positional row sharing the collection's primary schema Arc.
            if self
                .column_schema
                .read()
                .as_ref()
                .is_some_and(|col_schema| Arc::ptr_eq(col_schema, row_schema))
            {
                return;
            }
            if self.has_extra_row_fields.load(Ordering::Acquire) {
                let guard = self.extra_row_fields.read();
                if row_schema.iter().all(|key| guard.contains(key)) {
                    return;
                }
            }
            let mut guard = self.extra_row_fields.write();
            let mut added = false;
            for key in row_schema.iter() {
                if guard.contains(key) {
                    continue;
                }
                if guard.len() >= MAX_OBSERVED_EXTRA_ROW_FIELDS {
                    self.extra_row_fields_overflowed
                        .store(true, Ordering::Release);
                    break;
                }
                guard.insert(key.clone());
                added = true;
            }
            if added {
                self.has_extra_row_fields.store(true, Ordering::Release);
            }
        }
    }

    /// Register custom field names (e.g. hydrated from durable config on cold
    /// paged reopen or newly written on a `FLEXIBLE` table). Returns `true`
    /// when at least one genuinely new field name was added.
    pub fn register_observed_row_fields<I>(&self, names: I) -> bool
    where
        I: IntoIterator<Item = String>,
    {
        if self.extra_row_fields_overflowed.load(Ordering::Relaxed) {
            return false;
        }
        let incoming: Vec<String> = names.into_iter().collect();
        if incoming.is_empty() {
            return false;
        }
        if self.has_extra_row_fields.load(Ordering::Acquire) {
            let guard = self.extra_row_fields.read();
            if incoming.iter().all(|name| guard.contains(name)) {
                return false;
            }
        }
        let mut guard = self.extra_row_fields.write();
        let mut added = false;
        for name in incoming {
            if guard.contains(&name) {
                continue;
            }
            if guard.len() >= MAX_OBSERVED_EXTRA_ROW_FIELDS {
                self.extra_row_fields_overflowed
                    .store(true, Ordering::Release);
                break;
            }
            guard.insert(name);
            added = true;
        }
        if added {
            self.has_extra_row_fields.store(true, Ordering::Release);
        }
        added
    }

    /// True if `name` has been observed on any row in this collection (either
    /// in `column_schema` or in `extra_row_fields`).
    #[inline]
    pub fn has_observed_row_field(&self, name: &str) -> bool {
        if self
            .column_schema
            .read()
            .as_ref()
            .is_some_and(|schema| schema.iter().any(|col| col == name))
        {
            return true;
        }
        if self.extra_row_fields_overflowed.load(Ordering::Acquire) {
            return true;
        }
        if !self.has_extra_row_fields.load(Ordering::Acquire) {
            return false;
        }
        self.extra_row_fields.read().contains(name)
    }

    /// Sorted list of observed extra row fields (empty when none recorded).
    pub fn observed_extra_row_fields(&self) -> Vec<String> {
        if !self.has_extra_row_fields.load(Ordering::Acquire) {
            return Vec::new();
        }
        let mut out: Vec<String> = self.extra_row_fields.read().iter().cloned().collect();
        out.sort_unstable();
        out
    }

    /// True if at least one extra row field was observed in memory.
    #[inline]
    pub fn has_observed_extra_row_fields(&self) -> bool {
        self.has_extra_row_fields.load(Ordering::Acquire)
    }

    /// Claim one-shot cold-reopen hydration from `red.storage.metadata`.
    /// Returns `true` for the first caller after open, `false` thereafter.
    #[inline]
    pub fn try_mark_custom_fields_hydrated(&self) -> bool {
        !self
            .custom_fields_metadata_hydrated
            .swap(true, Ordering::AcqRel)
    }

    /// Record custom field names as persisted to `red.storage.metadata`.
    /// Returns `true` when at least one name had not yet been persisted.
    pub fn mark_custom_fields_persisted(&self, names: &[String]) -> bool {
        if names.is_empty() {
            return false;
        }
        {
            let guard = self.persisted_custom_fields.read();
            if names.iter().all(|name| guard.contains(name)) {
                return false;
            }
        }
        let mut guard = self.persisted_custom_fields.write();
        let mut added = false;
        for name in names {
            if guard.len() >= MAX_OBSERVED_EXTRA_ROW_FIELDS {
                break;
            }
            if guard.insert(name.clone()) {
                added = true;
            }
        }
        added
    }

    /// Sorted list of custom field names recorded as persisted.
    pub fn persisted_custom_fields_snapshot(&self) -> Vec<String> {
        let mut out: Vec<String> = self
            .persisted_custom_fields
            .read()
            .iter()
            .cloned()
            .collect();
        out.sort_unstable();
        out
    }

    // Positional file records omit the shared column names. Restore them on
    // owned reads before callers update fields or rebuild secondary indexes.
    // Existing per-row names remain authoritative; segment contents stay raw.
    #[doc(hidden)]
    pub fn restore_owned_row_schemas<'a>(
        &self,
        entities: impl Iterator<Item = &'a mut UnifiedEntity>,
    ) {
        let schema = self.column_schema();
        for entity in entities {
            if let super::entity::EntityData::Row(row) = &mut entity.data {
                if row.named.is_none() && row.schema.is_none() {
                    row.schema = schema.clone();
                }
            }
        }
    }

    #[doc(hidden)]
    pub fn set_column_schema_if_empty(&self, columns: Vec<String>) {
        if columns.is_empty()
            || columns
                .iter()
                .collect::<std::collections::HashSet<_>>()
                .len()
                != columns.len()
        {
            return;
        }
        let mut schema = self.column_schema.write();
        if schema.is_none() {
            *schema = Some(Arc::new(columns));
            self.snapshot_rows_aligned.store(false, Ordering::Release);
            self.schema_epoch.fetch_add(1, Ordering::Release);
        }
    }

    pub(super) fn set_column_schema_if_empty_arc(&self, columns: Arc<Vec<String>>) {
        if columns.is_empty()
            || columns
                .iter()
                .collect::<std::collections::HashSet<_>>()
                .len()
                != columns.len()
        {
            return;
        }
        let mut schema = self.column_schema.write();
        if schema.is_none() {
            *schema = Some(columns);
            self.snapshot_rows_aligned.store(false, Ordering::Release);
            self.schema_epoch.fetch_add(1, Ordering::Release);
        }
    }

    /// Name the rows an old file stores by position only (multi-row `INSERT`s).
    /// Owned reads add the names, but filters, row policies and aggregates read
    /// resident rows as they are and would see empty columns. Call before
    /// serving requests. Nothing is written.
    ///
    /// A wrong name is worse than none, so the table definition must match the
    /// stored column list and no row may hold more values than it has columns.
    /// Returns the rows left without names.
    #[doc(hidden)]
    pub fn name_positional_rows(&self, declared: &[String]) -> usize {
        if self.recovery_preserves_named_rows()
            || self.snapshot_rows_aligned.load(Ordering::Acquire)
        {
            return 0;
        }
        let mut growing = self.growing.write();
        let mut sealed = self.sealed.write();
        let (mut rows, mut widest) = (0, 0);
        for segment in growing.iter().chain(sealed.iter()) {
            let (segment_rows, segment_widest) = segment.read().positional_rows();
            rows += segment_rows;
            widest = widest.max(segment_widest);
        }
        if rows == 0 {
            return 0;
        }
        let schema = self
            .column_schema()
            .filter(|schema| schema.as_slice() == declared && widest <= schema.len());
        let Some(schema) = schema else {
            return rows;
        };
        let mut unnamed = 0;
        for segment in growing.iter_mut().chain(sealed.iter_mut()) {
            match Arc::get_mut(segment) {
                Some(segment) => segment.get_mut().name_positional_rows(&schema),
                // A captured segment must never change under its cursor.
                None => unnamed += segment.read().positional_rows().0,
            }
        }
        unnamed
    }

    /// Compact named records after recovery has restored the authoritative
    /// column schema, before serving requests. Captured segments are skipped:
    /// a cursor's immutable view must never change under it.
    #[doc(hidden)]
    pub fn compact_recovered_rows(&self) -> usize {
        if self.recovery_preserves_named_rows() {
            return 0;
        }
        let Some(schema) = self.column_schema() else {
            return 0;
        };
        if self.snapshot_rows_aligned.load(Ordering::Acquire) {
            return 0;
        }
        if schema
            .iter()
            .collect::<std::collections::HashSet<_>>()
            .len()
            != schema.len()
        {
            return 0;
        }
        let mut growing = self.growing.write();
        let mut sealed = self.sealed.write();
        let mut compacted = 0;
        for segment in growing.iter_mut().chain(sealed.iter_mut()) {
            if let Some(segment) = Arc::get_mut(segment) {
                compacted += segment.get_mut().compact_recovered_rows(&schema);
            }
        }
        compacted
    }

    /// Get collection name
    pub fn collection(&self) -> &str {
        &self.collection
    }

    /// Get configuration
    pub fn config(&self) -> &ManagerConfig {
        &self.config
    }

    /// Get statistics. Entity counts cover active segments; memory also covers
    /// retained sources and unpublished consolidation work.
    pub fn stats(&self) -> ManagerStats {
        let mut s = self.stats.read().clone();
        s.total_entities = self.total_entities_atomic.load(Ordering::Relaxed) as usize;
        s.total_memory_bytes = self.resident_bytes() as usize;
        s
    }

    /// Approximate resident segment memory, including tombstones, retired sources,
    /// and the in-flight merge and its bookkeeping. This feeds budget admission.
    pub fn resident_bytes(&self) -> u64 {
        self.memory_usage().1
    }

    /// Resident segment payload/directory bytes and consolidation bookkeeping,
    /// including retired sources. Unlike `resident_bytes`, excludes tombstones.
    pub fn memory_bytes(&self) -> u64 {
        self.memory_usage().0
    }

    /// Sample payload and resident bytes under the publication lock order:
    /// consolidation, growing, sealed, retired. No entity scan or strong handle
    /// is retained beyond this call; expired weak entries are pruned in place.
    ///
    /// Memory accounting calls this wherever a statement reserves or releases
    /// memory, including from inside the callbacks of a scan that holds this
    /// manager's read guards, and it visits every collection. It therefore
    /// never waits: a reader that already holds a lock must not park behind a
    /// writer queued on it, and a writer must not wait for itself. When a lock
    /// is not available it reports the last sample it could take.
    fn memory_usage(&self) -> (u64, u64) {
        if let Some((payload, resident)) = self.try_memory_usage() {
            self.memory_sample.0.store(payload, Ordering::Relaxed);
            self.memory_sample.1.store(resident, Ordering::Relaxed);
            return (payload, resident);
        }
        (
            self.memory_sample.0.load(Ordering::Relaxed),
            self.memory_sample.1.load(Ordering::Relaxed),
        )
    }

    fn try_memory_usage(&self) -> Option<(u64, u64)> {
        let consolidation = self.consolidation.try_read_recursive()?;
        let growing = self.growing.try_read_recursive()?;
        let sealed = self.sealed.try_read_recursive()?;
        let mut retired = self.retired.try_write()?;
        let mut payload = 0u64;
        let mut resident = 0u64;
        {
            let mut add = |segment: &GrowingSegment| {
                payload = payload.saturating_add(segment.memory_bytes());
                resident = resident.saturating_add(segment.resident_bytes());
            };
            for segment in growing.iter().chain(sealed.iter()) {
                add(&*segment.try_read_recursive()?);
            }
            let mut busy = false;
            retired.retain(|source| {
                if let Some(source) = source.upgrade() {
                    match source.try_read_recursive() {
                        Some(source) => add(&source),
                        None => busy = true,
                    }
                    true
                } else {
                    false
                }
            });
            if busy {
                return None;
            }
            if let Some(run) = consolidation.as_ref() {
                add(&run.merged);
            }
        }
        let mut bookkeeping = (retired.capacity()
            * std::mem::size_of::<Weak<ShardedRwLock<GrowingSegment>>>())
            as u64;
        if let Some(run) = consolidation.as_ref() {
            bookkeeping = bookkeeping
                .saturating_add(
                    (run.sources.capacity() * std::mem::size_of::<SourceProgress>()) as u64,
                )
                .saturating_add(
                    (run.pending_ids.capacity() * std::mem::size_of::<EntityId>()) as u64,
                );
            for source in &run.sources {
                bookkeeping = bookkeeping.saturating_add(
                    (source.copied.capacity() * std::mem::size_of::<EntityId>()) as u64,
                );
            }
        }
        Some((
            payload.saturating_add(bookkeeping),
            resident.saturating_add(bookkeeping),
        ))
    }

    /// Bytes a pressure-triggered consolidation could plausibly return.
    pub fn reclaimable_bytes(&self) -> u64 {
        let growing = self.growing.read();
        let sealed = self.sealed.read();
        growing
            .iter()
            .chain(sealed.iter())
            .map(|segment| segment.read().reclaimable_bytes())
            .fold(0, u64::saturating_add)
    }

    /// Generate a new entity ID
    pub fn next_entity_id(&self) -> EntityId {
        EntityId::new(self.next_entity_id.fetch_add(1, Ordering::SeqCst))
    }

    /// Durable allocator state may be ahead of every surviving record.
    pub fn identity_counters(&self) -> (u64, u64) {
        (
            self.next_entity_id.load(Ordering::SeqCst),
            self.next_row_id.load(Ordering::SeqCst),
        )
    }

    pub fn restore_identity_counters(&self, entity_id_next: u64, row_id_next: u64) {
        assert!(
            entity_id_next > 0 && row_id_next > 0,
            "invariant: next identities are positive"
        );
        self.next_entity_id
            .fetch_max(entity_id_next, Ordering::SeqCst);
        self.next_row_id.fetch_max(row_id_next, Ordering::SeqCst);
    }

    pub fn sequence_id_next(&self) -> u64 {
        let mut next = self.next_sequence_id.load(Ordering::SeqCst);
        let growing = self.growing.read();
        let sealed = self.sealed.read();
        for segment in growing.iter().chain(sealed.iter()) {
            next = next.max(segment.read().sequence_id_next());
        }
        self.next_sequence_id.fetch_max(next, Ordering::SeqCst);
        next
    }

    pub fn restore_sequence_id_next(&self, next: u64) {
        self.next_sequence_id.fetch_max(next, Ordering::SeqCst);
    }

    /// Generate a per-table sequential row ID (1, 2, 3... per collection)
    pub fn next_row_id(&self) -> u64 {
        self.next_row_id.fetch_add(1, Ordering::SeqCst)
    }

    /// Reserve `n` contiguous per-table row IDs with one atomic
    /// fetch_add. Caller assigns `row_id = start + i` per entity.
    /// Saves N-1 atomic RMWs on bulk inserts (25k atomics → 1).
    pub fn reserve_row_ids(&self, n: u64) -> std::ops::Range<u64> {
        let start = self.next_row_id.fetch_add(n, Ordering::SeqCst);
        start..start + n
    }

    /// Advance the per-table row_id counter to at least `id + 1`.
    /// Called during load to restore the counter from existing data.
    pub fn register_row_id(&self, id: u64) {
        let candidate = id.saturating_add(1);
        let mut current = self.next_row_id.load(Ordering::SeqCst);
        while candidate > current {
            match self.next_row_id.compare_exchange(
                current,
                candidate,
                Ordering::SeqCst,
                Ordering::SeqCst,
            ) {
                Ok(_) => break,
                Err(updated) => current = updated,
            }
        }
    }

    /// Get or create the active growing segment.
    ///
    /// Fast path: read lock only — no write contention when the segment already exists.
    /// Concurrent writers each clone the `Arc` under a shared read lock, then compete
    /// on the segment's own write lock. This eliminates the global write-lock serialisation
    /// that previously throttled concurrent inserts to ~238 ops/s.
    /// Atomically reserve `n` contiguous sequence numbers on the active growing
    /// segment so parallel multi-row batch inserts can pre-assign `sequence_id`
    /// and pre-serialize WAL records outside segment and publication locks (M-14).
    pub fn reserve_sequence_range(&self, n: u64) -> u64 {
        let seg = self.get_or_create_growing();
        let start = seg.read().reserve_sequence_range(n);
        self.next_sequence_id
            .fetch_max(start.saturating_add(n), Ordering::Relaxed);
        start
    }

    fn get_or_create_growing(&self) -> Arc<ShardedRwLock<GrowingSegment>> {
        // Common case: segment already exists — shared read lock, zero contention.
        {
            let growing = self.growing.read();
            if let Some(segment) = growing.as_ref() {
                return Arc::clone(segment);
            }
        }

        // Slow path: segment missing — take exclusive write lock to create it.
        let mut growing = self.growing.write();
        // Double-check: another thread may have created it between the two lock acquisitions.
        if let Some(segment) = growing.as_ref() {
            return Arc::clone(segment);
        }

        let id = self.next_segment_id.fetch_add(1, Ordering::SeqCst);
        let mut segment = GrowingSegment::new(id, &self.collection);
        segment.set_change_watches(Arc::clone(&self.change_watches));
        if !self.config.track_checkpoint_mutations {
            segment.set_track_checkpoint_mutations(false);
        }
        segment.restore_sequence_id_next(self.next_sequence_id.load(Ordering::SeqCst));
        let segment_arc = Arc::new(ShardedRwLock::new(segment));
        *growing = Some(Arc::clone(&segment_arc));

        self.emit(LifecycleEvent::SegmentCreated(id));

        // Update growing_count in the slow-path stats struct.
        // This is the rare segment-creation path — locking is fine here.
        self.stats.write().growing_count += 1;

        segment_arc
    }

    /// The logical id a live, unbranched row version answers for when its
    /// physical id differs (i.e. it replaced an earlier version).
    fn live_row_version_key(entity: &UnifiedEntity) -> Option<EntityId> {
        let logical_id = entity.logical_id();
        (matches!(entity.kind, EntityKind::TableRow { .. })
            && logical_id != entity.id
            && entity.xmax == 0
            && entity.branch_version().is_none())
        .then_some(logical_id)
    }

    /// Record where the live version of `logical_id` was last seen.
    pub fn remember_live_row_version(&self, logical_id: EntityId, physical_id: EntityId) {
        self.live_row_version_hints.write().remember(
            logical_id,
            physical_id,
            LIVE_ROW_VERSION_HINTS_MAX,
        );
    }

    /// Record the live versions a walk of the collection passed. A hint that
    /// is already present was written when a newer version was inserted, so
    /// it is kept. Nothing is recorded once the hints are full: a walk must
    /// not throw away the hints of rows that are being written.
    pub fn remember_walked_live_row_versions(&self, walked: Vec<(EntityId, EntityId)>) {
        if walked.is_empty() {
            return;
        }
        let mut hints = self.live_row_version_hints.write();
        for (logical_id, physical_id) in walked {
            if !hints.remember_walked(logical_id, physical_id, LIVE_ROW_VERSION_HINTS_MAX) {
                break;
            }
        }
    }

    /// How many live versions one walk may hand to
    /// [`remember_walked_live_row_versions`](Self::remember_walked_live_row_versions).
    pub const WALKED_LIVE_ROW_VERSIONS_MAX: usize = LIVE_ROW_VERSION_HINTS_MAX / 2;

    /// Forget where the live versions are, as a restart does.
    #[doc(hidden)]
    pub fn forget_live_row_versions(&self) {
        *self.live_row_version_hints.write() = LiveRowVersionHints::default();
    }

    /// The live version of `logical_id`, if the hint still names one. Rows
    /// that never changed are found by their own id and need no hint.
    pub fn hinted_live_row_version(&self, logical_id: EntityId) -> Option<UnifiedEntity> {
        let physical_id = self.live_row_version_hints.read().get(logical_id)?;
        let entity = self.get(physical_id)?;
        (entity.id == physical_id && Self::live_row_version_key(&entity) == Some(logical_id))
            .then_some(entity)
    }

    /// Like [`Self::hinted_live_row_version`], but also finds a hinted version
    /// that a checkpoint moved to the backing. Read failures propagate.
    pub fn try_hinted_live_row_version(
        &self,
        logical_id: EntityId,
        limit_bytes: usize,
    ) -> Result<Option<UnifiedEntity>, crate::storage::error::StoreError> {
        let Some(physical_id) = self.live_row_version_hints.read().get(logical_id) else {
            return Ok(None);
        };
        Ok(self.try_get(physical_id, limit_bytes)?.filter(|entity| {
            entity.id == physical_id && Self::live_row_version_key(entity) == Some(logical_id)
        }))
    }

    /// Insert a new entity
    pub fn insert(&self, entity: UnifiedEntity) -> Result<EntityId, SegmentError> {
        self.insert_and_map(entity, |_| ()).map(|(id, ())| id)
    }

    /// Insert a new entity and invoke `map` on the stored entity (including its
    /// segment-assigned sequence identity) while still holding the growing
    /// segment lock, avoiding a second lock + lookup on single-row WAL commits.
    pub fn insert_and_map<R>(
        &self,
        mut entity: UnifiedEntity,
        map: impl FnOnce(&UnifiedEntity) -> R,
    ) -> Result<(EntityId, R), SegmentError> {
        if entity.id.raw() == 0 {
            entity.id = self.next_entity_id();
        }
        self.reject_backing_duplicate(entity.id)?;
        if self.has_backing() && self.get_with(entity.id, |_| ()).is_some() {
            return Err(SegmentError::AlreadyExists(entity.id));
        }
        self.next_entity_id
            .fetch_max(entity.id.raw().saturating_add(1), Ordering::SeqCst);
        // Check if we need to seal the current segment first
        self.maybe_seal_growing()?;

        self.snapshot_rows_aligned.store(false, Ordering::Release);
        let entity_id = entity.id;
        self.record_observed_row_fields(&entity);
        let version_hint = Self::live_row_version_key(&entity);
        let (segment_id, mapped) = loop {
            let segment_arc = self.get_or_create_growing();
            let mut segment = segment_arc.write();
            // Another writer can have sealed it just now.
            if !segment.state().is_writable() {
                continue;
            }
            segment.insert(entity)?;
            let mapped = map(segment
                .get(entity_id)
                .ok_or(SegmentError::NotFound(entity_id))?);
            break (segment.id(), mapped);
        };
        if let Some(logical_id) = version_hint {
            self.remember_live_row_version(logical_id, entity_id);
        }

        // Lock-free counter update — eliminates the stats write lock on the hot path.
        self.total_entities_atomic.fetch_add(1, Ordering::Relaxed);

        // entity_segment map is intentionally NOT updated here.
        // update() and update_hot() first probe the growing segment directly
        // (growing.contains(entity.id)) before consulting this map, so entities
        // that were just inserted are found without entity_segment. The map is
        // only consulted for entities that may have been moved to sealed segments,
        // which can't be updated anyway (state().is_writable() == false).
        // Skipping this write removes one exclusive HashMap lock per insert.

        self.emit(LifecycleEvent::EntityInserted(entity_id, segment_id));

        Ok((entity_id, mapped))
    }

    /// Borrow the active growing segment under a single read lock for batch
    /// operations (such as lock-free parallel WAL serialization over flat slices).
    pub fn with_growing_read<R>(&self, f: impl FnOnce(&GrowingSegment) -> R) -> Option<R> {
        let growing = self.growing.read().clone()?;
        let seg = growing.read();
        Some(f(&seg))
    }

    // A tombstone belongs to its segment for the lifetime of captured cursors.
    // Restoring that physical ID must use a successor segment, retaining both
    // the original tombstone ordinal and the existing scan-position boundary.
    fn with_restoration_segment<T>(
        &self,
        id: EntityId,
        restore: impl FnOnce(&mut GrowingSegment) -> Result<T, SegmentError>,
    ) -> Result<T, SegmentError> {
        loop {
            let segment = self.get_or_create_growing();
            let mut growing = segment.write();
            if !growing.state().is_writable() {
                continue;
            }
            if !growing.is_tombstoned(id) {
                return restore(&mut growing);
            }
            drop(growing);
            self.force_seal()?;
        }
    }

    fn recovery_preserves_named_rows(&self) -> bool {
        // Internal catalog/configuration readers still consume named maps
        // directly, including bootstrap before runtime initialization. Keep
        // their established representation on both recovery compaction paths.
        self.collection.starts_with("red_") || self.collection.starts_with("red.")
    }

    fn recovery_schema(
        &self,
        row: &super::entity::RowData,
        column_schema: Option<Arc<Vec<String>>>,
    ) -> Option<Arc<Vec<String>>> {
        if self.recovery_preserves_named_rows() {
            return None;
        }
        let named = row.named.as_ref()?;
        let matches = |schema: &Vec<String>| {
            schema.len() == named.len() && schema.iter().all(|name| named.contains_key(name))
        };
        if let Some(schema) = column_schema.filter(|schema| matches(schema)) {
            return Some(schema);
        }
        {
            let schemas = self.recovery_row_schemas.read();
            if let Some(schema) = schemas.iter().find(|schema| matches(schema)) {
                return Some(Arc::clone(schema));
            }
        }
        let mut schemas = self.recovery_row_schemas.write();
        if let Some(schema) = schemas.iter().find(|schema| matches(schema)) {
            return Some(Arc::clone(schema));
        }
        const MAX_RECOVERY_ROW_SCHEMAS: usize = 16;
        if schemas.len() >= MAX_RECOVERY_ROW_SCHEMAS {
            return None;
        }
        let mut names: Vec<_> = named.keys().cloned().collect();
        names.sort_unstable();
        let schema = Arc::new(names);
        schemas.push(Arc::clone(&schema));
        Some(schema)
    }

    /// Apply the ordinary recovery row layout without retaining the entity.
    /// Hosts comparing disk-backed views with resident recovery must use the
    /// same bounded schema cache and positional-value preservation rules.
    #[doc(hidden)]
    pub fn restore_snapshot_row_layout(&self, entity: &mut UnifiedEntity) {
        self.restore_recovery_row_layout(entity, self.column_schema());
    }

    fn restore_recovery_row_layout(
        &self,
        entity: &mut UnifiedEntity,
        column_schema: Option<Arc<Vec<String>>>,
    ) {
        if let super::entity::EntityData::Row(row) = &mut entity.data {
            if let Some(schema) = self.recovery_schema(row, column_schema) {
                row.compact_with_schema(&schema);
            }
        }
    }

    /// Restore a snapshot image without allocating a new sequence identity.
    #[doc(hidden)]
    pub fn restore_snapshot_entity(&self, entity: UnifiedEntity) -> Result<EntityId, SegmentError> {
        self.restore_checked_snapshot_entity(entity, true)
    }

    /// A fresh, private dump target advances its allocator for every adopted ID.
    /// An ID above its prior high-water mark cannot occur in an earlier segment.
    #[cfg(test)]
    pub(super) fn restore_private_snapshot_entity(
        &self,
        entity: UnifiedEntity,
    ) -> Result<EntityId, SegmentError> {
        let check_duplicate =
            entity.id.raw().saturating_add(1) <= self.next_entity_id.load(Ordering::Relaxed);
        self.restore_checked_snapshot_entity(entity, check_duplicate)
    }

    /// Bulk counterpart of [`Self::restore_private_snapshot_entity`] for
    /// private snapshot reconstruction (`B-72c`): validates uniqueness in O(N)
    /// via a monotonic high-water fast path, records extra row fields once per
    /// distinct schema `Arc`, preserves TTL metadata expiry projections, and
    /// adopts each segment-sized chunk under one exclusive segment lock.
    pub(super) fn restore_private_snapshot_batch(
        &self,
        mut entities: Vec<UnifiedEntity>,
        mut metadatas: Vec<(EntityId, Metadata)>,
    ) -> Result<(), SegmentError> {
        if entities.is_empty() {
            return Ok(());
        }
        let preserve_named = self.recovery_preserves_named_rows();
        let primary_schema = self.column_schema();
        let prior_empty = self.total_entities_atomic.load(Ordering::Relaxed) == 0;
        let prior_next_id = self.next_entity_id.load(Ordering::Relaxed);

        let mut strictly_ascending_above_hw = true;
        let mut prev_id = 0u64;
        let mut max_entity_id = 0u64;
        let mut max_row_id = 0u64;
        let mut all_aligned = prior_empty && !preserve_named && primary_schema.is_some();
        let mut seen_extra_schemas: Vec<*const Vec<String>> = Vec::new();
        let mut fallback_schemas_to_cache: Vec<Arc<Vec<String>>> = Vec::new();

        for (idx, entity) in entities.iter_mut().enumerate() {
            let raw = entity.id.raw();
            if idx == 0 {
                if raw < prior_next_id {
                    strictly_ascending_above_hw = false;
                }
            } else if raw <= prev_id {
                strictly_ascending_above_hw = false;
            }
            prev_id = raw;
            max_entity_id = max_entity_id.max(raw);
            if let super::entity::EntityKind::TableRow { row_id, .. } = entity.kind {
                max_row_id = max_row_id.max(row_id);
            }
            if let super::entity::EntityData::Row(ref row) = entity.data {
                if row.named.is_some() {
                    all_aligned = false;
                    self.record_observed_row_fields(entity);
                    if !preserve_named {
                        self.restore_recovery_row_layout(entity, primary_schema.clone());
                    }
                } else if let Some(ref row_schema) = row.schema {
                    let matches_primary = primary_schema
                        .as_ref()
                        .is_some_and(|primary| Arc::ptr_eq(primary, row_schema));
                    if !matches_primary {
                        all_aligned = false;
                        let ptr = Arc::as_ptr(row_schema);
                        if !seen_extra_schemas.contains(&ptr) {
                            seen_extra_schemas.push(ptr);
                            self.record_observed_row_fields(entity);
                            if !preserve_named && fallback_schemas_to_cache.len() < 16 {
                                fallback_schemas_to_cache.push(Arc::clone(row_schema));
                            }
                        }
                    }
                } else {
                    all_aligned = false;
                }
            } else {
                all_aligned = false;
            }
        }

        if !strictly_ascending_above_hw {
            let mut seen = HashSet::with_capacity(entities.len());
            for entity in &entities {
                if !seen.insert(entity.id)
                    || (entity.id.raw().saturating_add(1) <= prior_next_id
                        && self.get_with(entity.id, |_| ()).is_some())
                {
                    return Err(SegmentError::AlreadyExists(entity.id));
                }
            }
        }

        if !fallback_schemas_to_cache.is_empty() {
            let mut schemas = self.recovery_row_schemas.write();
            for candidate in fallback_schemas_to_cache {
                if schemas.len() >= 16 {
                    break;
                }
                if !schemas
                    .iter()
                    .any(|existing| existing.as_slice() == candidate.as_slice())
                {
                    schemas.push(candidate);
                }
            }
        }

        if !metadatas.is_empty() {
            let mut by_id: HashMap<EntityId, &UnifiedEntity> =
                HashMap::with_capacity(metadatas.len());
            if metadatas.len() <= 32 {
                for &(id, _) in &metadatas {
                    if let Some(entity) = entities.iter().find(|e| e.id == id) {
                        by_id.insert(id, entity);
                    }
                }
            } else {
                for entity in &entities {
                    by_id.insert(entity.id, entity);
                }
            }
            let mut expiries = Vec::new();
            let mut saw_historical_expiry = false;
            for (id, meta) in &metadatas {
                if let Some(entity) = by_id.get(id) {
                    if let Some(deadline) = metadata_expiry_deadline_ms(entity, meta) {
                        if entity.xmax == 0 {
                            expiries.push((*id, deadline));
                        } else {
                            saw_historical_expiry = true;
                        }
                    }
                }
            }
            if !expiries.is_empty() || saw_historical_expiry {
                let mut expiry_guard = self.metadata_expiry.write();
                if saw_historical_expiry {
                    expiry_guard.mark_historical_retained();
                }
                for (id, deadline) in expiries {
                    expiry_guard.replace(id, Some(deadline));
                }
            }
        }

        self.next_entity_id
            .fetch_max(max_entity_id.saturating_add(1), Ordering::SeqCst);
        if max_row_id > 0 {
            self.next_row_id
                .fetch_max(max_row_id.saturating_add(1), Ordering::SeqCst);
        }

        let chunk_max = self.config.segment_config.max_entities.max(1);
        if entities.len() <= chunk_max {
            let count = entities.len() as u64;
            self.maybe_seal_growing()?;
            let segment_arc = self.get_or_create_growing();
            let mut segment = segment_arc.write();
            segment.adopt_snapshot_batch(entities, metadatas);
            drop(segment);
            self.total_entities_atomic
                .fetch_add(count, Ordering::Relaxed);
        } else {
            let mut meta_map: HashMap<EntityId, Metadata> = metadatas.drain(..).collect();
            let mut iter = entities.into_iter();
            loop {
                let chunk: Vec<UnifiedEntity> = iter.by_ref().take(chunk_max).collect();
                if chunk.is_empty() {
                    break;
                }
                let count = chunk.len() as u64;
                let mut chunk_metas = Vec::new();
                if !meta_map.is_empty() {
                    for entity in &chunk {
                        if let Some(meta) = meta_map.remove(&entity.id) {
                            chunk_metas.push((entity.id, meta));
                        }
                    }
                }
                self.maybe_seal_growing()?;
                let segment_arc = self.get_or_create_growing();
                let mut segment = segment_arc.write();
                segment.adopt_snapshot_batch(chunk, chunk_metas);
                drop(segment);
                self.total_entities_atomic
                    .fetch_add(count, Ordering::Relaxed);
            }
        }

        if all_aligned {
            self.snapshot_rows_aligned.store(true, Ordering::Release);
        } else {
            self.snapshot_rows_aligned.store(false, Ordering::Release);
        }
        Ok(())
    }

    fn restore_checked_snapshot_entity(
        &self,
        mut entity: UnifiedEntity,
        check_duplicate: bool,
    ) -> Result<EntityId, SegmentError> {
        self.snapshot_rows_aligned.store(false, Ordering::Release);
        self.record_observed_row_fields(&entity);
        self.restore_snapshot_row_layout(&mut entity);
        if self.maybe_seal_growing()? && !self.has_backing() {
            self.compact_restored_segment();
        }
        if check_duplicate && self.get_with(entity.id, |_| ()).is_some() {
            return Err(SegmentError::AlreadyExists(entity.id));
        }
        let entity_id = entity.id;
        self.next_entity_id
            .fetch_max(entity_id.raw().saturating_add(1), Ordering::SeqCst);
        self.with_restoration_segment(entity_id, |segment| {
            let segment_id = segment.id();
            // Adoption retains sequence identity and advances its allocator.
            segment.adopt_entity(entity, None);
            self.total_entities_atomic.fetch_add(1, Ordering::Relaxed);
            self.emit(LifecycleEvent::EntityInserted(entity_id, segment_id));
            Ok(entity_id)
        })
    }

    /// Insert multiple entities (batch) — sequential, one lock per item.
    pub fn insert_batch(
        &self,
        entities: Vec<UnifiedEntity>,
    ) -> Result<Vec<EntityId>, SegmentError> {
        let mut ids = Vec::with_capacity(entities.len());
        for entity in entities {
            ids.push(self.insert(entity)?);
        }
        Ok(ids)
    }

    /// Turbo bulk insert — single lock acquisition for the entire batch.
    /// Skips bloom filter and cross-ref indexing for maximum speed.
    pub fn bulk_insert(&self, entities: Vec<UnifiedEntity>) -> Result<Vec<EntityId>, SegmentError> {
        self.bulk_insert_with_mode(entities, false)
    }

    /// Parallel-prep bulk insert: entities already carry pre-allocated
    /// `EntityId`, `row_id`, and `sequence_id` (from `reserve_sequence_range`)
    /// and pre-normalized columnar rows so WAL records could be serialized
    /// outside all locks (M-14).
    pub fn bulk_insert_preserving_sequence(
        &self,
        entities: Vec<UnifiedEntity>,
    ) -> Result<Vec<EntityId>, SegmentError> {
        self.bulk_insert_with_mode(entities, true)
    }

    fn bulk_insert_with_mode(
        &self,
        mut entities: Vec<UnifiedEntity>,
        preserve_sequence: bool,
    ) -> Result<Vec<EntityId>, SegmentError> {
        self.snapshot_rows_aligned.store(false, Ordering::Release);
        // Reject the complete cold batch before publishing any of it (`B-35a`):
        // acquire `backing`, `growing`, and `sealed` locks once per batch and
        // elide published B-tree seeks when all explicit IDs exceed `max_entity_id`.
        if self.has_backing() {
            let mut any_explicit = false;
            let mut strictly_ascending = true;
            let mut min_explicit_id = u64::MAX;
            let mut prev_id = 0u64;
            for entity in &entities {
                let raw = entity.id.raw();
                if raw != 0 {
                    if any_explicit && raw <= prev_id {
                        strictly_ascending = false;
                    }
                    any_explicit = true;
                    min_explicit_id = min_explicit_id.min(raw);
                    prev_id = raw;
                }
            }
            if any_explicit {
                self.reject_backing_duplicates_batch(
                    &entities,
                    min_explicit_id,
                    strictly_ascending,
                )?;
                if !strictly_ascending {
                    let mut identities = std::collections::HashSet::with_capacity(entities.len());
                    for entity in &entities {
                        if entity.id.raw() != 0 && !identities.insert(entity.id) {
                            return Err(SegmentError::AlreadyExists(entity.id));
                        }
                    }
                }
                if let Some(growing_arc) = self.growing.read().as_ref() {
                    let growing = growing_arc.read();
                    for entity in &entities {
                        if entity.id.raw() != 0 && growing.get(entity.id).is_some() {
                            return Err(SegmentError::AlreadyExists(entity.id));
                        }
                    }
                }
                let sealed = self.sealed.read();
                if !sealed.is_empty() {
                    for segment in sealed.iter() {
                        let seg = segment.read();
                        for entity in &entities {
                            if entity.id.raw() != 0 && seg.get(entity.id).is_some() {
                                return Err(SegmentError::AlreadyExists(entity.id));
                            }
                        }
                    }
                }
            }
        }
        // Assign IDs and per-table row_ids using two batched `fetch_max`
        // updates instead of 2 * N per-row `SeqCst` atomic CAS loops.
        let mut max_entity_id: u64 = 0;
        let mut max_row_id: u64 = 0;
        for entity in &mut entities {
            if entity.id.raw() == 0 {
                entity.id = self.next_entity_id();
            }
            max_entity_id = max_entity_id.max(entity.id.raw());
            if let super::entity::EntityKind::TableRow { ref mut row_id, .. } = entity.kind {
                if *row_id == 0 {
                    *row_id = self.next_row_id();
                } else {
                    max_row_id = max_row_id.max(*row_id);
                }
            }
        }
        if max_entity_id > 0 {
            self.next_entity_id
                .fetch_max(max_entity_id.saturating_add(1), Ordering::SeqCst);
        }
        if max_row_id > 0 {
            self.register_row_id(max_row_id);
        }

        // Convert named HashMap → positional Vec (compact memory representation)
        // The schema (column order) is shared across all rows in the collection.
        // A row with a field the schema does not name (a column added after the
        // schema was fixed) stays named: its positional form would lose it.
        if let Some(first_row) = entities.first() {
            if let super::entity::EntityData::Row(ref row) = first_row.data {
                if let Some(ref named) = row.named {
                    let schema = self.get_or_init_schema(named);
                    for entity in &mut entities {
                        if let super::entity::EntityData::Row(ref mut row) = entity.data {
                            let Some(named) = row.named.as_ref() else {
                                continue;
                            };
                            let mut cols = Vec::with_capacity(schema.len());
                            let mut named_in_schema = 0usize;
                            for col_name in schema.iter() {
                                match named.get(col_name) {
                                    Some(value) => {
                                        named_in_schema += 1;
                                        cols.push(value.clone());
                                    }
                                    None => cols.push(reddb_types::Value::Null),
                                }
                            }
                            if named_in_schema == named.len() {
                                row.named = None;
                                row.columns = cols;
                                row.schema = Some(Arc::clone(&schema));
                            }
                        }
                    }
                }
            }
        }
        for entity in &entities {
            if matches!(
                entity.data,
                super::entity::EntityData::Row(ref row) if row.named.is_some() || row.schema.is_some()
            ) {
                self.record_observed_row_fields(entity);
            }
        }

        self.snapshot_rows_aligned.store(false, Ordering::Release);
        let is_full = |segment: &GrowingSegment| {
            segment.live_entity_count() >= self.config.segment_config.max_entities
        };
        let ids = loop {
            let segment_arc = self.get_or_create_growing();
            let mut segment = segment_arc.write();
            // Another writer can have sealed it just now.
            if !segment.state().is_writable() {
                continue;
            }
            if self.config.seal_between_batches && is_full(&segment) {
                drop(segment);
                self.seal_current_if(is_full)?;
                continue;
            }
            // Single call to GrowingSegment.bulk_insert (one lock, no bloom/cross-refs)
            break if preserve_sequence {
                segment.bulk_insert_preserving_sequence(entities)?
            } else {
                segment.bulk_insert(entities)?
            };
        };

        // Skip entity-segment mapping for bulk inserts (saves ~56 bytes/entity).
        // The get() method scans growing+sealed segments directly.

        // Lock-free batch counter update.
        self.total_entities_atomic
            .fetch_add(ids.len() as u64, Ordering::Relaxed);

        Ok(ids)
    }

    /// Get an entity by ID — scans growing then sealed segments.
    pub fn get(&self, id: EntityId) -> Option<UnifiedEntity> {
        let mut entity = self.get_with(id, Clone::clone)?;
        self.restore_owned_row_schemas(std::iter::once(&mut entity));
        Some(entity)
    }

    /// Inspect under the segment lock, for example to bound a payload clone.
    /// The callback must not re-enter storage or runtime memory admission.
    #[doc(hidden)]
    pub fn get_with<T>(&self, id: EntityId, visit: impl FnOnce(&UnifiedEntity) -> T) -> Option<T> {
        self.get_with_metadata(id, |entity, _| visit(entity))
    }

    /// [`Self::get_with`], with a look-up for the entity's metadata fields.
    #[doc(hidden)]
    pub fn get_with_metadata<T>(
        &self,
        id: EntityId,
        visit: impl for<'a> FnOnce(&'a UnifiedEntity, &dyn Fn() -> Option<&'a MetadataFields>) -> T,
    ) -> Option<T> {
        // Growing segment first (most likely for recent inserts)
        if let Some(growing_arc) = self.growing.read().as_ref() {
            let growing = growing_arc.read();
            if let Some(entity) = growing.get(id) {
                return Some(visit(entity, &|| growing.metadata_fields(id)));
            }
        }

        // Then sealed segments
        let sealed = self.sealed.read();
        for segment in sealed.iter() {
            let seg = segment.read();
            if let Some(entity) = seg.get(id) {
                return Some(visit(entity, &|| seg.metadata_fields(id)));
            }
        }

        None
    }

    /// Resolve a physical graph node reference without cloning historical payloads:
    /// the logical node, and the transaction that wrote this version of it.
    /// This deliberately ignores MVCC: callers must authorize the visible logical
    /// node separately. The callback bounds every segment probe, including misses,
    /// and the read of a node that a checkpoint left only on disk.
    #[doc(hidden)]
    pub fn graph_node_logical_id(
        &self,
        id: EntityId,
        mut before_segment: impl FnMut() -> bool,
    ) -> Result<Option<(EntityId, u64, u64)>, crate::storage::error::StoreError> {
        let identity = |entity: &UnifiedEntity| {
            matches!(entity.kind, EntityKind::GraphNode(_))
                .then(|| (entity.logical_id(), entity.xmin, entity.xmax))
        };
        if let Some(growing_arc) = self.growing.read().as_ref() {
            if !before_segment() {
                return Ok(None);
            }
            if let Some(entity) = growing_arc.read().get(id) {
                return Ok(identity(entity));
            }
        }
        for segment in self.sealed.read().iter() {
            if !before_segment() {
                return Ok(None);
            }
            if let Some(entity) = segment.read().get(id) {
                return Ok(identity(entity));
            }
        }
        if !self.has_backing() || !before_segment() {
            return Ok(None);
        }
        Ok(self.try_get(id, usize::MAX)?.as_ref().and_then(identity))
    }

    /// Pin the source inventory across sealing/consolidation. Consumers hydrate
    /// IDs through the current manager and run outside all storage locks.
    /// Admission is also outside storage locks; a growing inventory retries only
    /// its small handle array. Each indexed candidate buffer has a fixed size.
    #[doc(hidden)]
    pub fn visit_graph_index_batches<E>(
        &self,
        kind: GraphEntityKind,
        keys: &[EntityId],
        mut before_work: impl FnMut() -> bool,
        mut admit: impl FnMut(usize) -> Result<(), E>,
        mut consume: impl FnMut(&[EntityId]) -> Result<bool, E>,
    ) -> Result<bool, E> {
        use super::segment::{GraphIndexCursor, SCAN_BATCH_SIZE};
        admit(std::mem::size_of::<[EntityId; SCAN_BATCH_SIZE]>())?;
        let mut admitted = 0;
        let sources = loop {
            let count = {
                let growing = self.growing.read();
                let sealed = self.sealed.read();
                sealed.len() + usize::from(growing.is_some())
            };
            let bytes = count.saturating_mul(std::mem::size_of::<(
                Arc<ShardedRwLock<GrowingSegment>>,
                GraphIndexCursor,
            )>());
            admit(bytes.saturating_sub(admitted))?;
            admitted = admitted.max(bytes);
            let mut sources = Vec::with_capacity(count);
            let growing = self.growing.read();
            let sealed = self.sealed.read();
            if sealed.len() + usize::from(growing.is_some()) > sources.capacity() {
                continue;
            }
            for segment in growing.iter().chain(sealed.iter()) {
                if !before_work() {
                    return Ok(false);
                }
                let view = segment.read();
                if !view.may_contain_graph_kind(kind) {
                    continue;
                }
                let Some(cursor) = view.graph_index_cursor(kind, keys, &mut before_work) else {
                    return Ok(false);
                };
                sources.push((Arc::clone(segment), cursor));
            }
            break sources;
        };
        let mut ids = [EntityId::new(0); SCAN_BATCH_SIZE];
        for (source, mut cursor) in sources {
            while !cursor.finished(keys) {
                let mut count = 0;
                {
                    let segment = source.read();
                    if !segment.may_contain_graph_kind(kind) {
                        break;
                    }
                    if !segment.graph_index_batch(
                        kind,
                        keys,
                        &mut cursor,
                        &mut before_work,
                        &mut |id| {
                            ids[count] = id;
                            count += 1;
                        },
                    ) {
                        return Ok(false);
                    }
                }
                if !before_work() || !consume(&ids[..count])? {
                    return Ok(false);
                }
            }
        }
        Ok(true)
    }

    /// Batch-fetch multiple entities by ID in a single lock acquisition per segment.
    ///
    /// For indexed-scan result sets (up to ~5000 ids from range/bitmap lookup) this
    /// is 2-3 lock acquisitions total vs N×3 with individual `get()` calls.
    pub fn get_many(&self, ids: &[EntityId]) -> Vec<Option<UnifiedEntity>> {
        let schema = self.column_schema();
        let clone_row = |entity: &UnifiedEntity| {
            let mut owned = entity.clone();
            if let super::entity::EntityData::Row(row) = &mut owned.data {
                if row.schema.is_none() {
                    row.schema = schema.clone();
                }
            }
            owned
        };
        let mut out: Vec<Option<UnifiedEntity>> = vec![None; ids.len()];
        let mut remaining: Vec<usize> = (0..ids.len()).collect(); // indices still unfound

        // Growing segment — one read lock for the entire batch.
        // Non-blocking first: if a writer is active, fall back to blocking.
        if let Some(growing_arc) = self.growing.read().as_ref() {
            let growing = if let Some(g) = growing_arc.try_read() {
                g
            } else {
                growing_arc.read()
            };
            remaining.retain(|&i| {
                if let Some(entity) = growing.get(ids[i]) {
                    out[i] = Some(clone_row(entity));
                    false // remove from remaining
                } else {
                    true // keep — not found yet
                }
            });
        }

        if remaining.is_empty() {
            self.restore_owned_row_schemas(out.iter_mut().flatten());
            return out;
        }

        // Sealed segments — one read lock per segment
        let sealed = self.sealed.read();
        for segment in sealed.iter() {
            if remaining.is_empty() {
                break;
            }
            let seg = segment.read();
            remaining.retain(|&i| {
                if let Some(entity) = seg.get(ids[i]) {
                    out[i] = Some(clone_row(entity));
                    false
                } else {
                    true
                }
            });
        }

        drop(sealed);
        self.restore_owned_row_schemas(out.iter_mut().flatten());
        out
    }

    /// Visitor-pattern batch fetch. Invokes `f(&UnifiedEntity, usize_index)`
    /// for each id that resolves, never cloning the entity.
    ///
    /// Used by scan hot paths (select_range, select_filtered) that
    /// materialize each entity into an output record and don't need
    /// an owned `UnifiedEntity`. Eliminates ~20% of scan CPU spent in
    /// `UnifiedEntity::clone` when `get_batch` is followed by
    /// `runtime_table_record_lean(entity)`.
    ///
    /// The closure runs while the segment read lock is held, so it
    /// must be short — avoid doing I/O or taking unrelated locks in
    /// `f`.
    pub fn for_each_id<F>(&self, ids: &[EntityId], mut f: F)
    where
        F: FnMut(usize, &UnifiedEntity),
    {
        // Thread-local scratch buffer for the "pending" index list.
        // Previous code allocated a fresh `Vec<usize>` of capacity
        // N on every call — 4200 × 1000 queries / scenario on the
        // select_range bench path. Take-and-restore pattern (vs
        // RefCell::borrow_mut) so user closures that recurse into
        // another `for_each_id` don't panic on a re-borrow; worst
        // case they allocate a fresh buffer and we lose the caching
        // win for that nested call.
        thread_local! {
            static REMAINING_SCRATCH: std::cell::Cell<Vec<usize>> =
                const { std::cell::Cell::new(Vec::new()) };
        }

        let mut remaining: Vec<usize> = REMAINING_SCRATCH.with(|cell| cell.take());
        remaining.clear();

        if let Some(growing_arc) = self.growing.read().as_ref() {
            let growing = if let Some(g) = growing_arc.try_read() {
                g
            } else {
                growing_arc.read()
            };
            for (i, id) in ids.iter().enumerate() {
                if let Some(entity) = growing.get(*id) {
                    f(i, entity);
                } else {
                    remaining.push(i);
                }
            }
        } else {
            remaining.reserve(ids.len());
            remaining.extend(0..ids.len());
        }

        if !remaining.is_empty() {
            let sealed = self.sealed.read();
            for segment in sealed.iter() {
                if remaining.is_empty() {
                    break;
                }
                let seg = segment.read();
                remaining.retain(|&i| {
                    if let Some(entity) = seg.get(ids[i]) {
                        f(i, entity);
                        false
                    } else {
                        true
                    }
                });
            }
        }

        REMAINING_SCRATCH.with(|cell| cell.set(remaining));
    }

    /// Scan all segments for an entity
    #[allow(dead_code)] // Retain the existing native helper during extraction.
    fn scan_for_entity(&self, id: EntityId) -> Option<UnifiedEntity> {
        // Check growing
        if let Some(growing_arc) = self.growing.read().as_ref() {
            let growing = growing_arc.read();
            if let Some(entity) = growing.get(id) {
                return Some(entity.clone());
            }
        }

        // Check sealed
        let sealed = self.sealed.read();
        for segment in sealed.iter() {
            if let Some(entity) = segment.get(id) {
                return Some(entity.clone());
            }
        }

        None
    }

    /// Change a row in the sealed segment that holds it. A row that left its
    /// segment for the growing one would be in neither for a moment, and a full
    /// read that has already passed the growing segment would never see it.
    fn update_sealed(
        &self,
        entity: &UnifiedEntity,
        metadata: Option<&Metadata>,
    ) -> Result<(), SegmentError> {
        // Held until the change is done: a merge replaces segments in this list.
        let sealed = self.sealed.read();
        for segment in sealed.iter() {
            if segment.read().contains(entity.id) {
                return segment
                    .write()
                    .force_update_with_metadata(entity, &[], metadata);
            }
        }
        Err(SegmentError::NotFound(entity.id))
    }

    /// Stamp `xmax` (or `branch_xmax`) in place on all growing-segment entities
    /// in `ids` under a single growing write lock, avoiding per-row locks,
    /// zone rescans, and value re-indexing. Entities living in sealed or
    /// disk-backed segments return `None` in the corresponding slot so the
    /// caller can apply the standard `update` fallback for those rows.
    pub fn set_xmax_batch_growing(
        &self,
        ids: &[EntityId],
        stamp: u64,
        branch_epoch: Option<u64>,
    ) -> Vec<Option<UnifiedEntity>> {
        let mut results = vec![None; ids.len()];
        if ids.is_empty() {
            return results;
        }
        if let Some(growing_arc) = self.growing.read().as_ref() {
            let mut growing = growing_arc.write();
            if growing.state().is_writable() {
                let mut touched = false;
                for (idx, &id) in ids.iter().enumerate() {
                    if let Some(postimage) = growing.set_xmax_in_place(id, stamp, branch_epoch) {
                        results[idx] = Some(postimage);
                        touched = true;
                    }
                }
                if touched {
                    growing.finish_xmax_batch();
                }
            }
        }
        results
    }

    /// Zero-clone in-place `xmax` stamp for growing-segment bulk deletes and
    /// `BulkStampXmax` WAL replay. Returns any IDs that were not found in the
    /// writable growing segment so callers can fall back to `try_get` + `update`.
    pub fn set_xmax_batch_growing_in_place(
        &self,
        ids: &[EntityId],
        stamp: u64,
        branch_epoch: Option<u64>,
    ) -> Vec<EntityId> {
        if ids.is_empty() {
            return Vec::new();
        }
        let mut missed = Vec::new();
        if let Some(growing_arc) = self.growing.read().as_ref() {
            let mut growing = growing_arc.write();
            if growing.state().is_writable() {
                let overflow = ids.len() > super::segment::CHECKPOINT_ROWS_PLANNED;
                let mut touched = false;
                for &id in ids {
                    if growing.set_xmax_in_place_no_clone(id, stamp, branch_epoch, !overflow) {
                        touched = true;
                    } else {
                        missed.push(id);
                    }
                }
                if touched {
                    if overflow {
                        growing.mark_checkpoint_mutations_overflow(ids);
                    }
                    growing.finish_xmax_batch();
                }
                return missed;
            }
        }
        ids.to_vec()
    }

    /// Update an entity
    pub fn update(&self, entity: UnifiedEntity) -> Result<(), SegmentError> {
        self.record_observed_row_fields(&entity);
        self.materialize_backing_entity(entity.id)?;
        let entity_id = entity.id;
        let mut entity = Some(entity);

        // Try growing segment directly (covers bulk-inserted entities without entity_segment map)
        if let Some(growing_arc) = self.growing.read().as_ref() {
            let mut growing = growing_arc.write();
            if growing.contains(entity_id) && growing.state().is_writable() {
                return growing.update(entity.take().expect("entity already moved"));
            }
        }

        // Try entity_segment mapping for individually inserted entities
        let segment_id = self.entity_segment.read().get(&entity_id).copied();
        if let Some(seg_id) = segment_id {
            if let Some(growing_arc) = self.growing.read().as_ref() {
                let mut growing = growing_arc.write();
                if growing.id() == seg_id && growing.state().is_writable() {
                    return growing.update(entity.take().expect("entity already moved"));
                }
            }
        }

        if let Some(entity) = entity.take() {
            return self.update_sealed(&entity, None);
        }

        Err(SegmentError::NotFound(entity_id))
    }

    /// Update an entity and, optionally, replace its metadata while holding
    /// the segment write lock only once.
    pub fn update_with_metadata(
        &self,
        entity: UnifiedEntity,
        metadata: Option<&Metadata>,
    ) -> Result<(), SegmentError> {
        self.record_observed_row_fields(&entity);
        self.materialize_backing_entity(entity.id)?;
        let entity_id = entity.id;
        let deadline_ms =
            metadata.and_then(|metadata| metadata_expiry_deadline_ms(&entity, metadata));
        let mut entity = Some(entity);

        // Try growing segment directly (covers bulk-inserted entities without entity_segment map)
        if let Some(growing_arc) = self.growing.read().as_ref() {
            let mut growing = growing_arc.write();
            if growing.contains(entity_id) && growing.state().is_writable() {
                growing.update(entity.take().expect("entity already moved"))?;
                if let Some(metadata) = metadata {
                    growing.set_metadata(entity_id, metadata.clone())?;
                    self.metadata_expiry.write().replace(entity_id, deadline_ms);
                }
                return Ok(());
            }
        }

        // Try entity_segment mapping for individually inserted entities
        let segment_id = self.entity_segment.read().get(&entity_id).copied();
        if let Some(seg_id) = segment_id {
            if let Some(growing_arc) = self.growing.read().as_ref() {
                let mut growing = growing_arc.write();
                if growing.id() == seg_id && growing.state().is_writable() {
                    growing.update(entity.take().expect("entity already moved"))?;
                    if let Some(metadata) = metadata {
                        growing.set_metadata(entity_id, metadata.clone())?;
                        self.metadata_expiry.write().replace(entity_id, deadline_ms);
                    }
                    return Ok(());
                }
            }
        }

        if let Some(entity) = entity.take() {
            self.update_sealed(&entity, metadata)?;
            if metadata.is_some() {
                self.metadata_expiry.write().replace(entity_id, deadline_ms);
            }
            return Ok(());
        }

        Err(SegmentError::NotFound(entity_id))
    }

    /// HOT-update: like update but skips index work for unchanged columns.
    /// `modified_columns` is the list of column names actually changed by the
    /// UPDATE statement — lets us skip pk_index and cross_ref when safe.
    pub fn update_hot(
        &self,
        entity: UnifiedEntity,
        modified_columns: &[String],
    ) -> Result<(), SegmentError> {
        self.record_observed_row_fields(&entity);
        self.materialize_backing_entity(entity.id)?;
        let entity_id = entity.id;
        let mut entity = Some(entity);

        if let Some(growing_arc) = self.growing.read().as_ref() {
            let mut growing = growing_arc.write();
            if growing.contains(entity_id) && growing.state().is_writable() {
                return growing.update_hot(
                    entity.take().expect("entity already moved"),
                    modified_columns,
                );
            }
        }

        let segment_id = self.entity_segment.read().get(&entity_id).copied();
        if let Some(seg_id) = segment_id {
            if let Some(growing_arc) = self.growing.read().as_ref() {
                let mut growing = growing_arc.write();
                if growing.id() == seg_id && growing.state().is_writable() {
                    return growing.update_hot(
                        entity.take().expect("entity already moved"),
                        modified_columns,
                    );
                }
            }
        }

        if let Some(entity) = entity.take() {
            return self.update_sealed(&entity, None);
        }

        Err(SegmentError::NotFound(entity_id))
    }

    /// HOT-update an entity and, optionally, replace its metadata while
    /// holding the segment write lock only once.
    pub fn update_hot_with_metadata(
        &self,
        entity: UnifiedEntity,
        modified_columns: &[String],
        metadata: Option<&Metadata>,
    ) -> Result<(), SegmentError> {
        self.record_observed_row_fields(&entity);
        self.materialize_backing_entity(entity.id)?;
        let entity_id = entity.id;
        let deadline_ms =
            metadata.and_then(|metadata| metadata_expiry_deadline_ms(&entity, metadata));
        let mut entity = Some(entity);

        if let Some(growing_arc) = self.growing.read().as_ref() {
            let mut growing = growing_arc.write();
            if growing.contains(entity_id) && growing.state().is_writable() {
                growing.update_hot(
                    entity.take().expect("entity already moved"),
                    modified_columns,
                )?;
                if let Some(metadata) = metadata {
                    growing.set_metadata(entity_id, metadata.clone())?;
                    self.metadata_expiry.write().replace(entity_id, deadline_ms);
                }
                return Ok(());
            }
        }

        let segment_id = self.entity_segment.read().get(&entity_id).copied();
        if let Some(seg_id) = segment_id {
            if let Some(growing_arc) = self.growing.read().as_ref() {
                let mut growing = growing_arc.write();
                if growing.id() == seg_id && growing.state().is_writable() {
                    growing.update_hot(
                        entity.take().expect("entity already moved"),
                        modified_columns,
                    )?;
                    if let Some(metadata) = metadata {
                        growing.set_metadata(entity_id, metadata.clone())?;
                        self.metadata_expiry.write().replace(entity_id, deadline_ms);
                    }
                    return Ok(());
                }
            }
        }

        if let Some(entity) = entity.take() {
            self.update_sealed(&entity, metadata)?;
            if metadata.is_some() {
                self.metadata_expiry.write().replace(entity_id, deadline_ms);
            }
            return Ok(());
        }

        Err(SegmentError::NotFound(entity_id))
    }

    /// Batch HOT-update multiple entities while holding the growing-segment
    /// write lock only once when possible.
    pub fn update_hot_batch_with_metadata<'a, I>(&self, items: I) -> Result<(), SegmentError>
    where
        I: IntoIterator<Item = (&'a UnifiedEntity, &'a [String], Option<&'a Metadata>)>,
    {
        let items: Vec<(&UnifiedEntity, &[String], Option<&Metadata>)> =
            items.into_iter().collect();
        if items.is_empty() {
            return Ok(());
        }

        if let Some(growing_arc) = self.growing.read().as_ref() {
            let mut growing = growing_arc.write();
            if growing.state().is_writable() {
                match growing.update_hot_batch_with_metadata(items.iter().copied()) {
                    Ok(()) => {
                        let mut expiry = self.metadata_expiry.write();
                        for (entity, _, metadata) in &items {
                            if let Some(metadata) = metadata {
                                expiry.replace(
                                    entity.id,
                                    metadata_expiry_deadline_ms(entity, metadata),
                                );
                            }
                        }
                        return Ok(());
                    }
                    Err(SegmentError::NotFound(_)) => {}
                    Err(other) => return Err(other),
                }
            }
        }

        for (entity, modified_columns, metadata) in items {
            self.update_hot_with_metadata(entity.clone(), modified_columns, metadata)?;
        }
        Ok(())
    }

    /// Delete an entity
    pub fn delete(&self, id: EntityId) -> Result<bool, SegmentError> {
        self.materialize_backing_entity(id)?;
        let deleted = if self.has_backing() {
            // Fence resident removal and `backing.removed` publication under the
            // same `backing.write()` lock (preserving canonical `backing -> segment`
            // lock order) so a concurrent backed scan holding `backing.read()` can
            // never observe `id` gone from the resident overlay before it is
            // recorded in `backing.removed`, which would otherwise resurrect the
            // superseded cold base row alongside its live replacement.
            let mut backing = self.backing.write();
            let deleted = self.delete_resident(id)?;
            if deleted {
                self.remember_backing_delete_locked(&mut backing, id);
            }
            deleted
        } else {
            self.delete_resident(id)?
        };
        if deleted {
            self.metadata_expiry.write().replace(id, None);
        }
        Ok(deleted)
    }

    fn delete_resident(&self, id: EntityId) -> Result<bool, SegmentError> {
        // Fast path: probe the growing segment directly — covers entities inserted via
        // insert() which no longer writes to entity_segment, and bulk-inserted entities.
        if let Some(growing_arc) = self.growing.read().as_ref() {
            let mut growing = growing_arc.write();
            if growing.contains(id) && growing.state().is_writable() {
                let seg_id = growing.id();
                let deleted = growing.delete(id)?;
                if deleted {
                    self.entity_segment.write().remove(&id);
                    self.total_entities_atomic.fetch_sub(1, Ordering::Relaxed);
                    self.emit(LifecycleEvent::EntityDeleted(id, seg_id));
                }
                return Ok(deleted);
            }
        }

        // Fallback: check entity_segment map (populated for older insert() paths
        // or entities that were in a previous growing segment).
        let segment_id = self.entity_segment.read().get(&id).copied();

        if let Some(seg_id) = segment_id {
            if let Some(growing_arc) = self.growing.read().as_ref() {
                let mut growing = growing_arc.write();
                if growing.id() == seg_id && growing.state().is_writable() {
                    let deleted = growing.delete(id)?;
                    if deleted {
                        self.entity_segment.write().remove(&id);
                        self.total_entities_atomic.fetch_sub(1, Ordering::Relaxed);
                        self.emit(LifecycleEvent::EntityDeleted(id, seg_id));
                    }
                    return Ok(deleted);
                }
            }
        }

        // Fallback: entity is in a sealed segment (bulk-inserted, not in entity_segment map).
        // Single write-lock per segment to avoid TOCTOU race between contains() and force_delete().
        {
            let sealed = self.sealed.read();
            for segment_arc in sealed.iter() {
                let mut seg = segment_arc.write();
                let seg_id = seg.id();
                if seg.contains(id) {
                    let deleted = seg.force_delete(id);
                    drop(seg);
                    if deleted {
                        self.entity_segment.write().remove(&id);
                        self.total_entities_atomic.fetch_sub(1, Ordering::Relaxed);
                        self.emit(LifecycleEvent::EntityDeleted(id, seg_id));
                    }
                    return Ok(deleted);
                }
            }
        }

        Ok(false)
    }

    /// Remove rows the way [`delete_batch`](Self::delete_batch) does, but
    /// never queue behind a walk of the disk base. Removing a row from the
    /// base excludes such a walk, and a writer waiting for one makes every
    /// reader that arrives meanwhile wait too. A statement has to wait;
    /// maintenance stops at the first row it cannot remove within `wait` and
    /// returns what it removed, leaving the rest for a later pass.
    pub fn delete_batch_between_walks(
        &self,
        ids: &[EntityId],
        wait: std::time::Duration,
    ) -> Result<Vec<EntityId>, SegmentError> {
        if !self.has_backing() {
            return self.delete_batch(ids);
        }
        let mut deleted = Vec::new();
        for &id in ids {
            self.materialize_backing_entity(id)?;
            let Some(mut backing) = self.backing.try_write_for(wait) else {
                break;
            };
            let removed = self.delete_resident(id)?;
            if removed {
                self.remember_backing_delete_locked(&mut backing, id);
            }
            drop(backing);
            if removed {
                self.metadata_expiry.write().replace(id, None);
                deleted.push(id);
            }
        }
        Ok(deleted)
    }

    pub fn delete_batch(&self, ids: &[EntityId]) -> Result<Vec<EntityId>, SegmentError> {
        if self.has_backing() {
            let mut deleted = Vec::new();
            for id in ids {
                if self.delete(*id)? {
                    deleted.push(*id);
                }
            }
            return Ok(deleted);
        }
        if ids.is_empty() {
            return Ok(Vec::new());
        }

        let mut deleted_ids = Vec::with_capacity(ids.len());

        if let Some(growing_arc) = self.growing.read().as_ref() {
            let mut growing = growing_arc.write();
            if growing.state().is_writable() {
                let seg_id = growing.id();
                let deleted = growing.delete_batch(ids)?;
                if !deleted.is_empty() {
                    {
                        let mut entity_segment = self.entity_segment.write();
                        for id in &deleted {
                            entity_segment.remove(id);
                        }
                    }
                    self.total_entities_atomic
                        .fetch_sub(deleted.len() as u64, Ordering::Relaxed);
                    for id in &deleted {
                        self.emit(LifecycleEvent::EntityDeleted(*id, seg_id));
                    }
                    deleted_ids.extend(deleted);
                }
            }
        }

        if deleted_ids.len() == ids.len() {
            let mut expiry = self.metadata_expiry.write();
            for id in &deleted_ids {
                expiry.replace(*id, None);
            }
            return Ok(deleted_ids);
        }

        let mut deleted_set: std::collections::HashSet<EntityId> =
            deleted_ids.iter().copied().collect();
        let mut remaining: Vec<EntityId> = ids
            .iter()
            .copied()
            .filter(|id| !deleted_set.contains(id))
            .collect();

        // Batch-delete across sealed segments with ONE write lock per sealed
        // segment instead of calling self.delete(id) per entity (O(1) locks
        // instead of O(N) locks during MVCC VACUUM reclamation).
        if !remaining.is_empty() {
            let sealed = self.sealed.read();
            for segment_arc in sealed.iter() {
                if remaining.is_empty() {
                    break;
                }
                let (seg_id, deleted) = {
                    let mut seg = segment_arc.write();
                    let seg_id = seg.id();
                    let deleted = seg.force_delete_batch(&remaining);
                    (seg_id, deleted)
                };
                if !deleted.is_empty() {
                    {
                        let mut entity_segment = self.entity_segment.write();
                        for id in &deleted {
                            entity_segment.remove(id);
                        }
                    }
                    self.total_entities_atomic
                        .fetch_sub(deleted.len() as u64, Ordering::Relaxed);
                    for id in &deleted {
                        self.emit(LifecycleEvent::EntityDeleted(*id, seg_id));
                        deleted_set.insert(*id);
                    }
                    deleted_ids.extend(deleted);
                    remaining.retain(|id| !deleted_set.contains(id));
                }
            }
        }

        for id in remaining {
            if self.delete(id)? {
                deleted_ids.push(id);
            }
        }

        if !deleted_ids.is_empty() {
            let mut expiry = self.metadata_expiry.write();
            for id in &deleted_ids {
                expiry.replace(*id, None);
            }
        }

        Ok(deleted_ids)
    }

    /// Get metadata for an entity
    ///
    /// Callbacks of the entity scans call this for the row they are visiting,
    /// on the thread that already holds the read guards the scan took. A plain
    /// `read()` parks behind any writer that queued in between, while that
    /// writer waits for the scan's guards: neither ever proceeds. These are
    /// point reads, so they take the locks without yielding to a queued writer.
    pub fn get_metadata(&self, id: EntityId) -> Option<Metadata> {
        // Fast path: probe growing segment directly (no entity_segment needed).
        if let Some(growing_arc) = self.growing.read_recursive().as_ref() {
            let growing = growing_arc.read_recursive();
            if growing.contains(id) {
                return growing.get_metadata(id);
            }
        }

        // Fallback: entity_segment map (for pre-existing or sealed entities)
        let segment_id = self.entity_segment.read_recursive().get(&id).copied();

        let sealed = self.sealed.read_recursive();
        if let Some(seg_id) = segment_id {
            if let Some(growing_arc) = self.growing.read_recursive().as_ref() {
                let growing = growing_arc.read_recursive();
                if growing.id() == seg_id {
                    return growing.get_metadata(id);
                }
            }

            for segment in sealed.iter() {
                let segment = segment.read_recursive();
                if segment.id() == seg_id {
                    return segment.get_metadata(id);
                }
            }
        }

        sealed
            .iter()
            .find_map(|segment| {
                let segment = segment.read_recursive();
                segment.contains(id).then(|| segment.get_metadata(id))
            })
            .flatten()
    }

    /// Set metadata for an entity
    pub fn set_metadata(&self, id: EntityId, metadata: Metadata) -> Result<(), SegmentError> {
        self.materialize_backing_entity(id)?;
        let entity = self.get(id).ok_or(SegmentError::NotFound(id))?;
        let raw_deadline_ms = metadata_expiry_deadline_ms(&entity, &metadata);
        self.set_metadata_resident(id, metadata)?;
        let mut expiry = self.metadata_expiry.write();
        if entity.xmax == 0 {
            expiry.replace(id, raw_deadline_ms);
        } else {
            if raw_deadline_ms.is_some() {
                expiry.mark_historical_retained();
            }
            expiry.replace(id, None);
        }
        Ok(())
    }

    fn set_metadata_resident(&self, id: EntityId, metadata: Metadata) -> Result<(), SegmentError> {
        // Fast path: probe growing segment directly — covers entities inserted via
        // insert() which no longer writes to entity_segment.
        if let Some(growing_arc) = self.growing.read().as_ref() {
            let mut growing = growing_arc.write();
            if growing.contains(id) && growing.state().is_writable() {
                return growing.set_metadata(id, metadata);
            }
        }

        // Fallback: entity_segment map (sealed or pre-atomic-path entities)
        let segment_id = self.entity_segment.read().get(&id).copied();

        if let Some(seg_id) = segment_id {
            if let Some(growing_arc) = self.growing.read().as_ref() {
                let mut growing = growing_arc.write();
                if growing.id() == seg_id && growing.state().is_writable() {
                    return growing.set_metadata(id, metadata);
                }
            }
        }

        if let Some(entity) = self.get(id) {
            return self.update_sealed(&entity, Some(&metadata));
        }

        Err(SegmentError::NotFound(id))
    }

    /// Return at most `limit` entity IDs whose persisted TTL metadata is due.
    /// The index is ordered by absolute deadline, so this does no entity scan.
    pub fn expired_metadata_ids(&self, now_ms: u64, limit: usize) -> Vec<EntityId> {
        self.metadata_expiry.read().expired(now_ms, limit)
    }

    /// Paginate due `(deadline_ms, entity_id)` entries strictly after `after`
    /// without holding the expiry index lock across caller ownership filters.
    pub fn expired_metadata_entries_after(
        &self,
        now_ms: u64,
        after: Option<(u64, EntityId)>,
        limit: usize,
    ) -> Vec<(u64, EntityId)> {
        self.metadata_expiry
            .read()
            .expired_entries_after(now_ms, after, limit)
    }

    /// O(1) lookup of an entity's projected millisecond TTL deadline, if any.
    pub fn metadata_expiry_deadline(&self, entity_id: EntityId) -> Option<u64> {
        if self.metadata_expiry.scheduled_count() == 0 {
            return None;
        }
        self.metadata_expiry.read().deadline_for(entity_id)
    }

    /// Number of live entities currently scheduled for TTL sweeping.
    pub fn scheduled_metadata_expiry_count(&self) -> usize {
        self.metadata_expiry.scheduled_count()
    }

    /// Lock-free check indicating whether this collection has ANY live scheduled
    /// TTL expiry OR retains historical swept/MVCC-deleted TTL versions that may
    /// still be visible to open snapshots (`B-95`).
    ///
    /// Read/count/projection/cluster fast-path shortcuts MUST gate on this
    /// method rather than `scheduled_metadata_expiry_count() == 0`.
    #[inline]
    pub fn has_any_metadata_expiry_versions(&self) -> bool {
        self.metadata_expiry.has_any_or_historical()
    }

    pub fn metadata_expiry_entries(&self) -> Vec<(u64, EntityId)> {
        self.metadata_expiry.read().entries()
    }

    pub fn restore_metadata_expiry_projection(&self, entries: &[(u64, EntityId)], ready: bool) {
        self.metadata_expiry.write().replace_all(entries);
        self.metadata_expiry_projection_ready
            .store(ready, Ordering::Release);
    }

    pub fn metadata_expiry_projection_ready(&self) -> bool {
        self.metadata_expiry_projection_ready
            .load(Ordering::Acquire)
    }

    pub fn mark_metadata_expiry_projection_ready(&self) {
        self.metadata_expiry_projection_ready
            .store(true, Ordering::Release);
    }

    pub fn remove_metadata_expiry(&self, entity_id: EntityId) {
        self.metadata_expiry.write().replace(entity_id, None);
    }

    pub fn remove_metadata_expiry_batch(&self, entity_ids: &[EntityId]) {
        if entity_ids.is_empty() || self.metadata_expiry.scheduled_count() == 0 {
            return;
        }
        let mut expiry = self.metadata_expiry.write();
        for &id in entity_ids {
            expiry.replace(id, None);
        }
    }

    /// Rebuild the volatile deadline projection while recovery is already
    /// decoding a persisted record. This does not materialize the entity.
    pub fn restore_metadata_expiry(&self, entity: &UnifiedEntity, metadata: Option<&Metadata>) {
        let raw_deadline_ms = metadata.and_then(|value| metadata_expiry_deadline_ms(entity, value));
        let mut expiry = self.metadata_expiry.write();
        if entity.xmax == 0 {
            expiry.replace(entity.id, raw_deadline_ms);
        } else {
            if raw_deadline_ms.is_some() {
                expiry.mark_historical_retained();
            }
            expiry.replace(entity.id, None);
        }
    }

    /// Check if growing segment should be sealed. `true`: it was.
    fn maybe_seal_growing(&self) -> Result<bool, SegmentError> {
        let should_seal = |growing: &GrowingSegment| {
            growing.should_seal(&self.config.segment_config)
                || growing.idle_secs() >= self.config.idle_seal_secs
        };
        let seal = {
            let growing = self.growing.read();
            growing
                .as_ref()
                .is_some_and(|growing| should_seal(&growing.read()))
        };
        // Ask again: another writer can have sealed it.
        Ok(seal && self.seal_current_if(should_seal)?.is_some())
    }

    /// Store the rows of the segment that was sealed last as a server that was
    /// never stopped stores them: in less memory.
    fn compact_restored_segment(&self) {
        let sealed = self.sealed.write();
        let Some(segment) = sealed.last() else {
            return;
        };
        if Arc::strong_count(segment) == 1 {
            let segment = Arc::clone(segment);
            let mut segment = segment.write();
            drop(sealed);
            segment.move_rows_to_flat();
        }
    }

    /// Give back the memory of rows that the log of changes deletes again. A
    /// segment that a query reads keeps them until the next VACUUM.
    pub(super) fn free_replayed_deletes(&self) {
        let sealed = self.sealed.write();
        for segment in sealed.iter() {
            if Arc::strong_count(segment) == 1 && segment.read().many_rows_deleted() {
                segment.write().compact_dead_tombstones(false);
            }
        }
    }

    /// Seal the current growing segment
    pub fn seal_current(&self) -> Result<SegmentId, SegmentError> {
        self.seal_current_if(|_| true)?
            .ok_or(SegmentError::InvalidState(SegmentState::Sealed))
    }

    fn seal_current_if(
        &self,
        should_seal: impl FnOnce(&GrowingSegment) -> bool,
    ) -> Result<Option<SegmentId>, SegmentError> {
        // Keep topology publication atomic for cursors that capture growing
        // and sealed under the same lock order: growing, then sealed.
        let mut growing_slot = self.growing.write();
        if let Some(growing_arc) = growing_slot.as_ref() {
            let mut growing = growing_arc.write();
            if !should_seal(&growing) {
                return Ok(None);
            }
            // A segment can adopt high sequence numbers even without a paged
            // backing. Pass them on before a successor can take this slot.
            self.restore_sequence_id_next(growing.sequence_id_next());
            let seg_id = growing.id();
            let entity_count = growing.stats().entity_count as u64;

            // Seal it
            growing.seal()?;
            growing.attach_count(&self.sealed_row_count);

            // Move to sealed list (we need to extract it from the Arc)
            drop(growing); // Release write lock

            // In a real implementation, we'd convert to SealedSegment here
            // For now, we keep it as-is since GrowingSegment implements UnifiedSegment
            let growing_arc = growing_slot
                .take()
                .expect("sealed source remains published");
            self.sealed.write().push(growing_arc);
            drop(growing_slot);

            // Mark sealed segment pages all-visible — they're now immutable
            self.mark_sealed_pages_visible(entity_count);

            // Update stats
            {
                let mut stats = self.stats.write();
                stats.growing_count = stats.growing_count.saturating_sub(1);
                stats.sealed_count += 1;
                stats.seal_ops += 1;
            }

            self.emit(LifecycleEvent::SegmentSealed(seg_id));

            return Ok(Some(seg_id));
        }

        Ok(None)
    }

    /// Force seal (for testing/manual control)
    pub fn force_seal(&self) -> Result<Option<SegmentId>, SegmentError> {
        let has_growing = self.growing.read().is_some();
        if has_growing {
            Ok(Some(self.seal_current()?))
        } else {
            Ok(None)
        }
    }

    /// Fraction of "pages" in sealed segments that are marked all-visible.
    ///
    /// Sealed segments are immutable so all their rows are safe for
    /// index-only scans. The growing segment is never counted (writes
    /// may be in-flight). Uses `rows_per_page = 256` (matching 8 KB pages
    /// with ~32-byte rows).
    ///
    /// Returns a value in `[0.0, 1.0]`. 1.0 when all sealed rows are
    /// visible; 0.0 when there are no sealed segments.
    pub fn all_visible_fraction(&self) -> f64 {
        const ROWS_PER_PAGE: u32 = 256;
        let sealed = self.sealed.read();
        if sealed.is_empty() {
            return 0.0;
        }
        let mut total_pages: u64 = 0;
        for seg_arc in sealed.iter() {
            let seg = seg_arc.read();
            let entity_count = seg.stats().entity_count as u64;
            let pages = entity_count.div_ceil(ROWS_PER_PAGE as u64);
            total_pages += pages;
        }
        if total_pages == 0 {
            return 0.0;
        }
        let visible = self.visibility_map.all_visible_count();
        (visible as f64 / total_pages as f64).min(1.0)
    }

    /// Mark all pages of newly sealed segments as all-visible in the
    /// visibility map. Called internally after `seal_current`.
    fn mark_sealed_pages_visible(&self, seg_entity_count: u64) {
        const ROWS_PER_PAGE: u32 = 256;
        let existing_visible = self.visibility_map.all_visible_count();
        // Append pages starting after the last known visible page
        let start_page = existing_visible as u32;
        let new_pages = seg_entity_count.div_ceil(ROWS_PER_PAGE as u64);
        let end_page = start_page + new_pages as u32;
        self.visibility_map.mark_range_visible(start_page, end_page);
    }

    /// Probe a unique-key lookup in each segment under the same entity
    /// locks used by scans and writes. Lookup state is rebuilt lazily after
    /// recovery, consolidation, or a key-changing mutation.
    #[doc(hidden)]
    pub fn find_unique_key_conflict(
        &self,
        columns: &[Vec<String>],
        key_index: usize,
        signatures: &[String],
        exclude_id: Option<EntityId>,
        reserves_key: &impl Fn(&UnifiedEntity) -> bool,
    ) -> Option<EntityId> {
        if let Some(growing) = self.growing.read().as_ref() {
            if let Some(id) = growing.read().find_unique_key_conflict(
                columns,
                key_index,
                signatures,
                exclude_id,
                reserves_key,
            ) {
                return Some(id);
            }
        }
        for segment in self.sealed.read().iter() {
            if let Some(id) = segment.read().find_unique_key_conflict(
                columns,
                key_index,
                signatures,
                exclude_id,
                reserves_key,
            ) {
                return Some(id);
            }
        }
        None
    }

    /// Iterate over all entities in-place without collecting into a Vec.
    ///
    /// The callback receives a reference to each entity. Return `true` to
    /// continue iteration, `false` to stop early (e.g. when a LIMIT is reached).
    /// This avoids the allocation and cloning overhead of `query_all`.
    pub fn for_each_entity<F>(&self, callback: F)
    where
        F: FnMut(&UnifiedEntity) -> bool,
    {
        self.for_each_entity_in_segments(|_| true, || true, callback);
    }

    /// Read the sealed subtotal and the writable segment under the same topology
    /// fence as sealing. Only segments whose writer range overlaps a hidden
    /// transaction need to visit rows.
    pub fn resident_row_count(
        &self,
        snapshot: Option<&SnapshotContext>,
    ) -> Option<super::scan_metrics::CountScan> {
        let backing = self.backing.read();
        if snapshot.is_some_and(|ctx| {
            ctx.serializable_reader.is_some() || ctx.branch.is_some() || !ctx.own_xids.is_empty()
        }) || backing.is_some()
            || !self.archived.read().is_empty()
            || self.column_schema().is_some_and(|schema| {
                schema
                    .iter()
                    .any(|c| c == super::visibility::MODERATION_STATUS_FIELD)
            })
        {
            return None;
        }
        let growing = self.growing.read();
        let sealed = self.sealed.read();
        let count = self.sealed_row_count.lock();
        if count.blocked_segments != 0 {
            return None;
        }
        let mut scan = super::scan_metrics::CountScan::default();
        if snapshot
            .zip(count.xid_range)
            .is_none_or(|(ctx, (min, max))| {
                ctx.manager.snapshot_covers_count(&ctx.snapshot, min, max)
            })
        {
            scan.matched = count.rows;
            drop(count);
        } else {
            drop(count);
            for segment in sealed.iter() {
                segment
                    .read()
                    .count_rows_for_snapshot(snapshot, &mut scan)?;
            }
        }
        if let Some(segment) = growing.as_ref() {
            segment
                .read()
                .count_rows_for_snapshot(snapshot, &mut scan)?;
        }
        Some(scan)
    }

    /// What the entities in memory show, as a walk over all of them would. Rows
    /// that are only on disk are not part of it.
    pub fn resident_summary(&self) -> ResidentSummary {
        let mut summary = ResidentSummary::default();
        let (growing, sealed) = self.segments_at_once();
        for segment in growing.iter().chain(sealed.iter()) {
            segment.read().add_to_summary(&mut summary);
        }
        summary
    }

    /// For tests: the next checkpoint finds the journal too short, as after
    /// more changes than `CHECKPOINT_MUTATIONS_MAX`.
    #[doc(hidden)]
    pub fn forget_checkpoint_mutations(&self) {
        let growing = self.growing.read();
        let sealed = self.sealed.read();
        for segment in growing.iter().chain(sealed.iter()) {
            segment.write().forget_checkpoint_mutations();
        }
    }

    /// Collect the rows that change from now on, `max` of them at most.
    #[doc(hidden)]
    pub fn watch_changes(&self, max: usize) -> super::change_watch::ChangeWatch {
        self.change_watches.watch(max)
    }

    /// Segment identities and mutation counters, sampled without scanning rows.
    #[doc(hidden)]
    pub fn checkpoint_revisions(&self) -> Vec<(u64, u64)> {
        let growing = self.growing.read();
        let sealed = self.sealed.read();
        growing
            .iter()
            .chain(sealed.iter())
            .map(|segment| {
                let segment = segment.read();
                (segment.id(), segment.checkpoint_revision())
            })
            .collect()
    }

    /// Conservative foreground pacing estimate, with no row scans. An ID in
    /// multiple segments or in the removal set can only inflate this bound.
    #[doc(hidden)]
    pub fn checkpoint_row_bound(&self, before: &[(u64, u64)]) -> Option<usize> {
        let backing = self.backing.try_read()?;
        let removed = backing.as_ref().map_or(0, |base| base.removed.len());
        drop(backing);
        if self.consolidation.try_read()?.is_some() {
            return None;
        }
        Some(removed.saturating_add(self.resident_row_bound(before)?))
    }

    /// As [`Self::checkpoint_row_bound`], for a caller that must not take a
    /// busy base for an unknown count. A checkpoint holds the base again and
    /// again while writers run. Its removals are left out then.
    #[doc(hidden)]
    pub fn checkpoint_row_bound_beside_base(&self, before: &[(u64, u64)]) -> Option<usize> {
        let removed = self
            .backing
            .try_read()
            .and_then(|backing| backing.as_ref().map(|base| base.removed.len()))
            .unwrap_or(0);
        if self
            .consolidation
            .try_read()
            .is_some_and(|consolidation| consolidation.is_some())
        {
            return None;
        }
        Some(removed.saturating_add(self.resident_row_bound(before)?))
    }

    fn resident_row_bound(&self, before: &[(u64, u64)]) -> Option<usize> {
        let mut rows = 0_usize;
        let previous: HashMap<_, _> = before.iter().copied().collect();
        let growing = self.growing.read();
        let sealed = self.sealed.read();
        let mut retained = 0;
        for segment in growing.iter().chain(sealed.iter()) {
            let segment = segment.read();
            let revision = previous.get(&segment.id()).copied();
            retained += usize::from(revision.is_some());
            rows = rows.saturating_add(segment.checkpoint_row_bound(revision.unwrap_or(0))?);
        }
        (retained == before.len() && previous.len() == before.len()).then_some(rows)
    }

    #[doc(hidden)]
    pub fn checkpoint_mutations_since(&self, before: &[(u64, u64)]) -> Option<Vec<EntityId>> {
        let growing = self.growing.read();
        let sealed = self.sealed.read();
        // Sealing moves the same segment from growing to sealed, and a later
        // write creates a new growing segment. Neither operation invalidates
        // the old segments' mutation journals. Match identities rather than
        // positions so these ordinary lifecycle changes retain sparse proofs.
        let previous: HashMap<_, _> = before.iter().copied().collect();
        if previous.len() != before.len() {
            return None;
        }
        // Ask every journal whether it reaches back before any of them is read.
        // The growing segment comes first and may hold thousands of rows. Next
        // to a sealed one whose journal is exhausted they were collected for
        // nothing, by a statement every few milliseconds and for each table,
        // until the server did little else.
        //
        // This pass can only refuse. "Nothing changed" and every other answer
        // comes from the journals below, which refuse by the same rule: a row
        // missing from the answer would be missing from the checkpoint.
        let mut retained_sources = 0;
        for segment in growing.iter().chain(sealed.iter()) {
            let segment = segment.read();
            let revision = previous.get(&segment.id()).copied();
            retained_sources += usize::from(revision.is_some());
            segment.checkpoint_row_bound(revision.unwrap_or(0))?;
        }
        // Consolidation or removal can hide changes from an old source. Keep
        // conservative full validation whenever a previous identity is absent.
        if retained_sources != previous.len() {
            return None;
        }
        let mut changed = std::collections::BTreeSet::new();
        for segment in growing.iter().chain(sealed.iter()) {
            let segment = segment.read();
            // A new segment must account for its entire history from revision
            // zero. A journal exhausted since the question still ends here.
            let revision = previous.get(&segment.id()).copied().unwrap_or(0);
            changed.extend(segment.checkpoint_mutations_since(revision)?);
            if changed.len() > super::segment::CHECKPOINT_MUTATIONS_MAX {
                return None;
            }
        }
        Some(changed.into_iter().collect())
    }

    #[doc(hidden)]
    pub fn checkpoint_tracking_bytes(&self) -> usize {
        let growing = self.growing.read();
        let sealed = self.sealed.read();
        growing
            .iter()
            .chain(sealed.iter())
            .map(|segment| segment.read().checkpoint_tracking_bytes())
            .sum()
    }

    /// Called during exclusive startup, after restoring or checking a table.
    pub fn remember_verified_uuid(&self, signature: [u8; 32]) {
        *self.uuid_check.lock() = Some(UuidCheck {
            signature,
            segments: self.checkpoint_revisions(),
        });
    }

    pub fn verified_uuid(&self) -> Option<[u8; 32]> {
        let check = self.uuid_check.lock();
        let check = check.as_ref()?;
        (check.segments == self.checkpoint_revisions()).then_some(check.signature)
    }

    /// Older servers call this when linked against a newer 1.x engine.
    /// Reuse the derived metadata fingerprint only while its rows and stats match.
    #[doc(hidden)]
    pub fn cached_physical_root(&self, seed: u64, compute: impl FnOnce() -> u64) -> u64 {
        let segments = self.checkpoint_revisions();
        let mut cache = self.physical_root_cache.lock();
        if let Some(previous) = cache.as_ref() {
            if previous.seed == seed && previous.segments == segments {
                return previous.root;
            }
        }
        let root = compute();
        *cache = Some(PhysicalRootCacheEntry {
            segments,
            seed,
            root,
        });
        root
    }

    /// Changes with every change of the rows in memory, without reading them.
    /// The revisions start again when the collection is opened, so the number
    /// of the opening is part of it.
    #[doc(hidden)]
    pub fn content_revision(&self) -> (u64, Vec<(u64, u64)>) {
        (self.opening, self.checkpoint_revisions())
    }

    /// Visit rows in the same stable ID order as sorting `query_all`, without
    /// cloning their payloads. The caller fences mutations while fingerprinting.
    /// Pin source segments, but hold only one segment guard during each visit.
    /// Callbacks must not re-enter storage while that guard is held.
    #[doc(hidden)]
    pub fn for_each_entity_in_id_order(&self, mut visit: impl FnMut(&UnifiedEntity) -> bool) {
        self.for_each_entity_source_in_id_order(|_, entity| visit(entity));
    }

    /// Keep the physical scan's global ID order while cloning only its page.
    #[doc(hidden)]
    pub fn page_in_id_order(&self, offset: usize, limit: usize) -> (usize, Vec<UnifiedEntity>) {
        let end = offset.saturating_add(limit);
        let mut total = 0;
        let mut items = Vec::with_capacity(limit.min(self.count()));
        self.for_each_entity_in_id_order(|entity| {
            if total >= offset && total < end {
                items.push(entity.clone());
            }
            total += 1;
            true
        });
        self.restore_owned_row_schemas(items.iter_mut());
        (total, items)
    }

    #[doc(hidden)]
    pub fn for_each_entity_with_metadata_in_id_order(
        &self,
        mut visit: impl FnMut(&UnifiedEntity, Option<Metadata>) -> bool,
    ) {
        self.for_each_entity_source_in_id_order(|segment, entity| {
            visit(entity, segment.get_metadata(entity.id))
        });
    }

    fn for_each_entity_source_in_id_order(
        &self,
        mut visit: impl FnMut(&GrowingSegment, &UnifiedEntity) -> bool,
    ) {
        let (segments, order) = self.rows_in_id_order();
        for (id, source) in order {
            let segment = segments[source].read();
            if let Some(entity) = segment.get(id) {
                if !visit(&segment, entity) {
                    break;
                }
            }
        }
    }

    /// Every row in memory by ID, with the position of its segment. An ID that
    /// is in several segments keeps their order.
    #[allow(clippy::type_complexity)]
    fn rows_in_id_order(
        &self,
    ) -> (
        Vec<Arc<ShardedRwLock<GrowingSegment>>>,
        Vec<(EntityId, usize)>,
    ) {
        let (growing, sealed) = self.segments_at_once();
        let segments: Vec<_> = growing.into_iter().chain(sealed).collect();
        let mut order = Vec::new();
        for (source, segment) in segments.iter().enumerate() {
            let segment = segment.read();
            // Growing by doubling would need up to three times the memory.
            order.reserve_exact(segment.stats().entity_count);
            segment.for_each_fast(|entity| {
                order.push((entity.id, source));
                true
            });
        }
        order.sort_by_key(|(id, _)| id.raw());
        (segments, order)
    }

    /// Visit borrowed rows with metadata under the same segment read guard.
    /// Callbacks must not re-enter this manager while the guard is held.
    #[doc(hidden)]
    pub fn for_each_entity_with_metadata(
        &self,
        mut callback: impl FnMut(&UnifiedEntity, Option<Metadata>) -> bool,
    ) {
        self.for_each_entity_source(|segment, entity| {
            callback(entity, segment.get_metadata(entity.id))
        });
    }

    /// The growing segment and the sealed ones as they are at one moment, in
    /// the lock order of sealing. Looking at one list after the other finds a
    /// segment twice that is sealed in between. No list stays locked, so a long
    /// read doesn't hold up a seal, and with it every writer.
    #[allow(clippy::type_complexity)]
    fn segments_at_once(
        &self,
    ) -> (
        Option<Arc<ShardedRwLock<GrowingSegment>>>,
        Vec<Arc<ShardedRwLock<GrowingSegment>>>,
    ) {
        let growing = self.growing.read();
        let sealed = self.sealed.read();
        (growing.clone(), sealed.clone())
    }

    fn for_each_entity_source(
        &self,
        mut callback: impl FnMut(&GrowingSegment, &UnifiedEntity) -> bool,
    ) {
        let (growing, sealed) = self.segments_at_once();
        if let Some(growing_arc) = growing {
            let growing = growing_arc.read();
            if !growing.for_each_fast(|entity| callback(&growing, entity)) {
                return;
            }
        }
        for segment_arc in sealed.iter() {
            let segment = segment_arc.read();
            if !segment.for_each_fast(|entity| callback(&segment, entity)) {
                return;
            }
        }
    }

    fn for_each_entity_in_segments<F>(
        &self,
        segment_filter: impl Fn(&GrowingSegment) -> bool,
        mut before_segment: impl FnMut() -> bool,
        mut callback: F,
    ) where
        F: FnMut(&UnifiedEntity) -> bool,
    {
        let (growing, sealed) = self.segments_at_once();
        // Growing segment — direct iteration (no Box<dyn>)
        // Try non-blocking read first; fall back to blocking only when a writer
        // is actively holding the write lock (rare in read-heavy workloads).
        if let Some(growing_arc) = growing {
            if !before_segment() {
                return;
            }
            let growing = if let Some(g) = growing_arc.try_read() {
                g
            } else {
                growing_arc.read()
            };
            if segment_filter(&growing) && !growing.for_each_fast(&mut callback) {
                return;
            }
        }

        // Sealed segments
        for segment_arc in sealed.iter() {
            if !before_segment() {
                return;
            }
            let segment = segment_arc.read();
            if segment_filter(&segment) && !segment.for_each_fast(&mut callback) {
                return;
            }
        }
    }

    /// Count resident rows using at most two tasks. A predicate can decline a row.
    /// On fallback, only resident visits are reported so EXPLAIN includes the retry.
    #[cfg(not(target_arch = "wasm32"))]
    pub fn try_parallel_resident_count<P>(
        &self,
        make_predicate: impl Fn() -> P + Sync,
    ) -> Option<(crate::storage::scan_metrics::CountScan, bool)>
    where
        P: FnMut(&UnifiedEntity) -> Option<bool>,
    {
        use crate::storage::scan_metrics::CountScan;

        let backing = self.backing.read();
        if backing.is_some() {
            return None;
        }
        // Capture membership in the same lock order as sealing. A segment that
        // moves from growing to sealed during execution must be counted once.
        let segments: Vec<_> = {
            let growing = self.growing.read();
            let sealed = self.sealed.read();
            if sealed.len() < 2 || rayon::current_num_threads() < 2 {
                return None;
            }
            sealed.iter().chain(growing.iter()).cloned().collect()
        };
        let scan = |segments: &[Arc<ShardedRwLock<GrowingSegment>>]| {
            let mut counts = CountScan::default();
            for segment in segments {
                let segment = segment.read();
                // A writer needs this same lock to change authoritative TTL metadata.
                if segment.has_entity_metadata() {
                    return (counts, false);
                }
                let mut matches = make_predicate();
                if !segment.for_each_fast(|row| {
                    counts.resident += 1;
                    if let Some(matched) = matches(row) {
                        counts.matched += u64::from(matched);
                        true
                    } else {
                        false
                    }
                }) {
                    return (counts, false);
                }
            }
            (counts, true)
        };
        let (left, right) = segments.split_at(segments.len() / 2);
        let ((mut counts, left_done), (other, right_done)) =
            rayon::join(|| scan(left), || scan(right));
        counts.resident += other.resident;
        let complete = left_done && right_done;
        counts.matched = if complete {
            counts.matched + other.matched
        } else {
            0
        };
        Some((counts, complete))
    }

    /// Parallel fold across all entities. Each sealed segment is
    /// processed on its own rayon task; the growing segment stays on
    /// the caller thread (its read lock is briefly held).
    ///
    /// - `init` builds a fresh accumulator per thread.
    /// - `fold` mutates an accumulator with one entity at a time.
    /// - `reduce` combines two accumulators into one.
    ///
    /// The returned value is the reduction of every per-thread
    /// accumulator. Use this for aggregate-shape workloads (GROUP BY)
    /// where per-thread partial state can be merged cheaply.
    ///
    /// NOTE: when there are 0 or 1 sealed segments, the parallel path
    /// is skipped and the work runs sequentially to avoid rayon
    /// overhead on tiny tables.
    pub fn fold_entities_parallel<T, FInit, FFold, FReduce>(
        &self,
        init: FInit,
        fold: FFold,
        reduce: FReduce,
    ) -> T
    where
        T: Send,
        FInit: Fn() -> T + Send + Sync,
        FFold: Fn(T, &UnifiedEntity) -> T + Send + Sync,
        FReduce: Fn(T, T) -> T + Send + Sync,
    {
        #[cfg(not(target_arch = "wasm32"))]
        use rayon::prelude::*;

        // Growing segment — always sequential (single writer lock,
        // usually small working set).
        let mut acc = init();
        let (growing, segments) = self.segments_at_once();
        if let Some(growing_arc) = growing {
            let growing = if let Some(g) = growing_arc.try_read() {
                g
            } else {
                growing_arc.read()
            };
            growing.for_each_fast(|entity| {
                acc = fold(std::mem::replace(&mut acc, init()), entity);
                true
            });
        }

        // Sealed segments: rayon workers fan out without blocking writers.
        if segments.len() <= 1 {
            for seg_arc in &segments {
                let seg = seg_arc.read();
                seg.for_each_fast(|entity| {
                    acc = fold(std::mem::replace(&mut acc, init()), entity);
                    true
                });
            }
            return acc;
        }

        #[cfg(not(target_arch = "wasm32"))]
        let segments = segments.into_par_iter();
        #[cfg(target_arch = "wasm32")]
        let segments = segments.into_iter();
        let partials = segments.map(|seg_arc| {
            let mut local = init();
            let seg = seg_arc.read();
            seg.for_each_fast(|entity| {
                local = fold(std::mem::replace(&mut local, init()), entity);
                true
            });
            local
        });
        #[cfg(not(target_arch = "wasm32"))]
        let sealed_acc = partials.reduce(&init, &reduce);
        #[cfg(target_arch = "wasm32")]
        let sealed_acc = partials.fold(init(), &reduce);

        reduce(acc, sealed_acc)
    }

    /// Parallel fold across growing + sealed segments using `&mut T` so `init`
    /// is invoked once per segment rather than once per row.
    pub fn fold_entities_parallel_mut<T, FInit, FFold, FReduce>(
        &self,
        init: FInit,
        fold: FFold,
        reduce: FReduce,
    ) -> T
    where
        T: Send,
        FInit: Fn() -> T + Send + Sync,
        FFold: Fn(&mut T, &UnifiedEntity) + Send + Sync,
        FReduce: Fn(T, T) -> T + Send + Sync,
    {
        #[cfg(not(target_arch = "wasm32"))]
        use rayon::prelude::*;

        let mut acc = init();
        let (growing, segments) = self.segments_at_once();
        if let Some(growing_arc) = growing {
            let growing = if let Some(g) = growing_arc.try_read() {
                g
            } else {
                growing_arc.read()
            };
            growing.for_each_fast(|entity| {
                fold(&mut acc, entity);
                true
            });
        }

        if segments.len() <= 1 {
            for seg_arc in &segments {
                let seg = seg_arc.read();
                seg.for_each_fast(|entity| {
                    fold(&mut acc, entity);
                    true
                });
            }
            return acc;
        }

        #[cfg(not(target_arch = "wasm32"))]
        let segments = segments.into_par_iter();
        #[cfg(target_arch = "wasm32")]
        let segments = segments.into_iter();
        let partials = segments.map(|seg_arc| {
            let mut local = init();
            let seg = seg_arc.read();
            seg.for_each_fast(|entity| {
                fold(&mut local, entity);
                true
            });
            local
        });
        #[cfg(not(target_arch = "wasm32"))]
        let sealed_acc = partials.reduce(&init, &reduce);
        #[cfg(target_arch = "wasm32")]
        let sealed_acc = partials.fold(init(), &reduce);

        reduce(acc, sealed_acc)
    }

    /// Zone-map-aware iteration across all segments.
    ///
    /// Like `for_each_entity`, but checks `zone_preds` against each segment's
    /// column zone maps before iterating. Segments where any predicate can
    /// definitively prove no rows match are skipped entirely.
    ///
    /// `zone_preds`: slice of `(column_name, ZoneColPred)` extracted from the WHERE clause.
    /// Empty slice → same behaviour as `for_each_entity` (no pruning).
    pub fn for_each_entity_zoned<F>(&self, zone_preds: &[(&str, ZoneColPred<'_>)], mut callback: F)
    where
        F: FnMut(&UnifiedEntity) -> bool,
    {
        let _ = self.for_each_entity_zoned_with_stats(zone_preds, &mut callback);
    }

    pub fn for_each_entity_zoned_with_stats<F>(
        &self,
        zone_preds: &[(&str, ZoneColPred<'_>)],
        mut callback: F,
    ) -> SegmentScanStats
    where
        F: FnMut(&UnifiedEntity) -> bool,
    {
        let mut scan_stats = SegmentScanStats::default();
        // Growing segment — never skip (it's receiving writes, zones are partial).
        // Try a non-blocking read first: if a writer is currently inserting
        // (holding the write lock), try_read() returns None and we fall back to
        // the blocking read.  In low-contention workloads (reads far outnumber
        // writes) the try_read() almost always succeeds and readers never stall.
        let (growing, sealed) = self.segments_at_once();
        if let Some(growing_arc) = growing {
            scan_stats.segments_total += 1;
            scan_stats.segments_scanned += 1;
            let growing = if let Some(g) = growing_arc.try_read() {
                g
            } else {
                growing_arc.read()
            };
            if !growing.for_each_fast(&mut callback) {
                return scan_stats;
            }
        }

        // Sealed segments — check zone maps before iterating
        for segment_arc in sealed.iter() {
            scan_stats.segments_total += 1;
            let segment = segment_arc.read();
            if !zone_preds.is_empty() && segment.can_skip_zone_preds(zone_preds) {
                scan_stats.segments_pruned += 1;
                continue; // entire segment pruned
            }
            scan_stats.segments_scanned += 1;
            if !segment.for_each_fast(&mut callback) {
                return scan_stats;
            }
        }
        scan_stats
    }

    /// Zone-map-aware parallel query.
    ///
    /// Like `query_all` but applies `zone_preds` on the main thread to
    /// prune sealed segments before spawning workers — segments that
    /// provably contain no matching rows are skipped entirely.
    ///
    /// Zone check runs single-threaded (it reads per-segment metadata,
    /// not row data), so it's cheap. Surviving segments are then scanned
    /// in parallel using `std::thread::scope` when there are > 1 of them.
    pub fn query_all_zoned<F>(
        &self,
        zone_preds: &[(&str, ZoneColPred<'_>)],
        filter: F,
    ) -> Vec<UnifiedEntity>
    where
        F: Fn(&UnifiedEntity) -> bool + Sync,
    {
        self.query_all_zoned_with_stats(zone_preds, filter).0
    }

    pub fn query_all_zoned_with_stats<F>(
        &self,
        zone_preds: &[(&str, ZoneColPred<'_>)],
        filter: F,
    ) -> (Vec<UnifiedEntity>, SegmentScanStats)
    where
        F: Fn(&UnifiedEntity) -> bool + Sync,
    {
        self.project_all_zoned_with_stats(zone_preds, |entity| {
            filter(entity).then(|| entity.clone())
        })
    }

    fn project_all_zoned_with_stats<T, F>(
        &self,
        zone_preds: &[(&str, ZoneColPred<'_>)],
        project: F,
    ) -> (Vec<T>, SegmentScanStats)
    where
        T: Send,
        F: Fn(&UnifiedEntity) -> Option<T> + Sync,
    {
        let mut results = Vec::new();
        let mut scan_stats = SegmentScanStats::default();

        // Growing segment — always scan, no zone skip (zones are partial).
        // Non-blocking try_read() avoids stalling behind in-progress inserts.
        let (growing, sealed) = self.segments_at_once();
        if let Some(growing_arc) = growing {
            scan_stats.segments_total += 1;
            scan_stats.segments_scanned += 1;
            let growing = if let Some(g) = growing_arc.try_read() {
                g
            } else {
                growing_arc.read()
            };
            results.extend(growing.iter().filter_map(&project));
        }

        // Sealed segments: zone-prune on main thread, then scan in parallel.
        // Collect only the segments that survive zone-predicate pruning.
        let surviving: Vec<_> = sealed
            .iter()
            .filter(|seg_arc| {
                scan_stats.segments_total += 1;
                if zone_preds.is_empty() {
                    scan_stats.segments_scanned += 1;
                    return true;
                }
                let seg = seg_arc.read();
                if seg.can_skip_zone_preds(zone_preds) {
                    scan_stats.segments_pruned += 1;
                    false
                } else {
                    scan_stats.segments_scanned += 1;
                    true
                }
            })
            .collect();

        let use_parallel = surviving.len() > 1 && crate::execution::should_parallelize();

        if use_parallel {
            let project_ref = &project;
            let segment_results: Vec<Vec<T>> = std::thread::scope(|s| {
                surviving
                    .iter()
                    .map(|segment| {
                        s.spawn(move || {
                            segment
                                .read()
                                .iter()
                                .filter_map(project_ref)
                                .collect::<Vec<_>>()
                        })
                    })
                    .collect::<Vec<_>>()
                    .into_iter()
                    .map(|handle| match handle.join() {
                        Ok(batch) => batch,
                        Err(panic) => std::panic::resume_unwind(panic),
                    })
                    .collect()
            });
            for batch in segment_results {
                results.extend(batch);
            }
        } else {
            for segment_arc in surviving {
                let seg = segment_arc.read();
                results.extend(seg.iter().filter_map(&project));
            }
        }

        (results, scan_stats)
    }

    /// Visibility predicate for the `scan_*` family. `Some` delegates to the
    /// canonical `entity_visible_with_context`; `None` supports low-level
    /// callers that intentionally scan without a statement snapshot and keeps
    /// the documented resolver fallback — moderation gate plus hiding
    /// superseded physical versions — instead of showing every version.
    pub fn scan_entity_visible(snapshot: Option<&SnapshotContext>, entity: &UnifiedEntity) -> bool {
        match snapshot {
            Some(ctx) => entity_visible_with_context(Some(ctx), entity),
            None => {
                !crate::storage::visibility::entity_moderation_hidden(entity) && entity.xmax == 0
            }
        }
    }

    /// Scan every segment under an explicit MVCC snapshot.
    ///
    /// Visibility is evaluated while each segment iterator is active, before
    /// the caller's filter. Unlike the raw iteration methods, this entry point
    /// does not consult thread-local snapshot state, so it preserves the same
    /// view when invoked from a different thread.
    pub fn scan<F>(&self, snapshot: Option<&SnapshotContext>, filter: F) -> Vec<UnifiedEntity>
    where
        F: Fn(&UnifiedEntity) -> bool + Sync,
    {
        self.query_all(|entity| Self::scan_entity_visible(snapshot, entity) && filter(entity))
    }

    /// Probe each segment's physical key index, retaining MVCC history candidates.
    /// Cost is O(segment count + versions of this key), rather than all collection rows.
    /// `project` runs under a segment read guard: keep it bounded and do not
    /// re-enter storage. Only the owned projection leaves the guard.
    #[doc(hidden)]
    pub fn project_key_entity<T>(
        &self,
        key: &str,
        snapshot: Option<&SnapshotContext>,
        versioned: bool,
        mut project: impl FnMut(&UnifiedEntity) -> T,
    ) -> Option<T> {
        self.project_key_entity_with_metadata(key, snapshot, versioned, |entity, _| project(entity))
    }

    /// Like [`Self::project_key_entity`], also passing the matched row's
    /// metadata under the same segment read guard without re-entering storage.
    #[doc(hidden)]
    pub fn project_key_entity_with_metadata<T>(
        &self,
        key: &str,
        snapshot: Option<&SnapshotContext>,
        versioned: bool,
        mut project: impl FnMut(&UnifiedEntity, Option<&Metadata>) -> T,
    ) -> Option<T> {
        let mut probe = |segment: &GrowingSegment, best: &mut Option<((u64, u64), T)>| {
            if let Some(entity) = segment.find_key_entity(key, versioned, &mut |entity| {
                !versioned || Self::scan_entity_visible(snapshot, entity)
            }) {
                let rank = (entity.xmin, entity.id.raw());
                if best
                    .as_ref()
                    .is_none_or(|(best_rank, _)| rank >= *best_rank)
                {
                    let metadata = segment.get_metadata(entity.id);
                    *best = Some((rank, project(entity, metadata.as_ref())));
                }
            }
        };
        let mut best = None;
        if let Some(growing) = self.growing.read().as_ref() {
            probe(&growing.read(), &mut best);
        }
        for segment in self.sealed.read().iter() {
            if !versioned && best.is_some() {
                break;
            }
            probe(&segment.read(), &mut best);
        }
        best.map(|(_, projected)| projected)
    }

    /// Resident half of [`Self::try_visible_key_entities`], in no order.
    fn resident_key_entities(
        &self,
        key: &str,
        snapshot: &SnapshotContext,
    ) -> Vec<(UnifiedEntity, Option<Metadata>)> {
        let mut rows = Vec::new();
        let mut collect = |segment: &GrowingSegment| {
            segment.find_key_entity(key, true, &mut |entity| {
                if Self::scan_entity_visible(Some(snapshot), entity) {
                    rows.push((entity.clone(), segment.get_metadata(entity.id)));
                }
                false
            });
        };
        let (growing, sealed) = self.segments_at_once();
        if let Some(growing) = growing {
            collect(&growing.read());
        }
        for segment in sealed {
            collect(&segment.read());
        }
        rows
    }

    /// Indexed resident producer-dedup lookup; disk candidates are merged by
    /// the store. The callback borrows rows under the segment read guard.
    #[doc(hidden)]
    pub fn visit_queue_dedup(
        &self,
        queue: &str,
        key: Option<&str>,
        now: u64,
        snapshot: Option<&SnapshotContext>,
        mut visit: impl FnMut(&UnifiedEntity) -> bool,
    ) {
        let mut visible = |entity: &UnifiedEntity| {
            (key.is_some() && !Self::scan_entity_visible(snapshot, entity)) || visit(entity)
        };
        let (growing, sealed) = self.segments_at_once();
        if let Some(growing) = growing {
            if !growing
                .read()
                .visit_queue_dedup(queue, key, now, &mut visible)
            {
                return;
            }
        }
        for segment in sealed {
            if !segment
                .read()
                .visit_queue_dedup(queue, key, now, &mut visible)
            {
                return;
            }
        }
    }

    /// Collect visible graph items, pruning only under the segment read guard.
    #[doc(hidden)]
    pub fn scan_graph_kind(
        &self,
        snapshot: Option<&SnapshotContext>,
        kind: GraphEntityKind,
    ) -> Vec<UnifiedEntity> {
        self.query_all_in_segments(
            |segment| segment.may_contain_graph_kind(kind),
            |entity| Self::scan_entity_visible(snapshot, entity) && kind.matches(&entity.kind),
        )
    }

    /// Hydrate one bounded graph batch at a time. Payloads and policy callbacks
    /// leave storage locks; pinned cursors survive sealing and consolidation.
    /// Work is charged for pruned sources and every inspected physical slot.
    #[doc(hidden)]
    pub fn scan_graph_batches(
        &self,
        snapshot: Option<&SnapshotContext>,
        kind: GraphEntityKind,
        mut before_work: impl FnMut() -> bool,
        mut consume: impl FnMut(Vec<UnifiedEntity>) -> bool,
    ) -> bool {
        let segments = {
            let growing = self.growing.read();
            let sealed = self.sealed.read();
            let mut segments = Vec::with_capacity(sealed.len() + usize::from(growing.is_some()));
            for segment in growing.iter().chain(sealed.iter()) {
                if !before_work() {
                    return false;
                }
                let view = segment.read();
                if view.may_contain_graph_kind(kind) {
                    segments.push((Arc::clone(segment), view.scan_cursor()));
                }
            }
            segments
        };
        let mut ids = [EntityId::new(0); super::segment::SCAN_BATCH_SIZE];
        for (segment, mut cursor) in segments {
            while !cursor.finished() {
                let mut count = 0;
                {
                    let view = segment.read();
                    if !view.scan_batch(&mut cursor, &mut before_work, &mut |id| {
                        ids[count] = id;
                        count += 1;
                    }) {
                        return false;
                    }
                }
                if !before_work() {
                    return false;
                }
                // Hydration groups lookups by their current segment. Restore the
                // cursor's order when an update moved a candidate between sources.
                let mut batch = vec![None; count];
                self.for_each_id(&ids[..count], |position, entity| {
                    if kind.matches(&entity.kind) && Self::scan_entity_visible(snapshot, entity) {
                        batch[position] = Some(entity.clone());
                    }
                });
                if !before_work() || !consume(batch.into_iter().flatten().collect()) {
                    return false;
                }
            }
        }
        true
    }

    /// Visit visible candidates in segments that may contain the requested kind.
    /// Non-graph items in those segments still reach the callback so work budgets
    /// charge every inspected visible candidate. RLS must run outside this callback.
    /// `before_segment` runs even for pruned segments; false stops the entire scan.
    #[doc(hidden)]
    pub fn scan_graph_candidates_for_each<F>(
        &self,
        snapshot: Option<&SnapshotContext>,
        kind: GraphEntityKind,
        before_segment: impl FnMut() -> bool,
        mut callback: F,
    ) where
        F: FnMut(&UnifiedEntity) -> bool,
    {
        self.for_each_entity_in_segments(
            |segment| segment.may_contain_graph_kind(kind),
            before_segment,
            |entity| !Self::scan_entity_visible(snapshot, entity) || callback(entity),
        );
    }

    /// Visit every resident entity of the segments that may hold a graph
    /// record, whatever its visibility. A collection without any costs one
    /// check per segment.
    #[doc(hidden)]
    pub fn for_each_entity_near_graph(&self, callback: impl FnMut(&UnifiedEntity) -> bool) {
        self.for_each_entity_in_segments(
            |segment| {
                segment.may_contain_graph_kind(GraphEntityKind::Node)
                    || segment.may_contain_graph_kind(GraphEntityKind::Edge)
            },
            || true,
            callback,
        );
    }

    /// Visit every entity visible under an explicit MVCC snapshot.
    ///
    /// Returning `false` from `callback` stops the scan early. Hidden entities
    /// never reach the callback and therefore cannot stop the scan.
    pub fn scan_for_each<F>(&self, snapshot: Option<&SnapshotContext>, mut callback: F)
    where
        F: FnMut(&UnifiedEntity) -> bool,
    {
        self.for_each_entity(|entity| {
            !Self::scan_entity_visible(snapshot, entity) || callback(entity)
        });
    }

    #[doc(hidden)]
    pub fn physical_scan_cursor(&self) -> PhysicalScanCursor {
        let growing = self.growing.read();
        let sealed = self.sealed.read();
        PhysicalScanCursor {
            sources: growing
                .iter()
                .chain(sealed.iter())
                .map(|segment| (Arc::downgrade(segment), segment.read().scan_cursor()))
                .collect(),
            source: 0,
        }
    }

    /// At most one small ID batch; every inspected slot or retired source
    /// consumes work, including deleted entries that produce no candidate.
    #[doc(hidden)]
    pub fn physical_scan_batch(
        &self,
        cursor: &mut PhysicalScanCursor,
        work_left: &mut usize,
    ) -> Vec<EntityId> {
        let mut ids = Vec::with_capacity(super::segment::SCAN_BATCH_SIZE.min(*work_left));
        while !cursor.finished() && *work_left > 0 {
            let (source, position) = &mut cursor.sources[cursor.source];
            if position.finished() {
                *work_left -= 1;
                cursor.source += 1;
                continue;
            }
            let Some(segment) = source.upgrade() else {
                *work_left -= 1;
                cursor.source += 1;
                continue;
            };
            segment.read().scan_batch(
                position,
                &mut || {
                    if *work_left == 0 {
                        return false;
                    }
                    *work_left -= 1;
                    true
                },
                &mut |id| ids.push(id),
            );
            if position.finished() {
                cursor.source += 1;
            }
            if !ids.is_empty() {
                break;
            }
        }
        ids
    }

    /// Capture segment membership and append boundaries, then hydrate bounded
    /// batches. The consumer runs outside topology and segment locks, so scoring
    /// and RLS may re-enter storage and writers can progress between batches.
    /// Retired sources pin positions only; hydration uses current segments so
    /// mutations after consolidation are visible to the snapshot predicate.
    #[doc(hidden)]
    pub fn scan_batches(
        &self,
        snapshot: Option<&SnapshotContext>,
        before_work: impl FnMut() -> bool,
        consume: impl FnMut(&[UnifiedEntity]) -> bool,
    ) -> bool {
        self.scan_batches_where(
            |entity| Self::scan_entity_visible(snapshot, entity),
            before_work,
            consume,
        )
    }

    /// [`scan_batches`](Self::scan_batches) over every stored version, visible
    /// or not. For state shared between snapshots; the caller must check the
    /// visibility of each entity before it reaches a result.
    #[doc(hidden)]
    pub fn scan_physical_batches(
        &self,
        before_work: impl FnMut() -> bool,
        consume: impl FnMut(&[UnifiedEntity]) -> bool,
    ) -> bool {
        self.scan_batches_where(|_| true, before_work, consume)
    }

    fn scan_batches_where(
        &self,
        keep: impl Fn(&UnifiedEntity) -> bool,
        mut before_work: impl FnMut() -> bool,
        mut consume: impl FnMut(&[UnifiedEntity]) -> bool,
    ) -> bool {
        let segments = {
            let growing = self.growing.read();
            let sealed = self.sealed.read();
            let mut segments = Vec::with_capacity(sealed.len() + usize::from(growing.is_some()));
            for segment in growing.iter().chain(sealed.iter()) {
                if !before_work() {
                    return false;
                }
                let cursor = segment.read().scan_cursor();
                segments.push((Arc::clone(segment), cursor));
            }
            segments
        };
        let mut ids = Vec::new();
        let mut batch = Vec::new();
        for (segment, mut cursor) in segments {
            while !cursor.finished() {
                ids.clear();
                batch.clear();
                let batch_size = cursor.remaining().min(super::segment::SCAN_BATCH_SIZE);
                ids.reserve_exact(batch_size);
                batch.reserve_exact(batch_size);
                {
                    let segment = segment.read();
                    if !segment.scan_batch(&mut cursor, &mut before_work, &mut |id| ids.push(id)) {
                        return false;
                    }
                }
                // Sources can retire between batches. Consult authoritative storage
                // after releasing the source guard, just as the former ID-list scan did.
                if !before_work() {
                    return false;
                }
                self.for_each_id(&ids, |_, entity| {
                    if keep(entity) {
                        batch.push(entity.clone());
                    }
                });
                if !before_work() {
                    return false;
                }
                if !consume(&batch) {
                    return false;
                }
            }
        }
        true
    }

    /// Fold entities visible under an explicit MVCC snapshot in parallel.
    pub fn scan_fold_parallel<T, FInit, FFold, FReduce>(
        &self,
        snapshot: Option<&SnapshotContext>,
        init: FInit,
        fold: FFold,
        reduce: FReduce,
    ) -> T
    where
        T: Send,
        FInit: Fn() -> T + Send + Sync,
        FFold: Fn(T, &UnifiedEntity) -> T + Send + Sync,
        FReduce: Fn(T, T) -> T + Send + Sync,
    {
        self.fold_entities_parallel(
            init,
            |acc, entity| {
                if Self::scan_entity_visible(snapshot, entity) {
                    fold(acc, entity)
                } else {
                    acc
                }
            },
            reduce,
        )
    }

    pub fn scan_fold_parallel_mut<T, FInit, FFold, FReduce>(
        &self,
        snapshot: Option<&SnapshotContext>,
        init: FInit,
        fold: FFold,
        reduce: FReduce,
    ) -> T
    where
        T: Send,
        FInit: Fn() -> T + Send + Sync,
        FFold: Fn(&mut T, &UnifiedEntity) + Send + Sync,
        FReduce: Fn(T, T) -> T + Send + Sync,
    {
        self.fold_entities_parallel_mut(
            init,
            |acc, entity| {
                if Self::scan_entity_visible(snapshot, entity) {
                    fold(acc, entity);
                }
            },
            reduce,
        )
    }

    /// Visit zone-map candidates visible under an explicit MVCC snapshot.
    pub fn scan_for_each_zoned_with_stats<F>(
        &self,
        snapshot: Option<&SnapshotContext>,
        zone_preds: &[(&str, ZoneColPred<'_>)],
        mut callback: F,
    ) -> SegmentScanStats
    where
        F: FnMut(&UnifiedEntity) -> bool,
    {
        self.for_each_entity_zoned_with_stats(zone_preds, |entity| {
            !Self::scan_entity_visible(snapshot, entity) || callback(entity)
        })
    }

    /// Collect zone-map candidates visible under an explicit MVCC snapshot.
    pub fn scan_zoned_with_stats<F>(
        &self,
        snapshot: Option<&SnapshotContext>,
        zone_preds: &[(&str, ZoneColPred<'_>)],
        filter: F,
    ) -> (Vec<UnifiedEntity>, SegmentScanStats)
    where
        F: Fn(&UnifiedEntity) -> bool + Sync,
    {
        self.query_all_zoned_with_stats(zone_preds, |entity| {
            Self::scan_entity_visible(snapshot, entity) && filter(entity)
        })
    }

    /// Project visible zone-map candidates while borrowing each source entity.
    /// Only the owned projection leaves the segment read guard. The callback
    /// must not mutate or re-enter the source collection.
    pub fn scan_project_zoned_with_stats<T, F>(
        &self,
        snapshot: Option<&SnapshotContext>,
        zone_preds: &[(&str, ZoneColPred<'_>)],
        project: F,
    ) -> (Vec<T>, SegmentScanStats)
    where
        T: Send,
        F: Fn(&UnifiedEntity) -> Option<T> + Sync,
    {
        self.project_all_zoned_with_stats(zone_preds, |entity| {
            if Self::scan_entity_visible(snapshot, entity) {
                project(entity)
            } else {
                None
            }
        })
    }

    /// Query across all segments. Uses parallel scanning for sealed segments
    /// when more than one sealed segment exists.
    pub fn query_all<F>(&self, filter: F) -> Vec<UnifiedEntity>
    where
        F: Fn(&UnifiedEntity) -> bool + Sync,
    {
        let mut entities = self.query_all_in_segments(|_| true, filter);
        self.restore_owned_row_schemas(entities.iter_mut());
        entities
    }

    fn query_all_in_segments<F>(
        &self,
        segment_filter: impl Fn(&GrowingSegment) -> bool + Sync,
        filter: F,
    ) -> Vec<UnifiedEntity>
    where
        F: Fn(&UnifiedEntity) -> bool + Sync,
    {
        let mut results = Vec::new();

        // Query growing segment — try non-blocking read first (avoids stalling
        // behind an in-progress insert; falls back to blocking if writer is active).
        let (growing, sealed) = self.segments_at_once();
        if let Some(growing_arc) = growing {
            let growing = if let Some(g) = growing_arc.try_read() {
                g
            } else {
                growing_arc.read()
            };
            if segment_filter(&growing) {
                results.extend(growing.iter().filter(|e| filter(e)).cloned());
            }
        }

        // Query sealed segments — parallel when multiple exist AND multi-core
        let use_parallel = sealed.len() > 1 && crate::execution::should_parallelize();
        if use_parallel {
            let filter_ref = &filter;
            let segment_filter_ref = &segment_filter;
            let segment_results: Vec<Vec<UnifiedEntity>> = std::thread::scope(|s| {
                sealed
                    .iter()
                    .map(|segment| {
                        s.spawn(move || {
                            let segment = segment.read();
                            if segment_filter_ref(&segment) {
                                segment
                                    .iter()
                                    .filter(|e| filter_ref(e))
                                    .cloned()
                                    .collect::<Vec<_>>()
                            } else {
                                Vec::new()
                            }
                        })
                    })
                    .collect::<Vec<_>>()
                    .into_iter()
                    .map(|handle| handle.join().unwrap_or_default())
                    .collect()
            });
            for batch in segment_results {
                results.extend(batch);
            }
        } else {
            for segment in sealed.iter() {
                let seg = segment.read();
                if segment_filter(&seg) {
                    results.extend(seg.iter().filter(|e| filter(e)).cloned());
                }
            }
        }

        results
    }

    /// Probe exact segment membership for a key without materializing matching entities.
    ///
    /// Returns `false` only when every consulted segment proves absence.
    /// Missing segment state is conservative and returns `true`.
    pub fn bloom_may_contain_key(&self, key: &[u8]) -> bool {
        if let Some(growing_arc) = self.growing.read().as_ref() {
            let growing = growing_arc.read();
            if growing.may_contain_exact_key(key) {
                return true;
            }
        } else {
            return true;
        }

        let sealed = self.sealed.read();
        for segment_arc in sealed.iter() {
            let segment = segment_arc.read();
            if segment.may_contain_exact_key(key) {
                return true;
            }
        }

        false
    }

    /// Filter by metadata across all segments
    pub fn filter_metadata(&self, filters: &[(String, MetadataFilter)]) -> Vec<EntityId> {
        let mut results = Vec::new();

        // Growing segment
        let (growing, sealed) = self.segments_at_once();
        if let Some(growing_arc) = growing {
            let growing = growing_arc.read();
            results.extend(growing.filter_metadata(filters));
        }

        // Sealed segments
        for segment in sealed.iter() {
            results.extend(segment.filter_metadata(filters));
        }

        results
    }

    /// Get entities by kind
    pub fn get_by_kind(&self, kind: &str) -> Vec<UnifiedEntity> {
        let mut results = Vec::new();

        // Growing segment
        let (growing, sealed) = self.segments_at_once();
        if let Some(growing_arc) = growing {
            let growing = growing_arc.read();
            for entity in growing.iter_kind(kind) {
                results.push(entity.clone());
            }
        }

        // Sealed segments. Iterate through the read guard, not the
        // `Arc<RwLock<GrowingSegment>>` impl of `iter_kind` — that one cannot
        // hand out references across the lock, so it returns an empty iterator
        // and every sealed entity was silently missing from the result.
        for segment_arc in sealed.iter() {
            let segment = segment_arc.read();
            for entity in segment.iter_kind(kind) {
                results.push(entity.clone());
            }
        }

        results
    }

    /// Physically compact tombstoned slots and shrink container excess
    /// capacities across all resident segments (invoked by `VACUUM FULL`).
    /// Returns how many segments keep deleted rows because a query reads them.
    pub fn compact_resident_tombstones(&self, clear_checkpoint_mutations: bool) -> usize {
        self.compact_resident_tombstones_within(SCAN_END_WAIT, clear_checkpoint_mutations)
    }

    fn compact_resident_tombstones_within(
        &self,
        wait: std::time::Duration,
        clear_checkpoint_mutations: bool,
    ) -> usize {
        let compact = |segment: &mut GrowingSegment, may_move_rows| {
            if may_move_rows || !segment.has_deleted_rows() {
                segment.compact_dead_tombstones(clear_checkpoint_mutations);
            } else if clear_checkpoint_mutations {
                segment.forget_checkpoint_mutations();
            }
            false
        };
        self.for_each_segment_to_compact(wait, compact, || {})
    }

    /// Give back the memory of deleted rows, one segment after the other, and
    /// leave segments without any alone. Segments with other rows are left too
    /// if `only_empty`: their rows would have to move. `freed` runs after each
    /// segment without a lock, so that the next one can use its memory. A
    /// segment that a query reads keeps its rows; the caller doesn't wait.
    pub fn free_deleted_rows(&self, only_empty: bool, freed: impl Fn()) {
        let free = |segment: &mut GrowingSegment, may_move_rows| {
            let frees = may_move_rows
                && segment.has_deleted_rows()
                && (!only_empty || segment.live_entity_count() == 0);
            if frees {
                segment.compact_dead_tombstones(false);
            }
            frees
        };
        self.for_each_segment_to_compact(std::time::Duration::ZERO, free, freed);
    }

    /// Whether a segment still holds rows that are deleted.
    pub fn has_deleted_rows(&self) -> bool {
        let (growing, sealed) = self.segments_at_once();
        let mut segments = growing.iter().chain(sealed.iter());
        segments.any(|segment| segment.read().has_deleted_rows())
    }

    /// Visit each segment. The removal of deleted rows moves the others, and a
    /// query that reads in batches holds its segments and continues at a
    /// position. Wait up to `wait` in total for the end of such queries, without
    /// a lock; then the segment is visited with `false` and must keep its rows
    /// in place until the next VACUUM. Returns how many still have deleted rows.
    /// After a visit that returns `true`, `freed` runs without a lock.
    fn for_each_segment_to_compact(
        &self,
        wait: std::time::Duration,
        mut visit: impl FnMut(&mut GrowingSegment, bool) -> bool,
        freed: impl Fn(),
    ) -> usize {
        let give_up = std::time::Instant::now() + wait;
        let segments: Vec<Weak<ShardedRwLock<GrowingSegment>>> = {
            let growing = self.growing.read();
            let sealed = self.sealed.read();
            let segments = growing.iter().chain(sealed.iter());
            segments.map(Arc::downgrade).collect()
        };
        let mut left = 0;
        for wanted in segments {
            loop {
                // Nobody can start to use a segment while the lists are locked.
                let growing = self.growing.write();
                let sealed = self.sealed.write();
                let mut listed = growing.iter().chain(sealed.iter());
                let Some(segment) = listed.find(|segment| Arc::as_ptr(segment) == wanted.as_ptr())
                else {
                    break;
                };
                let unused = Arc::strong_count(segment) == 1;
                let held = Arc::clone(segment);
                if unused {
                    let mut segment = held.write();
                    drop((growing, sealed));
                    let frees = visit(&mut segment, true);
                    drop(segment);
                    if frees {
                        freed();
                    }
                    break;
                }
                drop((growing, sealed));
                if !held.read().has_deleted_rows() || std::time::Instant::now() >= give_up {
                    let mut segment = held.write();
                    visit(&mut segment, false);
                    left += usize::from(segment.has_deleted_rows());
                    break;
                }
                drop(held);
                std::thread::sleep(SCAN_END_POLL);
            }
        }
        left
    }

    /// Count entities
    pub fn count(&self) -> usize {
        self.total_entities_atomic.load(Ordering::Relaxed) as usize
    }

    /// Returns `true` when this manager has at most one non-empty resident
    /// segment across `growing` and `sealed`.
    ///
    /// Lock ordering matches `seal_current_if`: `growing`, then `sealed`.
    #[inline]
    pub fn has_at_most_one_resident_segment(&self) -> bool {
        let growing = self.growing.read();
        let sealed = self.sealed.read();
        let mut non_empty = usize::from(growing.as_ref().is_some_and(|seg| seg.entity_count() > 0));
        for seg in sealed.iter() {
            if seg.entity_count() > 0 {
                non_empty += 1;
                if non_empty > 1 {
                    return false;
                }
            }
        }
        true
    }

    /// Get all segment IDs
    pub fn segment_ids(&self) -> Vec<SegmentId> {
        let mut ids = Vec::new();

        if let Some(growing_arc) = self.growing.read().as_ref() {
            ids.push(growing_arc.read().id());
        }

        let sealed = self.sealed.read();
        for segment in sealed.iter() {
            ids.push(segment.id());
        }

        ids.extend(self.archived.read().iter().copied());

        ids
    }

    /// Emit a lifecycle event.
    ///
    /// Perf: this used to push onto a `RwLock<Vec<LifecycleEvent>>`
    /// on every insert / delete / seal. Nobody consumes that vec
    /// today (no subscription API, `drain_events` has no callers),
    /// so the write lock + push was pure tax — and the vec grew
    /// unbounded in long-running processes.
    ///
    /// Current behaviour: no-op. If we ever want the hooks back,
    /// replace this with a bounded channel or an actual subscriber
    /// registry; the callers (`insert`, `delete`, `maybe_seal_growing`)
    /// already pass well-typed events.
    #[inline]
    #[allow(clippy::unused_self)]
    fn emit(&self, _event: LifecycleEvent) {}

    /// Drain events. Kept for API compatibility; always returns
    /// empty because `emit` no longer buffers.
    pub fn drain_events(&self) -> Vec<LifecycleEvent> {
        std::mem::take(&mut *self.events.write())
    }

    /// Run maintenance (would be called periodically in production)
    pub fn run_maintenance(&self) -> Result<(), SegmentError> {
        // Auto-seal idle segments
        self.maybe_seal_growing()?;

        if self.config.enable_consolidation {
            self.consolidation_tick();
        }

        Ok(())
    }

    // ========================================================================
    // Consolidation — ADR 0073 §5
    // ========================================================================

    /// One paced step of sealed-segment consolidation.
    ///
    /// Starts a run when a threshold has been crossed, copies at most
    /// `consolidation_entities_per_tick` live entities into the merged segment,
    /// and swaps once every source has been drained. Returns without finishing
    /// otherwise — the half-built merged segment waits for the next tick.
    fn consolidation_tick(&self) {
        // Drop the read guard before `start_consolidation` takes the write
        // guard: `parking_lot` locks are not reentrant.
        let running = self.consolidation.read().is_some();
        if !running && !self.start_consolidation() {
            return;
        }

        // Keep the accounting guard through publication: the merged allocation
        // must never disappear between the in-flight and active inventories.
        let mut guard = self.consolidation.write();
        let Some(run) = guard.as_mut() else {
            return;
        };
        self.copy_bounded(run);
        if run.cursor >= run.sources.len() {
            if let Some(run) = guard.take() {
                self.finish_consolidation(run);
            }
        }
    }

    /// Evaluate the trigger and, when it fires, open a consolidation run.
    ///
    /// Returns `true` when a run was started.
    fn start_consolidation(&self) -> bool {
        let sources = self.select_candidates();
        self.start_consolidation_from_sources(sources)
    }

    fn start_consolidation_from_sources(&self, sources: Vec<SegmentId>) -> bool {
        if sources.len() < 2 && !self.candidates_carry_tombstones(&sources) {
            return false;
        }

        let merged_id = self.next_segment_id.fetch_add(1, Ordering::SeqCst);
        let mut merged = GrowingSegment::new(merged_id, &self.collection);
        merged.set_change_watches(Arc::clone(&self.change_watches));
        if !self.config.track_checkpoint_mutations {
            merged.set_track_checkpoint_mutations(false);
        }

        *self.consolidation.write() = Some(Consolidation {
            sources: sources
                .into_iter()
                .map(|id| SourceProgress {
                    id,
                    copied: Vec::new(),
                    revision_at_open: None,
                })
                .collect(),
            merged_id,
            merged,
            cursor: 0,
            pending_ids: Vec::new(),
            pending_cursor: 0,
            entities_copied: 0,
        });

        self.stats.write().consolidation.runs_started += 1;
        true
    }

    /// Run one paced consolidation tick because admission pressure needs
    /// reclaimable bytes, even if the background thresholds have not fired.
    ///
    /// Returns true when the call started or advanced a consolidation run.
    pub fn pressure_consolidation_tick(&self) -> bool {
        if !self.config.enable_consolidation {
            return false;
        }

        let running = self.consolidation.read().is_some();
        if !running {
            // Foreground churn can exhaust the budget before a growing segment
            // reaches its ordinary size threshold. Publish only a dirty source;
            // the existing paced consolidation then reclaims its dead slots.
            if self
                .seal_current_if(|segment| segment.reclaimable_bytes() > 0)
                .is_err()
            {
                return false;
            }
            let sources = self.dirty_sealed_segments();
            if !self.start_consolidation_from_sources(sources) {
                return false;
            }
        }

        self.consolidation_tick();
        true
    }

    /// Which sealed segments this collection should merge, if any.
    ///
    /// Three thresholds, any of which arms consolidation:
    ///
    /// * **sealed-segment count** above `max_sealed_segments` — every sealed
    ///   segment merges, which is what that knob always claimed to do.
    /// * **tombstone ratio** — dead entities over total entities across the
    ///   sealed set, past [`CONSOLIDATION_TOMBSTONE_RATIO`].
    /// * **fragmentation** — reclaimable bytes over held bytes, past
    ///   [`CONSOLIDATION_FRAGMENTATION_RATIO`].
    ///
    /// The count trigger takes every sealed segment; the two budget triggers
    /// take only the segments that actually carry tombstones, so a clean
    /// segment is never rewritten for nothing.
    fn select_candidates(&self) -> Vec<SegmentId> {
        let sealed = self.sealed.read();
        if sealed.is_empty() {
            return Vec::new();
        }

        if sealed.len() > self.config.max_sealed_segments {
            return sealed.iter().map(|segment| segment.read().id()).collect();
        }

        let mut live = 0usize;
        let mut tombstones = 0usize;
        let mut held = 0u64;
        let mut reclaimable = 0u64;
        let mut dirty = Vec::new();

        for segment_arc in sealed.iter() {
            let segment = segment_arc.read();
            live += segment.live_entity_count();
            tombstones += segment.tombstone_count();
            held += segment.resident_bytes();
            reclaimable += segment.reclaimable_bytes();
            if segment.tombstone_count() > 0 {
                dirty.push(segment.id());
            }
        }

        let total = live + tombstones;
        let tombstone_ratio = if total == 0 {
            0.0
        } else {
            tombstones as f64 / total as f64
        };
        let fragmentation = if held == 0 {
            0.0
        } else {
            reclaimable as f64 / held as f64
        };

        if tombstone_ratio >= CONSOLIDATION_TOMBSTONE_RATIO
            || fragmentation >= CONSOLIDATION_FRAGMENTATION_RATIO
        {
            return dirty;
        }

        Vec::new()
    }

    fn dirty_sealed_segments(&self) -> Vec<SegmentId> {
        self.sealed
            .read()
            .iter()
            .filter_map(|segment_arc| {
                let segment = segment_arc.read();
                (segment.reclaimable_bytes() > 0).then(|| segment.id())
            })
            .collect()
    }

    /// A single candidate is still worth merging when it carries tombstones —
    /// the merge drops them. A single clean candidate is not.
    fn candidates_carry_tombstones(&self, sources: &[SegmentId]) -> bool {
        if sources.is_empty() {
            return false;
        }
        let sealed = self.sealed.read();
        sealed.iter().any(|segment_arc| {
            let segment = segment_arc.read();
            sources.contains(&segment.id()) && segment.tombstone_count() > 0
        })
    }

    fn sealed_segment(&self, id: SegmentId) -> Option<Arc<ShardedRwLock<GrowingSegment>>> {
        let sealed = self.sealed.read();
        sealed
            .iter()
            .find(|segment| segment.read().id() == id)
            .map(Arc::clone)
    }

    /// Copy at most one tick's worth of live entities into the merged segment.
    ///
    /// The per-tick bound is the pacing contract: a tick's cost is O(bound),
    /// independent of how many entities the run still has to move.
    fn copy_bounded(&self, run: &mut Consolidation) {
        let mut budget = self.config.consolidation_entities_per_tick;

        while budget > 0 && run.cursor < run.sources.len() {
            let source_id = run.sources[run.cursor].id;
            let Some(source_arc) = self.sealed_segment(source_id) else {
                // The source vanished. Only consolidation removes sealed
                // segments and it is single-threaded per collection, so this
                // cannot happen today — skip it rather than resurrect its rows.
                run.cursor += 1;
                run.pending_ids.clear();
                run.pending_cursor = 0;
                continue;
            };

            if run.sources[run.cursor].revision_at_open.is_none() {
                let source = source_arc.read();
                run.pending_ids = source.live_entity_ids();
                run.pending_cursor = 0;
                run.sources[run.cursor].revision_at_open = Some(source.checkpoint_revision());
            }

            {
                let source = source_arc.read();
                while budget > 0 && run.pending_cursor < run.pending_ids.len() {
                    let id = run.pending_ids[run.pending_cursor];
                    run.pending_cursor += 1;
                    budget -= 1;

                    // Tombstoned between the snapshot and now — it must not be
                    // resurrected into the merged segment.
                    let Some(entity) = source.get(id) else {
                        continue;
                    };
                    let metadata = source.get_metadata(id);
                    run.merged.adopt_entity(entity.clone(), metadata);
                    run.sources[run.cursor].copied.push(id);
                    run.entities_copied += 1;
                }
            }

            if run.pending_cursor >= run.pending_ids.len() {
                run.cursor += 1;
                run.pending_ids.clear();
                run.pending_cursor = 0;
            }
        }
    }

    /// Atomically replace the source segments with the merged one.
    ///
    /// The `sealed` write lock is the boundary: a reader takes the whole list
    /// under the read lock, so it observes either the old set or the new set,
    /// never a gap and never both copies of a row. A change of a sealed row
    /// holds the read lock too, so none is lost in a source that is replaced.
    fn finish_consolidation(&self, mut run: Consolidation) {
        let mut sealed = self.sealed.write();

        let mut positions = Vec::with_capacity(run.sources.len());
        for source in &run.sources {
            if let Some(index) = sealed
                .iter()
                .position(|segment| segment.read().id() == source.id)
            {
                positions.push(index);
            }
        }
        if positions.is_empty() {
            return;
        }
        positions.sort_unstable();

        // Rows deleted from a source after we copied them must not come back,
        // and changed ones not in their old form.
        for source in &run.sources {
            let Some(source_arc) = sealed
                .iter()
                .find(|segment| segment.read().id() == source.id)
            else {
                continue;
            };
            let segment = source_arc.read();
            let Some(opened) = source.revision_at_open else {
                continue;
            };
            let changed = segment.checkpoint_mutations_since(opened);
            for &id in changed.as_ref().unwrap_or(&source.copied) {
                let Some(row) = segment.get(id) else {
                    run.merged.evict_entity(id);
                    continue;
                };
                if run.merged.get(id) != Some(row)
                    || run.merged.metadata_fields(id) != segment.metadata_fields(id)
                {
                    run.merged
                        .force_update_with_metadata(row, &[], segment.get_metadata(id).as_ref())
                        .expect("invariant: a sealed segment gets no new rows");
                }
            }
        }

        let reclaimed_bytes: u64 = positions
            .iter()
            .map(|&index| sealed[index].read().resident_bytes())
            .sum();
        let reclaimed_tombstones: u64 = positions
            .iter()
            .map(|&index| sealed[index].read().tombstone_count() as u64)
            .sum();

        if run.merged.seal().is_err() {
            return;
        }
        let merged_bytes = run.merged.resident_bytes();
        run.merged.attach_count(&self.sealed_row_count);
        let merged_arc = Arc::new(ShardedRwLock::new(run.merged));

        {
            let mut retired = self.retired.write();
            retired.retain(|source| source.strong_count() > 0);
            for &index in positions.iter().rev() {
                let source = sealed.remove(index);
                source.write().detach_count();
                if Arc::strong_count(&source) > 1 {
                    retired.push(Arc::downgrade(&source));
                }
            }
        }
        let insert_at = positions[0].min(sealed.len());
        sealed.insert(insert_at, Arc::clone(&merged_arc));
        drop(sealed);

        // Remap the entity→segment hints that pointed at the retired sources.
        let source_ids: Vec<SegmentId> = run.sources.iter().map(|source| source.id).collect();
        {
            let mut entity_segment = self.entity_segment.write();
            for segment_id in entity_segment.values_mut() {
                if source_ids.contains(segment_id) {
                    *segment_id = run.merged_id;
                }
            }
        }

        {
            let mut stats = self.stats.write();
            stats.sealed_count = stats
                .sealed_count
                .saturating_sub(positions.len())
                .saturating_add(1);
            let consolidation = &mut stats.consolidation;
            consolidation.runs_completed += 1;
            consolidation.segments_merged += positions.len() as u64;
            consolidation.tombstones_reclaimed += reclaimed_tombstones;
            consolidation.bytes_reclaimed += reclaimed_bytes.saturating_sub(merged_bytes);
        }

        self.emit(LifecycleEvent::SegmentConsolidated {
            source: source_ids,
            target: run.merged_id,
        });
    }

    /// Entities copied by the consolidation currently in flight, or `None` when
    /// none is running. Exposed for the pacing tests.
    #[cfg(test)]
    fn consolidation_progress(&self) -> Option<u64> {
        self.consolidation
            .read()
            .as_ref()
            .map(|run| run.entities_copied)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use super::*;
    use crate::storage::entity::{EntityData, EntityKind, RowData};
    use crate::transaction::snapshot::{Snapshot, SnapshotManager};
    use reddb_types::Value;

    #[test]
    fn legacy_physical_root_cache_checks_seed_and_row_revision() {
        let manager = SegmentManager::new("events");
        assert_eq!(manager.cached_physical_root(1, || 10), 10);
        assert_eq!(manager.cached_physical_root(1, || 11), 10);
        assert_eq!(manager.cached_physical_root(2, || 20), 20);
        manager
            .insert(UnifiedEntity::table_row(
                EntityId::new(1),
                "events",
                1,
                vec![],
            ))
            .unwrap();
        assert_eq!(manager.cached_physical_root(2, || 30), 30);
    }

    #[test]
    fn a_summary_shows_what_a_walk_shows() {
        use crate::storage::entity::{CrossRef, EntityKinds, RefType};
        let manager = SegmentManager::new("events");
        let row = |id| UnifiedEntity::table_row(EntityId::new(id), "events", id, vec![]);
        let vector = |id| {
            let mut entity = row(id);
            entity.kind = EntityKind::Vector {
                collection: "events".into(),
            };
            entity
        };
        let linked = |id, links: u64| {
            let mut entity = row(id);
            for target in 0..links {
                entity.add_cross_ref(CrossRef::new(
                    EntityId::new(id),
                    EntityId::new(target + 1),
                    "events",
                    RefType::RelatedTo,
                ));
            }
            entity
        };
        let check = |step: &str, visits: bool| {
            let (mut kinds, mut cross_refs) = (EntityKinds::default(), 0);
            manager.for_each_entity(|entity| {
                kinds.insert(EntityKinds::of(&entity.kind));
                cross_refs += entity.cross_refs().len();
                true
            });
            let summary = manager.resident_summary();
            assert_eq!(summary.kinds, kinds, "{step}");
            assert_eq!(summary.cross_refs, cross_refs, "{step}");
            assert_eq!(summary.visited != 0, visits, "{step}");
            cross_refs
        };

        check("nothing", false);
        manager.insert(row(1)).unwrap();
        manager.bulk_insert((2..=9).map(row).collect()).unwrap();
        check("rows", false);
        manager.delete(EntityId::new(3)).unwrap();
        manager.update(row(4)).unwrap();
        check("a deletion and an update", false);
        manager.seal_current().unwrap();
        manager.insert(row(20)).unwrap();
        check("a sealed segment", false);

        manager.update(linked(20, 2)).unwrap();
        assert_eq!(check("an update adds links", true), 2);
        manager.update(linked(20, 1)).unwrap();
        assert_eq!(check("an update removes a link", true), 1);
        manager
            .bulk_insert(vec![linked(21, 3), row(22), linked(23, 1)])
            .unwrap();
        assert_eq!(check("links in a batch", true), 5);
        manager.delete(EntityId::new(21)).unwrap();
        assert_eq!(check("a deletion removes links", true), 2);

        manager.seal_current().unwrap();
        manager.insert(vector(30)).unwrap();
        check("a vector", true);
        manager.insert(row(31)).unwrap();
        check("a vector and a row", true);
        manager.delete(EntityId::new(30)).unwrap();
        check("the vector is gone", true);
    }

    #[test]
    fn full_row_hints_drop_the_oldest_ones_only() {
        let id = EntityId::new;
        let mut hints = LiveRowVersionHints::default();
        for row in 1..=25 {
            hints.remember(id(row), id(row + 100), 10);
            // The rows written last are always known, also right after a half
            // was dropped.
            for recent in row.saturating_sub(4).max(1)..=row {
                assert_eq!(
                    hints.get(id(recent)),
                    Some(id(recent + 100)),
                    "row {recent}"
                );
            }
            assert!(hints.newer.len() + hints.older.len() <= 10);
        }
        assert_eq!(hints.get(id(1)), None);

        // A newer version wins, also over one in the older half.
        hints.remember(id(20), id(500), 10);
        assert_eq!(hints.get(id(20)), Some(id(500)));

        // A walk neither replaces a hint nor drops one.
        let mut hints = LiveRowVersionHints::default();
        for row in 1..=3 {
            hints.remember(id(row), id(row + 100), 10);
        }
        assert!(hints.remember_walked(id(2), id(9), 10));
        for row in 11..=15 {
            assert!(hints.remember_walked(id(row), id(row + 100), 10));
        }
        assert!(!hints.remember_walked(id(16), id(116), 10));
        assert_eq!(hints.get(id(2)), Some(id(102)));
        assert_eq!(hints.get(id(15)), Some(id(115)));
        assert_eq!(hints.get(id(16)), None);
    }

    #[test]
    fn resident_count_visits_only_the_segment_with_an_aborted_writer() {
        let manager = SegmentManager::new("events");
        let txns = Arc::new(SnapshotManager::new());
        let insert = |id, xid| {
            let mut row = UnifiedEntity::table_row(EntityId::new(id), "events", id, vec![]);
            row.set_xmin(xid);
            manager.insert(row).unwrap();
        };
        let committed = txns.allocate_committed_xid();
        for id in 1..=4 {
            insert(id, committed);
        }
        manager.seal_current().unwrap();
        let aborted = txns.begin();
        insert(5, aborted);
        txns.rollback(aborted);
        for seal in [false, true] {
            if seal {
                manager.seal_current().unwrap();
                insert(6, txns.allocate_committed_xid());
            }
            let ctx = SnapshotContext {
                snapshot: txns.fresh_read_snapshot(),
                manager: txns.clone(),
                branch: None,
                own_xids: Default::default(),
                requires_index_fallback: false,
                hidden_writers_only: false,
                serializable_reader: None,
            };
            let scan = manager.resident_row_count(Some(&ctx)).unwrap();
            assert_eq!(scan.matched, if seal { 5 } else { 4 });
            assert_eq!(scan.resident, 1);
            assert_eq!(
                scan.matched,
                manager.scan(Some(&ctx), |_| true).len() as u64
            );
        }
    }

    #[test]
    fn resident_count_tracks_replacements_deletes_and_consolidation() {
        let manager = growing_tombstones_fixture();
        let expected = || manager.scan(None, |_| true).len() as u64;
        assert_eq!(
            manager.resident_row_count(None).map(|c| c.matched),
            Some(expected())
        );
        manager.force_seal().unwrap();
        for _ in 0..8 {
            manager.run_maintenance().unwrap();
            assert_eq!(
                manager.resident_row_count(None).map(|c| c.matched),
                Some(expected())
            );
        }
        let mut row = manager.scan(None, |_| true).pop().unwrap();
        row.set_xmax(12);
        manager.update(row.clone()).unwrap();
        assert_eq!(
            manager.resident_row_count(None).map(|c| c.matched),
            Some(expected())
        );
        row.set_xmax(0);
        manager.update(row).unwrap();
        assert_eq!(
            manager.resident_row_count(None).map(|c| c.matched),
            Some(expected())
        );
    }

    #[test]
    fn private_restore_accepts_unordered_ids_and_rejects_duplicates_after_sealing() {
        let manager = SegmentManager::new("events");
        let row = |id| UnifiedEntity::table_row(EntityId::new(id), "events", 1, vec![]);
        for id in [9, 3, u64::MAX] {
            manager.restore_private_snapshot_entity(row(id)).unwrap();
        }
        manager.seal_current().unwrap();
        manager.restore_private_snapshot_entity(row(7)).unwrap();
        for id in [9, 3, 7, u64::MAX] {
            assert!(matches!(manager.restore_private_snapshot_entity(row(id)),
                Err(SegmentError::AlreadyExists(duplicate)) if duplicate.raw() == id));
        }
        assert_eq!(manager.count(), 4);
    }

    #[test]
    fn a_host_frees_the_rows_a_base_replaced_when_it_wants_to() {
        use crate::storage::collection_read::{CollectionCursor, CollectionRead, EncodedRecord};
        use crate::storage::error::StoreError;

        struct Empty;
        impl CollectionRead for Empty {
            fn get_record(
                &self,
                _: EntityId,
                _: usize,
            ) -> Result<Option<EncodedRecord>, StoreError> {
                Ok(None)
            }
            fn cursor(&self) -> Result<Box<dyn CollectionCursor + '_>, StoreError> {
                Err(std::io::Error::other("not read").into())
            }
            fn owned_cursor(&self) -> Result<Box<dyn CollectionCursor>, StoreError> {
                Err(std::io::Error::other("not read").into())
            }
        }
        let row = |id| UnifiedEntity::table_row(EntityId::new(id), "rows", 1, vec![]);
        let manager = SegmentManager::new("rows");
        for (late, first) in [(true, 1_u64), (false, 11), (true, 21)] {
            // One sealed segment and one that grows.
            manager
                .restore_private_snapshot_entity(row(first))
                .expect("row");
            manager.seal_current().expect("seal");
            manager
                .restore_private_snapshot_entity(row(first + 1))
                .expect("row");
            let old: Vec<_> = manager
                .growing
                .read()
                .iter()
                .chain(manager.sealed.read().iter())
                .map(Arc::downgrade)
                .collect();
            assert_eq!(old.len(), 2);
            if late {
                manager.keep_replaced_rows();
            }
            manager.install_backing(Arc::new(Empty), 7, 1, 128 * 1024, 2);
            assert_eq!(manager.count(), 2);
            assert!(manager.growing.read().is_none() && manager.sealed.read().is_empty());
            let kept = old.iter().filter(|old| old.strong_count() > 0).count();
            assert_eq!(kept, if late { 2 } else { 0 });
            assert_eq!(manager.free_replaced_rows(), kept);
            assert!(old.iter().all(|old| old.strong_count() == 0));
            assert_eq!(manager.free_replaced_rows(), 0);
        }
    }

    #[test]
    fn a_removal_confirmed_while_a_reader_holds_the_backing_stays_confirmed() {
        use crate::storage::collection_read::{CollectionCursor, CollectionRead, EncodedRecord};

        struct Empty;
        impl CollectionRead for Empty {
            fn get_record(
                &self,
                _: EntityId,
                _: usize,
            ) -> Result<Option<EncodedRecord>, crate::storage::error::StoreError> {
                Ok(None)
            }
            fn cursor(
                &self,
            ) -> Result<Box<dyn CollectionCursor + '_>, crate::storage::error::StoreError>
            {
                Err(std::io::Error::other("not read").into())
            }
            fn owned_cursor(
                &self,
            ) -> Result<Box<dyn CollectionCursor>, crate::storage::error::StoreError> {
                Err(std::io::Error::other("not read").into())
            }
        }
        let manager = SegmentManager::new("rows");
        manager.install_backing(Arc::new(Empty), 7, 1, 128 * 1024, 3);
        let logged = EntityId::new(2);
        manager.remember_backing_delete(logged);
        {
            // A base reader in the middle of a page read.
            let _reader = manager.backing.read();
            manager.confirm_logged_removals(&[logged]);
        }
        let seen = manager
            .try_with_unshared_backing_delta(7, 8, |removed| (removed.contains(&logged), None));
        assert_eq!(
            seen,
            Some(true),
            "the confirmation was lost: {}",
            manager.backing_delta_refusal(7, 8).reason()
        );

        // A removal nobody confirmed still needs the collection published again.
        manager.remember_backing_delete(EntityId::new(3));
        assert!(manager
            .try_with_unshared_backing_delta(7, 8, |_| ((), None))
            .is_none());
        assert_eq!(
            manager.backing_delta_refusal(7, 8).reason(),
            "rows were removed without a WAL record"
        );
    }

    #[test]
    fn a_delta_outwaits_a_scan_of_a_large_base_but_not_of_a_small_one() {
        use crate::storage::collection_read::{CollectionCursor, CollectionRead, EncodedRecord};

        struct Empty;
        impl CollectionRead for Empty {
            fn get_record(
                &self,
                _: EntityId,
                _: usize,
            ) -> Result<Option<EncodedRecord>, crate::storage::error::StoreError> {
                Ok(None)
            }
            fn cursor(
                &self,
            ) -> Result<Box<dyn CollectionCursor + '_>, crate::storage::error::StoreError>
            {
                Err(std::io::Error::other("not read").into())
            }
            fn owned_cursor(
                &self,
            ) -> Result<Box<dyn CollectionCursor>, crate::storage::error::StoreError> {
                Err(std::io::Error::other("not read").into())
            }
        }
        use std::time::Duration;
        let scan = Duration::from_millis(250);
        let timed = std::env::var_os("REDDB_TEST_WALL_BUDGETS").is_some();
        for (rows, wait_ms, outwaits) in [(40_000u64, 1_000, true), (3, 50, false)] {
            let manager = Arc::new(SegmentManager::new("rows"));
            manager.install_backing(Arc::new(Empty), 7, 1, 128 * 1024, rows);
            assert_eq!(manager.count() as u64, rows);
            let wait = manager.backing_delta_wait(Duration::MAX);
            assert_eq!(wait, Duration::from_millis(wait_ms));
            assert_eq!(wait > scan, outwaits);
            assert_eq!(manager.backing_delta_wait(scan), wait.min(scan));

            // Under load the caller may not run until after a timed reader
            // has already left. Hold the base through the actual refusal,
            // then require the same delta to succeed once the reader leaves.
            if !timed {
                let base = manager.backing.read();
                let writer = Arc::clone(&manager);
                let blocked = std::thread::spawn(move || {
                    writer.try_with_unshared_backing_delta(7, 8, |_| ((), None))
                });
                assert!(blocked.join().expect("writer").is_none());
                drop(base);
                assert!(manager
                    .try_with_unshared_backing_delta(7, 8, |_| ((), None))
                    .is_some());
                continue;
            }

            let (reading, started) = std::sync::mpsc::channel();
            let reader = {
                let manager = Arc::clone(&manager);
                std::thread::spawn(move || {
                    let _base = manager.backing.read();
                    reading.send(()).expect("announce");
                    std::thread::sleep(scan);
                })
            };
            started.recv().expect("reader holds the base");
            let applied = manager.try_with_unshared_backing_delta(7, 8, |_| ((), None));
            assert_eq!(
                applied.is_some(),
                outwaits,
                "{rows} rows: {}",
                manager.backing_delta_refusal(7, 8).reason()
            );
            reader.join().expect("reader");
        }
    }

    #[test]
    fn recovery_view_projection_keeps_schema_bounds_without_retaining_rows_or_identities() {
        for collection in ["rows", "red_internal"] {
            let manager = SegmentManager::new(collection);
            let identities = manager.identity_counters();
            for id in 1..=18 {
                let field = format!("field_{id}");
                let mut entity =
                    UnifiedEntity::table_row(EntityId::new(id), collection, id, vec![]);
                entity.data = EntityData::Row(RowData {
                    columns: Vec::new(),
                    named: Some(Box::new(HashMap::from([
                        (field.clone(), Value::Integer(id as i64)),
                        ("id".into(), Value::Integer(id as i64)),
                    ]))),
                    schema: None,
                });
                manager.restore_snapshot_row_layout(&mut entity);
                let row = entity.data.as_row().expect("row");
                assert_eq!(row.get_field(&field), Some(&Value::Integer(id as i64)));
                assert_eq!(row.get_field("id"), Some(&Value::Integer(id as i64)));
                assert_eq!(
                    row.named.is_some(),
                    collection.starts_with("red_") || id > 16
                );
            }
            assert_eq!(manager.count(), 0, "a projection never adopts payloads");
            assert_eq!(manager.identity_counters(), identities);
            assert_eq!(
                manager.recovery_row_schemas.read().len(),
                if collection == "rows" { 16 } else { 0 }
            );
        }
    }

    #[test]
    fn physical_pages_keep_global_order_across_segments_and_deleted_slots() {
        let manager = SegmentManager::new("pages");
        for group in [[50, 10], [30, 20]] {
            for id in group {
                let mut entity = UnifiedEntity::table_row(EntityId::new(id), "pages", id, vec![]);
                entity.data = EntityData::Row(RowData::with_names(
                    vec![Value::Integer(id as i64)],
                    vec!["id".into()],
                ));
                manager.insert(entity).unwrap();
            }
            manager.force_seal().unwrap();
        }
        manager
            .insert(UnifiedEntity::table_row(
                EntityId::new(40),
                "pages",
                40,
                vec![],
            ))
            .unwrap();
        let (total, page) = manager.page_in_id_order(1, 2);
        assert_eq!(total, 5);
        assert_eq!(
            page.iter()
                .map(|entity| entity.id.raw())
                .collect::<Vec<_>>(),
            [20, 30]
        );
        let EntityData::Row(row) = &page[0].data else {
            panic!("row")
        };
        assert_eq!(row.get_field("id"), Some(&Value::Integer(20)));
        manager.delete(EntityId::new(30)).unwrap();
        let (total, page) = manager.page_in_id_order(1, 2);
        assert_eq!(total, 4);
        assert_eq!(
            page.iter()
                .map(|entity| entity.id.raw())
                .collect::<Vec<_>>(),
            [20, 40]
        );
        for offset in [4, usize::MAX] {
            let (total, page) = manager.page_in_id_order(offset, 2);
            assert_eq!(total, 4);
            assert!(page.is_empty());
        }
    }

    fn lookup_version(id: u64, key: &str, xmin: u64, xmax: u64) -> UnifiedEntity {
        let mut entity = UnifiedEntity::table_row(EntityId::new(id), "keys", id, vec![]);
        entity.data = EntityData::Row(RowData::with_names(
            vec![Value::text(key)],
            vec!["key".into()],
        ));
        entity.set_xmin(xmin);
        entity.set_xmax(xmax);
        entity
    }

    #[test]
    fn key_lookup_matches_snapshot_scan_across_segments() {
        let manager = Arc::new(SegmentManager::new("keys"));
        for entity in [
            lookup_version(1, "changed", 3, 12),
            lookup_version(2, "deleted", 3, 7),
        ] {
            manager.insert(entity).expect("old version");
        }
        manager.force_seal().expect("seal old versions");
        for entity in [
            lookup_version(3, "changed", 12, 0),
            lookup_version(4, "pending", 4, 0),
            lookup_version(5, "own", 15, 0),
            lookup_version(6, "live", 3, 0),
        ] {
            manager.insert(entity).expect("new version");
        }
        std::thread::spawn(move || {
            let snapshot = SnapshotContext {
                branch: None,
                snapshot: Snapshot {
                    xid: 10,
                    in_progress: HashSet::from([4]),
                },
                manager: Arc::new(SnapshotManager::new()),
                own_xids: HashSet::from([15]),
                requires_index_fallback: false,
                hidden_writers_only: false,
                serializable_reader: None,
            };
            for snapshot in [Some(&snapshot), None] {
                for key in ["changed", "deleted", "pending", "own", "live", "absent"] {
                    let expected = manager
                        .scan(snapshot, |entity| {
                            crate::storage::segment_key_lookup::SegmentKeyLookup::key(entity)
                                == Some(key)
                        })
                        .into_iter()
                        .max_by_key(|entity| entity.xmin)
                        .map(|entity| entity.id);
                    assert_eq!(
                        manager.project_key_entity(key, snapshot, true, |entity| entity.id),
                        expected,
                        "key={key}"
                    );
                }
            }
            assert_eq!(
                manager.project_key_entity("changed", Some(&snapshot), true, |entity| entity.id),
                Some(EntityId::new(1))
            );
            assert_eq!(
                manager.project_key_entity("changed", None, true, |entity| entity.id),
                Some(EntityId::new(3))
            );
            assert!(manager
                .project_key_entity("deleted", None, true, |entity| entity.id)
                .is_none());
        })
        .join()
        .expect("snapshot worker");
    }

    #[test]
    fn key_lookup_survives_paced_consolidation() {
        let manager = consolidating_manager(1);
        manager
            .bulk_insert(
                (1..=10)
                    .map(|id| lookup_version(id, &format!("key-{id}"), 1, 0))
                    .collect(),
            )
            .expect("rows");
        manager.force_seal().expect("seal");
        for id in 1..=4 {
            manager.delete(EntityId::new(id)).expect("delete");
        }
        assert!(manager.pressure_consolidation_tick());
        drain_maintenance(&manager);
        for id in 1..=10 {
            assert_eq!(
                manager.project_key_entity(&format!("key-{id}"), None, false, |entity| entity.id),
                (id > 4).then_some(EntityId::new(id))
            );
        }
    }

    #[test]
    fn ordered_fingerprint_scan_matches_legacy_sort_without_cloning_rows() {
        let manager = SegmentManager::new("fingerprint");
        let row = |id, label: &str| {
            UnifiedEntity::table_row(
                EntityId::new(id),
                "fingerprint",
                id,
                vec![Value::text(label)],
            )
        };
        manager
            .bulk_insert(vec![row(8, "eight"), row(2, "sealed-two"), row(5, "five")])
            .expect("sealed rows");
        manager.force_seal().expect("seal");
        manager
            .bulk_insert(vec![row(7, "seven"), row(2, "growing-two"), row(1, "one")])
            .expect("growing rows");

        let mut expected = manager.query_all(|_| true);
        expected.sort_by_key(|entity| entity.id.raw());
        let expected: Vec<_> = expected
            .iter()
            .map(|entity| format!("{entity:?}"))
            .collect();
        let mut stored_addresses = HashSet::new();
        manager.for_each_entity(|entity| {
            stored_addresses.insert(entity as *const UnifiedEntity as usize);
            true
        });

        let mut actual = Vec::new();
        manager.for_each_entity_in_id_order(|entity| {
            assert!(stored_addresses.contains(&(entity as *const UnifiedEntity as usize)));
            assert!(
                manager.growing.try_write().is_some(),
                "topology guard retained"
            );
            assert!(
                manager.sealed.try_write().is_some(),
                "topology guard retained"
            );
            actual.push(format!("{entity:?}"));
            true
        });
        assert_eq!(
            actual, expected,
            "equal IDs retain their original segment order"
        );
    }

    #[test]
    fn ordered_fingerprint_scan_stops_early_and_releases_sources() {
        let manager = SegmentManager::new("fingerprint");
        for id in [3, 1, 2] {
            manager
                .insert(UnifiedEntity::table_row(
                    EntityId::new(id),
                    "fingerprint",
                    id,
                    vec![Value::Integer(id as i64)],
                ))
                .expect("row");
        }
        let source = manager.growing.read().as_ref().expect("source").clone();
        let handles = Arc::strong_count(&source);
        let mut seen = Vec::new();
        manager.for_each_entity_in_id_order(|entity| {
            seen.push(entity.id.raw());
            false
        });
        assert_eq!(seen, vec![1]);
        assert_eq!(Arc::strong_count(&source), handles);
        assert!(
            source.try_write().is_some(),
            "segment guard retained after early stop"
        );
    }

    #[test]
    fn bounded_scan_survives_sealing_consolidation_and_new_writes() {
        let manager = SegmentManager::with_config(
            "vectors",
            ManagerConfig {
                max_sealed_segments: 1,
                consolidation_entities_per_tick: 10_000,
                ..Default::default()
            },
        );
        for part in 0..3 {
            manager
                .bulk_insert(
                    (1..=300)
                        .map(|offset| {
                            UnifiedEntity::vector(
                                EntityId::new(part * 300 + offset),
                                "vectors",
                                vec![1.0, 0.0],
                            )
                        })
                        .collect(),
                )
                .expect("batch");
            if part < 2 {
                manager.force_seal().expect("seal");
            }
        }
        let original_growing = manager.growing.read().as_ref().expect("growing").clone();
        let mut changed = false;
        let mut seen = Vec::new();
        assert!(manager.scan_batches(
            None,
            || true,
            |batch| {
                assert!(batch.len() <= super::super::segment::SCAN_BATCH_SIZE);
                assert!(
                    manager.growing.try_write().is_some(),
                    "consumer holds no topology guard"
                );
                assert!(
                    original_growing.try_write().is_some(),
                    "consumer holds no segment guard"
                );
                for entity in batch {
                    assert!(manager.get(entity.id).is_some(), "reentrant storage lookup");
                    seen.push(entity.id.raw());
                }
                if !changed {
                    changed = true;
                    manager.force_seal().expect("seal during scan");
                    manager
                        .insert(UnifiedEntity::vector(
                            EntityId::new(5000),
                            "vectors",
                            vec![1.0, 0.0],
                        ))
                        .expect("new write");
                    drain_maintenance(&manager);
                    assert!(manager.stats().consolidation.runs_completed > 0);
                    assert!(manager
                        .delete(EntityId::new(1))
                        .expect("delete after source retirement"));
                    assert!(manager.get(EntityId::new(1)).is_none());
                }
                true
            }
        ));
        seen.sort_unstable();
        assert_eq!(
            seen,
            (2..=900).collect::<Vec<_>>(),
            "no duplicate, missing or late candidates"
        );
        let mut after = Vec::new();
        assert!(manager.scan_batches(
            None,
            || true,
            |batch| {
                after.extend(batch.iter().map(|entity| entity.id.raw()));
                true
            }
        ));
        after.sort_unstable();
        let mut expected: Vec<_> = (2..=900).collect();
        expected.push(5000);
        assert_eq!(after, expected, "adopted entities have scan positions");
    }

    #[test]
    fn bounded_scan_applies_snapshot_to_relocated_versions() {
        for (consolidate, bulk) in [(false, false), (false, true), (true, false), (true, true)] {
            let manager = SegmentManager::with_config(
                "vectors",
                ManagerConfig {
                    max_sealed_segments: 1,
                    ..Default::default()
                },
            );
            for ids in [[1, 2], [3, 4]] {
                let entities = ids.map(|id| {
                    let mut entity = UnifiedEntity::vector(EntityId::new(id), "vectors", vec![1.0]);
                    entity.set_xmin(3);
                    entity
                });
                if bulk {
                    manager
                        .bulk_insert(entities.into())
                        .expect("initial versions");
                } else {
                    for entity in entities {
                        manager.insert(entity).expect("initial version");
                    }
                }
                manager.force_seal().expect("seal source");
            }
            let snapshot = SnapshotContext {
                branch: None,
                snapshot: Snapshot {
                    xid: 10,
                    in_progress: HashSet::new(),
                },
                manager: Arc::new(SnapshotManager::new()),
                own_xids: HashSet::new(),
                requires_index_fallback: false,
                hidden_writers_only: false,
                serializable_reader: None,
            };
            let mut changed = false;
            let mut seen = Vec::new();
            assert!(manager.scan_batches(
                Some(&snapshot),
                || true,
                |batch| {
                    seen.extend(batch.iter().map(|entity| entity.id.raw()));
                    if !changed {
                        changed = true;
                        if consolidate {
                            drain_maintenance(&manager);
                            assert!(manager.stats().consolidation.runs_completed > 0);
                        }
                        for (id, xmax) in [(3, 8), (4, 12)] {
                            let mut entity =
                                manager.get(EntityId::new(id)).expect("retained version");
                            entity.set_xmax(xmax);
                            manager
                                .update(entity)
                                .expect("update after source retirement");
                        }
                    }
                    true
                }
            ));
            seen.sort_unstable();
            assert_eq!(seen, vec![1, 2, 4], "snapshot uses authoritative xmax");
            let mut again = Vec::new();
            assert!(manager.scan_batches(
                Some(&snapshot),
                || true,
                |batch| {
                    again.extend(batch.iter().map(|entity| entity.id.raw()));
                    true
                }
            ));
            again.sort_unstable();
            assert_eq!(
                again,
                vec![1, 2, 4],
                "old slots do not duplicate relocated versions"
            );
            let mut current = Vec::new();
            assert!(manager.scan_batches(
                None,
                || true,
                |batch| {
                    current.extend(batch.iter().map(|entity| entity.id.raw()));
                    true
                }
            ));
            current.sort_unstable();
            assert_eq!(
                current,
                vec![1, 2],
                "current view excludes both deleted versions"
            );
        }
    }

    #[test]
    fn bounded_scan_keeps_flat_and_hash_positions_through_mutation() {
        let manager = SegmentManager::new("mixed");
        let vector = |id| UnifiedEntity::vector(EntityId::new(id), "mixed", vec![1.0]);
        manager
            .bulk_insert((1..=300).map(vector).collect())
            .expect("flat");
        manager.insert(vector(500)).expect("hash insert");
        manager
            .bulk_insert(vec![vector(502), vector(505)])
            .expect("gapped bulk");
        manager.delete(EntityId::new(2)).expect("flat delete");
        manager.delete(EntityId::new(505)).expect("hash delete");
        let mut changed = false;
        let mut seen = Vec::new();
        assert!(manager.scan_batches(
            None,
            || true,
            |batch| {
                seen.extend(batch.iter().map(|entity| entity.id.raw()));
                if !changed {
                    changed = true;
                    manager
                        .insert(vector(700))
                        .expect("append after cursor boundary");
                    manager
                        .update(UnifiedEntity::graph_node(
                            EntityId::new(500),
                            "mixed",
                            "Node",
                            HashMap::new(),
                        ))
                        .expect("structural update");
                }
                true
            }
        ));
        seen.sort_unstable();
        let mut expected: Vec<_> = (1..=300).filter(|id| *id != 2).collect();
        expected.extend([500, 502]);
        assert_eq!(seen, expected);
    }

    #[test]
    fn bounded_scan_preserves_snapshot_and_discards_interrupted_batches() {
        let manager = SegmentManager::new("vectors");
        let mut entities = Vec::new();
        for (id, xmin, xmax) in [(1, 3, 12), (2, 12, 0), (3, 3, 0), (4, 3, 4)] {
            let mut entity = UnifiedEntity::vector(EntityId::new(id), "vectors", vec![1.0]);
            entity.set_xmin(xmin);
            entity.set_xmax(xmax);
            entities.push(entity);
        }
        manager.bulk_insert(entities).expect("versions");
        manager.force_seal().expect("seal");
        let snapshot = SnapshotContext {
            branch: None,
            snapshot: Snapshot {
                xid: 10,
                in_progress: HashSet::from([4]),
            },
            manager: Arc::new(SnapshotManager::new()),
            own_xids: HashSet::new(),
            requires_index_fallback: false,
            hidden_writers_only: false,
            serializable_reader: None,
        };
        let mut work = 0;
        let mut callbacks = 0;
        assert!(!manager.scan_batches(
            Some(&snapshot),
            || {
                work += 1;
                work <= 2
            },
            |_| {
                callbacks += 1;
                true
            }
        ));
        assert_eq!(callbacks, 0, "a stopped batch is not consumed");
        for (view, expected) in [(Some(&snapshot), vec![1, 3, 4]), (None, vec![2, 3])] {
            let mut seen = Vec::new();
            assert!(manager.scan_batches(
                view,
                || true,
                |batch| {
                    seen.extend(batch.iter().map(|entity| entity.id.raw()));
                    true
                }
            ));
            seen.sort_unstable();
            assert_eq!(seen, expected);
        }
    }

    #[test]
    fn test_manager_basic() {
        let manager = SegmentManager::new("test_collection");

        let entity = UnifiedEntity::table_row(
            manager.next_entity_id(),
            "users",
            1,
            vec![Value::text("Alice".to_string())],
        );

        let id = manager.insert(entity).unwrap();
        assert!(manager.get(id).is_some());
        assert_eq!(manager.count(), 1);
    }

    #[test]
    fn graph_pruning_preserves_physical_versions_and_charges_only_selected_segments() {
        let manager = Arc::new(SegmentManager::new("mixed"));
        manager
            .bulk_insert(
                (1..=128)
                    .map(|id| UnifiedEntity::vector(EntityId::new(id), "mixed", vec![]))
                    .collect(),
            )
            .expect("vector-only segment");
        manager.force_seal().expect("seal vectors");
        let mut old =
            UnifiedEntity::graph_node(EntityId::new(200), "mixed", "person", Default::default());
        old.set_xmin(3);
        old.set_xmax(12);
        let mut new =
            UnifiedEntity::graph_node(EntityId::new(201), "mixed", "person", Default::default());
        new.set_xmin(12);
        let edge = UnifiedEntity::graph_edge(
            EntityId::new(202),
            "mixed",
            "a",
            "b",
            1.0,
            Default::default(),
        );
        manager
            .bulk_insert(vec![old, new, edge])
            .expect("physical graph versions");
        manager.force_seal().expect("seal graph");
        manager
            .insert(UnifiedEntity::graph_node(
                EntityId::new(203),
                "mixed",
                "person",
                Default::default(),
            ))
            .expect("growing node");
        let snapshot = SnapshotContext {
            branch: None,
            snapshot: Snapshot {
                xid: 10,
                in_progress: HashSet::new(),
            },
            manager: Arc::new(SnapshotManager::new()),
            own_xids: HashSet::new(),
            requires_index_fallback: false,
            hidden_writers_only: false,
            serializable_reader: None,
        };
        std::thread::spawn(move || {
            for view in [None, Some(&snapshot)] {
                for kind in [GraphEntityKind::Node, GraphEntityKind::Edge] {
                    let expected: HashSet<_> = manager
                        .scan(view, |item| kind.matches(&item.kind))
                        .into_iter()
                        .map(|item| item.id)
                        .collect();
                    let actual: HashSet<_> = manager
                        .scan_graph_kind(view, kind)
                        .into_iter()
                        .map(|item| item.id)
                        .collect();
                    assert_eq!(actual, expected);
                    let mut batched = HashSet::new();
                    assert!(manager.scan_graph_batches(
                        view,
                        kind,
                        || true,
                        |batch| {
                            batched.extend(batch.into_iter().map(|item| item.id));
                            true
                        }
                    ));
                    assert_eq!(batched, expected);
                    let mut visited = 0;
                    let mut candidates = HashSet::new();
                    manager.scan_graph_candidates_for_each(
                        view,
                        kind,
                        || true,
                        |item| {
                            visited += 1;
                            if kind.matches(&item.kind) {
                                candidates.insert(item.id);
                            }
                            true
                        },
                    );
                    assert_eq!(candidates, expected);
                    assert_eq!(
                        visited,
                        if matches!(kind, GraphEntityKind::Node) {
                            3
                        } else {
                            2
                        }
                    );
                }
            }
            let ids: HashSet<_> = manager
                .scan_graph_kind(Some(&snapshot), GraphEntityKind::Node)
                .into_iter()
                .map(|item| item.id.raw())
                .collect();
            assert_eq!(ids, HashSet::from([200, 203]));
            let ids: HashSet<_> = manager
                .scan_graph_kind(None, GraphEntityKind::Node)
                .into_iter()
                .map(|item| item.id.raw())
                .collect();
            assert_eq!(ids, HashSet::from([201, 203]));
            let mut visits = 0;
            manager.scan_graph_candidates_for_each(
                None,
                GraphEntityKind::Node,
                || true,
                |_| {
                    visits += 1;
                    false
                },
            );
            assert_eq!(
                visits, 1,
                "early termination must also stop subsequent segments"
            );
        })
        .join()
        .expect("snapshot worker");
    }

    #[test]
    fn snapshot_scan_applies_table_driven_visibility_on_fresh_thread() {
        let manager = Arc::new(SegmentManager::new("accounts"));
        let cases = [
            ("legacy row", 0, 0, true),
            ("committed creator", 3, 0, true),
            ("future creator", 11, 0, false),
            ("in-progress creator", 4, 0, false),
            ("committed deleter", 3, 7, false),
            ("future deleter", 3, 11, true),
            ("in-progress deleter", 3, 4, true),
        ];

        for (index, (_, xmin, xmax, _)) in cases.iter().enumerate() {
            let row_id = index as u64 + 1;
            let mut entity = UnifiedEntity::table_row(
                EntityId::new(row_id),
                "accounts",
                row_id,
                vec![Value::Integer(row_id as i64)],
            );
            entity.set_xmin(*xmin);
            entity.set_xmax(*xmax);
            manager.insert(entity).unwrap();
        }

        let snapshot = SnapshotContext {
            branch: None,
            snapshot: Snapshot {
                xid: 10,
                in_progress: HashSet::from([4]),
            },
            manager: Arc::new(SnapshotManager::new()),
            own_xids: HashSet::new(),
            requires_index_fallback: false,
            hidden_writers_only: false,
            serializable_reader: None,
        };

        let raw_visible_row_ids: HashSet<u64> = manager
            .query_all(|entity| entity_visible_with_context(Some(&snapshot), entity))
            .into_iter()
            .filter_map(|entity| match entity.kind {
                EntityKind::TableRow { row_id, .. } => Some(row_id),
                _ => None,
            })
            .collect();

        let scanned = std::thread::spawn(move || manager.scan(Some(&snapshot), |_| true))
            .join()
            .unwrap();
        let visible_row_ids: HashSet<u64> = scanned
            .into_iter()
            .filter_map(|entity| match entity.kind {
                EntityKind::TableRow { row_id, .. } => Some(row_id),
                _ => None,
            })
            .collect();
        assert_eq!(visible_row_ids, raw_visible_row_ids);

        for (index, (name, _, _, expected_visible)) in cases.iter().enumerate() {
            let row_id = index as u64 + 1;
            assert_eq!(
                visible_row_ids.contains(&row_id),
                *expected_visible,
                "{name} visibility mismatch"
            );
        }
    }

    #[test]
    fn frameless_scan_hides_superseded_versions_and_moderated_rows() {
        // A `None` snapshot is the autocommit / prepared-fast-path read: it
        // must keep the resolver fallback (xmax == 0), never show every
        // version, and never panic (issue #2136 review).
        let manager = SegmentManager::new("accounts");
        let mut live =
            UnifiedEntity::table_row(EntityId::new(1), "accounts", 1, vec![Value::Integer(1)]);
        live.set_xmin(2);
        live.set_xmax(0);
        manager.insert(live).unwrap();

        let mut superseded =
            UnifiedEntity::table_row(EntityId::new(2), "accounts", 2, vec![Value::Integer(2)]);
        superseded.set_xmin(2);
        superseded.set_xmax(9);
        manager.insert(superseded).unwrap();

        let rows: Vec<u64> = manager
            .scan(None, |_| true)
            .into_iter()
            .filter_map(|entity| match entity.kind {
                EntityKind::TableRow { row_id, .. } => Some(row_id),
                _ => None,
            })
            .collect();
        assert_eq!(
            rows,
            vec![1],
            "frameless scan must hide superseded versions"
        );
    }

    #[test]
    fn bloom_may_contain_key_probes_inserted_rid_bytes() {
        let manager = SegmentManager::new("test_collection");

        let entity = UnifiedEntity::table_row(
            manager.next_entity_id(),
            "users",
            1,
            vec![Value::text("Alice".to_string())],
        );

        let id = manager.insert(entity).unwrap();

        assert!(manager.bloom_may_contain_key(&id.raw().to_le_bytes()));
        assert!(manager.bloom_may_contain_key(id.raw().to_string().as_bytes()));
        assert!(!manager.bloom_may_contain_key(&u64::MAX.to_le_bytes()));

        assert!(manager.delete(id).unwrap());
        assert!(!manager.bloom_may_contain_key(&id.raw().to_le_bytes()));
    }

    #[test]
    fn zoned_scan_reports_pruned_segments_and_preserves_results() {
        let config = ManagerConfig {
            segment_config: SegmentConfig {
                max_entities: 2,
                ..Default::default()
            },
            ..Default::default()
        };
        let manager = SegmentManager::with_config("events", config);

        for (idx, value) in [10, 20, 100, 110, 200].into_iter().enumerate() {
            let row = RowData::with_names(vec![Value::Integer(value)], vec!["ts".to_string()]);
            let entity = UnifiedEntity::new(
                manager.next_entity_id(),
                EntityKind::TableRow {
                    table: "events".into(),
                    row_id: (idx + 1) as u64,
                },
                EntityData::Row(row),
            );
            manager.insert(entity).unwrap();
        }

        let full = manager.query_all(|entity| match &entity.data {
            EntityData::Row(row) => matches!(row.get_field("ts"), Some(Value::Integer(100))),
            _ => false,
        });
        let probe = Value::Integer(100);
        let (pruned, stats) =
            manager.query_all_zoned_with_stats(&[("ts", ZoneColPred::Eq(&probe))], |entity| {
                match &entity.data {
                    EntityData::Row(row) => {
                        matches!(row.get_field("ts"), Some(Value::Integer(100)))
                    }
                    _ => false,
                }
            });

        assert_eq!(pruned.len(), full.len());
        assert_eq!(pruned[0].id, full[0].id);
        assert_eq!(stats.segments_total, 3);
        assert_eq!(stats.segments_scanned, 2);
        assert_eq!(stats.segments_pruned, 1);
    }

    #[test]
    fn projected_zoned_scan_preserves_segment_order_and_pruning() {
        let manager = SegmentManager::with_config(
            "events",
            ManagerConfig {
                segment_config: SegmentConfig {
                    max_entities: 2,
                    ..Default::default()
                },
                ..Default::default()
            },
        );
        for (index, value) in [10, 20, 100, 110, 200].into_iter().enumerate() {
            let mut entity = UnifiedEntity::table_row(
                EntityId::new(index as u64 + 1),
                "events",
                index as u64 + 1,
                vec![],
            );
            entity.data = EntityData::Row(RowData::with_names(
                vec![Value::Integer(value)],
                vec!["ts".into()],
            ));
            manager.insert(entity).expect("test row");
        }
        assert_eq!(manager.stats().sealed_count, 2);
        let project = |entity: &UnifiedEntity| match entity.data.as_row()?.get_field("ts")? {
            Value::Integer(value) => Some(*value),
            _ => None,
        };
        let (all, stats) = manager.scan_project_zoned_with_stats(None, &[], project);
        let (legacy, _) = manager.scan_zoned_with_stats(None, &[], |_| true);
        assert_eq!(all, legacy.iter().filter_map(project).collect::<Vec<_>>());
        assert_eq!(all[0], 200, "growing segment first");
        assert!(all[1..3].iter().all(|value| [10, 20].contains(value)));
        assert!(all[3..5].iter().all(|value| [100, 110].contains(value)));
        assert_eq!(stats.segments_total, 3);
        assert_eq!(stats.segments_scanned, 3);
        assert_eq!(stats.segments_pruned, 0);
        let probe = Value::Integer(100);
        let (pruned, stats) = manager.scan_project_zoned_with_stats(
            None,
            &[("ts", ZoneColPred::Gte(&probe))],
            |entity| project(entity).filter(|value| *value >= 100),
        );
        assert_eq!(
            pruned,
            all.into_iter()
                .filter(|value| *value >= 100)
                .collect::<Vec<_>>()
        );
        assert_eq!(stats.segments_total, 3);
        assert_eq!(stats.segments_scanned, 2);
        assert_eq!(stats.segments_pruned, 1);
        let (empty, _) = manager.scan_project_zoned_with_stats(None, &[], |_| None::<u64>);
        assert!(empty.is_empty(), "projection may reject every candidate");

        let failure = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            manager.scan_project_zoned_with_stats(None, &[], |entity| {
                let value = project(entity)?;
                assert_ne!(value, 10, "injected projection worker failure");
                Some(value)
            })
        }));
        assert!(
            failure.is_err(),
            "a failed worker must not return a successful partial scan"
        );
    }

    #[test]
    fn projected_zoned_scan_checks_visibility_before_projection_on_workers() {
        let manager = SegmentManager::with_config(
            "accounts",
            ManagerConfig {
                segment_config: SegmentConfig {
                    max_entities: 2,
                    ..Default::default()
                },
                ..Default::default()
            },
        );
        for (id, xmin, xmax) in [(1, 3, 12), (2, 12, 0), (3, 3, 0), (4, 3, 4), (5, 3, 0)] {
            let mut entity = UnifiedEntity::table_row(EntityId::new(id), "accounts", id, vec![]);
            entity.set_xmin(xmin);
            entity.set_xmax(xmax);
            manager.insert(entity).expect("versioned test row");
        }
        let mut hidden = UnifiedEntity::table_row(EntityId::new(6), "accounts", 6, vec![]);
        hidden.data = EntityData::Row(RowData::with_names(
            vec![Value::text("pending")],
            vec!["__moderation_status".into()],
        ));
        manager.insert(hidden).expect("moderated row");
        assert_eq!(manager.stats().sealed_count, 2);
        let snapshot = SnapshotContext {
            branch: None,
            snapshot: Snapshot {
                xid: 10,
                in_progress: HashSet::from([4]),
            },
            manager: Arc::new(SnapshotManager::new()),
            own_xids: HashSet::new(),
            requires_index_fallback: false,
            hidden_writers_only: false,
            serializable_reader: None,
        };
        std::thread::spawn(move || {
            for (view, expected) in [(Some(&snapshot), vec![5, 1, 3, 4]), (None, vec![5, 2, 3])] {
                let called = std::sync::Mutex::new(Vec::new());
                let (rows, stats) = manager.scan_project_zoned_with_stats(view, &[], |entity| {
                    let id = entity.id.raw();
                    assert!(
                        expected.contains(&id),
                        "invisible entity reached projection: {id}"
                    );
                    called.lock().expect("callback log").push(id);
                    Some(id)
                });
                let (legacy, _) = manager.scan_zoned_with_stats(view, &[], |_| true);
                assert_eq!(
                    rows,
                    legacy
                        .iter()
                        .map(|entity| entity.id.raw())
                        .collect::<Vec<_>>()
                );
                assert_eq!(rows[0], 5, "visible growing row first");
                let mut called = called.into_inner().expect("callback log");
                called.sort_unstable();
                let mut expected = expected;
                expected.sort_unstable();
                assert_eq!(called, expected, "each visible row projected exactly once");
                assert_eq!(stats.segments_total, 3);
                assert_eq!(stats.segments_scanned, 3);
            }
        })
        .join()
        .expect("projected scan worker");
    }

    #[test]
    fn test_manager_auto_seal() {
        let config = ManagerConfig {
            segment_config: SegmentConfig {
                max_entities: 2,
                ..Default::default()
            },
            ..Default::default()
        };

        let manager = SegmentManager::with_config("test", config);

        // Insert first entity
        manager
            .insert(UnifiedEntity::vector(
                manager.next_entity_id(),
                "v",
                vec![0.1],
            ))
            .unwrap();

        // Insert second entity (triggers seal check)
        manager
            .insert(UnifiedEntity::vector(
                manager.next_entity_id(),
                "v",
                vec![0.2],
            ))
            .unwrap();

        // Insert third entity (should trigger auto-seal of first segment)
        manager
            .insert(UnifiedEntity::vector(
                manager.next_entity_id(),
                "v",
                vec![0.3],
            ))
            .unwrap();

        let stats = manager.stats();
        assert_eq!(stats.total_entities, 3);
    }

    #[test]
    fn test_manager_delete() {
        let manager = SegmentManager::new("test");

        let id = manager
            .insert(UnifiedEntity::vector(
                manager.next_entity_id(),
                "v",
                vec![0.1],
            ))
            .unwrap();

        assert!(manager.get(id).is_some());
        assert!(manager.delete(id).unwrap());
        assert!(manager.get(id).is_none());
    }

    /// A scan callback reads the metadata of the row it is visiting while a
    /// writer queues for the same segment.
    #[test]
    fn metadata_read_inside_a_scan_does_not_wait_for_a_queued_writer() {
        use std::sync::mpsc;
        use std::time::Duration;

        for sealed in [false, true] {
            let manager = Arc::new(SegmentManager::new("test"));
            let id = manager
                .insert(UnifiedEntity::table_row(
                    manager.next_entity_id(),
                    "hosts",
                    1,
                    vec![Value::text("192.168.1.1".to_string())],
                ))
                .unwrap();
            let mut meta = Metadata::new();
            meta.set("os", MetadataValue::String("linux".to_string()));
            manager.set_metadata(id, meta).unwrap();
            if sealed {
                manager.force_seal().unwrap();
            }

            let (visiting, writer_may_queue) = mpsc::channel();
            let (done, finished) = mpsc::channel();
            let scan = {
                let manager = Arc::clone(&manager);
                std::thread::spawn(move || {
                    let mut seen = None;
                    manager.for_each_entity(|entity| {
                        visiting.send(()).unwrap();
                        // Long enough for the writer to queue behind this scan.
                        std::thread::sleep(Duration::from_millis(300));
                        seen = manager.get_metadata(entity.id);
                        true
                    });
                    done.send(seen.is_some_and(|meta| meta.has("os"))).unwrap();
                })
            };
            writer_may_queue.recv().unwrap();
            let writer = {
                let manager = Arc::clone(&manager);
                std::thread::spawn(move || {
                    let mut meta = Metadata::new();
                    meta.set("os", MetadataValue::String("bsd".to_string()));
                    manager.set_metadata(id, meta).unwrap();
                })
            };
            assert_eq!(
                finished.recv_timeout(Duration::from_secs(20)),
                Ok(true),
                "sealed={sealed}: the scan callback and the queued writer wait for each other"
            );
            scan.join().unwrap();
            writer.join().unwrap();
            assert!(manager.get_metadata(id).unwrap().has("os"));
        }
    }

    /// Memory accounting samples a manager from inside its own scan callbacks
    /// and while one of its segments is being written.
    #[test]
    fn memory_sample_never_waits_for_a_segment_lock() {
        use std::sync::mpsc;
        use std::time::{Duration, Instant};

        let manager = Arc::new(SegmentManager::new("test"));
        let id = manager
            .insert(UnifiedEntity::table_row(
                manager.next_entity_id(),
                "hosts",
                1,
                vec![Value::text("192.168.1.1".to_string())],
            ))
            .unwrap();
        let settled = manager.resident_bytes();
        assert!(settled > 0);

        // Inside a scan, with a writer queued for the visited segment.
        let (visiting, writer_may_queue) = mpsc::channel();
        let (done, finished) = mpsc::channel();
        let scan = {
            let manager = Arc::clone(&manager);
            std::thread::spawn(move || {
                let mut sampled = 0;
                manager.for_each_entity(|_| {
                    visiting.send(()).unwrap();
                    std::thread::sleep(Duration::from_millis(300));
                    sampled = manager.resident_bytes();
                    true
                });
                done.send(sampled).unwrap();
            })
        };
        writer_may_queue.recv().unwrap();
        let writer = {
            let manager = Arc::clone(&manager);
            std::thread::spawn(move || {
                let mut meta = Metadata::new();
                meta.set("os", MetadataValue::String("bsd".to_string()));
                manager.set_metadata(id, meta).unwrap();
            })
        };
        assert_eq!(
            finished.recv_timeout(Duration::from_secs(20)),
            Ok(settled),
            "the sample taken inside the scan and the queued writer wait for each other"
        );
        scan.join().unwrap();
        writer.join().unwrap();

        // While another thread holds the segment exclusively: the last sample.
        let last = manager.resident_bytes();
        let segment = manager.growing.read().as_ref().map(Arc::clone).unwrap();
        let held = segment.write();
        let (sampled, result) = mpsc::channel();
        let sampler = {
            let manager = Arc::clone(&manager);
            std::thread::spawn(move || {
                let started = Instant::now();
                sampled
                    .send((manager.resident_bytes(), started.elapsed()))
                    .unwrap();
            })
        };
        let (bytes, waited) = result
            .recv_timeout(Duration::from_secs(20))
            .expect("the sample waited for the segment's writer");
        drop(held);
        sampler.join().unwrap();
        assert_eq!(bytes, last);
        assert!(waited < Duration::from_secs(5), "waited {waited:?}");
    }

    #[test]
    fn test_manager_metadata() {
        let manager = SegmentManager::new("test");

        let id = manager
            .insert(UnifiedEntity::table_row(
                manager.next_entity_id(),
                "hosts",
                1,
                vec![Value::text("192.168.1.1".to_string())],
            ))
            .unwrap();

        let mut meta = Metadata::new();
        meta.set(
            "os",
            super::super::metadata::MetadataValue::String("linux".to_string()),
        );

        manager.set_metadata(id, meta).unwrap();

        let retrieved = manager.get_metadata(id).unwrap();
        assert!(retrieved.has("os"));
    }

    #[test]
    fn metadata_expiry_index_is_bounded_rekeyed_and_removed_with_entity() {
        let manager = SegmentManager::new("sessions");
        let mut first = UnifiedEntity::table_row(EntityId::new(1), "sessions", 1, vec![]);
        first.created_at = 10;
        let mut second = UnifiedEntity::table_row(EntityId::new(2), "sessions", 2, vec![]);
        second.created_at = 20;
        manager.insert(first).expect("first session");
        manager.insert(second).expect("second session");

        let mut relative = Metadata::new();
        relative.set("_ttl_ms", MetadataValue::Int(5_000));
        manager
            .set_metadata(EntityId::new(1), relative)
            .expect("relative TTL");
        let mut absolute = Metadata::new();
        absolute.set("_expires_at", MetadataValue::Timestamp(30_000));
        manager
            .set_metadata(EntityId::new(2), absolute)
            .expect("absolute expiry");

        assert_eq!(manager.scheduled_metadata_expiry_count(), 2);
        assert_eq!(
            manager.expired_metadata_ids(30_000, 1),
            vec![EntityId::new(1)],
            "the deadline index must stop at the requested batch"
        );
        assert_eq!(
            manager.expired_metadata_ids(30_000, 2),
            vec![EntityId::new(1), EntityId::new(2)]
        );

        let mut postponed = Metadata::new();
        postponed.set("_expires_at", MetadataValue::Timestamp(60_000));
        manager
            .set_metadata(EntityId::new(1), postponed)
            .expect("postpone expiry");
        assert_eq!(
            manager.expired_metadata_ids(30_000, 2),
            vec![EntityId::new(2)],
            "metadata replacement must remove the stale deadline"
        );

        assert!(manager.delete(EntityId::new(2)).expect("delete session"));
        assert!(manager
            .expired_metadata_ids(u64::MAX, 2)
            .contains(&EntityId::new(1)));
        assert!(!manager
            .expired_metadata_ids(u64::MAX, 2)
            .contains(&EntityId::new(2)));
        assert_eq!(manager.scheduled_metadata_expiry_count(), 1);
    }

    #[test]
    fn b67_metadata_expiry_deadline_prefers_authoritative_expires_at_over_truncated_ttl() {
        // Row created at second 1_700_000_000 (wall time 1_700_000_000_942 ms)
        // with a 1_000 ms TTL anchored at 1_700_000_001_942 ms.
        let mut entity = UnifiedEntity::table_row(EntityId::new(1), "kv_ttl", 1, vec![]);
        entity.created_at = 1_700_000_000;

        let mut anchored = Metadata::new();
        anchored.set("_ttl_ms", MetadataValue::Int(1_000));
        anchored.set("_expires_at", MetadataValue::Timestamp(1_700_000_001_942));
        assert_eq!(
            metadata_expiry_deadline_ms(&entity, &anchored),
            Some(1_700_000_001_942),
            "authoritative _expires_at must never be clamped down by whole-second created_at * 1000 + _ttl_ms"
        );

        // Legacy persisted rows carrying only `_ttl_ms` or `_ttl` preserve fallback semantics.
        let mut legacy_ms = Metadata::new();
        legacy_ms.set("_ttl_ms", MetadataValue::Int(1_000));
        assert_eq!(
            metadata_expiry_deadline_ms(&entity, &legacy_ms),
            Some(1_700_000_001_000)
        );

        let mut legacy_sec = Metadata::new();
        legacy_sec.set("_ttl", MetadataValue::Int(5));
        assert_eq!(
            metadata_expiry_deadline_ms(&entity, &legacy_sec),
            Some(1_700_000_005_000)
        );
    }

    #[test]
    fn b67_expired_metadata_entries_after_paginates_cleanly() {
        let manager = SegmentManager::new("kv_paged_ttl");
        for i in 1u64..=5 {
            let entity = UnifiedEntity::table_row(EntityId::new(i), "kv_paged_ttl", i, vec![]);
            manager.insert(entity).expect("insert");
            let mut meta = Metadata::new();
            meta.set("_expires_at", MetadataValue::Timestamp(1_000 + i * 10));
            manager.set_metadata(EntityId::new(i), meta).expect("meta");
        }
        let first = manager.expired_metadata_entries_after(2_000, None, 2);
        assert_eq!(
            first,
            vec![(1_010, EntityId::new(1)), (1_020, EntityId::new(2))]
        );
        let second = manager.expired_metadata_entries_after(2_000, first.last().copied(), 2);
        assert_eq!(
            second,
            vec![(1_030, EntityId::new(3)), (1_040, EntityId::new(4))]
        );
        let third = manager.expired_metadata_entries_after(2_000, second.last().copied(), 2);
        assert_eq!(third, vec![(1_050, EntityId::new(5))]);
        let done = manager.expired_metadata_entries_after(2_000, third.last().copied(), 2);
        assert!(done.is_empty());
        assert_eq!(
            manager.metadata_expiry_deadline(EntityId::new(3)),
            Some(1_030)
        );
    }

    #[test]
    fn b95_tracked_metadata_expiry_retains_historical_flag_on_unschedule_and_dead_restore() {
        let manager = SegmentManager::new("b95_ttl_unit");
        assert!(!manager.has_any_metadata_expiry_versions());
        assert_eq!(manager.scheduled_metadata_expiry_count(), 0);

        let mut entity = UnifiedEntity::table_row(EntityId::new(1), "b95_ttl_unit", 1, vec![]);
        let mut meta = Metadata::new();
        meta.set("_expires_at", MetadataValue::Int(1_000));
        manager.insert(entity.clone()).expect("insert entity");
        manager
            .set_metadata(entity.id, meta.clone())
            .expect("set expiry metadata");
        assert_eq!(manager.scheduled_metadata_expiry_count(), 1);
        assert!(manager.has_any_metadata_expiry_versions());

        // Sweeper unschedules the expired row: live scheduled count drops to 0 so
        // it is never re-swept, while `has_any_metadata_expiry_versions()` stays
        // true so open snapshots cannot short-circuit TTL checks.
        manager.remove_metadata_expiry_batch(&[EntityId::new(1)]);
        assert_eq!(manager.scheduled_metadata_expiry_count(), 0);
        assert!(manager.has_any_metadata_expiry_versions());
        assert!(manager.expired_metadata_ids(2_000, 16).is_empty());

        // Cold recovery of a dead (`xmax != 0`) row carrying a TTL deadline also
        // keeps `scheduled_metadata_expiry_count == 0` while marking
        // `has_any_metadata_expiry_versions() == true`.
        let reopened = SegmentManager::new("b95_ttl_reopen");
        assert!(!reopened.has_any_metadata_expiry_versions());
        entity.xmax = 34;
        reopened.restore_metadata_expiry(&entity, Some(&meta));
        assert_eq!(reopened.scheduled_metadata_expiry_count(), 0);
        assert!(reopened.has_any_metadata_expiry_versions());
    }

    #[test]
    fn test_manager_query_by_kind() {
        let manager = SegmentManager::new("test");

        manager
            .insert(UnifiedEntity::table_row(
                manager.next_entity_id(),
                "hosts",
                1,
                vec![],
            ))
            .unwrap();

        manager
            .insert(UnifiedEntity::vector(
                manager.next_entity_id(),
                "embeddings",
                vec![0.1],
            ))
            .unwrap();

        manager
            .insert(UnifiedEntity::table_row(
                manager.next_entity_id(),
                "hosts",
                2,
                vec![],
            ))
            .unwrap();

        let rows = manager.get_by_kind("table");
        assert_eq!(rows.len(), 2);

        let vectors = manager.get_by_kind("vector");
        assert_eq!(vectors.len(), 1);
    }

    // ========================================================================
    // Consolidation — ADR 0073 §5
    // ========================================================================

    /// A manager whose sealed set never trips the count trigger, so tests can
    /// exercise the tombstone/fragmentation triggers in isolation.
    fn consolidating_manager(entities_per_tick: usize) -> SegmentManager {
        SegmentManager::with_config(
            "test",
            ManagerConfig {
                max_sealed_segments: 1_000,
                consolidation_entities_per_tick: entities_per_tick,
                ..Default::default()
            },
        )
    }

    /// Bulk-load `count` rows into a fresh segment and seal it. Bulk-inserted
    /// entities land in flat storage, where a tombstone keeps its payload
    /// resident — which is the memory consolidation reclaims.
    fn seal_bulk_segment(manager: &SegmentManager, count: usize) -> Vec<EntityId> {
        let entities: Vec<UnifiedEntity> = (0..count)
            .map(|i| {
                UnifiedEntity::table_row(
                    manager.next_entity_id(),
                    "users",
                    i as u64,
                    vec![Value::Integer(i as i64), Value::text(format!("row-{i}"))],
                )
            })
            .collect();
        let ids = manager.bulk_insert(entities).expect("bulk insert");
        manager.force_seal().expect("seal");
        ids
    }

    fn live_ids(manager: &SegmentManager) -> Vec<u64> {
        let mut ids: Vec<u64> = manager
            .query_all(|_| true)
            .into_iter()
            .map(|entity| entity.id.raw())
            .collect();
        ids.sort_unstable();
        ids
    }

    fn drain_maintenance(manager: &SegmentManager) -> usize {
        let mut ticks = 0;
        while manager.consolidation.read().is_some() || ticks == 0 {
            manager.run_maintenance().expect("maintenance");
            ticks += 1;
            assert!(ticks < 1_000, "consolidation failed to converge");
        }
        ticks
    }

    fn check_sequence_after_seal(create_successor_first: bool) {
        let manager = SegmentManager::new("users");
        let row = |id| UnifiedEntity::table_row(EntityId::new(id), "users", id, vec![]);
        let mut adopted = row(1);
        adopted.sequence_id = 999;
        manager.restore_snapshot_entity(adopted).expect("restore");
        manager.force_seal().expect("seal");
        if create_successor_first {
            manager.get_or_create_growing();
        }

        let mut changed = manager.get(EntityId::new(1)).expect("sealed row");
        changed.updated_at += 1;
        manager.update(changed).expect("change sealed row");
        manager.insert(row(2)).expect("insert after seal");
        let first = manager.reserve_sequence_range(3);
        let batch = (3..=5)
            .map(|id| {
                let mut next = row(id);
                next.sequence_id = first + (id - 3);
                next
            })
            .collect();
        manager
            .bulk_insert_preserving_sequence(batch)
            .expect("insert reserved batch");
        let sequences: Vec<_> = (1..=5)
            .map(|id| manager.get(EntityId::new(id)).expect("row").sequence_id)
            .collect();
        assert_eq!(
            manager.with_growing_read(|segment| segment.contains(EntityId::new(1))),
            Some(false),
            "the changed row must stay sealed"
        );
        assert_eq!(sequences[0], 999);
        assert!(
            sequences.windows(2).all(|pair| pair[0] < pair[1]),
            "reused a sequence after seal: {sequences:?}"
        );
        assert_eq!(&sequences[2..], &[first, first + 1, first + 2]);
    }

    #[test]
    fn sequence_after_seal_with_an_existing_successor() {
        check_sequence_after_seal(true);
    }

    #[test]
    fn sequence_after_seal_with_a_later_successor() {
        check_sequence_after_seal(false);
    }

    /// Rows 1 and 2 in one sealed segment, 3 and 4 in another, 5 in the growing one.
    fn rows_in_three_segments() -> SegmentManager {
        let manager = SegmentManager::new("users");
        for id in 1..=5 {
            let row = UnifiedEntity::table_row(EntityId::new(id), "users", id, vec![]);
            manager.insert(row).expect("insert");
            if id % 2 == 0 {
                manager.force_seal().expect("seal");
            }
        }
        manager
    }

    #[test]
    fn a_full_read_finds_a_sealed_row_that_changes_meanwhile() {
        type Read = fn(&SegmentManager, &mut dyn FnMut(&UnifiedEntity));
        let reads: [Read; 4] = [
            |manager, visit| {
                manager.for_each_entity(|row| {
                    visit(row);
                    true
                })
            },
            |manager, visit| {
                manager.for_each_entity_zoned(&[], |row| {
                    visit(row);
                    true
                })
            },
            |manager, visit| {
                manager.for_each_entity_with_metadata(|row, _| {
                    visit(row);
                    true
                })
            },
            |manager, visit| {
                manager.for_each_entity_in_id_order(|row| {
                    visit(row);
                    true
                })
            },
        ];
        for read in reads {
            for change in ["stamp", "metadata"] {
                let manager = rows_in_three_segments();
                let mut seen = Vec::new();
                read(&manager, &mut |row| {
                    // The read has passed the growing segment by now.
                    if row.id.raw() == 1 {
                        std::thread::scope(|scope| {
                            scope.spawn(|| {
                                let id = EntityId::new(4);
                                if change == "stamp" {
                                    let mut row = manager.get(id).expect("row 4");
                                    row.set_xmax(9);
                                    manager.update(row).expect("update");
                                } else {
                                    let mut metadata = Metadata::new();
                                    metadata
                                        .set("note", super::super::metadata::MetadataValue::Int(1));
                                    manager.set_metadata(id, metadata).expect("metadata");
                                }
                            });
                        });
                    }
                    seen.push(row.id.raw());
                });
                seen.sort_unstable();
                assert_eq!(seen, [1, 2, 3, 4, 5], "{change}");
                assert_eq!(manager.count(), 5);
                let row = manager.get(EntityId::new(4)).expect("row 4");
                assert_eq!(row.xmax, if change == "stamp" { 9 } else { 0 });
                let metadata = manager.get_metadata(EntityId::new(4));
                assert_eq!(
                    metadata.is_some_and(|metadata| metadata.has("note")),
                    change == "metadata"
                );
            }
        }
    }

    #[test]
    fn a_full_read_visits_a_segment_once_that_is_sealed_meanwhile() {
        let manager = rows_in_three_segments();
        let mut sealed = manager.sealed.write();
        let (started, first_row) = std::sync::mpsc::channel();
        std::thread::scope(|scope| {
            let reader = scope.spawn(|| {
                let mut seen = Vec::new();
                manager.for_each_entity(|row| {
                    let _ = started.send(());
                    seen.push(row.id.raw());
                    true
                });
                seen
            });
            // A read that looks at one list after the other has seen row 5 now
            // and waits for the second list, where it would find it again.
            if first_row
                .recv_timeout(std::time::Duration::from_millis(500))
                .is_ok()
            {
                sealed.push(manager.growing.write().take().expect("growing segment"));
            }
            drop(sealed);
            let mut seen = reader.join().expect("reader");
            seen.sort_unstable();
            assert_eq!(seen, [1, 2, 3, 4, 5]);
        });
    }

    #[test]
    fn a_merge_keeps_what_changes_in_its_sources_meanwhile() {
        // Without tracking a source only tells that something has changed.
        for track_checkpoint_mutations in [true, false] {
            let manager = SegmentManager::with_config(
                "users",
                ManagerConfig {
                    max_sealed_segments: 1,
                    consolidation_entities_per_tick: 6,
                    track_checkpoint_mutations,
                    ..Default::default()
                },
            );
            let mut ids = seal_bulk_segment(&manager, 5);
            ids.extend(seal_bulk_segment(&manager, 5));
            manager.run_maintenance().expect("first tick");
            assert_eq!(manager.consolidation_progress(), Some(6));

            // Copied already: 0 to 5. Still to copy: 6 to 9.
            for position in [1, 8] {
                let mut row = manager.get(ids[position]).expect("row");
                row.set_xmax(9);
                manager.update(row).expect("stamp");
                let mut row = manager.get(ids[position + 1]).expect("row");
                row.data = EntityData::Row(RowData::new(vec![Value::Integer(-1)]));
                let mut metadata = Metadata::new();
                metadata.set("note", super::super::metadata::MetadataValue::Int(1));
                manager
                    .update_with_metadata(row, Some(&metadata))
                    .expect("replace");
            }
            assert!(manager.delete(ids[3]).expect("delete"));
            assert!(manager.delete(ids[7]).expect("delete"));
            let state = || {
                let mut rows: Vec<_> = manager
                    .query_all(|_| true)
                    .into_iter()
                    .map(|row| {
                        let note = manager
                            .get_metadata(row.id)
                            .is_some_and(|metadata| metadata.has("note"));
                        (row.id.raw(), row.xmax, row.data, note)
                    })
                    .collect();
                rows.sort_unstable_by_key(|row| row.0);
                rows
            };
            let before = state();
            assert_eq!(before.len(), 8);
            assert_eq!(before.iter().filter(|row| row.1 == 9).count(), 2);
            assert_eq!(before.iter().filter(|row| row.3).count(), 2);

            drain_maintenance(&manager);
            assert_eq!(manager.stats().consolidation.runs_completed, 1);
            assert_eq!(state(), before, "tracking: {track_checkpoint_mutations}");
            assert_eq!(manager.count(), 8);
        }
    }

    #[test]
    fn graph_batches_bound_payloads_and_hydrate_current_entities_after_sealing() {
        let manager = SegmentManager::new("graph");
        let node =
            |id| UnifiedEntity::graph_node(EntityId::new(id), "graph", "node", HashMap::new());
        manager
            .bulk_insert((1..=1024).map(node).collect())
            .expect("nodes");
        let mut hidden = node(1025);
        hidden.set_xmax(5);
        manager.insert(hidden).expect("hidden version");
        manager
            .insert(UnifiedEntity::vector(EntityId::new(1026), "graph", vec![]))
            .expect("mixed kind");
        let mut work = 0;
        let mut delivered = 0;
        assert!(!manager.scan_graph_batches(
            None,
            GraphEntityKind::Node,
            || {
                work += 1;
                work < 100
            },
            |batch| {
                delivered += batch.len();
                true
            }
        ));
        assert_eq!(delivered, 0, "cancelled partial batch must not escape");
        let mut seen = Vec::new();
        assert!(manager.scan_graph_batches(None, GraphEntityKind::Node, || true, |batch| {
            assert!(batch.len() <= super::super::segment::SCAN_BATCH_SIZE);
            assert!(manager.growing.try_write().is_some(), "no topology guard");
            assert!(manager.sealed.try_write().is_some(), "no sealed guard");
            if seen.is_empty() {
                manager.force_seal().expect("seal during delivery");
                manager.insert(node(2000)).expect("append beyond captured boundary");
                let mut updated = node(900);
                if let EntityKind::GraphNode(node) = &mut updated.kind {
                    node.label = "updated".into();
                }
                manager.update(updated).expect("update unread candidate");
            }
            for entity in batch {
                if entity.id.raw() == 900 {
                    assert!(matches!(&entity.kind, EntityKind::GraphNode(node) if node.label == "updated"));
                }
                seen.push(entity.id.raw());
            }
            true
        }));
        assert_eq!(seen, (1..=1024).collect::<Vec<_>>());
    }

    #[test]
    fn graph_index_batches_pin_sources_and_hydrate_current_after_consolidation() {
        let manager = consolidating_manager(CONSOLIDATION_ENTITIES_PER_TICK);
        let ids = manager
            .bulk_insert(
                (1..=1024)
                    .map(|id| {
                        UnifiedEntity::graph_edge(
                            EntityId::new(id),
                            "step",
                            "2000",
                            "3000",
                            1.0,
                            HashMap::new(),
                        )
                    })
                    .collect(),
            )
            .expect("edges");
        manager.force_seal().expect("seal");
        for id in ids.iter().take(300) {
            manager.delete(*id).expect("fragment source");
        }
        let source = Arc::downgrade(&manager.sealed.read()[0]);
        let mut seen = Vec::new();
        let mut changed = false;
        let mut metadata_bytes = 0;
        assert!(manager.visit_graph_index_batches(GraphEntityKind::Edge, &[EntityId::new(2000)],
            || true,
            |bytes| { metadata_bytes += bytes; Ok::<_, ()>(()) },
            |batch| {
                assert!(batch.len() <= super::super::segment::SCAN_BATCH_SIZE);
                assert!(manager.growing.try_write().is_some(), "no growing topology guard");
                assert!(manager.sealed.try_write().is_some(), "no sealed topology guard");
                assert!(source.upgrade().expect("source pinned").try_write().is_some(), "no source guard");
                if !changed {
                    changed = true;
                    drain_maintenance(&manager);
                    assert!(manager.stats().consolidation.runs_completed > 0);
                    assert!(source.upgrade().is_some(), "retired cursor source remains pinned");
                    let mut updated = manager.get(EntityId::new(1024)).expect("future edge");
                    if let EntityKind::GraphEdge(edge) = &mut updated.kind { edge.weight = 2000; }
                    manager.update(updated).expect("update authoritative merged copy");
                }
                for id in batch {
                    let entity = manager.get(*id).expect("hydrate current manager");
                    if id.raw() == 1024 {
                        assert!(matches!(&entity.kind, EntityKind::GraphEdge(edge) if edge.weight == 2000));
                    }
                    seen.push(id.raw());
                }
                Ok(true)
            }).expect("cursor"));
        assert_eq!(seen, (301..=1024).collect::<Vec<_>>());
        assert!(
            source.upgrade().is_none(),
            "finished cursor releases retired source"
        );
        assert!(
            metadata_bytes < 4096,
            "fixed ID buffer plus source handles: {metadata_bytes}"
        );
    }

    #[test]
    fn graph_index_batches_propagate_admission_and_cancel_before_partial_delivery() {
        let manager = SegmentManager::new("graph");
        manager
            .bulk_insert(
                (1..=1024)
                    .map(|id| {
                        UnifiedEntity::graph_edge(
                            EntityId::new(id),
                            "step",
                            "2000",
                            "3000",
                            1.0,
                            HashMap::new(),
                        )
                    })
                    .collect(),
            )
            .expect("edges");
        let mut delivered = 0;
        let denied = manager.visit_graph_index_batches(
            GraphEntityKind::Edge,
            &[EntityId::new(2000)],
            || true,
            |_| Err("out of memory"),
            |ids| {
                delivered += ids.len();
                Ok(true)
            },
        );
        assert_eq!(denied, Err("out of memory"));
        assert_eq!(delivered, 0);
        let mut work = 0;
        assert!(!manager
            .visit_graph_index_batches(
                GraphEntityKind::Edge,
                &[EntityId::new(2000)],
                || {
                    work += 1;
                    work < 100
                },
                |_| Ok::<_, ()>(()),
                |ids| {
                    delivered += ids.len();
                    Ok(true)
                }
            )
            .expect("cancelled cursor"));
        assert_eq!(
            delivered, 0,
            "cancelled partial batch cannot reach consumer"
        );
        assert!(!manager
            .visit_graph_index_batches(
                GraphEntityKind::Edge,
                &[EntityId::new(2000)],
                || true,
                |_| Ok::<_, ()>(()),
                |ids| {
                    delivered += ids.len();
                    Ok(false)
                }
            )
            .expect("consumer stop"));
        assert_eq!(delivered, super::super::segment::SCAN_BATCH_SIZE);
    }

    #[test]
    fn retained_memory_tracks_two_readers_until_the_last_cursor_finishes() {
        let manager = consolidating_manager(CONSOLIDATION_ENTITIES_PER_TICK);
        let ids = seal_bulk_segment(&manager, 100);
        for id in ids.iter().take(40) {
            manager.delete(*id).expect("delete before scan");
        }
        let source_bytes = manager.resident_bytes();
        let source = Arc::downgrade(&manager.sealed.read()[0]);
        std::thread::scope(|scope| {
            let (ready, waiting) = std::sync::mpsc::channel();
            let (release_first, first_wait) = std::sync::mpsc::channel();
            let (release_last, last_wait) = std::sync::mpsc::channel();
            let reader = |resume: std::sync::mpsc::Receiver<()>,
                          ready: std::sync::mpsc::Sender<()>| {
                assert!(manager.scan_batches(
                    None,
                    || true,
                    |_| {
                        ready.send(()).expect("signal captured cursor");
                        let _ = resume.recv();
                        true
                    }
                ));
            };
            let ready_first = ready.clone();
            let first = scope.spawn(move || reader(first_wait, ready_first));
            let last = scope.spawn(move || reader(last_wait, ready));
            for _ in 0..2 {
                waiting
                    .recv_timeout(std::time::Duration::from_secs(10))
                    .expect("reader ready");
            }
            drain_maintenance(&manager);
            assert!(
                source.upgrade().is_some(),
                "both cursors pin the retired source"
            );
            let active_bytes = manager.sealed.read()[0].read().resident_bytes();
            let held = manager.resident_bytes();
            assert!(
                held >= active_bytes + source_bytes,
                "retired source remains resident"
            );
            release_first.send(()).expect("release first reader");
            first.join().expect("first reader");
            assert_eq!(
                manager.resident_bytes(),
                held,
                "one reader still pins the source"
            );
            release_last.send(()).expect("release last reader");
            last.join().expect("last reader");
            assert!(
                source.upgrade().is_none(),
                "accounting must not retain payloads"
            );
            assert_eq!(held - manager.resident_bytes(), source_bytes);
            assert_eq!(
                manager.stats().total_memory_bytes as u64,
                manager.resident_bytes()
            );
        });
    }

    #[test]
    fn physical_cursor_tracks_individual_and_mixed_insertions() {
        for mode in 0..3 {
            let manager = SegmentManager::new("physical_rows");
            let row = |id| {
                UnifiedEntity::table_row(
                    EntityId::new(id),
                    "physical_rows",
                    id,
                    vec![Value::Integer(id as i64)],
                )
            };
            match mode {
                0 => {
                    for id in [10, 30, 20] {
                        manager.insert(row(id)).expect("individual row");
                    }
                }
                1 => {
                    manager.insert(row(10)).expect("individual prefix");
                    manager
                        .bulk_insert(vec![row(30), row(31)])
                        .expect("batch suffix");
                }
                _ => {
                    manager
                        .bulk_insert(vec![row(30), row(31)])
                        .expect("batch prefix");
                    manager.insert(row(10)).expect("individual suffix");
                }
            }
            let mut cursor = manager.physical_scan_cursor();
            let mut ids = Vec::new();
            for _ in 0..32 {
                if cursor.finished() {
                    break;
                }
                let mut work = 1;
                let batch = manager.physical_scan_batch(&mut cursor, &mut work);
                assert!(batch.len() <= 1);
                ids.extend(batch.into_iter().map(|id| id.raw()));
            }
            assert!(cursor.finished());
            ids.sort_unstable();
            assert_eq!(
                ids,
                if mode == 0 {
                    vec![10, 20, 30]
                } else {
                    vec![10, 30, 31]
                },
                "mode={mode}"
            );
        }
    }

    /// VACUUM moves the rows of a segment. A query that reads it in batches
    /// must still see every row once.
    #[test]
    fn a_scan_keeps_its_rows_while_vacuum_compacts() {
        for sealed in [false, true] {
            let manager = SegmentManager::new("users");
            let row = |id| UnifiedEntity::table_row(EntityId::new(id), "users", id, Vec::new());
            manager
                .bulk_insert((1..=2_000).map(row).collect())
                .expect("rows");
            if sealed {
                manager.seal_current().expect("seal");
            }
            let mut maintenance = manager.physical_scan_cursor();
            let mut found = Vec::new();
            let (mut batches, mut left) = (0, 0);
            let complete = manager.scan_batches_where(
                |_| true,
                || true,
                |batch| {
                    found.extend(batch.iter().map(|row| row.id.raw()));
                    batches += 1;
                    if batches == 1 {
                        for id in 1..=100 {
                            manager.delete(EntityId::new(id)).expect("delete");
                        }
                        left = manager.compact_resident_tombstones(false);
                    }
                    true
                },
            );
            assert!(complete && batches > 1, "sealed={sealed}");
            assert_eq!(found, (1..=2_000).collect::<Vec<_>>(), "sealed={sealed}");
            assert_eq!(left, 1, "sealed={sealed}");

            // Without the query its memory comes back. A maintenance cursor
            // doesn't keep it and still finds every row.
            let before = manager.resident_bytes();
            assert!(manager.has_deleted_rows());
            assert_eq!(manager.compact_resident_tombstones(false), 0);
            assert!(!manager.has_deleted_rows());
            assert!(manager.resident_bytes() < before, "sealed={sealed}");
            let mut left = HashSet::new();
            while !maintenance.finished() {
                left.extend(manager.physical_scan_batch(&mut maintenance, &mut 10_000));
            }
            assert_eq!(left.len(), 1_900, "sealed={sealed}");
        }
    }

    /// While VACUUM waits for a long search, others write and read.
    #[test]
    fn a_waiting_vacuum_holds_nobody_up() {
        let manager = SegmentManager::new("users");
        let row = |id| UnifiedEntity::table_row(EntityId::new(id), "users", id, Vec::new());
        manager
            .bulk_insert((1..=2_000).map(row).collect())
            .expect("rows");
        manager.seal_current().expect("seal");
        manager
            .bulk_insert((2_001..=4_000).map(row).collect())
            .expect("rows");
        manager
            .delete_batch(&[1, 2_001].map(EntityId::new))
            .expect("delete");
        let mut batches = 0;
        std::thread::scope(|scope| {
            let mut vacuum = None;
            manager.scan_batches_where(
                |_| true,
                || true,
                |_| {
                    batches += 1;
                    if batches > 1 {
                        return true;
                    }
                    let waiting = vacuum.insert(scope.spawn(|| {
                        let wait = std::time::Duration::from_secs(600);
                        manager.compact_resident_tombstones_within(wait, false)
                    }));
                    for id in 5_000..5_100 {
                        manager.insert(row(id)).expect("insert");
                        let old = EntityId::new(id - 2_990);
                        assert!(manager.delete(old).expect("delete"));
                        assert!(manager.get(EntityId::new(id)).is_some());
                        std::thread::sleep(std::time::Duration::from_millis(1));
                    }
                    assert!(!waiting.is_finished(), "VACUUM waits for the search");
                    true
                },
            );
            let vacuum = vacuum.expect("one batch at least");
            assert_eq!(vacuum.join().expect("VACUUM"), 0);
        });
        assert!(!manager.has_deleted_rows());
        assert_eq!(manager.count(), 4_000 - 2);
    }

    /// The background cleanup keeps its position from one round to the next and
    /// doesn't keep the segment. VACUUM may leave fewer rows than it passed.
    #[test]
    fn a_cleanup_goes_on_after_vacuum_removed_rows() {
        for sealed in [false, true] {
            let manager = SegmentManager::new("users");
            let row = |id| UnifiedEntity::table_row(EntityId::new(id), "users", id, Vec::new());
            manager
                .bulk_insert((1..=4_000).map(row).collect())
                .expect("rows");
            if sealed {
                manager.seal_current().expect("seal");
            }
            let mut cleanup = manager.physical_scan_cursor();
            let mut passed = 0;
            while passed < 3_000 {
                passed += manager.physical_scan_batch(&mut cleanup, &mut 1_000).len();
            }
            let deleted: Vec<_> = (1..=3_500).map(EntityId::new).collect();
            manager.delete_batch(&deleted).expect("delete");
            manager.compact_resident_tombstones(false);

            let mut left = HashSet::new();
            while !cleanup.finished() {
                left.extend(manager.physical_scan_batch(&mut cleanup, &mut 1_000));
            }
            let kept: HashSet<_> = (3_501..=4_000).map(EntityId::new).collect();
            assert_eq!(left, kept, "sealed={sealed}");
        }
    }

    /// A start restores rows one by one, a little out of order. They must not
    /// need more memory than in the server that was stopped.
    #[test]
    fn restored_and_deleted_rows_give_back_memory() {
        let mut config = ManagerConfig::default();
        config.segment_config.max_entities = 4_000;
        let manager = SegmentManager::with_config("users", config);
        let row = |id| UnifiedEntity::table_row(EntityId::new(id), "users", id, Vec::new());
        let ids = || (2..=8_001).filter(|id| id % 1_000 != 0).map(|id| id ^ 1);
        for id in ids() {
            manager.restore_snapshot_entity(row(id)).expect("restore");
        }
        assert_eq!(manager.sealed.read().len(), 1);
        assert!(manager.sealed.read()[0].read().all_rows_flat());
        let mut seen = 0;
        manager.for_each_entity(|_| {
            seen += 1;
            true
        });
        assert_eq!(seen, ids().count());
        for id in ids() {
            let found = manager.get_with(EntityId::new(id), |row| row.id.raw());
            assert_eq!(found, Some(id));
        }
        assert!(manager.get(EntityId::new(2_001)).is_none());

        let deleted: Vec<_> = ids().take(1_500).map(EntityId::new).collect();
        manager.delete_batch(&deleted).expect("delete");
        let before = manager.resident_bytes();
        manager.free_replayed_deletes();
        assert!(manager.resident_bytes() < before);
        assert_eq!(manager.count(), ids().count() - deleted.len());
        assert!(manager.get(deleted[0]).is_none());
        let kept = EntityId::new(ids().nth(1_500).expect("row"));
        assert!(manager.get(kept).is_some());
    }

    /// `VACUUM` at the memory limit has no room for a hash map next to the
    /// rows it keeps, however the deleted rows are spread.
    #[test]
    fn vacuum_keeps_rows_flat_after_deletes_all_over_a_table() {
        let mut config = ManagerConfig::default();
        config.segment_config.max_entities = 4_000;
        let manager = SegmentManager::with_config("users", config);
        let row = |id| UnifiedEntity::table_row(EntityId::new(id), "users", id, Vec::new());
        for first in (1..=6_000).step_by(500) {
            let rows = (first..first + 500).map(row).collect();
            manager.bulk_insert(rows).expect("insert");
        }
        let deleted: Vec<_> = (1..=6_000)
            .filter(|id| id % 2 == 0)
            .map(EntityId::new)
            .collect();
        manager.delete_batch(&deleted).expect("delete");
        assert_eq!(manager.compact_resident_tombstones(false), 0);

        let (growing, sealed) = manager.segments_at_once();
        for segment in growing.iter().chain(sealed.iter()) {
            assert!(segment.read().all_rows_flat());
        }
        drop((growing, sealed));
        for id in 1..=6_000 {
            let found = manager.get_with(EntityId::new(id), |row| row.id.raw());
            assert_eq!(found, (id % 2 == 1).then_some(id));
        }

        // The next rows find their place too.
        for id in [6_001, 6_002, 6_010] {
            manager.insert(row(id)).expect("insert");
        }
        manager
            .bulk_insert((6_020..6_030).map(row).collect())
            .expect("insert");
        let mut seen = Vec::new();
        manager.for_each_entity(|row| {
            seen.push(row.id.raw());
            true
        });
        seen.sort_unstable();
        let kept = (1..=6_000).filter(|id| id % 2 == 1);
        let wanted: Vec<u64> = kept
            .chain([6_001, 6_002, 6_010])
            .chain(6_020..6_030)
            .collect();
        assert_eq!(seen, wanted);
        assert!(manager.get(EntityId::new(6_010)).is_some());
        assert!(manager.get(EntityId::new(6_025)).is_some());
    }

    /// Eight writers with batches: no segment gets much larger than its limit,
    /// and no write fails because another writer sealed the segment.
    #[test]
    fn batches_seal_a_full_segment_if_rows_stay_in_memory() {
        let row = |id: u64| {
            let columns = vec![Value::Integer(id as i64)];
            UnifiedEntity::table_row(EntityId::new(id), "users", id, columns)
        };
        let new = |seal_between_batches| {
            let mut config = ManagerConfig {
                seal_between_batches,
                ..ManagerConfig::default()
            };
            config.segment_config.max_entities = 500;
            SegmentManager::with_config("users", config)
        };

        let manager = new(true);
        std::thread::scope(|scope| {
            for writer in 0..8 {
                let manager = &manager;
                scope.spawn(move || {
                    for batch in 0..100 {
                        let first = writer * 100_000 + batch * 21 + 1;
                        let rows = (first..first + 20).map(row).collect();
                        manager.bulk_insert(rows).expect("batch");
                        manager.insert(row(first + 20)).expect("row");
                    }
                });
            }
        });
        assert_eq!(manager.count(), 8 * 2_100);
        assert_eq!(live_ids(&manager).len(), 8 * 2_100);
        let (growing, sealed) = manager.segments_at_once();
        assert!(sealed.len() >= 30, "{} segments", sealed.len());
        for segment in growing.iter().chain(sealed.iter()) {
            assert!(segment.read().live_entity_count() < 500 + 20);
        }

        let manager = new(false);
        for first in [1, 1_001, 2_001] {
            let rows = (first..first + 600).map(row).collect();
            manager.bulk_insert(rows).expect("batch");
        }
        assert_eq!(
            manager.stats().sealed_count,
            0,
            "only where it is asked for"
        );
    }

    fn growing_tombstones_fixture() -> SegmentManager {
        let manager = consolidating_manager(1);
        let ids = manager
            .bulk_insert(
                (0..64)
                    .map(|id| {
                        UnifiedEntity::table_row(
                            manager.next_entity_id(),
                            "users",
                            id,
                            vec![Value::Blob(vec![7; 2048])],
                        )
                    })
                    .collect(),
            )
            .expect("growing rows");
        for id in ids.iter().take(48) {
            manager.delete(*id).expect("physical tombstone");
        }
        assert_eq!(manager.stats().sealed_count, 0);
        manager
    }

    #[test]
    fn pressure_consolidation_reclaims_unsealed_tombstones() {
        let manager = growing_tombstones_fixture();
        let before = manager.resident_bytes();
        assert!(manager.reclaimable_bytes() > 0);
        assert!(manager.pressure_consolidation_tick());
        drain_maintenance(&manager);
        assert_eq!(live_ids(&manager), (49..=64).collect::<Vec<_>>());
        assert!(manager.resident_bytes() < before);
        assert_eq!(manager.stats().consolidation.tombstones_reclaimed, 48);
    }

    #[test]
    fn pressure_consolidation_preserves_pinned_growing_source_accounting() {
        let manager = growing_tombstones_fixture();
        let source = Arc::clone(manager.growing.read().as_ref().expect("growing source"));
        let weak = Arc::downgrade(&source);
        assert!(manager.pressure_consolidation_tick());
        drain_maintenance(&manager);
        assert_eq!(live_ids(&manager), (49..=64).collect::<Vec<_>>());
        let source_bytes = source.read().resident_bytes();
        let held = manager.resident_bytes();
        assert!(held >= source_bytes);
        drop(source);
        assert!(weak.upgrade().is_none());
        assert_eq!(held - manager.resident_bytes(), source_bytes);
    }

    #[test]
    fn pressure_consolidation_keeps_clean_and_disabled_growing_sources_open() {
        let clean = consolidating_manager(1);
        clean
            .insert(UnifiedEntity::table_row(
                clean.next_entity_id(),
                "users",
                1,
                vec![Value::Integer(1)],
            ))
            .expect("clean row");
        assert!(!clean.pressure_consolidation_tick());
        assert_eq!(clean.stats().sealed_count, 0);
        let mut disabled = growing_tombstones_fixture();
        disabled.config.enable_consolidation = false;
        assert!(!disabled.pressure_consolidation_tick());
        assert_eq!(disabled.stats().sealed_count, 0);
        assert_eq!(live_ids(&disabled), (49..=64).collect::<Vec<_>>());
    }

    #[test]
    fn retained_memory_includes_an_inflight_consolidation_copy() {
        let manager = consolidating_manager(1);
        let ids = seal_bulk_segment(&manager, 100);
        for id in ids.iter().take(40) {
            manager.delete(*id).expect("delete");
        }
        let before = manager.resident_bytes();
        assert!(manager.pressure_consolidation_tick());
        let copied = manager
            .consolidation
            .read()
            .as_ref()
            .expect("paced merge")
            .merged
            .resident_bytes();
        assert!(copied > 0);
        assert!(
            manager.resident_bytes() >= before + copied,
            "unpublished copy consumes memory"
        );
        drain_maintenance(&manager);
        assert!(
            manager.resident_bytes() < before,
            "completed merge releases the old storage"
        );
    }

    #[test]
    fn delete_heavy_workload_reclaims_tombstoned_memory_and_counts_it() {
        let manager = consolidating_manager(CONSOLIDATION_ENTITIES_PER_TICK);
        let ids = seal_bulk_segment(&manager, 100);

        let bytes_before_delete = manager.resident_bytes();

        // 40% tombstones — past CONSOLIDATION_TOMBSTONE_RATIO.
        for id in ids.iter().take(40) {
            assert!(manager.delete(*id).expect("delete"));
        }

        // Tombstones cost memory: the payload stays resident in flat storage
        // and the tombstone set grows.
        let bytes_with_tombstones = manager.resident_bytes();
        assert!(bytes_with_tombstones > bytes_before_delete);

        let survivors = live_ids(&manager);
        assert_eq!(survivors.len(), 60);

        drain_maintenance(&manager);

        let stats = manager.stats();
        assert_eq!(stats.consolidation.runs_started, 1);
        assert_eq!(stats.consolidation.runs_completed, 1);
        assert_eq!(stats.consolidation.segments_merged, 1);
        assert_eq!(stats.consolidation.tombstones_reclaimed, 40);
        assert!(stats.consolidation.bytes_reclaimed > 0);

        // The reclaimed memory is at least the tombstoned entities' share.
        let bytes_after = manager.resident_bytes();
        assert!(
            bytes_after <= bytes_before_delete,
            "consolidation must return the tombstones' memory: {bytes_after} > {bytes_before_delete}"
        );
        assert_eq!(
            bytes_with_tombstones - bytes_after,
            stats.consolidation.bytes_reclaimed
        );
        assert_eq!(stats.total_memory_bytes, bytes_after as usize);

        assert_eq!(live_ids(&manager), survivors);
        assert_eq!(manager.sealed.read().len(), 1);
        assert_eq!(manager.sealed.read()[0].read().tombstone_count(), 0);
    }

    #[test]
    fn query_results_are_identical_before_during_and_after_consolidation() {
        let manager = consolidating_manager(3);
        let ids = seal_bulk_segment(&manager, 20);
        seal_bulk_segment(&manager, 20);
        for id in ids.iter().take(10) {
            assert!(manager.delete(*id).expect("delete"));
        }

        let before = live_ids(&manager);
        let survivor = *ids.last().expect("at least one row");
        let tombstoned = ids[0];

        // Every mid-tick observation matches the pre-consolidation snapshot:
        // point reads, full scans, and the kind index (rebuilt by the merge).
        let mut mid_tick_observations = 0;
        while manager.consolidation.read().is_some() || mid_tick_observations == 0 {
            manager.run_maintenance().expect("maintenance");
            assert_eq!(live_ids(&manager), before);
            assert!(manager.get(survivor).is_some());
            assert!(manager.get(tombstoned).is_none());
            assert_eq!(manager.get_by_kind("table").len(), before.len());
            mid_tick_observations += 1;
            assert!(mid_tick_observations < 1_000);
        }

        assert!(
            mid_tick_observations > 2,
            "expected the run to span several ticks, saw {mid_tick_observations}"
        );
        assert_eq!(live_ids(&manager), before);
        assert!(manager.get(survivor).is_some());
        assert!(manager.get(tombstoned).is_none());
        assert_eq!(manager.get_by_kind("table").len(), before.len());
    }

    #[test]
    fn get_by_kind_reaches_sealed_segments() {
        let manager = consolidating_manager(CONSOLIDATION_ENTITIES_PER_TICK);
        let ids = seal_bulk_segment(&manager, 5);
        assert!(manager.delete(ids[0]).expect("delete"));

        // The sealed list is walked through the segment read guard; the
        // `Arc<RwLock<GrowingSegment>>` impl of `iter_kind` cannot hand out
        // references across the lock and yields nothing.
        assert_eq!(manager.get_by_kind("table").len(), 4);
        assert_eq!(manager.get_by_kind("vector").len(), 0);
    }

    #[test]
    fn consolidation_is_paced_by_the_per_tick_entity_bound() {
        const PER_TICK: usize = 4;
        let manager = consolidating_manager(PER_TICK);
        let ids = seal_bulk_segment(&manager, 60);
        for id in ids.iter().take(30) {
            assert!(manager.delete(*id).expect("delete"));
        }

        // First tick opens the run and copies exactly one bound's worth.
        manager.run_maintenance().expect("maintenance");
        assert_eq!(manager.consolidation_progress(), Some(PER_TICK as u64));

        // Each subsequent tick advances by no more than the bound, and the run
        // is still in flight — it never completes in one unbounded pass.
        let mut previous = PER_TICK as u64;
        let mut ticks = 1;
        while let Some(copied) = manager.consolidation_progress() {
            assert!(
                copied - previous <= PER_TICK as u64,
                "tick copied {} entities, bound is {PER_TICK}",
                copied - previous
            );
            previous = copied;
            manager.run_maintenance().expect("maintenance");
            ticks += 1;
            assert!(ticks < 100);
        }

        // 30 survivors at 4 per tick: the run cannot have finished before the
        // eighth tick.
        assert!(ticks >= 8, "consolidation completed in only {ticks} ticks");
        assert_eq!(manager.stats().consolidation.runs_completed, 1);
        assert_eq!(live_ids(&manager).len(), 30);
    }

    #[test]
    fn sealed_segment_count_above_the_limit_triggers_a_merge() {
        let manager = SegmentManager::with_config(
            "test",
            ManagerConfig {
                max_sealed_segments: 3,
                ..Default::default()
            },
        );
        for _ in 0..4 {
            seal_bulk_segment(&manager, 5);
        }
        assert_eq!(manager.sealed.read().len(), 4);

        let before = live_ids(&manager);
        drain_maintenance(&manager);

        // The knob finally does what it claimed: the sealed set collapses even
        // though not a single row was deleted.
        assert_eq!(manager.sealed.read().len(), 1);
        assert_eq!(manager.stats().consolidation.segments_merged, 4);
        assert_eq!(manager.stats().consolidation.tombstones_reclaimed, 0);
        assert_eq!(live_ids(&manager), before);
    }

    #[test]
    fn no_journal_is_read_when_one_of_them_does_not_reach_back() {
        use crate::storage::segment::{CHECKPOINT_JOURNALS_READ, CHECKPOINT_MUTATIONS_MAX};

        let read = || CHECKPOINT_JOURNALS_READ.with(|count| count.replace(0));
        let manager = consolidating_manager(CONSOLIDATION_ENTITIES_PER_TICK);
        let known = seal_bulk_segment(&manager, 1);
        let before = manager.checkpoint_revisions();
        // One changed row in a new segment: only its journal has to be read.
        let row = |n: u64| {
            UnifiedEntity::table_row(
                manager.next_entity_id(),
                "users",
                n,
                vec![Value::Integer(n as i64)],
            )
        };
        let new = manager.insert(row(2)).expect("insert");
        read();
        assert_eq!(
            manager.checkpoint_mutations_since(&before),
            Some(vec![new]),
            "the sealed row {known:?} did not change"
        );
        assert_eq!(read(), 1);

        // The first segment now changed more rows than its journal keeps.
        let manager = consolidating_manager(CONSOLIDATION_ENTITIES_PER_TICK);
        let first = manager.insert(row(1)).expect("insert");
        let before = manager.checkpoint_revisions();
        for n in 0..=CHECKPOINT_MUTATIONS_MAX as u64 {
            manager.insert(row(n + 2)).expect("insert");
        }
        manager.force_seal().expect("seal");
        manager.insert(row(1)).expect("insert");
        assert_eq!(manager.checkpoint_revisions().len(), 2, "{first:?}");
        read();
        assert_eq!(manager.checkpoint_mutations_since(&before), None);
        assert_eq!(read(), 0, "the growing segment was read for nothing");
    }

    /// With one and two sealed segments, each with a journal that reaches back
    /// or not: every changed row is in the answer, or there is no answer.
    #[test]
    fn a_journal_that_does_not_reach_back_always_refuses() {
        use crate::storage::segment::{CHECKPOINT_JOURNALS_READ, CHECKPOINT_MUTATIONS_MAX};
        use std::collections::BTreeSet;

        let insert = |manager: &SegmentManager, n: u64| {
            let id = manager.next_entity_id();
            let row = UnifiedEntity::table_row(id, "users", n, vec![Value::Integer(n as i64)]);
            manager.insert(row).expect("insert")
        };
        let stamp = |manager: &SegmentManager, id: EntityId, xmax: u64| {
            let mut row = manager.get(id).expect("row");
            row.set_xmax(xmax);
            manager.update(row).expect("update");
        };
        for exhausted in [
            &[false][..],
            &[true],
            &[false, false],
            &[true, false],
            &[false, true],
            &[true, true],
        ] {
            let manager = consolidating_manager(CONSOLIDATION_ENTITIES_PER_TICK);
            let (mut before, mut sealed) = (Vec::new(), Vec::new());
            for &exhausted in exhausted {
                let ids: Vec<_> = (0..4).map(|n| insert(&manager, n)).collect();
                // The growing segment is the first one.
                before.push(manager.checkpoint_revisions()[0]);
                if exhausted {
                    for n in 0..=CHECKPOINT_MUTATIONS_MAX as u64 {
                        insert(&manager, n);
                    }
                }
                manager.force_seal().expect("seal");
                sealed.push(ids);
            }
            let refused = exhausted.contains(&true);
            let mut changed = BTreeSet::new();
            let check = |changed: &BTreeSet<EntityId>, what: &str| {
                CHECKPOINT_JOURNALS_READ.with(|count| count.set(0));
                let answer = manager.checkpoint_mutations_since(&before);
                let expected = (!refused).then(|| changed.iter().copied().collect::<Vec<_>>());
                assert_eq!(answer, expected, "{exhausted:?}, {what}");
                if refused {
                    let read = CHECKPOINT_JOURNALS_READ.with(|count| count.get());
                    assert_eq!(read, 0, "{exhausted:?}, {what}: read for nothing");
                }
            };
            check(&changed, "nothing changed");
            for ids in &sealed {
                stamp(&manager, ids[0], 7);
                changed.insert(ids[0]);
                check(&changed, "a row is changed");
                assert!(manager.delete(ids[1]).expect("delete"));
                changed.insert(ids[1]);
                check(&changed, "a row is deleted");
                stamp(&manager, ids[2], 8);
                stamp(&manager, ids[2], 0);
                changed.insert(ids[2]);
                check(&changed, "a delete is rolled back");
            }
            changed.insert(insert(&manager, 5));
            check(&changed, "a row is inserted");
            let rolled_back = insert(&manager, 6);
            assert!(manager.delete(rolled_back).expect("delete"));
            changed.insert(rolled_back);
            check(&changed, "an insert is rolled back");
        }
    }

    #[test]
    fn a_clean_sealed_set_below_the_limit_is_never_consolidated() {
        let manager = consolidating_manager(CONSOLIDATION_ENTITIES_PER_TICK);
        seal_bulk_segment(&manager, 10);
        seal_bulk_segment(&manager, 10);

        for _ in 0..5 {
            manager.run_maintenance().expect("maintenance");
        }

        assert_eq!(manager.stats().consolidation.runs_started, 0);
        assert_eq!(manager.sealed.read().len(), 2);
    }

    #[test]
    fn concurrent_readers_never_observe_a_missing_or_duplicated_entity() {
        use std::sync::atomic::AtomicBool;

        let manager = Arc::new(consolidating_manager(2));
        let ids = seal_bulk_segment(&manager, 40);
        seal_bulk_segment(&manager, 40);
        for id in ids.iter().take(20) {
            assert!(manager.delete(*id).expect("delete"));
        }

        let expected = live_ids(&manager);
        let stop = Arc::new(AtomicBool::new(false));

        let readers: Vec<_> = (0..4)
            .map(|_| {
                let manager = Arc::clone(&manager);
                let stop = Arc::clone(&stop);
                let expected = expected.clone();
                std::thread::spawn(move || {
                    let mut scans = 0u64;
                    // Do-while: every reader scans at least once even when the
                    // drain finishes before this thread is first scheduled.
                    loop {
                        let mut seen: Vec<u64> = manager
                            .query_all(|_| true)
                            .into_iter()
                            .map(|entity| entity.id.raw())
                            .collect();
                        seen.sort_unstable();
                        // Sorting is not enough: a duplicated row would keep
                        // the set equal but change the length.
                        assert_eq!(seen, expected, "reader saw a torn sealed set");
                        scans += 1;
                        if stop.load(Ordering::Relaxed) {
                            break;
                        }
                    }
                    scans
                })
            })
            .collect();

        drain_maintenance(&manager);
        stop.store(true, Ordering::Relaxed);

        for reader in readers {
            let scans = reader.join().expect("reader thread");
            assert!(scans > 0, "reader never got to scan");
        }

        assert_eq!(manager.stats().consolidation.runs_completed, 1);
        assert_eq!(live_ids(&manager), expected);
    }

    #[test]
    fn a_row_deleted_mid_consolidation_is_not_resurrected_by_the_swap() {
        let manager = consolidating_manager(4);
        let ids = seal_bulk_segment(&manager, 20);
        for id in ids.iter().take(6) {
            assert!(manager.delete(*id).expect("delete"));
        }

        // Copy the first bound's worth, then delete a row we just copied.
        manager.run_maintenance().expect("maintenance");
        assert_eq!(manager.consolidation_progress(), Some(4));
        let doomed = ids[6];
        assert!(manager.delete(doomed).expect("delete"));

        let expected = live_ids(&manager);
        drain_maintenance(&manager);

        assert!(manager.get(doomed).is_none(), "deleted row came back");
        assert_eq!(live_ids(&manager), expected);
    }

    #[test]
    fn discarding_an_in_flight_consolidation_leaves_the_data_untouched() {
        let manager = consolidating_manager(3);
        let ids = seal_bulk_segment(&manager, 30);
        for id in ids.iter().take(12) {
            assert!(manager.delete(*id).expect("delete"));
        }

        let before = live_ids(&manager);
        let sealed_before: Vec<SegmentId> = manager
            .sealed
            .read()
            .iter()
            .map(|segment| segment.read().id())
            .collect();

        manager.run_maintenance().expect("maintenance");
        manager.run_maintenance().expect("maintenance");
        assert!(manager.consolidation.read().is_some());

        // A crash between ticks drops the half-built merged segment. Sealed
        // segments are the durable truth, so nothing was lost — and the run is
        // simply started over.
        *manager.consolidation.write() = None;

        assert_eq!(live_ids(&manager), before);
        let sealed_after: Vec<SegmentId> = manager
            .sealed
            .read()
            .iter()
            .map(|segment| segment.read().id())
            .collect();
        assert_eq!(sealed_after, sealed_before);
        assert_eq!(manager.stats().consolidation.runs_completed, 0);

        drain_maintenance(&manager);
        assert_eq!(live_ids(&manager), before);
        assert_eq!(manager.stats().consolidation.runs_completed, 1);
    }

    #[test]
    fn consolidation_preserves_entity_payload_metadata_and_sequence() {
        let manager = consolidating_manager(CONSOLIDATION_ENTITIES_PER_TICK);

        let entities: Vec<UnifiedEntity> = (0..10)
            .map(|i| {
                UnifiedEntity::table_row(
                    manager.next_entity_id(),
                    "users",
                    i as u64,
                    vec![Value::Integer(i as i64)],
                )
            })
            .collect();
        let ids = manager.bulk_insert(entities).expect("bulk insert");

        let mut meta = Metadata::new();
        meta.set(
            "os",
            super::super::metadata::MetadataValue::String("linux".to_string()),
        );
        manager.set_metadata(ids[9], meta).expect("set metadata");
        manager.force_seal().expect("seal");

        assert!(manager.delete(ids[0]).expect("delete"));
        assert!(manager.delete(ids[1]).expect("delete"));
        assert!(manager.delete(ids[2]).expect("delete"));

        let before: Vec<UnifiedEntity> = {
            let mut entities = manager.query_all(|_| true);
            entities.sort_by_key(|entity| entity.id.raw());
            entities
        };

        drain_maintenance(&manager);

        let after: Vec<UnifiedEntity> = {
            let mut entities = manager.query_all(|_| true);
            entities.sort_by_key(|entity| entity.id.raw());
            entities
        };

        let columns = |entity: &UnifiedEntity| match &entity.data {
            super::super::entity::EntityData::Row(row) => row.columns.clone(),
            _ => Vec::new(),
        };

        assert_eq!(before.len(), after.len());
        for (old, new) in before.iter().zip(after.iter()) {
            assert_eq!(old.id, new.id);
            assert_eq!(columns(old), columns(new));
            assert_eq!(
                old.sequence_id, new.sequence_id,
                "merge must not re-issue sequence ids"
            );
        }
        assert!(manager
            .get_metadata(ids[9])
            .expect("metadata survives the merge")
            .has("os"));
    }
}
