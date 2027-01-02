#![allow(clippy::too_many_arguments)]

mod backing;
pub use backing::{
    BackingRefusal, BackingReservation, BorrowedDocumentScanItem, BorrowedDocumentScanMetrics,
    CleanBackingCut, PagedEntityCursor, PinnedBackingView, ProjectedGroupScanItem,
};
mod graph_index_merge;
#[cfg(test)]
mod key_overlay_tests;

use parking_lot::RwLock;
use std::cell::UnsafeCell;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Weak};

use super::entity::{EntityData, EntityId, EntityKind, RowData, UnifiedEntity};
use super::metadata::{Metadata, MetadataFields, MetadataFilter, MetadataValue};
use super::segment::{
    GraphEntityKind, GrowingSegment, ResidentSummary, SegmentConfig, SegmentError, SegmentId,
    SegmentScanCursor, SegmentState, UnifiedSegment, ZoneColPred, SCAN_BATCH_SIZE,
};
use super::visibility_map::VisibilityMap;
use crate::storage::visibility::entity_visible_with_context;
use crate::transaction::read::SnapshotContext;
use reddb_types::Value;
use std::ops::Bound;
use std::time::{Duration, Instant};

pub const CONSOLIDATION_TOMBSTONE_RATIO: f64 = 0.20;

pub const CONSOLIDATION_FRAGMENTATION_RATIO: f64 = 0.30;

pub const CONSOLIDATION_ENTITIES_PER_TICK: usize = 4_096;

const SCAN_END_WAIT: Duration = Duration::from_millis(if cfg!(test) { 20 } else { 1_000 });
const SCAN_END_POLL: Duration = Duration::from_millis(5);

#[derive(Debug, Clone)]
pub struct ManagerConfig {
    pub segment_config: SegmentConfig,
    pub max_sealed_segments: usize,
    pub idle_seal_secs: u64,
    pub enable_consolidation: bool,
    pub consolidation_entities_per_tick: usize,
    pub enable_archival: bool,
    pub archive_age_secs: u64,
    pub track_checkpoint_mutations: bool,
    pub seal_between_batches: bool,
}

impl Default for ManagerConfig {
    fn default() -> Self {
        Self {
            segment_config: SegmentConfig::default(),
            max_sealed_segments: 10,
            idle_seal_secs: 300,
            enable_consolidation: true,
            consolidation_entities_per_tick: CONSOLIDATION_ENTITIES_PER_TICK,
            enable_archival: true,
            archive_age_secs: 86400 * 7,
            track_checkpoint_mutations: true,
            seal_between_batches: false,
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ConsolidationStats {
    pub runs_started: u64,
    pub runs_completed: u64,
    pub segments_merged: u64,
    pub tombstones_reclaimed: u64,
    pub bytes_reclaimed: u64,
}

#[derive(Debug, Clone, Default)]
pub struct ManagerStats {
    pub total_entities: usize,
    pub growing_count: usize,
    pub sealed_count: usize,
    pub archived_count: usize,
    pub total_memory_bytes: usize,
    pub seal_ops: u64,
    pub consolidation: ConsolidationStats,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SegmentScanStats {
    pub segments_total: u64,
    pub segments_scanned: u64,
    pub segments_pruned: u64,
}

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

struct Consolidation {
    sources: Vec<SourceProgress>,
    merged_id: SegmentId,
    merged: GrowingSegment,
    cursor: usize,
    pending_ids: Vec<EntityId>,
    pending_cursor: usize,
    entities_copied: u64,
}

struct SourceProgress {
    id: SegmentId,
    copied: Vec<EntityId>,
    revision_at_open: Option<u64>,
}

struct PhysicalRootCacheEntry {
    segments: Vec<(u64, u64)>,
    seed: u64,
    root: u64,
}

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
        self.expired_entries_after(now_ms, None, limit)
            .into_iter()
            .map(|(_, id)| id)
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
                Bound::Excluded(cursor)
            }
            None => Bound::Unbounded,
        };
        self.by_deadline
            .range((start, Bound::Included(upper)))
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

const LIVE_ROW_VERSION_HINTS_MAX: usize = 2_000_000;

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

struct ShardedRwLock<T> {
    slots: [PaddedReadSlot; SHARDED_RWLOCK_SLOTS],
    data: UnsafeCell<T>,
}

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
        ShardedRwLockReadGuard {
            _guard: guard,
            data: unsafe { &*self.data.get() },
        }
    }
    #[inline]
    fn read_fast(&self) -> ShardedRwLockReadGuard<'_, T> {
        self.try_read().unwrap_or_else(|| self.read())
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
        ShardedRwLockWriteGuard {
            _guards: guards,
            data: unsafe { &mut *self.data.get() },
        }
    }
    #[inline]
    fn try_write_with<'a>(
        &'a self,
        mut lock_slot: impl FnMut(&'a RwLock<()>) -> Option<parking_lot::RwLockWriteGuard<'a, ()>>,
    ) -> Option<ShardedRwLockWriteGuard<'a, T>> {
        let mut acquired: [Option<parking_lot::RwLockWriteGuard<'a, ()>>; SHARDED_RWLOCK_SLOTS] =
            std::array::from_fn(|_| None);
        for (i, slot) in self.slots.iter().enumerate() {
            acquired[i] = Some(lock_slot(&slot.0)?);
        }
        Some(ShardedRwLockWriteGuard {
            _guards: acquired.map(|g| g.expect("all slots acquired")),
            data: unsafe { &mut *self.data.get() },
        })
    }
    #[inline]
    fn try_write(&self) -> Option<ShardedRwLockWriteGuard<'_, T>> {
        self.try_write_with(RwLock::try_write)
    }
    #[inline]
    fn try_write_for(&self, timeout: Duration) -> Option<ShardedRwLockWriteGuard<'_, T>> {
        let mut deadline: Option<Instant> = None;
        self.try_write_with(|lock| {
            if let Some(guard) = lock.try_write() {
                return Some(guard);
            }
            let dl = match deadline {
                Some(dl) => dl,
                None => match Instant::now().checked_add(timeout) {
                    Some(dl) => *deadline.insert(dl),
                    None => return Some(lock.write()),
                },
            };
            lock.try_write_until(dl)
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

const MAX_OBSERVED_EXTRA_ROW_FIELDS: usize = 4_096;

pub const ROW_CONSTRAINT_STRIPES: usize = 64;

pub struct SegmentManager {
    row_constraint_lock: Arc<parking_lot::ReentrantMutex<()>>,
    row_constraint_stripe_gate: Arc<RwLock<()>>,
    row_constraint_stripes: Arc<[CachePaddedMutex; ROW_CONSTRAINT_STRIPES]>,
    row_update_gate: Arc<RwLock<()>>,
    truncations: AtomicU64,
    collection: String,
    config: ManagerConfig,
    next_segment_id: AtomicU64,
    next_entity_id: CachePadded<AtomicU64>,
    next_sequence_id: CachePadded<AtomicU64>,
    next_row_id: CachePadded<AtomicU64>,
    total_entities_atomic: CachePadded<AtomicU64>,
    sealed_row_count: Arc<parking_lot::Mutex<super::segment::SealedRowCount>>,
    rows_walked: Arc<AtomicU64>,
    growing: ShardedRwLock<Option<Arc<ShardedRwLock<GrowingSegment>>>>,
    sealed: ShardedRwLock<Vec<Arc<ShardedRwLock<GrowingSegment>>>>,
    retired: RwLock<Vec<Weak<ShardedRwLock<GrowingSegment>>>>,
    memory_sample: (AtomicU64, AtomicU64),
    archived: RwLock<Vec<SegmentId>>,
    entity_segment: RwLock<HashMap<EntityId, SegmentId>>,
    live_row_version_hints: RwLock<LiveRowVersionHints>,
    metadata_expiry: TrackedMetadataExpiry,
    metadata_expiry_projection_ready: AtomicBool,
    column_schema: RwLock<Option<Arc<Vec<String>>>>,
    snapshot_rows_aligned: AtomicBool,
    schema_epoch: CachePadded<AtomicU64>,
    recovery_row_schemas: RwLock<Vec<Arc<Vec<String>>>>,
    extra_row_fields: RwLock<HashSet<String>>,
    has_extra_row_fields: AtomicBool,
    extra_row_fields_overflowed: AtomicBool,
    custom_fields_metadata_hydrated: AtomicBool,
    persisted_custom_fields: RwLock<HashSet<String>>,
    stats: RwLock<ManagerStats>,
    consolidation: RwLock<Option<Consolidation>>,
    events: RwLock<Vec<LifecycleEvent>>,
    visibility_map: VisibilityMap,
    uuid_check: parking_lot::Mutex<Option<UuidCheck>>,
    physical_root_cache: parking_lot::Mutex<Option<PhysicalRootCacheEntry>>,
    opening: u64,
    backing: ShardedRwLock<Option<backing::BackingRead>>,
    backing_revision: AtomicU64,
    backing_read_bytes_max: AtomicUsize,
    mutation_epoch: AtomicU64,
    max_observed_xid: AtomicU64,
    unconfirmed_removals: parking_lot::Mutex<Vec<EntityId>>,
    skip_key_lookup: AtomicBool,
}

impl SegmentManager {
    pub fn new(collection: impl Into<String>) -> Self {
        Self::with_config(collection, ManagerConfig::default())
    }
    pub fn with_config(collection: impl Into<String>, config: ManagerConfig) -> Self {
        Self {
            row_constraint_lock: Arc::new(parking_lot::ReentrantMutex::new(())),
            row_constraint_stripe_gate: Arc::new(RwLock::new(())),
            row_constraint_stripes: Arc::new(std::array::from_fn(|_| CachePaddedMutex::new())),
            row_update_gate: Arc::new(RwLock::new(())),
            truncations: AtomicU64::new(0),
            uuid_check: parking_lot::Mutex::new(None),
            physical_root_cache: parking_lot::Mutex::new(None),
            opening: std::hash::BuildHasher::hash_one(&std::hash::RandomState::new(), 0),
            backing: ShardedRwLock::new(None),
            backing_revision: AtomicU64::new(0),
            backing_read_bytes_max: AtomicUsize::new(usize::MAX),
            mutation_epoch: AtomicU64::new(0),
            max_observed_xid: AtomicU64::new(0),
            unconfirmed_removals: parking_lot::Mutex::new(Vec::new()),
            skip_key_lookup: AtomicBool::new(false),
            collection: collection.into(),
            config,
            next_segment_id: AtomicU64::new(1),
            next_entity_id: CachePadded::new(AtomicU64::new(1)),
            next_sequence_id: CachePadded::new(AtomicU64::new(0)),
            next_row_id: CachePadded::new(AtomicU64::new(1)),
            total_entities_atomic: CachePadded::new(AtomicU64::new(0)),
            sealed_row_count: Default::default(),
            rows_walked: Default::default(),
            growing: ShardedRwLock::new(None),
            sealed: ShardedRwLock::new(Vec::new()),
            retired: RwLock::new(Vec::new()),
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
    #[doc(hidden)]
    pub fn with_locks_of(mut self, previous: Option<&Self>) -> Self {
        if let Some(previous) = previous {
            self.row_constraint_lock = previous.row_constraint_lock();
            self.row_constraint_stripe_gate = previous.row_constraint_stripe_gate();
            self.row_constraint_stripes = previous.row_constraint_stripes();
            self.row_update_gate = previous.row_update_gate();
            self.truncations = AtomicU64::new(previous.truncations());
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
    pub fn note_truncation(&self) {
        self.truncations.fetch_add(1, Ordering::AcqRel);
        self.note_mutation();
    }
    #[inline]
    pub(super) fn note_mutation(&self) {
        self.mutation_epoch.fetch_add(1, Ordering::Release);
    }
    #[inline]
    pub fn mutation_epoch(&self) -> u64 {
        self.mutation_epoch.load(Ordering::Acquire)
    }
    #[inline]
    pub fn backing_read_bytes_max_atomic(&self) -> usize {
        self.backing_read_bytes_max.load(Ordering::Acquire)
    }
    #[doc(hidden)]
    pub fn truncations(&self) -> u64 {
        self.truncations.load(Ordering::Acquire)
    }
    #[doc(hidden)]
    pub fn row_update_gate(&self) -> Arc<RwLock<()>> {
        Arc::clone(&self.row_update_gate)
    }
    pub fn set_skip_key_lookup(&self, skip: bool) {
        self.skip_key_lookup.store(skip, Ordering::Release);
        if skip {
            if let Some(segment) = self.growing.read().as_ref() {
                segment.write().disable_key_lookup();
            }
            for segment in self.sealed.read().iter() {
                segment.write().disable_key_lookup();
            }
        }
    }
    #[inline]
    pub fn skips_key_lookup(&self) -> bool {
        self.skip_key_lookup.load(Ordering::Acquire)
    }
    pub fn get_or_init_schema(&self, named: &HashMap<String, Value>) -> Arc<Vec<String>> {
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
    #[inline]
    pub fn max_observed_xid(&self) -> u64 {
        self.max_observed_xid.load(Ordering::Acquire)
    }
    #[inline]
    pub(super) fn note_observed_xid(&self, xid: u64) {
        if xid != 0 && xid > self.max_observed_xid.load(Ordering::Relaxed) {
            self.max_observed_xid.fetch_max(xid, Ordering::Release);
        }
    }
    pub fn resident_max_xid(&self) -> u64 {
        let growing = self.growing.read();
        let sealed = self.sealed.read();
        growing
            .iter()
            .chain(sealed.iter())
            .map(|seg| seg.read().max_observed_xid())
            .max()
            .unwrap_or(0)
    }
    #[doc(hidden)]
    pub fn rows_walked_in_memory(&self) -> u64 {
        self.rows_walked.load(Ordering::Relaxed)
    }
    pub fn column_schema(&self) -> Option<Arc<Vec<String>>> {
        self.column_schema.read().clone()
    }
    #[inline]
    pub fn column_schema_epoch(&self) -> u64 {
        self.schema_epoch.load(Ordering::Acquire)
    }
    fn record_extra_row_field_names<'a>(
        &self,
        names: impl Iterator<Item = &'a str> + Clone,
    ) -> bool {
        if self.has_extra_row_fields.load(Ordering::Acquire) {
            let guard = self.extra_row_fields.read();
            if names.clone().all(|key| guard.contains(key)) {
                return false;
            }
        }
        let mut guard = self.extra_row_fields.write();
        let mut added = false;
        for key in names {
            if guard.contains(key) {
                continue;
            }
            if guard.len() >= MAX_OBSERVED_EXTRA_ROW_FIELDS {
                self.extra_row_fields_overflowed
                    .store(true, Ordering::Release);
                break;
            }
            guard.insert(key.to_owned());
            added = true;
        }
        if added {
            self.has_extra_row_fields.store(true, Ordering::Release);
        }
        added
    }
    #[inline]
    fn record_observed_row_fields(&self, entity: &UnifiedEntity) {
        let EntityData::Row(ref row) = entity.data else {
            return;
        };
        if self.extra_row_fields_overflowed.load(Ordering::Relaxed) {
            return;
        }
        if let Some(ref named) = row.named {
            if !named.is_empty() {
                self.record_extra_row_field_names(named.keys().map(String::as_str));
            }
        } else if let Some(ref row_schema) = row.schema {
            if !row_schema.is_empty()
                && !self
                    .column_schema
                    .read()
                    .as_ref()
                    .is_some_and(|col_schema| Arc::ptr_eq(col_schema, row_schema))
            {
                self.record_extra_row_field_names(row_schema.iter().map(String::as_str));
            }
        }
    }
    pub fn register_observed_row_fields<I>(&self, names: I) -> bool
    where
        I: IntoIterator<Item = String>,
    {
        if self.extra_row_fields_overflowed.load(Ordering::Relaxed) {
            return false;
        }
        let incoming: Vec<String> = names.into_iter().collect();
        !incoming.is_empty()
            && self.record_extra_row_field_names(incoming.iter().map(String::as_str))
    }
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
    pub fn observed_extra_row_fields(&self) -> Vec<String> {
        if !self.has_extra_row_fields.load(Ordering::Acquire) {
            return Vec::new();
        }
        let mut out: Vec<String> = self.extra_row_fields.read().iter().cloned().collect();
        out.sort_unstable();
        out
    }
    #[inline]
    pub fn has_observed_extra_row_fields(&self) -> bool {
        self.has_extra_row_fields.load(Ordering::Acquire)
    }
    #[inline]
    pub fn try_mark_custom_fields_hydrated(&self) -> bool {
        !self
            .custom_fields_metadata_hydrated
            .swap(true, Ordering::AcqRel)
    }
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
    #[doc(hidden)]
    pub fn restore_owned_row_schemas<'a>(
        &self,
        entities: impl Iterator<Item = &'a mut UnifiedEntity>,
    ) {
        let schema = self.column_schema();
        for entity in entities {
            if let EntityData::Row(row) = &mut entity.data {
                if row.named.is_none() && row.schema.is_none() {
                    row.schema = schema.clone();
                }
            }
        }
    }
    #[doc(hidden)]
    pub fn set_column_schema_if_empty(&self, columns: Vec<String>) {
        if !columns.is_empty() {
            self.set_column_schema_if_empty_arc(Arc::new(columns));
        }
    }
    pub(super) fn set_column_schema_if_empty_arc(&self, columns: Arc<Vec<String>>) {
        if columns.is_empty() || columns.iter().collect::<HashSet<_>>().len() != columns.len() {
            return;
        }
        let mut schema = self.column_schema.write();
        if schema.is_none() {
            *schema = Some(columns);
            self.snapshot_rows_aligned.store(false, Ordering::Release);
            self.schema_epoch.fetch_add(1, Ordering::Release);
        }
    }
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
                None => unnamed += segment.read().positional_rows().0,
            }
        }
        unnamed
    }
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
        if schema.iter().collect::<HashSet<_>>().len() != schema.len() {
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
    pub fn collection(&self) -> &str {
        &self.collection
    }
    pub fn config(&self) -> &ManagerConfig {
        &self.config
    }
    pub fn stats(&self) -> ManagerStats {
        let mut s = self.stats.read().clone();
        s.total_entities = self.total_entities_atomic.load(Ordering::Relaxed) as usize;
        s.total_memory_bytes = self.resident_bytes() as usize;
        s
    }
    pub fn resident_bytes(&self) -> u64 {
        self.memory_usage().1
    }
    pub fn memory_bytes(&self) -> u64 {
        self.memory_usage().0
    }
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
    pub fn reclaimable_bytes(&self) -> u64 {
        let growing = self.growing.read();
        let sealed = self.sealed.read();
        growing
            .iter()
            .chain(sealed.iter())
            .map(|segment| segment.read().reclaimable_bytes())
            .fold(0, u64::saturating_add)
    }
    pub fn next_entity_id(&self) -> EntityId {
        EntityId::new(self.next_entity_id.fetch_add(1, Ordering::SeqCst))
    }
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
    pub fn next_row_id(&self) -> u64 {
        self.next_row_id.fetch_add(1, Ordering::SeqCst)
    }
    pub fn reserve_row_ids(&self, n: u64) -> std::ops::Range<u64> {
        let start = self.next_row_id.fetch_add(n, Ordering::SeqCst);
        start..start + n
    }
    pub fn register_row_id(&self, id: u64) {
        self.next_row_id
            .fetch_max(id.saturating_add(1), Ordering::SeqCst);
    }
    pub fn reserve_sequence_range(&self, n: u64) -> u64 {
        let seg = self.get_or_create_growing();
        let start = seg.read().reserve_sequence_range(n);
        self.next_sequence_id
            .fetch_max(start.saturating_add(n), Ordering::Relaxed);
        start
    }
    fn new_growing_segment(&self) -> (SegmentId, GrowingSegment) {
        let id = self.next_segment_id.fetch_add(1, Ordering::SeqCst);
        let mut segment = GrowingSegment::new(id, &self.collection);
        segment.count_walks_in(&self.rows_walked);
        if !self.config.track_checkpoint_mutations {
            segment.set_track_checkpoint_mutations(false);
        }
        if self.skips_key_lookup() {
            segment.disable_key_lookup();
        }
        (id, segment)
    }
    fn get_or_create_growing(&self) -> Arc<ShardedRwLock<GrowingSegment>> {
        if let Some(segment) = self.growing.read().as_ref() {
            return Arc::clone(segment);
        }
        let mut growing = self.growing.write();
        if let Some(segment) = growing.as_ref() {
            return Arc::clone(segment);
        }
        let (id, segment) = self.new_growing_segment();
        segment.restore_sequence_id_next(self.next_sequence_id.load(Ordering::SeqCst));
        let segment_arc = Arc::new(ShardedRwLock::new(segment));
        *growing = Some(Arc::clone(&segment_arc));
        self.emit(LifecycleEvent::SegmentCreated(id));
        self.stats.write().growing_count += 1;
        segment_arc
    }
    fn live_row_version_key(entity: &UnifiedEntity) -> Option<EntityId> {
        let logical_id = entity.logical_id();
        (matches!(entity.kind, EntityKind::TableRow { .. })
            && logical_id != entity.id
            && entity.xmax == 0
            && entity.branch_version().is_none())
        .then_some(logical_id)
    }
    pub fn remember_live_row_version(&self, logical_id: EntityId, physical_id: EntityId) {
        self.live_row_version_hints.write().remember(
            logical_id,
            physical_id,
            LIVE_ROW_VERSION_HINTS_MAX,
        );
    }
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
    pub const WALKED_LIVE_ROW_VERSIONS_MAX: usize = LIVE_ROW_VERSION_HINTS_MAX / 2;
    #[doc(hidden)]
    pub fn forget_live_row_versions(&self) {
        *self.live_row_version_hints.write() = LiveRowVersionHints::default();
    }
    fn is_live_hint(entity: &UnifiedEntity, logical_id: EntityId, physical_id: EntityId) -> bool {
        entity.id == physical_id && Self::live_row_version_key(entity) == Some(logical_id)
    }
    pub fn hinted_live_row_version(&self, logical_id: EntityId) -> Option<UnifiedEntity> {
        let physical_id = self.live_row_version_hints.read().get(logical_id)?;
        self.get(physical_id)
            .filter(|e| Self::is_live_hint(e, logical_id, physical_id))
    }
    pub fn try_hinted_live_row_version(
        &self,
        logical_id: EntityId,
        limit_bytes: usize,
    ) -> Result<Option<UnifiedEntity>, crate::storage::error::StoreError> {
        let Some(physical_id) = self.live_row_version_hints.read().get(logical_id) else {
            return Ok(None);
        };
        Ok(self
            .try_get(physical_id, limit_bytes)?
            .filter(|e| Self::is_live_hint(e, logical_id, physical_id)))
    }
    pub fn insert(&self, entity: UnifiedEntity) -> Result<EntityId, SegmentError> {
        self.insert_and_map(entity, |_| ()).map(|(id, ())| id)
    }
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
        self.snapshot_rows_aligned.store(false, Ordering::Release);
        let entity_id = entity.id;
        self.note_observed_xid(entity.xmin.max(entity.xmax));
        self.record_observed_row_fields(&entity);
        let version_hint = Self::live_row_version_key(&entity);
        let (segment_id, mapped) = loop {
            let segment_arc = self.get_or_create_growing();
            let mut segment = segment_arc.write();
            if !segment.state().is_writable() {
                continue;
            }
            if segment.should_seal(&self.config.segment_config)
                || segment.idle_secs() >= self.config.idle_seal_secs
            {
                drop(segment);
                self.maybe_seal_growing()?;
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
        self.total_entities_atomic.fetch_add(1, Ordering::Relaxed);
        self.note_mutation();
        self.emit(LifecycleEvent::EntityInserted(entity_id, segment_id));
        Ok((entity_id, mapped))
    }
    pub fn with_growing_read<R>(&self, f: impl FnOnce(&GrowingSegment) -> R) -> Option<R> {
        let growing = self.growing.read().clone()?;
        let seg = growing.read();
        Some(f(&seg))
    }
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
        self.collection.starts_with("red_") || self.collection.starts_with("red.")
    }
    fn recovery_schema(
        &self,
        row: &RowData,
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
    #[doc(hidden)]
    pub fn restore_snapshot_row_layout(&self, entity: &mut UnifiedEntity) {
        self.restore_recovery_row_layout(entity, self.column_schema());
    }
    fn restore_recovery_row_layout(
        &self,
        entity: &mut UnifiedEntity,
        column_schema: Option<Arc<Vec<String>>>,
    ) {
        if let EntityData::Row(row) = &mut entity.data {
            if let Some(schema) = self.recovery_schema(row, column_schema) {
                row.compact_with_schema(&schema);
            }
        }
    }
    #[doc(hidden)]
    pub fn restore_snapshot_entity(&self, entity: UnifiedEntity) -> Result<EntityId, SegmentError> {
        self.restore_checked_snapshot_entity(entity, true)
    }
    #[cfg(test)]
    pub(super) fn restore_private_snapshot_entity(
        &self,
        entity: UnifiedEntity,
    ) -> Result<EntityId, SegmentError> {
        let check_duplicate =
            entity.id.raw().saturating_add(1) <= self.next_entity_id.load(Ordering::Relaxed);
        self.restore_checked_snapshot_entity(entity, check_duplicate)
    }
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
        let mut max_xid = 0u64;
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
            max_xid = max_xid.max(entity.xmin).max(entity.xmax);
            if let EntityKind::TableRow { row_id, .. } = entity.kind {
                max_row_id = max_row_id.max(row_id);
            }
            if let EntityData::Row(ref row) = entity.data {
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
        self.note_observed_xid(max_xid);
        self.next_entity_id
            .fetch_max(max_entity_id.saturating_add(1), Ordering::SeqCst);
        if max_row_id > 0 {
            self.next_row_id
                .fetch_max(max_row_id.saturating_add(1), Ordering::SeqCst);
        }
        let adopt_chunk = |chunk: Vec<UnifiedEntity>,
                           chunk_metas: Vec<(EntityId, Metadata)>|
         -> Result<(), SegmentError> {
            let count = chunk.len() as u64;
            self.maybe_seal_growing()?;
            let segment_arc = self.get_or_create_growing();
            segment_arc.write().adopt_snapshot_batch(chunk, chunk_metas);
            self.total_entities_atomic
                .fetch_add(count, Ordering::Relaxed);
            Ok(())
        };
        let chunk_max = self.config.segment_config.max_entities.max(1);
        if entities.len() <= chunk_max {
            adopt_chunk(entities, metadatas)?;
        } else {
            let mut meta_map: HashMap<EntityId, Metadata> = metadatas.drain(..).collect();
            let mut iter = entities.into_iter();
            loop {
                let chunk: Vec<UnifiedEntity> = iter.by_ref().take(chunk_max).collect();
                if chunk.is_empty() {
                    break;
                }
                let chunk_metas = if meta_map.is_empty() {
                    Vec::new()
                } else {
                    chunk
                        .iter()
                        .filter_map(|e| Some((e.id, meta_map.remove(&e.id)?)))
                        .collect()
                };
                adopt_chunk(chunk, chunk_metas)?;
            }
        }
        self.snapshot_rows_aligned
            .store(all_aligned, Ordering::Release);
        self.note_mutation();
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
        self.note_observed_xid(entity.xmin.max(entity.xmax));
        self.next_entity_id
            .fetch_max(entity_id.raw().saturating_add(1), Ordering::SeqCst);
        self.with_restoration_segment(entity_id, |segment| {
            let segment_id = segment.id();
            segment.adopt_entity(entity, None);
            self.total_entities_atomic.fetch_add(1, Ordering::Relaxed);
            self.note_mutation();
            self.emit(LifecycleEvent::EntityInserted(entity_id, segment_id));
            Ok(entity_id)
        })
    }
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
    pub fn bulk_insert(&self, entities: Vec<UnifiedEntity>) -> Result<Vec<EntityId>, SegmentError> {
        self.bulk_insert_with_mode(entities, false)
    }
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
                    let mut identities = HashSet::with_capacity(entities.len());
                    for entity in &entities {
                        if entity.id.raw() != 0 && !identities.insert(entity.id) {
                            return Err(SegmentError::AlreadyExists(entity.id));
                        }
                    }
                }
                let check_seg = |seg: &GrowingSegment| -> Result<(), SegmentError> {
                    for entity in &entities {
                        if entity.id.raw() != 0 && seg.get(entity.id).is_some() {
                            return Err(SegmentError::AlreadyExists(entity.id));
                        }
                    }
                    Ok(())
                };
                if let Some(growing_arc) = self.growing.read().as_ref() {
                    check_seg(&growing_arc.read())?;
                }
                for segment in self.sealed.read().iter() {
                    check_seg(&segment.read())?;
                }
            }
        }
        let mut max_entity_id: u64 = 0;
        let mut max_row_id: u64 = 0;
        let mut max_xid: u64 = 0;
        for entity in &mut entities {
            if entity.id.raw() == 0 {
                entity.id = self.next_entity_id();
            }
            max_entity_id = max_entity_id.max(entity.id.raw());
            max_xid = max_xid.max(entity.xmin).max(entity.xmax);
            if let EntityKind::TableRow { ref mut row_id, .. } = entity.kind {
                if *row_id == 0 {
                    *row_id = self.next_row_id();
                } else {
                    max_row_id = max_row_id.max(*row_id);
                }
            }
        }
        self.note_observed_xid(max_xid);
        if max_entity_id > 0 {
            self.next_entity_id
                .fetch_max(max_entity_id.saturating_add(1), Ordering::SeqCst);
        }
        if max_row_id > 0 {
            self.register_row_id(max_row_id);
        }
        if let Some(first_row) = entities.first() {
            if let EntityData::Row(ref row) = first_row.data {
                if let Some(ref named) = row.named {
                    let schema = self.get_or_init_schema(named);
                    for entity in &mut entities {
                        if let EntityData::Row(ref mut row) = entity.data {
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
                                    None => cols.push(Value::Null),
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
                EntityData::Row(ref row) if row.named.is_some() || row.schema.is_some()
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
            if !segment.state().is_writable() {
                continue;
            }
            if self.config.seal_between_batches && is_full(&segment) {
                drop(segment);
                self.seal_current_if(is_full)?;
                continue;
            }
            break if preserve_sequence {
                segment.bulk_insert_preserving_sequence(entities)?
            } else {
                segment.bulk_insert(entities)?
            };
        };
        self.total_entities_atomic
            .fetch_add(ids.len() as u64, Ordering::Relaxed);
        self.note_mutation();
        Ok(ids)
    }
    pub fn get(&self, id: EntityId) -> Option<UnifiedEntity> {
        let mut entity = self.get_with(id, Clone::clone)?;
        self.restore_owned_row_schemas(std::iter::once(&mut entity));
        Some(entity)
    }
    #[doc(hidden)]
    pub fn get_with<T>(&self, id: EntityId, visit: impl FnOnce(&UnifiedEntity) -> T) -> Option<T> {
        self.get_with_metadata(id, |entity, _| visit(entity))
    }
    #[doc(hidden)]
    pub fn get_with_metadata<T>(
        &self,
        id: EntityId,
        visit: impl for<'a> FnOnce(&'a UnifiedEntity, &dyn Fn() -> Option<&'a MetadataFields>) -> T,
    ) -> Option<T> {
        if let Some(growing_arc) = self.growing.read().as_ref() {
            let growing = growing_arc.read();
            if let Some(entity) = growing.get(id) {
                return Some(visit(entity, &|| growing.metadata_fields(id)));
            }
        }
        let sealed = self.sealed.read();
        for segment in sealed.iter() {
            let seg = segment.read();
            if let Some(entity) = seg.get(id) {
                return Some(visit(entity, &|| seg.metadata_fields(id)));
            }
        }
        None
    }
    #[doc(hidden)]
    #[inline(always)]
    pub fn graph_node_logical_id(
        &self,
        id: EntityId,
        mut before_segment: impl FnMut() -> bool,
    ) -> Result<Option<(EntityId, u64, u64)>, crate::storage::error::StoreError> {
        self.graph_node_logical_id_dyn(id, &mut before_segment)
    }
    fn graph_node_logical_id_dyn(
        &self,
        id: EntityId,
        before_segment: &mut dyn FnMut() -> bool,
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
    #[doc(hidden)]
    pub fn visit_graph_index_batches<E>(
        &self,
        kind: GraphEntityKind,
        keys: &[EntityId],
        mut before_work: impl FnMut() -> bool,
        mut admit: impl FnMut(usize) -> Result<(), E>,
        mut consume: impl FnMut(&[EntityId]) -> Result<bool, E>,
    ) -> Result<bool, E> {
        use super::segment::GraphIndexCursor;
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
    pub fn get_many(&self, ids: &[EntityId]) -> Vec<Option<UnifiedEntity>> {
        let schema = self.column_schema();
        let clone_row = |entity: &UnifiedEntity| {
            let mut owned = entity.clone();
            if let EntityData::Row(row) = &mut owned.data {
                if row.schema.is_none() {
                    row.schema = schema.clone();
                }
            }
            owned
        };
        let mut out: Vec<Option<UnifiedEntity>> = vec![None; ids.len()];
        let mut remaining: Vec<usize> = (0..ids.len()).collect();
        let mut fill_from = |seg: &GrowingSegment| -> bool {
            remaining.retain(|&i| {
                if let Some(entity) = seg.get(ids[i]) {
                    out[i] = Some(clone_row(entity));
                    false
                } else {
                    true
                }
            });
            remaining.is_empty()
        };
        let mut done = false;
        if let Some(growing_arc) = self.growing.read().as_ref() {
            done = fill_from(&growing_arc.read_fast());
        }
        if !done {
            for segment in self.sealed.read().iter() {
                if fill_from(&segment.read()) {
                    break;
                }
            }
        }
        self.restore_owned_row_schemas(out.iter_mut().flatten());
        out
    }
    #[inline(always)]
    pub fn for_each_id<F>(&self, ids: &[EntityId], mut f: F)
    where
        F: FnMut(usize, &UnifiedEntity),
    {
        self.for_each_id_dyn(ids, &mut f);
    }
    fn for_each_id_dyn(&self, ids: &[EntityId], f: &mut dyn FnMut(usize, &UnifiedEntity)) {
        thread_local! {
            static REMAINING_SCRATCH: std::cell::Cell<Vec<usize>> =
                const { std::cell::Cell::new(Vec::new()) };
        }
        let mut remaining: Vec<usize> = REMAINING_SCRATCH.with(|cell| cell.take());
        remaining.clear();
        if let Some(growing_arc) = self.growing.read().as_ref() {
            let growing = growing_arc.read_fast();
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
    fn update_sealed(
        &self,
        entity: &UnifiedEntity,
        metadata: Option<&Metadata>,
    ) -> Result<(), SegmentError> {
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
        self.note_observed_xid(stamp);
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
                    self.note_mutation();
                }
            }
        }
        results
    }
    pub fn set_xmax_batch_growing_in_place(
        &self,
        ids: &[EntityId],
        stamp: u64,
        branch_epoch: Option<u64>,
    ) -> Vec<EntityId> {
        if ids.is_empty() {
            return Vec::new();
        }
        self.note_observed_xid(stamp);
        let mut missed = Vec::new();
        if let Some(growing_arc) = self.growing.read().as_ref() {
            let mut growing = growing_arc.write();
            if growing.state().is_writable() {
                let overflow = ids.len() > super::segment::CHECKPOINT_MUTATIONS_MAX;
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
                        growing.mark_checkpoint_mutations_overflow();
                    }
                    growing.finish_xmax_batch();
                    self.note_mutation();
                }
                return missed;
            }
        }
        ids.to_vec()
    }
    fn try_write_growing_for<A, T>(
        &self,
        id: EntityId,
        arg: A,
        f: impl FnOnce(&mut GrowingSegment, A) -> T,
    ) -> Result<T, A> {
        let mut state = Some((arg, f));
        let mut attempt = |req: Option<SegmentId>| -> Option<T> {
            let guard = self.growing.read();
            let mut growing = guard.as_ref()?.write();
            let ok = req.map_or_else(|| growing.contains(id), |s| growing.id() == s);
            (ok && growing.state().is_writable()).then(|| {
                let (arg, f) = state.take().expect("state taken once");
                f(&mut growing, arg)
            })
        };
        if let Some(res) = attempt(None) {
            return Ok(res);
        }
        let seg_id = self.entity_segment.read().get(&id).copied();
        if let Some(seg_id) = seg_id {
            if let Some(res) = attempt(Some(seg_id)) {
                return Ok(res);
            }
        }
        Err(state.expect("state unused").0)
    }
    fn update_inner(
        &self,
        entity: UnifiedEntity,
        modified_columns: Option<&[String]>,
        metadata: Option<&Metadata>,
    ) -> Result<(), SegmentError> {
        self.note_observed_xid(entity.xmin.max(entity.xmax));
        self.record_observed_row_fields(&entity);
        self.materialize_backing_entity(entity.id)?;
        let id = entity.id;
        let deadline_ms = metadata.and_then(|m| metadata_expiry_deadline_ms(&entity, m));
        match self.try_write_growing_for(id, entity, |growing, e| {
            match modified_columns {
                Some(cols) => growing.update_hot(e, cols)?,
                None => growing.update(e)?,
            }
            if let Some(meta) = metadata {
                growing.set_metadata(id, meta.clone())?;
                self.metadata_expiry.write().replace(id, deadline_ms);
            }
            self.note_mutation();
            Ok(())
        }) {
            Ok(res) => res,
            Err(entity) => {
                self.update_sealed(&entity, metadata)?;
                if metadata.is_some() {
                    self.metadata_expiry.write().replace(id, deadline_ms);
                }
                self.note_mutation();
                Ok(())
            }
        }
    }
    pub fn update(&self, entity: UnifiedEntity) -> Result<(), SegmentError> {
        self.update_inner(entity, None, None)
    }
    pub fn update_with_metadata(
        &self,
        entity: UnifiedEntity,
        metadata: Option<&Metadata>,
    ) -> Result<(), SegmentError> {
        self.update_inner(entity, None, metadata)
    }
    pub fn update_hot(
        &self,
        entity: UnifiedEntity,
        modified_columns: &[String],
    ) -> Result<(), SegmentError> {
        self.update_inner(entity, Some(modified_columns), None)
    }
    pub fn update_hot_with_metadata(
        &self,
        entity: UnifiedEntity,
        modified_columns: &[String],
        metadata: Option<&Metadata>,
    ) -> Result<(), SegmentError> {
        self.update_inner(entity, Some(modified_columns), metadata)
    }
    pub fn update_hot_batch_with_metadata<'a, I>(&self, items: I) -> Result<(), SegmentError>
    where
        I: IntoIterator<Item = (&'a UnifiedEntity, &'a [String], Option<&'a Metadata>)>,
    {
        let items: Vec<(&UnifiedEntity, &[String], Option<&Metadata>)> =
            items.into_iter().collect();
        if items.is_empty() {
            return Ok(());
        }
        let max_xid = items.iter().fold(0u64, |acc, (entity, _, _)| {
            acc.max(entity.xmin).max(entity.xmax)
        });
        self.note_observed_xid(max_xid);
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
                        self.note_mutation();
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
    pub fn delete(&self, id: EntityId) -> Result<bool, SegmentError> {
        self.materialize_backing_entity(id)?;
        let deleted = if self.has_backing() {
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
    fn note_deleted(&self, seg_id: SegmentId, ids: &[EntityId]) {
        if ids.is_empty() {
            return;
        }
        {
            let mut map = self.entity_segment.write();
            for id in ids {
                map.remove(id);
            }
        }
        self.total_entities_atomic
            .fetch_sub(ids.len() as u64, Ordering::Relaxed);
        self.note_mutation();
        for &id in ids {
            self.emit(LifecycleEvent::EntityDeleted(id, seg_id));
        }
    }
    fn delete_resident(&self, id: EntityId) -> Result<bool, SegmentError> {
        if let Ok(res) = self.try_write_growing_for(id, (), |growing, ()| {
            let seg_id = growing.id();
            let deleted = growing.delete(id)?;
            if deleted {
                self.note_deleted(seg_id, &[id]);
            }
            Ok(deleted)
        }) {
            return res;
        }
        for segment_arc in self.sealed.read().iter() {
            let mut seg = segment_arc.write();
            let seg_id = seg.id();
            if seg.contains(id) {
                let deleted = seg.force_delete(id);
                drop(seg);
                if deleted {
                    self.note_deleted(seg_id, &[id]);
                }
                return Ok(deleted);
            }
        }
        Ok(false)
    }
    pub fn delete_batch_between_walks(
        &self,
        ids: &[EntityId],
        wait: Duration,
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
                self.note_deleted(seg_id, &deleted);
                deleted_ids.extend(deleted);
            }
        }
        if deleted_ids.len() == ids.len() {
            self.remove_metadata_expiry_batch(&deleted_ids);
            return Ok(deleted_ids);
        }
        let mut deleted_set: HashSet<EntityId> = deleted_ids.iter().copied().collect();
        let mut remaining: Vec<EntityId> = ids
            .iter()
            .copied()
            .filter(|id| !deleted_set.contains(id))
            .collect();
        if !remaining.is_empty() {
            for segment_arc in self.sealed.read().iter() {
                if remaining.is_empty() {
                    break;
                }
                let (seg_id, deleted) = {
                    let mut seg = segment_arc.write();
                    (seg.id(), seg.force_delete_batch(&remaining))
                };
                if !deleted.is_empty() {
                    self.note_deleted(seg_id, &deleted);
                    deleted_set.extend(deleted.iter().copied());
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
        self.remove_metadata_expiry_batch(&deleted_ids);
        Ok(deleted_ids)
    }
    pub fn get_metadata(&self, id: EntityId) -> Option<Metadata> {
        if let Some(growing_arc) = self.growing.read_recursive().as_ref() {
            let growing = growing_arc.read_recursive();
            if growing.contains(id) {
                return growing.get_metadata(id);
            }
        }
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
    pub fn set_metadata(&self, id: EntityId, metadata: Metadata) -> Result<(), SegmentError> {
        self.materialize_backing_entity(id)?;
        let entity = self.get(id).ok_or(SegmentError::NotFound(id))?;
        self.set_metadata_resident(id, metadata.clone())?;
        self.restore_metadata_expiry(&entity, Some(&metadata));
        self.note_mutation();
        Ok(())
    }
    fn set_metadata_resident(&self, id: EntityId, metadata: Metadata) -> Result<(), SegmentError> {
        match self.try_write_growing_for(id, metadata, |g, m| g.set_metadata(id, m)) {
            Ok(res) => res,
            Err(meta) => {
                let entity = self.get(id).ok_or(SegmentError::NotFound(id))?;
                self.update_sealed(&entity, Some(&meta))
            }
        }
    }
    pub fn expired_metadata_ids(&self, now_ms: u64, limit: usize) -> Vec<EntityId> {
        self.metadata_expiry.read().expired(now_ms, limit)
    }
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
    pub fn metadata_expiry_deadline(&self, entity_id: EntityId) -> Option<u64> {
        if self.metadata_expiry.scheduled_count() == 0 {
            return None;
        }
        self.metadata_expiry.read().deadline_for(entity_id)
    }
    pub fn scheduled_metadata_expiry_count(&self) -> usize {
        self.metadata_expiry.scheduled_count()
    }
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
        Ok(seal && self.seal_current_if(should_seal)?.is_some())
    }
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
    pub(super) fn free_replayed_deletes(&self) {
        let sealed = self.sealed.write();
        for segment in sealed.iter() {
            if Arc::strong_count(segment) == 1 && segment.read().many_rows_deleted() {
                segment.write().compact_dead_tombstones(false);
            }
        }
    }
    pub fn seal_current(&self) -> Result<SegmentId, SegmentError> {
        self.seal_current_if(|_| true)?
            .ok_or(SegmentError::InvalidState(SegmentState::Sealed))
    }
    fn seal_current_if(
        &self,
        should_seal: impl FnOnce(&GrowingSegment) -> bool,
    ) -> Result<Option<SegmentId>, SegmentError> {
        let mut growing_slot = self.growing.write();
        if let Some(growing_arc) = growing_slot.as_ref() {
            let mut growing = growing_arc.write();
            if !should_seal(&growing) {
                return Ok(None);
            }
            self.restore_sequence_id_next(growing.sequence_id_next());
            let seg_id = growing.id();
            let entity_count = growing.stats().entity_count as u64;
            growing.seal()?;
            growing.attach_count(&self.sealed_row_count);
            drop(growing);
            let growing_arc = growing_slot
                .take()
                .expect("sealed source remains published");
            self.sealed.write().push(growing_arc);
            drop(growing_slot);
            self.mark_sealed_pages_visible(entity_count);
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
    pub fn force_seal(&self) -> Result<Option<SegmentId>, SegmentError> {
        if self.growing.read().is_some() {
            Ok(Some(self.seal_current()?))
        } else {
            Ok(None)
        }
    }
    pub fn all_visible_fraction(&self) -> f64 {
        const ROWS_PER_PAGE: u64 = 256;
        let total_pages: u64 = self
            .sealed
            .read()
            .iter()
            .map(|s| (s.read().stats().entity_count as u64).div_ceil(ROWS_PER_PAGE))
            .sum();
        if total_pages == 0 {
            return 0.0;
        }
        (self.visibility_map.all_visible_count() as f64 / total_pages as f64).min(1.0)
    }
    fn mark_sealed_pages_visible(&self, seg_entity_count: u64) {
        const ROWS_PER_PAGE: u32 = 256;
        let existing_visible = self.visibility_map.all_visible_count();
        let start_page = existing_visible as u32;
        let new_pages = seg_entity_count.div_ceil(ROWS_PER_PAGE as u64);
        let end_page = start_page + new_pages as u32;
        self.visibility_map.mark_range_visible(start_page, end_page);
    }
    #[doc(hidden)]
    pub fn find_unique_key_conflict(
        &self,
        columns: &[Vec<String>],
        key_index: usize,
        signatures: &[String],
        exclude_id: Option<EntityId>,
        reserves_key: &impl Fn(&UnifiedEntity) -> bool,
    ) -> Option<EntityId> {
        let probe = |seg: &GrowingSegment| {
            seg.find_unique_key_conflict(columns, key_index, signatures, exclude_id, reserves_key)
        };
        if let Some(growing) = self.growing.read().as_ref() {
            if let Some(id) = probe(&growing.read()) {
                return Some(id);
            }
        }
        self.sealed.read().iter().find_map(|s| probe(&s.read()))
    }
    #[inline(always)]
    pub fn for_each_entity<F>(&self, mut callback: F)
    where
        F: FnMut(&UnifiedEntity) -> bool,
    {
        self.for_each_entity_dyn(&mut callback);
    }
    fn for_each_entity_dyn(&self, callback: &mut dyn FnMut(&UnifiedEntity) -> bool) {
        self.for_each_entity_in_segments(&|_| true, &mut || true, callback);
    }
    pub fn resident_row_count(
        &self,
        snapshot: Option<&SnapshotContext>,
    ) -> Option<super::scan_metrics::CountScan> {
        let backing = self.backing.read();
        if snapshot.is_some_and(|ctx| {
            ctx.serializable_reader.is_some()
                || ctx.branch.is_some()
                || ctx.hlc_read.is_some()
                || !ctx.own_xids.is_empty()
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
    pub fn resident_summary(&self) -> ResidentSummary {
        let mut summary = ResidentSummary::default();
        let (growing, sealed) = self.segments_at_once();
        for segment in growing.iter().chain(sealed.iter()) {
            segment.read().add_to_summary(&mut summary);
        }
        summary
    }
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
    fn checkpoint_segments_bound(
        growing: &Option<Arc<ShardedRwLock<GrowingSegment>>>,
        sealed: &[Arc<ShardedRwLock<GrowingSegment>>],
        before: &[(u64, u64)],
    ) -> Option<(HashMap<u64, u64>, usize)> {
        let previous: HashMap<_, _> = before.iter().copied().collect();
        if previous.len() != before.len() {
            return None;
        }
        let (mut retained, mut rows) = (0usize, 0usize);
        for segment in growing.iter().chain(sealed.iter()) {
            let segment = segment.read();
            let revision = previous.get(&segment.id()).copied();
            retained += usize::from(revision.is_some());
            rows = rows.saturating_add(segment.checkpoint_row_bound(revision.unwrap_or(0))?);
        }
        (retained == before.len()).then_some((previous, rows))
    }
    #[doc(hidden)]
    pub fn checkpoint_row_bound(&self, before: &[(u64, u64)]) -> Option<usize> {
        let backing = self.backing.try_read()?;
        let rows = backing.as_ref().map_or(0, |base| base.removed.len());
        drop(backing);
        if self.consolidation.try_read()?.is_some() {
            return None;
        }
        let growing = self.growing.read();
        let sealed = self.sealed.read();
        let (_, bound) = Self::checkpoint_segments_bound(&growing, &sealed, before)?;
        Some(rows.saturating_add(bound))
    }
    #[doc(hidden)]
    pub fn checkpoint_mutations_since(&self, before: &[(u64, u64)]) -> Option<Vec<EntityId>> {
        let growing = self.growing.read();
        let sealed = self.sealed.read();
        let (previous, _) = Self::checkpoint_segments_bound(&growing, &sealed, before)?;
        let mut changed = BTreeSet::new();
        for segment in growing.iter().chain(sealed.iter()) {
            let segment = segment.read();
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
    #[doc(hidden)]
    pub fn content_revision(&self) -> (u64, Vec<(u64, u64)>) {
        (self.opening, self.checkpoint_revisions())
    }
    #[doc(hidden)]
    #[inline(always)]
    pub fn for_each_entity_in_id_order(&self, mut visit: impl FnMut(&UnifiedEntity) -> bool) {
        self.for_each_entity_in_id_order_dyn(&mut visit);
    }
    fn for_each_entity_in_id_order_dyn(&self, visit: &mut dyn FnMut(&UnifiedEntity) -> bool) {
        self.for_each_entity_source_in_id_order(&mut |_, entity| visit(entity));
    }
    #[doc(hidden)]
    pub fn page_in_id_order(&self, offset: usize, limit: usize) -> (usize, Vec<UnifiedEntity>) {
        let end = offset.saturating_add(limit);
        let mut total = 0;
        let mut items = Vec::with_capacity(limit.min(self.count()));
        self.for_each_entity_in_id_order_dyn(&mut |entity| {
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
    #[inline(always)]
    pub fn for_each_entity_with_metadata_in_id_order(
        &self,
        mut visit: impl FnMut(&UnifiedEntity, Option<Metadata>) -> bool,
    ) {
        self.for_each_entity_with_metadata_in_id_order_dyn(&mut visit);
    }
    fn for_each_entity_with_metadata_in_id_order_dyn(
        &self,
        visit: &mut dyn FnMut(&UnifiedEntity, Option<Metadata>) -> bool,
    ) {
        self.for_each_entity_source_in_id_order(&mut |segment, entity| {
            visit(entity, segment.get_metadata(entity.id))
        });
    }
    fn for_each_entity_source_in_id_order(
        &self,
        visit: &mut dyn FnMut(&GrowingSegment, &UnifiedEntity) -> bool,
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
            order.reserve_exact(segment.stats().entity_count);
            segment.for_each_fast(|entity| {
                order.push((entity.id, source));
                true
            });
        }
        order.sort_by_key(|(id, _)| id.raw());
        (segments, order)
    }
    #[doc(hidden)]
    #[inline(always)]
    pub fn for_each_entity_with_metadata(
        &self,
        mut callback: impl FnMut(&UnifiedEntity, Option<Metadata>) -> bool,
    ) {
        self.for_each_entity_with_metadata_dyn(&mut callback);
    }
    fn for_each_entity_with_metadata_dyn(
        &self,
        callback: &mut dyn FnMut(&UnifiedEntity, Option<Metadata>) -> bool,
    ) {
        self.for_each_entity_source(&mut |segment, entity| {
            callback(entity, segment.get_metadata(entity.id))
        });
    }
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
        callback: &mut dyn FnMut(&GrowingSegment, &UnifiedEntity) -> bool,
    ) {
        let (growing, sealed) = self.segments_at_once();
        for segment_arc in growing.iter().chain(sealed.iter()) {
            let segment = segment_arc.read();
            if !segment.for_each_fast(|entity| callback(&segment, entity)) {
                return;
            }
        }
    }
    fn for_each_entity_in_segments(
        &self,
        segment_filter: &dyn Fn(&GrowingSegment) -> bool,
        before_segment: &mut dyn FnMut() -> bool,
        callback: &mut dyn FnMut(&UnifiedEntity) -> bool,
    ) {
        let (growing, sealed) = self.segments_at_once();
        for segment_arc in growing.iter().chain(sealed.iter()) {
            if !before_segment() {
                return;
            }
            let segment = segment_arc.read_fast();
            if segment_filter(&segment) && !segment.for_each_fast(&mut *callback) {
                return;
            }
        }
    }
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
        let mut other = None;
        let (mut counts, left_done) = rayon::in_place_scope(|scope| {
            scope.spawn(|_| other = Some(scan(right)));
            scan(left)
        });
        let (other, right_done) = other.expect("right scan completed");
        counts.resident += other.resident;
        let complete = left_done && right_done;
        counts.matched = if complete {
            counts.matched + other.matched
        } else {
            0
        };
        Some((counts, complete))
    }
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
        self.fold_entities_parallel_mut(
            &init,
            |acc, entity| *acc = fold(std::mem::replace(acc, init()), entity),
            reduce,
        )
    }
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
        if segments.len() <= 1 {
            for seg_arc in growing.iter().chain(segments.iter()) {
                seg_arc.read_fast().for_each_fast(|entity| {
                    fold(&mut acc, entity);
                    true
                });
            }
            return acc;
        }
        if let Some(growing_arc) = growing {
            growing_arc.read_fast().for_each_fast(|entity| {
                fold(&mut acc, entity);
                true
            });
        }
        #[cfg(not(target_arch = "wasm32"))]
        let segments = segments.into_par_iter();
        #[cfg(target_arch = "wasm32")]
        let segments = segments.into_iter();
        let partials = segments.map(|seg_arc| {
            let mut local = init();
            seg_arc.read().for_each_fast(|entity| {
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
    #[inline(always)]
    pub fn for_each_entity_zoned<F>(&self, zone_preds: &[(&str, ZoneColPred<'_>)], mut callback: F)
    where
        F: FnMut(&UnifiedEntity) -> bool,
    {
        let _ = self.for_each_entity_zoned_with_stats_dyn(zone_preds, &mut callback);
    }
    #[inline(always)]
    pub fn for_each_entity_zoned_with_stats<F>(
        &self,
        zone_preds: &[(&str, ZoneColPred<'_>)],
        mut callback: F,
    ) -> SegmentScanStats
    where
        F: FnMut(&UnifiedEntity) -> bool,
    {
        self.for_each_entity_zoned_with_stats_dyn(zone_preds, &mut callback)
    }
    fn for_each_entity_zoned_with_stats_dyn(
        &self,
        zone_preds: &[(&str, ZoneColPred<'_>)],
        callback: &mut dyn FnMut(&UnifiedEntity) -> bool,
    ) -> SegmentScanStats {
        let mut scan_stats = SegmentScanStats::default();
        let (growing, sealed) = self.segments_at_once();
        if let Some(growing_arc) = growing {
            scan_stats.segments_total += 1;
            scan_stats.segments_scanned += 1;
            if !growing_arc.read_fast().for_each_fast(&mut *callback) {
                return scan_stats;
            }
        }
        for segment_arc in sealed.iter() {
            scan_stats.segments_total += 1;
            let segment = segment_arc.read();
            if !zone_preds.is_empty() && segment.can_skip_zone_preds(zone_preds) {
                scan_stats.segments_pruned += 1;
                continue;
            }
            scan_stats.segments_scanned += 1;
            if !segment.for_each_fast(&mut *callback) {
                return scan_stats;
            }
        }
        scan_stats
    }
    #[inline(always)]
    pub fn query_all_zoned<F>(
        &self,
        zone_preds: &[(&str, ZoneColPred<'_>)],
        filter: F,
    ) -> Vec<UnifiedEntity>
    where
        F: Fn(&UnifiedEntity) -> bool + Sync,
    {
        self.query_all_zoned_with_stats_dyn(zone_preds, &filter).0
    }
    #[inline(always)]
    pub fn query_all_zoned_with_stats<F>(
        &self,
        zone_preds: &[(&str, ZoneColPred<'_>)],
        filter: F,
    ) -> (Vec<UnifiedEntity>, SegmentScanStats)
    where
        F: Fn(&UnifiedEntity) -> bool + Sync,
    {
        self.query_all_zoned_with_stats_dyn(zone_preds, &filter)
    }
    fn query_all_zoned_with_stats_dyn(
        &self,
        zone_preds: &[(&str, ZoneColPred<'_>)],
        filter: &(dyn Fn(&UnifiedEntity) -> bool + Sync),
    ) -> (Vec<UnifiedEntity>, SegmentScanStats) {
        self.project_all_zoned_with_stats(zone_preds, usize::MAX, |entity| {
            filter(entity).then(|| entity.clone())
        })
    }
    fn collect_segments<T, F>(
        growing: Option<Arc<ShardedRwLock<GrowingSegment>>>,
        sealed: &[&Arc<ShardedRwLock<GrowingSegment>>],
        propagate_panic: bool,
        workers: usize,
        collect_one: F,
    ) -> Vec<T>
    where
        T: Send,
        F: Fn(&GrowingSegment, &mut Vec<T>) + Sync,
    {
        let mut results = Vec::new();
        if let Some(growing_arc) = growing {
            collect_one(&growing_arc.read_fast(), &mut results);
        }
        if workers > 1 && sealed.len() > 1 && crate::execution::should_parallelize() {
            let collect_chunk = |chunk: &[&Arc<ShardedRwLock<GrowingSegment>>]| {
                let mut local = Vec::new();
                for seg in chunk {
                    collect_one(&seg.read(), &mut local);
                }
                local
            };
            let batches: Vec<Vec<T>> = std::thread::scope(|scope| {
                let mut chunks = sealed.chunks(sealed.len().div_ceil(workers));
                let first = propagate_panic.then(|| chunks.next().expect("non-empty segments"));
                let collect_chunk = &collect_chunk;
                let handles: Vec<_> = chunks
                    .map(|chunk| scope.spawn(move || collect_chunk(chunk)))
                    .collect();
                if let Some(first) = first {
                    results.extend(collect_chunk(first));
                }
                handles
                    .into_iter()
                    .map(|h| match h.join() {
                        Ok(batch) => batch,
                        Err(panic) if propagate_panic => std::panic::resume_unwind(panic),
                        Err(_) => Vec::new(),
                    })
                    .collect()
            });
            for batch in batches {
                results.extend(batch);
            }
        } else {
            for seg in sealed {
                collect_one(&seg.read(), &mut results);
            }
        }
        results
    }
    fn project_all_zoned_with_stats<T, F>(
        &self,
        zone_preds: &[(&str, ZoneColPred<'_>)],
        workers: usize,
        project: F,
    ) -> (Vec<T>, SegmentScanStats)
    where
        T: Send,
        F: Fn(&UnifiedEntity) -> Option<T> + Sync,
    {
        let mut scan_stats = SegmentScanStats::default();
        let (growing, sealed) = self.segments_at_once();
        if growing.is_some() {
            scan_stats.segments_total += 1;
            scan_stats.segments_scanned += 1;
        }
        let surviving: Vec<_> = sealed
            .iter()
            .filter(|seg_arc| {
                scan_stats.segments_total += 1;
                if !zone_preds.is_empty() && seg_arc.read().can_skip_zone_preds(zone_preds) {
                    scan_stats.segments_pruned += 1;
                    false
                } else {
                    scan_stats.segments_scanned += 1;
                    true
                }
            })
            .collect();
        let results = Self::collect_segments(growing, &surviving, true, workers, |seg, out| {
            out.extend(seg.iter().filter_map(&project));
        });
        (results, scan_stats)
    }
    pub fn scan_entity_visible(snapshot: Option<&SnapshotContext>, entity: &UnifiedEntity) -> bool {
        match snapshot {
            Some(ctx) => entity_visible_with_context(Some(ctx), entity),
            None => {
                !crate::storage::visibility::entity_moderation_hidden(entity) && entity.xmax == 0
            }
        }
    }
    #[inline(always)]
    pub fn scan<F>(&self, snapshot: Option<&SnapshotContext>, filter: F) -> Vec<UnifiedEntity>
    where
        F: Fn(&UnifiedEntity) -> bool + Sync,
    {
        self.scan_dyn(snapshot, &filter)
    }
    pub(super) fn scan_dyn(
        &self,
        snapshot: Option<&SnapshotContext>,
        filter: &(dyn Fn(&UnifiedEntity) -> bool + Sync),
    ) -> Vec<UnifiedEntity> {
        self.query_all_dyn(&|entity| Self::scan_entity_visible(snapshot, entity) && filter(entity))
    }
    #[doc(hidden)]
    #[inline(always)]
    pub fn project_key_entity<T>(
        &self,
        key: &str,
        snapshot: Option<&SnapshotContext>,
        versioned: bool,
        mut project: impl FnMut(&UnifiedEntity) -> T,
    ) -> Option<T> {
        self.project_key_entity_with_metadata(key, snapshot, versioned, |entity, _| project(entity))
    }
    #[doc(hidden)]
    #[inline(always)]
    pub fn project_key_entity_with_metadata<T>(
        &self,
        key: &str,
        snapshot: Option<&SnapshotContext>,
        versioned: bool,
        mut project: impl FnMut(&UnifiedEntity, Option<&Metadata>) -> T,
    ) -> Option<T> {
        let mut best = None;
        self.visit_best_key_entity_with_metadata_dyn(
            key,
            snapshot,
            versioned,
            &mut |entity, metadata| {
                best = Some(project(entity, metadata));
            },
        );
        best
    }
    fn visit_best_key_entity_with_metadata_dyn(
        &self,
        key: &str,
        snapshot: Option<&SnapshotContext>,
        versioned: bool,
        on_new_best: &mut dyn FnMut(&UnifiedEntity, Option<&Metadata>),
    ) -> Option<(u64, u64)> {
        let mut best_rank: Option<(u64, u64)> = None;
        let mut probe = |segment: &GrowingSegment, best_rank: &mut Option<(u64, u64)>| {
            if let Some(entity) = segment.find_key_entity(key, versioned, &mut |entity| {
                !versioned || Self::scan_entity_visible(snapshot, entity)
            }) {
                let rank = (entity.xmin, entity.id.raw());
                if best_rank.is_none_or(|current| rank >= current) {
                    let metadata = segment.get_metadata(entity.id);
                    *best_rank = Some(rank);
                    on_new_best(entity, metadata.as_ref());
                }
            }
        };
        if let Some(growing) = self.growing.read().as_ref() {
            probe(&growing.read(), &mut best_rank);
        }
        for segment in self.sealed.read().iter() {
            if !versioned && best_rank.is_some() {
                break;
            }
            probe(&segment.read(), &mut best_rank);
        }
        best_rank
    }
    fn resident_key_entities(
        &self,
        key: &str,
        snapshot: &SnapshotContext,
    ) -> Vec<(UnifiedEntity, Option<Metadata>)> {
        let mut rows = Vec::new();
        let (growing, sealed) = self.segments_at_once();
        for segment in growing.iter().chain(sealed.iter()) {
            let segment = segment.read();
            segment.find_key_entity(key, true, &mut |entity| {
                if Self::scan_entity_visible(Some(snapshot), entity) {
                    rows.push((entity.clone(), segment.get_metadata(entity.id)));
                }
                false
            });
        }
        rows
    }
    #[doc(hidden)]
    #[inline(always)]
    pub fn visit_queue_dedup(
        &self,
        queue: &str,
        key: Option<&str>,
        now: u64,
        snapshot: Option<&SnapshotContext>,
        mut visit: impl FnMut(&UnifiedEntity) -> bool,
    ) {
        self.visit_queue_dedup_dyn(queue, key, now, snapshot, &mut visit);
    }
    fn visit_queue_dedup_dyn(
        &self,
        queue: &str,
        key: Option<&str>,
        now: u64,
        snapshot: Option<&SnapshotContext>,
        visit: &mut dyn FnMut(&UnifiedEntity) -> bool,
    ) {
        let mut visible = |entity: &UnifiedEntity| {
            (key.is_some() && !Self::scan_entity_visible(snapshot, entity)) || visit(entity)
        };
        let (growing, sealed) = self.segments_at_once();
        for segment in growing.iter().chain(sealed.iter()) {
            if !segment
                .read()
                .visit_queue_dedup(queue, key, now, &mut visible)
            {
                return;
            }
        }
    }
    #[doc(hidden)]
    pub fn scan_graph_kind(
        &self,
        snapshot: Option<&SnapshotContext>,
        kind: GraphEntityKind,
    ) -> Vec<UnifiedEntity> {
        self.query_all_in_segments(&|segment| segment.may_contain_graph_kind(kind), &|entity| {
            Self::scan_entity_visible(snapshot, entity) && kind.matches(&entity.kind)
        })
    }
    fn scan_segment_batches(
        &self,
        seg_filter: &dyn Fn(&GrowingSegment) -> bool,
        mut before_work: &mut dyn FnMut() -> bool,
        on_batch: &mut dyn FnMut(&[EntityId], &mut dyn FnMut() -> bool) -> bool,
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
                if seg_filter(&view) {
                    segments.push((Arc::clone(segment), view.scan_cursor()));
                }
            }
            segments
        };
        let mut ids = [EntityId::new(0); SCAN_BATCH_SIZE];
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
                if !before_work() || !on_batch(&ids[..count], before_work) {
                    return false;
                }
            }
        }
        true
    }
    #[doc(hidden)]
    #[inline(always)]
    pub fn scan_graph_batches(
        &self,
        snapshot: Option<&SnapshotContext>,
        kind: GraphEntityKind,
        mut before_work: impl FnMut() -> bool,
        mut consume: impl FnMut(Vec<UnifiedEntity>) -> bool,
    ) -> bool {
        self.scan_graph_batches_dyn(snapshot, kind, &mut before_work, &mut consume)
    }
    fn scan_graph_batches_dyn(
        &self,
        snapshot: Option<&SnapshotContext>,
        kind: GraphEntityKind,
        before_work: &mut dyn FnMut() -> bool,
        consume: &mut dyn FnMut(Vec<UnifiedEntity>) -> bool,
    ) -> bool {
        self.scan_segment_batches(
            &|seg| seg.may_contain_graph_kind(kind),
            before_work,
            &mut |ids, before_work| {
                let mut batch = vec![None; ids.len()];
                self.for_each_id_dyn(ids, &mut |pos, entity| {
                    if kind.matches(&entity.kind) && Self::scan_entity_visible(snapshot, entity) {
                        batch[pos] = Some(entity.clone());
                    }
                });
                before_work() && consume(batch.into_iter().flatten().collect())
            },
        )
    }
    #[doc(hidden)]
    #[inline(always)]
    pub fn scan_graph_candidates_for_each<F>(
        &self,
        snapshot: Option<&SnapshotContext>,
        kind: GraphEntityKind,
        mut before_segment: impl FnMut() -> bool,
        mut callback: F,
    ) where
        F: FnMut(&UnifiedEntity) -> bool,
    {
        self.scan_graph_candidates_for_each_dyn(snapshot, kind, &mut before_segment, &mut callback);
    }
    fn scan_graph_candidates_for_each_dyn(
        &self,
        snapshot: Option<&SnapshotContext>,
        kind: GraphEntityKind,
        before_segment: &mut dyn FnMut() -> bool,
        callback: &mut dyn FnMut(&UnifiedEntity) -> bool,
    ) {
        self.for_each_entity_in_segments(
            &|segment| segment.may_contain_graph_kind(kind),
            before_segment,
            &mut |entity| !Self::scan_entity_visible(snapshot, entity) || callback(entity),
        );
    }
    #[doc(hidden)]
    #[inline(always)]
    pub fn for_each_entity_near_graph(&self, mut callback: impl FnMut(&UnifiedEntity) -> bool) {
        self.for_each_entity_near_graph_dyn(&mut callback);
    }
    fn for_each_entity_near_graph_dyn(&self, callback: &mut dyn FnMut(&UnifiedEntity) -> bool) {
        self.for_each_entity_in_segments(
            &|segment| {
                segment.may_contain_graph_kind(GraphEntityKind::Node)
                    || segment.may_contain_graph_kind(GraphEntityKind::Edge)
            },
            &mut || true,
            callback,
        );
    }
    #[inline(always)]
    pub fn scan_for_each<F>(&self, snapshot: Option<&SnapshotContext>, mut callback: F)
    where
        F: FnMut(&UnifiedEntity) -> bool,
    {
        self.scan_for_each_dyn(snapshot, &mut callback);
    }
    fn scan_for_each_dyn(
        &self,
        snapshot: Option<&SnapshotContext>,
        callback: &mut dyn FnMut(&UnifiedEntity) -> bool,
    ) {
        self.for_each_entity_dyn(&mut |entity| {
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
    #[doc(hidden)]
    pub fn physical_scan_batch(
        &self,
        cursor: &mut PhysicalScanCursor,
        work_left: &mut usize,
    ) -> Vec<EntityId> {
        let mut ids = Vec::with_capacity(SCAN_BATCH_SIZE.min(*work_left));
        while !cursor.finished() && *work_left > 0 {
            let (source, position) = &mut cursor.sources[cursor.source];
            let Some(segment) = (!position.finished()).then(|| source.upgrade()).flatten() else {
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
    #[doc(hidden)]
    #[inline(always)]
    pub fn scan_batches(
        &self,
        snapshot: Option<&SnapshotContext>,
        mut before_work: impl FnMut() -> bool,
        mut consume: impl FnMut(&[UnifiedEntity]) -> bool,
    ) -> bool {
        self.scan_batches_where(
            &|entity| Self::scan_entity_visible(snapshot, entity),
            &mut before_work,
            &mut consume,
        )
    }
    #[doc(hidden)]
    #[inline(always)]
    pub fn scan_physical_batches(
        &self,
        mut before_work: impl FnMut() -> bool,
        mut consume: impl FnMut(&[UnifiedEntity]) -> bool,
    ) -> bool {
        self.scan_batches_where(&|_| true, &mut before_work, &mut consume)
    }
    fn scan_batches_where(
        &self,
        keep: &dyn Fn(&UnifiedEntity) -> bool,
        before_work: &mut dyn FnMut() -> bool,
        consume: &mut dyn FnMut(&[UnifiedEntity]) -> bool,
    ) -> bool {
        let mut batch = Vec::new();
        self.scan_segment_batches(&|_| true, before_work, &mut |ids, before_work| {
            batch.clear();
            batch.reserve(ids.len());
            self.for_each_id_dyn(ids, &mut |_, entity| {
                if keep(entity) {
                    batch.push(entity.clone());
                }
            });
            before_work() && consume(&batch)
        })
    }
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
    pub(super) fn fast_resident_visibility(
        &self,
        snapshot: Option<&SnapshotContext>,
    ) -> (Option<Arc<Vec<String>>>, Option<u64>) {
        let no_mod_schema = self.column_schema().filter(|cols| {
            !cols
                .iter()
                .any(|c| c == super::visibility::MODERATION_STATUS_FIELD)
        });
        let fast_mvcc_xid = snapshot.and_then(|ctx| {
            (!ctx.is_as_of
                && ctx.branch.is_none()
                && ctx.serializable_reader.is_none()
                && ctx.own_xids.is_empty()
                && ctx.snapshot.in_progress.is_empty()
                && !ctx.manager.has_aborted_xids())
            .then_some(ctx.snapshot.xid)
        });
        (no_mod_schema, fast_mvcc_xid)
    }
    #[inline(always)]
    pub(super) fn scan_entity_visible_fast(
        snapshot: Option<&SnapshotContext>,
        no_mod_schema: Option<&Arc<Vec<String>>>,
        fast_mvcc_xid: Option<u64>,
        entity: &UnifiedEntity,
    ) -> bool {
        let mod_safe = no_mod_schema.is_some_and(|schema_arc| {
            entity.data.as_row().is_some_and(|row| {
                row.named.is_none()
                    && row
                        .schema
                        .as_ref()
                        .is_some_and(|s| Arc::ptr_eq(s, schema_arc))
            })
        });
        if mod_safe {
            if let Some(snap_xid) = fast_mvcc_xid {
                if entity.xmax == 0 && !entity.has_aux() {
                    return entity.xmin <= snap_xid;
                }
            } else if snapshot.is_none() {
                return true;
            }
        }
        Self::scan_entity_visible(snapshot, entity)
    }
    pub fn scan_fold_with_workers<T, FInit, FFold, FReduce>(
        &self,
        snapshot: Option<&SnapshotContext>,
        workers: usize,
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
        let (growing, mut segments) = self.segments_at_once();
        if let Some(growing) = growing {
            segments.insert(0, growing);
        }
        let (no_mod_schema, fast_mvcc_xid) = self.fast_resident_visibility(snapshot);
        let no_mod_ref = no_mod_schema.as_ref();
        let scan_slice = |entities: &[UnifiedEntity]| {
            let mut local = init();
            for entity in entities {
                if Self::scan_entity_visible_fast(snapshot, no_mod_ref, fast_mvcc_xid, entity) {
                    fold(&mut local, entity);
                }
            }
            local
        };
        let scan = |segments: &[Arc<ShardedRwLock<GrowingSegment>>]| {
            let mut local = init();
            for seg in segments {
                seg.read_fast().for_each_fast(|entity| {
                    if Self::scan_entity_visible_fast(snapshot, no_mod_ref, fast_mvcc_xid, entity) {
                        fold(&mut local, entity);
                    }
                    true
                });
            }
            local
        };
        #[cfg(target_arch = "wasm32")]
        let _ = (workers, reduce, scan_slice);
        #[cfg(not(target_arch = "wasm32"))]
        if workers > 1 && segments.len() > 1 {
            let workers = workers
                .min(segments.len())
                .min(rayon::current_num_threads());
            let mut partials = Vec::with_capacity(workers - 1);
            partials.resize_with(workers - 1, || None);
            let first = rayon::in_place_scope(|scope| {
                let scan = &scan;
                for (i, slot) in partials.iter_mut().enumerate() {
                    let chunk = &segments
                        [segments.len() * (i + 1) / workers..segments.len() * (i + 2) / workers];
                    scope.spawn(move |_| *slot = Some(scan(chunk)));
                }
                scan(&segments[..segments.len() / workers])
            });
            return partials.into_iter().fold(first, |acc, partial| {
                reduce(acc, partial.expect("segment scan completed"))
            });
        } else if workers > 1 && segments.len() == 1 {
            let guard = segments[0].read_fast();
            if let Some((slice, has_deleted)) = guard.flat_slice_and_has_deleted() {
                const MIN_PARALLEL_FLAT_ROWS: usize = 16_384;
                let n = slice.len();
                let eff_workers = workers
                    .min(n / (MIN_PARALLEL_FLAT_ROWS / 2))
                    .min(rayon::current_num_threads());
                if n >= MIN_PARALLEL_FLAT_ROWS && eff_workers > 1 {
                    guard.note_full_walk();
                    let guard_ref = &*guard;
                    let scan_flat_chunk = |entities: &[UnifiedEntity]| {
                        if !has_deleted {
                            return scan_slice(entities);
                        }
                        let mut local = init();
                        for entity in entities {
                            if !guard_ref.is_deleted_id(entity.id)
                                && Self::scan_entity_visible_fast(
                                    snapshot,
                                    no_mod_ref,
                                    fast_mvcc_xid,
                                    entity,
                                )
                            {
                                fold(&mut local, entity);
                            }
                        }
                        local
                    };
                    let mut partials = Vec::with_capacity(eff_workers - 1);
                    partials.resize_with(eff_workers - 1, || None);
                    let mut first = rayon::in_place_scope(|scope| {
                        let scan_flat_chunk = &scan_flat_chunk;
                        for (i, slot) in partials.iter_mut().enumerate() {
                            let start = n * (i + 1) / eff_workers;
                            let end = n * (i + 2) / eff_workers;
                            let chunk = &slice[start..end];
                            scope.spawn(move |_| *slot = Some(scan_flat_chunk(chunk)));
                        }
                        scan_flat_chunk(&slice[..n / eff_workers])
                    });
                    guard.for_each_overflow_fast(|entity| {
                        if Self::scan_entity_visible_fast(
                            snapshot,
                            no_mod_ref,
                            fast_mvcc_xid,
                            entity,
                        ) {
                            fold(&mut first, entity);
                        }
                        true
                    });
                    return partials.into_iter().fold(first, |acc, partial| {
                        reduce(acc, partial.expect("flat chunk scan completed"))
                    });
                }
            }
        }
        scan(&segments)
    }
    #[inline(always)]
    pub fn scan_resident_if_all_visible(
        &self,
        snapshot: Option<&SnapshotContext>,
        mut visit: impl FnMut(&UnifiedEntity) -> bool,
    ) -> Option<SegmentScanStats> {
        self.scan_resident_if_all_visible_dyn(snapshot, &mut visit)
    }
    fn scan_resident_if_all_visible_dyn(
        &self,
        snapshot: Option<&SnapshotContext>,
        visit: &mut dyn FnMut(&UnifiedEntity) -> bool,
    ) -> Option<SegmentScanStats> {
        if self.has_backing() {
            return None;
        }
        let mut complete = true;
        let stats = self.for_each_entity_zoned_with_stats_dyn(&[], &mut |entity| {
            complete = Self::scan_entity_visible(snapshot, entity) && visit(entity);
            complete
        });
        (complete && !self.has_backing()).then_some(stats)
    }
    #[inline(always)]
    pub fn scan_for_each_zoned_with_stats<F>(
        &self,
        snapshot: Option<&SnapshotContext>,
        zone_preds: &[(&str, ZoneColPred<'_>)],
        mut callback: F,
    ) -> SegmentScanStats
    where
        F: FnMut(&UnifiedEntity) -> bool,
    {
        self.scan_for_each_zoned_with_stats_dyn(snapshot, zone_preds, &mut callback)
    }
    fn scan_for_each_zoned_with_stats_dyn(
        &self,
        snapshot: Option<&SnapshotContext>,
        zone_preds: &[(&str, ZoneColPred<'_>)],
        callback: &mut dyn FnMut(&UnifiedEntity) -> bool,
    ) -> SegmentScanStats {
        self.for_each_entity_zoned_with_stats_dyn(zone_preds, &mut |entity| {
            !Self::scan_entity_visible(snapshot, entity) || callback(entity)
        })
    }
    #[inline(always)]
    pub fn scan_zoned_with_stats<F>(
        &self,
        snapshot: Option<&SnapshotContext>,
        zone_preds: &[(&str, ZoneColPred<'_>)],
        filter: F,
    ) -> (Vec<UnifiedEntity>, SegmentScanStats)
    where
        F: Fn(&UnifiedEntity) -> bool + Sync,
    {
        self.scan_zoned_with_stats_dyn(snapshot, zone_preds, &filter)
    }
    fn scan_zoned_with_stats_dyn(
        &self,
        snapshot: Option<&SnapshotContext>,
        zone_preds: &[(&str, ZoneColPred<'_>)],
        filter: &(dyn Fn(&UnifiedEntity) -> bool + Sync),
    ) -> (Vec<UnifiedEntity>, SegmentScanStats) {
        self.query_all_zoned_with_stats_dyn(zone_preds, &|entity| {
            Self::scan_entity_visible(snapshot, entity) && filter(entity)
        })
    }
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
        self.project_all_zoned_with_stats(zone_preds, usize::MAX, |entity| {
            if Self::scan_entity_visible(snapshot, entity) {
                project(entity)
            } else {
                None
            }
        })
    }
    #[inline(always)]
    pub fn query_all<F>(&self, filter: F) -> Vec<UnifiedEntity>
    where
        F: Fn(&UnifiedEntity) -> bool + Sync,
    {
        self.query_all_dyn(&filter)
    }
    pub(super) fn query_all_dyn(
        &self,
        filter: &(dyn Fn(&UnifiedEntity) -> bool + Sync),
    ) -> Vec<UnifiedEntity> {
        let mut entities = self.query_all_in_segments(&|_| true, filter);
        self.restore_owned_row_schemas(entities.iter_mut());
        entities
    }
    fn query_all_in_segments(
        &self,
        segment_filter: &(dyn Fn(&GrowingSegment) -> bool + Sync),
        filter: &(dyn Fn(&UnifiedEntity) -> bool + Sync),
    ) -> Vec<UnifiedEntity> {
        let (growing, sealed) = self.segments_at_once();
        let sealed_refs: Vec<_> = sealed.iter().collect();
        Self::collect_segments(growing, &sealed_refs, false, usize::MAX, |seg, out| {
            if segment_filter(seg) {
                out.extend(seg.iter().filter(|e| filter(e)).cloned());
            }
        })
    }
    pub fn bloom_may_contain_key(&self, key: &[u8]) -> bool {
        if let Some(growing_arc) = self.growing.read().as_ref() {
            if growing_arc.read().may_contain_exact_key(key) {
                return true;
            }
        } else {
            return true;
        }
        self.sealed
            .read()
            .iter()
            .any(|seg| seg.read().may_contain_exact_key(key))
    }
    pub fn filter_metadata(&self, filters: &[(String, MetadataFilter)]) -> Vec<EntityId> {
        let (growing, sealed) = self.segments_at_once();
        growing
            .iter()
            .chain(sealed.iter())
            .flat_map(|seg| seg.read().filter_metadata(filters))
            .collect()
    }
    pub fn get_by_kind(&self, kind: &str) -> Vec<UnifiedEntity> {
        let mut results = Vec::new();
        let (growing, sealed) = self.segments_at_once();
        for seg in growing.iter().chain(sealed.iter()) {
            results.extend(seg.read().iter_kind(kind).cloned());
        }
        results
    }
    pub fn compact_resident_tombstones(&self, clear_checkpoint_mutations: bool) -> usize {
        self.compact_resident_tombstones_within(SCAN_END_WAIT, clear_checkpoint_mutations)
    }
    fn compact_resident_tombstones_within(
        &self,
        wait: Duration,
        clear_checkpoint_mutations: bool,
    ) -> usize {
        let mut compact = |segment: &mut GrowingSegment, may_move_rows| {
            if may_move_rows || !segment.has_deleted_rows() {
                segment.compact_dead_tombstones(clear_checkpoint_mutations);
            } else if clear_checkpoint_mutations {
                segment.forget_checkpoint_mutations();
            }
            false
        };
        self.for_each_segment_to_compact(wait, &mut compact, &|| {})
    }
    pub fn free_deleted_rows(&self, only_empty: bool, freed: impl Fn()) {
        let mut free = |segment: &mut GrowingSegment, may_move_rows| {
            let frees = may_move_rows
                && segment.has_deleted_rows()
                && (!only_empty || segment.live_entity_count() == 0);
            if frees {
                segment.compact_dead_tombstones(false);
            }
            frees
        };
        self.for_each_segment_to_compact(Duration::ZERO, &mut free, &freed);
    }
    pub fn has_deleted_rows(&self) -> bool {
        let (growing, sealed) = self.segments_at_once();
        growing
            .iter()
            .chain(sealed.iter())
            .any(|segment| segment.read().has_deleted_rows())
    }
    fn for_each_segment_to_compact(
        &self,
        wait: Duration,
        visit: &mut dyn FnMut(&mut GrowingSegment, bool) -> bool,
        freed: &dyn Fn(),
    ) -> usize {
        let give_up = Instant::now() + wait;
        let segments: Vec<Weak<ShardedRwLock<GrowingSegment>>> = {
            let growing = self.growing.read();
            let sealed = self.sealed.read();
            growing
                .iter()
                .chain(sealed.iter())
                .map(Arc::downgrade)
                .collect()
        };
        let mut left = 0;
        for wanted in segments {
            loop {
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
                if !held.read().has_deleted_rows() || Instant::now() >= give_up {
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
    pub fn count(&self) -> usize {
        self.total_entities_atomic.load(Ordering::Relaxed) as usize
    }
    #[inline]
    pub fn sealed_segment_count(&self) -> usize {
        self.sealed.read().len()
    }
    #[inline]
    pub fn has_at_most_one_resident_segment(&self) -> bool {
        let growing = self.growing.read();
        let sealed = self.sealed.read();
        growing
            .iter()
            .chain(sealed.iter())
            .filter(|seg| seg.entity_count() > 0)
            .take(2)
            .count()
            <= 1
    }
    pub fn segment_ids(&self) -> Vec<SegmentId> {
        let (growing, sealed) = self.segments_at_once();
        growing
            .iter()
            .chain(sealed.iter())
            .map(|s| s.read().id())
            .chain(self.archived.read().iter().copied())
            .collect()
    }
    #[inline]
    #[allow(clippy::unused_self)]
    fn emit(&self, _event: LifecycleEvent) {}
    pub fn drain_events(&self) -> Vec<LifecycleEvent> {
        std::mem::take(&mut *self.events.write())
    }
    pub fn run_maintenance(&self) -> Result<(), SegmentError> {
        self.maybe_seal_growing()?;
        if self.config.enable_consolidation {
            self.consolidation_tick();
        }
        Ok(())
    }
    fn consolidation_tick(&self) {
        let running = self.consolidation.read().is_some();
        if !running && !self.start_consolidation() {
            return;
        }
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
    fn start_consolidation(&self) -> bool {
        let sources = self.select_candidates();
        self.start_consolidation_from_sources(sources)
    }
    fn start_consolidation_from_sources(&self, sources: Vec<SegmentId>) -> bool {
        if sources.len() < 2 && !self.candidates_carry_tombstones(&sources) {
            return false;
        }
        let (merged_id, merged) = self.new_growing_segment();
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
    pub fn pressure_consolidation_tick(&self) -> bool {
        if !self.config.enable_consolidation {
            return false;
        }
        let running = self.consolidation.read().is_some();
        if !running {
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
    fn select_candidates(&self) -> Vec<SegmentId> {
        let sealed = self.sealed.read();
        if sealed.is_empty() {
            return Vec::new();
        }
        if sealed.len() > self.config.max_sealed_segments {
            return sealed.iter().map(|segment| segment.read().id()).collect();
        }
        let (mut live, mut tombstones, mut held, mut reclaimable) = (0usize, 0usize, 0u64, 0u64);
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
        let ratio = |num: u64, den: u64| {
            if den == 0 {
                0.0
            } else {
                num as f64 / den as f64
            }
        };
        if ratio(tombstones as u64, (live + tombstones) as u64) >= CONSOLIDATION_TOMBSTONE_RATIO
            || ratio(reclaimable, held) >= CONSOLIDATION_FRAGMENTATION_RATIO
        {
            dirty
        } else {
            Vec::new()
        }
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
    fn copy_bounded(&self, run: &mut Consolidation) {
        let mut budget = self.config.consolidation_entities_per_tick;
        while budget > 0 && run.cursor < run.sources.len() {
            let source_id = run.sources[run.cursor].id;
            let Some(source_arc) = self.sealed_segment(source_id) else {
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
    use super::*;
    use crate::storage::collection_read::{CollectionCursor, CollectionRead, EncodedRecord};
    use crate::storage::error::StoreError;
    use crate::storage::segment::{CHECKPOINT_JOURNALS_READ, CHECKPOINT_MUTATIONS_MAX};
    use crate::transaction::snapshot::{Snapshot, SnapshotManager};
    use std::sync::mpsc;
    use std::thread;
    struct EmptyBacking;
    impl CollectionRead for EmptyBacking {
        fn get_record(&self, _: EntityId, _: usize) -> Result<Option<EncodedRecord>, StoreError> {
            Ok(None)
        }
        fn cursor(&self) -> Result<Box<dyn CollectionCursor + '_>, StoreError> {
            Err(std::io::Error::other("not read").into())
        }
        fn owned_cursor(&self) -> Result<Box<dyn CollectionCursor>, StoreError> {
            Err(std::io::Error::other("not read").into())
        }
    }
    fn eid(n: u64) -> EntityId {
        EntityId::new(n)
    }
    fn tbl(c: &str, n: u64, cols: Vec<Value>) -> UnifiedEntity {
        UnifiedEntity::table_row(eid(n), c, n, cols)
    }
    fn row_named(c: &str, n: u64, vals: Vec<Value>, names: &[&str]) -> UnifiedEntity {
        let mut e = tbl(c, n, vec![]);
        e.data = EntityData::Row(RowData::with_names(
            vals,
            names.iter().map(|s| (*s).into()).collect(),
        ));
        e
    }
    fn ver(mut e: UnifiedEntity, xmin: u64, xmax: u64) -> UnifiedEntity {
        e.set_xmin(xmin);
        e.set_xmax(xmax);
        e
    }
    fn ver_tbl(c: &str, n: u64, cols: Vec<Value>, xmin: u64, xmax: u64) -> UnifiedEntity {
        ver(tbl(c, n, cols), xmin, xmax)
    }
    fn ts_row(n: u64, val: i64) -> UnifiedEntity {
        row_named("events", n, vec![Value::Integer(val)], &["ts"])
    }
    fn vec_e(c: &str, n: u64, v: Vec<f32>) -> UnifiedEntity {
        UnifiedEntity::vector(eid(n), c, v)
    }
    fn node_e(c: &str, n: u64, label: &str) -> UnifiedEntity {
        UnifiedEntity::graph_node(eid(n), c, label, HashMap::new())
    }
    fn step_edge(n: u64) -> UnifiedEntity {
        UnifiedEntity::graph_edge(eid(n), "step", "2000", "3000", 1.0, HashMap::new())
    }
    fn meta_kv(k: &str, v: MetadataValue) -> Metadata {
        let mut m = Metadata::new();
        m.set(k, v);
        m
    }
    fn set_md(m: &SegmentManager, id: EntityId, k: &str, v: MetadataValue) {
        m.set_metadata(id, meta_kv(k, v)).unwrap();
    }
    fn set_os(m: &SegmentManager, id: EntityId, v: &str) {
        set_md(m, id, "os", MetadataValue::String(v.into()));
    }
    fn stamp_xmax(m: &SegmentManager, id: EntityId, xmax: u64) {
        let mut r = m.get(id).unwrap();
        r.set_xmax(xmax);
        m.update(r).unwrap();
    }
    fn try_delta(m: &SegmentManager) -> Option<()> {
        m.try_with_unshared_backing_delta(7, 8, |_| ((), None))
    }
    fn ins_seq(m: &SegmentManager, n: u64) -> EntityId {
        let e = UnifiedEntity::table_row(
            m.next_entity_id(),
            "users",
            n,
            vec![Value::Integer(n as i64)],
        );
        m.insert(e).unwrap()
    }
    fn bulk_users(m: &SegmentManager, r: std::ops::RangeInclusive<u64>) {
        m.bulk_insert(r.map(|id| tbl("users", id, vec![])).collect())
            .unwrap();
    }
    fn drain_physical(
        m: &SegmentManager,
        c: &mut PhysicalScanCursor,
        step: usize,
    ) -> HashSet<EntityId> {
        let mut out = HashSet::new();
        while !c.finished() {
            let mut budget = step;
            out.extend(m.physical_scan_batch(c, &mut budget));
        }
        out
    }
    fn id_set(es: Vec<UnifiedEntity>) -> HashSet<EntityId> {
        es.into_iter().map(|e| e.id).collect()
    }
    fn raw_ids(es: &[UnifiedEntity]) -> Vec<u64> {
        es.iter().map(|e| e.id.raw()).collect()
    }
    fn assert_scan_stats(s: SegmentScanStats, total: u64, scanned: u64, pruned: u64) {
        assert_eq!(
            (s.segments_total, s.segments_scanned, s.segments_pruned),
            (total, scanned, pruned)
        );
    }
    fn snap_with(
        snapshot: Snapshot,
        manager: Arc<SnapshotManager>,
        own: &[u64],
    ) -> SnapshotContext {
        SnapshotContext {
            branch: None,
            snapshot,
            manager,
            own_xids: own.iter().copied().collect(),
            requires_index_fallback: false,
            hidden_writers_only: false,
            is_as_of: false,
            serializable_reader: None,
            hlc_read: None,
        }
    }
    fn snap_ctx(xid: u64, in_prog: &[u64], own: &[u64]) -> SnapshotContext {
        let s = Snapshot {
            xid,
            in_progress: in_prog.iter().copied().collect(),
        };
        snap_with(s, Arc::new(SnapshotManager::new()), own)
    }
    fn mgr_max(c: &str, max_entities: usize) -> SegmentManager {
        let mut cfg = ManagerConfig::default();
        cfg.segment_config.max_entities = max_entities;
        SegmentManager::with_config(c, cfg)
    }
    fn mgr_cfg(c: &str, max_sealed: usize, per_tick: usize) -> SegmentManager {
        SegmentManager::with_config(
            c,
            ManagerConfig {
                max_sealed_segments: max_sealed,
                consolidation_entities_per_tick: per_tick,
                ..Default::default()
            },
        )
    }
    fn scan_all(
        m: &SegmentManager,
        s: Option<&SnapshotContext>,
        f: impl FnMut(&[UnifiedEntity]) -> bool,
    ) -> bool {
        m.scan_batches(s, || true, f)
    }
    fn scan_ids(m: &SegmentManager, snap: Option<&SnapshotContext>) -> Vec<u64> {
        let mut out = Vec::new();
        assert!(scan_all(m, snap, |b| {
            out.extend(raw_ids(b));
            true
        }));
        out.sort_unstable();
        out
    }
    fn del_first(m: &SegmentManager, ids: &[EntityId], n: usize) {
        for &id in ids.iter().take(n) {
            assert!(m.delete(id).unwrap());
        }
    }
    fn table_row_ids(entities: Vec<UnifiedEntity>) -> Vec<u64> {
        entities
            .into_iter()
            .filter_map(|e| match e.kind {
                EntityKind::TableRow { row_id, .. } => Some(row_id),
                _ => None,
            })
            .collect()
    }
    #[test]
    fn legacy_physical_root_cache_checks_seed_and_row_revision() {
        let m = SegmentManager::new("events");
        assert_eq!(m.cached_physical_root(1, || 10), 10);
        assert_eq!(m.cached_physical_root(1, || 11), 10);
        assert_eq!(m.cached_physical_root(2, || 20), 20);
        m.insert(tbl("events", 1, vec![])).unwrap();
        assert_eq!(m.cached_physical_root(2, || 30), 30);
    }
    #[test]
    fn a_summary_shows_what_a_walk_shows() {
        use crate::storage::entity::{CrossRef, EntityKinds, RefType};
        let m = SegmentManager::new("events");
        let row = |id| tbl("events", id, vec![]);
        let vector = |id| {
            let mut e = row(id);
            e.kind = EntityKind::Vector {
                collection: "events".into(),
            };
            e
        };
        let linked = |id, links: u64| {
            let mut e = row(id);
            for t in 0..links {
                e.add_cross_ref(CrossRef::new(
                    eid(id),
                    eid(t + 1),
                    "events",
                    RefType::RelatedTo,
                ));
            }
            e
        };
        let check = |visits: bool| {
            let (mut kinds, mut cross_refs) = (EntityKinds::default(), 0);
            m.for_each_entity(|e| {
                kinds.insert(EntityKinds::of(&e.kind));
                cross_refs += e.cross_refs().len();
                true
            });
            let s = m.resident_summary();
            assert_eq!(s.kinds, kinds);
            assert_eq!(s.cross_refs, cross_refs);
            assert_eq!(s.visited != 0, visits);
            cross_refs
        };
        check(false);
        m.insert(row(1)).unwrap();
        m.bulk_insert((2..=9).map(row).collect()).unwrap();
        check(false);
        m.delete(eid(3)).unwrap();
        m.update(row(4)).unwrap();
        check(false);
        m.seal_current().unwrap();
        m.insert(row(20)).unwrap();
        check(false);
        m.update(linked(20, 2)).unwrap();
        assert_eq!(check(true), 2);
        m.update(linked(20, 1)).unwrap();
        assert_eq!(check(true), 1);
        m.bulk_insert(vec![linked(21, 3), row(22), linked(23, 1)])
            .unwrap();
        assert_eq!(check(true), 5);
        m.delete(eid(21)).unwrap();
        assert_eq!(check(true), 2);
        m.seal_current().unwrap();
        m.insert(vector(30)).unwrap();
        check(true);
        m.insert(row(31)).unwrap();
        check(true);
        m.delete(eid(30)).unwrap();
        check(true);
    }
    #[test]
    fn full_row_hints_drop_the_oldest_ones_only() {
        let mut hints = LiveRowVersionHints::default();
        for r in 1..=25 {
            hints.remember(eid(r), eid(r + 100), 10);
            for recent in r.saturating_sub(4).max(1)..=r {
                assert_eq!(hints.get(eid(recent)), Some(eid(recent + 100)));
            }
            assert!(hints.newer.len() + hints.older.len() <= 10);
        }
        assert_eq!(hints.get(eid(1)), None);
        hints.remember(eid(20), eid(500), 10);
        assert_eq!(hints.get(eid(20)), Some(eid(500)));
        let mut hints = LiveRowVersionHints::default();
        for r in 1..=3 {
            hints.remember(eid(r), eid(r + 100), 10);
        }
        assert!(hints.remember_walked(eid(2), eid(9), 10));
        for r in 11..=15 {
            assert!(hints.remember_walked(eid(r), eid(r + 100), 10));
        }
        assert!(!hints.remember_walked(eid(16), eid(116), 10));
        assert_eq!(hints.get(eid(2)), Some(eid(102)));
        assert_eq!(hints.get(eid(15)), Some(eid(115)));
        assert_eq!(hints.get(eid(16)), None);
    }
    #[test]
    fn resident_count_visits_only_the_segment_with_an_aborted_writer() {
        let m = SegmentManager::new("events");
        let txns = Arc::new(SnapshotManager::new());
        let ins = |id, xid| m.insert(ver_tbl("events", id, vec![], xid, 0)).unwrap();
        let committed = txns.allocate_committed_xid();
        for id in 1..=4 {
            ins(id, committed);
        }
        m.seal_current().unwrap();
        let aborted = txns.begin();
        ins(5, aborted);
        txns.rollback(aborted);
        for seal in [false, true] {
            if seal {
                m.seal_current().unwrap();
                ins(6, txns.allocate_committed_xid());
            }
            let ctx = snap_with(txns.fresh_read_snapshot(), txns.clone(), &[]);
            let scan = m.resident_row_count(Some(&ctx)).unwrap();
            assert_eq!(scan.matched, if seal { 5 } else { 4 });
            assert_eq!(scan.resident, 1);
            assert_eq!(scan.matched, m.scan(Some(&ctx), |_| true).len() as u64);
        }
    }
    #[test]
    fn resident_count_tracks_replacements_deletes_and_consolidation() {
        let m = growing_tombstones_fixture();
        let check = || {
            let exp = m.scan(None, |_| true).len() as u64;
            assert_eq!(m.resident_row_count(None).map(|c| c.matched), Some(exp));
        };
        check();
        m.force_seal().unwrap();
        for _ in 0..8 {
            m.run_maintenance().unwrap();
            check();
        }
        let mut row = m.scan(None, |_| true).pop().unwrap();
        row.set_xmax(12);
        m.update(row.clone()).unwrap();
        check();
        row.set_xmax(0);
        m.update(row).unwrap();
        check();
    }
    #[test]
    fn private_restore_accepts_unordered_ids_and_rejects_duplicates_after_sealing() {
        let m = SegmentManager::new("events");
        let row = |id| UnifiedEntity::table_row(eid(id), "events", 1, vec![]);
        for id in [9, 3, u64::MAX] {
            m.restore_private_snapshot_entity(row(id)).unwrap();
        }
        m.seal_current().unwrap();
        m.restore_private_snapshot_entity(row(7)).unwrap();
        for id in [9, 3, 7, u64::MAX] {
            assert!(matches!(m.restore_private_snapshot_entity(row(id)),
                Err(SegmentError::AlreadyExists(dup)) if dup.raw() == id));
        }
        assert_eq!(m.count(), 4);
    }
    #[test]
    fn a_removal_confirmed_while_a_reader_holds_the_backing_stays_confirmed() {
        let m = SegmentManager::new("rows");
        m.install_backing(Arc::new(EmptyBacking), 7, 1, 128 * 1024, 3);
        let logged = eid(2);
        m.remember_backing_delete(logged);
        {
            let _reader = m.backing.read();
            m.confirm_logged_removals(&[logged]);
        }
        let seen = m.try_with_unshared_backing_delta(7, 8, |rem| (rem.contains(&logged), None));
        assert_eq!(seen, Some(true));
        m.remember_backing_delete(eid(3));
        assert!(try_delta(&m).is_none());
        assert_eq!(
            m.backing_delta_refusal(7, 8).reason(),
            "rows were removed without a WAL record"
        );
    }
    #[test]
    fn a_delta_outwaits_a_scan_of_a_large_base_but_not_of_a_small_one() {
        let scan = Duration::from_millis(250);
        let timed = std::env::var_os("REDDB_TEST_WALL_BUDGETS").is_some();
        for (rows, wait_ms, outwaits) in [(40_000u64, 1_000, true), (3, 50, false)] {
            let m = Arc::new(SegmentManager::new("rows"));
            m.install_backing(Arc::new(EmptyBacking), 7, 1, 128 * 1024, rows);
            assert_eq!(m.count() as u64, rows);
            let wait = m.backing_delta_wait(Duration::MAX);
            assert_eq!(wait, Duration::from_millis(wait_ms));
            assert_eq!(wait > scan, outwaits);
            assert_eq!(m.backing_delta_wait(scan), wait.min(scan));
            if !timed {
                let base = m.backing.read();
                let w = Arc::clone(&m);
                let blocked = thread::spawn(move || try_delta(&w));
                assert!(blocked.join().unwrap().is_none());
                drop(base);
                assert!(try_delta(&m).is_some());
                continue;
            }
            let (reading, started) = mpsc::channel();
            let rm = Arc::clone(&m);
            let reader = thread::spawn(move || {
                let _base = rm.backing.read();
                reading.send(()).unwrap();
                thread::sleep(scan);
            });
            started.recv().unwrap();
            assert_eq!(try_delta(&m).is_some(), outwaits);
            reader.join().unwrap();
        }
    }
    #[test]
    fn recovery_view_projection_keeps_schema_bounds_without_retaining_rows_or_identities() {
        for collection in ["rows", "red_internal"] {
            let m = SegmentManager::new(collection);
            let identities = m.identity_counters();
            for id in 1..=18 {
                let field = format!("field_{id}");
                let mut e = tbl(collection, id, vec![]);
                e.data = EntityData::Row(RowData {
                    named: Some(Box::new(HashMap::from([
                        (field.clone(), Value::Integer(id as i64)),
                        ("id".into(), Value::Integer(id as i64)),
                    ]))),
                    ..Default::default()
                });
                m.restore_snapshot_row_layout(&mut e);
                let row = e.data.as_row().unwrap();
                assert_eq!(row.get_field(&field), Some(&Value::Integer(id as i64)));
                assert_eq!(row.get_field("id"), Some(&Value::Integer(id as i64)));
                assert_eq!(
                    row.named.is_some(),
                    collection.starts_with("red_") || id > 16
                );
            }
            assert_eq!(m.count(), 0);
            assert_eq!(m.identity_counters(), identities);
            assert_eq!(
                m.recovery_row_schemas.read().len(),
                if collection == "rows" { 16 } else { 0 }
            );
        }
    }
    #[test]
    fn physical_pages_keep_global_order_across_segments_and_deleted_slots() {
        let m = SegmentManager::new("pages");
        for group in [[50, 10], [30, 20]] {
            for id in group {
                m.insert(row_named(
                    "pages",
                    id,
                    vec![Value::Integer(id as i64)],
                    &["id"],
                ))
                .unwrap();
            }
            m.force_seal().unwrap();
        }
        m.insert(tbl("pages", 40, vec![])).unwrap();
        let (total, page) = m.page_in_id_order(1, 2);
        assert_eq!((total, raw_ids(&page)), (5, vec![20, 30]));
        let EntityData::Row(row) = &page[0].data else {
            panic!()
        };
        assert_eq!(row.get_field("id"), Some(&Value::Integer(20)));
        m.delete(eid(30)).unwrap();
        let (total, page) = m.page_in_id_order(1, 2);
        assert_eq!((total, raw_ids(&page)), (4, vec![20, 40]));
        for offset in [4, usize::MAX] {
            let (total, page) = m.page_in_id_order(offset, 2);
            assert_eq!(total, 4);
            assert!(page.is_empty());
        }
    }
    fn lookup_version(id: u64, key: &str, xmin: u64, xmax: u64) -> UnifiedEntity {
        ver(
            row_named("keys", id, vec![Value::text(key)], &["key"]),
            xmin,
            xmax,
        )
    }
    #[test]
    fn skip_key_lookup_drops_segment_index_and_preserves_fallback_reads() {
        let manager = SegmentManager::new("stream_like");
        manager.set_skip_key_lookup(true);
        assert!(manager.skips_key_lookup());
        manager
            .insert(lookup_version(1, "k-0", 1, 0))
            .expect("insert 1");
        manager.force_seal().expect("seal");
        manager
            .insert(lookup_version(2, "k-0", 2, 0))
            .expect("insert 2");
        assert_eq!(
            manager.project_key_entity("k-0", None, true, |entity| entity.id),
            Some(EntityId::new(2))
        );
        assert_eq!(
            manager.project_key_entity("missing", None, true, |entity| entity.id),
            None
        );
    }
    #[test]
    fn key_lookup_matches_snapshot_scan_across_segments() {
        let m = Arc::new(SegmentManager::new("keys"));
        for e in [
            lookup_version(1, "changed", 3, 12),
            lookup_version(2, "deleted", 3, 7),
        ] {
            m.insert(e).unwrap();
        }
        m.force_seal().unwrap();
        for e in [
            lookup_version(3, "changed", 12, 0),
            lookup_version(4, "pending", 4, 0),
            lookup_version(5, "own", 15, 0),
            lookup_version(6, "live", 3, 0),
        ] {
            m.insert(e).unwrap();
        }
        thread::spawn(move || {
            let snap = snap_ctx(10, &[4], &[15]);
            for view in [Some(&snap), None] {
                for key in ["changed", "deleted", "pending", "own", "live", "absent"] {
                    let exp = m
                        .scan(view, |e| {
                            crate::storage::segment_key_lookup::SegmentKeyLookup::key(e)
                                == Some(key)
                        })
                        .into_iter()
                        .max_by_key(|e| e.xmin)
                        .map(|e| e.id);
                    assert_eq!(m.project_key_entity(key, view, true, |e| e.id), exp);
                }
            }
            assert_eq!(
                m.project_key_entity("changed", Some(&snap), true, |e| e.id),
                Some(eid(1))
            );
            assert_eq!(
                m.project_key_entity("changed", None, true, |e| e.id),
                Some(eid(3))
            );
            assert!(m
                .project_key_entity("deleted", None, true, |e| e.id)
                .is_none());
        })
        .join()
        .unwrap();
    }
    #[test]
    fn key_lookup_survives_paced_consolidation() {
        let m = consolidating_manager(1);
        let rows = (1..=10)
            .map(|id| lookup_version(id, &format!("key-{id}"), 1, 0))
            .collect();
        m.bulk_insert(rows).unwrap();
        m.force_seal().unwrap();
        for id in 1..=4 {
            m.delete(eid(id)).unwrap();
        }
        assert!(m.pressure_consolidation_tick());
        drain_maintenance(&m);
        for id in 1..=10 {
            assert_eq!(
                m.project_key_entity(&format!("key-{id}"), None, false, |e| e.id),
                (id > 4).then_some(eid(id))
            );
        }
    }
    #[test]
    fn ordered_fingerprint_scan_matches_legacy_sort_without_cloning_rows() {
        let m = SegmentManager::new("fingerprint");
        let row = |id, label: &str| tbl("fingerprint", id, vec![Value::text(label)]);
        m.bulk_insert(vec![row(8, "eight"), row(2, "sealed-two"), row(5, "five")])
            .unwrap();
        m.force_seal().unwrap();
        m.bulk_insert(vec![row(7, "seven"), row(2, "growing-two"), row(1, "one")])
            .unwrap();
        let mut exp = m.query_all(|_| true);
        exp.sort_by_key(|e| e.id.raw());
        let exp: Vec<_> = exp.iter().map(|e| format!("{e:?}")).collect();
        let mut addrs = HashSet::new();
        m.for_each_entity(|e| {
            addrs.insert(e as *const UnifiedEntity as usize);
            true
        });
        let mut actual = Vec::new();
        m.for_each_entity_in_id_order(|e| {
            assert!(addrs.contains(&(e as *const UnifiedEntity as usize)));
            assert!(m.growing.try_write().is_some());
            assert!(m.sealed.try_write().is_some());
            actual.push(format!("{e:?}"));
            true
        });
        assert_eq!(actual, exp);
    }
    #[test]
    fn ordered_fingerprint_scan_stops_early_and_releases_sources() {
        let m = SegmentManager::new("fingerprint");
        for id in [3, 1, 2] {
            m.insert(tbl("fingerprint", id, vec![Value::Integer(id as i64)]))
                .unwrap();
        }
        let source = m.growing.read().as_ref().unwrap().clone();
        let handles = Arc::strong_count(&source);
        let mut seen = Vec::new();
        m.for_each_entity_in_id_order(|e| {
            seen.push(e.id.raw());
            false
        });
        assert_eq!(seen, vec![1]);
        assert_eq!(Arc::strong_count(&source), handles);
        assert!(source.try_write().is_some());
    }
    #[test]
    fn bounded_scan_survives_sealing_consolidation_and_new_writes() {
        let m = mgr_cfg("vectors", 1, 10_000);
        for part in 0..3 {
            let rows = (1..=300)
                .map(|o| vec_e("vectors", part * 300 + o, vec![1.0, 0.0]))
                .collect();
            m.bulk_insert(rows).unwrap();
            if part < 2 {
                m.force_seal().unwrap();
            }
        }
        let orig = m.growing.read().as_ref().unwrap().clone();
        let (mut changed, mut seen) = (false, Vec::new());
        assert!(scan_all(&m, None, |batch| {
            assert!(batch.len() <= SCAN_BATCH_SIZE);
            assert!(m.growing.try_write().is_some());
            assert!(orig.try_write().is_some());
            for e in batch {
                assert!(m.get(e.id).is_some());
                seen.push(e.id.raw());
            }
            if !changed {
                changed = true;
                m.force_seal().unwrap();
                m.insert(vec_e("vectors", 5000, vec![1.0, 0.0])).unwrap();
                drain_maintenance(&m);
                assert!(m.stats().consolidation.runs_completed > 0);
                assert!(m.delete(eid(1)).unwrap());
                assert!(m.get(eid(1)).is_none());
            }
            true
        }));
        seen.sort_unstable();
        assert_eq!(seen, (2..=900).collect::<Vec<_>>());
        let mut exp: Vec<_> = (2..=900).collect();
        exp.push(5000);
        assert_eq!(scan_ids(&m, None), exp);
    }
    #[test]
    fn bounded_scan_applies_snapshot_to_relocated_versions() {
        for (consolidate, bulk) in [(false, false), (false, true), (true, false), (true, true)] {
            let m = mgr_cfg("vectors", 1, CONSOLIDATION_ENTITIES_PER_TICK);
            for ids in [[1, 2], [3, 4]] {
                let es = ids.map(|id| ver(vec_e("vectors", id, vec![1.0]), 3, 0));
                if bulk {
                    m.bulk_insert(es.into()).unwrap();
                } else {
                    for e in es {
                        m.insert(e).unwrap();
                    }
                }
                m.force_seal().unwrap();
            }
            let snap = snap_ctx(10, &[], &[]);
            let (mut changed, mut seen) = (false, Vec::new());
            assert!(scan_all(&m, Some(&snap), |batch| {
                seen.extend(raw_ids(batch));
                if !changed {
                    changed = true;
                    if consolidate {
                        drain_maintenance(&m);
                        assert!(m.stats().consolidation.runs_completed > 0);
                    }
                    for (id, xmax) in [(3, 8), (4, 12)] {
                        stamp_xmax(&m, eid(id), xmax);
                    }
                }
                true
            }));
            seen.sort_unstable();
            assert_eq!(seen, vec![1, 2, 4]);
            assert_eq!(scan_ids(&m, Some(&snap)), vec![1, 2, 4]);
            assert_eq!(scan_ids(&m, None), vec![1, 2]);
        }
    }
    #[test]
    fn bounded_scan_keeps_flat_and_hash_positions_through_mutation() {
        let m = SegmentManager::new("mixed");
        let v = |id| vec_e("mixed", id, vec![1.0]);
        m.bulk_insert((1..=300).map(v).collect()).unwrap();
        m.insert(v(500)).unwrap();
        m.bulk_insert(vec![v(502), v(505)]).unwrap();
        m.delete(eid(2)).unwrap();
        m.delete(eid(505)).unwrap();
        let (mut changed, mut seen) = (false, Vec::new());
        assert!(scan_all(&m, None, |batch| {
            seen.extend(raw_ids(batch));
            if !changed {
                changed = true;
                m.insert(v(700)).unwrap();
                m.update(node_e("mixed", 500, "Node")).unwrap();
            }
            true
        }));
        seen.sort_unstable();
        let mut exp: Vec<_> = (1..=300).filter(|id| *id != 2).collect();
        exp.extend([500, 502]);
        assert_eq!(seen, exp);
    }
    #[test]
    fn bounded_scan_preserves_snapshot_and_discards_interrupted_batches() {
        let m = SegmentManager::new("vectors");
        let es = [(1, 3, 12), (2, 12, 0), (3, 3, 0), (4, 3, 4)]
            .into_iter()
            .map(|(id, xmin, xmax)| ver(vec_e("vectors", id, vec![1.0]), xmin, xmax))
            .collect();
        m.bulk_insert(es).unwrap();
        m.force_seal().unwrap();
        let snap = snap_ctx(10, &[4], &[]);
        let (mut work, mut cbs) = (0, 0);
        let ok = m.scan_batches(
            Some(&snap),
            || {
                work += 1;
                work <= 2
            },
            |_| {
                cbs += 1;
                true
            },
        );
        assert!(!ok && cbs == 0);
        for (view, exp) in [(Some(&snap), vec![1, 3, 4]), (None, vec![2, 3])] {
            assert_eq!(scan_ids(&m, view), exp);
        }
    }
    #[test]
    fn test_manager_basic() {
        let m = SegmentManager::new("test_collection");
        let e =
            UnifiedEntity::table_row(m.next_entity_id(), "users", 1, vec![Value::text("Alice")]);
        let id = m.insert(e).unwrap();
        assert!(m.get(id).is_some());
        assert_eq!(m.count(), 1);
    }
    #[test]
    fn graph_pruning_preserves_physical_versions_and_charges_only_selected_segments() {
        let m = Arc::new(SegmentManager::new("mixed"));
        m.bulk_insert((1..=128).map(|id| vec_e("mixed", id, vec![])).collect())
            .unwrap();
        m.force_seal().unwrap();
        let old = ver(node_e("mixed", 200, "person"), 3, 12);
        let new = ver(node_e("mixed", 201, "person"), 12, 0);
        let edge = UnifiedEntity::graph_edge(eid(202), "mixed", "a", "b", 1.0, HashMap::new());
        m.bulk_insert(vec![old, new, edge]).unwrap();
        m.force_seal().unwrap();
        m.insert(node_e("mixed", 203, "person")).unwrap();
        let snap = snap_ctx(10, &[], &[]);
        thread::spawn(move || {
            for view in [None, Some(&snap)] {
                for kind in [GraphEntityKind::Node, GraphEntityKind::Edge] {
                    let exp = id_set(m.scan(view, |e| kind.matches(&e.kind)));
                    assert_eq!(id_set(m.scan_graph_kind(view, kind)), exp);
                    let mut batched = HashSet::new();
                    assert!(m.scan_graph_batches(
                        view,
                        kind,
                        || true,
                        |b| {
                            batched.extend(b.into_iter().map(|e| e.id));
                            true
                        }
                    ));
                    assert_eq!(batched, exp);
                    let (mut visited, mut cands) = (0, HashSet::new());
                    m.scan_graph_candidates_for_each(
                        view,
                        kind,
                        || true,
                        |e| {
                            visited += 1;
                            if kind.matches(&e.kind) {
                                cands.insert(e.id);
                            }
                            true
                        },
                    );
                    assert_eq!(cands, exp);
                    let exp_vis = if matches!(kind, GraphEntityKind::Node) {
                        3
                    } else {
                        2
                    };
                    assert_eq!(visited, exp_vis);
                }
            }
            for (view, exp) in [(Some(&snap), [200, 203]), (None, [201, 203])] {
                let ids: HashSet<_> = raw_ids(&m.scan_graph_kind(view, GraphEntityKind::Node))
                    .into_iter()
                    .collect();
                assert_eq!(ids, HashSet::from(exp));
            }
            let mut visits = 0;
            m.scan_graph_candidates_for_each(
                None,
                GraphEntityKind::Node,
                || true,
                |_| {
                    visits += 1;
                    false
                },
            );
            assert_eq!(visits, 1);
        })
        .join()
        .unwrap();
    }
    #[test]
    fn snapshot_scan_applies_table_driven_visibility_on_fresh_thread() {
        let m = Arc::new(SegmentManager::new("accounts"));
        let cases = [
            (0, 0, true),
            (3, 0, true),
            (11, 0, false),
            (4, 0, false),
            (3, 7, false),
            (3, 11, true),
            (3, 4, true),
        ];
        for (i, &(xmin, xmax, _)) in cases.iter().enumerate() {
            let id = i as u64 + 1;
            m.insert(ver_tbl(
                "accounts",
                id,
                vec![Value::Integer(id as i64)],
                xmin,
                xmax,
            ))
            .unwrap();
        }
        let snap = snap_ctx(10, &[4], &[]);
        let raw: HashSet<u64> =
            table_row_ids(m.query_all(|e| entity_visible_with_context(Some(&snap), e)))
                .into_iter()
                .collect();
        let scanned = thread::spawn(move || m.scan(Some(&snap), |_| true))
            .join()
            .unwrap();
        let vis: HashSet<u64> = table_row_ids(scanned).into_iter().collect();
        assert_eq!(vis, raw);
        for (i, &(_, _, exp)) in cases.iter().enumerate() {
            assert_eq!(vis.contains(&(i as u64 + 1)), exp);
        }
    }
    #[test]
    fn frameless_scan_hides_superseded_versions_and_moderated_rows() {
        let m = SegmentManager::new("accounts");
        m.insert(ver_tbl("accounts", 1, vec![Value::Integer(1)], 2, 0))
            .unwrap();
        m.insert(ver_tbl("accounts", 2, vec![Value::Integer(2)], 2, 9))
            .unwrap();
        assert_eq!(table_row_ids(m.scan(None, |_| true)), vec![1]);
    }
    #[test]
    fn bloom_may_contain_key_probes_inserted_rid_bytes() {
        let m = SegmentManager::new("test_collection");
        let e =
            UnifiedEntity::table_row(m.next_entity_id(), "users", 1, vec![Value::text("Alice")]);
        let id = m.insert(e).unwrap();
        assert!(m.bloom_may_contain_key(&id.raw().to_le_bytes()));
        assert!(m.bloom_may_contain_key(id.raw().to_string().as_bytes()));
        assert!(!m.bloom_may_contain_key(&u64::MAX.to_le_bytes()));
        assert!(m.delete(id).unwrap());
        assert!(!m.bloom_may_contain_key(&id.raw().to_le_bytes()));
    }
    #[test]
    fn zoned_scan_reports_pruned_segments_and_preserves_results() {
        let m = mgr_max("events", 2);
        for (i, val) in [10, 20, 100, 110, 200].into_iter().enumerate() {
            let mut e = ts_row(i as u64 + 1, val);
            e.id = m.next_entity_id();
            m.insert(e).unwrap();
        }
        let is_100 = |e: &UnifiedEntity| match &e.data {
            EntityData::Row(r) => matches!(r.get_field("ts"), Some(Value::Integer(100))),
            _ => false,
        };
        let full = m.query_all(is_100);
        let probe = Value::Integer(100);
        let (pruned, stats) =
            m.query_all_zoned_with_stats(&[("ts", ZoneColPred::Eq(&probe))], is_100);
        assert_eq!(pruned.len(), full.len());
        assert_eq!(pruned[0].id, full[0].id);
        assert_scan_stats(stats, 3, 2, 1);
    }
    #[test]
    fn projected_zoned_scan_preserves_segment_order_and_pruning() {
        let m = mgr_max("events", 2);
        for (i, val) in [10, 20, 100, 110, 200].into_iter().enumerate() {
            m.insert(ts_row(i as u64 + 1, val)).unwrap();
        }
        assert_eq!(m.stats().sealed_count, 2);
        let proj = |e: &UnifiedEntity| match e.data.as_row()?.get_field("ts")? {
            Value::Integer(v) => Some(*v),
            _ => None,
        };
        let (all, stats) = m.scan_project_zoned_with_stats(None, &[], proj);
        let (legacy, _) = m.scan_zoned_with_stats(None, &[], |_| true);
        assert_eq!(all, legacy.iter().filter_map(proj).collect::<Vec<_>>());
        assert_eq!(all[0], 200);
        assert!(all[1..3].iter().all(|v| [10, 20].contains(v)));
        assert!(all[3..5].iter().all(|v| [100, 110].contains(v)));
        assert_scan_stats(stats, 3, 3, 0);
        let probe = Value::Integer(100);
        let (pruned, stats) =
            m.scan_project_zoned_with_stats(None, &[("ts", ZoneColPred::Gte(&probe))], |e| {
                proj(e).filter(|v| *v >= 100)
            });
        assert_eq!(
            pruned,
            all.into_iter().filter(|v| *v >= 100).collect::<Vec<_>>()
        );
        assert_scan_stats(stats, 3, 2, 1);
        assert!(m
            .scan_project_zoned_with_stats(None, &[], |_| None::<u64>)
            .0
            .is_empty());
        let failure = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            m.scan_project_zoned_with_stats(None, &[], |e| {
                let v = proj(e)?;
                assert_ne!(v, 10);
                Some(v)
            })
        }));
        assert!(failure.is_err());
    }
    #[test]
    fn projected_zoned_scan_checks_visibility_before_projection_on_workers() {
        let m = mgr_max("accounts", 2);
        for (id, xmin, xmax) in [(1, 3, 12), (2, 12, 0), (3, 3, 0), (4, 3, 4), (5, 3, 0)] {
            m.insert(ver_tbl("accounts", id, vec![], xmin, xmax))
                .unwrap();
        }
        m.insert(row_named(
            "accounts",
            6,
            vec![Value::text("pending")],
            &["__moderation_status"],
        ))
        .unwrap();
        assert_eq!(m.stats().sealed_count, 2);
        let snap = snap_ctx(10, &[4], &[]);
        thread::spawn(move || {
            for (view, mut exp) in [(Some(&snap), vec![5, 1, 3, 4]), (None, vec![5, 2, 3])] {
                let called = std::sync::Mutex::new(Vec::new());
                let (rows, stats) = m.scan_project_zoned_with_stats(view, &[], |e| {
                    let id = e.id.raw();
                    assert!(exp.contains(&id));
                    called.lock().unwrap().push(id);
                    Some(id)
                });
                let (legacy, _) = m.scan_zoned_with_stats(view, &[], |_| true);
                assert_eq!(rows, raw_ids(&legacy));
                assert_eq!(rows[0], 5);
                let mut called = called.into_inner().unwrap();
                called.sort_unstable();
                exp.sort_unstable();
                assert_eq!(called, exp);
                assert_scan_stats(stats, 3, 3, 0);
            }
        })
        .join()
        .unwrap();
    }
    #[test]
    fn test_manager_auto_seal() {
        let m = mgr_max("test", 2);
        for v in [0.1, 0.2, 0.3] {
            m.insert(UnifiedEntity::vector(m.next_entity_id(), "v", vec![v]))
                .unwrap();
        }
        assert_eq!(m.stats().total_entities, 3);
    }
    #[test]
    fn test_manager_delete() {
        let m = SegmentManager::new("test");
        let id = m
            .insert(UnifiedEntity::vector(m.next_entity_id(), "v", vec![0.1]))
            .unwrap();
        assert!(m.get(id).is_some());
        assert!(m.delete(id).unwrap());
        assert!(m.get(id).is_none());
    }
    fn scan_with_queued_meta_writer<R: Send + 'static>(
        m: &Arc<SegmentManager>,
        id: EntityId,
        mut probe: impl FnMut(&SegmentManager, &UnifiedEntity) -> R + Send + 'static,
    ) -> R {
        let (visiting, writer_may_queue) = mpsc::channel();
        let (done, finished) = mpsc::channel();
        let sm = Arc::clone(m);
        let scan = thread::spawn(move || {
            let mut res = None;
            sm.for_each_entity(|e| {
                visiting.send(()).unwrap();
                thread::sleep(Duration::from_millis(300));
                res = Some(probe(&sm, e));
                true
            });
            done.send(res.unwrap()).unwrap();
        });
        writer_may_queue.recv().unwrap();
        let wm = Arc::clone(m);
        let writer = thread::spawn(move || set_os(&wm, id, "bsd"));
        let out = finished.recv_timeout(Duration::from_secs(20)).unwrap();
        scan.join().unwrap();
        writer.join().unwrap();
        out
    }
    fn insert_host_row(m: &SegmentManager) -> EntityId {
        let e = UnifiedEntity::table_row(
            m.next_entity_id(),
            "hosts",
            1,
            vec![Value::text("192.168.1.1")],
        );
        m.insert(e).unwrap()
    }
    #[test]
    fn metadata_read_inside_a_scan_does_not_wait_for_a_queued_writer() {
        for sealed in [false, true] {
            let m = Arc::new(SegmentManager::new("test"));
            let id = insert_host_row(&m);
            set_os(&m, id, "linux");
            if sealed {
                m.force_seal().unwrap();
            }
            assert!(scan_with_queued_meta_writer(&m, id, |sm, e| sm
                .get_metadata(e.id)
                .is_some_and(|md| md.has("os"))));
            assert!(m.get_metadata(id).unwrap().has("os"));
        }
    }
    #[test]
    fn memory_sample_never_waits_for_a_segment_lock() {
        let m = Arc::new(SegmentManager::new("test"));
        let id = insert_host_row(&m);
        let settled = m.resident_bytes();
        assert!(settled > 0);
        assert_eq!(
            scan_with_queued_meta_writer(&m, id, |sm, _| sm.resident_bytes()),
            settled
        );
        let last = m.resident_bytes();
        let seg = m.growing.read().as_ref().map(Arc::clone).unwrap();
        let held = seg.write();
        let (sampled, result) = mpsc::channel();
        let sm = Arc::clone(&m);
        let sampler = thread::spawn(move || {
            let started = Instant::now();
            sampled
                .send((sm.resident_bytes(), started.elapsed()))
                .unwrap();
        });
        let (bytes, waited) = result.recv_timeout(Duration::from_secs(20)).unwrap();
        drop(held);
        sampler.join().unwrap();
        assert_eq!(bytes, last);
        assert!(waited < Duration::from_secs(5));
    }
    #[test]
    fn test_manager_metadata() {
        let m = SegmentManager::new("test");
        let id = insert_host_row(&m);
        set_os(&m, id, "linux");
        assert!(m.get_metadata(id).unwrap().has("os"));
    }
    #[test]
    fn metadata_expiry_index_is_bounded_rekeyed_and_removed_with_entity() {
        let m = SegmentManager::new("sessions");
        for (id, created_at) in [(1, 10), (2, 20)] {
            let mut e = tbl("sessions", id, vec![]);
            e.created_at = created_at;
            m.insert(e).unwrap();
        }
        set_md(&m, eid(1), "_ttl_ms", MetadataValue::Int(5_000));
        set_md(&m, eid(2), "_expires_at", MetadataValue::Timestamp(30_000));
        assert_eq!(m.scheduled_metadata_expiry_count(), 2);
        assert_eq!(m.expired_metadata_ids(30_000, 1), vec![eid(1)]);
        assert_eq!(m.expired_metadata_ids(30_000, 2), vec![eid(1), eid(2)]);
        set_md(&m, eid(1), "_expires_at", MetadataValue::Timestamp(60_000));
        assert_eq!(m.expired_metadata_ids(30_000, 2), vec![eid(2)]);
        assert!(m.delete(eid(2)).unwrap());
        let all = m.expired_metadata_ids(u64::MAX, 2);
        assert!(all.contains(&eid(1)) && !all.contains(&eid(2)));
        assert_eq!(m.scheduled_metadata_expiry_count(), 1);
    }
    #[test]
    fn b67_metadata_expiry_deadline_prefers_authoritative_expires_at_over_truncated_ttl() {
        let mut e = tbl("kv_ttl", 1, vec![]);
        e.created_at = 1_700_000_000;
        let mut anchored = meta_kv("_ttl_ms", MetadataValue::Int(1_000));
        anchored.set("_expires_at", MetadataValue::Timestamp(1_700_000_001_942));
        assert_eq!(
            metadata_expiry_deadline_ms(&e, &anchored),
            Some(1_700_000_001_942)
        );
        assert_eq!(
            metadata_expiry_deadline_ms(&e, &meta_kv("_ttl_ms", MetadataValue::Int(1_000))),
            Some(1_700_000_001_000)
        );
        assert_eq!(
            metadata_expiry_deadline_ms(&e, &meta_kv("_ttl", MetadataValue::Int(5))),
            Some(1_700_000_005_000)
        );
    }
    #[test]
    fn b67_expired_metadata_entries_after_paginates_cleanly() {
        let m = SegmentManager::new("kv_paged_ttl");
        for i in 1u64..=5 {
            m.insert(tbl("kv_paged_ttl", i, vec![])).unwrap();
            set_md(
                &m,
                eid(i),
                "_expires_at",
                MetadataValue::Timestamp(1_000 + i * 10),
            );
        }
        let p1 = m.expired_metadata_entries_after(2_000, None, 2);
        assert_eq!(p1, vec![(1_010, eid(1)), (1_020, eid(2))]);
        let p2 = m.expired_metadata_entries_after(2_000, p1.last().copied(), 2);
        assert_eq!(p2, vec![(1_030, eid(3)), (1_040, eid(4))]);
        let p3 = m.expired_metadata_entries_after(2_000, p2.last().copied(), 2);
        assert_eq!(p3, vec![(1_050, eid(5))]);
        assert!(m
            .expired_metadata_entries_after(2_000, p3.last().copied(), 2)
            .is_empty());
        assert_eq!(m.metadata_expiry_deadline(eid(3)), Some(1_030));
    }
    #[test]
    fn b95_tracked_metadata_expiry_retains_historical_flag_on_unschedule_and_dead_restore() {
        let m = SegmentManager::new("b95_ttl_unit");
        assert!(!m.has_any_metadata_expiry_versions());
        assert_eq!(m.scheduled_metadata_expiry_count(), 0);
        let mut e = tbl("b95_ttl_unit", 1, vec![]);
        let md = meta_kv("_expires_at", MetadataValue::Int(1_000));
        m.insert(e.clone()).unwrap();
        m.set_metadata(e.id, md.clone()).unwrap();
        assert_eq!(m.scheduled_metadata_expiry_count(), 1);
        assert!(m.has_any_metadata_expiry_versions());
        m.remove_metadata_expiry_batch(&[eid(1)]);
        assert_eq!(m.scheduled_metadata_expiry_count(), 0);
        assert!(m.has_any_metadata_expiry_versions());
        assert!(m.expired_metadata_ids(2_000, 16).is_empty());
        let reopened = SegmentManager::new("b95_ttl_reopen");
        assert!(!reopened.has_any_metadata_expiry_versions());
        e.xmax = 34;
        reopened.restore_metadata_expiry(&e, Some(&md));
        assert_eq!(reopened.scheduled_metadata_expiry_count(), 0);
        assert!(reopened.has_any_metadata_expiry_versions());
    }
    #[test]
    fn test_manager_query_by_kind() {
        let m = SegmentManager::new("test");
        for n in [1, 2] {
            let e = UnifiedEntity::table_row(m.next_entity_id(), "hosts", n, vec![]);
            m.insert(e).unwrap();
        }
        let v = UnifiedEntity::vector(m.next_entity_id(), "embeddings", vec![0.1]);
        m.insert(v).unwrap();
        assert_eq!(m.get_by_kind("table").len(), 2);
        assert_eq!(m.get_by_kind("vector").len(), 1);
    }
    fn consolidating_manager(per_tick: usize) -> SegmentManager {
        mgr_cfg("test", 1_000, per_tick)
    }
    fn seal_bulk_segment(m: &SegmentManager, count: usize) -> Vec<EntityId> {
        let es = (0..count)
            .map(|i| {
                let cols = vec![Value::Integer(i as i64), Value::text(format!("row-{i}"))];
                UnifiedEntity::table_row(m.next_entity_id(), "users", i as u64, cols)
            })
            .collect();
        let ids = m.bulk_insert(es).unwrap();
        m.force_seal().unwrap();
        ids
    }
    #[test]
    fn bounded_segment_folds_keep_the_caller_and_serial_row_order() {
        let manager = consolidating_manager(1);
        for _ in 0..5 {
            seal_bulk_segment(&manager, 16);
        }
        let scan = |workers| {
            manager.scan_fold_with_workers(
                None,
                workers,
                || (vec![std::thread::current().id()], Vec::new()),
                |(_, ids), row| ids.push(row.id),
                |(mut threads, mut ids), (other_threads, other_ids)| {
                    threads.extend(other_threads);
                    ids.extend(other_ids);
                    (threads, ids)
                },
            )
        };
        let caller = std::thread::current().id();
        let (serial_threads, expected) = scan(1);
        assert_eq!(serial_threads, [caller]);
        assert_eq!(expected.len(), 80);
        let (threads, actual) = scan(2);
        assert_eq!(threads[0], caller);
        assert!(threads.len() <= 2);
        assert_eq!(actual, expected);
    }
    fn live_ids(m: &SegmentManager) -> Vec<u64> {
        let mut ids = raw_ids(&m.query_all(|_| true));
        ids.sort_unstable();
        ids
    }
    fn drain_maintenance(m: &SegmentManager) -> usize {
        let mut ticks = 0;
        while m.consolidation.read().is_some() || ticks == 0 {
            m.run_maintenance().unwrap();
            ticks += 1;
            assert!(ticks < 1_000);
        }
        ticks
    }
    fn check_sequence_after_seal(create_successor_first: bool) {
        let m = SegmentManager::new("users");
        let row = |id| tbl("users", id, vec![]);
        let mut adopted = row(1);
        adopted.sequence_id = 999;
        m.restore_snapshot_entity(adopted).unwrap();
        m.force_seal().unwrap();
        if create_successor_first {
            m.get_or_create_growing();
        }
        let mut changed = m.get(eid(1)).unwrap();
        changed.updated_at += 1;
        m.update(changed).unwrap();
        m.insert(row(2)).unwrap();
        let first = m.reserve_sequence_range(3);
        let batch = (3..=5)
            .map(|id| {
                let mut e = row(id);
                e.sequence_id = first + (id - 3);
                e
            })
            .collect();
        m.bulk_insert_preserving_sequence(batch).unwrap();
        let seqs: Vec<_> = (1..=5)
            .map(|id| m.get(eid(id)).unwrap().sequence_id)
            .collect();
        assert_eq!(m.with_growing_read(|s| s.contains(eid(1))), Some(false));
        assert_eq!(seqs[0], 999);
        assert!(seqs.windows(2).all(|p| p[0] < p[1]));
        assert_eq!(&seqs[2..], &[first, first + 1, first + 2]);
    }
    #[test]
    fn sequence_after_seal_with_an_existing_successor() {
        check_sequence_after_seal(true);
    }
    #[test]
    fn sequence_after_seal_with_a_later_successor() {
        check_sequence_after_seal(false);
    }
    fn rows_in_three_segments() -> SegmentManager {
        let m = SegmentManager::new("users");
        for id in 1..=5 {
            m.insert(tbl("users", id, vec![])).unwrap();
            if id % 2 == 0 {
                m.force_seal().unwrap();
            }
        }
        m
    }
    #[test]
    fn a_full_read_finds_a_sealed_row_that_changes_meanwhile() {
        type Read = fn(&SegmentManager, &mut dyn FnMut(&UnifiedEntity));
        fn tap(v: &mut dyn FnMut(&UnifiedEntity), r: &UnifiedEntity) -> bool {
            v(r);
            true
        }
        let reads: [Read; 4] = [
            |m, v| m.for_each_entity(|r| tap(v, r)),
            |m, v| m.for_each_entity_zoned(&[], |r| tap(v, r)),
            |m, v| m.for_each_entity_with_metadata(|r, _| tap(v, r)),
            |m, v| m.for_each_entity_in_id_order(|r| tap(v, r)),
        ];
        for read in reads {
            for change in ["stamp", "metadata"] {
                let m = rows_in_three_segments();
                let mut seen = Vec::new();
                read(&m, &mut |row| {
                    if row.id.raw() == 1 {
                        thread::scope(|s| {
                            s.spawn(|| {
                                if change == "stamp" {
                                    stamp_xmax(&m, eid(4), 9);
                                } else {
                                    set_md(&m, eid(4), "note", MetadataValue::Int(1));
                                }
                            });
                        });
                    }
                    seen.push(row.id.raw());
                });
                seen.sort_unstable();
                assert_eq!(seen, [1, 2, 3, 4, 5]);
                assert_eq!(m.count(), 5);
                assert_eq!(
                    m.get(eid(4)).unwrap().xmax,
                    if change == "stamp" { 9 } else { 0 }
                );
                let has_note = m.get_metadata(eid(4)).is_some_and(|md| md.has("note"));
                assert_eq!(has_note, change == "metadata");
            }
        }
    }
    #[test]
    fn a_full_read_visits_a_segment_once_that_is_sealed_meanwhile() {
        let m = rows_in_three_segments();
        let mut sealed = m.sealed.write();
        let (started, first_row) = mpsc::channel();
        thread::scope(|s| {
            let reader = s.spawn(|| {
                let mut seen = Vec::new();
                m.for_each_entity(|r| {
                    let _ = started.send(());
                    seen.push(r.id.raw());
                    true
                });
                seen
            });
            if first_row.recv_timeout(Duration::from_millis(500)).is_ok() {
                sealed.push(m.growing.write().take().unwrap());
            }
            drop(sealed);
            let mut seen = reader.join().unwrap();
            seen.sort_unstable();
            assert_eq!(seen, [1, 2, 3, 4, 5]);
        });
    }
    #[test]
    fn a_merge_keeps_what_changes_in_its_sources_meanwhile() {
        for track in [true, false] {
            let m = SegmentManager::with_config(
                "users",
                ManagerConfig {
                    max_sealed_segments: 1,
                    consolidation_entities_per_tick: 6,
                    track_checkpoint_mutations: track,
                    ..Default::default()
                },
            );
            let mut ids = seal_bulk_segment(&m, 5);
            ids.extend(seal_bulk_segment(&m, 5));
            m.run_maintenance().unwrap();
            assert_eq!(m.consolidation_progress(), Some(6));
            for pos in [1, 8] {
                stamp_xmax(&m, ids[pos], 9);
                let mut r = m.get(ids[pos + 1]).unwrap();
                r.data = EntityData::Row(RowData::new(vec![Value::Integer(-1)]));
                let md = meta_kv("note", MetadataValue::Int(1));
                m.update_with_metadata(r, Some(&md)).unwrap();
            }
            assert!(m.delete(ids[3]).unwrap());
            assert!(m.delete(ids[7]).unwrap());
            let state = || {
                let mut rows: Vec<_> = m
                    .query_all(|_| true)
                    .into_iter()
                    .map(|r| {
                        let note = m.get_metadata(r.id).is_some_and(|md| md.has("note"));
                        (r.id.raw(), r.xmax, r.data, note)
                    })
                    .collect();
                rows.sort_unstable_by_key(|r| r.0);
                rows
            };
            let before = state();
            assert_eq!(before.len(), 8);
            assert_eq!(before.iter().filter(|r| r.1 == 9).count(), 2);
            assert_eq!(before.iter().filter(|r| r.3).count(), 2);
            drain_maintenance(&m);
            assert_eq!(m.stats().consolidation.runs_completed, 1);
            assert_eq!(state(), before);
            assert_eq!(m.count(), 8);
        }
    }
    #[test]
    fn graph_batches_bound_payloads_and_hydrate_current_entities_after_sealing() {
        let m = SegmentManager::new("graph");
        let node = |id| node_e("graph", id, "node");
        m.bulk_insert((1..=1024).map(node).collect()).unwrap();
        let mut hidden = node(1025);
        hidden.set_xmax(5);
        m.insert(hidden).unwrap();
        m.insert(vec_e("graph", 1026, vec![])).unwrap();
        let (mut work, mut delivered) = (0, 0);
        assert!(!m.scan_graph_batches(
            None,
            GraphEntityKind::Node,
            || {
                work += 1;
                work < 100
            },
            |b| {
                delivered += b.len();
                true
            }
        ));
        assert_eq!(delivered, 0);
        let mut seen = Vec::new();
        assert!(m.scan_graph_batches(
            None,
            GraphEntityKind::Node,
            || true,
            |batch| {
                assert!(batch.len() <= SCAN_BATCH_SIZE);
                assert!(m.growing.try_write().is_some());
                assert!(m.sealed.try_write().is_some());
                if seen.is_empty() {
                    m.force_seal().unwrap();
                    m.insert(node(2000)).unwrap();
                    let mut updated = node(900);
                    if let EntityKind::GraphNode(n) = &mut updated.kind {
                        n.label = "updated".into();
                    }
                    m.update(updated).unwrap();
                }
                for e in batch {
                    if e.id.raw() == 900 {
                        assert!(
                            matches!(&e.kind, EntityKind::GraphNode(n) if n.label == "updated")
                        );
                    }
                    seen.push(e.id.raw());
                }
                true
            }
        ));
        assert_eq!(seen, (1..=1024).collect::<Vec<_>>());
    }
    #[test]
    fn graph_index_batches_pin_sources_and_hydrate_current_after_consolidation() {
        let m = consolidating_manager(CONSOLIDATION_ENTITIES_PER_TICK);
        let ids = m.bulk_insert((1..=1024).map(step_edge).collect()).unwrap();
        m.force_seal().unwrap();
        del_first(&m, &ids, 300);
        let source = Arc::downgrade(&m.sealed.read()[0]);
        let (mut seen, mut changed, mut meta_bytes) = (Vec::new(), false, 0);
        assert!(m
            .visit_graph_index_batches(
                GraphEntityKind::Edge,
                &[eid(2000)],
                || true,
                |bytes| {
                    meta_bytes += bytes;
                    Ok::<_, ()>(())
                },
                |batch| {
                    assert!(batch.len() <= SCAN_BATCH_SIZE);
                    assert!(m.growing.try_write().is_some());
                    assert!(m.sealed.try_write().is_some());
                    assert!(source.upgrade().unwrap().try_write().is_some());
                    if !changed {
                        changed = true;
                        drain_maintenance(&m);
                        assert!(m.stats().consolidation.runs_completed > 0);
                        assert!(source.upgrade().is_some());
                        let mut upd = m.get(eid(1024)).unwrap();
                        if let EntityKind::GraphEdge(edge) = &mut upd.kind {
                            edge.weight = 2000;
                        }
                        m.update(upd).unwrap();
                    }
                    for &id in batch {
                        let e = m.get(id).unwrap();
                        if id.raw() == 1024 {
                            assert!(
                                matches!(&e.kind, EntityKind::GraphEdge(ed) if ed.weight == 2000)
                            );
                        }
                        seen.push(id.raw());
                    }
                    Ok(true)
                }
            )
            .unwrap());
        assert_eq!(seen, (301..=1024).collect::<Vec<_>>());
        assert!(source.upgrade().is_none());
        assert!(meta_bytes < 4096);
    }
    #[test]
    fn graph_index_batches_propagate_admission_and_cancel_before_partial_delivery() {
        let m = SegmentManager::new("graph");
        m.bulk_insert((1..=1024).map(step_edge).collect()).unwrap();
        let mut delivered = 0;
        let denied = m.visit_graph_index_batches(
            GraphEntityKind::Edge,
            &[eid(2000)],
            || true,
            |_| Err("out of memory"),
            |ids| {
                delivered += ids.len();
                Ok(true)
            },
        );
        assert_eq!((denied, delivered), (Err("out of memory"), 0));
        let mut work = 0;
        let ok = m
            .visit_graph_index_batches(
                GraphEntityKind::Edge,
                &[eid(2000)],
                || {
                    work += 1;
                    work < 100
                },
                |_| Ok::<_, ()>(()),
                |ids| {
                    delivered += ids.len();
                    Ok(true)
                },
            )
            .unwrap();
        assert!(!ok && delivered == 0);
        let ok = m
            .visit_graph_index_batches(
                GraphEntityKind::Edge,
                &[eid(2000)],
                || true,
                |_| Ok::<_, ()>(()),
                |ids| {
                    delivered += ids.len();
                    Ok(false)
                },
            )
            .unwrap();
        assert!(!ok && delivered == SCAN_BATCH_SIZE);
    }
    #[test]
    fn retained_memory_tracks_two_readers_until_the_last_cursor_finishes() {
        let m = consolidating_manager(CONSOLIDATION_ENTITIES_PER_TICK);
        let ids = seal_bulk_segment(&m, 100);
        del_first(&m, &ids, 40);
        let src_bytes = m.resident_bytes();
        let source = Arc::downgrade(&m.sealed.read()[0]);
        thread::scope(|s| {
            let (ready, waiting) = mpsc::channel();
            let (rel1, w1) = mpsc::channel();
            let (rel2, w2) = mpsc::channel();
            let reader = |resume: mpsc::Receiver<()>, ready: mpsc::Sender<()>| {
                assert!(scan_all(&m, None, |_| {
                    ready.send(()).unwrap();
                    let _ = resume.recv();
                    true
                }));
            };
            let r1 = ready.clone();
            let first = s.spawn(move || reader(w1, r1));
            let last = s.spawn(move || reader(w2, ready));
            for _ in 0..2 {
                waiting.recv_timeout(Duration::from_secs(10)).unwrap();
            }
            drain_maintenance(&m);
            assert!(source.upgrade().is_some());
            let active_bytes = m.sealed.read()[0].read().resident_bytes();
            let held = m.resident_bytes();
            assert!(held >= active_bytes + src_bytes);
            rel1.send(()).unwrap();
            first.join().unwrap();
            assert_eq!(m.resident_bytes(), held);
            rel2.send(()).unwrap();
            last.join().unwrap();
            assert!(source.upgrade().is_none());
            assert_eq!(held - m.resident_bytes(), src_bytes);
            assert_eq!(m.stats().total_memory_bytes as u64, m.resident_bytes());
        });
    }
    #[test]
    fn physical_cursor_tracks_individual_and_mixed_insertions() {
        for mode in 0..3 {
            let m = SegmentManager::new("physical_rows");
            let row = |id| tbl("physical_rows", id, vec![Value::Integer(id as i64)]);
            match mode {
                0 => [10, 30, 20].into_iter().for_each(|id| {
                    m.insert(row(id)).unwrap();
                }),
                1 => {
                    m.insert(row(10)).unwrap();
                    m.bulk_insert(vec![row(30), row(31)]).unwrap();
                }
                _ => {
                    m.bulk_insert(vec![row(30), row(31)]).unwrap();
                    m.insert(row(10)).unwrap();
                }
            }
            let mut cur = m.physical_scan_cursor();
            let mut ids = Vec::new();
            for _ in 0..32 {
                if cur.finished() {
                    break;
                }
                let batch = m.physical_scan_batch(&mut cur, &mut 1);
                assert!(batch.len() <= 1);
                ids.extend(batch.into_iter().map(|id| id.raw()));
            }
            assert!(cur.finished());
            ids.sort_unstable();
            assert_eq!(
                ids,
                if mode == 0 {
                    vec![10, 20, 30]
                } else {
                    vec![10, 30, 31]
                }
            );
        }
    }
    #[test]
    fn a_scan_keeps_its_rows_while_vacuum_compacts() {
        for sealed in [false, true] {
            let m = SegmentManager::new("users");
            bulk_users(&m, 1..=2_000);
            if sealed {
                m.seal_current().unwrap();
            }
            let mut maint = m.physical_scan_cursor();
            let (mut found, mut batches, mut left) = (Vec::new(), 0, 0);
            let done = m.scan_batches_where(&|_| true, &mut || true, &mut |batch| {
                found.extend(raw_ids(batch));
                batches += 1;
                if batches == 1 {
                    for id in 1..=100 {
                        m.delete(eid(id)).unwrap();
                    }
                    left = m.compact_resident_tombstones(false);
                }
                true
            });
            assert!(done && batches > 1);
            assert_eq!(found, (1..=2_000).collect::<Vec<_>>());
            assert_eq!(left, 1);
            let before = m.resident_bytes();
            assert!(m.has_deleted_rows());
            assert_eq!(m.compact_resident_tombstones(false), 0);
            assert!(!m.has_deleted_rows());
            assert!(m.resident_bytes() < before);
            assert_eq!(drain_physical(&m, &mut maint, 10_000).len(), 1_900);
        }
    }
    #[test]
    fn a_waiting_vacuum_holds_nobody_up() {
        let m = SegmentManager::new("users");
        bulk_users(&m, 1..=2_000);
        m.seal_current().unwrap();
        bulk_users(&m, 2_001..=4_000);
        m.delete_batch(&[eid(1), eid(2_001)]).unwrap();
        let mut batches = 0;
        thread::scope(|s| {
            let mut vacuum = None;
            m.scan_batches_where(&|_| true, &mut || true, &mut |_| {
                batches += 1;
                if batches > 1 {
                    return true;
                }
                let waiting = vacuum.insert(s.spawn(|| {
                    m.compact_resident_tombstones_within(Duration::from_secs(600), false)
                }));
                for id in 5_000..5_100 {
                    m.insert(tbl("users", id, vec![])).unwrap();
                    assert!(m.delete(eid(id - 2_990)).unwrap());
                    assert!(m.get(eid(id)).is_some());
                    thread::sleep(Duration::from_millis(1));
                }
                assert!(!waiting.is_finished());
                true
            });
            assert_eq!(vacuum.unwrap().join().unwrap(), 0);
        });
        assert!(!m.has_deleted_rows());
        assert_eq!(m.count(), 4_000 - 2);
    }
    #[test]
    fn a_cleanup_goes_on_after_vacuum_removed_rows() {
        for sealed in [false, true] {
            let m = SegmentManager::new("users");
            bulk_users(&m, 1..=4_000);
            if sealed {
                m.seal_current().unwrap();
            }
            let mut cleanup = m.physical_scan_cursor();
            let mut passed = 0;
            while passed < 3_000 {
                passed += m.physical_scan_batch(&mut cleanup, &mut 1_000).len();
            }
            m.delete_batch(&(1..=3_500).map(eid).collect::<Vec<_>>())
                .unwrap();
            m.compact_resident_tombstones(false);
            assert_eq!(
                drain_physical(&m, &mut cleanup, 1_000),
                (3_501..=4_000).map(eid).collect()
            );
        }
    }
    #[test]
    fn restored_and_deleted_rows_give_back_memory() {
        let m = mgr_max("users", 4_000);
        let ids = || (2..=8_001).filter(|id| id % 1_000 != 0).map(|id| id ^ 1);
        for id in ids() {
            m.restore_snapshot_entity(tbl("users", id, vec![])).unwrap();
        }
        assert_eq!(m.sealed.read().len(), 1);
        assert!(m.sealed.read()[0].read().all_rows_flat());
        let mut seen = 0;
        m.for_each_entity(|_| {
            seen += 1;
            true
        });
        assert_eq!(seen, ids().count());
        for id in ids() {
            assert_eq!(m.get_with(eid(id), |r| r.id.raw()), Some(id));
        }
        assert!(m.get(eid(2_001)).is_none());
        let deleted: Vec<_> = ids().take(1_500).map(eid).collect();
        m.delete_batch(&deleted).unwrap();
        let before = m.resident_bytes();
        m.free_replayed_deletes();
        assert!(m.resident_bytes() < before);
        assert_eq!(m.count(), ids().count() - deleted.len());
        assert!(m.get(deleted[0]).is_none());
        assert!(m.get(eid(ids().nth(1_500).unwrap())).is_some());
    }
    #[test]
    fn vacuum_keeps_rows_flat_after_deletes_all_over_a_table() {
        let m = mgr_max("users", 4_000);
        let row = |id| tbl("users", id, vec![]);
        for first in (1..=6_000).step_by(500) {
            m.bulk_insert((first..first + 500).map(row).collect())
                .unwrap();
        }
        let deleted: Vec<_> = (1..=6_000).filter(|id| id % 2 == 0).map(eid).collect();
        m.delete_batch(&deleted).unwrap();
        assert_eq!(m.compact_resident_tombstones(false), 0);
        let (growing, sealed) = m.segments_at_once();
        for seg in growing.iter().chain(sealed.iter()) {
            assert!(seg.read().all_rows_flat());
        }
        drop((growing, sealed));
        for id in 1..=6_000 {
            assert_eq!(
                m.get_with(eid(id), |r| r.id.raw()),
                (id % 2 == 1).then_some(id)
            );
        }
        for id in [6_001, 6_002, 6_010] {
            m.insert(row(id)).unwrap();
        }
        m.bulk_insert((6_020..6_030).map(row).collect()).unwrap();
        let mut seen = Vec::new();
        m.for_each_entity(|r| {
            seen.push(r.id.raw());
            true
        });
        seen.sort_unstable();
        let wanted: Vec<u64> = (1..=6_000)
            .filter(|id| id % 2 == 1)
            .chain([6_001, 6_002, 6_010])
            .chain(6_020..6_030)
            .collect();
        assert_eq!(seen, wanted);
        assert!(m.get(eid(6_010)).is_some());
        assert!(m.get(eid(6_025)).is_some());
    }
    #[test]
    fn batches_seal_a_full_segment_if_rows_stay_in_memory() {
        let row = |id: u64| tbl("users", id, vec![Value::Integer(id as i64)]);
        let new_mgr = |seal_between_batches| {
            let mut cfg = ManagerConfig {
                seal_between_batches,
                ..Default::default()
            };
            cfg.segment_config.max_entities = 500;
            SegmentManager::with_config("users", cfg)
        };
        let m = new_mgr(true);
        thread::scope(|s| {
            for w in 0..8 {
                let m = &m;
                s.spawn(move || {
                    for b in 0..100 {
                        let first = w * 100_000 + b * 21 + 1;
                        m.bulk_insert((first..first + 20).map(row).collect())
                            .unwrap();
                        m.insert(row(first + 20)).unwrap();
                    }
                });
            }
        });
        assert_eq!(m.count(), 8 * 2_100);
        assert_eq!(live_ids(&m).len(), 8 * 2_100);
        let (growing, sealed) = m.segments_at_once();
        assert!(sealed.len() >= 30);
        for seg in growing.iter().chain(sealed.iter()) {
            assert!(seg.read().live_entity_count() < 500 + 20 + 8);
        }
        let m = new_mgr(false);
        for first in [1, 1_001, 2_001] {
            m.bulk_insert((first..first + 600).map(row).collect())
                .unwrap();
        }
        assert_eq!(m.stats().sealed_count, 0);
    }
    fn growing_tombstones_fixture() -> SegmentManager {
        let m = consolidating_manager(1);
        let es = (0..64)
            .map(|id| {
                UnifiedEntity::table_row(
                    m.next_entity_id(),
                    "users",
                    id,
                    vec![Value::Blob(vec![7; 2048])],
                )
            })
            .collect();
        let ids = m.bulk_insert(es).unwrap();
        del_first(&m, &ids, 48);
        assert_eq!(m.stats().sealed_count, 0);
        m
    }
    #[test]
    fn pressure_consolidation_reclaims_unsealed_tombstones() {
        let m = growing_tombstones_fixture();
        let before = m.resident_bytes();
        assert!(m.reclaimable_bytes() > 0);
        assert!(m.pressure_consolidation_tick());
        drain_maintenance(&m);
        assert_eq!(live_ids(&m), (49..=64).collect::<Vec<_>>());
        assert!(m.resident_bytes() < before);
        assert_eq!(m.stats().consolidation.tombstones_reclaimed, 48);
    }
    #[test]
    fn pressure_consolidation_preserves_pinned_growing_source_accounting() {
        let m = growing_tombstones_fixture();
        let src = Arc::clone(m.growing.read().as_ref().unwrap());
        let weak = Arc::downgrade(&src);
        assert!(m.pressure_consolidation_tick());
        drain_maintenance(&m);
        assert_eq!(live_ids(&m), (49..=64).collect::<Vec<_>>());
        let src_bytes = src.read().resident_bytes();
        let held = m.resident_bytes();
        assert!(held >= src_bytes);
        drop(src);
        assert!(weak.upgrade().is_none());
        assert_eq!(held - m.resident_bytes(), src_bytes);
    }
    #[test]
    fn pressure_consolidation_keeps_clean_and_disabled_growing_sources_open() {
        let clean = consolidating_manager(1);
        ins_seq(&clean, 1);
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
        let m = consolidating_manager(1);
        let ids = seal_bulk_segment(&m, 100);
        del_first(&m, &ids, 40);
        let before = m.resident_bytes();
        assert!(m.pressure_consolidation_tick());
        let copied = m
            .consolidation
            .read()
            .as_ref()
            .unwrap()
            .merged
            .resident_bytes();
        assert!(copied > 0);
        assert!(m.resident_bytes() >= before + copied);
        drain_maintenance(&m);
        assert!(m.resident_bytes() < before);
    }
    #[test]
    fn delete_heavy_workload_reclaims_tombstoned_memory_and_counts_it() {
        let m = consolidating_manager(CONSOLIDATION_ENTITIES_PER_TICK);
        let ids = seal_bulk_segment(&m, 100);
        let before_del = m.resident_bytes();
        del_first(&m, &ids, 40);
        let with_tombs = m.resident_bytes();
        assert!(with_tombs > before_del);
        let survivors = live_ids(&m);
        assert_eq!(survivors.len(), 60);
        drain_maintenance(&m);
        let stats = m.stats();
        assert_eq!(stats.consolidation.runs_started, 1);
        assert_eq!(stats.consolidation.runs_completed, 1);
        assert_eq!(stats.consolidation.segments_merged, 1);
        assert_eq!(stats.consolidation.tombstones_reclaimed, 40);
        assert!(stats.consolidation.bytes_reclaimed > 0);
        let after = m.resident_bytes();
        assert!(after <= before_del);
        assert_eq!(with_tombs - after, stats.consolidation.bytes_reclaimed);
        assert_eq!(stats.total_memory_bytes, after as usize);
        assert_eq!(live_ids(&m), survivors);
        assert_eq!(m.sealed.read().len(), 1);
        assert_eq!(m.sealed.read()[0].read().tombstone_count(), 0);
    }
    #[test]
    fn query_results_are_identical_before_during_and_after_consolidation() {
        let m = consolidating_manager(3);
        let ids = seal_bulk_segment(&m, 20);
        seal_bulk_segment(&m, 20);
        del_first(&m, &ids, 10);
        let before = live_ids(&m);
        let (survivor, tombstoned) = (*ids.last().unwrap(), ids[0]);
        let check = || {
            assert_eq!(live_ids(&m), before);
            assert!(m.get(survivor).is_some());
            assert!(m.get(tombstoned).is_none());
            assert_eq!(m.get_by_kind("table").len(), before.len());
        };
        let mut ticks = 0;
        while m.consolidation.read().is_some() || ticks == 0 {
            m.run_maintenance().unwrap();
            check();
            ticks += 1;
            assert!(ticks < 1_000);
        }
        assert!(ticks > 2);
        check();
    }
    #[test]
    fn get_by_kind_reaches_sealed_segments() {
        let m = consolidating_manager(CONSOLIDATION_ENTITIES_PER_TICK);
        let ids = seal_bulk_segment(&m, 5);
        assert!(m.delete(ids[0]).unwrap());
        assert_eq!(m.get_by_kind("table").len(), 4);
        assert_eq!(m.get_by_kind("vector").len(), 0);
    }
    #[test]
    fn consolidation_is_paced_by_the_per_tick_entity_bound() {
        const PER_TICK: usize = 4;
        let m = consolidating_manager(PER_TICK);
        let ids = seal_bulk_segment(&m, 60);
        del_first(&m, &ids, 30);
        m.run_maintenance().unwrap();
        assert_eq!(m.consolidation_progress(), Some(PER_TICK as u64));
        let (mut prev, mut ticks) = (PER_TICK as u64, 1);
        while let Some(copied) = m.consolidation_progress() {
            assert!(copied - prev <= PER_TICK as u64);
            prev = copied;
            m.run_maintenance().unwrap();
            ticks += 1;
            assert!(ticks < 100);
        }
        assert!(ticks >= 8);
        assert_eq!(m.stats().consolidation.runs_completed, 1);
        assert_eq!(live_ids(&m).len(), 30);
    }
    #[test]
    fn sealed_segment_count_above_the_limit_triggers_a_merge() {
        let m = mgr_cfg("test", 3, CONSOLIDATION_ENTITIES_PER_TICK);
        for _ in 0..4 {
            seal_bulk_segment(&m, 5);
        }
        assert_eq!(m.sealed.read().len(), 4);
        let before = live_ids(&m);
        drain_maintenance(&m);
        assert_eq!(m.sealed.read().len(), 1);
        assert_eq!(m.stats().consolidation.segments_merged, 4);
        assert_eq!(m.stats().consolidation.tombstones_reclaimed, 0);
        assert_eq!(live_ids(&m), before);
    }
    #[test]
    fn no_journal_is_read_when_one_of_them_does_not_reach_back() {
        let read = || CHECKPOINT_JOURNALS_READ.with(|c| c.replace(0));
        let m = consolidating_manager(CONSOLIDATION_ENTITIES_PER_TICK);
        seal_bulk_segment(&m, 1);
        let before = m.checkpoint_revisions();
        let new = ins_seq(&m, 2);
        read();
        assert_eq!(m.checkpoint_mutations_since(&before), Some(vec![new]));
        assert_eq!(read(), 1);
        let m = consolidating_manager(CONSOLIDATION_ENTITIES_PER_TICK);
        ins_seq(&m, 1);
        let before = m.checkpoint_revisions();
        for n in 0..=CHECKPOINT_MUTATIONS_MAX as u64 {
            ins_seq(&m, n + 2);
        }
        m.force_seal().unwrap();
        ins_seq(&m, 1);
        assert_eq!(m.checkpoint_revisions().len(), 2);
        read();
        assert_eq!(m.checkpoint_mutations_since(&before), None);
        assert_eq!(read(), 0);
    }
    #[test]
    fn a_journal_that_does_not_reach_back_always_refuses() {
        for exhausted in [
            &[false][..],
            &[true],
            &[false, false],
            &[true, false],
            &[false, true],
            &[true, true],
        ] {
            let m = consolidating_manager(CONSOLIDATION_ENTITIES_PER_TICK);
            let (mut before, mut sealed) = (Vec::new(), Vec::new());
            for &ex in exhausted {
                let ids: Vec<_> = (0..4).map(|n| ins_seq(&m, n)).collect();
                before.push(m.checkpoint_revisions()[0]);
                if ex {
                    for n in 0..=CHECKPOINT_MUTATIONS_MAX as u64 {
                        ins_seq(&m, n);
                    }
                }
                m.force_seal().unwrap();
                sealed.push(ids);
            }
            let refused = exhausted.contains(&true);
            let mut changed = BTreeSet::new();
            let check = |changed: &BTreeSet<EntityId>| {
                CHECKPOINT_JOURNALS_READ.with(|c| c.set(0));
                let exp = (!refused).then(|| changed.iter().copied().collect::<Vec<_>>());
                assert_eq!(m.checkpoint_mutations_since(&before), exp);
                if refused {
                    assert_eq!(CHECKPOINT_JOURNALS_READ.with(|c| c.get()), 0);
                }
            };
            check(&changed);
            for ids in &sealed {
                stamp_xmax(&m, ids[0], 7);
                changed.insert(ids[0]);
                check(&changed);
                assert!(m.delete(ids[1]).unwrap());
                changed.insert(ids[1]);
                check(&changed);
                stamp_xmax(&m, ids[2], 8);
                stamp_xmax(&m, ids[2], 0);
                changed.insert(ids[2]);
                check(&changed);
            }
            changed.insert(ins_seq(&m, 5));
            check(&changed);
            let rb = ins_seq(&m, 6);
            assert!(m.delete(rb).unwrap());
            changed.insert(rb);
            check(&changed);
        }
    }
    #[test]
    fn a_clean_sealed_set_below_the_limit_is_never_consolidated() {
        let m = consolidating_manager(CONSOLIDATION_ENTITIES_PER_TICK);
        seal_bulk_segment(&m, 10);
        seal_bulk_segment(&m, 10);
        for _ in 0..5 {
            m.run_maintenance().unwrap();
        }
        assert_eq!(m.stats().consolidation.runs_started, 0);
        assert_eq!(m.sealed.read().len(), 2);
    }
    #[test]
    fn concurrent_readers_never_observe_a_missing_or_duplicated_entity() {
        let m = Arc::new(consolidating_manager(2));
        let ids = seal_bulk_segment(&m, 40);
        seal_bulk_segment(&m, 40);
        del_first(&m, &ids, 20);
        let exp = live_ids(&m);
        let stop = Arc::new(AtomicBool::new(false));
        let readers: Vec<_> = (0..4)
            .map(|_| {
                let (m, stop, exp) = (Arc::clone(&m), Arc::clone(&stop), exp.clone());
                thread::spawn(move || {
                    let mut scans = 0u64;
                    loop {
                        assert_eq!(live_ids(&m), exp);
                        scans += 1;
                        if stop.load(Ordering::Relaxed) {
                            break scans;
                        }
                    }
                })
            })
            .collect();
        drain_maintenance(&m);
        stop.store(true, Ordering::Relaxed);
        for r in readers {
            assert!(r.join().unwrap() > 0);
        }
        assert_eq!(m.stats().consolidation.runs_completed, 1);
        assert_eq!(live_ids(&m), exp);
    }
    #[test]
    fn a_row_deleted_mid_consolidation_is_not_resurrected_by_the_swap() {
        let m = consolidating_manager(4);
        let ids = seal_bulk_segment(&m, 20);
        del_first(&m, &ids, 6);
        m.run_maintenance().unwrap();
        assert_eq!(m.consolidation_progress(), Some(4));
        let doomed = ids[6];
        assert!(m.delete(doomed).unwrap());
        let exp = live_ids(&m);
        drain_maintenance(&m);
        assert!(m.get(doomed).is_none());
        assert_eq!(live_ids(&m), exp);
    }
    #[test]
    fn discarding_an_in_flight_consolidation_leaves_the_data_untouched() {
        let m = consolidating_manager(3);
        let ids = seal_bulk_segment(&m, 30);
        del_first(&m, &ids, 12);
        let before = live_ids(&m);
        let sealed_ids = || {
            m.sealed
                .read()
                .iter()
                .map(|s| s.read().id())
                .collect::<Vec<_>>()
        };
        let sealed_before = sealed_ids();
        m.run_maintenance().unwrap();
        m.run_maintenance().unwrap();
        assert!(m.consolidation.read().is_some());
        *m.consolidation.write() = None;
        assert_eq!(live_ids(&m), before);
        assert_eq!(sealed_ids(), sealed_before);
        assert_eq!(m.stats().consolidation.runs_completed, 0);
        drain_maintenance(&m);
        assert_eq!(live_ids(&m), before);
        assert_eq!(m.stats().consolidation.runs_completed, 1);
    }
    #[test]
    fn consolidation_preserves_entity_payload_metadata_and_sequence() {
        let m = consolidating_manager(CONSOLIDATION_ENTITIES_PER_TICK);
        let es = (0..10)
            .map(|i| {
                UnifiedEntity::table_row(
                    m.next_entity_id(),
                    "users",
                    i,
                    vec![Value::Integer(i as i64)],
                )
            })
            .collect();
        let ids = m.bulk_insert(es).unwrap();
        set_os(&m, ids[9], "linux");
        m.force_seal().unwrap();
        del_first(&m, &ids, 3);
        let sorted_all = || {
            let mut es = m.query_all(|_| true);
            es.sort_by_key(|e| e.id.raw());
            es
        };
        let before = sorted_all();
        drain_maintenance(&m);
        let after = sorted_all();
        let cols = |e: &UnifiedEntity| match &e.data {
            EntityData::Row(r) => r.columns.clone(),
            _ => Vec::new(),
        };
        assert_eq!(before.len(), after.len());
        for (old, new) in before.iter().zip(after.iter()) {
            assert_eq!(
                (old.id, cols(old), old.sequence_id),
                (new.id, cols(new), new.sequence_id)
            );
        }
        assert!(m.get_metadata(ids[9]).unwrap().has("os"));
    }
    #[test]
    fn scan_fold_with_workers_parallelizes_mixed_flat_overflow_and_deleted_segment() {
        let cfg = ManagerConfig {
            segment_config: SegmentConfig {
                max_entities: 100_000,
                max_bytes: 256 * 1024 * 1024,
                ..SegmentConfig::default()
            },
            ..ManagerConfig::default()
        };
        let m = SegmentManager::with_config("orders", cfg);
        let schema = Arc::new(vec!["id".to_string(), "amount".to_string()]);
        m.set_column_schema_if_empty((*schema).clone());
        let mk = |eid: u64, amount: i64| {
            let mut row = RowData::new(vec![Value::Integer(eid as i64), Value::Integer(amount)]);
            row.schema = Some(Arc::clone(&schema));
            UnifiedEntity::new(
                EntityId::new(eid),
                EntityKind::TableRow {
                    table: Arc::from("orders"),
                    row_id: eid,
                },
                EntityData::Row(row),
            )
        };
        // Populate 17,000 flat rows in contiguous batches.
        let batch: Vec<_> = (100u64..17_100).map(|i| mk(i, (i % 97) as i64)).collect();
        m.bulk_insert(batch).expect("");
        // Insert out-of-order single rows below base_entity_id so overflow `entities` is non-empty.
        for eid in [5u64, 17, 42, 77] {
            m.insert(mk(eid, eid as i64)).expect("");
        }
        // Tombstone both a flat row and an overflow row so `deleted` is non-empty.
        assert!(m.delete(EntityId::new(500)).expect(""));
        assert!(m.delete(EntityId::new(17)).expect(""));
        let fold_sum = |workers: usize| {
            m.scan_fold_with_workers(
                None,
                workers,
                || (0u64, 0i64),
                |acc, e| {
                    if let Some(row) = e.data.as_row() {
                        if let Some(Value::Integer(v)) = row.columns.get(1) {
                            acc.0 += 1;
                            acc.1 += *v;
                        }
                    }
                },
                |a, b| (a.0 + b.0, a.1 + b.1),
            )
        };
        let walked_before = m.rows_walked_in_memory();
        let single = fold_sum(1);
        let parallel = fold_sum(4);
        assert_eq!(parallel, single);
        assert_eq!(parallel.0, 17_000 + 4 - 2);
        assert!(m.rows_walked_in_memory() > walked_before);
    }
}
