//! Hash Index
//!
//! Provides O(1) exact-match lookups as an alternative to B-tree's O(log n).
//! Ideal for equality queries (`WHERE id = X`, `WHERE email = 'foo@bar.com'`).
//!
//! Each hash index maps a column value (as bytes) to a set of entity IDs.
//! Multi-valued: the same key can map to multiple entities (non-unique index).
//! Unique constraint is enforced at insert time when `unique = true`.

use std::collections::HashMap;
use std::ops::RangeInclusive;
use std::sync::{Arc, OnceLock};

use parking_lot::RwLock;

use super::entity::EntityId;

pub(crate) fn bounded_integer_range_size(keys: &RangeInclusive<i64>) -> Option<usize> {
    const HASH_RANGE_KEYS_MAX: usize = 128;
    let width = usize::try_from(keys.end().checked_sub(*keys.start())?).ok()?;
    (width < HASH_RANGE_KEYS_MAX).then(|| width + 1)
}

/// An owned candidate allocation. A governed provider keeps its memory reservation
/// attached until the IDs (or their consuming iterator) have been destroyed.
pub struct HashCandidates {
    ids: Vec<EntityId>,
    owner: Option<Box<dyn Send + Sync>>,
}

impl HashCandidates {
    pub(crate) fn owned(ids: Vec<EntityId>, owner: Box<dyn Send + Sync>) -> Self {
        Self {
            ids,
            owner: Some(owner),
        }
    }

    pub(crate) fn as_mut_slice(&mut self) -> &mut [EntityId] {
        &mut self.ids
    }

    pub fn truncate(&mut self, len: usize) {
        self.ids.truncate(len);
    }
}

impl From<Vec<EntityId>> for HashCandidates {
    fn from(ids: Vec<EntityId>) -> Self {
        Self { ids, owner: None }
    }
}
impl std::ops::Deref for HashCandidates {
    type Target = [EntityId];
    fn deref(&self) -> &Self::Target {
        &self.ids
    }
}
impl std::fmt::Debug for HashCandidates {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.ids.fmt(f)
    }
}
impl PartialEq<Vec<EntityId>> for HashCandidates {
    fn eq(&self, rhs: &Vec<EntityId>) -> bool {
        self.ids == *rhs
    }
}
impl PartialEq for HashCandidates {
    fn eq(&self, rhs: &Self) -> bool {
        self.ids == rhs.ids
    }
}
pub struct HashCandidateIterator {
    ids: std::vec::IntoIter<EntityId>,
    _owner: Option<Box<dyn Send + Sync>>,
}
impl Iterator for HashCandidateIterator {
    type Item = EntityId;
    fn next(&mut self) -> Option<Self::Item> {
        self.ids.next()
    }
    fn size_hint(&self) -> (usize, Option<usize>) {
        self.ids.size_hint()
    }
}
impl ExactSizeIterator for HashCandidateIterator {}
impl std::iter::FusedIterator for HashCandidateIterator {}
impl IntoIterator for HashCandidates {
    type Item = EntityId;
    type IntoIter = HashCandidateIterator;
    fn into_iter(self) -> Self::IntoIter {
        HashCandidateIterator {
            ids: self.ids.into_iter(),
            _owner: self.owner,
        }
    }
}

/// The rows of one collection that the last checkpoint deferred: versions of a
/// transaction still open, and rows whose delete it has not committed. Their
/// index entries were not published, so the resident overlays keep them until
/// a checkpoint does publish them.
#[derive(Clone, Copy)]
pub(crate) enum DeferredRows<'a> {
    None,
    Rows(&'a std::collections::HashSet<EntityId>),
    /// More rows than the checkpoint lists: keep every overlay entry.
    Unknown,
}

/// The deferred rows of every collection, as `UnifiedStore::checkpoint_deferred_rows`
/// reports them.
pub(crate) type DeferredRowsByCollection =
    HashMap<String, Option<std::collections::HashSet<EntityId>>>;

pub(crate) fn deferred_rows_of<'a>(
    deferred: &'a DeferredRowsByCollection,
    collection: &str,
) -> DeferredRows<'a> {
    match deferred.get(collection) {
        None => DeferredRows::None,
        Some(Some(rows)) => DeferredRows::Rows(rows),
        Some(None) => DeferredRows::Unknown,
    }
}

/// Result of an off-lock Phase-1 published-base disjointness probe (`B-35a`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PublishedPackedPrecheck {
    /// Index is purely in-memory (`paged.is_none()`): check resident shards under lock.
    NotPaged,
    /// Published disk base is proven disjoint from every packed key in the batch
    /// at seqlock `generation`. Phase 2 under `row_constraint_lock` only needs to
    /// verify the generation is unchanged and probe the sharded in-memory overlay.
    CleanAtGeneration(u64),
    /// At least one key may exist in the published base (or the overlay is not
    /// authoritative / raced a checkpoint): caller must run the full check or fallback.
    MaybePresent,
}

/// The source store owns all mutations. This provider resolves physical
/// candidates; snapshot visibility and logical uniqueness remain runtime work.
pub(crate) trait PagedHashIndex: Send + Sync {
    fn lookup(&self, key: &[u8]) -> Result<HashCandidates, HashIndexError>;
    /// Probe sorted, distinct join keys.
    fn lookup_join_batch(
        &self,
        _keys: &[JoinHashKey],
    ) -> Result<Option<JoinHashCandidates>, HashIndexError> {
        Ok(None)
    }
    /// Answer a bounded integer range using point postings, or decline the
    /// whole range when it would require visiting the source collection.
    fn lookup_integer_range(
        &self,
        _keys: RangeInclusive<i64>,
    ) -> Result<Option<HashCandidates>, HashIndexError> {
        Ok(None)
    }
    /// The entries under `key`, counted to `entries_max` and without reading a
    /// row, so old versions may count too. `None` when it cannot tell.
    fn entries_at_most(&self, _key: &[u8], _entries_max: usize) -> Option<usize> {
        None
    }
    /// Whether it is certain, without a read, that no row is filed under `text`
    /// as a text. A value of another type can have the same bytes.
    fn excludes_text(&self, _text: &[u8]) -> bool {
        false
    }
    fn memory_bytes(&self) -> usize;
    /// A row was removed after the last publication; its published posting
    /// is now expected to dangle until the next one.
    fn note_retired(&self, _entity_id: EntityId) {}
    /// The published index was rebuilt: nothing retired before it dangles,
    /// except for the rows the checkpoint deferred.
    fn clear_retired(&self, _deferred: DeferredRows<'_>) {}
    /// A resident row was inserted; `fields` may be a partial snapshot.
    fn overlay_insert(&self, _entity_id: EntityId, _fields: &[(String, reddb_types::Value)]) {}
    /// A resident row (or one of its indexed values) was removed.
    fn overlay_delete(&self, _entity_id: EntityId, _fields: &[(String, reddb_types::Value)]) {}
    /// A resident row changed from `old_fields` to `new_fields`.
    fn overlay_update(
        &self,
        _entity_id: EntityId,
        _old_fields: &[(String, reddb_types::Value)],
        _new_fields: &[(String, reddb_types::Value)],
    ) {
    }
    /// Fast sharded overlay lookup when all rows are resident in the overlay
    /// (zero publication lock, zero SHA-256, zero entity clone, `M-14`).
    /// Returns `true` when `visit` was invoked with an authoritative slice.
    fn try_lookup_fast_with(&self, _key: &[u8], _visit: &mut dyn FnMut(&[EntityId])) -> bool {
        false
    }
    /// Single-pass paged point lookup delivering verified matching
    /// [`super::UnifiedEntity`] references directly to `visit` in ascending
    /// `EntityId` order (`M-14`), eliminating duplicate primary B-tree fetches
    /// and decodes on published collections.
    ///
    /// Returns `Ok(Some(()))` when handled directly (including zero matches) or
    /// `Ok(None)` when the caller should fall back to `lookup` + `try_get`.
    fn try_lookup_entities_with(
        &self,
        _runtime: &crate::RedDBRuntime,
        _manager: &super::SegmentManager,
        _key: &[u8],
        _visit: &mut dyn FnMut(&super::UnifiedEntity) -> bool,
    ) -> Result<Option<()>, HashIndexError> {
        Ok(None)
    }
    /// Fast sharded overlay existence probe for single-PK uniqueness admission.
    /// Returns `None` when the index cannot answer from the overlay alone.
    fn try_contains_key(&self, _key: &[u8]) -> Option<bool> {
        None
    }
    /// Fast batch disjointness check across packed raw keys (`M-14`).
    /// Returns `Some(false)` only when every key is proven absent across both
    /// the sharded overlay and any published tree; `Some(true)` on a hit;
    /// `None` when the caller must fall back to full MVCC uniqueness checks.
    fn try_any_key_present_packed(&self, _buf: &[u8], _ranges: &[(usize, usize)]) -> Option<bool> {
        None
    }
    /// Off-lock Phase-1 published-base disjointness probe (`B-35a`). Runs
    /// outside `row_constraint_lock` so concurrent batch writers never hold
    /// locks across B-tree probes or pin index trees during checkpoints.
    fn precheck_published_packed(
        &self,
        _buf: &[u8],
        _ranges: &[(usize, usize)],
    ) -> PublishedPackedPrecheck {
        PublishedPackedPrecheck::MaybePresent
    }
    /// Phase-2 overlay-only disjointness check paired with a `CleanAtGeneration`
    /// Phase-1 precheck (`B-35a`). Returns `None` if a checkpoint raced since
    /// `expected_generation` or the overlay became non-authoritative.
    fn try_any_key_present_packed_overlay_at(
        &self,
        _buf: &[u8],
        _ranges: &[(usize, usize)],
        _expected_generation: u64,
    ) -> Option<bool> {
        None
    }
    /// Insert a pre-encoded raw single-column key directly into the sharded
    /// overlay (`M-14` fast update path).
    fn overlay_insert_raw(&self, _key: &[u8], _entity_id: EntityId) {}
    /// Let the overlay answer for a published row that is about to change.
    fn overlay_adopt_raw(&self, _key: &[u8], _entity_id: EntityId) {}
    fn overlay_adopt(&self, _entity_id: EntityId, _fields: &[(String, reddb_types::Value)]) {}
    /// Mark a superseded/rolled-back row removed in the sharded overlay (`M-14`).
    fn overlay_delete_raw(&self, _entity_id: EntityId) {}
    /// Insert a batch of pre-encoded raw keys into the sharded overlay (`M-14`).
    fn overlay_insert_packed_batch(
        &self,
        _buf: &[u8],
        _ranges: &[(usize, usize)],
        _ids: &[EntityId],
    ) {
    }
    /// Zero-clone columnar batch insert into the sharded overlay (`B-35a`).
    /// Returns `true` when handled directly; `false` when the caller should
    /// fall back to named-field snapshots for this provider (e.g. dot-path keys).
    fn overlay_insert_columnar_batch(
        &self,
        _ids: &[EntityId],
        _schema: &[String],
        _rows: &[Vec<reddb_types::Value>],
    ) -> bool {
        false
    }
}

/// Numeric join keys and fixed-width digests of textual join keys.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum JoinHashKey {
    Number(u64),
    Text([u8; 32]),
}

/// Join keys paired with physical posting IDs.
pub(crate) struct JoinHashCandidates {
    pub(crate) postings: Vec<(JoinHashKey, EntityId)>,
    pub(crate) resident_postings: usize,
    pub(crate) resident_rows: usize,
    pub(crate) _reservation: Box<dyn Send + Sync>,
}

/// Number of trailing posting slots scanned when an incoming ID exceeds
/// [`TailBoundedPostings::max_outside_last_256`] (`selection/README.md` §2).
const MANY_POSTING_TAIL_WINDOW: usize = 256;

/// Tail-bounded posting list for skewed non-unique [`HashIndex`] keys
/// (`selection/README.md` §2).
///
/// Keeps the authoritative `Vec<EntityId>` intact alongside two monotonic
/// upper bounds:
/// - `max_ever`: upper bound on every `EntityId` currently in `ids`.
/// - `max_outside_last_256`: upper bound on every `EntityId` in
///   `ids[..ids.len().saturating_sub(256)]`.
///
/// An ID strictly greater than `max_ever` is absent in `O(1)` without scanning
/// `ids`. An ID strictly greater than `max_outside_last_256` can only appear
/// within the last 256 positions, capping duplicate/removal/replacement probes
/// at `O(256)` instead of `O(N)`. Any older ID falls back to an exact full
/// scan, preserving exact set contents and insertion order.
///
/// Removals and replacements may leave either bound stale-high; a stale-high
/// bound only widens the search and can never miss an existing element or
/// invent a false duplicate.
#[derive(Debug, Clone)]
pub(crate) struct TailBoundedPostings {
    ids: Vec<EntityId>,
    max_ever: u64,
    max_outside_last_256: u64,
}

impl PartialEq for TailBoundedPostings {
    fn eq(&self, other: &Self) -> bool {
        self.ids == other.ids
    }
}

impl Eq for TailBoundedPostings {}

impl TailBoundedPostings {
    #[inline]
    fn new(first: EntityId, second: EntityId) -> Self {
        Self {
            ids: vec![first, second],
            max_ever: first.raw().max(second.raw()),
            max_outside_last_256: 0,
        }
    }

    #[inline]
    fn as_slice(&self) -> &[EntityId] {
        self.ids.as_slice()
    }

    #[inline]
    fn contains(&self, target: &EntityId) -> bool {
        let raw = target.raw();
        if raw > self.max_ever {
            return false;
        }
        let start = if raw > self.max_outside_last_256 {
            self.ids.len().saturating_sub(MANY_POSTING_TAIL_WINDOW)
        } else {
            0
        };
        self.ids[start..].contains(target)
    }

    #[inline]
    fn push(&mut self, id: EntityId) {
        let raw = id.raw();
        if raw > self.max_ever {
            self.max_ever = raw;
        }
        if self.ids.len() >= MANY_POSTING_TAIL_WINDOW {
            let exiting = self.ids[self.ids.len() - MANY_POSTING_TAIL_WINDOW].raw();
            if exiting > self.max_outside_last_256 {
                self.max_outside_last_256 = exiting;
            }
        }
        self.ids.push(id);
    }

    #[inline]
    fn remove_first(&mut self, target: EntityId) -> bool {
        let target_raw = target.raw();
        if target_raw > self.max_ever {
            return false;
        }
        let start = if target_raw > self.max_outside_last_256 {
            self.ids.len().saturating_sub(MANY_POSTING_TAIL_WINDOW)
        } else {
            0
        };
        let Some(rel_pos) = self.ids[start..].iter().position(|id| *id == target) else {
            return false;
        };
        let pos = start + rel_pos;
        let new_prefix_end = self
            .ids
            .len()
            .saturating_sub(1)
            .saturating_sub(MANY_POSTING_TAIL_WINDOW);
        if pos < new_prefix_end {
            if let Some(&last) = self.ids.last() {
                let last_raw = last.raw();
                if last_raw > self.max_outside_last_256 {
                    self.max_outside_last_256 = last_raw;
                }
            }
        }
        self.ids.swap_remove(pos);
        true
    }

    #[inline]
    fn replace_first(&mut self, old_id: EntityId, new_id: EntityId) -> bool {
        let old_raw = old_id.raw();
        if old_raw > self.max_ever {
            return false;
        }
        let start = if old_raw > self.max_outside_last_256 {
            self.ids.len().saturating_sub(MANY_POSTING_TAIL_WINDOW)
        } else {
            0
        };
        let Some(rel_pos) = self.ids[start..].iter().position(|id| *id == old_id) else {
            return false;
        };
        let pos = start + rel_pos;
        self.ids[pos] = new_id;
        let new_raw = new_id.raw();
        if new_raw > self.max_ever {
            self.max_ever = new_raw;
        }
        if pos < self.ids.len().saturating_sub(MANY_POSTING_TAIL_WINDOW)
            && new_raw > self.max_outside_last_256
        {
            self.max_outside_last_256 = new_raw;
        }
        true
    }

    #[inline]
    fn probe_insert(&self, incoming: EntityId, sample_lag: bool) -> (bool, ManyPostingSample) {
        let len = self.ids.len();
        let incoming_raw = incoming.raw();
        let is_duplicate = if incoming_raw > self.max_ever {
            false
        } else if incoming_raw > self.max_outside_last_256 {
            let start = len.saturating_sub(MANY_POSTING_TAIL_WINDOW);
            self.ids[start..].contains(&incoming)
        } else {
            self.ids.contains(&incoming)
        };
        let lag = sample_lag.then(|| {
            if incoming_raw > self.max_ever {
                ManyPostingLagClass::AboveMax
            } else {
                let within_64 = self.max_ever.saturating_sub(incoming_raw) < 64;
                let above_prefix =
                    len <= MANY_POSTING_TAIL_WINDOW || incoming_raw > self.max_outside_last_256;
                match (within_64, above_prefix) {
                    (true, true) => ManyPostingLagClass::WithinWindow64AndTail256,
                    (true, false) => ManyPostingLagClass::WithinWindow64Only,
                    (false, true) => ManyPostingLagClass::WithinTail256Only,
                    (false, false) => ManyPostingLagClass::OutsideTail256,
                }
            }
        });
        (
            is_duplicate,
            ManyPostingSample {
                len,
                is_duplicate,
                lag,
            },
        )
    }
}

/// Heap allocation size charged when a resident [`HashIndex`] key promotes from
/// inline `One(EntityId)` to boxed `Many(Box<TailBoundedPostings>)`.
const MANY_POSTING_BOX_BYTES: usize = std::mem::size_of::<TailBoundedPostings>();

/// Compact posting list for resident hash and sorted secondary indexes.
///
/// Unique and single-match keys store their single `EntityId` inline (16 bytes
/// total, zero heap allocation) instead of allocating a `Vec<EntityId>` (24 B
/// inline + 32–48 B heap block per unique key).
///
/// Parameterized by the boxed `Many` payload so sorted B-tree indexes keep the
/// plain `Box<Vec<EntityId>>` default (zero extra bytes on indexes that never
/// run `contains`), while [`HashIndex`] uses `CompactPostings<TailBoundedPostings>`
/// to eliminate `O(N^2)` duplicate scans on skewed keys while keeping the
/// inline enum strictly 16 bytes.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) enum CompactPostings<M = Vec<EntityId>> {
    #[default]
    Empty,
    One(EntityId),
    Many(Box<M>),
}

const _: () = assert!(std::mem::size_of::<CompactPostings>() == 16);
const _: () = assert!(std::mem::size_of::<CompactPostings<TailBoundedPostings>>() == 16);
// Budget one Vec and two bounds, including target-specific padding (32 B on wasm32, 40 B on x64).
const _: () = assert!(MANY_POSTING_BOX_BYTES == std::mem::size_of::<(Vec<EntityId>, u64, u64)>());

impl CompactPostings<Vec<EntityId>> {
    #[inline]
    pub(crate) fn as_slice(&self) -> &[EntityId] {
        match self {
            Self::Empty => &[],
            Self::One(id) => std::slice::from_ref(id),
            Self::Many(ids) => ids.as_slice(),
        }
    }

    #[inline]
    pub(crate) fn len(&self) -> usize {
        self.as_slice().len()
    }

    #[inline]
    pub(crate) fn is_empty(&self) -> bool {
        matches!(self, Self::Empty)
    }

    #[inline]
    pub(crate) fn iter(&self) -> std::slice::Iter<'_, EntityId> {
        self.as_slice().iter()
    }

    #[inline]
    pub(crate) fn push(&mut self, id: EntityId) {
        match self {
            Self::Empty => *self = Self::One(id),
            Self::One(existing) => {
                let first = *existing;
                *self = Self::Many(Box::new(vec![first, id]));
            }
            Self::Many(ids) => ids.push(id),
        }
    }

    #[inline]
    pub(crate) fn retain<F>(&mut self, keep: F)
    where
        F: FnMut(&EntityId) -> bool,
    {
        match self {
            Self::Empty => {}
            Self::One(existing) => {
                let mut keep = keep;
                if !keep(existing) {
                    *self = Self::Empty;
                }
            }
            Self::Many(ids) => {
                ids.retain(keep);
                match ids.len() {
                    0 => *self = Self::Empty,
                    1 => *self = Self::One(ids[0]),
                    _ => {}
                }
            }
        }
    }
}

impl CompactPostings<TailBoundedPostings> {
    #[inline]
    pub(crate) fn as_slice(&self) -> &[EntityId] {
        match self {
            Self::Empty => &[],
            Self::One(id) => std::slice::from_ref(id),
            Self::Many(postings) => postings.as_slice(),
        }
    }

    #[inline]
    pub(crate) fn len(&self) -> usize {
        self.as_slice().len()
    }

    #[inline]
    pub(crate) fn is_empty(&self) -> bool {
        matches!(self, Self::Empty)
    }

    #[inline]
    fn is_many(&self) -> bool {
        matches!(self, Self::Many(_))
    }

    #[inline]
    pub(crate) fn contains(&self, target: &EntityId) -> bool {
        match self {
            Self::Empty => false,
            Self::One(id) => id == target,
            Self::Many(postings) => postings.contains(target),
        }
    }

    #[inline]
    pub(crate) fn push(&mut self, id: EntityId) {
        match self {
            Self::Empty => *self = Self::One(id),
            Self::One(existing) => {
                let first = *existing;
                *self = Self::Many(Box::new(TailBoundedPostings::new(first, id)));
            }
            Self::Many(postings) => postings.push(id),
        }
    }

    #[inline]
    pub(crate) fn remove_first(&mut self, target: EntityId) -> bool {
        match self {
            Self::Empty => false,
            Self::One(existing) => {
                if *existing == target {
                    *self = Self::Empty;
                    true
                } else {
                    false
                }
            }
            Self::Many(postings) => {
                if postings.remove_first(target) {
                    match postings.ids.len() {
                        0 => *self = Self::Empty,
                        1 => *self = Self::One(postings.ids[0]),
                        _ => {}
                    }
                    true
                } else {
                    false
                }
            }
        }
    }

    #[inline]
    pub(crate) fn replace_first(&mut self, old_id: EntityId, new_id: EntityId) -> bool {
        match self {
            Self::Empty => false,
            Self::One(existing) => {
                if *existing == old_id {
                    *existing = new_id;
                    true
                } else {
                    false
                }
            }
            Self::Many(postings) => postings.replace_first(old_id, new_id),
        }
    }

    #[cfg(test)]
    #[inline]
    pub(crate) fn retain<F>(&mut self, mut keep: F)
    where
        F: FnMut(&EntityId) -> bool,
    {
        match self {
            Self::Empty => {}
            Self::One(existing) => {
                if !keep(existing) {
                    *self = Self::Empty;
                }
            }
            Self::Many(postings) => {
                // Stable retain cannot increase the number of elements after any
                // retained entry, so both `max_ever` and `max_outside_last_256`
                // remain valid upper bounds.
                postings.ids.retain(keep);
                match postings.ids.len() {
                    0 => *self = Self::Empty,
                    1 => *self = Self::One(postings.ids[0]),
                    _ => {}
                }
            }
        }
    }
}

/// Inline-small byte key for `HashIndex` (24 bytes, same stack footprint as
/// `Vec<u8>`, zero heap allocation for every key ≤ 22 bytes — covering all
/// integer, bigint, float, timestamp, UUID and short-text PKs).
#[derive(Debug, Clone)]
pub(crate) enum InlineIndexKey {
    Inline { len: u8, bytes: [u8; 22] },
    Heap(Box<[u8]>),
}

impl InlineIndexKey {
    #[inline]
    pub(crate) fn from_vec(key: Vec<u8>) -> Self {
        if key.len() <= 22 {
            let mut bytes = [0u8; 22];
            bytes[..key.len()].copy_from_slice(&key);
            Self::Inline {
                len: key.len() as u8,
                bytes,
            }
        } else {
            Self::Heap(key.into_boxed_slice())
        }
    }

    #[inline]
    pub(crate) fn from_slice(key: &[u8]) -> Self {
        if key.len() <= 22 {
            let mut bytes = [0u8; 22];
            bytes[..key.len()].copy_from_slice(key);
            Self::Inline {
                len: key.len() as u8,
                bytes,
            }
        } else {
            Self::Heap(key.to_vec().into_boxed_slice())
        }
    }

    #[inline]
    fn as_slice(&self) -> &[u8] {
        match self {
            Self::Inline { len, bytes } => &bytes[..usize::from(*len)],
            Self::Heap(boxed) => boxed,
        }
    }

    #[inline]
    fn len(&self) -> usize {
        self.as_slice().len()
    }
}

impl std::borrow::Borrow<[u8]> for InlineIndexKey {
    #[inline]
    fn borrow(&self) -> &[u8] {
        self.as_slice()
    }
}

impl PartialEq for InlineIndexKey {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        self.as_slice() == other.as_slice()
    }
}

impl Eq for InlineIndexKey {}

impl std::hash::Hash for InlineIndexKey {
    #[inline]
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.as_slice().hash(state);
    }
}

/// Adaptive backing map for [`HashIndex`].
///
/// Single-column integer / bigint / unsigned / float indexes (including every
/// auto-created `__pk_idx_*` primary-key index) encode keys as exact 8-byte
/// little-endian slices. Storing them in `Fixed8Unique(HashMap<u64, EntityId>)`
/// shrinks each slot from 41 B (`InlineIndexKey` + `CompactPostings` + ctrl) to
/// 17 B (-58.5% RAM!) and hashes a single `u64` instead of a byte slice.
/// Promotes transparently to `Generic` on any non-8-byte key or multi-posting
/// collision.
enum HashIndexEntries {
    Empty,
    Fixed8Unique(HashMap<u64, EntityId>),
    Generic(HashMap<InlineIndexKey, CompactPostings<TailBoundedPostings>>),
}

/// Per-entry estimated bytes for the compact `Fixed8Unique` fast path
/// (8 B key + 8 B entity_id + hash-table control/load-factor overhead).
const FIXED8_HASH_ENTRY_BYTES: usize = 24;

#[inline]
fn key_as_u64(key: &[u8]) -> Option<u64> {
    <[u8; 8]>::try_from(key).ok().map(u64::from_le_bytes)
}

/// Passive relaxed-atomic telemetry snapshot for skewed non-unique
/// `CompactPostings::Many` inserts (`selection/README.md` §2).
///
/// Updated strictly outside shard write locks using `Ordering::Relaxed` so we
/// can measure real-workload posting-length skew, duplicate rate, and
/// out-of-order ID lag before promoting a tail-bound or sliding-window hint.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ManyPostingSkewSnapshot {
    pub many_inserts_total: u64,
    pub many_duplicates_total: u64,
    pub len_2_to_7: u64,
    pub len_8_to_31: u64,
    pub len_32_to_255: u64,
    pub len_256_to_1023: u64,
    pub len_1024_to_4095: u64,
    pub len_4096_plus: u64,
    pub max_observed_len: u64,
    pub lag_samples_total: u64,
    pub lag_above_max: u64,
    pub lag_within_window_64: u64,
    pub lag_within_tail_256: u64,
    pub lag_outside_tail_256: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ManyPostingLagClass {
    AboveMax,
    WithinWindow64AndTail256,
    WithinWindow64Only,
    WithinTail256Only,
    OutsideTail256,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct ManyPostingSample {
    len: usize,
    is_duplicate: bool,
    lag: Option<ManyPostingLagClass>,
}

const MANY_POSTING_LAG_SAMPLE_MASK: u32 = 0xF; // sample 1st + 1-in-16 Many inserts

#[repr(align(128))]
struct ManyPostingSkewCounters {
    many_inserts_total: std::sync::atomic::AtomicU64,
    many_duplicates_total: std::sync::atomic::AtomicU64,
    len_2_to_7: std::sync::atomic::AtomicU64,
    len_8_to_31: std::sync::atomic::AtomicU64,
    len_32_to_255: std::sync::atomic::AtomicU64,
    len_256_to_1023: std::sync::atomic::AtomicU64,
    len_1024_to_4095: std::sync::atomic::AtomicU64,
    len_4096_plus: std::sync::atomic::AtomicU64,
    max_observed_len: std::sync::atomic::AtomicU64,
    lag_samples_total: std::sync::atomic::AtomicU64,
    lag_above_max: std::sync::atomic::AtomicU64,
    lag_within_window_64: std::sync::atomic::AtomicU64,
    lag_within_tail_256: std::sync::atomic::AtomicU64,
    lag_outside_tail_256: std::sync::atomic::AtomicU64,
}

impl ManyPostingSkewCounters {
    const fn new() -> Self {
        use std::sync::atomic::AtomicU64;
        Self {
            many_inserts_total: AtomicU64::new(0),
            many_duplicates_total: AtomicU64::new(0),
            len_2_to_7: AtomicU64::new(0),
            len_8_to_31: AtomicU64::new(0),
            len_32_to_255: AtomicU64::new(0),
            len_256_to_1023: AtomicU64::new(0),
            len_1024_to_4095: AtomicU64::new(0),
            len_4096_plus: AtomicU64::new(0),
            max_observed_len: AtomicU64::new(0),
            lag_samples_total: AtomicU64::new(0),
            lag_above_max: AtomicU64::new(0),
            lag_within_window_64: AtomicU64::new(0),
            lag_within_tail_256: AtomicU64::new(0),
            lag_outside_tail_256: AtomicU64::new(0),
        }
    }

    #[inline]
    fn record(&self, sample: ManyPostingSample) {
        use std::sync::atomic::Ordering::Relaxed;
        self.many_inserts_total.fetch_add(1, Relaxed);
        if sample.is_duplicate {
            self.many_duplicates_total.fetch_add(1, Relaxed);
        }
        let len = sample.len;
        let bucket = if len < 8 {
            &self.len_2_to_7
        } else if len < 32 {
            &self.len_8_to_31
        } else if len < 256 {
            &self.len_32_to_255
        } else if len < 1024 {
            &self.len_256_to_1023
        } else if len < 4096 {
            &self.len_1024_to_4095
        } else {
            &self.len_4096_plus
        };
        bucket.fetch_add(1, Relaxed);
        let len_u64 = len as u64;
        if len_u64 > self.max_observed_len.load(Relaxed) {
            self.max_observed_len.fetch_max(len_u64, Relaxed);
        }
        if let Some(lag) = sample.lag {
            self.lag_samples_total.fetch_add(1, Relaxed);
            match lag {
                ManyPostingLagClass::AboveMax => {
                    self.lag_above_max.fetch_add(1, Relaxed);
                }
                ManyPostingLagClass::WithinWindow64AndTail256 => {
                    self.lag_within_window_64.fetch_add(1, Relaxed);
                    self.lag_within_tail_256.fetch_add(1, Relaxed);
                }
                ManyPostingLagClass::WithinWindow64Only => {
                    self.lag_within_window_64.fetch_add(1, Relaxed);
                }
                ManyPostingLagClass::WithinTail256Only => {
                    self.lag_within_tail_256.fetch_add(1, Relaxed);
                }
                ManyPostingLagClass::OutsideTail256 => {
                    self.lag_outside_tail_256.fetch_add(1, Relaxed);
                }
            }
        }
    }

    fn snapshot(&self) -> ManyPostingSkewSnapshot {
        use std::sync::atomic::Ordering::Relaxed;
        ManyPostingSkewSnapshot {
            many_inserts_total: self.many_inserts_total.load(Relaxed),
            many_duplicates_total: self.many_duplicates_total.load(Relaxed),
            len_2_to_7: self.len_2_to_7.load(Relaxed),
            len_8_to_31: self.len_8_to_31.load(Relaxed),
            len_32_to_255: self.len_32_to_255.load(Relaxed),
            len_256_to_1023: self.len_256_to_1023.load(Relaxed),
            len_1024_to_4095: self.len_1024_to_4095.load(Relaxed),
            len_4096_plus: self.len_4096_plus.load(Relaxed),
            max_observed_len: self.max_observed_len.load(Relaxed),
            lag_samples_total: self.lag_samples_total.load(Relaxed),
            lag_above_max: self.lag_above_max.load(Relaxed),
            lag_within_window_64: self.lag_within_window_64.load(Relaxed),
            lag_within_tail_256: self.lag_within_tail_256.load(Relaxed),
            lag_outside_tail_256: self.lag_outside_tail_256.load(Relaxed),
        }
    }
}

static MANY_POSTING_SKEW_COUNTERS: ManyPostingSkewCounters = ManyPostingSkewCounters::new();

/// Snapshot passive off-lock skew telemetry across all `CompactPostings::Many`
/// non-unique hash-index inserts in this process.
pub fn hash_index_many_posting_skew_snapshot() -> ManyPostingSkewSnapshot {
    MANY_POSTING_SKEW_COUNTERS.snapshot()
}

#[inline]
fn record_many_posting_sample(sample: ManyPostingSample) {
    MANY_POSTING_SKEW_COUNTERS.record(sample);
}

#[cfg(test)]
fn probe_many_posting(
    ids: &[EntityId],
    incoming: EntityId,
    sample_lag: bool,
) -> (bool, ManyPostingSample) {
    let len = ids.len();
    if !sample_lag {
        let is_duplicate = ids.contains(&incoming);
        return (
            is_duplicate,
            ManyPostingSample {
                len,
                is_duplicate,
                lag: None,
            },
        );
    }
    let incoming_raw = incoming.raw();
    let prefix_end = len.saturating_sub(MANY_POSTING_TAIL_WINDOW);
    let mut is_duplicate = false;
    let mut max_id = 0u64;
    let mut prefix_max: Option<u64> = None;
    for (idx, &id) in ids.iter().enumerate() {
        let raw = id.raw();
        if raw == incoming_raw {
            is_duplicate = true;
        }
        if raw > max_id {
            max_id = raw;
        }
        if idx < prefix_end {
            prefix_max = Some(prefix_max.map_or(raw, |cur| cur.max(raw)));
        }
    }
    let lag = if incoming_raw > max_id {
        ManyPostingLagClass::AboveMax
    } else {
        let within_64 = max_id.saturating_sub(incoming_raw) < 64;
        let above_prefix = prefix_max.is_none_or(|p| incoming_raw > p);
        match (within_64, above_prefix) {
            (true, true) => ManyPostingLagClass::WithinWindow64AndTail256,
            (true, false) => ManyPostingLagClass::WithinWindow64Only,
            (false, true) => ManyPostingLagClass::WithinTail256Only,
            (false, false) => ManyPostingLagClass::OutsideTail256,
        }
    };
    (
        is_duplicate,
        ManyPostingSample {
            len,
            is_duplicate,
            lag: Some(lag),
        },
    )
}

/// A single hash index on one or more columns
pub struct HashIndex {
    /// Maps key bytes → set of entity IDs
    entries: HashIndexEntries,
    paged: Option<Arc<dyn PagedHashIndex>>,
    /// Whether this index enforces uniqueness
    pub unique: bool,
    /// Number of keys
    key_count: usize,
    /// Estimated key, posting-list and map-entry bytes.
    entry_memory_bytes: usize,
    /// Shard-local non-atomic sequence for 1-in-16 passive `Many` lag sampling.
    many_sample_seq: u32,
}

impl HashIndex {
    /// Create a new hash index
    pub fn new(unique: bool) -> Self {
        Self {
            entries: HashIndexEntries::Empty,
            paged: None,
            unique,
            key_count: 0,
            entry_memory_bytes: 0,
            many_sample_seq: 0,
        }
    }

    /// Pre-reserve capacity for a batch insert to avoid repeated rehashes.
    pub fn reserve(&mut self, additional: usize) {
        if self.paged.is_some() || additional == 0 {
            return;
        }
        match &mut self.entries {
            HashIndexEntries::Empty => {
                // Default to compact Fixed8Unique when empty; promotes cleanly
                // on first non-8-byte key if needed.
                self.entries = HashIndexEntries::Fixed8Unique(HashMap::with_capacity(additional));
            }
            HashIndexEntries::Fixed8Unique(map) => map.reserve(additional),
            HashIndexEntries::Generic(map) => map.reserve(additional),
        }
    }

    /// Promote `Empty` or `Fixed8Unique` into `Generic`, recomputing
    /// `entry_memory_bytes` cleanly so later removals never drift or underflow.
    fn ensure_generic(&mut self) {
        if matches!(self.entries, HashIndexEntries::Generic(_)) {
            return;
        }
        let prev = std::mem::replace(&mut self.entries, HashIndexEntries::Empty);
        let generic = match prev {
            HashIndexEntries::Empty => HashMap::new(),
            HashIndexEntries::Fixed8Unique(old) => {
                let mut map = HashMap::with_capacity(old.len());
                for (k, id) in old {
                    map.insert(
                        InlineIndexKey::from_slice(&k.to_le_bytes()),
                        CompactPostings::One(id),
                    );
                }
                self.entry_memory_bytes = map.len() * (8 + 48 + std::mem::size_of::<EntityId>());
                map
            }
            HashIndexEntries::Generic(map) => map,
        };
        self.entries = HashIndexEntries::Generic(generic);
    }

    /// Insert a key → entity mapping from a borrowed slice (zero heap allocation
    /// for keys ≤ 22 bytes such as integers, bigints, floats, UUIDs, short text).
    pub fn insert_slice(&mut self, key: &[u8], entity_id: EntityId) -> Result<(), HashIndexError> {
        if let Some(sample) = self.insert_slice_with_sample(key, entity_id)? {
            record_many_posting_sample(sample);
        }
        Ok(())
    }

    fn insert_slice_with_sample(
        &mut self,
        key: &[u8],
        entity_id: EntityId,
    ) -> Result<Option<ManyPostingSample>, HashIndexError> {
        if self.paged.is_some() {
            return Ok(None);
        }
        if let Some(k) = key_as_u64(key) {
            match &mut self.entries {
                HashIndexEntries::Empty => {
                    let mut map = HashMap::new();
                    map.insert(k, entity_id);
                    self.entries = HashIndexEntries::Fixed8Unique(map);
                    self.key_count += 1;
                    self.entry_memory_bytes += FIXED8_HASH_ENTRY_BYTES;
                    return Ok(None);
                }
                HashIndexEntries::Fixed8Unique(map) => {
                    if let Some(&existing) = map.get(&k) {
                        if self.unique {
                            return Err(HashIndexError::DuplicateKey);
                        }
                        if existing == entity_id {
                            return Ok(None);
                        }
                        // Non-unique collision: promote to Generic postings map.
                    } else {
                        map.insert(k, entity_id);
                        self.key_count += 1;
                        self.entry_memory_bytes += FIXED8_HASH_ENTRY_BYTES;
                        return Ok(None);
                    }
                }
                HashIndexEntries::Generic(_) => {}
            }
        }
        let key_bytes = key.len();
        self.ensure_generic();
        let HashIndexEntries::Generic(map) = &mut self.entries else {
            unreachable!("promoted to generic");
        };
        if let Some(entry) = map.get_mut(key) {
            if self.unique && !entry.is_empty() {
                return Err(HashIndexError::DuplicateKey);
            }
            let (already_present, sample) = match entry {
                CompactPostings::Many(postings) => {
                    self.many_sample_seq = self.many_sample_seq.wrapping_add(1);
                    let sample_lag = (self.many_sample_seq & MANY_POSTING_LAG_SAMPLE_MASK) == 1;
                    let (dup, sample) = postings.probe_insert(entity_id, sample_lag);
                    (dup, Some(sample))
                }
                _ => (entry.contains(&entity_id), None),
            };
            if !already_present {
                let was_empty = entry.is_empty();
                let was_many = entry.is_many();
                if was_empty {
                    self.entry_memory_bytes += key_bytes + 48;
                }
                entry.push(entity_id);
                if !was_many && entry.is_many() {
                    self.entry_memory_bytes += MANY_POSTING_BOX_BYTES;
                }
                self.entry_memory_bytes += std::mem::size_of::<EntityId>();
                self.key_count += 1;
            }
            return Ok(sample);
        }
        self.entry_memory_bytes += key_bytes + 48 + std::mem::size_of::<EntityId>();
        map.insert(
            InlineIndexKey::from_slice(key),
            CompactPostings::One(entity_id),
        );
        self.key_count += 1;
        Ok(None)
    }

    /// Insert a key → entity mapping.
    /// Returns `Err` if the index is unique and the key already exists.
    pub fn insert(&mut self, key: Vec<u8>, entity_id: EntityId) -> Result<(), HashIndexError> {
        if let Some(sample) = self.insert_with_sample(key, entity_id)? {
            record_many_posting_sample(sample);
        }
        Ok(())
    }

    fn insert_with_sample(
        &mut self,
        key: Vec<u8>,
        entity_id: EntityId,
    ) -> Result<Option<ManyPostingSample>, HashIndexError> {
        if self.paged.is_some() {
            return Ok(None);
        }
        if key.len() == 8 {
            return self.insert_slice_with_sample(&key, entity_id);
        }
        let key_bytes = key.len();
        self.ensure_generic();
        let HashIndexEntries::Generic(map) = &mut self.entries else {
            unreachable!("promoted to generic");
        };
        let entry = map.entry(InlineIndexKey::from_vec(key)).or_default();
        if self.unique && !entry.is_empty() {
            return Err(HashIndexError::DuplicateKey);
        }
        let (already_present, sample) = match entry {
            CompactPostings::Many(postings) => {
                self.many_sample_seq = self.many_sample_seq.wrapping_add(1);
                let sample_lag = (self.many_sample_seq & MANY_POSTING_LAG_SAMPLE_MASK) == 1;
                let (dup, sample) = postings.probe_insert(entity_id, sample_lag);
                (dup, Some(sample))
            }
            _ => (entry.contains(&entity_id), None),
        };
        if !already_present {
            let was_empty = entry.is_empty();
            let was_many = entry.is_many();
            if was_empty {
                self.entry_memory_bytes += key_bytes + 48;
            }
            entry.push(entity_id);
            if !was_many && entry.is_many() {
                self.entry_memory_bytes += MANY_POSTING_BOX_BYTES;
            }
            self.entry_memory_bytes += std::mem::size_of::<EntityId>();
            self.key_count += 1;
        }
        Ok(sample)
    }

    /// Lookup all entity IDs for an exact key match. O(1).
    pub fn get(&self, key: &[u8]) -> &[EntityId] {
        match &self.entries {
            HashIndexEntries::Empty => &[],
            HashIndexEntries::Fixed8Unique(map) => key_as_u64(key)
                .and_then(|k| map.get(&k))
                .map(std::slice::from_ref)
                .unwrap_or(&[]),
            HashIndexEntries::Generic(map) => map.get(key).map(|v| v.as_slice()).unwrap_or(&[]),
        }
    }

    /// Atomically swap `old_id` for `new_id` under the same key without
    /// deleting the key, reallocating, or leaving a missing-key gap.
    /// Preserves compact `Fixed8Unique` layout on MVCC row updates.
    pub fn replace_entity_id(&mut self, key: &[u8], old_id: EntityId, new_id: EntityId) -> bool {
        if self.paged.is_some() {
            return true;
        }
        if old_id == new_id {
            return self.contains_key(key);
        }
        match &mut self.entries {
            HashIndexEntries::Empty => false,
            HashIndexEntries::Fixed8Unique(map) => {
                if let Some(k) = key_as_u64(key) {
                    if let Some(slot) = map.get_mut(&k) {
                        if *slot == old_id {
                            *slot = new_id;
                            return true;
                        }
                    }
                }
                false
            }
            HashIndexEntries::Generic(map) => {
                if let Some(ids) = map.get_mut(key) {
                    return ids.replace_first(old_id, new_id);
                }
                false
            }
        }
    }

    /// Remove a specific entity ID from a key.
    pub fn remove(&mut self, key: &[u8], entity_id: EntityId) -> bool {
        match &mut self.entries {
            HashIndexEntries::Empty => false,
            HashIndexEntries::Fixed8Unique(map) => {
                if let Some(k) = key_as_u64(key) {
                    if map.get(&k) == Some(&entity_id) {
                        map.remove(&k);
                        self.key_count -= 1;
                        self.entry_memory_bytes = self
                            .entry_memory_bytes
                            .saturating_sub(FIXED8_HASH_ENTRY_BYTES);
                        return true;
                    }
                }
                false
            }
            HashIndexEntries::Generic(map) => {
                if let Some(ids) = map.get_mut(key) {
                    let was_many = ids.is_many();
                    if ids.remove_first(entity_id) {
                        self.key_count -= 1;
                        self.entry_memory_bytes -= std::mem::size_of::<EntityId>();
                        if was_many && !ids.is_many() {
                            self.entry_memory_bytes -= MANY_POSTING_BOX_BYTES;
                        }
                        if ids.is_empty() {
                            self.entry_memory_bytes -= key.len() + 48;
                            map.remove(key);
                        }
                        return true;
                    }
                }
                false
            }
        }
    }

    /// Remove all entries for an entity ID (slower — scans all keys).
    pub fn remove_entity(&mut self, entity_id: EntityId) {
        match &mut self.entries {
            HashIndexEntries::Empty => {}
            HashIndexEntries::Fixed8Unique(map) => {
                map.retain(|_, id| {
                    if *id == entity_id {
                        self.key_count -= 1;
                        self.entry_memory_bytes = self
                            .entry_memory_bytes
                            .saturating_sub(FIXED8_HASH_ENTRY_BYTES);
                        false
                    } else {
                        true
                    }
                });
            }
            HashIndexEntries::Generic(map) => {
                map.retain(|key, ids| {
                    let was_many = ids.is_many();
                    if ids.remove_first(entity_id) {
                        self.key_count -= 1;
                        self.entry_memory_bytes -= std::mem::size_of::<EntityId>();
                        if was_many && !ids.is_many() {
                            self.entry_memory_bytes -= MANY_POSTING_BOX_BYTES;
                        }
                    }
                    if ids.is_empty() {
                        self.entry_memory_bytes -= key.len() + 48;
                    }
                    !ids.is_empty()
                });
            }
        }
    }

    /// Check if a key exists
    pub fn contains_key(&self, key: &[u8]) -> bool {
        match &self.entries {
            HashIndexEntries::Empty => false,
            HashIndexEntries::Fixed8Unique(map) => {
                key_as_u64(key).is_some_and(|k| map.contains_key(&k))
            }
            HashIndexEntries::Generic(map) => {
                map.get(key).map(|ids| !ids.is_empty()).unwrap_or(false)
            }
        }
    }

    /// Number of distinct keys
    pub fn len(&self) -> usize {
        match &self.entries {
            HashIndexEntries::Empty => 0,
            HashIndexEntries::Fixed8Unique(map) => map.len(),
            HashIndexEntries::Generic(map) => map.len(),
        }
    }

    /// Whether the index is empty
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Total number of (key, entity_id) entries
    pub fn entry_count(&self) -> usize {
        self.key_count
    }

    /// Clear the index
    pub fn clear(&mut self) {
        self.entries = HashIndexEntries::Empty;
        self.key_count = 0;
        self.entry_memory_bytes = 0;
    }

    /// Approximate memory usage in bytes
    pub fn memory_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
            + self.entry_memory_bytes
            + self
                .paged
                .as_ref()
                .map_or(0, |provider| provider.memory_bytes())
    }
}

/// Hash index errors
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HashIndexError {
    /// Attempted to insert a duplicate key in a unique index
    DuplicateKey,
    /// An authoritative disk read or memory admission failed.
    Read(String),
    /// A retry may reserve a larger bounded decode/candidate workspace.
    ReadLimit {
        required_bytes: usize,
        limit_bytes: usize,
    },
    /// The requested index was not found in the manager registry.
    MissingIndex { collection: String, name: String },
}

impl std::fmt::Display for HashIndexError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ReadLimit {
                required_bytes,
                limit_bytes,
            } => write!(
                f,
                "hash index read needs {required_bytes} bytes; reserved workspace is {limit_bytes}"
            ),
            Self::Read(message) => write!(f, "hash index read failed: {message}"),
            Self::DuplicateKey => write!(f, "duplicate key in unique hash index"),
            Self::MissingIndex { collection, name } => {
                write!(
                    f,
                    "hash index '{name}' was not found for collection '{collection}'"
                )
            }
        }
    }
}

impl std::error::Error for HashIndexError {}

/// Configuration for a hash index
#[derive(Debug, Clone)]
pub struct HashIndexConfig {
    /// Index name
    pub name: String,
    /// Collection name
    pub collection: String,
    /// Column name(s) — concatenated for composite keys
    pub columns: Vec<String>,
    /// Whether to enforce uniqueness
    pub unique: bool,
}

/// Runtime admission for owned resident candidates. Sampling may acquire storage
/// locks; reservation must only touch the short admission ledger.
pub(crate) trait HashCandidateAdmission: Send + Sync {
    fn sample(&self) -> Result<(), HashIndexError>;
    fn reserve(&self, bytes: usize) -> Result<Box<dyn Send + Sync>, HashIndexError>;
}

/// Number of cache-line-pair-padded (`#[repr(align(128))]`) lock shards inside
/// each [`ShardedHashIndex`]. Power of two so key routing is a single
/// multiply-shift for 8-byte keys or bitmask for variable keys, cutting mixed
/// OLTP reader/writer lock contention and cross-core `RwLock` MESI bouncing by
/// 64x on multi-core hosts (`M-14`).
pub const HASH_INDEX_SHARDS: usize = 64;

#[repr(align(128))]
struct CachePaddedHashShard(RwLock<HashIndex>);

/// Sharded, cache-line-padded concurrent wrapper around [`HashIndex`].
///
/// Every point lookup, insert, replace, and delete touches only 1 of
/// [`HASH_INDEX_SHARDS`] independent 64-byte-aligned `RwLock<HashIndex>`
/// shards, so concurrent writers updating different primary keys never block
/// readers probing the other 15/16ths of the keyspace.
pub struct ShardedHashIndex {
    unique: bool,
    paged: Option<Arc<dyn PagedHashIndex>>,
    shards: [CachePaddedHashShard; HASH_INDEX_SHARDS],
}

impl ShardedHashIndex {
    fn new(unique: bool) -> Self {
        Self {
            unique,
            paged: None,
            shards: std::array::from_fn(|_| {
                CachePaddedHashShard(RwLock::new(HashIndex::new(unique)))
            }),
        }
    }

    fn new_paged(provider: Arc<dyn PagedHashIndex>) -> Self {
        Self {
            unique: false,
            paged: Some(provider),
            shards: std::array::from_fn(|_| {
                CachePaddedHashShard(RwLock::new(HashIndex::new(false)))
            }),
        }
    }

    #[inline]
    fn shard_index(key: &[u8]) -> usize {
        if let Some(k) = key_as_u64(key) {
            // 1-cycle Fibonacci hash mix for 8-byte integer/bigint primary keys
            // (top 6 bits -> 0..64).
            (k.wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 58) as usize
        } else {
            let mut h: u64 = 0xcbf2_9ce4_8422_2325;
            for &b in key {
                h ^= u64::from(b);
                h = h.wrapping_mul(0x0100_0000_01b3);
            }
            ((h ^ (h >> 32)) as usize) & (HASH_INDEX_SHARDS - 1)
        }
    }

    /// Borrow resident postings directly from a cached `Arc<ShardedHashIndex>`
    /// without touching `HashIndexManager::indices` (`M-14`). For paged indexes
    /// whose rows are all in the sharded overlay (pre-checkpoint), delegates to
    /// [`PagedHashIndex::try_lookup_fast_with`].
    #[inline]
    pub(crate) fn lookup_resident_with<R>(
        &self,
        key: &[u8],
        visit: impl FnOnce(&[EntityId]) -> R,
    ) -> Option<R> {
        if let Some(provider) = &self.paged {
            let mut out = None;
            let mut visit = Some(visit);
            if provider.try_lookup_fast_with(key, &mut |slice| {
                if let Some(f) = visit.take() {
                    out = Some(f(slice));
                }
            }) {
                return out;
            }
            return None;
        }
        let shard = self.shard_for(key).read();
        Some(visit(shard.get(key)))
    }

    /// See [`PagedHashIndex::entries_at_most`].
    pub(crate) fn entries_at_most(&self, key: &[u8], entries_max: usize) -> Option<usize> {
        match &self.paged {
            Some(provider) => provider.entries_at_most(key, entries_max),
            None => Some(self.shard_for(key).read().get(key).len().min(entries_max)),
        }
    }

    /// See [`PagedHashIndex::excludes_text`].
    pub(crate) fn excludes_text(&self, text: &[u8]) -> bool {
        match &self.paged {
            Some(provider) => provider.excludes_text(text),
            None => self.shard_for(text).read().get(text).is_empty(),
        }
    }

    /// Owned candidate lookup directly on a cached `Arc<ShardedHashIndex>`
    /// (works for both resident and post-checkpoint paged indexes, `M-14`).
    pub(crate) fn lookup_owned_direct(&self, key: &[u8]) -> Result<HashCandidates, HashIndexError> {
        if let Some(provider) = &self.paged {
            return provider.lookup(key);
        }
        let shard = self.shard_for(key).read();
        Ok(shard.get(key).to_vec().into())
    }

    /// Single-pass paged entity lookup directly on a cached
    /// `Arc<ShardedHashIndex>` (`M-14`). Returns `Ok(Some(()))` when answered
    /// directly by a paged provider without a second primary B-tree lookup, or
    /// `Ok(None)` when no paged provider is attached or fallback is needed.
    pub(crate) fn try_lookup_paged_entities_direct(
        &self,
        runtime: &crate::RedDBRuntime,
        manager: &super::SegmentManager,
        key: &[u8],
        mut visit: impl FnMut(&super::UnifiedEntity) -> bool,
    ) -> Result<Option<()>, HashIndexError> {
        let Some(provider) = &self.paged else {
            return Ok(None);
        };
        provider.try_lookup_entities_with(runtime, manager, key, &mut visit)
    }

    /// Off-lock Phase-1 published-base precheck for parallel batch inserts (`B-35a`).
    pub(crate) fn precheck_published_packed(
        &self,
        buf: &[u8],
        ranges: &[(usize, usize)],
    ) -> PublishedPackedPrecheck {
        match &self.paged {
            Some(provider) => provider.precheck_published_packed(buf, ranges),
            None => PublishedPackedPrecheck::NotPaged,
        }
    }

    /// Check whether ANY packed key in `ranges` already has a posting, reusing
    /// a Phase-1 [`PublishedPackedPrecheck`] when available (`B-35a`).
    pub(crate) fn any_key_present_packed_with_precheck(
        &self,
        buf: &[u8],
        ranges: &[(usize, usize)],
        precheck: PublishedPackedPrecheck,
    ) -> bool {
        if let Some(provider) = &self.paged {
            if let PublishedPackedPrecheck::CleanAtGeneration(expected_gen) = precheck {
                if let Some(present) =
                    provider.try_any_key_present_packed_overlay_at(buf, ranges, expected_gen)
                {
                    return present;
                }
            }
            return provider
                .try_any_key_present_packed(buf, ranges)
                .unwrap_or(true);
        }
        self.any_key_present_packed(buf, ranges)
    }

    /// Check whether ANY packed key in `ranges` already has a posting in this
    /// sharded hash index (or its paged provider), locking each touched shard's
    /// read lock at most once (`M-14`). Returns `true` if any key is present or
    /// the paged provider cannot prove absence.
    pub(crate) fn any_key_present_packed(&self, buf: &[u8], ranges: &[(usize, usize)]) -> bool {
        if let Some(provider) = &self.paged {
            return provider
                .try_any_key_present_packed(buf, ranges)
                .unwrap_or(true);
        }
        if ranges.is_empty() {
            return false;
        }
        let mut grouped: Vec<(usize, usize)> = Vec::with_capacity(ranges.len());
        for (idx, &(start, end)) in ranges.iter().enumerate() {
            grouped.push((Self::shard_index(&buf[start..end]), idx));
        }
        grouped.sort_unstable_by_key(|&(shard, _)| shard);
        let mut pos = 0usize;
        while pos < grouped.len() {
            let shard_idx = grouped[pos].0;
            let run_start = pos;
            while pos < grouped.len() && grouped[pos].0 == shard_idx {
                pos += 1;
            }
            let guard = self.shards[shard_idx].0.read();
            for &(_, key_idx) in &grouped[run_start..pos] {
                let (start, end) = ranges[key_idx];
                if guard.contains_key(&buf[start..end]) {
                    return true;
                }
            }
        }
        false
    }

    /// Insert a batch of packed `(range_start, range_end)` keys paired with
    /// `ids` into this sharded hash index (or its paged sharded overlay),
    /// acquiring each touched shard's write lock once (`M-14`).
    pub(crate) fn insert_packed_batch(
        &self,
        buf: &[u8],
        ranges: &[(usize, usize)],
        ids: &[EntityId],
    ) -> Result<(), HashIndexError> {
        debug_assert_eq!(ranges.len(), ids.len());
        if ranges.is_empty() {
            return Ok(());
        }
        if let Some(provider) = &self.paged {
            provider.overlay_insert_packed_batch(buf, ranges, ids);
            return Ok(());
        }
        let mut grouped: Vec<(usize, usize)> = Vec::with_capacity(ranges.len());
        for (idx, &(start, end)) in ranges.iter().enumerate() {
            grouped.push((Self::shard_index(&buf[start..end]), idx));
        }
        grouped.sort_unstable_by_key(|&(shard, _)| shard);
        let mut pos = 0usize;
        while pos < grouped.len() {
            let shard_idx = grouped[pos].0;
            let run_start = pos;
            while pos < grouped.len() && grouped[pos].0 == shard_idx {
                pos += 1;
            }
            let mut guard = self.shards[shard_idx].0.write();
            for &(_, idx) in &grouped[run_start..pos] {
                let (start, end) = ranges[idx];
                guard.insert_slice(&buf[start..end], ids[idx])?;
            }
        }
        Ok(())
    }

    /// Remove a batch of packed `(range_start, range_end)` keys paired with
    /// `ids` across their shards (rollback helper on WAL I/O failure).
    pub(crate) fn remove_packed_batch(
        &self,
        buf: &[u8],
        ranges: &[(usize, usize)],
        ids: &[EntityId],
    ) {
        debug_assert_eq!(ranges.len(), ids.len());
        if ranges.is_empty() {
            return;
        }
        if let Some(provider) = &self.paged {
            for &id in ids {
                provider.overlay_delete_raw(id);
            }
            return;
        }
        let mut grouped: Vec<(usize, usize)> = Vec::with_capacity(ranges.len());
        for (idx, &(start, end)) in ranges.iter().enumerate() {
            grouped.push((Self::shard_index(&buf[start..end]), idx));
        }
        grouped.sort_unstable_by_key(|&(shard, _)| shard);
        let mut pos = 0usize;
        while pos < grouped.len() {
            let shard_idx = grouped[pos].0;
            let run_start = pos;
            while pos < grouped.len() && grouped[pos].0 == shard_idx {
                pos += 1;
            }
            let mut guard = self.shards[shard_idx].0.write();
            for &(_, idx) in &grouped[run_start..pos] {
                let (start, end) = ranges[idx];
                guard.remove(&buf[start..end], ids[idx]);
            }
        }
    }

    /// Call this before `old_id` gets the stamp of an update. A lookup cannot
    /// trust a stamped row of the saved index: it would wait for the publication
    /// lock and read the whole collection, for as long as the update waits for
    /// the disk. From here on, the overlay answers for the row.
    pub(crate) fn adopt_for_update(&self, key: &[u8], old_id: EntityId) {
        if let Some(provider) = &self.paged {
            provider.overlay_adopt_raw(key, old_id);
        }
    }

    /// Publish `new_id` under `key` before committing an MVCC update (`M-14`).
    /// Works identically on resident and paged sharded overlays.
    pub(crate) fn insert_for_update(
        &self,
        key: &[u8],
        new_id: EntityId,
    ) -> Result<(), HashIndexError> {
        if let Some(provider) = &self.paged {
            provider.overlay_insert_raw(key, new_id);
            return Ok(());
        }
        self.shard_for(key).write().insert_slice(key, new_id)
    }

    /// Retire superseded `old_id` under `key` immediately after committing an
    /// MVCC update (`M-14`). Works identically on resident and paged indexes.
    pub(crate) fn remove_for_update(&self, key: &[u8], old_id: EntityId) {
        if let Some(provider) = &self.paged {
            provider.overlay_delete_raw(old_id);
            provider.note_retired(old_id);
            return;
        }
        self.shard_for(key).write().remove(key, old_id);
    }

    /// Fast sharded existence check for single-PK admission (`M-14`).
    /// Returns `None` when a post-checkpoint paged index requires full probe.
    pub(crate) fn try_contains_key(&self, key: &[u8]) -> Option<bool> {
        if let Some(provider) = &self.paged {
            return provider.try_contains_key(key);
        }
        Some(self.shard_for(key).read().contains_key(key))
    }

    #[inline]
    fn shard_for(&self, key: &[u8]) -> &RwLock<HashIndex> {
        &self.shards[Self::shard_index(key)].0
    }

    /// Pre-reserve capacity across shards for a bulk insert. Skips tiny
    /// single-row reserves so small indexes stay compact in memory.
    pub fn reserve(&self, additional: usize) {
        if self.paged.is_some() || additional < HASH_INDEX_SHARDS {
            return;
        }
        let per_shard = additional.div_ceil(HASH_INDEX_SHARDS);
        for shard in &self.shards {
            shard.0.write().reserve(per_shard);
        }
    }

    /// Zero-alloc slice insert routing to the key's cache-padded shard.
    pub fn insert_slice(&self, key: &[u8], entity_id: EntityId) -> Result<(), HashIndexError> {
        if self.paged.is_some() {
            return Ok(());
        }
        let sample = {
            let mut shard = self.shard_for(key).write();
            shard.insert_slice_with_sample(key, entity_id)?
        };
        if let Some(sample) = sample {
            record_many_posting_sample(sample);
        }
        Ok(())
    }

    /// Insert an owned key into its cache-padded shard.
    pub fn insert(&self, key: Vec<u8>, entity_id: EntityId) -> Result<(), HashIndexError> {
        if self.paged.is_some() {
            return Ok(());
        }
        let sample = {
            let mut shard = self.shard_for(&key).write();
            shard.insert_with_sample(key, entity_id)?
        };
        if let Some(sample) = sample {
            record_many_posting_sample(sample);
        }
        Ok(())
    }

    /// Atomically replace `old_id` with `new_id` under one shard write lock.
    pub fn replace_entity_id(&self, key: &[u8], old_id: EntityId, new_id: EntityId) -> bool {
        if self.paged.is_some() {
            return false;
        }
        self.shard_for(key)
            .write()
            .replace_entity_id(key, old_id, new_id)
    }

    /// Remove a `(key, entity_id)` pair from its shard.
    pub fn remove(&self, key: &[u8], entity_id: EntityId) -> bool {
        if self.paged.is_some() {
            return false;
        }
        self.shard_for(key).write().remove(key, entity_id)
    }

    /// Probe whether `key` currently has any postings under a single shard read lock.
    pub fn contains_key(&self, key: &[u8]) -> bool {
        if self.paged.is_some() {
            return false;
        }
        self.shard_for(key).read().contains_key(key)
    }

    fn distinct_key_count(&self) -> usize {
        self.shards.iter().map(|s| s.0.read().len()).sum()
    }

    fn total_entry_count(&self) -> usize {
        self.shards.iter().map(|s| s.0.read().entry_count()).sum()
    }

    fn memory_bytes(&self) -> usize {
        if self.paged.is_some() {
            return 0;
        }
        std::mem::size_of::<Self>()
            + self
                .shards
                .iter()
                .map(|s| s.0.read().entry_memory_bytes)
                .sum::<usize>()
    }
}

/// Manager for all hash indices across collections.
///
/// Uses a three-level lock structure: the outer `RwLock` protects only the
/// collection/index directory (DDL), each named index is an immutable
/// `Arc<ShardedHashIndex>`, and every lookup/mutation locks only 1 of
/// [`HASH_INDEX_SHARDS`] 64-byte cache-line-padded shards.
pub struct HashIndexManager {
    /// Collection → index name → sharded per-index handle; borrowed probes allocate no names.
    indices: RwLock<HashMap<String, HashMap<String, Arc<ShardedHashIndex>>>>,
    candidate_admission: OnceLock<Arc<dyn HashCandidateAdmission>>,
    /// Fast atomic flag tracking whether any paged hash index has ever been
    /// installed, letting hot insert/delete paths skip `indices.read()` scans.
    has_paged: std::sync::atomic::AtomicBool,
    /// Monotonic generation incremented on every index-directory change (DDL,
    /// rebuild, paged handoff, clear) so cached `Arc<ShardedHashIndex>` handles
    /// validate with a single atomic load (`M-14`).
    topology_generation: std::sync::atomic::AtomicU64,
}

impl HashIndexManager {
    #[inline]
    pub(crate) fn topology_generation(&self) -> u64 {
        self.topology_generation
            .load(std::sync::atomic::Ordering::Acquire)
    }

    #[inline]
    pub(crate) fn index_handle(
        &self,
        collection: &str,
        index_name: &str,
    ) -> Option<Arc<ShardedHashIndex>> {
        self.indices
            .read()
            .get(collection)
            .and_then(|indexes| indexes.get(index_name))
            .cloned()
    }

    #[inline]
    fn get_index_handle(
        &self,
        collection: &str,
        index_name: &str,
    ) -> Result<Arc<ShardedHashIndex>, HashIndexError> {
        self.indices
            .read()
            .get(collection)
            .and_then(|indexes| indexes.get(index_name))
            .cloned()
            .ok_or_else(|| HashIndexError::MissingIndex {
                collection: collection.to_string(),
                name: index_name.to_string(),
            })
    }

    pub(crate) fn merge_prepared_indexes(&self, prepared: Self) {
        let prepared_has_paged = prepared
            .has_paged
            .load(std::sync::atomic::Ordering::Acquire);
        let mut live = self.indices.write();
        for (table, indexes) in prepared.indices.into_inner() {
            live.entry(table).or_default().extend(indexes);
        }
        if prepared_has_paged {
            self.has_paged
                .store(true, std::sync::atomic::Ordering::Release);
        }
        self.topology_generation
            .fetch_add(1, std::sync::atomic::Ordering::Release);
    }

    /// Publish a fully built collection under the runtime topology fence.
    /// Moving the backing preserves the old indexes if preparation fails.
    pub(crate) fn replace_collection_from(&self, collection: &str, prepared: Self) {
        let prepared_has_paged = prepared
            .has_paged
            .load(std::sync::atomic::Ordering::Acquire);
        let mut indices = self.indices.write();
        indices.remove(collection);
        indices.extend(prepared.indices.into_inner());
        if prepared_has_paged {
            self.has_paged
                .store(true, std::sync::atomic::Ordering::Release);
        }
        self.topology_generation
            .fetch_add(1, std::sync::atomic::Ordering::Release);
    }

    pub(crate) fn clear(&self) {
        self.indices.write().clear();
        self.has_paged
            .store(false, std::sync::atomic::Ordering::Release);
        self.topology_generation
            .fetch_add(1, std::sync::atomic::Ordering::Release);
    }

    /// Create a new manager
    pub fn new() -> Self {
        Self {
            indices: RwLock::new(HashMap::new()),
            candidate_admission: OnceLock::new(),
            has_paged: std::sync::atomic::AtomicBool::new(false),
            topology_generation: std::sync::atomic::AtomicU64::new(0),
        }
    }

    /// Create a new hash index
    pub fn create_index(&self, config: &HashIndexConfig) -> Result<(), HashIndexError> {
        let mut indices = self.indices.write();
        indices
            .entry(config.collection.clone())
            .or_default()
            .insert(
                config.name.clone(),
                Arc::new(ShardedHashIndex::new(config.unique)),
            );
        self.topology_generation
            .fetch_add(1, std::sync::atomic::Ordering::Release);
        Ok(())
    }

    /// Drop a hash index
    pub fn drop_index(&self, collection: &str, name: &str) -> bool {
        let mut indices = self.indices.write();
        let removed = indices
            .get_mut(collection)
            .and_then(|indexes| indexes.remove(name))
            .is_some();
        if indices.get(collection).is_some_and(HashMap::is_empty) {
            indices.remove(collection);
        }
        if removed {
            self.topology_generation
                .fetch_add(1, std::sync::atomic::Ordering::Release);
        }
        removed
    }

    /// Insert into a named index
    pub fn insert(
        &self,
        collection: &str,
        index_name: &str,
        key: Vec<u8>,
        entity_id: EntityId,
    ) -> Result<(), HashIndexError> {
        let handle = self.get_index_handle(collection, index_name)?;
        handle.insert(key, entity_id)
    }

    /// Zero-alloc slice variant of `insert` for stack-encoded scalar keys.
    pub fn insert_slice(
        &self,
        collection: &str,
        index_name: &str,
        key: &[u8],
        entity_id: EntityId,
    ) -> Result<(), HashIndexError> {
        let handle = self.get_index_handle(collection, index_name)?;
        handle.insert_slice(key, entity_id)
    }

    /// Atomically replace `old_id` with `new_id` under the same key in a single
    /// per-shard write lock (zero gap where the key disappears from the index).
    pub fn replace_entity_id(
        &self,
        collection: &str,
        index_name: &str,
        key: &[u8],
        old_id: EntityId,
        new_id: EntityId,
    ) -> Result<bool, HashIndexError> {
        let handle = self.get_index_handle(collection, index_name)?;
        Ok(handle.replace_entity_id(key, old_id, new_id))
    }

    /// Mutate a named index across its cache-padded shards without holding a
    /// global per-index write lock.
    pub fn with_index_mut<R>(
        &self,
        collection: &str,
        index_name: &str,
        f: impl FnOnce(&ShardedHashIndex) -> Result<R, HashIndexError>,
    ) -> Result<R, HashIndexError> {
        let handle = self.get_index_handle(collection, index_name)?;
        f(&handle)
    }

    /// Borrow a named sharded index handle for shard-local probes without
    /// acquiring a global per-index lock.
    pub fn with_index<R>(
        &self,
        collection: &str,
        index_name: &str,
        f: impl FnOnce(Option<&ShardedHashIndex>) -> R,
    ) -> R {
        let handle = self
            .indices
            .read()
            .get(collection)
            .and_then(|indexes| indexes.get(index_name))
            .cloned();
        f(handle.as_deref())
    }

    pub(crate) fn install_paged(
        &self,
        collection: &str,
        name: &str,
        provider: Arc<dyn PagedHashIndex>,
    ) {
        self.indices
            .write()
            .entry(collection.into())
            .or_default()
            .insert(name.into(), Arc::new(ShardedHashIndex::new_paged(provider)));
        self.has_paged
            .store(true, std::sync::atomic::Ordering::Release);
        self.topology_generation
            .fetch_add(1, std::sync::atomic::Ordering::Release);
    }

    pub(crate) fn has_paged_providers(&self) -> bool {
        self.has_paged.load(std::sync::atomic::Ordering::Acquire)
    }

    fn paged_providers(&self, collection: Option<&str>) -> Vec<Arc<dyn PagedHashIndex>> {
        if !self.has_paged.load(std::sync::atomic::Ordering::Acquire) {
            return Vec::new();
        }
        let indices = self.indices.read();
        if let Some(wanted) = collection {
            indices
                .get(wanted)
                .map(|indexes| {
                    indexes
                        .values()
                        .filter_map(|handle| handle.paged.clone())
                        .collect()
                })
                .unwrap_or_default()
        } else {
            indices
                .values()
                .flat_map(|indexes| indexes.values().filter_map(|handle| handle.paged.clone()))
                .collect()
        }
    }

    /// See [`PagedHashIndex::note_retired`].
    pub(crate) fn note_paged_retired(&self, collection: &str, entity_id: EntityId) {
        for provider in self.paged_providers(Some(collection)) {
            provider.note_retired(entity_id);
        }
    }

    /// Feed the resident overlay of every paged index of `collection`.
    pub(crate) fn paged_overlay_insert(
        &self,
        collection: &str,
        entity_id: EntityId,
        fields: &[(String, reddb_types::Value)],
    ) {
        for provider in self.paged_providers(Some(collection)) {
            provider.overlay_insert(entity_id, fields);
        }
    }

    /// [`ShardedHashIndex::adopt_for_update`] for every paged HASH index whose
    /// whole key is in `fields`.
    pub(crate) fn paged_overlay_adopt(
        &self,
        collection: &str,
        entity_id: EntityId,
        fields: &[(String, reddb_types::Value)],
    ) {
        for provider in self.paged_providers(Some(collection)) {
            provider.overlay_adopt(entity_id, fields);
        }
    }

    /// Zero-clone columnar batch insert into every paged HASH overlay of
    /// `collection` (`B-35a`). Falls back to named-field snapshots only for an
    /// individual provider whose projection cannot be encoded directly (e.g.
    /// dot-path document body keys).
    pub(crate) fn paged_overlay_insert_columnar_batch(
        &self,
        collection: &str,
        ids: &[EntityId],
        schema: &[String],
        rows: &[Vec<reddb_types::Value>],
    ) {
        let providers = self.paged_providers(Some(collection));
        if providers.is_empty() {
            return;
        }
        let mut materialized: Option<Vec<(EntityId, Vec<(String, reddb_types::Value)>)>> = None;
        for provider in providers {
            if !provider.overlay_insert_columnar_batch(ids, schema, rows) {
                let fallback = materialized.get_or_insert_with(|| {
                    ids.iter()
                        .zip(rows.iter())
                        .map(|(&id, vals)| {
                            (
                                id,
                                schema.iter().cloned().zip(vals.iter().cloned()).collect(),
                            )
                        })
                        .collect()
                });
                for (entity_id, fields) in fallback.iter() {
                    provider.overlay_insert(*entity_id, fields);
                }
            }
        }
    }

    pub(crate) fn paged_overlay_delete(
        &self,
        collection: &str,
        entity_id: EntityId,
        fields: &[(String, reddb_types::Value)],
    ) {
        for provider in self.paged_providers(Some(collection)) {
            provider.overlay_delete(entity_id, fields);
        }
    }

    pub(crate) fn paged_overlay_update(
        &self,
        collection: &str,
        entity_id: EntityId,
        old_fields: &[(String, reddb_types::Value)],
        new_fields: &[(String, reddb_types::Value)],
    ) {
        for provider in self.paged_providers(Some(collection)) {
            provider.overlay_update(entity_id, old_fields, new_fields);
        }
    }

    /// See [`PagedHashIndex::clear_retired`].
    pub(crate) fn clear_paged_retired(&self, deferred: &DeferredRowsByCollection) {
        let providers: Vec<(String, Arc<dyn PagedHashIndex>)> = self
            .indices
            .read()
            .iter()
            .flat_map(|(collection, indexes)| {
                indexes.values().filter_map(move |handle| {
                    handle
                        .paged
                        .clone()
                        .map(|paged| (collection.clone(), paged))
                })
            })
            .collect();
        for (collection, provider) in providers {
            provider.clear_retired(deferred_rows_of(deferred, &collection));
        }
    }

    pub(crate) fn is_paged(&self, collection: &str, name: &str) -> bool {
        if !self.has_paged.load(std::sync::atomic::Ordering::Acquire) {
            return false;
        }
        self.indices
            .read()
            .get(collection)
            .and_then(|indexes| indexes.get(name))
            .is_some_and(|handle| handle.paged.is_some())
    }

    pub(crate) fn lookup_paged_integer_range(
        &self,
        collection: &str,
        name: &str,
        keys: RangeInclusive<i64>,
    ) -> Result<Option<HashCandidates>, HashIndexError> {
        if !self.has_paged.load(std::sync::atomic::Ordering::Acquire) {
            return Ok(None);
        }
        let provider = self
            .indices
            .read()
            .get(collection)
            .and_then(|indexes| indexes.get(name))
            .and_then(|handle| handle.paged.clone());
        match provider {
            Some(provider) => provider.lookup_integer_range(keys),
            None => Ok(None),
        }
    }

    /// Atomically select the resident-only path. A separate `is_paged` probe
    /// can race DDL replacement and accidentally enter disk I/O in an Option API.
    pub(crate) fn lookup_resident(
        &self,
        collection: &str,
        name: &str,
        key: &[u8],
    ) -> Result<Option<Vec<EntityId>>, HashIndexError> {
        let handle = self.get_index_handle(collection, name)?;
        if handle.paged.is_some() {
            return Ok(None);
        }
        let shard = handle.shard_for(key).read();
        Ok(Some(shard.get(key).to_vec()))
    }

    /// Borrow resident HASH posting slice under a single per-shard read lock
    /// without heap-allocating a `Vec<EntityId>`. Returns `Ok(None)` when the
    /// index is paged.
    pub(crate) fn lookup_resident_with<R>(
        &self,
        collection: &str,
        name: &str,
        key: &[u8],
        visit: impl FnOnce(&[EntityId]) -> R,
    ) -> Result<Option<R>, HashIndexError> {
        let handle = self.get_index_handle(collection, name)?;
        if handle.paged.is_some() {
            return Ok(None);
        }
        let shard = handle.shard_for(key).read();
        Ok(Some(visit(shard.get(key))))
    }

    /// Probe multiple resident HASH keys across their shards in a single pass
    /// (no recount pass, no heap allocation). Returns `Ok(None)` when paged.
    pub(crate) fn lookup_resident_many_with<'a>(
        &self,
        collection: &str,
        name: &str,
        keys: impl IntoIterator<Item = &'a [u8]>,
        mut visit: impl FnMut(&[EntityId]),
    ) -> Result<Option<()>, HashIndexError> {
        let handle = self.get_index_handle(collection, name)?;
        if handle.paged.is_some() {
            return Ok(None);
        }
        for key in keys {
            let shard = handle.shard_for(key).read();
            let slice = shard.get(key);
            if !slice.is_empty() {
                visit(slice);
            }
        }
        Ok(Some(()))
    }

    /// Compatibility API for independently managed resident HASH indexes.
    pub fn lookup(
        &self,
        collection: &str,
        name: &str,
        key: &[u8],
    ) -> Result<Vec<EntityId>, HashIndexError> {
        self.lookup_resident(collection, name, key)?.ok_or_else(|| {
            HashIndexError::Read("paged HASH requires an owned candidate result".into())
        })
    }

    pub(crate) fn sample_candidate_memory(&self) -> Result<(), HashIndexError> {
        if let Some(admission) = self.candidate_admission.get() {
            admission.sample()?;
        }
        Ok(())
    }

    /// Ledger only: safe while resident index postings are frozen by a read lock.
    pub(crate) fn reserve_candidate_memory(
        &self,
        bytes: usize,
    ) -> Result<Option<Box<dyn Send + Sync>>, HashIndexError> {
        if bytes == 0 {
            return Ok(None);
        }
        self.candidate_admission
            .get()
            .map(|admission| admission.reserve(bytes))
            .transpose()
    }

    pub(crate) fn install_candidate_admission(&self, admission: Arc<dyn HashCandidateAdmission>) {
        assert!(
            self.candidate_admission.set(admission).is_ok(),
            "invariant: runtime candidate admission is installed once"
        );
    }

    pub(crate) fn lookup_owned(
        &self,
        collection: &str,
        index_name: &str,
        key: &[u8],
    ) -> Result<HashCandidates, HashIndexError> {
        self.lookup_candidates(collection, index_name, std::iter::once(key), Some(key))
            .map(|result| result.expect("invariant: a point lookup admits every backing"))
    }

    /// See [`PagedHashIndex::entries_at_most`]. Only for choosing an index.
    pub(crate) fn entries_at_most(
        &self,
        collection: &str,
        index_name: &str,
        key: &[u8],
        entries_max: usize,
    ) -> Option<usize> {
        self.get_index_handle(collection, index_name)
            .ok()?
            .entries_at_most(key, entries_max)
    }

    /// See [`PagedHashIndex::excludes_text`].
    pub(crate) fn excludes_text(&self, collection: &str, index_name: &str, text: &[u8]) -> bool {
        self.get_index_handle(collection, index_name)
            .is_ok_and(|index| index.excludes_text(text))
    }

    pub(crate) fn lookup_join_batch(
        &self,
        collection: &str,
        index_name: &str,
        keys: &[JoinHashKey],
    ) -> Result<Option<JoinHashCandidates>, HashIndexError> {
        if !self.has_paged.load(std::sync::atomic::Ordering::Acquire) {
            return Ok(None);
        }
        let provider = self
            .indices
            .read()
            .get(collection)
            .and_then(|indexes| indexes.get(index_name))
            .and_then(|handle| handle.paged.clone());
        match provider {
            Some(provider) => provider.lookup_join_batch(keys),
            None => Ok(None),
        }
    }

    /// Admit the complete resident IN union before copying any posting list.
    /// Paged unions retain their bounded scan fallback; point providers own
    /// their separate admission. Duplicate keys preserve concatenation order.
    pub(crate) fn lookup_union_owned<I, K>(
        &self,
        collection: &str,
        index_name: &str,
        keys: I,
    ) -> Result<Option<HashCandidates>, HashIndexError>
    where
        I: Iterator<Item = K> + Clone,
        K: AsRef<[u8]>,
    {
        self.lookup_candidates(collection, index_name, keys, None)
    }

    fn lookup_candidates<I, K>(
        &self,
        collection: &str,
        index_name: &str,
        keys: I,
        paged_key: Option<&[u8]>,
    ) -> Result<Option<HashCandidates>, HashIndexError>
    where
        I: Iterator<Item = K> + Clone,
        K: AsRef<[u8]>,
    {
        let admission = self.candidate_admission.get();
        let mut sampled = false;
        loop {
            let handle = self.get_index_handle(collection, index_name)?;
            if let Some(provider) = &handle.paged {
                let provider = Arc::clone(provider);
                return paged_key.map(|key| provider.lookup(key)).transpose();
            }

            // Fast single-key path: lock ONLY 1 of 16 cache-padded shards.
            if let Some(single_key) = paged_key {
                let shard = handle.shard_for(single_key).read();
                let slice = shard.get(single_key);
                if slice.is_empty() {
                    return Ok(Some(Vec::new().into()));
                }
                if let Some(admission) = admission {
                    if !sampled {
                        drop(shard);
                        admission.sample()?;
                        sampled = true;
                        continue;
                    }
                }
                let bytes = slice
                    .len()
                    .checked_mul(std::mem::size_of::<EntityId>())
                    .ok_or_else(|| {
                        HashIndexError::Read("HASH candidate allocation size overflow".into())
                    })?;
                let owner = admission
                    .map(|admission| admission.reserve(bytes))
                    .transpose()?;
                let mut ids = Vec::new();
                ids.try_reserve_exact(slice.len()).map_err(|error| {
                    HashIndexError::Read(format!("HASH candidate allocation: {error}"))
                })?;
                ids.extend_from_slice(slice);
                return Ok(Some(HashCandidates { ids, owner }));
            }

            // Multi-key union path: lock only the distinct shards touched by
            // `keys` in ascending shard index order (deadlock-free) so posting
            // counts stay frozen between admission reservation and copy.
            const _: () = assert!(HASH_INDEX_SHARDS <= 64);
            let mut shard_mask: u64 = 0;
            for key in keys.clone() {
                shard_mask |= 1u64 << ShardedHashIndex::shard_index(key.as_ref());
            }
            let mut guards: [Option<parking_lot::RwLockReadGuard<'_, HashIndex>>;
                HASH_INDEX_SHARDS] = std::array::from_fn(|_| None);
            for (idx, slot) in guards.iter_mut().enumerate() {
                if (shard_mask & (1u64 << idx)) != 0 {
                    *slot = Some(handle.shards[idx].0.read());
                }
            }
            let count = keys.clone().try_fold(0usize, |count, key| {
                let s = ShardedHashIndex::shard_index(key.as_ref());
                let guard = guards[s].as_ref().expect("shard locked above");
                count
                    .checked_add(guard.get(key.as_ref()).len())
                    .ok_or_else(|| HashIndexError::Read("HASH candidate count overflow".into()))
            })?;
            if count == 0 {
                return Ok(Some(Vec::new().into()));
            }
            if let Some(admission) = admission {
                if !sampled {
                    drop(guards);
                    admission.sample()?;
                    sampled = true;
                    continue;
                }
            }
            let bytes = count
                .checked_mul(std::mem::size_of::<EntityId>())
                .ok_or_else(|| {
                    HashIndexError::Read("HASH candidate allocation size overflow".into())
                })?;
            let owner = admission
                .map(|admission| admission.reserve(bytes))
                .transpose()?;
            let mut ids = Vec::new();
            ids.try_reserve_exact(count).map_err(|error| {
                HashIndexError::Read(format!("HASH candidate allocation: {error}"))
            })?;
            for key in keys {
                let s = ShardedHashIndex::shard_index(key.as_ref());
                let guard = guards[s].as_ref().expect("shard locked above");
                ids.extend_from_slice(guard.get(key.as_ref()));
            }
            return Ok(Some(HashCandidates { ids, owner }));
        }
    }

    /// Remove from a named index
    pub fn remove(
        &self,
        collection: &str,
        index_name: &str,
        key: &[u8],
        entity_id: EntityId,
    ) -> Result<bool, HashIndexError> {
        let handle = self.get_index_handle(collection, index_name)?;
        Ok(handle.remove(key, entity_id))
    }

    /// List all indices for a collection
    pub fn list_indices(&self, collection: &str) -> Vec<String> {
        let indices = self.indices.read();
        indices
            .get(collection)
            .into_iter()
            .flat_map(|indexes| indexes.keys().cloned())
            .collect()
    }

    /// Get stats for a specific index
    pub fn index_stats(&self, collection: &str, name: &str) -> Option<HashIndexStats> {
        let handle = self
            .indices
            .read()
            .get(collection)
            .and_then(|indexes| indexes.get(name))
            .cloned()?;
        (handle.paged.is_none()).then(|| HashIndexStats {
            name: name.to_string(),
            collection: collection.to_string(),
            unique: handle.unique,
            distinct_keys: handle.distinct_key_count(),
            total_entries: handle.total_entry_count(),
            memory_bytes: handle.memory_bytes(),
        })
    }

    /// Approximate resident bytes across every hash index — this manager's
    /// contribution to the `index_memory` pool (ADR 0073 §2).
    pub fn memory_bytes(&self) -> u64 {
        let handles: Vec<Arc<ShardedHashIndex>> = self
            .indices
            .read()
            .values()
            .flat_map(|indexes| indexes.values().cloned())
            .collect();
        handles
            .into_iter()
            .map(|handle| handle.memory_bytes() as u64)
            .sum()
    }
}

impl Default for HashIndexManager {
    fn default() -> Self {
        Self::new()
    }
}

/// Statistics for a hash index
#[derive(Debug, Clone)]
pub struct HashIndexStats {
    pub name: String,
    pub collection: String,
    pub unique: bool,
    pub distinct_keys: usize,
    pub total_entries: usize,
    pub memory_bytes: usize,
}

#[cfg(test)]
mod admission_tests;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backing_probes_allocate_nothing_and_collection_replacement_is_isolated() {
        struct NoReadProvider;
        impl PagedHashIndex for NoReadProvider {
            fn lookup(&self, _: &[u8]) -> Result<HashCandidates, HashIndexError> {
                panic!("a backing probe must not read the provider");
            }
            fn memory_bytes(&self) -> usize {
                0
            }
        }

        let manager = HashIndexManager::new();
        let config = HashIndexConfig {
            collection: "resident".into(),
            name: "shared_name".into(),
            columns: vec!["id".into()],
            unique: false,
        };
        manager
            .create_index(&config)
            .expect("create resident index");
        manager.install_paged("paged", "shared_name", Arc::new(NoReadProvider));
        let (_, allocations) = crate::storage::no_malloc_hot_paths::measure_allocations(|| {
            assert!(!manager.is_paged("resident", "shared_name"));
            assert!(manager.is_paged("paged", "shared_name"));
            assert!(!manager.is_paged("paged", "missing"));
            assert!(!manager.is_paged("missing", "shared_name"));
        });
        assert_eq!(allocations.allocs, 0);

        let replacement = HashIndexManager::new();
        replacement.install_paged("resident", "replacement", Arc::new(NoReadProvider));
        manager.replace_collection_from("resident", replacement);
        assert_eq!(manager.list_indices("resident"), vec!["replacement"]);
        assert!(manager.is_paged("paged", "shared_name"));
        assert!(manager.is_paged("resident", "replacement"));
        assert!(!manager.drop_index("resident", "shared_name"));
        assert!(manager.drop_index("resident", "replacement"));
        assert!(!manager.indices.read().contains_key("resident"));
        assert!(manager.is_paged("paged", "shared_name"));
    }

    fn assert_memory_accounting(index: &HashIndex) {
        let entries_bytes = match &index.entries {
            HashIndexEntries::Empty => 0,
            HashIndexEntries::Fixed8Unique(map) => map.len() * FIXED8_HASH_ENTRY_BYTES,
            HashIndexEntries::Generic(map) => map
                .iter()
                .map(|(key, ids)| {
                    key.len()
                        + ids.len() * std::mem::size_of::<EntityId>()
                        + 48
                        + if ids.is_many() {
                            MANY_POSTING_BOX_BYTES
                        } else {
                            0
                        }
                })
                .sum::<usize>(),
        };
        let recomputed = std::mem::size_of::<HashIndex>() + entries_bytes;
        assert_eq!(index.memory_bytes(), recomputed);
    }

    #[test]
    fn memory_accounting_tracks_duplicates_removal_and_clear() {
        for unique in [false, true] {
            let mut index = HashIndex::new(unique);
            assert_memory_accounting(&index);
            for id in 0..128 {
                let key = vec![b'x'; usize::try_from(id % 13).expect("small key")];
                let _ = index.insert(key.clone(), EntityId::new(id));
                assert_memory_accounting(&index);
                let _ = index.insert(key, EntityId::new(id));
                assert_memory_accounting(&index);
            }
            for id in 0..128 {
                if id % 2 == 0 {
                    index.remove_entity(EntityId::new(id));
                } else {
                    let key = vec![b'x'; usize::try_from(id % 13).expect("small key")];
                    index.remove(&key, EntityId::new(id));
                }
                assert_memory_accounting(&index);
            }
            assert!(index.is_empty());
            index
                .insert(b"again".to_vec(), EntityId::new(1))
                .expect("empty index");
            index.clear();
            assert_memory_accounting(&index);
        }
    }

    #[test]
    fn test_hash_index_basic() {
        let mut idx = HashIndex::new(false);
        idx.insert(b"alice".to_vec(), EntityId::new(1)).unwrap();
        idx.insert(b"bob".to_vec(), EntityId::new(2)).unwrap();

        assert_eq!(idx.get(b"alice"), &[EntityId::new(1)]);
        assert_eq!(idx.get(b"bob"), &[EntityId::new(2)]);
        assert!(idx.get(b"charlie").is_empty());
        assert_eq!(idx.len(), 2);
    }

    #[test]
    fn test_hash_index_multi_value() {
        let mut idx = HashIndex::new(false);
        idx.insert(b"status_active".to_vec(), EntityId::new(1))
            .unwrap();
        idx.insert(b"status_active".to_vec(), EntityId::new(2))
            .unwrap();
        idx.insert(b"status_active".to_vec(), EntityId::new(3))
            .unwrap();

        assert_eq!(idx.get(b"status_active").len(), 3);
    }

    #[test]
    fn test_hash_index_unique() {
        let mut idx = HashIndex::new(true);
        idx.insert(b"email".to_vec(), EntityId::new(1)).unwrap();

        let result = idx.insert(b"email".to_vec(), EntityId::new(2));
        assert_eq!(result, Err(HashIndexError::DuplicateKey));
    }

    #[test]
    fn test_hash_index_remove() {
        let mut idx = HashIndex::new(false);
        idx.insert(b"key".to_vec(), EntityId::new(1)).unwrap();
        idx.insert(b"key".to_vec(), EntityId::new(2)).unwrap();

        assert!(idx.remove(b"key", EntityId::new(1)));
        assert_eq!(idx.get(b"key"), &[EntityId::new(2)]);

        assert!(idx.remove(b"key", EntityId::new(2)));
        assert!(idx.get(b"key").is_empty());
        assert!(idx.is_empty());
    }

    #[test]
    fn test_hash_index_remove_entity() {
        let mut idx = HashIndex::new(false);
        idx.insert(b"a".to_vec(), EntityId::new(1)).unwrap();
        idx.insert(b"b".to_vec(), EntityId::new(1)).unwrap();
        idx.insert(b"c".to_vec(), EntityId::new(2)).unwrap();

        idx.remove_entity(EntityId::new(1));
        assert!(idx.get(b"a").is_empty());
        assert!(idx.get(b"b").is_empty());
        assert_eq!(idx.get(b"c"), &[EntityId::new(2)]);
    }

    #[test]
    fn test_hash_index_manager() {
        let mgr = HashIndexManager::new();
        mgr.create_index(&HashIndexConfig {
            name: "idx_email".to_string(),
            collection: "users".to_string(),
            columns: vec!["email".to_string()],
            unique: true,
        })
        .unwrap();

        mgr.insert(
            "users",
            "idx_email",
            b"alice@test.com".to_vec(),
            EntityId::new(1),
        )
        .unwrap();
        mgr.insert(
            "users",
            "idx_email",
            b"bob@test.com".to_vec(),
            EntityId::new(2),
        )
        .unwrap();

        let results = mgr.lookup("users", "idx_email", b"alice@test.com").unwrap();
        assert_eq!(results, vec![EntityId::new(1)]);

        let stats = mgr.index_stats("users", "idx_email").unwrap();
        assert_eq!(stats.distinct_keys, 2);
        assert!(stats.unique);
    }

    #[test]
    fn test_hash_index_manager_recovers_from_poisoned_lock() {
        let mgr = HashIndexManager::new();
        mgr.create_index(&HashIndexConfig {
            name: "idx_email".to_string(),
            collection: "users".to_string(),
            columns: vec!["email".to_string()],
            unique: false,
        })
        .unwrap();

        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = mgr.indices.write();
            panic!("poison hash index manager");
        }));

        mgr.insert(
            "users",
            "idx_email",
            b"alice@test.com".to_vec(),
            EntityId::new(1),
        )
        .unwrap();

        assert_eq!(
            mgr.lookup("users", "idx_email", b"alice@test.com").unwrap(),
            vec![EntityId::new(1)]
        );
    }

    #[test]
    fn test_hash_index_manager_lookup_missing_index_returns_error() {
        let mgr = HashIndexManager::new();

        let err = mgr
            .lookup("users", "idx_missing", b"alice@test.com")
            .expect_err("lookup should fail when the index does not exist");

        assert_eq!(
            err,
            HashIndexError::MissingIndex {
                collection: "users".to_string(),
                name: "idx_missing".to_string(),
            }
        );
    }

    #[test]
    fn test_hash_index_fixed8_unique_and_transparent_generic_promotion() {
        let mut unique_idx = HashIndex::new(true);
        for i in 1..=64i64 {
            unique_idx
                .insert_slice(&i.to_le_bytes(), EntityId::new(i as u64))
                .expect("insert 8-byte key");
        }
        assert!(matches!(
            unique_idx.entries,
            HashIndexEntries::Fixed8Unique(_)
        ));
        assert_eq!(unique_idx.len(), 64);
        assert_eq!(unique_idx.get(&42i64.to_le_bytes()), &[EntityId::new(42)]);
        assert_eq!(
            unique_idx.insert_slice(&42i64.to_le_bytes(), EntityId::new(999)),
            Err(HashIndexError::DuplicateKey)
        );
        // Promote on non-8-byte key and verify all 64 prior keys remain intact.
        unique_idx
            .insert_slice(b"short", EntityId::new(1000))
            .expect("promote to generic");
        assert!(matches!(unique_idx.entries, HashIndexEntries::Generic(_)));
        assert_eq!(unique_idx.len(), 65);
        assert_eq!(unique_idx.get(b"short"), &[EntityId::new(1000)]);
        assert_eq!(unique_idx.get(&42i64.to_le_bytes()), &[EntityId::new(42)]);
        assert!(unique_idx.remove(&42i64.to_le_bytes(), EntityId::new(42)));
        assert!(unique_idx.get(&42i64.to_le_bytes()).is_empty());

        // Non-unique Fixed8Unique promotes cleanly on second posting for same 8-byte key.
        let mut non_unique = HashIndex::new(false);
        non_unique
            .insert_slice(&7i64.to_le_bytes(), EntityId::new(1))
            .expect("first posting");
        assert!(matches!(
            non_unique.entries,
            HashIndexEntries::Fixed8Unique(_)
        ));
        non_unique
            .insert_slice(&7i64.to_le_bytes(), EntityId::new(2))
            .expect("second posting promotes");
        assert!(matches!(non_unique.entries, HashIndexEntries::Generic(_)));
        assert_eq!(
            non_unique.get(&7i64.to_le_bytes()),
            &[EntityId::new(1), EntityId::new(2)]
        );
    }

    #[test]
    fn test_replace_entity_id_swaps_in_place_and_preserves_fixed8() {
        let mgr = HashIndexManager::new();
        mgr.create_index(&HashIndexConfig {
            name: "idx_pk".to_string(),
            collection: "accounts".to_string(),
            columns: vec!["id".to_string()],
            unique: true,
        })
        .unwrap();
        let k42 = 42i64.to_le_bytes();
        mgr.insert_slice("accounts", "idx_pk", &k42, EntityId::new(10))
            .unwrap();
        assert!(mgr
            .replace_entity_id(
                "accounts",
                "idx_pk",
                &k42,
                EntityId::new(10),
                EntityId::new(99)
            )
            .unwrap());
        assert_eq!(
            mgr.lookup("accounts", "idx_pk", &k42).unwrap(),
            vec![EntityId::new(99)]
        );
        // Must remain in compact Fixed8Unique representation inside its shard.
        mgr.with_index("accounts", "idx_pk", |opt| {
            let idx = opt.expect("index exists");
            let shard = idx.shard_for(&k42).read();
            assert!(matches!(shard.entries, HashIndexEntries::Fixed8Unique(_)));
        });
        assert_eq!(std::mem::align_of::<CachePaddedHashShard>(), 128);
        // Non-matching old_id leaves the slot untouched and returns false.
        assert!(!mgr
            .replace_entity_id(
                "accounts",
                "idx_pk",
                &k42,
                EntityId::new(10),
                EntityId::new(100)
            )
            .unwrap());
        assert_eq!(
            mgr.lookup("accounts", "idx_pk", &k42).unwrap(),
            vec![EntityId::new(99)]
        );
    }

    #[test]
    fn selection_pilot2_passive_many_posting_sampling_tracks_length_duplicates_and_lag_off_lock() {
        // CompactPostings inline layout stays strictly 16 bytes (zero growth).
        assert_eq!(std::mem::size_of::<CompactPostings>(), 16);
        assert_eq!(std::mem::align_of::<ManyPostingSkewCounters>(), 128);

        // 1. Direct lag classifier coverage across all 5 lag classes on an isolated
        //    counter instance (100% deterministic under parallel test execution).
        let local = ManyPostingSkewCounters::new();
        let mut ids: Vec<EntityId> = (1..=300u64).map(|i| EntityId::new(i * 10)).collect();
        // prefix_end = 44 (indices 0..44 => IDs 10..=440, prefix_max = 440), max_id = 3000.
        let (dup, s_above) = probe_many_posting(&ids, EntityId::new(3010), true);
        assert!(!dup);
        assert_eq!(s_above.lag, Some(ManyPostingLagClass::AboveMax));
        local.record(s_above);

        let (dup, s_w64_tail) = probe_many_posting(&ids, EntityId::new(2975), true);
        assert!(!dup);
        assert_eq!(
            s_w64_tail.lag,
            Some(ManyPostingLagClass::WithinWindow64AndTail256)
        );
        local.record(s_w64_tail);

        let (dup, s_tail_only) = probe_many_posting(&ids, EntityId::new(1505), true);
        assert!(!dup);
        assert_eq!(
            s_tail_only.lag,
            Some(ManyPostingLagClass::WithinTail256Only)
        );
        local.record(s_tail_only);

        let (dup, s_outside) = probe_many_posting(&ids, EntityId::new(205), true);
        assert!(!dup);
        assert_eq!(s_outside.lag, Some(ManyPostingLagClass::OutsideTail256));
        local.record(s_outside);

        // Duplicate inside prefix also sets is_duplicate = true.
        let (dup, s_dup) = probe_many_posting(&ids, EntityId::new(200), true);
        assert!(dup);
        assert_eq!(s_dup.lag, Some(ManyPostingLagClass::OutsideTail256));
        local.record(s_dup);

        // High ID in old prefix creates a WithinWindow64Only case:
        // prefix[0] = 5000, max_id = 5000, incoming = 4990 (within 64 of max, <= prefix_max).
        ids[0] = EntityId::new(5000);
        let (dup, s_w64_only) = probe_many_posting(&ids, EntityId::new(4990), true);
        assert!(!dup);
        assert_eq!(
            s_w64_only.lag,
            Some(ManyPostingLagClass::WithinWindow64Only)
        );
        local.record(s_w64_only);

        let snap = local.snapshot();
        assert_eq!(snap.many_inserts_total, 6);
        assert_eq!(snap.many_duplicates_total, 1);
        assert_eq!(snap.len_256_to_1023, 6);
        assert_eq!(snap.max_observed_len, 300);
        assert_eq!(snap.lag_samples_total, 6);
        assert_eq!(snap.lag_above_max, 1);
        assert_eq!(snap.lag_within_window_64, 2);
        assert_eq!(snap.lag_within_tail_256, 2);
        assert_eq!(snap.lag_outside_tail_256, 2);

        // 2. End-to-end ShardedHashIndex verification: unique indexes emit zero
        //    Many samples, while skewed non-unique inserts record off-lock samples
        //    without changing posting contents or memory accounting.
        let mgr = HashIndexManager::new();
        mgr.create_index(&HashIndexConfig {
            name: "idx_unique".into(),
            collection: "skew_test".into(),
            columns: vec!["id".into()],
            unique: true,
        })
        .unwrap();
        mgr.create_index(&HashIndexConfig {
            name: "idx_tenant".into(),
            collection: "skew_test".into(),
            columns: vec!["tenant".into()],
            unique: false,
        })
        .unwrap();

        let before = hash_index_many_posting_skew_snapshot();
        for i in 1..=32i64 {
            mgr.insert_slice(
                "skew_test",
                "idx_unique",
                &i.to_le_bytes(),
                EntityId::new(i as u64),
            )
            .unwrap();
        }
        // Skewed non-unique key: 300 distinct IDs + 4 duplicates.
        let hot_key = b"tenant-hot";
        for i in 1..=300u64 {
            mgr.insert_slice("skew_test", "idx_tenant", hot_key, EntityId::new(i * 4))
                .unwrap();
        }
        for dup_id in [4u64, 8, 12, 16] {
            mgr.insert_slice("skew_test", "idx_tenant", hot_key, EntityId::new(dup_id))
                .unwrap();
        }
        let after = hash_index_many_posting_skew_snapshot();

        // First 2 inserts build One -> Many; remaining 298 + 4 dups = 302 Many probes.
        assert!(
            after.many_inserts_total - before.many_inserts_total >= 302,
            "expected >=302 Many inserts sampled: before={before:?} after={after:?}"
        );
        assert!(
            after.many_duplicates_total - before.many_duplicates_total >= 4,
            "expected >=4 duplicate probes sampled"
        );
        assert!(after.len_2_to_7 - before.len_2_to_7 >= 6);
        assert!(after.len_8_to_31 - before.len_8_to_31 >= 24);
        assert!(after.len_32_to_255 - before.len_32_to_255 >= 224);
        assert!(after.len_256_to_1023 - before.len_256_to_1023 >= 48);
        assert!(after.max_observed_len >= 300);
        assert!(after.lag_samples_total - before.lag_samples_total >= 19);
        assert!(after.lag_above_max - before.lag_above_max >= 18);

        // Posting contents are 100% preserved in exact insertion order with zero duplicates.
        let postings = mgr.lookup("skew_test", "idx_tenant", hot_key).unwrap();
        assert_eq!(postings.len(), 300);
        assert_eq!(postings[0], EntityId::new(4));
        assert_eq!(postings[299], EntityId::new(1200));
    }

    #[test]
    fn tail_bounded_postings_matches_stock_across_120k_randomized_mutations_and_extremes() {
        assert_eq!(std::mem::size_of::<CompactPostings>(), 16);
        assert_eq!(
            std::mem::size_of::<CompactPostings<TailBoundedPostings>>(),
            16
        );
        #[cfg(target_pointer_width = "64")]
        assert_eq!(MANY_POSTING_BOX_BYTES, 40);
        #[cfg(target_arch = "wasm32")]
        assert_eq!(MANY_POSTING_BOX_BYTES, 32);

        let mut stock: Vec<EntityId> = Vec::new();
        let mut bounded: CompactPostings<TailBoundedPostings> = CompactPostings::Empty;
        let mut state = 12_937_913u64;
        let mut next_rand = || -> u64 {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };

        for i in 0..120_000usize {
            let r = next_rand();
            let id = EntityId::new(match r % 20 {
                0 => 0,
                1 => u64::MAX,
                2 => u64::MAX - (r % 80),
                3 => r,
                _ => (r >> 12) % 600,
            });
            let old = stock
                .get((r as usize >> 8) % stock.len().max(1))
                .copied()
                .unwrap_or(id);

            assert_eq!(stock.contains(&id), bounded.contains(&id));
            match i % 19 {
                0..=3 => {
                    let stock_removed = if let Some(pos) = stock.iter().position(|x| *x == old) {
                        stock.swap_remove(pos);
                        true
                    } else {
                        false
                    };
                    assert_eq!(stock_removed, bounded.remove_first(old));
                }
                4..=6 => {
                    let stock_replaced = if let Some(slot) = stock.iter_mut().find(|x| **x == old) {
                        *slot = id;
                        true
                    } else {
                        false
                    };
                    assert_eq!(stock_replaced, bounded.replace_first(old, id));
                }
                7 => {
                    let rem = r % 13;
                    stock.retain(|k| k.raw() % 13 != rem);
                    bounded.retain(|k| k.raw() % 13 != rem);
                }
                _ => {
                    if !stock.contains(&id) {
                        stock.push(id);
                        bounded.push(id);
                    }
                }
            }
            assert_eq!(stock.as_slice(), bounded.as_slice());
            if i % 250 == 0 {
                for k in &stock {
                    assert!(bounded.contains(k));
                }
            }
        }
    }

    #[test]
    fn tail_bounded_postings_boundary_swaps_replacements_and_stale_high_fallback() {
        let mut t: CompactPostings<TailBoundedPostings> = CompactPostings::Empty;
        for i in 0..4096u64 {
            t.push(EntityId::new(i * 4093));
        }
        // Force 300 swap-removals and replacements across the 256-slot boundary.
        for i in 0..300usize {
            let old = t.as_slice()[i * 5];
            let moved = *t.as_slice().last().expect("non-empty");
            assert!(t.remove_first(old));
            assert!(t.contains(&moved));
            let replacement = EntityId::new(30_000_000 + i as u64);
            assert!(t.replace_first(moved, replacement));
            assert!(t.contains(&replacement));
            t.push(EntityId::new(40_000_000 + i as u64));
        }
        t.retain(|x| x.raw() % 3 != 1);
        for &x in t.as_slice() {
            assert!(t.contains(&x));
        }

        // Stale-high bound case: insert u64::MAX, push 300 smaller IDs, remove u64::MAX.
        // Older IDs must still be found via exact fallback and duplicates rejected.
        let mut stale = HashIndex::new(false);
        let key = b"stale-hot";
        stale.insert_slice(key, EntityId::new(u64::MAX)).unwrap();
        for id in 1..=300u64 {
            stale.insert_slice(key, EntityId::new(id)).unwrap();
        }
        assert!(stale.remove(key, EntityId::new(u64::MAX)));
        // Duplicate of an early prefix ID (1) and a tail ID (295) must both be ignored.
        stale.insert_slice(key, EntityId::new(1)).unwrap();
        stale.insert_slice(key, EntityId::new(295)).unwrap();
        assert_eq!(stale.get(key).len(), 300);
        assert_memory_accounting(&stale);
    }

    #[test]
    fn tail_bounded_postings_eliminates_quadratic_skew_on_32k_ordered_and_window_shuffled_keys() {
        let mut state = 878_163u64;
        let mut next_rand = || -> u64 {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };

        for window in [1usize, 32, 256] {
            let mut ids: Vec<u64> = (1..=32_768u64).collect();
            for chunk in ids.chunks_mut(window) {
                for i in (1..chunk.len()).rev() {
                    let j = (next_rand() as usize) % (i + 1);
                    chunk.swap(i, j);
                }
            }
            let mut idx = HashIndex::new(false);
            let key = b"skewed-tenant";
            for &id in &ids {
                idx.insert_slice(key, EntityId::new(id)).unwrap();
            }
            // Re-insert boundary duplicates (first, middle, last) — count must not grow.
            for &dup in &[ids[0], ids[ids.len() / 2], ids[ids.len() - 1]] {
                idx.insert_slice(key, EntityId::new(dup)).unwrap();
            }
            assert_eq!(idx.entry_count(), 32_768);
            assert_eq!(idx.get(key).len(), 32_768);
            assert_eq!(idx.get(key)[0], EntityId::new(ids[0]));
            assert_eq!(idx.get(key)[32_767], EntityId::new(ids[32_767]));
            assert_memory_accounting(&idx);

            // Demoting Many -> One refunds the full TailBoundedPostings allocation.
            for &id in &ids[1..] {
                assert!(idx.remove(key, EntityId::new(id)));
            }
            assert_eq!(idx.get(key), &[EntityId::new(ids[0])]);
            assert_memory_accounting(&idx);
        }
    }
}
