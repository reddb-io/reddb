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

/// Compact posting list for resident hash and sorted secondary indexes.
///
/// Unique and single-match keys store their single `EntityId` inline (16 bytes
/// total, zero heap allocation) instead of allocating a `Vec<EntityId>` (24 B
/// inline + 32–48 B heap block per unique key).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) enum CompactPostings {
    #[default]
    Empty,
    One(EntityId),
    Many(Box<Vec<EntityId>>),
}

impl CompactPostings {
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
    pub(crate) fn contains(&self, target: &EntityId) -> bool {
        match self {
            Self::Empty => false,
            Self::One(id) => id == target,
            Self::Many(ids) => ids.contains(target),
        }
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
            Self::Many(ids) => {
                if let Some(pos) = ids.iter().position(|id| *id == target) {
                    ids.swap_remove(pos);
                    match ids.len() {
                        0 => *self = Self::Empty,
                        1 => *self = Self::One(ids[0]),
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
            Self::Many(ids) => {
                if let Some(slot) = ids.iter_mut().find(|id| **id == old_id) {
                    *slot = new_id;
                    true
                } else {
                    false
                }
            }
        }
    }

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

/// Inline-small byte key for `HashIndex` (24 bytes, same stack footprint as
/// `Vec<u8>`, zero heap allocation for every key ≤ 22 bytes — covering all
/// integer, bigint, float, timestamp, UUID and short-text PKs).
#[derive(Debug, Clone)]
enum InlineIndexKey {
    Inline { len: u8, bytes: [u8; 22] },
    Heap(Box<[u8]>),
}

impl InlineIndexKey {
    #[inline]
    fn from_vec(key: Vec<u8>) -> Self {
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
    fn from_slice(key: &[u8]) -> Self {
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
    Generic(HashMap<InlineIndexKey, CompactPostings>),
}

/// Per-entry estimated bytes for the compact `Fixed8Unique` fast path
/// (8 B key + 8 B entity_id + hash-table control/load-factor overhead).
const FIXED8_HASH_ENTRY_BYTES: usize = 24;

#[inline]
fn key_as_u64(key: &[u8]) -> Option<u64> {
    <[u8; 8]>::try_from(key).ok().map(u64::from_le_bytes)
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
        if self.paged.is_some() {
            return Ok(());
        }
        if let Some(k) = key_as_u64(key) {
            match &mut self.entries {
                HashIndexEntries::Empty => {
                    let mut map = HashMap::new();
                    map.insert(k, entity_id);
                    self.entries = HashIndexEntries::Fixed8Unique(map);
                    self.key_count += 1;
                    self.entry_memory_bytes += FIXED8_HASH_ENTRY_BYTES;
                    return Ok(());
                }
                HashIndexEntries::Fixed8Unique(map) => {
                    if let Some(&existing) = map.get(&k) {
                        if self.unique {
                            return Err(HashIndexError::DuplicateKey);
                        }
                        if existing == entity_id {
                            return Ok(());
                        }
                        // Non-unique collision: promote to Generic postings map.
                    } else {
                        map.insert(k, entity_id);
                        self.key_count += 1;
                        self.entry_memory_bytes += FIXED8_HASH_ENTRY_BYTES;
                        return Ok(());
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
            if !entry.contains(&entity_id) {
                if entry.is_empty() {
                    self.entry_memory_bytes += key_bytes + 48;
                }
                self.entry_memory_bytes += std::mem::size_of::<EntityId>();
                entry.push(entity_id);
                self.key_count += 1;
            }
            return Ok(());
        }
        self.entry_memory_bytes += key_bytes + 48 + std::mem::size_of::<EntityId>();
        map.insert(
            InlineIndexKey::from_slice(key),
            CompactPostings::One(entity_id),
        );
        self.key_count += 1;
        Ok(())
    }

    /// Insert a key → entity mapping.
    /// Returns `Err` if the index is unique and the key already exists.
    pub fn insert(&mut self, key: Vec<u8>, entity_id: EntityId) -> Result<(), HashIndexError> {
        if self.paged.is_some() {
            return Ok(());
        }
        if key.len() == 8 {
            return self.insert_slice(&key, entity_id);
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
        if !entry.contains(&entity_id) {
            if entry.is_empty() {
                self.entry_memory_bytes += key_bytes + 48;
            }
            self.entry_memory_bytes += std::mem::size_of::<EntityId>();
            entry.push(entity_id);
            self.key_count += 1;
        }
        Ok(())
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
                    if ids.remove_first(entity_id) {
                        self.key_count -= 1;
                        self.entry_memory_bytes -= std::mem::size_of::<EntityId>();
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
                    if ids.remove_first(entity_id) {
                        self.key_count -= 1;
                        self.entry_memory_bytes -= std::mem::size_of::<EntityId>();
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

/// Manager for all hash indices across collections.
///
/// Uses a two-level lock structure: the outer `RwLock` protects only the
/// collection/index directory (DDL), while each individual [`HashIndex`] owns
/// its own `Arc<RwLock<HashIndex>>` so mutations on one collection or index
/// never block concurrent lookups or updates on other indexes.
pub struct HashIndexManager {
    /// Collection → index name → per-index lock; borrowed probes allocate no names.
    indices: RwLock<HashMap<String, HashMap<String, Arc<RwLock<HashIndex>>>>>,
    candidate_admission: OnceLock<Arc<dyn HashCandidateAdmission>>,
    /// Fast atomic flag tracking whether any paged hash index has ever been
    /// installed, letting hot insert/delete paths skip `indices.read()` scans.
    has_paged: std::sync::atomic::AtomicBool,
}

impl HashIndexManager {
    #[inline]
    fn get_index_handle(
        &self,
        collection: &str,
        index_name: &str,
    ) -> Result<Arc<RwLock<HashIndex>>, HashIndexError> {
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
    }

    pub(crate) fn clear(&self) {
        self.indices.write().clear();
        self.has_paged
            .store(false, std::sync::atomic::Ordering::Release);
    }

    /// Create a new manager
    pub fn new() -> Self {
        Self {
            indices: RwLock::new(HashMap::new()),
            candidate_admission: OnceLock::new(),
            has_paged: std::sync::atomic::AtomicBool::new(false),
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
                Arc::new(RwLock::new(HashIndex::new(config.unique))),
            );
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
        let mut index = handle.write();
        index.insert(key, entity_id)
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
        let mut index = handle.write();
        index.insert_slice(key, entity_id)
    }

    /// Atomically replace `old_id` with `new_id` under the same key in a single
    /// per-index write lock (zero gap where the key disappears from the index).
    pub fn replace_entity_id(
        &self,
        collection: &str,
        index_name: &str,
        key: &[u8],
        old_id: EntityId,
        new_id: EntityId,
    ) -> Result<bool, HashIndexError> {
        let handle = self.get_index_handle(collection, index_name)?;
        let mut index = handle.write();
        Ok(index.replace_entity_id(key, old_id, new_id))
    }

    /// Insert a batch of `(key, entity_id)` entries into one named index under
    /// a single per-index write-lock acquisition.
    pub fn with_index_mut<R>(
        &self,
        collection: &str,
        index_name: &str,
        f: impl FnOnce(&mut HashIndex) -> Result<R, HashIndexError>,
    ) -> Result<R, HashIndexError> {
        let handle = self.get_index_handle(collection, index_name)?;
        let mut index = handle.write();
        f(&mut index)
    }

    /// Borrow a named index under a single per-index read-lock acquisition.
    pub fn with_index<R>(
        &self,
        collection: &str,
        index_name: &str,
        f: impl FnOnce(Option<&HashIndex>) -> R,
    ) -> R {
        let handle = self
            .indices
            .read()
            .get(collection)
            .and_then(|indexes| indexes.get(index_name))
            .cloned();
        match handle {
            Some(handle) => {
                let index = handle.read();
                f(Some(&index))
            }
            None => f(None),
        }
    }

    pub(crate) fn install_paged(
        &self,
        collection: &str,
        name: &str,
        provider: Arc<dyn PagedHashIndex>,
    ) {
        let mut index = HashIndex::new(false);
        index.paged = Some(provider);
        self.indices
            .write()
            .entry(collection.into())
            .or_default()
            .insert(name.into(), Arc::new(RwLock::new(index)));
        self.has_paged
            .store(true, std::sync::atomic::Ordering::Release);
    }

    pub(crate) fn has_paged_providers(&self) -> bool {
        self.has_paged.load(std::sync::atomic::Ordering::Acquire)
    }

    fn paged_providers(&self, collection: Option<&str>) -> Vec<Arc<dyn PagedHashIndex>> {
        if !self.has_paged.load(std::sync::atomic::Ordering::Acquire) {
            return Vec::new();
        }
        let handles: Vec<Arc<RwLock<HashIndex>>> = {
            let indices = self.indices.read();
            if let Some(wanted) = collection {
                indices
                    .get(wanted)
                    .map(|indexes| indexes.values().cloned().collect())
                    .unwrap_or_default()
            } else {
                indices
                    .values()
                    .flat_map(|indexes| indexes.values().cloned())
                    .collect()
            }
        };
        handles
            .into_iter()
            .filter_map(|handle| handle.read().paged.clone())
            .collect()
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
        let entries: Vec<(String, Arc<RwLock<HashIndex>>)> = self
            .indices
            .read()
            .iter()
            .flat_map(|(collection, indexes)| {
                indexes
                    .values()
                    .map(move |handle| (collection.clone(), Arc::clone(handle)))
            })
            .collect();
        let providers: Vec<(String, Arc<dyn PagedHashIndex>)> = entries
            .into_iter()
            .filter_map(|(collection, handle)| {
                handle.read().paged.clone().map(|paged| (collection, paged))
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
        let handle = self
            .indices
            .read()
            .get(collection)
            .and_then(|indexes| indexes.get(name))
            .cloned();
        handle.is_some_and(|handle| handle.read().paged.is_some())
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
        let handle = self
            .indices
            .read()
            .get(collection)
            .and_then(|indexes| indexes.get(name))
            .cloned();
        let provider = handle.and_then(|handle| handle.read().paged.clone());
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
        let index = handle.read();
        Ok(index.paged.is_none().then(|| index.get(key).to_vec()))
    }

    /// Borrow resident HASH posting slice under the per-index read lock without
    /// heap-allocating a `Vec<EntityId>`. Returns `Ok(None)` when the index is paged.
    pub(crate) fn lookup_resident_with<R>(
        &self,
        collection: &str,
        name: &str,
        key: &[u8],
        visit: impl FnOnce(&[EntityId]) -> R,
    ) -> Result<Option<R>, HashIndexError> {
        let handle = self.get_index_handle(collection, name)?;
        let index = handle.read();
        Ok(index.paged.is_none().then(|| visit(index.get(key))))
    }

    /// Probe multiple resident HASH keys in a single per-index read-lock
    /// acquisition and single pass (no recount pass, no heap allocation).
    /// Returns `Ok(None)` when the index is paged.
    pub(crate) fn lookup_resident_many_with<'a>(
        &self,
        collection: &str,
        name: &str,
        keys: impl IntoIterator<Item = &'a [u8]>,
        mut visit: impl FnMut(&[EntityId]),
    ) -> Result<Option<()>, HashIndexError> {
        let handle = self.get_index_handle(collection, name)?;
        let index = handle.read();
        if index.paged.is_some() {
            return Ok(None);
        }
        for key in keys {
            let slice = index.get(key);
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

    pub(crate) fn lookup_join_batch(
        &self,
        collection: &str,
        index_name: &str,
        keys: &[JoinHashKey],
    ) -> Result<Option<JoinHashCandidates>, HashIndexError> {
        if !self.has_paged.load(std::sync::atomic::Ordering::Acquire) {
            return Ok(None);
        }
        let handle = self
            .indices
            .read()
            .get(collection)
            .and_then(|indexes| indexes.get(index_name))
            .cloned();
        let provider = handle.and_then(|handle| handle.read().paged.clone());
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
            let indices = self.indices.read();
            let handle = indices
                .get(collection)
                .and_then(|indexes| indexes.get(index_name))
                .cloned()
                .ok_or_else(|| HashIndexError::MissingIndex {
                    collection: collection.into(),
                    name: index_name.into(),
                })?;
            let index = handle.read();
            if let Some(provider) = &index.paged {
                let provider = Arc::clone(provider);
                drop(index);
                drop(indices);
                return paged_key.map(|key| provider.lookup(key)).transpose();
            }
            let count = keys.clone().try_fold(0usize, |count, key| {
                count
                    .checked_add(index.get(key.as_ref()).len())
                    .ok_or_else(|| HashIndexError::Read("HASH candidate count overflow".into()))
            })?;
            if count == 0 {
                // UNIQUE misses must not sample or allocate per inserted row.
                return Ok(Some(Vec::new().into()));
            }
            if let Some(admission) = admission {
                if !sampled {
                    // The sampler reads index/storage locks. Re-probe after it:
                    // concurrent DDL may replace the backing while unlocked.
                    drop(index);
                    drop(indices);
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
            // Only the short, storage-independent ledger is touched under the
            // read lock, freezing the posting lengths until copying completes.
            let owner = admission
                .map(|admission| admission.reserve(bytes))
                .transpose()?;
            let mut ids = Vec::new();
            ids.try_reserve_exact(count).map_err(|error| {
                HashIndexError::Read(format!("HASH candidate allocation: {error}"))
            })?;
            for key in keys {
                ids.extend_from_slice(index.get(key.as_ref()));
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
        let mut index = handle.write();
        Ok(index.remove(key, entity_id))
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
        let idx = handle.read();
        (idx.paged.is_none()).then(|| HashIndexStats {
            name: name.to_string(),
            collection: collection.to_string(),
            unique: idx.unique,
            distinct_keys: idx.len(),
            total_entries: idx.entry_count(),
            memory_bytes: idx.memory_bytes(),
        })
    }

    /// Approximate resident bytes across every hash index — this manager's
    /// contribution to the `index_memory` pool (ADR 0073 §2).
    pub fn memory_bytes(&self) -> u64 {
        let handles: Vec<Arc<RwLock<HashIndex>>> = self
            .indices
            .read()
            .values()
            .flat_map(|indexes| indexes.values().cloned())
            .collect();
        handles
            .into_iter()
            .map(|handle| handle.read().memory_bytes() as u64)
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
                .map(|(key, ids)| key.len() + ids.len() * std::mem::size_of::<EntityId>() + 48)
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
        // Must remain in compact Fixed8Unique representation.
        mgr.with_index("accounts", "idx_pk", |opt| {
            let idx = opt.expect("index exists");
            assert!(matches!(idx.entries, HashIndexEntries::Fixed8Unique(_)));
        });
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
}
