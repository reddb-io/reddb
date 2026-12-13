//! Unified Index Store
//!
//! Holds all user-created secondary indices (Hash, Bitmap, BTree, H3) and
//! provides a single point of access for the query executor.
//!
//! The executor calls `lookup()` with a collection, column, and value —
//! the IndexStore finds the right index and returns matching entity IDs.

use parking_lot::{Mutex, MutexGuard, RwLock, RwLockReadGuard, RwLockWriteGuard};
use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
#[cfg(test)]
use std::ops::Bound::Unbounded;
use std::ops::Bound::{Excluded, Included};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use crate::storage::unified::bitmap_index::BitmapIndexManager;
use crate::storage::unified::entity::EntityId;
use crate::storage::unified::hash_index::{CompactPostings, HashIndexConfig, HashIndexManager};
use reddb_types::{value_to_canonical_key, CanonicalKey, CanonicalKeyFamily, Value};

pub(crate) mod candidates;
pub(super) mod cron;
use cron::CronIndex;

enum CanonicalizedValue {
    Exact(CanonicalKey),
    Unsupported,
}

fn read_unpoisoned<'a, T>(lock: &'a RwLock<T>) -> RwLockReadGuard<'a, T> {
    lock.read()
}

fn write_unpoisoned<'a, T>(lock: &'a RwLock<T>) -> RwLockWriteGuard<'a, T> {
    lock.write()
}

/// Per-entry constant charged to a `BTreeMap` entry: node slot, the `Vec`
/// header of its posting list, and allocator overhead. Matches the constant
/// the hash and bitmap estimators already use so the `index_memory` pool sums
/// comparable numbers across families (ADR 0073 §2).
const BTREE_ENTRY_OVERHEAD_BYTES: usize = 48;

/// Heap bytes a canonical key owns beyond its inline enum footprint.
fn canonical_key_bytes(key: &CanonicalKey) -> usize {
    let heap = match key {
        CanonicalKey::Text(_, text) => text.len(),
        CanonicalKey::Bytes(_, bytes) => bytes.len(),
        CanonicalKey::PairTextU64(_, pair) => std::mem::size_of::<(String, u64)>() + pair.0.len(),
        CanonicalKey::PairTextText(_, pair) => {
            std::mem::size_of::<(String, String)>() + pair.0.len() + pair.1.len()
        }
        CanonicalKey::Null
        | CanonicalKey::Boolean(_)
        | CanonicalKey::Signed(_, _)
        | CanonicalKey::Unsigned(_, _)
        | CanonicalKey::Float(_)
        | CanonicalKey::PairU32U8(_, _, _)
        | CanonicalKey::PairU32U32(_, _, _)
        | CanonicalKey::PairI32I32(_, _, _) => 0,
    };
    std::mem::size_of::<CanonicalKey>() + heap
}

/// Approximate bytes for one sorted-index entry: its key (single or composite)
/// plus the entity IDs posted under it.
fn btree_entry_bytes<'a>(
    key_parts: impl Iterator<Item = &'a CanonicalKey>,
    posted_ids: usize,
) -> usize {
    key_parts.map(canonical_key_bytes).sum::<usize>()
        + posted_ids * std::mem::size_of::<EntityId>()
        + BTREE_ENTRY_OVERHEAD_BYTES
}

/// In-memory sorted index for exact range scans over a single canonical family.
///
/// Point lookups remain safe even when the column contains mixed families,
/// because BTree seeks are exact on the canonical key. Range scans are only
/// enabled when every indexed value for the column belongs to the same family.
pub struct SortedColumnIndex {
    /// Sorted entries: canonical key → compact posting list
    entries: BTreeMap<CanonicalKey, CompactPostings>,
    entry_memory_bytes: usize,
    /// Family seen in this index. Mixed families keep exact lookup safe but
    /// disable range pushdown.
    range_family: Option<CanonicalKeyFamily>,
    has_mixed_families: bool,
    families: BTreeSet<CanonicalKeyFamily>,
}

impl SortedColumnIndex {
    pub fn new() -> Self {
        Self {
            entries: BTreeMap::new(),
            entry_memory_bytes: 0,
            range_family: None,
            has_mixed_families: false,
            families: BTreeSet::new(),
        }
    }

    pub fn insert(&mut self, key: CanonicalKey, entity_id: EntityId) {
        self.families.insert(key.family());
        match self.range_family {
            Some(existing) if existing != key.family() => self.has_mixed_families = true,
            None => self.range_family = Some(key.family()),
            _ => {}
        }
        let entry = self.entries.entry(key);
        if let std::collections::btree_map::Entry::Vacant(ref entry) = entry {
            self.entry_memory_bytes += btree_entry_bytes(std::iter::once(entry.key()), 0);
        }
        self.entry_memory_bytes += std::mem::size_of::<EntityId>();
        entry.or_default().push(entity_id);
    }

    fn range_enabled(&self, family: CanonicalKeyFamily) -> bool {
        !self.has_mixed_families && self.range_family == Some(family)
    }

    pub fn supports_range_key(&self, key: &CanonicalKey) -> bool {
        self.range_enabled(key.family())
    }

    pub fn supports_mixed_integral_ranges(&self) -> bool {
        !self.families.is_empty()
            && self.families.iter().all(|family| {
                matches!(
                    family,
                    CanonicalKeyFamily::Integer | CanonicalKeyFamily::UnsignedInteger
                )
            })
    }

    /// Range scan: returns all entity IDs where key is in [low, high].
    #[cfg(test)]
    pub fn range(&self, low: CanonicalKey, high: CanonicalKey) -> Option<Vec<EntityId>> {
        if !self.range_enabled(low.family()) || low.family() != high.family() {
            return None;
        }
        if low > high {
            return Some(Vec::new());
        }
        Some(self.collect_range(low..=high))
    }

    /// Greater than: returns all entity IDs where key > threshold.
    #[cfg(test)]
    pub fn greater_than(&self, threshold: CanonicalKey) -> Option<Vec<EntityId>> {
        if !self.range_enabled(threshold.family()) {
            return None;
        }
        Some(self.collect_range((Excluded(threshold), Unbounded)))
    }

    #[cfg(test)]
    pub fn greater_equal(&self, threshold: CanonicalKey) -> Option<Vec<EntityId>> {
        if !self.range_enabled(threshold.family()) {
            return None;
        }
        Some(self.collect_range((Included(threshold), Unbounded)))
    }

    #[cfg(test)]
    pub fn less_equal(&self, threshold: CanonicalKey) -> Option<Vec<EntityId>> {
        if !self.range_enabled(threshold.family()) {
            return None;
        }
        Some(self.collect_range((Unbounded, Included(threshold))))
    }

    pub fn len(&self) -> usize {
        self.entries.values().map(|v| v.len()).sum()
    }

    /// Approximate resident bytes (ADR 0073 §2). Same shape as the hash and
    /// bitmap estimators: keys plus posting lists plus a per-node constant.
    pub fn memory_bytes(&self) -> usize {
        std::mem::size_of::<Self>() + self.entry_memory_bytes
    }

    /// IN-list multi-point lookup: performs one BTree point-lookup per value
    /// (O(log n) each) instead of a range scan — matches MongoDB's
    /// `IndexBoundsChecker` MUST_ADVANCE / multi-interval seek behaviour.
    ///
    /// `values` need not be sorted; the method sorts internally.
    /// Stops after collecting `limit` entity IDs total.
    /// Returns `None` when inexact numeric values make the index unsafe.
    pub fn in_lookup_limited(
        &self,
        values: &[CanonicalKey],
        limit: usize,
    ) -> Option<Vec<EntityId>> {
        let mut sorted_vals = values.to_vec();
        sorted_vals.sort_unstable();
        sorted_vals.dedup();

        let mut result = Vec::with_capacity(limit.min(sorted_vals.len() * 4));
        'outer: for key in &sorted_vals {
            if let Some(ids) = self.entries.get(key) {
                for &id in ids.iter() {
                    result.push(id);
                    if result.len() >= limit {
                        break 'outer;
                    }
                }
            }
        }
        Some(result)
    }

    #[cfg(test)]
    fn collect_range<R>(&self, range: R) -> Vec<EntityId>
    where
        R: std::ops::RangeBounds<CanonicalKey>,
    {
        let mut result = Vec::new();
        for ids in self.entries.range(range).map(|(_, ids)| ids) {
            result.extend_from_slice(ids.as_slice());
        }
        result
    }
}

/// Compact composite key for [`SortedCompositeIndex`].
///
/// Two-column composite indexes (the overwhelmingly common case, e.g.
/// `(account_id, created_at)`) store both `CanonicalKey` elements inline with
/// zero heap allocation per indexed row; other arities (including 1-column
/// prefix seeks) use an exact-sized `Box<[CanonicalKey]>`.
#[derive(Debug, Clone)]
enum CompositeKey {
    Pair([CanonicalKey; 2]),
    Many(Box<[CanonicalKey]>),
}

impl CompositeKey {
    #[inline]
    fn from_vec(mut keys: Vec<CanonicalKey>) -> Self {
        if keys.len() == 2 {
            let second = keys.pop().expect("len == 2");
            let first = keys.pop().expect("len == 2");
            Self::Pair([first, second])
        } else {
            Self::Many(keys.into_boxed_slice())
        }
    }

    #[inline]
    fn from_prefix_and_tail(prefix: &[CanonicalKey], tail: CanonicalKey) -> Self {
        if prefix.len() == 1 {
            Self::Pair([prefix[0].clone(), tail])
        } else {
            let mut key = Vec::with_capacity(prefix.len() + 1);
            key.extend_from_slice(prefix);
            key.push(tail);
            Self::from_vec(key)
        }
    }

    #[inline]
    fn as_slice(&self) -> &[CanonicalKey] {
        match self {
            Self::Pair(pair) => pair.as_slice(),
            Self::Many(slice) => slice,
        }
    }

    #[inline]
    fn iter(&self) -> std::slice::Iter<'_, CanonicalKey> {
        self.as_slice().iter()
    }
}

impl PartialEq for CompositeKey {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        self.as_slice() == other.as_slice()
    }
}

impl Eq for CompositeKey {}

impl PartialOrd for CompositeKey {
    #[inline]
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for CompositeKey {
    #[inline]
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.as_slice().cmp(other.as_slice())
    }
}

#[inline]
fn float_bits_to_ordered_u64(bits: u64) -> u64 {
    // Bijective order-preserving map matching `f64::total_cmp`:
    // negative floats flip all bits; non-negative floats flip the sign bit.
    let mask = if (bits >> 63) != 0 {
        u64::MAX
    } else {
        1u64 << 63
    };
    bits ^ mask
}

#[inline]
fn ordered_u64_to_float_bits(ord: u64) -> u64 {
    let mask = if (ord >> 63) == 0 {
        u64::MAX
    } else {
        1u64 << 63
    };
    ord ^ mask
}

#[inline]
fn canonical_key_to_scalar(key: &CanonicalKey) -> Option<(CanonicalKeyFamily, u64)> {
    match key {
        CanonicalKey::Signed(family, v) => Some((*family, (*v as u64) ^ (1u64 << 63))),
        CanonicalKey::Unsigned(family, v) => Some((*family, *v)),
        CanonicalKey::Boolean(b) => Some((CanonicalKeyFamily::Boolean, u64::from(*b))),
        CanonicalKey::Float(bits) => {
            Some((CanonicalKeyFamily::Float, float_bits_to_ordered_u64(*bits)))
        }
        _ => None,
    }
}

#[inline]
fn scalar_to_canonical_key(family: CanonicalKeyFamily, ord: u64) -> CanonicalKey {
    match family {
        CanonicalKeyFamily::Boolean => CanonicalKey::Boolean(ord != 0),
        CanonicalKeyFamily::Float => CanonicalKey::Float(ordered_u64_to_float_bits(ord)),
        CanonicalKeyFamily::UnsignedInteger
        | CanonicalKeyFamily::Phone
        | CanonicalKeyFamily::Semver
        | CanonicalKeyFamily::Time
        | CanonicalKeyFamily::EnumValue
        | CanonicalKeyFamily::Port
        | CanonicalKeyFamily::PageRef => CanonicalKey::Unsigned(family, ord),
        _ => CanonicalKey::Signed(family, (ord ^ (1u64 << 63)) as i64),
    }
}

/// Estimated per-entry bytes for the compact `(u64, u64)` scalar pair B-tree
/// (`16 B` key + `16 B` `CompactPostings` + B-tree node/allocator overhead).
const PAIR_SCALAR_ENTRY_BYTES: usize = 40;

enum CompositeEntries {
    Empty,
    /// Specialized 2-column fixed-width scalar composite B-tree (e.g.
    /// `(org_id BIGINT, score FLOAT)`). Stores the two `CanonicalKeyFamily`
    /// tags once at the index level and packs keys as `(u64, u64)` (16 B
    /// instead of 48–64 B `CompositeKey::Pair`). Promotes transparently to
    /// `Generic` if any non-scalar, mixed-family, or >2-column key arrives.
    PairScalar {
        f0: CanonicalKeyFamily,
        f1: CanonicalKeyFamily,
        map: BTreeMap<(u64, u64), CompactPostings>,
    },
    Generic(BTreeMap<CompositeKey, CompactPostings>),
}

/// In-memory sorted index over a TUPLE of canonical keys — the composite
/// index used to accelerate `WHERE col_a = X AND col_b > Y LIMIT N` style
/// queries where a single-column index would force a post-filter scan.
///
/// Ordering is lexicographic over the key tuple (`&[CanonicalKey]`), which
/// matches how PostgreSQL's multi-column B-tree behaves for prefix-seek
/// + trailing-range queries.
pub struct SortedCompositeIndex {
    entries: CompositeEntries,
    entry_memory_bytes: usize,
}

impl SortedCompositeIndex {
    pub fn new() -> Self {
        Self {
            entries: CompositeEntries::Empty,
            entry_memory_bytes: 0,
        }
    }

    fn ensure_generic(&mut self) {
        if matches!(self.entries, CompositeEntries::Generic(_)) {
            return;
        }
        let prev = std::mem::replace(&mut self.entries, CompositeEntries::Empty);
        let generic = match prev {
            CompositeEntries::Empty => BTreeMap::new(),
            CompositeEntries::PairScalar { f0, f1, map } => {
                let mut out = BTreeMap::new();
                let mut bytes = 0usize;
                for ((k0, k1), postings) in map {
                    let key = CompositeKey::Pair([
                        scalar_to_canonical_key(f0, k0),
                        scalar_to_canonical_key(f1, k1),
                    ]);
                    bytes += btree_entry_bytes(key.iter(), postings.len());
                    out.insert(key, postings);
                }
                self.entry_memory_bytes = bytes;
                out
            }
            CompositeEntries::Generic(map) => map,
        };
        self.entries = CompositeEntries::Generic(generic);
    }

    fn insert_key(&mut self, key: CompositeKey, entity_id: EntityId) {
        if let CompositeKey::Pair([ref k0, ref k1]) = key {
            if let (Some((f0, o0)), Some((f1, o1))) =
                (canonical_key_to_scalar(k0), canonical_key_to_scalar(k1))
            {
                match &mut self.entries {
                    CompositeEntries::Empty => {
                        let mut map = BTreeMap::new();
                        map.insert((o0, o1), CompactPostings::One(entity_id));
                        self.entries = CompositeEntries::PairScalar { f0, f1, map };
                        self.entry_memory_bytes =
                            PAIR_SCALAR_ENTRY_BYTES + std::mem::size_of::<EntityId>();
                        return;
                    }
                    CompositeEntries::PairScalar {
                        f0: ef0,
                        f1: ef1,
                        map,
                    } if *ef0 == f0 && *ef1 == f1 => {
                        let entry = map.entry((o0, o1));
                        if matches!(entry, std::collections::btree_map::Entry::Vacant(_)) {
                            self.entry_memory_bytes += PAIR_SCALAR_ENTRY_BYTES;
                        }
                        self.entry_memory_bytes += std::mem::size_of::<EntityId>();
                        entry.or_default().push(entity_id);
                        return;
                    }
                    _ => {}
                }
            }
        }
        self.ensure_generic();
        let CompositeEntries::Generic(map) = &mut self.entries else {
            unreachable!("promoted to generic");
        };
        let entry = map.entry(key);
        if let std::collections::btree_map::Entry::Vacant(ref entry) = entry {
            self.entry_memory_bytes += btree_entry_bytes(entry.key().iter(), 0);
        }
        self.entry_memory_bytes += std::mem::size_of::<EntityId>();
        entry.or_default().push(entity_id);
    }

    pub(crate) fn insert_pair_values(
        &mut self,
        v0: &Value,
        v1: &Value,
        entity_id: EntityId,
    ) -> bool {
        let CanonicalizedValue::Exact(k0) = classify_sorted_value(v0) else {
            return false;
        };
        let CanonicalizedValue::Exact(k1) = classify_sorted_value(v1) else {
            return false;
        };
        self.insert_key(CompositeKey::Pair([k0, k1]), entity_id);
        true
    }

    /// Direct 2-column removal from borrowed `&Value`s (zero `CompositeKey`
    /// heap allocation on `PairScalar` numeric composite BTrees).
    pub(crate) fn remove_pair_values(&mut self, v0: &Value, v1: &Value, entity_id: EntityId) {
        let CanonicalizedValue::Exact(k0) = classify_sorted_value(v0) else {
            return;
        };
        let CanonicalizedValue::Exact(k1) = classify_sorted_value(v1) else {
            return;
        };
        self.remove_key(&CompositeKey::Pair([k0, k1]), entity_id);
    }

    /// Bulk O(total_postings) sweep for large deletes over low-cardinality
    /// composite indexes where per-row `retain` would degrade to O(N^2 / K).
    pub(crate) fn remove_entity_ids_bulk(&mut self, removed: &std::collections::HashSet<EntityId>) {
        if removed.is_empty() {
            return;
        }
        match &mut self.entries {
            CompositeEntries::Empty => {}
            CompositeEntries::PairScalar { map, .. } => {
                let mut reclaimed_bytes = 0usize;
                map.retain(|_, ids| {
                    let before = ids.len();
                    ids.retain(|id| !removed.contains(id));
                    reclaimed_bytes = reclaimed_bytes
                        .saturating_add((before - ids.len()) * std::mem::size_of::<EntityId>());
                    if ids.is_empty() {
                        reclaimed_bytes = reclaimed_bytes.saturating_add(PAIR_SCALAR_ENTRY_BYTES);
                        false
                    } else {
                        true
                    }
                });
                self.entry_memory_bytes = self.entry_memory_bytes.saturating_sub(reclaimed_bytes);
            }
            CompositeEntries::Generic(map) => {
                let mut reclaimed_bytes = 0usize;
                map.retain(|key, ids| {
                    let before = ids.len();
                    ids.retain(|id| !removed.contains(id));
                    reclaimed_bytes = reclaimed_bytes
                        .saturating_add((before - ids.len()) * std::mem::size_of::<EntityId>());
                    if ids.is_empty() {
                        reclaimed_bytes =
                            reclaimed_bytes.saturating_add(btree_entry_bytes(key.iter(), 0));
                        false
                    } else {
                        true
                    }
                });
                self.entry_memory_bytes = self.entry_memory_bytes.saturating_sub(reclaimed_bytes);
            }
        }
    }

    pub(crate) fn distinct_keys(&self) -> usize {
        match &self.entries {
            CompositeEntries::Empty => 0,
            CompositeEntries::PairScalar { map, .. } => map.len(),
            CompositeEntries::Generic(map) => map.len(),
        }
    }

    fn remove_key(&mut self, key: &CompositeKey, entity_id: EntityId) {
        match &mut self.entries {
            CompositeEntries::Empty => {}
            CompositeEntries::PairScalar { f0, f1, map } => {
                if let CompositeKey::Pair([k0, k1]) = key {
                    if let (Some((kf0, o0)), Some((kf1, o1))) =
                        (canonical_key_to_scalar(k0), canonical_key_to_scalar(k1))
                    {
                        if kf0 == *f0 && kf1 == *f1 {
                            if let Some(ids) = map.get_mut(&(o0, o1)) {
                                let before = ids.len();
                                ids.retain(|id| *id != entity_id);
                                self.entry_memory_bytes = self.entry_memory_bytes.saturating_sub(
                                    (before - ids.len()) * std::mem::size_of::<EntityId>(),
                                );
                                if ids.is_empty() {
                                    self.entry_memory_bytes = self
                                        .entry_memory_bytes
                                        .saturating_sub(PAIR_SCALAR_ENTRY_BYTES);
                                    map.remove(&(o0, o1));
                                }
                            }
                        }
                    }
                }
            }
            CompositeEntries::Generic(map) => {
                if let Some(ids) = map.get_mut(key) {
                    let before = ids.len();
                    ids.retain(|id| *id != entity_id);
                    self.entry_memory_bytes = self
                        .entry_memory_bytes
                        .saturating_sub((before - ids.len()) * std::mem::size_of::<EntityId>());
                    if ids.is_empty() {
                        self.entry_memory_bytes = self
                            .entry_memory_bytes
                            .saturating_sub(btree_entry_bytes(key.iter(), 0));
                        map.remove(key);
                    }
                }
            }
        }
    }

    pub fn len(&self) -> usize {
        match &self.entries {
            CompositeEntries::Empty => 0,
            CompositeEntries::PairScalar { map, .. } => map.values().map(|v| v.len()).sum(),
            CompositeEntries::Generic(map) => map.values().map(|v| v.len()).sum(),
        }
    }

    /// Compute the inclusive `(u64, u64)` range bounds on a `PairScalar` map
    /// that exactly match `CompositeKey` lexicographic ordering for
    /// `(prefix, low..=high)`, returning `None` when the range is empty.
    fn pair_scalar_bounds(
        f0: CanonicalKeyFamily,
        f1: CanonicalKeyFamily,
        prefix: &[CanonicalKey],
        low: &CanonicalKey,
        high: &CanonicalKey,
    ) -> Option<((u64, u64), (u64, u64))> {
        if prefix.len() != 1 || low > high {
            return None;
        }
        let (pf, p_ord) = canonical_key_to_scalar(&prefix[0])?;
        if pf != f0 {
            return None;
        }
        let low_fam = low.family();
        let high_fam = high.family();
        if high_fam < f1 || low_fam > f1 {
            return None;
        }
        let lo_ord = if low_fam < f1 {
            0
        } else {
            canonical_key_to_scalar(low)?.1
        };
        let hi_ord = if high_fam > f1 {
            u64::MAX
        } else {
            canonical_key_to_scalar(high)?.1
        };
        if lo_ord > hi_ord {
            return None;
        }
        Some(((p_ord, lo_ord), (p_ord, hi_ord)))
    }

    fn extract_composite_key(
        columns: &[String],
        fields: &[(String, Value)],
    ) -> Option<CompositeKey> {
        if columns.len() == 2 {
            let v0 = fields
                .iter()
                .find(|(name, _)| name == &columns[0])
                .map(|(_, v)| v)?;
            let CanonicalizedValue::Exact(k0) = classify_sorted_value(v0) else {
                return None;
            };
            let v1 = fields
                .iter()
                .find(|(name, _)| name == &columns[1])
                .map(|(_, v)| v)?;
            let CanonicalizedValue::Exact(k1) = classify_sorted_value(v1) else {
                return None;
            };
            return Some(CompositeKey::Pair([k0, k1]));
        }
        let mut tuple = Vec::with_capacity(columns.len());
        for column in columns {
            let (_, value) = fields.iter().find(|(name, _)| name == column)?;
            let CanonicalizedValue::Exact(key) = classify_sorted_value(value) else {
                return None;
            };
            tuple.push(key);
        }
        Some(CompositeKey::from_vec(tuple))
    }

    fn insert_fields(
        &mut self,
        columns: &[String],
        entity_id: EntityId,
        fields: &[(String, Value)],
    ) {
        if let Some(key) = Self::extract_composite_key(columns, fields) {
            self.insert_key(key, entity_id);
        }
    }

    /// Approximate resident bytes (ADR 0073 §2). Every column of the composite
    /// key is charged, so a wide index costs what it weighs.
    pub fn memory_bytes(&self) -> usize {
        std::mem::size_of::<Self>() + self.entry_memory_bytes
    }

    /// Range scan with an exact prefix on the first `prefix.len()` columns
    /// and a range on the column at index `prefix.len()`. Returns up to
    /// `limit` entity IDs in key order.
    ///
    /// Preconditions — caller must ensure:
    /// - `prefix.len()` is < composite arity (strictly a prefix)
    /// - `low.family() == high.family()` so range semantics are well-defined
    #[cfg(test)]
    pub fn prefix_range(
        &self,
        prefix: &[CanonicalKey],
        low: CanonicalKey,
        high: CanonicalKey,
        limit: usize,
    ) -> Vec<EntityId> {
        if limit == 0 {
            return Vec::new();
        }
        let mut out = Vec::with_capacity(limit.min(128));
        match &self.entries {
            CompositeEntries::Empty => {}
            CompositeEntries::PairScalar { f0, f1, map } => {
                if let Some((lo, hi)) = Self::pair_scalar_bounds(*f0, *f1, prefix, &low, &high) {
                    for (_, ids) in map.range(lo..=hi) {
                        for &id in ids.iter() {
                            out.push(id);
                            if out.len() >= limit {
                                return out;
                            }
                        }
                    }
                }
            }
            CompositeEntries::Generic(map) => {
                let low_key = CompositeKey::from_prefix_and_tail(prefix, low);
                let high_key = CompositeKey::from_prefix_and_tail(prefix, high);
                for (_, ids) in map.range(low_key..=high_key) {
                    for &id in ids.iter() {
                        out.push(id);
                        if out.len() >= limit {
                            return out;
                        }
                    }
                }
            }
        }
        out
    }

    /// Copy a bounded window of `EntityId`s from a composite prefix + range
    /// scan (either ascending or descending via `.rev()`) into `dst` without
    /// scanning past `skip + dst.len()`. Returns `(copied, exhausted)`.
    pub fn prefix_range_window(
        &self,
        prefix: &[CanonicalKey],
        low: CanonicalKey,
        high: CanonicalKey,
        descending: bool,
        skip: usize,
        dst: &mut [EntityId],
    ) -> (usize, bool) {
        #[inline(always)]
        fn copy_window<'a, K: 'a>(
            range: impl DoubleEndedIterator<Item = (&'a K, &'a CompactPostings)>,
            descending: bool,
            skip: usize,
            dst: &mut [EntityId],
        ) -> (usize, bool) {
            let mut skipped = 0usize;
            let mut copied = 0usize;
            let mut push_id = |id: EntityId| -> bool {
                if skipped < skip {
                    skipped += 1;
                    return true;
                }
                if copied >= dst.len() {
                    return false;
                }
                dst[copied] = id;
                copied += 1;
                true
            };
            if descending {
                for (_, ids) in range.rev() {
                    for &id in ids.iter().rev() {
                        if !push_id(id) {
                            return (copied, false);
                        }
                    }
                }
            } else {
                for (_, ids) in range {
                    for &id in ids.iter() {
                        if !push_id(id) {
                            return (copied, false);
                        }
                    }
                }
            }
            (copied, true)
        }

        if dst.is_empty() || low > high {
            return (0, true);
        }
        match &self.entries {
            CompositeEntries::Empty => (0, true),
            CompositeEntries::PairScalar { f0, f1, map } => {
                let Some((lo, hi)) = Self::pair_scalar_bounds(*f0, *f1, prefix, &low, &high) else {
                    return (0, true);
                };
                copy_window(map.range(lo..=hi), descending, skip, dst)
            }
            CompositeEntries::Generic(map) => {
                let low_key = CompositeKey::from_prefix_and_tail(prefix, low);
                let high_key = CompositeKey::from_prefix_and_tail(prefix, high);
                copy_window(map.range(low_key..=high_key), descending, skip, dst)
            }
        }
    }
}

/// Manages sorted column indices per (collection, column).
pub struct SortedIndexManager {
    indices: RwLock<HashMap<(String, String), SortedColumnIndex>>,
    composite: RwLock<HashMap<(String, Vec<String>), SortedCompositeIndex>>,
}

impl SortedIndexManager {
    pub(crate) fn clear(&self) {
        self.indices.write().clear();
        self.composite.write().clear();
    }

    pub fn new() -> Self {
        Self {
            indices: RwLock::new(HashMap::new()),
            composite: RwLock::new(HashMap::new()),
        }
    }

    /// Approximate resident bytes across every sorted and composite index —
    /// this manager's contribution to the `index_memory` pool (ADR 0073 §2).
    pub fn memory_bytes(&self) -> u64 {
        let single: usize = read_unpoisoned(&self.indices)
            .values()
            .map(SortedColumnIndex::memory_bytes)
            .sum();
        let composite: usize = read_unpoisoned(&self.composite)
            .values()
            .map(SortedCompositeIndex::memory_bytes)
            .sum();
        (single + composite) as u64
    }

    /// Build a composite (multi-column) sorted index from existing entities.
    /// Every entity must expose a value for every listed column; entities
    /// missing any one column are skipped.
    pub fn build_composite(
        &self,
        collection: &str,
        columns: &[String],
        entities: &[(EntityId, Vec<(String, Value)>)],
    ) -> usize {
        let mut index = SortedCompositeIndex::new();
        let mut count = 0;
        for (eid, fields) in entities {
            if let Some(key) = SortedCompositeIndex::extract_composite_key(columns, fields) {
                index.insert_key(key, *eid);
                count += 1;
            }
        }
        write_unpoisoned(&self.composite).insert((collection.to_string(), columns.to_vec()), index);
        count
    }

    /// Install a pre-built single-column sorted index (used by streaming `CREATE INDEX`).
    pub(crate) fn install_single_index(
        &self,
        collection: &str,
        column: &str,
        index: SortedColumnIndex,
    ) {
        write_unpoisoned(&self.indices).insert((collection.to_string(), column.to_string()), index);
    }

    /// Install a pre-built composite sorted index (used by streaming `CREATE INDEX`).
    pub(crate) fn install_composite_index(
        &self,
        collection: &str,
        columns: &[String],
        index: SortedCompositeIndex,
    ) {
        write_unpoisoned(&self.composite).insert((collection.to_string(), columns.to_vec()), index);
    }

    /// Mutably borrow a composite sorted index under a single write lock for
    /// batch insert/delete paths.
    pub(crate) fn with_composite_index_mut(
        &self,
        collection: &str,
        columns: &[String],
        f: impl FnOnce(&mut SortedCompositeIndex),
    ) -> bool {
        let mut guard = write_unpoisoned(&self.composite);
        if let Some(index) = guard.get_mut(&(collection.to_string(), columns.to_vec())) {
            f(index);
            true
        } else {
            false
        }
    }

    pub fn has_composite_index(&self, collection: &str, columns: &[String]) -> bool {
        let key = (collection.to_string(), columns.to_vec());
        read_unpoisoned(&self.composite).contains_key(&key)
    }

    /// Composite prefix-eq + trailing range lookup.
    /// `columns` must match a previously-built composite index exactly.
    #[cfg(test)]
    pub fn composite_prefix_range_lookup(
        &self,
        collection: &str,
        columns: &[String],
        prefix: &[CanonicalKey],
        low: CanonicalKey,
        high: CanonicalKey,
        limit: usize,
    ) -> Option<Vec<EntityId>> {
        let guard = read_unpoisoned(&self.composite);
        let idx = guard.get(&(collection.to_string(), columns.to_vec()))?;
        Some(idx.prefix_range(prefix, low, high, limit))
    }

    /// Bounded window composite prefix + range lookup supporting reverse
    /// (`DESC`) scans without copying the full matching range.
    #[allow(clippy::too_many_arguments)]
    pub fn composite_prefix_range_window(
        &self,
        collection: &str,
        columns: &[String],
        prefix: &[CanonicalKey],
        low: CanonicalKey,
        high: CanonicalKey,
        descending: bool,
        skip: usize,
        dst: &mut [EntityId],
    ) -> Option<(usize, bool)> {
        let guard = read_unpoisoned(&self.composite);
        let idx = guard.get(&(collection.to_string(), columns.to_vec()))?;
        Some(idx.prefix_range_window(prefix, low, high, descending, skip, dst))
    }

    /// Update a composite index when an entity's fields change. Drops the
    /// old tuple and inserts the new one when any of the listed columns
    /// differs between `old_fields` and `new_fields`.
    pub fn composite_entity_update(
        &self,
        collection: &str,
        columns: &[String],
        entity_id: EntityId,
        old_fields: &[(String, Value)],
        new_fields: &[(String, Value)],
    ) {
        let old_tuple = SortedCompositeIndex::extract_composite_key(columns, old_fields);
        let new_tuple = SortedCompositeIndex::extract_composite_key(columns, new_fields);
        if old_tuple == new_tuple {
            return;
        }
        let mut guard = write_unpoisoned(&self.composite);
        let idx = match guard.get_mut(&(collection.to_string(), columns.to_vec())) {
            Some(i) => i,
            None => return,
        };
        if let Some(old) = old_tuple {
            idx.remove_key(&old, entity_id);
        }
        if let Some(new) = new_tuple {
            idx.insert_key(new, entity_id);
        }
    }

    /// Maintain only the composite selected by the registry entry. Updating
    /// every composite here once per entry duplicates postings and memory.
    fn composite_insert_one(
        &self,
        collection: &str,
        columns: &[String],
        entity_id: EntityId,
        fields: &[(String, Value)],
    ) {
        let mut guard = self.composite.write();
        // Borrow the existing key; do not allocate collection/column copies
        // just to address an index in the single-row path.
        if let Some((_, index)) = guard
            .iter_mut()
            .find(|((name, indexed_columns), _)| name == collection && indexed_columns == columns)
        {
            index.insert_fields(columns, entity_id, fields);
        }
    }

    /// Batch insert rows into one composite index. Keeps the registry-level
    /// batch path from falling through to the single-column BTree branch for
    /// `(a, b, ...)` indexes.
    pub fn composite_insert_batch(
        &self,
        collection: &str,
        columns: &[String],
        rows: &[(EntityId, Vec<(String, Value)>)],
    ) {
        let mut guard = write_unpoisoned(&self.composite);
        let Some(idx) = guard.get_mut(&(collection.to_string(), columns.to_vec())) else {
            return;
        };

        for (entity_id, fields) in rows {
            idx.insert_fields(columns, *entity_id, fields);
        }
    }

    /// Build a sorted index from existing entities.
    pub fn build_index(
        &self,
        collection: &str,
        column: &str,
        entities: &[(EntityId, Vec<(String, Value)>)],
    ) -> usize {
        let mut index = SortedColumnIndex::new();
        let mut count = 0;
        for (eid, fields) in entities {
            for (col, val) in fields {
                if col == column {
                    match classify_sorted_value(val) {
                        CanonicalizedValue::Exact(key) => {
                            index.insert(key, *eid);
                            count += 1;
                        }
                        CanonicalizedValue::Unsupported => {}
                    }
                }
            }
        }
        write_unpoisoned(&self.indices).insert((collection.to_string(), column.to_string()), index);
        count
    }

    pub fn entry_count(&self, collection: &str, columns: &[String]) -> Option<usize> {
        if columns.len() > 1 {
            let guard = read_unpoisoned(&self.composite);
            return guard
                .get(&(collection.to_string(), columns.to_vec()))
                .map(SortedCompositeIndex::len);
        }

        let column = columns.first()?;
        let guard = read_unpoisoned(&self.indices);
        guard
            .get(&(collection.to_string(), column.clone()))
            .map(SortedColumnIndex::len)
    }

    /// Range lookup.
    #[cfg(test)]
    pub(crate) fn range_lookup(
        &self,
        collection: &str,
        column: &str,
        low: CanonicalKey,
        high: CanonicalKey,
    ) -> Option<Vec<EntityId>> {
        let indices = read_unpoisoned(&self.indices);
        let key = (collection.to_string(), column.to_string());
        indices.get(&key)?.range(low, high)
    }

    #[cfg(test)]
    pub(crate) fn ge_lookup(
        &self,
        collection: &str,
        column: &str,
        threshold: CanonicalKey,
    ) -> Option<Vec<EntityId>> {
        let indices = read_unpoisoned(&self.indices);
        let key = (collection.to_string(), column.to_string());
        indices.get(&key)?.greater_equal(threshold)
    }

    /// IN-list multi-point lookup on a sorted index.
    /// Performs one BTree point-lookup per value — O(k log n) for k values
    /// instead of O(n) for a range scan covering all values.
    /// Stops after `limit` total entity IDs.
    pub(crate) fn in_lookup_limited(
        &self,
        collection: &str,
        column: &str,
        values: &[CanonicalKey],
        limit: usize,
    ) -> Option<Vec<EntityId>> {
        let indices = read_unpoisoned(&self.indices);
        let key = (collection.to_string(), column.to_string());
        indices.get(&key)?.in_lookup_limited(values, limit)
    }

    /// Check if a sorted index exists for a column.
    pub fn has_index(&self, collection: &str, column: &str) -> bool {
        let indices = read_unpoisoned(&self.indices);
        indices.contains_key(&(collection.to_string(), column.to_string()))
    }

    pub fn supports_mixed_integral_ranges(&self, collection: &str, column: &str) -> bool {
        let indices = read_unpoisoned(&self.indices);
        indices
            .get(&(collection.to_string(), column.to_string()))
            .is_some_and(SortedColumnIndex::supports_mixed_integral_ranges)
    }

    /// Insert one value into an existing sorted index.
    /// No-op if the index hasn't been created yet — the next
    /// `build_index` or `create_index` call will pick up the entity on
    /// its full scan.
    pub(crate) fn insert_one(
        &self,
        collection: &str,
        column: &str,
        value: &Value,
        entity_id: EntityId,
    ) {
        let mut indices = write_unpoisoned(&self.indices);
        let k = (collection.to_string(), column.to_string());
        if let Some(index) = indices.get_mut(&k) {
            match classify_sorted_value(value) {
                CanonicalizedValue::Exact(key) => index.insert(key, entity_id),
                CanonicalizedValue::Unsupported => {}
            }
        }
    }

    /// Remove a single `entity_id` from the index. Linear in the
    /// number of entries at that key — fine for the benchmark's low
    /// per-key cardinality (age has ~200 buckets, city ~50).
    pub(crate) fn delete_one(
        &self,
        collection: &str,
        column: &str,
        value: &Value,
        entity_id: EntityId,
    ) {
        self.with_index_mut(collection, column, |index| {
            Self::delete_from_index(index, value, entity_id);
        });
    }

    /// Borrow a single sorted index under one write-lock acquisition for
    /// batched inserts or deletes (turning N write locks + 2N String allocs
    /// into 1). Returns `false` if the sorted index does not exist.
    pub(crate) fn with_index_mut(
        &self,
        collection: &str,
        column: &str,
        f: impl FnOnce(&mut SortedColumnIndex),
    ) -> bool {
        let mut indices = write_unpoisoned(&self.indices);
        let k = (collection.to_string(), column.to_string());
        if let Some(index) = indices.get_mut(&k) {
            f(index);
            true
        } else {
            false
        }
    }

    #[inline]
    pub(crate) fn insert_into_index(
        index: &mut SortedColumnIndex,
        value: &Value,
        entity_id: EntityId,
    ) {
        if let CanonicalizedValue::Exact(key) = classify_sorted_value(value) {
            index.insert(key, entity_id);
        }
    }

    #[inline]
    pub(crate) fn delete_from_index(
        index: &mut SortedColumnIndex,
        value: &Value,
        entity_id: EntityId,
    ) {
        let Some(key) = value_to_sorted_key(value) else {
            return;
        };
        if let Some(bucket) = index.entries.get_mut(&key) {
            let before = bucket.len();
            bucket.retain(|id| *id != entity_id);
            index.entry_memory_bytes -= (before - bucket.len()) * std::mem::size_of::<EntityId>();
            if bucket.is_empty() {
                index.entry_memory_bytes -= btree_entry_bytes(std::iter::once(&key), 0);
                index.entries.remove(&key);
            }
        }
    }
}

fn classify_sorted_value(val: &Value) -> CanonicalizedValue {
    match value_to_canonical_key(val) {
        Some(key) => CanonicalizedValue::Exact(key),
        None => CanonicalizedValue::Unsupported,
    }
}

pub(crate) fn value_to_sorted_key(val: &Value) -> Option<CanonicalKey> {
    match classify_sorted_value(val) {
        CanonicalizedValue::Exact(key) => Some(key),
        CanonicalizedValue::Unsupported => None,
    }
}

/// Metadata about a registered index
#[derive(Debug, Clone)]
pub struct RegisteredIndex {
    pub name: String,
    pub collection: String,
    pub columns: Vec<String>,
    pub method: IndexMethodKind,
    pub unique: bool,
}

impl RegisteredIndex {
    fn is_cron_on(&self, table: &str, column: &str) -> bool {
        self.collection == table
            && self.method == IndexMethodKind::Cron
            && self.columns.first().is_some_and(|col| col == column)
    }

    /// Name under which this index is registered in the hash store.
    /// Pure Hash indexes use their own name; single-col BTree indexes
    /// store an auxiliary hash side-pocket as `{name}_hash` (see
    /// `create_index` for BTree at lines 1199–1216) — callers must use
    /// that suffix or `hash_lookup` returns `MissingIndex`.
    pub fn hash_lookup_name(&self) -> std::borrow::Cow<'_, str> {
        match self.method {
            IndexMethodKind::Hash => std::borrow::Cow::Borrowed(self.name.as_str()),
            IndexMethodKind::BTree => std::borrow::Cow::Owned(format!("{}_hash", self.name)),
            IndexMethodKind::Cron | IndexMethodKind::Bitmap | IndexMethodKind::H3 { .. } => {
                std::borrow::Cow::Borrowed(self.name.as_str())
            }
        }
    }

    /// Multi-column key pocket in the hash store: a composite HASH index, or a
    /// composite UNIQUE BTREE index (whose `sorted` half cannot be probed by
    /// the byte key admission uses). Plain composite BTREE indexes have none.
    fn composite_key_pocket(&self) -> Option<std::borrow::Cow<'_, str>> {
        let has_pocket = match self.method {
            IndexMethodKind::Hash => true,
            IndexMethodKind::BTree => self.unique,
            IndexMethodKind::Cron | IndexMethodKind::Bitmap | IndexMethodKind::H3 { .. } => false,
        };
        (has_pocket && self.columns.len() > 1).then(|| self.hash_lookup_name())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IndexMethodKind {
    Cron,
    Hash,
    Bitmap,
    BTree,
    /// H3 spatial index: the geo column's `(lat, lon)` is encoded to a
    /// single H3 cell-id and stored in the sorted (disk-paged B-tree)
    /// index, exactly like a single-column `BTree` index but with an
    /// integer cell key in place of the raw column value. `resolution`
    /// is the H3 grid level (0..=15). RAM stays O(working set), not
    /// O(points) — no separate resident structure (PRD #1574, #1576).
    H3 {
        resolution: u8,
    },
}

impl IndexMethodKind {
    /// Resolve a *generic* spatial index request (RQL `USING SPATIAL`, or a
    /// bare spatial index) to the engine's default spatial backend.
    ///
    /// As of PRD #1574 slice 4 (#1578) the default is the disk-resident
    /// [`IndexMethodKind::H3`] index: `(lat, lon)` is encoded to a single
    /// H3 cell-id `u64` and stored in the existing paged B-tree, so RAM
    /// stays O(working set) rather than O(total points). The old in-RAM
    /// R-tree backend was retired; `USING RTREE` is now a didactic error.
    pub fn default_spatial() -> Self {
        IndexMethodKind::H3 {
            resolution: DEFAULT_H3_RESOLUTION,
        }
    }
}

/// Default H3 resolution used when reconstructing an H3 index kind from
/// the incremental-maintainer mirror, which does not carry the
/// resolution. Mirrors `reddb_rql::ast::DEFAULT_H3_RESOLUTION`; the
/// authoritative resolution is always persisted in the index registry,
/// so this default is only a structural placeholder.
pub(crate) const DEFAULT_H3_RESOLUTION: u8 = 9;

#[cfg(test)]
type MutationTestHook = std::sync::Arc<dyn Fn(&str, MutationTestPhase) + Send + Sync>;

#[cfg(test)]
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum MutationTestPhase {
    DmlTargetScanCandidate,
    DmlTargetSelectionStarted,
    DmlIndexLookupStarted,
    DirectWireQueryStarted,
    DmlPostImageCandidate,
    StoragePublished,
    BeforeResultCacheInvalidation,
    TransactionWalCommitted,
    ResultCacheFormatCheckpointed,
    BeforeEvents,
    BeforeUndoTopology,
    UndoIndexRemoved,
    DeleteVisibilityCommitted,
    IndexTopologyPublishing,
    IndexTopologyDropping,
}

type PagedBtreeProviders =
    HashMap<(String, String), std::sync::Arc<super::paged_btree_index::RuntimeBtreeIndex>>;

/// Unified index store aggregating all secondary index managers.
pub struct IndexStore {
    uuid_columns: RwLock<HashMap<String, std::sync::Arc<[String]>>>,
    pub hash: HashIndexManager,
    pub bitmap: BitmapIndexManager,
    cron: RwLock<HashMap<(String, String), CronIndex>>,
    pub sorted: SortedIndexManager,
    pub(super) paged_btrees: RwLock<PagedBtreeProviders>,
    pub(super) has_paged_btrees: std::sync::atomic::AtomicBool,
    /// Registry of all created indices: (collection, index_name) → metadata
    registry: RwLock<HashMap<(String, String), RegisteredIndex>>,
    /// Collections whose physical candidate artifacts are not authoritative.
    /// Reconciled from the catalog lifecycle outside query hot paths.
    non_queryable_collections: RwLock<HashSet<String>>,
    lifecycle_transition: Mutex<()>,
    // Keep identities stable across DROP/recreate, including queued writers.
    // The memory sampler never takes a topology lock.
    topology: RwLock<HashMap<String, std::sync::Arc<RwLock<()>>>>,
    indexed_mutations_active: AtomicUsize,
    indexed_mutation_generation: AtomicU64,
    // Per-collection view of the same interval. A collection's secondary
    // indexes are only published by mutations of that collection, so target
    // selection on one table must not lose its indexes to writes on another.
    collection_mutations: RwLock<HashMap<String, std::sync::Arc<CollectionMutationState>>>,
    checkpoint_gate: std::sync::Arc<CheckpointGate>,
    #[cfg(test)]
    pub(super) before_build: parking_lot::Mutex<Option<std::sync::Arc<dyn Fn() + Send + Sync>>>,
    #[cfg(test)]
    pub(super) mutation_hook: parking_lot::Mutex<Option<MutationTestHook>>,
}

/// Covers the interval in which storage and secondary indexes are published.
/// Scoped to one runtime so unrelated databases do not affect each other.
pub(crate) struct IndexedMutationGuard<'a> {
    store: &'a IndexStore,
    state: std::sync::Arc<CollectionMutationState>,
    /// The inserting xid when this only covers the window in which an
    /// inserted row is stored but not yet indexed.
    inserting_xid: Option<u64>,
    /// Released after the interval has been closed.
    _admission: MutationAdmission,
}

/// How long a checkpoint waits for the statements that are publishing rows
/// before it goes ahead without the gate.
const CHECKPOINT_ADMISSION_WAIT: std::time::Duration = std::time::Duration::from_millis(250);

/// How long a statement waits for a checkpoint that holds the gate before it
/// goes ahead as it did without one.
const MUTATION_ADMISSION_WAIT: std::time::Duration = std::time::Duration::from_secs(5);

thread_local! {
    /// How many admissions this thread holds. A statement nests them.
    static MUTATION_ADMISSIONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// Whether this thread is the checkpoint that holds the gate.
    static HOLDS_CHECKPOINT_GATE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Keeps statements that change rows from starting inside a checkpoint.
///
/// A statement marks its table for the interval in which storage and indexes
/// are published, and a DELETE opens its transaction before that. Readers of
/// the table scan it for as long as either lasts. A statement that arrived
/// during a checkpoint held them for the whole checkpoint while it waited for
/// the publication fence: every read by key of its table became a scan, and a
/// scan that outlasted the checkpoint's wait for the table's base made the
/// checkpoint publish the whole table again.
///
/// Here such a statement waits before it marks or opens anything, and the
/// checkpoint first lets the statements already inside finish. Both waits are
/// bounded, and when either runs out its side goes ahead as it did without the
/// gate: the mark alone decides what a reader may trust.
#[derive(Default)]
struct CheckpointGate {
    state: parking_lot::Mutex<CheckpointGateState>,
    changed: parking_lot::Condvar,
}

#[derive(Default)]
struct CheckpointGateState {
    mutations: usize,
    checkpoint: bool,
}

impl CheckpointGate {
    fn admit_mutation(self: &std::sync::Arc<Self>, wait: std::time::Duration) -> MutationAdmission {
        // A statement already inside, and the checkpoint itself, never wait:
        // the checkpoint would be waiting for them.
        let waits = MUTATION_ADMISSIONS.with(|held| held.get() == 0)
            && !HOLDS_CHECKPOINT_GATE.with(std::cell::Cell::get);
        let mut state = self.state.lock();
        if waits && state.checkpoint {
            let deadline = std::time::Instant::now() + wait;
            while state.checkpoint {
                if self.changed.wait_until(&mut state, deadline).timed_out() {
                    break;
                }
            }
        }
        state.mutations += 1;
        drop(state);
        MUTATION_ADMISSIONS.with(|held| held.set(held.get() + 1));
        MutationAdmission {
            gate: std::sync::Arc::clone(self),
            _same_thread: std::marker::PhantomData,
        }
    }

    fn admit_checkpoint(
        self: &std::sync::Arc<Self>,
        wait: std::time::Duration,
    ) -> Option<CheckpointAdmission> {
        if MUTATION_ADMISSIONS.with(|held| held.get() != 0) {
            return None;
        }
        let mut state = self.state.lock();
        if state.checkpoint {
            return None;
        }
        state.checkpoint = true;
        let deadline = std::time::Instant::now() + wait;
        while state.mutations != 0 {
            if self.changed.wait_until(&mut state, deadline).timed_out() {
                state.checkpoint = false;
                self.changed.notify_all();
                return None;
            }
        }
        drop(state);
        HOLDS_CHECKPOINT_GATE.with(|holds| holds.set(true));
        Some(CheckpointAdmission {
            gate: std::sync::Arc::clone(self),
            _same_thread: std::marker::PhantomData,
        })
    }
}

/// A statement's place inside the checkpoint gate.
pub(crate) struct MutationAdmission {
    gate: std::sync::Arc<CheckpointGate>,
    // The count of admissions is kept per thread.
    _same_thread: std::marker::PhantomData<*const ()>,
}

impl Drop for MutationAdmission {
    fn drop(&mut self) {
        MUTATION_ADMISSIONS.with(|held| held.set(held.get().saturating_sub(1)));
        let mut state = self.gate.state.lock();
        state.mutations = state.mutations.saturating_sub(1);
        if state.mutations == 0 {
            self.gate.changed.notify_all();
        }
    }
}

/// The checkpoint's hold on the gate: no statement starts publishing rows.
pub(crate) struct CheckpointAdmission {
    gate: std::sync::Arc<CheckpointGate>,
    _same_thread: std::marker::PhantomData<*const ()>,
}

impl Drop for CheckpointAdmission {
    fn drop(&mut self) {
        HOLDS_CHECKPOINT_GATE.with(|holds| holds.set(false));
        self.gate.state.lock().checkpoint = false;
        self.gate.changed.notify_all();
    }
}

/// How long a reader waits for the inserts it can see to publish their index
/// entries before it scans instead.
const INSERT_PUBLICATION_WAIT: std::time::Duration = std::time::Duration::from_millis(25);

/// Not a valid collection name; see `begin_unscoped_indexed_mutation`.
const UNSCOPED_MUTATION: &str = "\0unscoped";

#[derive(Default)]
struct CollectionMutationState {
    active: AtomicUsize,
    generation: AtomicU64,
    /// Xids of the inserts between publishing their row and publishing its
    /// index entries. `0` stands for an insert whose xid is not known here.
    inserting: parking_lot::Mutex<Vec<u64>>,
}

impl Drop for IndexedMutationGuard<'_> {
    fn drop(&mut self) {
        if let Some(xid) = self.inserting_xid {
            let mut inserting = self.state.inserting.lock();
            if let Some(position) = inserting.iter().position(|open| *open == xid) {
                inserting.swap_remove(position);
            }
            return;
        }
        self.state.generation.fetch_add(1, Ordering::SeqCst);
        self.state.active.fetch_sub(1, Ordering::SeqCst);
        self.store
            .indexed_mutation_generation
            .fetch_add(1, Ordering::SeqCst);
        self.store
            .indexed_mutations_active
            .fetch_sub(1, Ordering::SeqCst);
    }
}

impl IndexStore {
    pub fn new() -> Self {
        Self {
            uuid_columns: RwLock::default(),
            hash: HashIndexManager::new(),
            bitmap: BitmapIndexManager::new(),
            cron: RwLock::default(),
            sorted: SortedIndexManager::new(),
            paged_btrees: RwLock::new(HashMap::new()),
            has_paged_btrees: std::sync::atomic::AtomicBool::new(false),
            registry: RwLock::new(HashMap::new()),
            non_queryable_collections: RwLock::new(HashSet::new()),
            lifecycle_transition: Mutex::new(()),
            topology: RwLock::new(HashMap::new()),
            indexed_mutations_active: AtomicUsize::new(0),
            indexed_mutation_generation: AtomicU64::new(0),
            collection_mutations: RwLock::new(HashMap::new()),
            checkpoint_gate: std::sync::Arc::default(),
            #[cfg(test)]
            before_build: parking_lot::Mutex::new(None),
            #[cfg(test)]
            mutation_hook: parking_lot::Mutex::new(None),
        }
    }

    pub(crate) fn clear_all(&self) {
        let _guard = self.lifecycle_transition.lock();
        self.uuid_columns.write().clear();
        self.hash.clear();
        self.bitmap.clear();
        self.cron.write().clear();
        self.sorted.clear();
        self.paged_btrees.write().clear();
        self.has_paged_btrees.store(false, Ordering::Release);
        self.registry.write().clear();
        self.non_queryable_collections.write().clear();
        self.topology.write().clear();
        self.collection_mutations.write().clear();
    }

    pub(super) fn bind_uuid_columns(&self, collection: &str, db: &crate::storage::RedDB) {
        let names = declared_uuid_columns(db, collection);
        let mut columns = self.uuid_columns.write();
        if names.is_empty() {
            columns.remove(collection);
        } else {
            columns.insert(collection.to_owned(), names);
        }
    }

    pub(super) fn bound_fields<'a>(
        &self,
        collection: &str,
        fields: &'a [(String, Value)],
    ) -> std::borrow::Cow<'a, [(String, Value)]> {
        let columns = self.uuid_columns.read();
        let mut result = std::borrow::Cow::Borrowed(fields);
        if let Some(names) = columns.get(collection) {
            for (i, (column, value)) in fields.iter().enumerate() {
                if let Some(uuid) = legacy_index_uuid(names, column, value) {
                    result.to_mut()[i].1 = uuid;
                }
            }
        }
        result
    }

    pub(super) fn bind_column_value(
        &self,
        collection: &str,
        column: &str,
        value: &Value,
    ) -> Option<Value> {
        let columns = self.uuid_columns.read();
        let names = columns.get(collection)?;
        legacy_index_uuid(names, column, value)
    }

    fn collection_mutation_state(
        &self,
        collection: &str,
    ) -> std::sync::Arc<CollectionMutationState> {
        if let Some(state) = self.collection_mutations.read().get(collection) {
            return std::sync::Arc::clone(state);
        }
        std::sync::Arc::clone(
            self.collection_mutations
                .write()
                .entry(collection.to_string())
                .or_default(),
        )
    }

    /// A statement's turn to change rows: it waits here, before it marks a
    /// table or opens a transaction, while a checkpoint holds the gate.
    pub(crate) fn admit_mutation(&self) -> MutationAdmission {
        self.checkpoint_gate.admit_mutation(MUTATION_ADMISSION_WAIT)
    }

    /// The checkpoint's turn: the statements publishing rows finish and no
    /// other starts. `None` when they did not finish in time, or when this
    /// thread is one of them; the checkpoint then runs as it did without it.
    pub(crate) fn admit_checkpoint(&self) -> Option<CheckpointAdmission> {
        self.checkpoint_gate
            .admit_checkpoint(CHECKPOINT_ADMISSION_WAIT)
    }

    pub(crate) fn begin_indexed_mutation(&self, collection: &str) -> IndexedMutationGuard<'_> {
        let admission = self.admit_mutation();
        let state = self.collection_mutation_state(collection);
        self.indexed_mutations_active.fetch_add(1, Ordering::SeqCst);
        self.indexed_mutation_generation
            .fetch_add(1, Ordering::SeqCst);
        state.active.fetch_add(1, Ordering::SeqCst);
        state.generation.fetch_add(1, Ordering::SeqCst);
        IndexedMutationGuard {
            store: self,
            state,
            inserting_xid: None,
            _admission: admission,
        }
    }

    /// The window in which the rows inserted by `xid` are in storage and
    /// their index entries are not yet. A reader whose snapshot sees `xid`
    /// must not trust the indexes of `collection` inside it, or a row a scan
    /// returns would be missing from an indexed read. Pass `0` when the xid
    /// is not known: every reader then counts.
    ///
    /// Unlike [`begin_indexed_mutation`](Self::begin_indexed_mutation) it
    /// moves no generation: an insert adds entries and removes none, so a
    /// reader that cannot see `xid`, or arrives after the window, is never
    /// behind because of it.
    pub(crate) fn begin_insert_publication(
        &self,
        collection: &str,
        xid: u64,
    ) -> IndexedMutationGuard<'_> {
        let admission = self.admit_mutation();
        let state = self.collection_mutation_state(collection);
        state.inserting.lock().push(xid);
        IndexedMutationGuard {
            store: self,
            state,
            inserting_xid: Some(xid),
            _admission: admission,
        }
    }

    /// Waits, briefly, for the inserts `snapshot` can see to finish
    /// publishing their index entries on `collection`. Returns whether the
    /// indexes now hold every row the snapshot sees. Those windows last about
    /// as long as a WAL commit; a scan of the collection costs far more.
    pub(crate) fn await_insert_publications(
        &self,
        collection: &str,
        snapshot: Option<&crate::storage::transaction::snapshot::Snapshot>,
    ) -> bool {
        let Some(state) = self.collection_mutations.read().get(collection).cloned() else {
            return true;
        };
        let pending = || {
            state.inserting.lock().iter().any(|xid| {
                *xid == 0
                    || snapshot.is_none_or(|snapshot| {
                        *xid <= snapshot.xid && !snapshot.in_progress.contains(xid)
                    })
            })
        };
        let deadline = std::time::Instant::now() + INSERT_PUBLICATION_WAIT;
        while pending() {
            if std::time::Instant::now() >= deadline {
                return false;
            }
            #[cfg(windows)]
            std::thread::yield_now();
            #[cfg(not(windows))]
            std::thread::sleep(std::time::Duration::from_micros(100));
        }
        true
    }

    /// A mutation whose collections are not known up front (replicated
    /// transactions). It counts as active for every collection.
    pub(crate) fn begin_unscoped_indexed_mutation(&self) -> IndexedMutationGuard<'_> {
        self.begin_indexed_mutation(UNSCOPED_MUTATION)
    }

    /// Whether a mutation of `collection` is publishing its indexes now.
    pub(crate) fn indexed_mutation_active_for(&self, collection: &str) -> bool {
        let states = self.collection_mutations.read();
        [collection, UNSCOPED_MUTATION].iter().any(|key| {
            states
                .get(*key)
                .is_some_and(|state| state.active.load(Ordering::SeqCst) != 0)
        })
    }

    /// Fast reads cannot answer misses or partial results while entries are still being published.
    pub(crate) fn has_pending_index_publications(&self, collection: &str) -> bool {
        let states = self.collection_mutations.read();
        states
            .get(UNSCOPED_MUTATION)
            .is_some_and(|state| state.active.load(Ordering::SeqCst) != 0)
            || states.get(collection).is_some_and(|state| {
                state.active.load(Ordering::SeqCst) != 0 || !state.inserting.lock().is_empty()
            })
    }

    /// Changes whenever a mutation of `collection` starts or finishes.
    pub(crate) fn indexed_mutation_generation_for(&self, collection: &str) -> u64 {
        let states = self.collection_mutations.read();
        [collection, UNSCOPED_MUTATION]
            .iter()
            .map(|key| {
                states
                    .get(*key)
                    .map_or(0, |state| state.generation.load(Ordering::SeqCst))
            })
            .fold(0, u64::wrapping_add)
    }

    pub(crate) fn indexed_mutation_active(&self) -> bool {
        self.indexed_mutations_active.load(Ordering::SeqCst) != 0
    }

    pub(crate) fn indexed_mutation_generation(&self) -> u64 {
        self.indexed_mutation_generation.load(Ordering::SeqCst)
    }

    pub(crate) fn collection_indexes_queryable(&self, collection: &str) -> bool {
        !self.non_queryable_collections.read().contains(collection)
    }

    pub(crate) fn lifecycle_transition(&self) -> MutexGuard<'_, ()> {
        self.lifecycle_transition.lock()
    }

    pub(crate) fn mark_collection_non_queryable(&self, collection: &str) {
        self.non_queryable_collections
            .write()
            .insert(collection.to_string());
    }

    pub(crate) fn replace_non_queryable_collections(
        &self,
        collections: impl IntoIterator<Item = String>,
    ) -> bool {
        let next = collections.into_iter().collect();
        let mut current = self.non_queryable_collections.write();
        if *current == next {
            return false;
        }
        *current = next;
        true
    }

    /// Install the one private BTREE and its optional equality backing under
    /// the collection topology fence. Other names on the table stay intact.
    pub(super) fn publish_concurrent_btree(&self, table: &str, prepared: Self) {
        let _publication = self.begin_indexed_mutation(table);
        let mut registry = self.registry.write();
        self.hash.merge_prepared_indexes(prepared.hash);
        self.sorted
            .indices
            .write()
            .extend(prepared.sorted.indices.into_inner());
        self.sorted
            .composite
            .write()
            .extend(prepared.sorted.composite.into_inner());
        registry.extend(prepared.registry.into_inner());
    }

    /// The caller exclusively fences collection topology until publication.
    /// No live backing is changed until the complete replacement is ready.
    pub(crate) fn replace_collection_from(&self, collection: &str, prepared: Self) {
        let _indexed_mutation = self.begin_indexed_mutation(collection);
        let mut registry = self.registry.write();
        {
            let mut columns = self.uuid_columns.write();
            columns.remove(collection);
            columns.extend(prepared.uuid_columns.into_inner());
        }
        self.hash.replace_collection_from(collection, prepared.hash);
        #[cfg(test)]
        self.mutation_test_hook(collection, MutationTestPhase::IndexTopologyPublishing);
        self.bitmap
            .replace_collection_from(collection, prepared.bitmap);
        {
            let mut cron = self.cron.write();
            cron.retain(|(table, _), _| table != collection);
            cron.extend(prepared.cron.into_inner());
        }
        let mut sorted = self.sorted.indices.write();
        sorted.retain(|(table, _), _| table != collection);
        sorted.extend(prepared.sorted.indices.into_inner());
        let mut composite = self.sorted.composite.write();
        composite.retain(|(table, _), _| table != collection);
        composite.extend(prepared.sorted.composite.into_inner());
        let mut paged = self.paged_btrees.write();
        paged.retain(|(table, _), _| table != collection);
        paged.extend(prepared.paged_btrees.into_inner());
        self.has_paged_btrees
            .store(!paged.is_empty(), Ordering::Release);
        registry.retain(|(table, _), _| table != collection);
        registry.extend(prepared.registry.into_inner());
    }

    #[cfg(test)]
    pub(crate) fn set_mutation_test_hook(
        &self,
        hook: Option<std::sync::Arc<dyn Fn(&str, MutationTestPhase) + Send + Sync>>,
    ) {
        *self.mutation_hook.lock() = hook;
    }

    #[cfg(test)]
    pub(crate) fn mutation_test_hook(&self, collection: &str, phase: MutationTestPhase) {
        let hook = self.mutation_hook.lock().clone();
        if let Some(hook) = hook {
            hook(collection, phase);
        }
    }

    /// Shared across row admission and maintenance; exclusive across topology
    /// changes, including the snapshot used to backfill. Release before events.
    /// Lock order: row constraint -> topology -> reservation -> storage/index.
    pub(crate) fn collection_topology_lock(&self, collection: &str) -> std::sync::Arc<RwLock<()>> {
        if let Some(lock) = self.topology.read().get(collection) {
            return std::sync::Arc::clone(lock);
        }
        std::sync::Arc::clone(
            self.topology
                .write()
                .entry(collection.to_string())
                .or_insert_with(|| std::sync::Arc::new(RwLock::new(()))),
        )
    }

    pub(crate) fn has_uuid_columns(&self, collection: &str) -> bool {
        self.uuid_columns.read().contains_key(collection)
    }

    pub(crate) fn needs_auto_id_index(
        &self,
        collection: &str,
        fields: &[(String, Value)],
        enabled: bool,
    ) -> bool {
        enabled
            && fields.iter().any(|(name, _)| name == "id")
            && !self.registry.read().values().any(|index| {
                index.collection == collection
                    && index.columns.len() == 1
                    && index.columns[0] == "id"
            })
    }

    pub(crate) fn needs_auto_id_index_for_schema(
        &self,
        collection: &str,
        schema: &[String],
        enabled: bool,
    ) -> bool {
        enabled
            && schema.iter().any(|name| name == "id")
            && !self.registry.read().values().any(|index| {
                index.collection == collection
                    && index.columns.len() == 1
                    && index.columns[0] == "id"
            })
    }

    /// Approximate resident bytes across every in-RAM secondary index — the
    /// `index_memory` pool's live usage (ADR 0073 §2).
    ///
    /// Includes the sorted backing of BTree/H3, composite BTree tuples and
    /// the auxiliary equality hash of single-column BTree indexes.
    pub fn memory_bytes(&self) -> u64 {
        self.hash
            .memory_bytes()
            .saturating_add(self.bitmap.memory_bytes())
            .saturating_add(
                self.cron
                    .read()
                    .values()
                    .map(CronIndex::memory_bytes)
                    .sum::<u64>(),
            )
            .saturating_add(self.sorted.memory_bytes())
            .saturating_add(
                self.paged_btrees
                    .read()
                    .values()
                    .map(|provider| provider.memory_bytes())
                    .sum::<u64>(),
            )
    }

    fn index_is_paged(&self, index: &RegisteredIndex) -> bool {
        (self.hash.has_paged_providers() && self.hash.is_paged(&index.collection, &index.name))
            || (self.has_paged_btrees.load(Ordering::Acquire)
                && self.paged_btrees.read().keys().any(|(collection, name)| {
                    collection == &index.collection && name == &index.name
                }))
    }

    /// Estimate resident index growth before row mutation, without cloning
    /// rows or the registry. Each potential new key receives entry overhead;
    /// existing postings can therefore make this deliberately conservative.
    /// The caller holds the collection topology guard through storage mutation;
    /// no backend or registry guard survives into memory admission.
    pub(crate) fn estimate_insert_growth<'a>(
        &self,
        collection: &str,
        rows: impl Iterator<Item = &'a [(String, Value)]> + Clone,
        auto_index_id: bool,
    ) -> u64 {
        let registry = self.registry.read();
        let indexes = registry
            .values()
            .filter(|index| index.collection == collection);
        // Match the existing first-row auto-index trigger and its single-column
        // coverage rule. A composite containing id does not suppress idx_id.
        let needs_auto_id = auto_index_id
            && rows
                .clone()
                .next()
                .is_some_and(|fields| fields.iter().any(|(name, _)| name == "id"))
            && !indexes
                .clone()
                .any(|index| index.columns.len() == 1 && index.columns[0] == "id");
        let mut growth = 0u64;
        if needs_auto_id {
            growth = std::mem::size_of::<crate::storage::unified::hash_index::HashIndex>() as u64;
            for fields in rows.clone() {
                if let Some(value) = index_field_value(fields, "id") {
                    growth = growth.saturating_add(estimate_index_entry_bytes(value.as_ref()));
                }
            }
        }
        for index in indexes {
            if self.index_is_paged(index) && !matches!(index.method, IndexMethodKind::BTree) {
                continue;
            }
            for fields in rows.clone() {
                growth = growth.saturating_add(estimate_registered_index_growth(index, fields));
            }
        }
        growth
    }

    /// Direct columnar mirror of `estimate_insert_growth` avoiding per-row
    /// named-field scanning when inserting uniform table batches.
    pub(crate) fn estimate_columnar_insert_growth(
        &self,
        collection: &str,
        schema: &[String],
        rows: &[Vec<Value>],
        auto_index_id: bool,
    ) -> u64 {
        if rows.is_empty() {
            return 0;
        }
        let registry = self.registry.read();
        let indexes: Vec<&RegisteredIndex> = registry
            .values()
            .filter(|index| index.collection == collection)
            .collect();
        let id_slot = schema.iter().position(|name| name == "id");
        let needs_auto_id = auto_index_id
            && id_slot.is_some()
            && !indexes
                .iter()
                .any(|index| index.columns.len() == 1 && index.columns[0] == "id");
        let mut growth = 0u64;
        if needs_auto_id {
            growth = std::mem::size_of::<crate::storage::unified::hash_index::HashIndex>() as u64;
            if let Some(slot) = id_slot {
                for row in rows {
                    if let Some(value) = row.get(slot) {
                        growth = growth.saturating_add(estimate_index_entry_bytes(value));
                    }
                }
            }
        }
        for index in indexes {
            if self.index_is_paged(index) && !matches!(index.method, IndexMethodKind::BTree) {
                continue;
            }
            let slots: Vec<Option<usize>> = index
                .columns
                .iter()
                .map(|col| schema.iter().position(|s| s == col))
                .collect();
            let multiplier: u64 = match index.method {
                IndexMethodKind::BTree if index.columns.len() == 1 => 2,
                _ => 1,
            };
            if slots.len() == 1 {
                if let Some(slot) = slots[0] {
                    for row in rows {
                        if let Some(value) = row.get(slot) {
                            growth = growth.saturating_add(
                                estimate_index_entry_bytes(value).saturating_mul(multiplier),
                            );
                        }
                    }
                }
            } else {
                for row in rows {
                    let mut entry = 0u64;
                    for slot in slots.iter().flatten() {
                        if let Some(value) = row.get(*slot) {
                            entry = entry.saturating_add(estimate_index_entry_bytes(value));
                        }
                    }
                    growth = growth.saturating_add(entry.saturating_mul(multiplier));
                }
            }
        }
        growth
    }

    /// Reserve a new physical version's entries, or changed in-place keys.
    /// Replaced keys are not credited before publication: other writers must
    /// not spend space whose removal has not completed yet.
    pub(crate) fn estimate_update_growth(
        &self,
        collection: &str,
        before: &[(String, Value)],
        entity: &crate::storage::UnifiedEntity,
        versioned: bool,
    ) -> u64 {
        let registry = self.registry.read();
        let mut indexes = registry
            .values()
            .filter(|index| index.collection == collection)
            .peekable();
        if indexes.peek().is_none() {
            return 0;
        }
        let crate::storage::EntityData::Row(row) = &entity.data else {
            return 0;
        };
        let after: Vec<_> = row
            .iter_fields()
            .map(|(name, value)| (name.to_string(), value.clone()))
            .collect();
        indexes
            .filter(|index| {
                !self.index_is_paged(index) || matches!(index.method, IndexMethodKind::BTree)
            })
            .filter(|index| {
                versioned
                    || index.columns.iter().any(|column| {
                        index_field_value(before, column) != index_field_value(&after, column)
                    })
            })
            .map(|index| estimate_registered_index_growth(index, &after))
            .fold(0, u64::saturating_add)
    }

    /// Build physical backing. Runtime callers hold exclusive collection topology
    /// from before collecting entities until after registering metadata.
    pub fn create_index(
        &self,
        name: &str,
        collection: &str,
        columns: &[String],
        method: IndexMethodKind,
        unique: bool,
        entities: &[(EntityId, Vec<(String, Value)>)],
    ) -> Result<usize, String> {
        #[cfg(test)]
        if let Some(hook) = self.before_build.lock().clone() {
            hook();
        }
        let col = columns.first().map(|s| s.as_str()).unwrap_or("");
        if columns.len() > 1 && columns.iter().any(|column| column.contains('.')) {
            return Err(
                "document path indexes currently support a single indexed column".to_string(),
            );
        }

        match method {
            IndexMethodKind::Cron => {
                if unique || columns.len() != 1 {
                    return Err("USING CRON requires a single non-unique CRON column".into());
                }
                let mut index = CronIndex::default();
                for (id, fields) in entities {
                    if let Some(value) = index_field_value(fields, col) {
                        index.update(*id, value.as_ref(), true);
                    }
                }
                let count = index.len() as usize;
                self.install_cron_index(collection, name, index);
                Ok(count)
            }
            IndexMethodKind::Hash => {
                self.hash
                    .create_index(&HashIndexConfig {
                        name: name.to_string(),
                        collection: collection.to_string(),
                        columns: columns.to_vec(),
                        unique,
                    })
                    .map_err(|e| e.to_string())?;

                // Index existing entities
                let mut count = 0;
                for (entity_id, fields) in entities {
                    let key = if unique {
                        unique_index_key(columns, fields)
                    } else {
                        hash_index_key(columns, fields)
                    };
                    if let Some(key) = key {
                        self.hash
                            .insert(collection, name, key, *entity_id)
                            .map_err(|err| err.to_string())?;
                        count += 1;
                    }
                }
                Ok(count)
            }
            IndexMethodKind::Bitmap => {
                self.bitmap.create_index(collection, col);

                let mut count = 0;
                for (entity_id, fields) in entities {
                    if let Some(value) = index_field_value(fields, col) {
                        let key = value_to_bytes(value.as_ref());
                        self.bitmap
                            .insert(collection, col, *entity_id, &key)
                            .map_err(|err| err.to_string())?;
                        count += 1;
                    }
                }
                Ok(count)
            }
            IndexMethodKind::H3 { resolution } => {
                // Encode each existing row's geo column to its H3 cell-id
                // and build a sorted (disk-paged B-tree) index over those
                // u64 keys — identical machinery to a single-column BTree,
                // only the stored key is the cell-id rather than the raw
                // GeoPoint. No resident HashMap / R-tree is allocated.
                let cell_entities = derive_h3_cell_entities(entities, col, resolution);
                let count = self.sorted.build_index(collection, col, &cell_entities);
                Ok(count)
            }
            IndexMethodKind::BTree => {
                // Multi-column BTree → composite sorted index.
                // `CREATE INDEX idx_cc ON users (city, age) USING BTREE`
                // registers a `Vec<CanonicalKey>` → ids BTreeMap so
                // `WHERE city='NYC' AND age>30` can seek prefix + range
                // instead of intersecting two single-col results.
                if columns.len() > 1 {
                    let count = self.sorted.build_composite(collection, columns, entities);
                    if unique {
                        // Admission probes the byte key, not the sorted tuple
                        // index; keep a multi-valued pocket beside it.
                        let pocket = format!("{name}_hash");
                        self.hash
                            .create_index(&HashIndexConfig {
                                name: pocket.clone(),
                                collection: collection.to_string(),
                                columns: columns.to_vec(),
                                unique: false,
                            })
                            .map_err(|err| err.to_string())?;
                        for (entity_id, fields) in entities {
                            if let Some(key) = hash_index_key(columns, fields) {
                                self.hash
                                    .insert(collection, &pocket, key, *entity_id)
                                    .map_err(|err| err.to_string())?;
                            }
                        }
                    }
                    return Ok(count);
                }
                // Build sorted in-memory index for range scans (single col).
                // Derive the indexed value for every row via `index_field_value`,
                // which resolves a bare promoted field (or a dotted path) from
                // the document body when it is no longer a materialised column
                // (single source of truth). For an ordinary stored column it
                // returns the value directly, so this is a no-op there — but it
                // ensures the sorted index is actually populated for a document
                // field, instead of silently building an empty index.
                let derived_entities = derive_index_entities_for_column(entities, col);
                let count = self.sorted.build_index(collection, col, &derived_entities);
                // Also build hash index for equality lookups on same column
                self.hash
                    .create_index(&HashIndexConfig {
                        name: format!("{name}_hash"),
                        collection: collection.to_string(),
                        columns: columns.to_vec(),
                        unique: false,
                    })
                    .map_err(|err| err.to_string())?;
                for (entity_id, fields) in entities {
                    if let Some(value) = index_field_value(fields, col) {
                        let key = value_to_bytes(value.as_ref());
                        self.hash
                            .insert(collection, &format!("{name}_hash"), key, *entity_id)
                            .map_err(|err| err.to_string())?;
                    }
                }
                Ok(count)
            }
        }
    }

    /// Streaming index builder for non-unique single-column `Hash` and
    /// 1- or 2-column `BTree` indexes over ordinary (non-dotted) columns.
    /// Avoids allocating `Vec<(EntityId, Vec<(String, Value)>)>` (tens of
    /// thousands of temporary `String`s and `Vec`s) during `CREATE INDEX`.
    pub(crate) fn create_index_streaming<F>(
        &self,
        name: &str,
        collection: &str,
        columns: &[String],
        method: IndexMethodKind,
        expected_rows: usize,
        mut for_each_row: F,
    ) -> Result<usize, String>
    where
        F: FnMut(&mut dyn FnMut(EntityId, Option<&Value>, Option<&Value>)),
    {
        #[cfg(test)]
        if let Some(hook) = self.before_build.lock().clone() {
            hook();
        }
        match method {
            IndexMethodKind::Hash if columns.len() == 1 => {
                self.hash
                    .create_index(&HashIndexConfig {
                        name: name.to_string(),
                        collection: collection.to_string(),
                        columns: columns.to_vec(),
                        unique: false,
                    })
                    .map_err(|e| e.to_string())?;
                let mut count = 0usize;
                let mut stack = [0u8; 16];
                let mut err_out: Option<String> = None;
                self.hash
                    .with_index_mut(collection, name, |idx| {
                        idx.reserve(expected_rows);
                        for_each_row(&mut |eid, v0, _| {
                            if err_out.is_some() {
                                return;
                            }
                            if let Some(val) = v0 {
                                let key = value_to_bytes_cow(val, &mut stack);
                                if let Err(err) = idx.insert_slice(&key, eid) {
                                    err_out = Some(err.to_string());
                                    return;
                                }
                                count += 1;
                            }
                        });
                        Ok(())
                    })
                    .map_err(|e| e.to_string())?;
                if let Some(err) = err_out {
                    return Err(err);
                }
                Ok(count)
            }
            IndexMethodKind::BTree if columns.len() == 2 => {
                let mut index = SortedCompositeIndex::new();
                let mut count = 0usize;
                for_each_row(&mut |eid, v0, v1| {
                    if let (Some(v0), Some(v1)) = (v0, v1) {
                        if index.insert_pair_values(v0, v1, eid) {
                            count += 1;
                        }
                    }
                });
                self.sorted
                    .install_composite_index(collection, columns, index);
                Ok(count)
            }
            IndexMethodKind::BTree if columns.len() == 1 => {
                let col = columns[0].as_str();
                let mut sorted = SortedColumnIndex::new();
                let pocket = format!("{name}_hash");
                self.hash
                    .create_index(&HashIndexConfig {
                        name: pocket.clone(),
                        collection: collection.to_string(),
                        columns: columns.to_vec(),
                        unique: false,
                    })
                    .map_err(|e| e.to_string())?;
                let mut count = 0usize;
                let mut stack = [0u8; 16];
                let mut err_out: Option<String> = None;
                self.hash
                    .with_index_mut(collection, &pocket, |hash_idx| {
                        hash_idx.reserve(expected_rows);
                        for_each_row(&mut |eid, v0, _| {
                            if err_out.is_some() {
                                return;
                            }
                            if let Some(val) = v0 {
                                if let Some(key) = value_to_sorted_key(val) {
                                    sorted.insert(key, eid);
                                    count += 1;
                                }
                                let bytes = value_to_bytes_cow(val, &mut stack);
                                if let Err(err) = hash_idx.insert_slice(&bytes, eid) {
                                    err_out = Some(err.to_string());
                                }
                            }
                        });
                        Ok(())
                    })
                    .map_err(|e| e.to_string())?;
                if let Some(err) = err_out {
                    return Err(err);
                }
                self.sorted.install_single_index(collection, col, sorted);
                Ok(count)
            }
            _ => Err("unsupported streaming index configuration".to_string()),
        }
    }

    /// Drop an index
    pub fn drop_index(&self, name: &str, collection: &str) -> bool {
        let _indexed_mutation = self.begin_indexed_mutation(collection);
        let mut registry = write_unpoisoned(&self.registry);
        let key = (collection.to_string(), name.to_string());
        if let Some(info) = registry.remove(&key) {
            if !registry.keys().any(|(table, _)| table == collection) {
                self.uuid_columns.write().remove(collection);
            }
            #[cfg(test)]
            self.mutation_test_hook(collection, MutationTestPhase::IndexTopologyDropping);
            self.paged_btrees.write().remove(&key);
            match info.method {
                IndexMethodKind::Cron => self.cron.write().remove(&key).is_some(),
                IndexMethodKind::Hash => self.hash.drop_index(collection, name),
                IndexMethodKind::Bitmap => {
                    let col = info.columns.first().map(|s| s.as_str()).unwrap_or("");
                    self.bitmap.drop_index(collection, col)
                }
                // Sorted-backed indexes (BTree / H3) are removed from the
                // registry above; the sorted manager has no per-index drop
                // (mirrors the pre-existing BTree behaviour). A BTree's hash
                // pocket is dropped so a same-named index can be rebuilt.
                IndexMethodKind::BTree => self.hash.drop_index(collection, &format!("{name}_hash")),
                IndexMethodKind::H3 { .. } => false,
            };
            true
        } else {
            false
        }
    }

    /// Register index metadata
    pub fn register(&self, info: RegisteredIndex) {
        let mut registry = write_unpoisoned(&self.registry);
        registry.insert((info.collection.clone(), info.name.clone()), info);
    }

    /// Lookup entity IDs via hash index for a collection.column = value
    pub fn hash_lookup(
        &self,
        collection: &str,
        index_name: &str,
        key: &[u8],
    ) -> Result<crate::storage::unified::hash_index::HashCandidates, String> {
        self.hash
            .lookup_owned(collection, index_name, key)
            .map_err(|err| err.to_string())
    }

    pub(super) fn install_cron_index(&self, table: &str, name: &str, index: CronIndex) {
        self.cron
            .write()
            .insert((table.to_owned(), name.to_owned()), index);
    }

    pub(super) fn has_cron_index(&self, table: &str, column: &str) -> bool {
        self.registry
            .read()
            .values()
            .any(|idx| idx.is_cron_on(table, column))
    }

    /// Return physical candidate IDs only while both descriptor and postings are published.
    pub(super) fn cron_candidates(
        &self,
        collection: &str,
        column: &str,
        start: i64,
        end: i64,
    ) -> Option<Vec<EntityId>> {
        let registry = self.registry.read();
        let (key, _) = registry
            .iter()
            .find(|(_, idx)| idx.is_cron_on(collection, column))?;
        self.cron.read().get(key)?.candidates(start, end)
    }

    fn update_cron_postings(
        &self,
        idx: &RegisteredIndex,
        id: EntityId,
        value: &Value,
        insert: bool,
    ) -> Result<(), String> {
        let mut indexes = self.cron.write();
        let index = indexes
            .get_mut(&(idx.collection.clone(), idx.name.clone()))
            .ok_or_else(|| format!("missing CRON index '{}'", idx.name))?;
        index.update(id, value, insert);
        Ok(())
    }

    /// Find a single-column index for method-aware planning, including H3.
    pub fn find_index_for_column(&self, collection: &str, column: &str) -> Option<RegisteredIndex> {
        self.registry
            .read()
            .values()
            .find(|index| {
                index.collection == collection
                    && index.columns.len() == 1
                    && index
                        .columns
                        .first()
                        .is_some_and(|candidate| candidate == column)
            })
            .cloned()
    }

    /// Equality paths need a physical hash pocket. BITMAP and H3 remain
    /// discoverable by their own planners but cannot serve these lookups.
    pub(crate) fn find_hash_index_for_column(
        &self,
        collection: &str,
        column: &str,
    ) -> Option<RegisteredIndex> {
        self.registry
            .read()
            .values()
            .find(|index| {
                index.collection == collection
                    && index.columns.len() == 1
                    && index
                        .columns
                        .first()
                        .is_some_and(|candidate| candidate == column)
                    && matches!(index.method, IndexMethodKind::Hash | IndexMethodKind::BTree)
            })
            .cloned()
    }

    /// List all indices for a collection
    pub fn list_indices(&self, collection: &str) -> Vec<RegisteredIndex> {
        let registry = read_unpoisoned(&self.registry);
        registry
            .values()
            .filter(|idx| idx.collection == collection)
            .cloned()
            .collect()
    }

    /// Fast O(1)-when-unindexed check for whether `collection` has any
    /// secondary index (paged or in-memory) requiring row-field extraction.
    pub fn has_any_index_for_collection(&self, collection: &str) -> bool {
        if self.has_paged_btrees.load(Ordering::Acquire) || self.hash.has_paged_providers() {
            return true;
        }
        let registry = read_unpoisoned(&self.registry);
        registry.values().any(|idx| idx.collection == collection)
    }

    /// List every operational index without consulting collection payloads.
    pub(crate) fn list_all_indices(&self) -> Vec<RegisteredIndex> {
        read_unpoisoned(&self.registry).values().cloned().collect()
    }

    /// Standalone UNIQUE indexes enforced at admission. Both are backed by a
    /// hash-store key (`hash_lookup_name`) that admission probes.
    pub(crate) fn unique_indexes(&self, collection: &str) -> Vec<RegisteredIndex> {
        read_unpoisoned(&self.registry)
            .values()
            .filter(|index| is_enforced_unique(collection, index))
            .cloned()
            .collect()
    }

    pub(crate) fn has_unique_index(&self, collection: &str) -> bool {
        read_unpoisoned(&self.registry)
            .values()
            .any(|index| is_enforced_unique(collection, index))
    }

    /// Does an update of `modified_columns` change a standalone UNIQUE key?
    pub(crate) fn touches_unique_index(
        &self,
        collection: &str,
        modified_columns: &[String],
    ) -> bool {
        read_unpoisoned(&self.registry).values().any(|index| {
            is_enforced_unique(collection, index)
                && index.columns.iter().any(|column| {
                    modified_columns
                        .iter()
                        .any(|modified| modified.eq_ignore_ascii_case(column))
                })
        })
    }

    pub fn entries_indexed(&self, index: &RegisteredIndex) -> Option<u64> {
        if self.index_is_paged(index) {
            return None;
        }
        Some(match index.method {
            IndexMethodKind::Cron => self
                .cron
                .read()
                .get(&(index.collection.clone(), index.name.clone()))?
                .len(),
            IndexMethodKind::Hash => self
                .hash
                .index_stats(&index.collection, &index.name)
                .map(|stats| stats.total_entries as u64)
                .unwrap_or(0),
            IndexMethodKind::BTree | IndexMethodKind::H3 { .. } => {
                self.sorted
                    .entry_count(&index.collection, &index.columns)
                    .unwrap_or(0) as u64
            }
            IndexMethodKind::Bitmap => index
                .columns
                .first()
                .and_then(|column| self.bitmap.index_stats(&index.collection, column).ok())
                .map(|stats| stats.entity_count as u64)
                .unwrap_or(0),
        })
    }

    /// Collect the column-name set covered by any index on `collection`
    /// without cloning the full `RegisteredIndex` values — the
    /// `persist_applied_entity_mutations` HOT gate only needs to
    /// intersect `modified_columns` against this set, so cloning the
    /// index name / method / unique-flag every UPDATE is wasted work.
    pub fn indexed_columns_set(&self, collection: &str) -> std::collections::HashSet<String> {
        let registry = read_unpoisoned(&self.registry);
        let mut out = std::collections::HashSet::new();
        for idx in registry.values() {
            if idx.collection == collection {
                for col in &idx.columns {
                    out.insert(col.clone());
                }
            }
        }
        out
    }

    /// Like `indexed_columns_set` but also includes every parent path segment
    /// of dot-path indexed columns so that entity-field change detection works
    /// for document body indexes (e.g. a `"body.service.tier"` index also adds
    /// `"body"` and `"body.service"` so that a changed `"body"` field triggers
    /// the index refresh path for that nested column).
    pub fn indexed_columns_set_with_parents(
        &self,
        collection: &str,
    ) -> std::collections::HashSet<String> {
        let registry = read_unpoisoned(&self.registry);
        let mut out = std::collections::HashSet::new();
        for idx in registry.values() {
            if idx.collection == collection {
                for col in &idx.columns {
                    out.insert(col.clone());
                    if col.contains('.') {
                        let mut prefix = String::new();
                        for segment in col.split('.') {
                            if !prefix.is_empty() {
                                out.insert(prefix.clone());
                                prefix.push('.');
                            }
                            prefix.push_str(segment);
                        }
                    }
                }
            }
        }
        out
    }

    /// Batched counterpart of `index_entity_insert`: takes a full
    /// slice of `(EntityId, Vec<(String, Value)>)` pairs and walks
    /// the index registry ONCE, then loops inside each registered
    /// index. For an N-row insert with K indexes, this turns the
    /// previous `N × K` registry-lock acquisitions into exactly one.
    /// Matches the PG `heap_multi_insert` +  `ExecInsertIndexTuples`
    /// fusion so bulk ingest doesn't pay per-row overhead.
    pub fn index_entity_insert_batch(
        &self,
        collection: &str,
        rows: &[(EntityId, Vec<(String, Value)>)],
    ) -> Result<(), String> {
        if rows.is_empty() {
            return Ok(());
        }
        let legacy_fields = self
            .uuid_columns
            .read()
            .get(collection)
            .is_some_and(|names| {
                rows.iter().any(|(_, fields)| {
                    fields.iter().any(|(column, value)| {
                        matches!(value, Value::Text(_)) && names.contains(column)
                    })
                })
            });
        if legacy_fields {
            for (id, fields) in rows {
                self.index_entity_insert(collection, *id, fields)?;
            }
            return Ok(());
        }
        if self.has_paged_btrees.load(Ordering::Acquire) || self.hash.has_paged_providers() {
            for (entity_id, fields) in rows {
                self.paged_btree_overlay_insert(collection, *entity_id, fields)?;
                self.hash
                    .paged_overlay_insert(collection, *entity_id, fields);
            }
        }
        let registry = self.registry.read();

        // Pre-collect the index list for this collection once so the
        // hot loop isn't re-scanning the whole registry per row.
        let relevant: Vec<&RegisteredIndex> = registry
            .values()
            .filter(|idx| idx.collection == collection)
            .collect();
        if relevant.is_empty() {
            return Ok(());
        }

        for idx in &relevant {
            if self.index_is_paged(idx) {
                continue;
            }
            let composite_btree =
                matches!(idx.method, IndexMethodKind::BTree) && idx.columns.len() > 1;
            if composite_btree {
                self.sorted
                    .composite_insert_batch(collection, &idx.columns, rows);
            }

            // Composite HASH / UNIQUE BTREE keys span several columns.
            if let Some(pocket) = idx.composite_key_pocket() {
                self.hash
                    .with_index_mut(collection, &pocket, |hash_index| {
                        hash_index.reserve(rows.len());
                        for (entity_id, fields) in rows {
                            if let Some(key) = hash_index_key(&idx.columns, fields) {
                                hash_index.insert(key, *entity_id)?;
                            }
                        }
                        Ok(())
                    })
                    .map_err(|err| err.to_string())?;
                continue;
            }
            if composite_btree {
                continue;
            }

            let col = idx.columns.first().map(|s| s.as_str()).unwrap_or("");
            match idx.method {
                IndexMethodKind::Hash => {
                    self.hash
                        .with_index_mut(collection, &idx.name, |hash_index| {
                            hash_index.reserve(rows.len());
                            let mut stack = [0u8; 16];
                            for (entity_id, fields) in rows {
                                if let Some(value) = index_field_value(fields, col) {
                                    if idx.unique && matches!(value.as_ref(), Value::Null) {
                                        continue;
                                    }
                                    let key = value_to_bytes_cow(value.as_ref(), &mut stack);
                                    hash_index.insert_slice(&key, *entity_id)?;
                                }
                            }
                            Ok(())
                        })
                        .map_err(|err| err.to_string())?;
                }
                IndexMethodKind::BTree => {
                    let found = self.sorted.with_index_mut(collection, col, |sorted_index| {
                        for (entity_id, fields) in rows {
                            if let Some(value) = index_field_value(fields, col) {
                                SortedIndexManager::insert_into_index(
                                    sorted_index,
                                    value.as_ref(),
                                    *entity_id,
                                );
                            }
                        }
                    });
                    if !found {
                        // Match previous behavior: only fail if at least one row carries the column.
                        if rows
                            .iter()
                            .any(|(_, fields)| index_field_value(fields, col).is_some())
                        {
                            return Err(format!(
                                "sorted index for collection '{collection}' column '{col}' was not found"
                            ));
                        }
                        continue;
                    }
                    let hash_name = format!("{}_hash", idx.name);
                    self.hash
                        .with_index_mut(collection, &hash_name, |hash_index| {
                            hash_index.reserve(rows.len());
                            let mut stack = [0u8; 16];
                            for (entity_id, fields) in rows {
                                if let Some(value) = index_field_value(fields, col) {
                                    let key = value_to_bytes_cow(value.as_ref(), &mut stack);
                                    hash_index.insert_slice(&key, *entity_id)?;
                                }
                            }
                            Ok(())
                        })
                        .map_err(|err| err.to_string())?;
                }
                IndexMethodKind::Cron => {
                    for (entity_id, fields) in rows {
                        if let Some(value) = index_field_value(fields, col) {
                            self.update_cron_postings(idx, *entity_id, value.as_ref(), true)?;
                        }
                    }
                }
                IndexMethodKind::Bitmap => {
                    let mut stack = [0u8; 16];
                    for (entity_id, fields) in rows {
                        if let Some(value) = index_field_value(fields, col) {
                            let key = value_to_bytes_cow(value.as_ref(), &mut stack);
                            self.bitmap
                                .insert(collection, col, *entity_id, &key)
                                .map_err(|err| err.to_string())?;
                        }
                    }
                }
                IndexMethodKind::H3 { resolution } => {
                    self.sorted.with_index_mut(collection, col, |sorted_index| {
                        for (entity_id, fields) in rows {
                            if let Some(value) = index_field_value(fields, col) {
                                if let Some(cell) = h3_cell_value(value.as_ref(), resolution) {
                                    SortedIndexManager::insert_into_index(
                                        sorted_index,
                                        &cell,
                                        *entity_id,
                                    );
                                }
                            }
                        }
                    });
                }
            }
        }
        Ok(())
    }

    /// Direct columnar batch index insertion for uniform-schema table batches
    /// (PGWire `COPY ... FROM STDIN` and columnar bulk `INSERT`). Resolves each
    /// indexed column's slot once in `O(ncols)`, acquires one write lock per
    /// index, and avoids per-row `Vec<(String, Value)>` snapshots or heap key
    /// allocations for numeric/UUID/short-text values.
    pub fn index_entity_insert_columnar_batch(
        &self,
        collection: &str,
        ids: &[EntityId],
        schema: &[String],
        rows: &[Vec<Value>],
    ) -> Result<(), String> {
        if ids.is_empty() || rows.is_empty() {
            return Ok(());
        }
        debug_assert_eq!(ids.len(), rows.len());
        let has_legacy_uuid = self
            .uuid_columns
            .read()
            .get(collection)
            .is_some_and(|names| {
                let uuid_slots: Vec<usize> = schema
                    .iter()
                    .enumerate()
                    .filter(|(_, col)| names.iter().any(|n| n == *col))
                    .map(|(i, _)| i)
                    .collect();
                !uuid_slots.is_empty()
                    && rows.iter().any(|vals| {
                        uuid_slots
                            .iter()
                            .any(|&slot| matches!(vals.get(slot), Some(Value::Text(_))))
                    })
            });
        let has_paged =
            self.has_paged_btrees.load(Ordering::Acquire) || self.hash.has_paged_providers();
        if has_legacy_uuid || has_paged {
            let materialized: Vec<(EntityId, Vec<(String, Value)>)> = ids
                .iter()
                .zip(rows.iter())
                .map(|(&id, vals)| {
                    (
                        id,
                        schema.iter().cloned().zip(vals.iter().cloned()).collect(),
                    )
                })
                .collect();
            return self.index_entity_insert_batch(collection, &materialized);
        }

        let registry = self.registry.read();
        let relevant: Vec<&RegisteredIndex> = registry
            .values()
            .filter(|idx| idx.collection == collection)
            .collect();
        if relevant.is_empty() {
            return Ok(());
        }

        // Fall back to named-field helper only for rare >2-col, unique composite,
        // or body-path indexes. Non-unique 2-column composite BTrees are handled
        // directly in the columnar loop below (zero Vec<(String, Value)> copies!).
        let needs_named_fallback = |idx: &RegisteredIndex| -> bool {
            if matches!(idx.method, IndexMethodKind::BTree)
                && !idx.unique
                && idx.columns.len() == 2
                && idx
                    .columns
                    .iter()
                    .all(|col| !col.contains('.') && schema.iter().any(|s| s == col))
            {
                return false;
            }
            idx.columns.len() > 1
                || idx
                    .columns
                    .first()
                    .is_some_and(|col| col.contains('.') || !schema.iter().any(|s| s == col))
        };

        for idx in &relevant {
            if self.index_is_paged(idx) {
                continue;
            }
            if needs_named_fallback(idx) {
                let materialized: Vec<(EntityId, Vec<(String, Value)>)> = ids
                    .iter()
                    .zip(rows.iter())
                    .map(|(&id, vals)| {
                        (
                            id,
                            schema.iter().cloned().zip(vals.iter().cloned()).collect(),
                        )
                    })
                    .collect();
                drop(registry);
                return self.index_entity_insert_batch(collection, &materialized);
            }
        }

        for idx in &relevant {
            if self.index_is_paged(idx) {
                continue;
            }
            if matches!(idx.method, IndexMethodKind::BTree) && idx.columns.len() == 2 {
                let Some(c0) = schema.iter().position(|s| s == &idx.columns[0]) else {
                    continue;
                };
                let Some(c1) = schema.iter().position(|s| s == &idx.columns[1]) else {
                    continue;
                };
                self.sorted
                    .with_composite_index_mut(collection, &idx.columns, |comp| {
                        for (&entity_id, vals) in ids.iter().zip(rows.iter()) {
                            if let (Some(v0), Some(v1)) = (vals.get(c0), vals.get(c1)) {
                                comp.insert_pair_values(v0, v1, entity_id);
                            }
                        }
                    });
                continue;
            }
            let col = idx.columns.first().map(|s| s.as_str()).unwrap_or("");
            let Some(col_idx) = schema.iter().position(|s| s == col) else {
                continue;
            };
            match idx.method {
                IndexMethodKind::Hash => {
                    self.hash
                        .with_index_mut(collection, &idx.name, |hash_index| {
                            hash_index.reserve(ids.len());
                            let mut stack = [0u8; 16];
                            for (&entity_id, vals) in ids.iter().zip(rows.iter()) {
                                if let Some(value) = vals.get(col_idx) {
                                    if idx.unique && matches!(value, Value::Null) {
                                        continue;
                                    }
                                    let key = value_to_bytes_cow(value, &mut stack);
                                    hash_index.insert_slice(&key, entity_id)?;
                                }
                            }
                            Ok(())
                        })
                        .map_err(|err| err.to_string())?;
                }
                IndexMethodKind::BTree => {
                    let found = self.sorted.with_index_mut(collection, col, |sorted_index| {
                        for (&entity_id, vals) in ids.iter().zip(rows.iter()) {
                            if let Some(value) = vals.get(col_idx) {
                                SortedIndexManager::insert_into_index(
                                    sorted_index,
                                    value,
                                    entity_id,
                                );
                            }
                        }
                    });
                    if !found {
                        return Err(format!(
                            "sorted index for collection '{collection}' column '{col}' was not found"
                        ));
                    }
                    let hash_name = format!("{}_hash", idx.name);
                    self.hash
                        .with_index_mut(collection, &hash_name, |hash_index| {
                            hash_index.reserve(ids.len());
                            let mut stack = [0u8; 16];
                            for (&entity_id, vals) in ids.iter().zip(rows.iter()) {
                                if let Some(value) = vals.get(col_idx) {
                                    let key = value_to_bytes_cow(value, &mut stack);
                                    hash_index.insert_slice(&key, entity_id)?;
                                }
                            }
                            Ok(())
                        })
                        .map_err(|err| err.to_string())?;
                }
                IndexMethodKind::Cron => {
                    for (&entity_id, vals) in ids.iter().zip(rows.iter()) {
                        if let Some(value) = vals.get(col_idx) {
                            self.update_cron_postings(idx, entity_id, value, true)?;
                        }
                    }
                }
                IndexMethodKind::Bitmap => {
                    let mut stack = [0u8; 16];
                    for (&entity_id, vals) in ids.iter().zip(rows.iter()) {
                        if let Some(value) = vals.get(col_idx) {
                            let key = value_to_bytes_cow(value, &mut stack);
                            self.bitmap
                                .insert(collection, col, entity_id, &key)
                                .map_err(|err| err.to_string())?;
                        }
                    }
                }
                IndexMethodKind::H3 { resolution } => {
                    self.sorted.with_index_mut(collection, col, |sorted_index| {
                        for (&entity_id, vals) in ids.iter().zip(rows.iter()) {
                            if let Some(value) = vals.get(col_idx) {
                                if let Some(cell) = h3_cell_value(value, resolution) {
                                    SortedIndexManager::insert_into_index(
                                        sorted_index,
                                        &cell,
                                        entity_id,
                                    );
                                }
                            }
                        }
                    });
                }
            }
        }
        Ok(())
    }

    fn batch_delete_index_unsupported(&self, idx: &RegisteredIndex) -> bool {
        if self.index_is_paged(idx) {
            return true;
        }
        let composite_btree = matches!(idx.method, IndexMethodKind::BTree) && idx.columns.len() > 1;
        let has_composite_pocket = idx.composite_key_pocket().is_some();
        let single_col = idx.columns.first().map(|s| s.as_str()).unwrap_or("");
        // Non-unique 2-column composite BTrees over ordinary columns are
        // handled directly in the batched loop below (zero per-row clones!).
        let supported_composite_2col = composite_btree
            && !has_composite_pocket
            && idx.columns.len() == 2
            && idx.columns.iter().all(|c| !c.contains('.'));
        (composite_btree && !supported_composite_2col)
            || has_composite_pocket
            || single_col.contains('.')
    }

    #[inline]
    fn delete_batch_from_refs<'e, I>(
        &self,
        collection: &str,
        relevant: &[&RegisteredIndex],
        entity_count: usize,
        iter_entities: impl Fn() -> I,
    ) -> Result<(), String>
    where
        I: Iterator<Item = (EntityId, &'e crate::storage::UnifiedEntity)>,
    {
        // Fast direct lookup of a single-column value on a `UnifiedEntity`
        // without cloning `Vec<(String, Value)>`.
        #[inline]
        fn entity_col_value<'row>(
            entity: &'row crate::storage::UnifiedEntity,
            col: &str,
            cached_schema: &mut Option<(*const Vec<String>, Option<usize>)>,
        ) -> Option<&'row Value> {
            let row = entity.data.as_row()?;
            if let Some(schema) = &row.schema {
                let ptr = std::sync::Arc::as_ptr(schema);
                let slot = match *cached_schema {
                    Some((prev_ptr, prev_slot)) if prev_ptr == ptr => prev_slot,
                    _ => {
                        let found = schema.iter().position(|s| s == col);
                        *cached_schema = Some((ptr, found));
                        found
                    }
                };
                if let Some(v) = slot.and_then(|i| row.columns.get(i)) {
                    return Some(v);
                }
            }
            row.get_field(col)
        }

        let mut removed_id_set: Option<std::collections::HashSet<EntityId>> = None;
        for idx in relevant {
            if self.index_is_paged(idx) {
                continue;
            }
            if matches!(idx.method, IndexMethodKind::BTree) && idx.columns.len() == 2 {
                let col0 = idx.columns[0].as_str();
                let col1 = idx.columns[1].as_str();
                self.sorted
                    .with_composite_index_mut(collection, &idx.columns, |comp| {
                        // Use O(total_postings) sweep when deleting a large batch
                        // over low-cardinality keys to avoid O(N^2 / K) retains.
                        if entity_count >= 256 && comp.distinct_keys() * 4 < entity_count {
                            let set = removed_id_set
                                .get_or_insert_with(|| iter_entities().map(|(id, _)| id).collect());
                            comp.remove_entity_ids_bulk(set);
                        } else {
                            let mut cached0 = None;
                            let mut cached1 = None;
                            for (id, entity) in iter_entities() {
                                if let (Some(v0), Some(v1)) = (
                                    entity_col_value(entity, col0, &mut cached0),
                                    entity_col_value(entity, col1, &mut cached1),
                                ) {
                                    comp.remove_pair_values(v0, v1, id);
                                }
                            }
                        }
                    });
                continue;
            }
            let col = idx.columns.first().map(|s| s.as_str()).unwrap_or("");
            let mut cached_schema = None;
            let remove_hash =
                |hash_name: &str, cached: &mut Option<(*const Vec<String>, Option<usize>)>| {
                    let _ = self
                        .hash
                        .with_index_mut(collection, hash_name, |hash_index| {
                            let mut stack = [0u8; 16];
                            for (id, entity) in iter_entities() {
                                if let Some(value) = entity_col_value(entity, col, cached) {
                                    let key = value_to_bytes_cow(value, &mut stack);
                                    hash_index.remove(&key, id);
                                }
                            }
                            Ok(())
                        });
                };
            match idx.method {
                IndexMethodKind::Hash => remove_hash(&idx.name, &mut cached_schema),
                IndexMethodKind::BTree => {
                    self.sorted.with_index_mut(collection, col, |sorted_index| {
                        for (id, entity) in iter_entities() {
                            if let Some(value) = entity_col_value(entity, col, &mut cached_schema) {
                                SortedIndexManager::delete_from_index(sorted_index, value, id);
                            }
                        }
                    });
                    let hash_name = format!("{}_hash", idx.name);
                    remove_hash(&hash_name, &mut cached_schema);
                }
                IndexMethodKind::Cron => {
                    for (id, entity) in iter_entities() {
                        if let Some(value) = entity_col_value(entity, col, &mut cached_schema) {
                            self.update_cron_postings(idx, id, value, false)?;
                        }
                    }
                }
                IndexMethodKind::Bitmap => {
                    for (id, entity) in iter_entities() {
                        if entity_col_value(entity, col, &mut cached_schema).is_some() {
                            let _ = self.bitmap.remove(collection, col, id);
                        }
                    }
                }
                IndexMethodKind::H3 { resolution } => {
                    self.sorted.with_index_mut(collection, col, |sorted_index| {
                        for (id, entity) in iter_entities() {
                            if let Some(value) = entity_col_value(entity, col, &mut cached_schema) {
                                if let Some(cell) = h3_cell_value(value, resolution) {
                                    SortedIndexManager::delete_from_index(sorted_index, &cell, id);
                                }
                            }
                        }
                    });
                }
            }
        }
        Ok(())
    }

    /// Batched secondary-index removal for bulk `DELETE` over preimage entities.
    /// Acquires one write lock per index and borrows columnar values directly
    /// from each `UnifiedEntity` without allocating `Vec<(String, Value)>` per row.
    pub fn index_entity_delete_batch(
        &self,
        collection: &str,
        entities: &[crate::storage::UnifiedEntity],
    ) -> Result<(), String> {
        if entities.is_empty() {
            return Ok(());
        }
        let fallback_row_by_row = || -> Result<(), String> {
            for entity in entities {
                let fields = crate::application::ports::entity_row_fields_snapshot(entity);
                self.index_entity_delete(collection, entity.id, &fields)?;
            }
            Ok(())
        };
        if self.uuid_columns.read().contains_key(collection) {
            return fallback_row_by_row();
        }
        let registry = self.registry.read();
        let relevant: Vec<&RegisteredIndex> = registry
            .values()
            .filter(|idx| idx.collection == collection)
            .collect();
        if relevant.is_empty() {
            return Ok(());
        }
        if relevant
            .iter()
            .any(|idx| self.batch_delete_index_unsupported(idx))
        {
            drop(registry);
            return fallback_row_by_row();
        }
        self.delete_batch_from_refs(collection, &relevant, entities.len(), move || {
            entities.iter().map(|entity| (entity.id, entity))
        })
    }

    /// Zero-clone batched secondary-index removal for bulk `DELETE` when the
    /// deleted entities still reside (tombstoned via `xmax`) in `manager`.
    /// Borrows columnar values directly from `manager.with_growing_read`
    /// without cloning `UnifiedEntity`s; falls back cleanly to
    /// `index_entity_delete_batch` for any unsupported index or non-growing row.
    pub fn index_entity_delete_from_manager(
        &self,
        collection: &str,
        manager: &crate::storage::SegmentManager,
        ids: &[EntityId],
    ) -> Result<(), String> {
        if ids.is_empty() {
            return Ok(());
        }
        let fallback_via_batch = || -> Result<(), String> {
            let entities: Vec<crate::storage::UnifiedEntity> =
                ids.iter().filter_map(|&id| manager.get(id)).collect();
            self.index_entity_delete_batch(collection, &entities)
        };
        if self.uuid_columns.read().contains_key(collection) {
            return fallback_via_batch();
        }
        let registry = self.registry.read();
        let relevant: Vec<&RegisteredIndex> = registry
            .values()
            .filter(|idx| idx.collection == collection)
            .collect();
        if relevant.is_empty() {
            return Ok(());
        }
        if relevant
            .iter()
            .any(|idx| self.batch_delete_index_unsupported(idx))
        {
            drop(registry);
            return fallback_via_batch();
        }

        let mut all_in_growing = false;
        let result: Result<(), String> = manager
            .with_growing_read(|growing| {
                if !ids.iter().all(|&id| growing.get_ref(id).is_some()) {
                    return Ok(());
                }
                all_in_growing = true;
                let growing_ref = growing;
                self.delete_batch_from_refs(collection, &relevant, ids.len(), move || {
                    ids.iter()
                        .filter_map(move |&id| growing_ref.get_ref(id).map(|entity| (id, entity)))
                })
            })
            .unwrap_or(Ok(()));
        result?;
        if all_in_growing {
            return Ok(());
        }
        drop(registry);
        fallback_via_batch()
    }

    /// Insert one entity's relevant column values into every index
    /// registered on its collection. Called from the entity insert
    /// pipeline so that CREATE INDEX can land before or after the
    /// data without losing new rows. Missing backing structures are
    /// surfaced as errors instead of being silently ignored.
    pub fn index_entity_insert(
        &self,
        collection: &str,
        entity_id: EntityId,
        fields: &[(String, Value)],
    ) -> Result<(), String> {
        let fields = self.bound_fields(collection, fields);
        let fields = fields.as_ref();
        self.paged_btree_overlay_insert(collection, entity_id, fields)?;
        self.hash
            .paged_overlay_insert(collection, entity_id, fields);
        let registry = self.registry.read();
        for idx in registry.values() {
            if idx.collection != collection || self.index_is_paged(idx) {
                continue;
            }

            // Composite BTree (multi-column) — maintain the tuple index.
            let composite_btree =
                matches!(idx.method, IndexMethodKind::BTree) && idx.columns.len() > 1;
            if composite_btree {
                self.sorted
                    .composite_insert_one(collection, &idx.columns, entity_id, fields);
            }

            // Composite HASH / UNIQUE BTREE keys span several columns.
            if let Some(pocket) = idx.composite_key_pocket() {
                if let Some(key) = hash_index_key(&idx.columns, fields) {
                    self.hash
                        .insert(collection, &pocket, key, entity_id)
                        .map_err(|err| err.to_string())?;
                }
                continue;
            }
            if composite_btree {
                continue;
            }

            let col = idx.columns.first().map(|s| s.as_str()).unwrap_or("");
            if let Some(value) = index_field_value(fields, col) {
                let mut stack = [0u8; 16];
                match idx.method {
                    IndexMethodKind::Cron => {
                        self.update_cron_postings(idx, entity_id, value.as_ref(), true)?
                    }
                    IndexMethodKind::Hash => {
                        // A NULL never equals another NULL: no unique key.
                        if idx.unique && matches!(value.as_ref(), Value::Null) {
                            continue;
                        }
                        let key = value_to_bytes_cow(value.as_ref(), &mut stack);
                        self.hash
                            .insert_slice(collection, &idx.name, &key, entity_id)
                            .map_err(|err| err.to_string())?;
                    }
                    IndexMethodKind::Bitmap => {
                        let key = value_to_bytes_cow(value.as_ref(), &mut stack);
                        self.bitmap
                            .insert(collection, col, entity_id, &key)
                            .map_err(|err| err.to_string())?;
                    }
                    IndexMethodKind::BTree => {
                        if !self.sorted.has_index(collection, col) {
                            return Err(format!(
                                "sorted index for collection '{collection}' column '{col}' was not found"
                            ));
                        }
                        self.sorted
                            .insert_one(collection, col, value.as_ref(), entity_id);
                        let key = value_to_bytes_cow(value.as_ref(), &mut stack);
                        let mut name_buf = [0u8; 128];
                        let pocket = hash_pocket_name_cow(&idx.name, &mut name_buf);
                        self.hash
                            .insert_slice(collection, &pocket, &key, entity_id)
                            .map_err(|err| err.to_string())?;
                    }
                    IndexMethodKind::H3 { resolution } => {
                        if !self.sorted.has_index(collection, col) {
                            return Err(format!(
                                "sorted index for collection '{collection}' column '{col}' was not found"
                            ));
                        }
                        if let Some(cell) = h3_cell_value(value.as_ref(), resolution) {
                            self.sorted.insert_one(collection, col, &cell, entity_id);
                        }
                    }
                }
            }
        }
        Ok(())
    }

    /// Mirror of `index_entity_insert` for the delete path. Removes the
    /// row from every secondary index registered on its collection. Index
    /// misses are tolerated (index may have been dropped between fetch
    /// and delete) — only structural errors propagate.
    pub fn index_entity_delete(
        &self,
        collection: &str,
        entity_id: EntityId,
        fields: &[(String, Value)],
    ) -> Result<(), String> {
        let fields = self.bound_fields(collection, fields);
        let fields = fields.as_ref();
        self.paged_btree_overlay_delete(collection, entity_id, fields)?;
        self.hash
            .paged_overlay_delete(collection, entity_id, fields);
        self.hash.note_paged_retired(collection, entity_id);
        let registry = self.registry.read();
        for idx in registry.values() {
            if idx.collection != collection || self.index_is_paged(idx) {
                continue;
            }

            // Composite BTree — drop the entry under the old tuple, if
            // present. Swap with None-fields on the update side flushes
            // it out cleanly.
            let composite_btree =
                matches!(idx.method, IndexMethodKind::BTree) && idx.columns.len() > 1;
            if composite_btree {
                self.sorted.composite_entity_update(
                    collection,
                    &idx.columns,
                    entity_id,
                    fields,
                    &[],
                );
            }

            // Composite HASH / UNIQUE BTREE: drop the entry under the full
            // tuple key. Missing index on delete is non-fatal.
            if let Some(pocket) = idx.composite_key_pocket() {
                if let Some(key) = hash_index_key(&idx.columns, fields) {
                    let _ = self.hash.remove(collection, &pocket, &key, entity_id);
                }
                continue;
            }
            if composite_btree {
                continue;
            }

            let col = idx.columns.first().map(|s| s.as_str()).unwrap_or("");
            if let Some(value) = index_field_value(fields, col) {
                let mut stack = [0u8; 16];
                match idx.method {
                    IndexMethodKind::Cron => {
                        self.update_cron_postings(idx, entity_id, value.as_ref(), false)?
                    }
                    IndexMethodKind::Hash => {
                        // Missing index on delete is non-fatal.
                        let key = value_to_bytes_cow(value.as_ref(), &mut stack);
                        let _ = self.hash.remove(collection, &idx.name, &key, entity_id);
                    }
                    IndexMethodKind::Bitmap => {
                        let _ = self.bitmap.remove(collection, col, entity_id);
                    }
                    IndexMethodKind::BTree => {
                        self.sorted
                            .delete_one(collection, col, value.as_ref(), entity_id);
                        let key = value_to_bytes_cow(value.as_ref(), &mut stack);
                        let mut name_buf = [0u8; 128];
                        let pocket = hash_pocket_name_cow(&idx.name, &mut name_buf);
                        let _ = self.hash.remove(collection, &pocket, &key, entity_id);
                    }
                    IndexMethodKind::H3 { resolution } => {
                        if let Some(cell) = h3_cell_value(value.as_ref(), resolution) {
                            self.sorted.delete_one(collection, col, &cell, entity_id);
                        }
                    }
                }
            }
        }
        Ok(())
    }

    /// Apply an update to every secondary index registered on the
    /// collection. For each indexed column, if the value changed, deletes
    /// the entry under the old key and inserts under the new key. Columns
    /// that are absent from `new_fields` (typed as set-to-NULL) are
    /// removed from the index. New indexed columns appearing only in
    /// `new_fields` get inserted.
    pub fn index_entity_update(
        &self,
        collection: &str,
        entity_id: EntityId,
        old_fields: &[(String, Value)],
        new_fields: &[(String, Value)],
    ) -> Result<(), String> {
        let old_fields = self.bound_fields(collection, old_fields);
        let old_fields = old_fields.as_ref();
        let new_fields = self.bound_fields(collection, new_fields);
        let new_fields = new_fields.as_ref();
        self.paged_btree_overlay_update(collection, entity_id, old_fields, new_fields)?;
        self.hash
            .paged_overlay_update(collection, entity_id, old_fields, new_fields);
        // Snapshot the indexed columns once to avoid holding the registry
        // lock across delete/insert sub-calls (those re-acquire it).
        // Also include parent path segments (e.g. "body" for "body.service.tier")
        // so that a changed top-level "body" field triggers re-indexing for
        // nested path indexes.
        let indexed_cols: std::collections::HashSet<String> = {
            let registry = self.registry.read();
            let mut cols = std::collections::HashSet::new();
            for idx in registry.values().filter(|idx| idx.collection == collection) {
                for col in &idx.columns {
                    cols.insert(col.clone());
                    if col.contains('.') {
                        let mut prefix = String::new();
                        for segment in col.split('.') {
                            if !prefix.is_empty() {
                                cols.insert(prefix.clone());
                                prefix.push('.');
                            }
                            prefix.push_str(segment);
                        }
                    }
                }
            }
            cols
        };
        if indexed_cols.is_empty() {
            return Ok(());
        }

        // Composite HASH / UNIQUE BTREE keys span several columns, which the
        // per-column delete/insert below cannot rebuild (each call carries a
        // single field), so re-key those indexes here from the full old/new rows.
        let composite_pockets: Vec<(RegisteredIndex, String)> = self
            .registry
            .read()
            .values()
            .filter(|idx| idx.collection == collection)
            .filter_map(|idx| {
                let pocket = idx.composite_key_pocket()?.into_owned();
                Some((idx.clone(), pocket))
            })
            .collect();
        for (idx, pocket) in &composite_pockets {
            let old_key = hash_index_key(&idx.columns, old_fields);
            let new_key = hash_index_key(&idx.columns, new_fields);
            if old_key == new_key {
                continue;
            }
            if let Some(key) = old_key {
                let _ = self.hash.remove(collection, pocket, &key, entity_id);
            }
            if let Some(key) = new_key {
                self.hash
                    .insert(collection, pocket, key, entity_id)
                    .map_err(|err| err.to_string())?;
            }
        }

        // Compute the full damage-vector once, then filter to the
        // indexed columns (or their parent path segments). Drops the
        // previous O(indexed × old.len) pairwise scan to a single pass.
        let damage = crate::application::entity::row_damage_vector(old_fields, new_fields);

        for (col, old_value, new_value) in &damage.changed {
            if !indexed_cols.contains(col) {
                continue;
            }
            self.index_entity_delete(collection, entity_id, &[(col.clone(), old_value.clone())])?;
            self.index_entity_insert(collection, entity_id, &[(col.clone(), new_value.clone())])?;
        }
        for (col, old_value) in &damage.removed {
            if !indexed_cols.contains(col) {
                continue;
            }
            self.index_entity_delete(collection, entity_id, &[(col.clone(), old_value.clone())])?;
        }
        for (col, new_value) in &damage.added {
            if !indexed_cols.contains(col) {
                continue;
            }
            self.index_entity_insert(collection, entity_id, &[(col.clone(), new_value.clone())])?;
        }

        // Single-source documents: an index on a promoted field (`score` or a
        // dotted `body.score`) is backed by the body, not a stored column, so
        // the field-name damage vector above never sees it change — it only
        // sees `body` change. Re-evaluate every such index column directly from
        // the old/new body. No-op for non-document collections, where these
        // columns resolve to nothing in both snapshots.
        for col in &indexed_cols {
            if old_fields.iter().any(|(f, _)| f == col) || new_fields.iter().any(|(f, _)| f == col)
            {
                // A real stored column — already handled by the damage loop.
                continue;
            }
            let old_value = index_field_value(old_fields, col);
            let new_value = index_field_value(new_fields, col);
            match (old_value, new_value) {
                (Some(old), Some(new)) => {
                    if old.as_ref() != new.as_ref() {
                        self.index_entity_delete(
                            collection,
                            entity_id,
                            &[(col.clone(), old.into_owned())],
                        )?;
                        self.index_entity_insert(
                            collection,
                            entity_id,
                            &[(col.clone(), new.into_owned())],
                        )?;
                    }
                }
                (Some(old), None) => {
                    self.index_entity_delete(
                        collection,
                        entity_id,
                        &[(col.clone(), old.into_owned())],
                    )?;
                }
                (None, Some(new)) => {
                    self.index_entity_insert(
                        collection,
                        entity_id,
                        &[(col.clone(), new.into_owned())],
                    )?;
                }
                (None, None) => {}
            }
        }
        Ok(())
    }
}

impl Default for IndexStore {
    fn default() -> Self {
        Self::new()
    }
}

impl IndexStore {
    /// Resolve the value an index on `column` would store for a row, including a
    /// bare/dotted document field offset-read from the `body` container when the
    /// column is no longer a materialised field (single source of truth).
    ///
    /// Used by the update path to rebuild old/new index keys for body-derived
    /// columns, which the field-name damage vector cannot see change on its own.
    pub fn resolve_index_field_value(
        &self,
        fields: &[(String, Value)],
        column: &str,
    ) -> Option<Value> {
        index_field_value(fields, column).map(Cow::into_owned)
    }

    /// Fold body-derived index columns into a row's field snapshot.
    ///
    /// Single-source documents keep promoted index columns (e.g. `score`) in
    /// the `body` container, not as stored fields, so secondary-index
    /// maintenance must surface their values as ordinary columns — otherwise
    /// the diff between the old and new snapshots never sees a body-only change.
    /// For each indexed column absent from `fields`, resolve it from the body
    /// and append it; ordinary stored columns are returned untouched.
    pub fn augment_body_derived_index_fields(
        &self,
        fields: &[(String, Value)],
        indexed_cols: &std::collections::HashSet<String>,
    ) -> Vec<(String, Value)> {
        let mut out = fields.to_vec();
        for col in indexed_cols {
            if out.iter().any(|(existing, _)| existing == col) {
                continue;
            }
            if let Some(value) = self.resolve_index_field_value(fields, col) {
                out.push((col.clone(), value));
            }
        }
        out
    }
}

pub(crate) fn index_field_value<'a>(
    fields: &'a [(String, Value)],
    column: &str,
) -> Option<Cow<'a, Value>> {
    index_field_value_from(column, |name| {
        fields
            .iter()
            .find(|(field, _)| field == name)
            .map(|(_, value)| value)
    })
}

pub(crate) fn index_field_value_from<'a>(
    column: &str,
    mut field_value: impl FnMut(&str) -> Option<&'a Value>,
) -> Option<Cow<'a, Value>> {
    if let Some(Value::Json(bytes)) = field_value("body") {
        // Single-source document: an index on a bare or dotted document field
        // (`score`, `location.gps`) is backed by the body, not a stored column.
        // The ROOT segment must be offset-read from the binary `body`
        // container (`read_body_field` is the binary-container-aware,
        // storage-typed read); the generic document-path resolver does not
        // decode binary containers, so resolving the whole path against the
        // raw `body` value silently yields nothing and builds an empty
        // index. Descend into nested structure only AFTER the offset-read.
        let segments = super::join_filter::parse_runtime_document_path(column);
        if let Some((root, tail)) = segments.split_first() {
            let root_value = crate::document_body::read_body_field(bytes, root).or_else(|| {
                crate::json::from_slice::<crate::json::Value>(bytes)
                    .ok()?
                    .as_object()?
                    .get(root)
                    .and_then(|value| crate::application::entity::json_to_storage_value(value).ok())
            });
            if let Some(root_value) = root_value {
                if tail.is_empty() {
                    return Some(Cow::Owned(root_value));
                }
                if let Some(value) =
                    super::join_filter::resolve_runtime_document_path_from_value(&root_value, tail)
                {
                    return Some(Cow::Owned(value));
                }
            }
        }
    }
    if let Some(value) = field_value(column) {
        return Some(Cow::Borrowed(value));
    }
    if !column.contains('.') {
        return None;
    }

    let segments = super::join_filter::parse_runtime_document_path(column);
    let (root, tail) = segments.split_first()?;
    if tail.is_empty() {
        return None;
    }
    let root_value = field_value(root)?;
    super::join_filter::resolve_runtime_document_path_from_value(root_value, tail).map(Cow::Owned)
}

fn derive_index_entities_for_column(
    entities: &[(EntityId, Vec<(String, Value)>)],
    column: &str,
) -> Vec<(EntityId, Vec<(String, Value)>)> {
    entities
        .iter()
        .filter_map(|(entity_id, fields)| {
            index_field_value(fields, column)
                .map(|value| (*entity_id, vec![(column.to_string(), value.into_owned())]))
        })
        .collect()
}

/// Encode a geo column value to its H3 cell-id at `resolution`, wrapped
/// as a `Value::UnsignedInteger` so it stores and range-scans through the
/// ordinary sorted-index machinery. Mirrors the `H3_INDEX` RQL scalar
/// (slice 1), which also yields an `UnsignedInteger`, so the index key
/// family matches the query side.
///
/// Returns `None` when the value is not a recognized geo value, or when the
/// coordinate fails to encode (`lat_lng_to_cell` returns the `0`
/// sentinel) — those rows are simply absent from the index, exactly as
/// an `Unsupported` value is absent from a BTree index.
fn h3_cell_value(value: &Value, resolution: u8) -> Option<Value> {
    let (lat, lon) = crate::geo::recognize_geo_value(value)?;
    let cell = crate::geo::h3::lat_lng_to_cell(lat, lon, resolution);
    if cell == 0 {
        return None;
    }
    Some(Value::UnsignedInteger(cell))
}

/// Build the `(entity, [(column, cell-id)])` rows for an H3 index from a
/// collection's existing entities: resolve each row's geo column, encode
/// it to its cell-id, and skip rows whose column is absent or not a geo
/// point. The resulting rows feed `SortedIndexManager::build_index`
/// unchanged.
fn derive_h3_cell_entities(
    entities: &[(EntityId, Vec<(String, Value)>)],
    column: &str,
    resolution: u8,
) -> Vec<(EntityId, Vec<(String, Value)>)> {
    entities
        .iter()
        .filter_map(|(entity_id, fields)| {
            let value = index_field_value(fields, column)?;
            let cell = h3_cell_value(value.as_ref(), resolution)?;
            Some((*entity_id, vec![(column.to_string(), cell)]))
        })
        .collect()
}

// Conservative per-key allowance for hash/bitmap map slots, postings and
// bitmap forward/reverse IDs. Canonical sorted keys are added separately.
const INDEX_GROWTH_ENTRY_BYTES: u64 = 96;

fn estimate_index_entry_bytes(value: &Value) -> u64 {
    INDEX_GROWTH_ENTRY_BYTES.saturating_add(value_to_bytes_len(value))
}

fn estimate_registered_index_growth(index: &RegisteredIndex, fields: &[(String, Value)]) -> u64 {
    let canonical_bytes = std::mem::size_of::<CanonicalKey>() as u64;
    if matches!(index.method, IndexMethodKind::BTree | IndexMethodKind::Hash)
        && index.columns.len() > 1
    {
        let growth = index
            .columns
            .iter()
            .try_fold(INDEX_GROWTH_ENTRY_BYTES, |growth, column| {
                let (_, value) = fields.iter().find(|(name, _)| name == column)?;
                Some(
                    growth
                        .saturating_add(canonical_bytes)
                        .saturating_add(value_to_bytes_len(value).max(16)),
                )
            })
            .unwrap_or(0);
        // A UNIQUE composite BTREE owns both sorted tuples and a hash pocket.
        return if matches!(index.method, IndexMethodKind::BTree) && index.unique {
            growth.saturating_mul(2)
        } else {
            growth
        };
    }
    let Some(column) = index.columns.first() else {
        return 0;
    };
    let Some(value) = index_field_value(fields, column) else {
        return 0;
    };
    match index.method {
        IndexMethodKind::Cron => CronIndex::growth(value.as_ref()),
        // H3 stores a fixed-width canonical cell, not the source geometry.
        IndexMethodKind::H3 { .. } => INDEX_GROWTH_ENTRY_BYTES
            .saturating_add(canonical_bytes)
            .saturating_add(16),
        IndexMethodKind::Hash | IndexMethodKind::Bitmap => {
            estimate_index_entry_bytes(value.as_ref())
        }
        IndexMethodKind::BTree => {
            // Single-column BTree maintains both a sorted key and equality hash.
            let key_bytes = value_to_bytes_len(value.as_ref());
            INDEX_GROWTH_ENTRY_BYTES
                .saturating_add(key_bytes)
                .saturating_add(INDEX_GROWTH_ENTRY_BYTES)
                .saturating_add(canonical_bytes)
                .saturating_add(key_bytes.max(16))
        }
    }
}

/// Size the existing hash-key encoding without materializing a second buffer.
/// Debug-encoded values can be much larger than their underlying payload.
fn value_to_bytes_len(value: &Value) -> u64 {
    match value {
        Value::Text(text) => text.len() as u64,
        Value::Uuid(_) => 16,
        Value::Integer(_) | Value::BigInt(_) | Value::UnsignedInteger(_) | Value::Float(_) => 8,
        Value::Boolean(_) => 1,
        _ => {
            struct ByteCount(u64);
            impl std::fmt::Write for ByteCount {
                fn write_str(&mut self, text: &str) -> std::fmt::Result {
                    self.0 = self.0.saturating_add(text.len() as u64);
                    Ok(())
                }
            }
            let mut count = ByteCount(0);
            std::fmt::Write::write_fmt(&mut count, format_args!("{value:?}"))
                .expect("invariant: counting formatted bytes cannot fail");
            count.0
        }
    }
}

/// Physical HASH key of `fields` for an index over `columns`, or `None` when
/// the row has no entry in that index.
///
/// A single-column index uses the value bytes directly, including explicit NULL. A composite index keys on **every** column: each
/// column's bytes are length-prefixed, so distinct tuples cannot collide
/// (`('ab','c')` vs `('a','bc')`), and a row with an absent or NULL column has
/// no key, because a NULL never equals anything and so cannot conflict.
pub(crate) fn hash_index_key(columns: &[String], fields: &[(String, Value)]) -> Option<Vec<u8>> {
    match columns {
        [] => None,
        [column] => index_field_value(fields, column).map(|value| value_to_bytes(value.as_ref())),
        _ => {
            let mut key = Vec::new();
            for column in columns {
                let value = index_field_value(fields, column)?;
                if matches!(value.as_ref(), Value::Null) {
                    return None;
                }
                let bytes = value_to_bytes(value.as_ref());
                key.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
                key.extend_from_slice(&bytes);
            }
            Some(key)
        }
    }
}

/// Bound composite/debug key expansion before materializing the canonical key.
/// A small source row may name the same large value in many indexed columns.
#[cfg(test)]
pub(crate) fn bounded_hash_index_key(
    columns: &[String],
    fields: &[(String, Value)],
    bytes_max: usize,
) -> Result<Option<Vec<u8>>, crate::storage::StoreError> {
    bounded_hash_index_key_from(columns, bytes_max, |column| {
        index_field_value(fields, column)
    })
}

pub(crate) fn bounded_hash_index_key_from<'a>(
    columns: &[String],
    bytes_max: usize,
    mut value_for: impl FnMut(&str) -> Option<Cow<'a, Value>>,
) -> Result<Option<Vec<u8>>, crate::storage::StoreError> {
    if columns.is_empty() {
        return Ok(None);
    }
    let composite = columns.len() > 1;
    let mut bytes = 0u64;
    let mut key = Vec::new();
    for column in columns {
        let Some(value) = value_for(column) else {
            return Ok(None);
        };
        if composite && matches!(value.as_ref(), Value::Null) {
            return Ok(None);
        }
        let component = value_to_bytes_len(value.as_ref());
        if composite && component > u32::MAX as u64 {
            return Err(crate::storage::StoreError::Serialization(
                "HASH component exceeds its canonical length prefix".into(),
            ));
        }
        bytes = bytes
            .saturating_add(component)
            .saturating_add(if composite { 4 } else { 0 });
        if bytes > bytes_max as u64 {
            return Err(crate::storage::StoreError::ReadLimitExceeded {
                required_bytes: usize::try_from(bytes).unwrap_or(usize::MAX),
                limit_bytes: bytes_max,
            });
        }
        let component = value_to_bytes(value.as_ref());
        if composite {
            key.extend_from_slice(&(component.len() as u32).to_le_bytes());
        }
        key.extend_from_slice(&component);
    }
    Ok(Some(key))
}

/// Key a standalone UNIQUE index reserves for `fields`, or `None` when the row
/// reserves nothing. Same bytes as [`hash_index_key`], except that a NULL
/// single column reserves no key either: a NULL never equals another NULL, as
/// in a composite key and in a declared UNIQUE constraint.
pub(crate) fn unique_index_key(columns: &[String], fields: &[(String, Value)]) -> Option<Vec<u8>> {
    if let [column] = columns {
        if matches!(
            index_field_value(fields, column).as_deref(),
            Some(Value::Null)
        ) {
            return None;
        }
    }
    hash_index_key(columns, fields)
}

/// The first row among `rows` that reserves the same unique key as an earlier
/// one, as `(earlier, later)`. Used to refuse `CREATE UNIQUE INDEX` over
/// existing duplicates.
pub(crate) fn first_duplicate_unique_key(
    columns: &[String],
    rows: &[(EntityId, Vec<(String, Value)>)],
) -> Option<(EntityId, EntityId)> {
    let mut seen = std::collections::HashMap::with_capacity(rows.len());
    for (entity_id, fields) in rows {
        let Some(key) = unique_index_key(columns, fields) else {
            continue;
        };
        if let Some(earlier) = seen.insert(key, *entity_id) {
            return Some((earlier, *entity_id));
        }
    }
    None
}

fn is_enforced_unique(collection: &str, index: &RegisteredIndex) -> bool {
    index.collection == collection
        && index.unique
        && matches!(index.method, IndexMethodKind::Hash | IndexMethodKind::BTree)
}

pub(super) fn declared_uuid_columns(
    db: &crate::storage::RedDB,
    table: &str,
) -> std::sync::Arc<[String]> {
    db.collection_contract_arc(table)
        .iter()
        .filter(|c| c.declared_model == crate::catalog::CollectionModel::Table)
        .flat_map(|c| &c.declared_columns)
        .filter(|c| {
            reddb_types::knowledge::resolve_type_name(&c.data_type)
                == Some(reddb_types::DataType::Uuid)
        })
        .map(|c| c.name.clone())
        .collect()
}

/// Older engines could store SQL UUIDs as text. Project them without changing the source row.
pub(super) fn legacy_index_uuid(names: &[String], column: &str, value: &Value) -> Option<Value> {
    let Value::Text(text) = value else {
        return None;
    };
    if !names.iter().any(|name| name == column) {
        return None;
    }
    reddb_types::coerce::coerce(text, reddb_types::DataType::Uuid, None).ok()
}

pub(crate) fn hash_pocket_name_cow<'a>(
    name: &str,
    stack: &'a mut [u8; 128],
) -> std::borrow::Cow<'a, str> {
    const SUFFIX: &[u8] = b"_hash";
    let total = name.len() + SUFFIX.len();
    if total <= stack.len() {
        stack[..name.len()].copy_from_slice(name.as_bytes());
        stack[name.len()..total].copy_from_slice(SUFFIX);
        // Safe: both `name` (valid UTF-8) and `"_hash"` (ASCII) are valid UTF-8.
        let s = std::str::from_utf8(&stack[..total]).expect("valid utf8");
        std::borrow::Cow::Borrowed(s)
    } else {
        std::borrow::Cow::Owned(format!("{name}_hash"))
    }
}

pub(crate) fn value_to_bytes_cow<'a>(
    value: &'a Value,
    stack: &'a mut [u8; 16],
) -> std::borrow::Cow<'a, [u8]> {
    match value {
        Value::Text(s) => std::borrow::Cow::Borrowed(s.as_bytes()),
        Value::Uuid(bytes) => std::borrow::Cow::Borrowed(bytes.as_slice()),
        Value::Integer(n) | Value::BigInt(n) => {
            stack[..8].copy_from_slice(&n.to_le_bytes());
            std::borrow::Cow::Borrowed(&stack[..8])
        }
        Value::UnsignedInteger(n) => {
            stack[..8].copy_from_slice(&n.to_le_bytes());
            std::borrow::Cow::Borrowed(&stack[..8])
        }
        Value::Float(n) => {
            stack[..8].copy_from_slice(&n.to_le_bytes());
            std::borrow::Cow::Borrowed(&stack[..8])
        }
        Value::Boolean(b) => {
            stack[0] = *b as u8;
            std::borrow::Cow::Borrowed(&stack[..1])
        }
        _ => std::borrow::Cow::Owned(format!("{:?}", value).into_bytes()),
    }
}

pub(crate) fn value_to_bytes(value: &Value) -> Vec<u8> {
    match value {
        Value::Text(s) => s.as_bytes().to_vec(),
        Value::Uuid(bytes) => bytes.to_vec(),
        Value::Integer(n) | Value::BigInt(n) => n.to_le_bytes().to_vec(),
        Value::UnsignedInteger(n) => n.to_le_bytes().to_vec(),
        Value::Float(n) => n.to_le_bytes().to_vec(),
        Value::Boolean(b) => vec![*b as u8],
        _ => format!("{:?}", value).into_bytes(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(pairs: &[(&str, Value)]) -> Vec<(String, Value)> {
        pairs
            .iter()
            .map(|(n, v)| ((*n).to_string(), v.clone()))
            .collect()
    }

    fn cols(names: &[&str]) -> Vec<String> {
        names.iter().map(|s| (*s).to_string()).collect()
    }

    fn skey(value: &Value) -> CanonicalKey {
        value_to_sorted_key(value).unwrap()
    }

    fn ids(values: &[EntityId]) -> Vec<u64> {
        values.iter().map(|id| id.raw()).collect()
    }

    fn register_only(
        store: &IndexStore,
        name: &str,
        coll: &str,
        columns: &[&str],
        method: IndexMethodKind,
        unique: bool,
    ) {
        store.register(RegisteredIndex {
            name: name.into(),
            collection: coll.into(),
            columns: cols(columns),
            method,
            unique,
        });
    }

    fn add_index(
        store: &IndexStore,
        name: &str,
        coll: &str,
        columns: &[&str],
        method: IndexMethodKind,
        unique: bool,
    ) {
        let c = cols(columns);
        store
            .create_index(name, coll, &c, method, unique, &[])
            .expect("create index");
        store.register(RegisteredIndex {
            name: name.into(),
            collection: coll.into(),
            columns: c,
            method,
            unique,
        });
    }

    fn provision_hash_index(store: &IndexStore) {
        add_index(
            store,
            "idx_email",
            "users",
            &["email"],
            IndexMethodKind::Hash,
            false,
        );
    }

    #[test]
    fn hash_index_key_single_column_keeps_the_historical_encoding() {
        let c = cols(&["id"]);
        assert_eq!(
            hash_index_key(&c, &row(&[("id", Value::Integer(7))])),
            Some(7i64.to_le_bytes().to_vec())
        );
        assert_eq!(
            hash_index_key(&c, &row(&[("name", Value::text("x"))])),
            None
        );
        assert!(hash_index_key(&c, &row(&[("id", Value::Null)])).is_some());
    }

    #[test]
    fn hash_index_key_composite_covers_every_column_and_cannot_collide() {
        let c = cols(&["a", "b"]);
        let key = |a: &str, b: &str| {
            hash_index_key(&c, &row(&[("a", Value::text(a)), ("b", Value::text(b))])).expect("key")
        };
        assert_ne!(key("x", "1"), key("x", "2"));
        assert_ne!(key("ab", "c"), key("a", "bc"));
        assert_eq!(key("x", "1"), key("x", "1"));
    }

    #[test]
    fn hash_index_key_composite_has_no_key_for_null_or_absent_columns() {
        let c = cols(&["a", "b"]);
        assert_eq!(
            hash_index_key(&c, &row(&[("a", Value::text("x")), ("b", Value::Null)])),
            None
        );
        assert_eq!(hash_index_key(&c, &row(&[("a", Value::text("x"))])), None);
    }

    #[test]
    fn unique_index_key_never_reserves_a_null_column() {
        let single = cols(&["id"]);
        assert_eq!(
            unique_index_key(&single, &row(&[("id", Value::Null)])),
            None
        );
        let r7 = row(&[("id", Value::Integer(7))]);
        assert_eq!(unique_index_key(&single, &r7), hash_index_key(&single, &r7));
        let comp = cols(&["a", "b"]);
        let full = row(&[("a", Value::text("x")), ("b", Value::text("1"))]);
        assert_eq!(unique_index_key(&comp, &full), hash_index_key(&comp, &full));
    }

    #[test]
    fn first_duplicate_unique_key_reports_the_colliding_pair_and_skips_nulls() {
        let single = cols(&["id"]);
        let rows = vec![
            (EntityId::new(1), row(&[("id", Value::Null)])),
            (EntityId::new(2), row(&[("id", Value::Null)])),
            (EntityId::new(3), row(&[("id", Value::Integer(5))])),
            (EntityId::new(4), row(&[("id", Value::Integer(6))])),
            (EntityId::new(5), row(&[("id", Value::Integer(5))])),
        ];
        assert_eq!(
            first_duplicate_unique_key(&single, &rows),
            Some((EntityId::new(3), EntityId::new(5)))
        );
        assert_eq!(first_duplicate_unique_key(&single, &rows[..2]), None);
        let tuples = vec![
            (
                EntityId::new(1),
                row(&[("a", Value::text("x")), ("b", Value::text("1"))]),
            ),
            (
                EntityId::new(2),
                row(&[("a", Value::text("x")), ("b", Value::text("2"))]),
            ),
        ];
        assert_eq!(
            first_duplicate_unique_key(&cols(&["a", "b"]), &tuples),
            None
        );
    }

    #[test]
    fn rebuilding_a_unique_btree_index_over_existing_duplicates_never_refuses() {
        for columns in [cols(&["id"]), cols(&["id", "grp"])] {
            let store = IndexStore::new();
            let rows = vec![
                (
                    EntityId::new(1),
                    row(&[("id", Value::Integer(1)), ("grp", Value::text("g"))]),
                ),
                (
                    EntityId::new(2),
                    row(&[("id", Value::Integer(1)), ("grp", Value::text("g"))]),
                ),
            ];
            store
                .create_index("dup", "rows", &columns, IndexMethodKind::BTree, true, &rows)
                .expect("rebuild");
            let key = hash_index_key(&columns, &rows[0].1).expect("key");
            assert_eq!(
                store
                    .hash_lookup("rows", "dup_hash", &key)
                    .expect("pocket")
                    .len(),
                2
            );
        }
    }

    #[test]
    fn composite_unique_btree_pocket_follows_insert_update_delete_and_drop() {
        let store = IndexStore::new();
        let c = cols(&["a", "b"]);
        add_index(
            &store,
            "ab",
            "rows",
            &["a", "b"],
            IndexMethodKind::BTree,
            true,
        );
        let old = row(&[("a", Value::text("x")), ("b", Value::text("1"))]);
        let new = row(&[("a", Value::text("x")), ("b", Value::text("2"))]);
        let (ok, nk) = (
            hash_index_key(&c, &old).unwrap(),
            hash_index_key(&c, &new).unwrap(),
        );
        let id = EntityId::new(7);
        let lookup = |k: &[u8]| store.hash_lookup("rows", "ab_hash", k).expect("pocket");
        store.index_entity_insert("rows", id, &old).expect("insert");
        assert_eq!(lookup(&ok), vec![id]);
        store
            .index_entity_update("rows", id, &old, &new)
            .expect("update");
        assert!(lookup(&ok).is_empty());
        assert_eq!(lookup(&nk), vec![id]);
        store.index_entity_delete("rows", id, &new).expect("delete");
        assert!(lookup(&nk).is_empty());
        assert!(store.drop_index("ab", "rows"));
        assert!(store.hash_lookup("rows", "ab_hash", &nk).is_err());
    }

    #[test]
    fn composite_hash_index_is_rekeyed_from_the_full_rows_on_update_and_delete() {
        let store = IndexStore::new();
        let c = cols(&["a", "b"]);
        add_index(
            &store,
            "ab",
            "rows",
            &["a", "b"],
            IndexMethodKind::Hash,
            false,
        );
        let old = row(&[("a", Value::text("x")), ("b", Value::text("1"))]);
        let new = row(&[("a", Value::text("x")), ("b", Value::text("2"))]);
        let key = |f: &[(String, Value)]| hash_index_key(&c, f).unwrap();
        let id = EntityId::new(1);
        store.index_entity_insert("rows", id, &old).expect("insert");
        assert_eq!(
            store.hash_lookup("rows", "ab", &key(&old)).unwrap(),
            vec![id]
        );
        store
            .index_entity_update("rows", id, &old, &new)
            .expect("update");
        assert!(store
            .hash_lookup("rows", "ab", &key(&old))
            .unwrap()
            .is_empty());
        assert_eq!(
            store.hash_lookup("rows", "ab", &key(&new)).unwrap(),
            vec![id]
        );
        store.index_entity_delete("rows", id, &new).expect("delete");
        assert!(store
            .hash_lookup("rows", "ab", &key(&new))
            .unwrap()
            .is_empty());
    }

    #[test]
    fn row_index_single_insert_updates_each_composite_once() {
        let store = IndexStore::new();
        add_index(
            &store,
            "first",
            "rows",
            &["a", "b"],
            IndexMethodKind::BTree,
            false,
        );
        add_index(
            &store,
            "second",
            "rows",
            &["b", "a"],
            IndexMethodKind::BTree,
            false,
        );
        store
            .index_entity_insert(
                "rows",
                EntityId::new(1),
                &row(&[("a", Value::Integer(10)), ("b", Value::Integer(20))]),
            )
            .expect("insert");
        for index in store.list_indices("rows") {
            assert_eq!(store.entries_indexed(&index), Some(1));
        }
    }

    #[test]
    fn row_index_estimates_cover_resident_growth_for_single_and_batch_writes() {
        for batch_size in [1, 16] {
            for (method, c) in [
                (IndexMethodKind::Hash, &["a"][..]),
                (IndexMethodKind::Bitmap, &["a"][..]),
                (IndexMethodKind::BTree, &["a"][..]),
                (IndexMethodKind::BTree, &["a", "b"][..]),
                (IndexMethodKind::H3 { resolution: 9 }, &["geo"][..]),
            ] {
                let store = IndexStore::new();
                for name in ["first", "second"] {
                    add_index(&store, name, "rows", c, method, false);
                }
                let rows: Vec<_> = (1..=batch_size)
                    .map(|id| {
                        (
                            EntityId::new(id),
                            row(&[
                                ("a", Value::text(format!("{id}-{}", "x".repeat(1024)))),
                                ("b", Value::Integer(id as i64)),
                                ("geo", Value::GeoPoint(23_000_000, -46_000_000)),
                            ]),
                        )
                    })
                    .collect();
                let est = store.estimate_insert_growth(
                    "rows",
                    rows.iter().map(|(_, f)| f.as_slice()),
                    false,
                );
                let before = store.memory_bytes();
                if batch_size == 1 {
                    store
                        .index_entity_insert("rows", rows[0].0, &rows[0].1)
                        .expect("single");
                } else {
                    store
                        .index_entity_insert_batch("rows", &rows)
                        .expect("batch");
                }
                let growth = store.memory_bytes() - before;
                assert!(
                    growth > 0 && est >= growth,
                    "{method:?}: est={est} growth={growth}"
                );
            }
        }
    }

    #[test]
    fn hash_lookup_selection_preserves_method_aware_index_discovery() {
        let store = IndexStore::new();
        for (coll, method) in [
            ("hash", IndexMethodKind::Hash),
            ("btree", IndexMethodKind::BTree),
            ("bitmap", IndexMethodKind::Bitmap),
            ("h3", IndexMethodKind::H3 { resolution: 9 }),
        ] {
            add_index(&store, "lookup", coll, &["value"], method, false);
            assert_eq!(
                store
                    .find_index_for_column(coll, "value")
                    .expect("general")
                    .method,
                method
            );
            assert_eq!(
                store.find_hash_index_for_column(coll, "value").is_some(),
                matches!(method, IndexMethodKind::Hash | IndexMethodKind::BTree)
            );
        }
        add_index(
            &store,
            "other_hash",
            "bitmap",
            &["value"],
            IndexMethodKind::Hash,
            false,
        );
        assert_eq!(
            store
                .find_hash_index_for_column("bitmap", "value")
                .expect("hash")
                .name,
            "other_hash"
        );
    }

    #[test]
    fn composite_unique_backfill_estimate_covers_sorted_and_hash_backing() {
        let store = IndexStore::new();
        add_index(
            &store,
            "unique_tuple",
            "rows",
            &["a", "b"],
            IndexMethodKind::BTree,
            true,
        );
        let fields = row(&[
            ("a", Value::text("a".repeat(2048))),
            ("b", Value::text("b".repeat(2048))),
        ]);
        let before = store.memory_bytes();
        let est = store.estimate_insert_growth("rows", std::iter::once(fields.as_slice()), false);
        store
            .index_entity_insert("rows", EntityId::new(1), &fields)
            .expect("backfill");
        let actual = store.memory_bytes() - before;
        assert!(est >= actual, "estimated {est}, resident growth {actual}");
    }

    #[test]
    fn row_index_auto_estimate_includes_header_and_stops_after_registration() {
        let store = IndexStore::new();
        let fields = row(&[("id", Value::Integer(1))]);
        let rows = std::iter::once(fields.as_slice());
        assert_eq!(store.estimate_insert_growth("rows", rows.clone(), false), 0);
        let est = store.estimate_insert_growth("rows", rows.clone(), true);
        add_index(
            &store,
            "idx_id",
            "rows",
            &["id"],
            IndexMethodKind::Hash,
            false,
        );
        store
            .index_entity_insert("rows", EntityId::new(1), &fields)
            .expect("single");
        assert!(est >= store.memory_bytes());
        assert_eq!(
            store.estimate_insert_growth("rows", rows.clone(), true),
            store.estimate_insert_growth("rows", rows, false)
        );
        assert_eq!(
            store.estimate_insert_growth("rows", std::iter::once([].as_slice()), true),
            0
        );
    }

    #[test]
    fn row_index_key_size_matches_the_existing_encoding() {
        let uuid = Value::Uuid([0xaa; 16]);
        assert_eq!(value_to_bytes(&uuid), [0xaa; 16]);
        for v in [
            uuid,
            Value::Null,
            Value::Integer(-7),
            Value::UnsignedInteger(u64::MAX),
            Value::Float(1.25),
            Value::Boolean(true),
            Value::text("ação\n\""),
            Value::Blob(vec![0, 127, 255]),
            Value::RowRef("rows".into(), 42),
            Value::Array(vec![Value::text("nested"), Value::Integer(3)]),
        ] {
            assert_eq!(value_to_bytes_len(&v), value_to_bytes(&v).len() as u64);
        }
    }

    fn assert_memory_accounting(mgr: &SortedIndexManager) {
        let single: usize = mgr
            .indices
            .read()
            .values()
            .map(|idx| {
                std::mem::size_of::<SortedColumnIndex>()
                    + idx
                        .entries
                        .iter()
                        .map(|(k, ids)| btree_entry_bytes(std::iter::once(k), ids.len()))
                        .sum::<usize>()
            })
            .sum();
        let composite: usize = mgr
            .composite
            .read()
            .values()
            .map(|idx| {
                let eb = match &idx.entries {
                    CompositeEntries::Empty => 0,
                    CompositeEntries::PairScalar { map, .. } => map
                        .values()
                        .map(|ids| {
                            PAIR_SCALAR_ENTRY_BYTES + ids.len() * std::mem::size_of::<EntityId>()
                        })
                        .sum(),
                    CompositeEntries::Generic(map) => map
                        .iter()
                        .map(|(k, ids)| btree_entry_bytes(k.iter(), ids.len()))
                        .sum(),
                };
                std::mem::size_of::<SortedCompositeIndex>() + eb
            })
            .sum();
        assert_eq!(mgr.memory_bytes(), (single + composite) as u64);
    }

    #[test]
    fn memory_accounting_tracks_sorted_updates_deletes_and_rebuilds() {
        let mgr = SortedIndexManager::new();
        mgr.indices
            .write()
            .insert(("items".into(), "key".into()), SortedColumnIndex::new());
        let c = cols(&["key", "group"]);
        let mut entities = Vec::new();
        for id in 0..128 {
            let v = Value::text(format!("key-{}", id % 13));
            mgr.insert_one("items", "key", &v, EntityId::new(id));
            mgr.insert_one("items", "key", &v, EntityId::new(id));
            entities.push((
                EntityId::new(id),
                vec![("key".into(), v), ("group".into(), Value::Integer(1))],
            ));
            assert_memory_accounting(&mgr);
        }
        mgr.build_composite("items", &c, &entities);
        assert_memory_accounting(&mgr);
        for (id, fields) in &entities {
            mgr.delete_one("items", "key", &fields[0].1, *id);
            mgr.delete_one("items", "key", &fields[0].1, *id);
            let upd = row(&[
                ("key", Value::text("updated")),
                ("group", Value::Integer(2)),
            ]);
            mgr.composite_entity_update("items", &c, *id, fields, &upd);
            assert_memory_accounting(&mgr);
            mgr.composite_entity_update("items", &c, *id, &upd, &[]);
            assert_memory_accounting(&mgr);
        }
        mgr.build_composite("items", &c, &entities);
        assert_memory_accounting(&mgr);
        mgr.composite.write().clear();
        mgr.indices.write().clear();
        assert_eq!(mgr.memory_bytes(), 0);
    }

    #[test]
    fn h3_cell_value_encodes_geopoint_to_unsigned_cell() {
        let paris = Value::GeoPoint(48_856_600, 2_352_200);
        let cell = h3_cell_value(&paris, 9).expect("geopoint");
        assert_eq!(
            cell,
            Value::UnsignedInteger(crate::geo::h3::lat_lng_to_cell(48.8566, 2.3522, 9))
        );
        assert_ne!(cell, Value::UnsignedInteger(0));
        assert_ne!(h3_cell_value(&paris, 12).unwrap(), cell);
    }

    #[test]
    fn h3_cell_value_rejects_non_geopoint() {
        assert!(h3_cell_value(&Value::Integer(5), 9).is_none());
        assert!(h3_cell_value(&Value::text("48.8,2.3"), 9).is_none());
    }

    #[test]
    fn h3_cell_value_uses_shared_geo_recognition_for_json_objects() {
        let expected = Value::UnsignedInteger(crate::geo::h3::lat_lng_to_cell(48.8566, 2.3522, 9));
        for raw in [
            br#"{"latitude":48.8566,"longitude":2.3522}"#.as_slice(),
            br#"{"type":"Point","coordinates":[2.3522,48.8566]}"#.as_slice(),
        ] {
            assert_eq!(
                h3_cell_value(&Value::Json(raw.to_vec()), 9),
                Some(expected.clone())
            );
        }
    }

    #[test]
    fn h3_cell_value_rejects_shared_geo_non_goals() {
        for raw in [
            br#"{"lat":"48.8566","lon":"2.3522"}"#.as_slice(),
            br#"{"type":"Polygon","coordinates":[[2.3522,48.8566]]}"#,
            br#"{"type":"Point","coordinates":[2.3522]}"#,
            br#"{"type":"Point","coordinates":[2.3522,48.8566,0]}"#,
            br#"{"lat":48.8566}"#,
            br#"{"lat":91.0,"lon":2.3522}"#,
            br#"{"type":"Point","coordinates":[2.3522,91.0]}"#,
        ] {
            assert_eq!(h3_cell_value(&Value::Json(raw.to_vec()), 9), None);
        }
    }

    #[test]
    fn derive_h3_cell_entities_skips_missing_and_non_geo_rows() {
        let entities = vec![
            (
                EntityId::new(1),
                row(&[("loc", Value::GeoPoint(48_856_600, 2_352_200))]),
            ),
            (EntityId::new(2), row(&[("id", Value::Integer(2))])),
            (EntityId::new(3), row(&[("loc", Value::Integer(0))])),
        ];
        let derived = derive_h3_cell_entities(&entities, "loc", 9);
        assert_eq!(derived.len(), 1);
        assert_eq!(derived[0].0, EntityId::new(1));
        assert!(matches!(derived[0].1.first(), Some((c, Value::UnsignedInteger(_))) if c == "loc"));
    }

    #[test]
    fn test_sorted_key_supports_text_ranges() {
        let mut idx = SortedColumnIndex::new();
        for (id, t) in [(1, "alpha"), (2, "bravo"), (3, "charlie")] {
            idx.insert(skey(&Value::text(t)), EntityId::new(id));
        }
        assert_eq!(
            ids(&idx.greater_than(skey(&Value::text("alpha"))).unwrap()),
            vec![2, 3]
        );
        assert_eq!(
            ids(&idx.less_equal(skey(&Value::text("alpha"))).unwrap()),
            vec![1]
        );
        assert_eq!(
            ids(&idx
                .range(skey(&Value::text("bravo")), skey(&Value::text("charlie")))
                .unwrap()),
            vec![2, 3]
        );
    }

    #[test]
    fn test_sorted_index_disables_range_lookup_when_mixed_families_are_present() {
        let mgr = SortedIndexManager::new();
        mgr.build_index(
            "numbers",
            "score",
            &[
                (EntityId::new(1), row(&[("score", Value::Integer(10))])),
                (EntityId::new(2), row(&[("score", Value::Float(10.5))])),
            ],
        );
        assert_eq!(
            mgr.range_lookup(
                "numbers",
                "score",
                skey(&Value::Integer(0)),
                skey(&Value::Integer(20))
            ),
            None
        );
    }

    #[test]
    fn test_sorted_index_keeps_exact_in_lookup_when_mixed_families_are_present() {
        let mgr = SortedIndexManager::new();
        mgr.build_index(
            "mixed_table",
            "mixed",
            &[
                (EntityId::new(1), row(&[("mixed", Value::Integer(10))])),
                (EntityId::new(2), row(&[("mixed", Value::text("ten"))])),
            ],
        );
        assert_eq!(
            ids(&mgr
                .in_lookup_limited("mixed_table", "mixed", &[skey(&Value::Integer(10))], 10)
                .unwrap()),
            vec![1]
        );
    }

    #[test]
    fn test_index_entity_insert_errors_when_registered_hash_index_is_missing() {
        let store = IndexStore::new();
        register_only(
            &store,
            "idx_email",
            "users",
            &["email"],
            IndexMethodKind::Hash,
            false,
        );
        let err = store
            .index_entity_insert(
                "users",
                EntityId::new(1),
                &row(&[("email", Value::text("a@b.com"))]),
            )
            .expect_err("missing");
        assert!(err.contains("idx_email") && err.contains("users"));
    }

    #[test]
    fn test_index_entity_insert_batch_maintains_composite_btree() {
        let store = IndexStore::new();
        add_index(
            &store,
            "idx_city_age",
            "users",
            &["city", "age"],
            IndexMethodKind::BTree,
            false,
        );
        let rows = vec![
            (
                EntityId::new(1),
                row(&[("city", Value::text("NYC")), ("age", Value::Integer(30))]),
            ),
            (
                EntityId::new(2),
                row(&[("city", Value::text("LA")), ("age", Value::Integer(30))]),
            ),
            (
                EntityId::new(3),
                row(&[("city", Value::text("NYC")), ("age", Value::Integer(40))]),
            ),
        ];
        store.index_entity_insert_batch("users", &rows).unwrap();
        let found = store
            .sorted
            .composite_prefix_range_lookup(
                "users",
                &cols(&["city", "age"]),
                &[skey(&Value::text("NYC"))],
                skey(&Value::Integer(20)),
                skey(&Value::Integer(45)),
                10,
            )
            .unwrap();
        assert_eq!(ids(&found), vec![1, 3]);
    }

    #[test]
    fn test_index_entity_delete_removes_row_from_hash_index() {
        let store = IndexStore::new();
        provision_hash_index(&store);
        let (id, f) = (EntityId::new(7), row(&[("email", Value::text("a@b.com"))]));
        store.index_entity_insert("users", id, &f).unwrap();
        assert_eq!(
            ids(&store.hash_lookup("users", "idx_email", b"a@b.com").unwrap()),
            vec![7]
        );
        store.index_entity_delete("users", id, &f).unwrap();
        assert!(store
            .hash_lookup("users", "idx_email", b"a@b.com")
            .unwrap()
            .is_empty());
    }

    #[test]
    fn test_index_entity_delete_tolerates_missing_index() {
        let store = IndexStore::new();
        register_only(
            &store,
            "idx_email",
            "users",
            &["email"],
            IndexMethodKind::Hash,
            false,
        );
        store
            .index_entity_delete(
                "users",
                EntityId::new(1),
                &row(&[("email", Value::text("a@b.com"))]),
            )
            .expect("tolerate");
    }

    #[test]
    fn test_index_entity_update_moves_row_to_new_key() {
        let store = IndexStore::new();
        provision_hash_index(&store);
        let (id, old, new) = (
            EntityId::new(11),
            row(&[("email", Value::text("old@x.com"))]),
            row(&[("email", Value::text("new@x.com"))]),
        );
        store.index_entity_insert("users", id, &old).unwrap();
        store.index_entity_update("users", id, &old, &new).unwrap();
        assert!(store
            .hash_lookup("users", "idx_email", b"old@x.com")
            .unwrap()
            .is_empty());
        assert_eq!(
            ids(&store
                .hash_lookup("users", "idx_email", b"new@x.com")
                .unwrap()),
            vec![11]
        );
    }

    #[test]
    fn test_index_entity_update_skips_unchanged_columns() {
        let store = IndexStore::new();
        provision_hash_index(&store);
        let (id, same) = (EntityId::new(13), row(&[("email", Value::text("a@b.com"))]));
        store.index_entity_insert("users", id, &same).unwrap();
        store
            .index_entity_update("users", id, &same, &same)
            .unwrap();
        assert_eq!(
            ids(&store.hash_lookup("users", "idx_email", b"a@b.com").unwrap()),
            vec![13]
        );
    }

    #[test]
    fn test_index_entity_update_indexes_newly_added_column() {
        let store = IndexStore::new();
        provision_hash_index(&store);
        store
            .index_entity_update(
                "users",
                EntityId::new(17),
                &[],
                &row(&[("email", Value::text("fresh@x.com"))]),
            )
            .unwrap();
        assert_eq!(
            ids(&store
                .hash_lookup("users", "idx_email", b"fresh@x.com")
                .unwrap()),
            vec![17]
        );
    }

    #[test]
    fn test_index_entity_update_removes_dropped_column() {
        let store = IndexStore::new();
        provision_hash_index(&store);
        let (id, old) = (
            EntityId::new(19),
            row(&[("email", Value::text("bye@x.com"))]),
        );
        store.index_entity_insert("users", id, &old).unwrap();
        assert_eq!(
            ids(&store
                .hash_lookup("users", "idx_email", b"bye@x.com")
                .unwrap()),
            vec![19]
        );
        store.index_entity_update("users", id, &old, &[]).unwrap();
        assert!(store
            .hash_lookup("users", "idx_email", b"bye@x.com")
            .unwrap()
            .is_empty());
    }

    #[test]
    fn test_index_entity_update_ignores_non_indexed_column_changes() {
        let store = IndexStore::new();
        provision_hash_index(&store);
        let id = EntityId::new(23);
        store
            .index_entity_insert("users", id, &row(&[("email", Value::text("a@b.com"))]))
            .unwrap();
        store
            .index_entity_update(
                "users",
                id,
                &row(&[
                    ("email", Value::text("a@b.com")),
                    ("age", Value::Integer(30)),
                ]),
                &row(&[
                    ("email", Value::text("a@b.com")),
                    ("age", Value::Integer(31)),
                ]),
            )
            .unwrap();
        assert_eq!(
            ids(&store.hash_lookup("users", "idx_email", b"a@b.com").unwrap()),
            vec![23]
        );
    }
}

#[cfg(test)]
mod checkpoint_gate_tests {
    use super::*;
    use std::sync::{mpsc, Arc};
    use std::thread;
    use std::time::{Duration, Instant};

    const LONG: Duration = Duration::from_secs(5);
    const SHORT: Duration = Duration::from_millis(60);

    #[test]
    fn a_statement_that_arrives_during_a_checkpoint_waits_before_it_marks_its_table() {
        let index = Arc::new(IndexStore::new());
        let checkpoint = index.admit_checkpoint().expect("no statement");
        let (started_tx, started_rx) = mpsc::channel();
        let (marked_tx, marked_rx) = mpsc::channel();
        let idx = Arc::clone(&index);
        let writer = thread::spawn(move || {
            started_tx.send(()).unwrap();
            let _guard = idx.begin_indexed_mutation("t");
            marked_tx
                .send(idx.indexed_mutation_active_for("t"))
                .unwrap();
        });
        started_rx.recv().unwrap();
        assert!(marked_rx.recv_timeout(Duration::from_millis(150)).is_err());
        assert!(!index.indexed_mutation_active_for("t"));
        drop(checkpoint);
        assert!(marked_rx.recv_timeout(LONG).expect("runs"));
        writer.join().unwrap();
        assert!(!index.indexed_mutation_active_for("t"));
    }

    #[test]
    fn an_insert_that_arrives_during_a_checkpoint_waits_before_it_opens_its_window() {
        let index = Arc::new(IndexStore::new());
        let checkpoint = index.admit_checkpoint().expect("no statement");
        let (opened_tx, opened_rx) = mpsc::channel();
        let idx = Arc::clone(&index);
        let writer = thread::spawn(move || {
            let _guard = idx.begin_insert_publication("t", 0);
            opened_tx.send(()).unwrap();
        });
        assert!(opened_rx.recv_timeout(Duration::from_millis(150)).is_err());
        assert!(index.await_insert_publications("t", None));
        drop(checkpoint);
        opened_rx.recv_timeout(LONG).expect("runs");
        writer.join().unwrap();
    }

    #[test]
    fn a_checkpoint_lets_the_statements_inside_finish_and_gives_up_on_one_that_does_not() {
        let gate = Arc::new(CheckpointGate::default());
        let inside = gate.admit_mutation(LONG);
        let other = Arc::clone(&gate);
        let (admitted, waited) = thread::spawn(move || {
            let b = Instant::now();
            (other.admit_checkpoint(SHORT).is_some(), b.elapsed())
        })
        .join()
        .unwrap();
        assert!(!admitted && waited >= SHORT);
        let other = Arc::clone(&gate);
        let waited = thread::spawn(move || {
            let b = Instant::now();
            drop(other.admit_mutation(LONG));
            b.elapsed()
        })
        .join()
        .unwrap();
        assert!(waited < Duration::from_secs(1), "{waited:?}");
        let other = Arc::clone(&gate);
        let cp = thread::spawn(move || other.admit_checkpoint(LONG).is_some());
        thread::sleep(Duration::from_millis(30));
        drop(inside);
        assert!(cp.join().unwrap());
    }

    #[test]
    fn a_statement_already_inside_and_the_checkpoint_itself_never_wait() {
        let gate = Arc::new(CheckpointGate::default());
        let outer = gate.admit_mutation(LONG);
        let other = Arc::clone(&gate);
        let (asked_tx, asked_rx) = mpsc::channel();
        let cp = thread::spawn(move || {
            asked_tx.send(()).unwrap();
            let adm = other.admit_checkpoint(LONG);
            let b = Instant::now();
            drop(other.admit_mutation(LONG));
            (adm.is_some(), b.elapsed())
        });
        asked_rx.recv().unwrap();
        thread::sleep(Duration::from_millis(30));
        let b = Instant::now();
        let nested = gate.admit_mutation(LONG);
        assert!(b.elapsed() < Duration::from_secs(1));
        let b = Instant::now();
        assert!(gate.admit_checkpoint(LONG).is_none() && b.elapsed() < Duration::from_secs(1));
        drop((nested, outer));
        let (holds, waited) = cp.join().unwrap();
        assert!(holds && waited < Duration::from_secs(1), "{waited:?}");
    }

    #[test]
    fn a_statement_goes_ahead_when_the_checkpoint_outlasts_its_wait() {
        let gate = Arc::new(CheckpointGate::default());
        let other = Arc::clone(&gate);
        let (holds_tx, holds_rx) = mpsc::channel();
        let (rel_tx, rel_rx) = mpsc::channel::<()>();
        let cp = thread::spawn(move || {
            let _adm = other.admit_checkpoint(LONG).expect("nothing inside");
            holds_tx.send(()).unwrap();
            rel_rx.recv().unwrap();
        });
        holds_rx.recv().unwrap();
        let b = Instant::now();
        let adm = gate.admit_mutation(SHORT);
        let waited = b.elapsed();
        assert!(
            waited >= SHORT && waited < Duration::from_secs(2),
            "{waited:?}"
        );
        drop(adm);
        rel_tx.send(()).unwrap();
        cp.join().unwrap();
    }
}
