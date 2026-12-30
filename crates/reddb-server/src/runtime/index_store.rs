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
use std::ops::Bound::{Excluded, Included, Unbounded};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use crate::storage::unified::bitmap_index::BitmapIndexManager;
use crate::storage::unified::entity::EntityId;
use crate::storage::unified::hash_index::{CompactPostings, HashIndexConfig, HashIndexManager};
use crate::storage::unified::store::publication_fence;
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
        let family = key.family();
        if self.range_family != Some(family) {
            self.families.insert(family);
            match self.range_family {
                Some(_) => self.has_mixed_families = true,
                None => self.range_family = Some(family),
            }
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

    /// Whether a lookup by this key finds every row that is equal to it. Rows
    /// with another type can be equal too, such as `7` and `7.0`.
    fn finds_every_equal(&self, key: &CanonicalKey) -> bool {
        self.families
            .iter()
            .all(|family| *family == key.family() || *family == CanonicalKeyFamily::Null)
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
    pub fn greater_than(&self, threshold: CanonicalKey) -> Option<Vec<EntityId>> {
        if !self.range_enabled(threshold.family()) {
            return None;
        }
        Some(self.collect_range((Excluded(threshold), Unbounded)))
    }

    pub fn greater_equal(&self, threshold: CanonicalKey) -> Option<Vec<EntityId>> {
        if !self.range_enabled(threshold.family()) {
            return None;
        }
        Some(self.collect_range((Included(threshold), Unbounded)))
    }

    pub fn less_than(&self, threshold: CanonicalKey) -> Option<Vec<EntityId>> {
        if !self.range_enabled(threshold.family()) {
            return None;
        }
        Some(self.collect_range((Unbounded, Excluded(threshold))))
    }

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

    /// Range scan with early stop at `limit` entity IDs.
    /// Iterates the BTree in key order — cheaper than `range()` for LIMIT-bounded
    /// queries because it stops as soon as enough IDs are collected.
    /// Returns None when float values make ordering unsafe.
    pub fn range_limited(
        &self,
        low: CanonicalKey,
        high: CanonicalKey,
        limit: usize,
    ) -> Option<Vec<EntityId>> {
        if !self.range_enabled(low.family()) || low.family() != high.family() {
            return None;
        }
        if low > high {
            return Some(Vec::new());
        }
        Some(self.collect_range_limited(low..=high, limit))
    }

    pub fn range_limited_same_family(
        &self,
        low: CanonicalKey,
        high: CanonicalKey,
        limit: usize,
    ) -> Option<Vec<EntityId>> {
        if low.family() != high.family() {
            return None;
        }
        if low > high {
            return Some(Vec::new());
        }
        if !self.families.contains(&low.family()) {
            return Some(Vec::new());
        }
        Some(self.collect_range_limited(low..=high, limit))
    }

    /// Greater-than scan with early stop at `limit`.
    pub fn greater_than_limited(
        &self,
        threshold: CanonicalKey,
        limit: usize,
    ) -> Option<Vec<EntityId>> {
        if !self.range_enabled(threshold.family()) {
            return None;
        }
        Some(self.collect_range_limited((Excluded(threshold), Unbounded), limit))
    }

    /// Greater-or-equal scan with early stop at `limit`.
    pub fn greater_equal_limited(
        &self,
        threshold: CanonicalKey,
        limit: usize,
    ) -> Option<Vec<EntityId>> {
        if !self.range_enabled(threshold.family()) {
            return None;
        }
        Some(self.collect_range_limited((Included(threshold), Unbounded), limit))
    }

    /// Less-than scan with early stop at `limit`.
    pub fn less_than_limited(
        &self,
        threshold: CanonicalKey,
        limit: usize,
    ) -> Option<Vec<EntityId>> {
        if !self.range_enabled(threshold.family()) {
            return None;
        }
        Some(self.collect_range_limited((Unbounded, Excluded(threshold)), limit))
    }

    /// Less-or-equal scan with early stop at `limit`.
    pub fn less_equal_limited(
        &self,
        threshold: CanonicalKey,
        limit: usize,
    ) -> Option<Vec<EntityId>> {
        if !self.range_enabled(threshold.family()) {
            return None;
        }
        Some(self.collect_range_limited((Unbounded, Included(threshold)), limit))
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

    /// Like `in_lookup_limited` but only returns IDs also present in `filter_set`.
    /// Used for bitmap-AND of a hash-index predicate + an IN-list sorted-index predicate.
    pub fn in_lookup_limited_filtered_by_set(
        &self,
        values: &[CanonicalKey],
        filter_set: &std::collections::HashSet<u64>,
        limit: usize,
    ) -> Option<Vec<EntityId>> {
        let mut sorted_vals = values.to_vec();
        sorted_vals.sort_unstable();
        sorted_vals.dedup();

        let mut result = Vec::with_capacity(limit.min(sorted_vals.len() * 4));
        'outer: for key in &sorted_vals {
            if let Some(ids) = self.entries.get(key) {
                for &id in ids.iter() {
                    if filter_set.contains(&id.raw()) {
                        result.push(id);
                        if result.len() >= limit {
                            break 'outer;
                        }
                    }
                }
            }
        }
        Some(result)
    }

    /// Covered-query projection: return the BTree **keys** (= column values) for a range.
    /// The key IS the value — no entity fetch needed for `SELECT col FROM t WHERE col op x`.
    /// Stops after `limit` distinct keys (each key may have multiple entity IDs, but for
    /// covered queries we only need the value once per distinct key).
    pub fn range_lookup_values<R>(&self, range: R, limit: usize) -> Vec<CanonicalKey>
    where
        R: std::ops::RangeBounds<CanonicalKey>,
    {
        self.entries
            .range(range)
            .take(limit)
            .map(|(key, _)| key.clone())
            .collect()
    }

    /// Covered-query projection for IN-lists: return BTree keys for the given values.
    pub fn in_lookup_values(&self, values: &[CanonicalKey], limit: usize) -> Vec<CanonicalKey> {
        let mut sorted_vals = values.to_vec();
        sorted_vals.sort_unstable();
        sorted_vals.dedup();
        let mut result = Vec::with_capacity(sorted_vals.len().min(limit));
        for key in sorted_vals {
            if self.entries.contains_key(&key) {
                result.push(key);
                if result.len() >= limit {
                    break;
                }
            }
        }
        result
    }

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

    fn collect_range_limited<R>(&self, range: R, limit: usize) -> Vec<EntityId>
    where
        R: std::ops::RangeBounds<CanonicalKey>,
    {
        let mut result = Vec::with_capacity(limit.min(512));
        'outer: for ids in self.entries.range(range).map(|(_, ids)| ids) {
            for &id in ids.iter() {
                result.push(id);
                if result.len() >= limit {
                    break 'outer;
                }
            }
        }
        result
    }

    /// Bitmap AND: iterate the sorted range and collect only IDs present in
    /// `filter_set` (a hash-index candidate set from an equality predicate).
    /// Stops after `limit` results — matching PG's bitmap heap scan behaviour
    /// where the intersection is fetched in physical order.
    ///
    /// This avoids fetching ALL hash-index candidates when the range predicate
    /// is highly selective (e.g. `city='X'` ∩ `age > 30` → ~1K not 50K).
    /// Returns None when float values make the ordering unsafe.
    pub fn collect_range_filtered_by_set<R>(
        &self,
        range: R,
        filter_set: &std::collections::HashSet<u64>,
        limit: usize,
    ) -> Option<Vec<EntityId>>
    where
        R: std::ops::RangeBounds<CanonicalKey>,
    {
        if self.has_mixed_families {
            return None;
        }
        let mut result = Vec::new();
        'outer: for ids in self.entries.range(range).map(|(_, ids)| ids) {
            for &id in ids.iter() {
                if filter_set.contains(&id.raw()) {
                    result.push(id);
                    if result.len() >= limit {
                        break 'outer;
                    }
                }
            }
        }
        Some(result)
    }
}

/// Default maximum distinct prefix jumps a composite B-tree skip scan will
/// perform before yielding cleanly to a sequential / morsel-parallel scan
/// (PG 18/19 stress-first high-cardinality guardrail — e.g. UUID leading columns).
pub const DEFAULT_SKIP_SCAN_MAX_PREFIX_JUMPS: usize = 256;

/// Selectivity divisor for unbounded in-memory composite skip scans: when a
/// query would return more than `total_rows / SKIP_SCAN_SELECTIVITY_DIVISOR`
/// rows (with floor `SKIP_SCAN_MIN_CANDIDATES`), prefer sequential/morsel scan.
const SKIP_SCAN_SELECTIVITY_DIVISOR: usize = 8;
const SKIP_SCAN_MIN_CANDIDATES: usize = 128;

/// Telemetry returned by a composite B-tree skip scan (`O(D * log N)` proof).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SkipScanStats {
    /// Number of distinct leading prefix hops executed.
    pub prefix_jumps: usize,
    /// Number of distinct B-tree key entries inspected (probes + matching keys).
    pub keys_visited: usize,
    /// Number of matching entity IDs collected.
    pub matched_ids: usize,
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
    /// Seek-only sentinel strictly greater than every real key that starts with
    /// the inner prefix slice, and strictly less than every real key whose
    /// prefix sorts after it. Never inserted into the `BTreeMap`.
    AfterPrefix(Box<[CanonicalKey]>),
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
    fn after_prefix(prefix: &[CanonicalKey]) -> Self {
        Self::AfterPrefix(prefix.to_vec().into_boxed_slice())
    }

    #[inline]
    fn after_prefix_and_tail(prefix: &[CanonicalKey], tail: CanonicalKey) -> Self {
        let mut key = Vec::with_capacity(prefix.len() + 1);
        key.extend_from_slice(prefix);
        key.push(tail);
        Self::AfterPrefix(key.into_boxed_slice())
    }

    #[inline]
    fn from_slice(keys: &[CanonicalKey]) -> Self {
        if keys.len() == 2 {
            Self::Pair([keys[0].clone(), keys[1].clone()])
        } else {
            Self::Many(keys.to_vec().into_boxed_slice())
        }
    }

    #[inline]
    fn as_slice(&self) -> &[CanonicalKey] {
        match self {
            Self::Pair(pair) => pair.as_slice(),
            Self::Many(slice) | Self::AfterPrefix(slice) => slice,
        }
    }

    #[inline]
    fn cmp_keys(&self, other: &Self) -> std::cmp::Ordering {
        use std::cmp::Ordering;
        match (self, other) {
            (Self::AfterPrefix(a), Self::AfterPrefix(b)) => {
                let m = a.len().min(b.len());
                a[..m].cmp(&b[..m]).then_with(|| b.len().cmp(&a.len()))
            }
            (Self::AfterPrefix(p), key) => {
                let k = key.as_slice();
                let m = p.len().min(k.len());
                p[..m].cmp(&k[..m]).then(Ordering::Greater)
            }
            (key, Self::AfterPrefix(p)) => {
                let k = key.as_slice();
                let m = k.len().min(p.len());
                k[..m].cmp(&p[..m]).then(Ordering::Less)
            }
            (a, b) => a.as_slice().cmp(b.as_slice()),
        }
    }

    #[inline]
    fn iter(&self) -> std::slice::Iter<'_, CanonicalKey> {
        self.as_slice().iter()
    }

    #[inline]
    fn len(&self) -> usize {
        self.as_slice().len()
    }
}

impl PartialEq for CompositeKey {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        self.cmp_keys(other) == std::cmp::Ordering::Equal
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
        self.cmp_keys(other)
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
    /// Per-column first observed non-NULL canonical family (for safe range/skip
    /// coercion checks without false mixed-family rejections on nullable columns).
    col_non_null_families: Vec<Option<CanonicalKeyFamily>>,
    /// Per-column flag set when two distinct non-NULL families are observed.
    col_mixed_families: Vec<bool>,
    /// Count of rows that failed key extraction (missing column or unsupported
    /// value like NaN/Vector). Non-zero forces skip-scan fallback to full scan.
    unindexed_rows: usize,
}

impl SortedCompositeIndex {
    pub fn new() -> Self {
        Self {
            entries: CompositeEntries::Empty,
            entry_memory_bytes: 0,
            col_non_null_families: Vec::new(),
            col_mixed_families: Vec::new(),
            unindexed_rows: 0,
        }
    }

    #[inline]
    fn record_key_families(&mut self, key: &CompositeKey) {
        let slice = key.as_slice();
        if self.col_non_null_families.len() < slice.len() {
            self.col_non_null_families.resize(slice.len(), None);
            self.col_mixed_families.resize(slice.len(), false);
        }
        for (idx, part) in slice.iter().enumerate() {
            let fam = part.family();
            if fam == CanonicalKeyFamily::Null {
                continue;
            }
            match self.col_non_null_families[idx] {
                None => self.col_non_null_families[idx] = Some(fam),
                Some(existing) if existing != fam => self.col_mixed_families[idx] = true,
                Some(_) => {}
            }
        }
    }

    pub fn insert(&mut self, key: Vec<CanonicalKey>, entity_id: EntityId) {
        self.insert_key(CompositeKey::from_vec(key), entity_id);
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
        self.record_key_families(&key);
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
            self.unindexed_rows = self.unindexed_rows.saturating_add(1);
            return false;
        };
        let CanonicalizedValue::Exact(k1) = classify_sorted_value(v1) else {
            self.unindexed_rows = self.unindexed_rows.saturating_add(1);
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
        Self::extract_composite_key_for_entity(columns, fields, false, EntityId::new(0))
    }

    fn extract_composite_key_for_entity(
        columns: &[String],
        fields: &[(String, Value)],
        is_document: bool,
        entity_id: EntityId,
    ) -> Option<CompositeKey> {
        if columns.len() == 2 {
            let v0 = index_field_value_for_entity(fields, &columns[0], is_document, entity_id)?;
            let CanonicalizedValue::Exact(k0) = classify_sorted_value(v0.as_ref()) else {
                return None;
            };
            let v1 = index_field_value_for_entity(fields, &columns[1], is_document, entity_id)?;
            let CanonicalizedValue::Exact(k1) = classify_sorted_value(v1.as_ref()) else {
                return None;
            };
            return Some(CompositeKey::Pair([k0, k1]));
        }
        let mut tuple = Vec::with_capacity(columns.len());
        for column in columns {
            let value = index_field_value_for_entity(fields, column, is_document, entity_id)?;
            let CanonicalizedValue::Exact(key) = classify_sorted_value(value.as_ref()) else {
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
        self.insert_fields_with_model(columns, entity_id, fields, false);
    }

    fn insert_fields_with_model(
        &mut self,
        columns: &[String],
        entity_id: EntityId,
        fields: &[(String, Value)],
        is_document: bool,
    ) {
        if let Some(key) =
            Self::extract_composite_key_for_entity(columns, fields, is_document, entity_id)
        {
            self.insert_key(key, entity_id);
        } else {
            self.unindexed_rows = self.unindexed_rows.saturating_add(1);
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

    /// Exact-prefix equality scan: returns entity IDs for every key
    /// whose first `prefix.len()` components match `prefix` exactly.
    /// Used by `WHERE col_a = X AND col_b = Y` on a `(col_a, col_b)`
    /// composite — treated as a prefix-only seek with no trailing range.
    pub fn prefix_eq(&self, prefix: &[CanonicalKey], limit: usize) -> Vec<EntityId> {
        if limit == 0 || prefix.is_empty() {
            return Vec::new();
        }
        let mut out = Vec::with_capacity(limit.min(128));
        match &self.entries {
            CompositeEntries::Empty => {}
            CompositeEntries::PairScalar { f0, f1, map } => match prefix.len() {
                1 => {
                    if let Some((pf, p_ord)) = canonical_key_to_scalar(&prefix[0]) {
                        if pf == *f0 {
                            for (_, ids) in map.range((p_ord, 0)..=(p_ord, u64::MAX)) {
                                for &id in ids.iter() {
                                    out.push(id);
                                    if out.len() >= limit {
                                        return out;
                                    }
                                }
                            }
                        }
                    }
                }
                2 => {
                    if let (Some((pf0, p0)), Some((pf1, p1))) = (
                        canonical_key_to_scalar(&prefix[0]),
                        canonical_key_to_scalar(&prefix[1]),
                    ) {
                        if pf0 == *f0 && pf1 == *f1 {
                            if let Some(ids) = map.get(&(p0, p1)) {
                                for &id in ids.iter() {
                                    out.push(id);
                                    if out.len() >= limit {
                                        return out;
                                    }
                                }
                            }
                        }
                    }
                }
                _ => {}
            },
            CompositeEntries::Generic(map) => {
                let low = CompositeKey::from_slice(prefix);
                for (k, ids) in map.range(low..) {
                    let slice = k.as_slice();
                    if slice.len() < prefix.len() || &slice[..prefix.len()] != prefix {
                        break;
                    }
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
        if dst.is_empty() || low > high {
            return (0, true);
        }
        let mut skipped = 0usize;
        let mut copied = 0usize;
        match &self.entries {
            CompositeEntries::Empty => (0, true),
            CompositeEntries::PairScalar { f0, f1, map } => {
                let Some((lo, hi)) = Self::pair_scalar_bounds(*f0, *f1, prefix, &low, &high) else {
                    return (0, true);
                };
                let range = map.range(lo..=hi);
                if descending {
                    for (_, ids) in range.rev() {
                        for &id in ids.iter().rev() {
                            if skipped < skip {
                                skipped += 1;
                                continue;
                            }
                            if copied >= dst.len() {
                                return (copied, false);
                            }
                            dst[copied] = id;
                            copied += 1;
                        }
                    }
                } else {
                    for (_, ids) in range {
                        for &id in ids.iter() {
                            if skipped < skip {
                                skipped += 1;
                                continue;
                            }
                            if copied >= dst.len() {
                                return (copied, false);
                            }
                            dst[copied] = id;
                            copied += 1;
                        }
                    }
                }
                (copied, true)
            }
            CompositeEntries::Generic(map) => {
                let low_key = CompositeKey::from_prefix_and_tail(prefix, low);
                let high_key = CompositeKey::from_prefix_and_tail(prefix, high);
                let range = map.range(low_key..=high_key);
                if descending {
                    for (_, ids) in range.rev() {
                        for &id in ids.iter().rev() {
                            if skipped < skip {
                                skipped += 1;
                                continue;
                            }
                            if copied >= dst.len() {
                                return (copied, false);
                            }
                            dst[copied] = id;
                            copied += 1;
                        }
                    }
                } else {
                    for (_, ids) in range {
                        for &id in ids.iter() {
                            if skipped < skip {
                                skipped += 1;
                                continue;
                            }
                            if copied >= dst.len() {
                                return (copied, false);
                            }
                            dst[copied] = id;
                            copied += 1;
                        }
                    }
                }
                (copied, true)
            }
        }
    }

    /// Whether column `col_idx` safely supports skip-scan comparisons against
    /// `target_family` (no missing/unindexed rows and homogeneous non-NULL family).
    fn supports_skip_seek_family(&self, col_idx: usize, target_family: CanonicalKeyFamily) -> bool {
        self.unindexed_rows == 0 && self.stores_only_family(col_idx, target_family)
    }

    /// Whether every non-NULL key of the column belongs to `target_family`. The
    /// index cannot answer for a value of another type.
    fn stores_only_family(&self, col_idx: usize, target_family: CanonicalKeyFamily) -> bool {
        if self
            .col_mixed_families
            .get(col_idx)
            .copied()
            .unwrap_or(false)
        {
            return false;
        }
        match self.col_non_null_families.get(col_idx).copied().flatten() {
            // Empty or all-NULL column: safe (returns 0 rows for non-NULL seek).
            None => true,
            Some(stored) => stored == target_family,
        }
    }

    /// Adaptive maximum distinct prefix jumps for a table of `total_entries`
    /// rows so high-cardinality leading columns (e.g. UUIDs) abort early and
    /// defer to sequential/morsel scan.
    #[inline]
    fn effective_skip_jump_limit(total_entries: usize, max_prefix_jumps: usize) -> usize {
        if total_entries >= 64 {
            max_prefix_jumps.min((total_entries / 2).max(16))
        } else {
            max_prefix_jumps
        }
    }

    /// PG 18/19-style **B-Tree Skip Scan** over a composite B-tree index.
    ///
    /// Handles queries constraining column `seek_col` (`seek_col > fixed_prefix.len()`)
    /// while skipping over distinct values of the unconstrained (or range-bounded)
    /// intermediate column(s) `fixed_prefix.len()..seek_col`:
    ///
    /// - `(a, b)` with `WHERE b = $1` or `WHERE b BETWEEN $1 AND $2` (`fixed_prefix = []`, `seek_col = 1`)
    /// - `(a, b, c)` with `WHERE a = $1 AND c = $2` (`fixed_prefix = [a]`, `seek_col = 2`)
    /// - `(a, b)` with `WHERE a BETWEEN lo AND hi AND b = $1` (`skip_bounds = Some((lo, hi))`, `seek_col = 1`)
    /// - Nullable leading values (`CanonicalKey::Null` sorts first and is hopped identically).
    ///
    /// Jumps strictly past each distinct prefix via `O(log N)` seeks
    /// (`Excluded((cur_a, u64::MAX))` on zero-alloc `PairScalar`,
    /// `Excluded(CompositeKey::AfterPrefix(prefix))` on `Generic`), visiting
    /// `O(D * log N + M)` keys instead of `O(N)`.
    ///
    /// Returns `None` (fail closed to full/morsel scan) when:
    /// - unindexed rows or mixed non-NULL families exist in `seek_col`,
    /// - distinct prefix jumps exceed the adaptive `max_prefix_jumps` guardrail, or
    /// - unbounded result selectivity exceeds `total_entries / 8` (floor 128).
    #[allow(clippy::too_many_arguments)]
    pub fn skip_scan(
        &self,
        fixed_prefix: &[CanonicalKey],
        skip_bounds: Option<(
            std::ops::Bound<&CanonicalKey>,
            std::ops::Bound<&CanonicalKey>,
        )>,
        seek_col: usize,
        seek_bounds: (
            std::ops::Bound<&CanonicalKey>,
            std::ops::Bound<&CanonicalKey>,
        ),
        limit: usize,
        max_prefix_jumps: usize,
    ) -> Option<(Vec<EntityId>, SkipScanStats)> {
        use std::ops::Bound;

        if seek_col <= fixed_prefix.len() || max_prefix_jumps == 0 {
            return None;
        }
        if limit == 0 {
            return Some((Vec::new(), SkipScanStats::default()));
        }

        // Determine the seek column's target family and validate bound ordering.
        let target_family = match (seek_bounds.0, seek_bounds.1) {
            (Bound::Included(lo), Bound::Included(hi)) => {
                if lo.family() != hi.family() {
                    return None;
                }
                if lo > hi {
                    return Some((Vec::new(), SkipScanStats::default()));
                }
                lo.family()
            }
            (Bound::Included(lo), Bound::Excluded(hi))
            | (Bound::Excluded(lo), Bound::Included(hi))
            | (Bound::Excluded(lo), Bound::Excluded(hi)) => {
                if lo.family() != hi.family() {
                    return None;
                }
                if lo >= hi {
                    return Some((Vec::new(), SkipScanStats::default()));
                }
                lo.family()
            }
            (Bound::Included(k) | Bound::Excluded(k), Bound::Unbounded)
            | (Bound::Unbounded, Bound::Included(k) | Bound::Excluded(k)) => k.family(),
            (Bound::Unbounded, Bound::Unbounded) => return None,
        };

        if !self.supports_skip_seek_family(seek_col, target_family) {
            return None;
        }
        for (i, fp) in fixed_prefix.iter().enumerate() {
            if fp.family() != CanonicalKeyFamily::Null
                && !self.supports_skip_seek_family(i, fp.family())
            {
                return None;
            }
        }
        let mut skip_target_family: Option<CanonicalKeyFamily> = None;
        if let Some((sb_lo, sb_hi)) = skip_bounds {
            let skip_col = fixed_prefix.len();
            let skip_fam = match (sb_lo, sb_hi) {
                (
                    Bound::Included(lo) | Bound::Excluded(lo),
                    Bound::Included(hi) | Bound::Excluded(hi),
                ) => {
                    if lo.family() != hi.family() {
                        return None;
                    }
                    Some(lo.family())
                }
                (Bound::Included(k) | Bound::Excluded(k), _)
                | (_, Bound::Included(k) | Bound::Excluded(k)) => Some(k.family()),
                (Bound::Unbounded, Bound::Unbounded) => None,
            };
            if let Some(fam) = skip_fam {
                if !self.supports_skip_seek_family(skip_col, fam) {
                    return None;
                }
                skip_target_family = Some(fam);
            }
        }

        let total_entries = self.len();
        if total_entries == 0 {
            return Some((Vec::new(), SkipScanStats::default()));
        }
        let jump_cap = Self::effective_skip_jump_limit(total_entries, max_prefix_jumps);
        let selectivity_cap = if limit < usize::MAX {
            limit
        } else {
            (total_entries / SKIP_SCAN_SELECTIVITY_DIVISOR).max(SKIP_SCAN_MIN_CANDIDATES)
        };

        let mut stats = SkipScanStats::default();
        let mut out = Vec::with_capacity(limit.min(128));

        match &self.entries {
            CompositeEntries::Empty => return Some((out, stats)),
            CompositeEntries::PairScalar { f0, f1, map } => {
                // PairScalar is strictly 2 columns: fixed_prefix must be empty and seek_col == 1.
                if !fixed_prefix.is_empty() || seek_col != 1 {
                    return None;
                }
                if *f1 != target_family {
                    return None;
                }
                // Translate seek_bounds on col 1 into inclusive u64 range [target_lo..=target_hi].
                let target_lo = match seek_bounds.0 {
                    Bound::Unbounded => 0u64,
                    Bound::Included(k) => canonical_key_to_scalar(k)?.1,
                    Bound::Excluded(k) => match canonical_key_to_scalar(k)?.1.checked_add(1) {
                        Some(v) => v,
                        None => return Some((out, stats)),
                    },
                };
                let target_hi = match seek_bounds.1 {
                    Bound::Unbounded => u64::MAX,
                    Bound::Included(k) => canonical_key_to_scalar(k)?.1,
                    Bound::Excluded(k) => match canonical_key_to_scalar(k)?.1.checked_sub(1) {
                        Some(v) => v,
                        None => return Some((out, stats)),
                    },
                };
                if target_lo > target_hi {
                    return Some((out, stats));
                }

                // Translate optional skip_bounds on col 0 into inclusive u64 range [skip_lo..=skip_hi].
                let (skip_lo, skip_hi) = match skip_bounds {
                    None => (0u64, u64::MAX),
                    Some((lo_b, hi_b)) => {
                        let lo = match lo_b {
                            Bound::Unbounded => 0u64,
                            Bound::Included(k) => {
                                let (fam, ord) = canonical_key_to_scalar(k)?;
                                if fam != *f0 {
                                    return None;
                                }
                                ord
                            }
                            Bound::Excluded(k) => {
                                let (fam, ord) = canonical_key_to_scalar(k)?;
                                if fam != *f0 {
                                    return None;
                                }
                                match ord.checked_add(1) {
                                    Some(v) => v,
                                    None => return Some((out, stats)),
                                }
                            }
                        };
                        let hi = match hi_b {
                            Bound::Unbounded => u64::MAX,
                            Bound::Included(k) => {
                                let (fam, ord) = canonical_key_to_scalar(k)?;
                                if fam != *f0 {
                                    return None;
                                }
                                ord
                            }
                            Bound::Excluded(k) => {
                                let (fam, ord) = canonical_key_to_scalar(k)?;
                                if fam != *f0 {
                                    return None;
                                }
                                match ord.checked_sub(1) {
                                    Some(v) => v,
                                    None => return Some((out, stats)),
                                }
                            }
                        };
                        if lo > hi {
                            return Some((out, stats));
                        }
                        (lo, hi)
                    }
                };

                let mut next_a = skip_lo;
                while let Some((&(cur_a, _), _)) =
                    map.range((next_a, 0u64)..=(skip_hi, u64::MAX)).next()
                {
                    stats.prefix_jumps += 1;
                    stats.keys_visited += 1;
                    if stats.prefix_jumps > jump_cap {
                        return None;
                    }

                    // Direct O(log N) range seek strictly within (cur_a, target_lo..=target_hi).
                    for (_, ids) in map.range((cur_a, target_lo)..=(cur_a, target_hi)) {
                        stats.keys_visited += 1;
                        for &id in ids.iter() {
                            out.push(id);
                            if out.len() >= limit {
                                stats.matched_ids = out.len();
                                return Some((out, stats));
                            }
                            if limit == usize::MAX
                                && total_entries >= 512
                                && out.len() > selectivity_cap
                            {
                                return None;
                            }
                        }
                    }

                    // Skip directly past all remaining keys with prefix `cur_a`.
                    match cur_a.checked_add(1) {
                        Some(after) if after <= skip_hi => next_a = after,
                        _ => break,
                    }
                }
            }
            CompositeEntries::Generic(map) => {
                // Compute outer prefix search bounds [prefix_lower, prefix_upper].
                let mut prefix_lower: Bound<CompositeKey> = match skip_bounds {
                    Some((Bound::Included(lo), _)) => Bound::Included(
                        CompositeKey::from_prefix_and_tail(fixed_prefix, lo.clone()),
                    ),
                    Some((Bound::Excluded(lo), _)) => Bound::Excluded(
                        CompositeKey::after_prefix_and_tail(fixed_prefix, lo.clone()),
                    ),
                    Some((Bound::Unbounded, _)) => {
                        if skip_target_family.is_some_and(|f| f != CanonicalKeyFamily::Null) {
                            Bound::Excluded(CompositeKey::after_prefix_and_tail(
                                fixed_prefix,
                                CanonicalKey::Null,
                            ))
                        } else if fixed_prefix.is_empty() {
                            Bound::Unbounded
                        } else {
                            Bound::Included(CompositeKey::from_slice(fixed_prefix))
                        }
                    }
                    None => {
                        if fixed_prefix.is_empty() {
                            Bound::Unbounded
                        } else {
                            Bound::Included(CompositeKey::from_slice(fixed_prefix))
                        }
                    }
                };
                let prefix_upper: Bound<CompositeKey> = match skip_bounds {
                    Some((_, Bound::Included(hi))) => Bound::Excluded(
                        CompositeKey::after_prefix_and_tail(fixed_prefix, hi.clone()),
                    ),
                    Some((_, Bound::Excluded(hi))) => Bound::Excluded(
                        CompositeKey::from_prefix_and_tail(fixed_prefix, hi.clone()),
                    ),
                    Some((_, Bound::Unbounded)) | None => {
                        if fixed_prefix.is_empty() {
                            Bound::Unbounded
                        } else {
                            Bound::Excluded(CompositeKey::after_prefix(fixed_prefix))
                        }
                    }
                };

                // Reject empty outer prefix range early.
                if let (
                    Bound::Included(lo) | Bound::Excluded(lo),
                    Bound::Included(hi) | Bound::Excluded(hi),
                ) = (&prefix_lower, &prefix_upper)
                {
                    if lo > hi {
                        return Some((out, stats));
                    }
                }

                while let Some((first_key, _)) = map
                    .range((prefix_lower.clone(), prefix_upper.clone()))
                    .next()
                {
                    let slice = first_key.as_slice();
                    if slice.len() <= seek_col {
                        return None;
                    }
                    if !fixed_prefix.is_empty() && &slice[..fixed_prefix.len()] != fixed_prefix {
                        break;
                    }
                    let cur_prefix = slice[..seek_col].to_vec();
                    stats.prefix_jumps += 1;
                    stats.keys_visited += 1;
                    if stats.prefix_jumps > jump_cap {
                        return None;
                    }

                    // Build exact seek bounds for `[cur_prefix..., seek_bounds]` supporting
                    // both final-column and middle-column seeks (when columns follow `seek_col`).
                    let inner_lower = match seek_bounds.0 {
                        Bound::Included(lo) => Bound::Included(CompositeKey::from_prefix_and_tail(
                            &cur_prefix,
                            lo.clone(),
                        )),
                        Bound::Excluded(lo) => Bound::Excluded(
                            CompositeKey::after_prefix_and_tail(&cur_prefix, lo.clone()),
                        ),
                        Bound::Unbounded => {
                            if target_family != CanonicalKeyFamily::Null {
                                Bound::Excluded(CompositeKey::after_prefix_and_tail(
                                    &cur_prefix,
                                    CanonicalKey::Null,
                                ))
                            } else {
                                Bound::Included(CompositeKey::from_slice(&cur_prefix))
                            }
                        }
                    };
                    let inner_upper = match seek_bounds.1 {
                        Bound::Included(hi) => Bound::Excluded(
                            CompositeKey::after_prefix_and_tail(&cur_prefix, hi.clone()),
                        ),
                        Bound::Excluded(hi) => Bound::Excluded(CompositeKey::from_prefix_and_tail(
                            &cur_prefix,
                            hi.clone(),
                        )),
                        Bound::Unbounded => {
                            Bound::Excluded(CompositeKey::after_prefix(&cur_prefix))
                        }
                    };

                    for (k, ids) in map.range((inner_lower, inner_upper)) {
                        stats.keys_visited += 1;
                        // Guard against matching NULL when `seek_bounds.0 == Unbounded`
                        // (e.g. `b < 10`): SQL comparisons never match NULL.
                        if k.as_slice()
                            .get(seek_col)
                            .is_some_and(|v| v.family() != target_family)
                        {
                            continue;
                        }
                        for &id in ids.iter() {
                            out.push(id);
                            if out.len() >= limit {
                                stats.matched_ids = out.len();
                                return Some((out, stats));
                            }
                            if limit == usize::MAX
                                && total_entries >= 512
                                && out.len() > selectivity_cap
                            {
                                return None;
                            }
                        }
                    }

                    // Jump directly past EVERY key sharing `cur_prefix` in O(log N)!
                    prefix_lower = Bound::Excluded(CompositeKey::after_prefix(&cur_prefix));
                    if let Bound::Excluded(ref hi) | Bound::Included(ref hi) = prefix_upper {
                        if let Bound::Excluded(ref lo) = prefix_lower {
                            if lo >= hi {
                                break;
                            }
                        }
                    }
                }
            }
        }

        stats.matched_ids = out.len();
        Some((out, stats))
    }

    /// Lightweight bounded probe used by `EXPLAIN` to verify that a composite
    /// index's leading prefix cardinality is within the skip-scan cost guardrail.
    pub fn skip_scan_is_viable(
        &self,
        fixed_prefix: &[CanonicalKey],
        skip_bounds: Option<(
            std::ops::Bound<&CanonicalKey>,
            std::ops::Bound<&CanonicalKey>,
        )>,
        seek_col: usize,
        target_family: CanonicalKeyFamily,
        max_prefix_jumps: usize,
    ) -> bool {
        use std::ops::Bound;

        if seek_col <= fixed_prefix.len()
            || !self.supports_skip_seek_family(seek_col, target_family)
        {
            return false;
        }
        for (i, fp) in fixed_prefix.iter().enumerate() {
            if fp.family() != CanonicalKeyFamily::Null
                && !self.supports_skip_seek_family(i, fp.family())
            {
                return false;
            }
        }
        let mut skip_target_family: Option<CanonicalKeyFamily> = None;
        if let Some((sb_lo, sb_hi)) = skip_bounds {
            let skip_col = fixed_prefix.len();
            let skip_fam = match (sb_lo, sb_hi) {
                (
                    Bound::Included(lo) | Bound::Excluded(lo),
                    Bound::Included(hi) | Bound::Excluded(hi),
                ) => {
                    if lo.family() != hi.family() {
                        return false;
                    }
                    Some(lo.family())
                }
                (Bound::Included(k) | Bound::Excluded(k), _)
                | (_, Bound::Included(k) | Bound::Excluded(k)) => Some(k.family()),
                (Bound::Unbounded, Bound::Unbounded) => None,
            };
            if let Some(fam) = skip_fam {
                if !self.supports_skip_seek_family(skip_col, fam) {
                    return false;
                }
                skip_target_family = Some(fam);
            }
        }
        let total_entries = self.len();
        if total_entries == 0 {
            return true;
        }
        let jump_cap = Self::effective_skip_jump_limit(total_entries, max_prefix_jumps);
        let mut jumps = 0usize;
        match &self.entries {
            CompositeEntries::Empty => true,
            CompositeEntries::PairScalar { f0, f1, map } => {
                if !fixed_prefix.is_empty() || seek_col != 1 || *f1 != target_family {
                    return false;
                }
                let (skip_lo, skip_hi) = match skip_bounds {
                    None => (0u64, u64::MAX),
                    Some((lo_b, hi_b)) => {
                        let lo = match lo_b {
                            Bound::Unbounded => 0u64,
                            Bound::Included(k) => {
                                let Some((fam, ord)) = canonical_key_to_scalar(k) else {
                                    return false;
                                };
                                if fam != *f0 {
                                    return false;
                                }
                                ord
                            }
                            Bound::Excluded(k) => {
                                let Some((fam, ord)) = canonical_key_to_scalar(k) else {
                                    return false;
                                };
                                if fam != *f0 {
                                    return false;
                                }
                                match ord.checked_add(1) {
                                    Some(v) => v,
                                    None => return true,
                                }
                            }
                        };
                        let hi = match hi_b {
                            Bound::Unbounded => u64::MAX,
                            Bound::Included(k) => {
                                let Some((fam, ord)) = canonical_key_to_scalar(k) else {
                                    return false;
                                };
                                if fam != *f0 {
                                    return false;
                                }
                                ord
                            }
                            Bound::Excluded(k) => {
                                let Some((fam, ord)) = canonical_key_to_scalar(k) else {
                                    return false;
                                };
                                if fam != *f0 {
                                    return false;
                                }
                                match ord.checked_sub(1) {
                                    Some(v) => v,
                                    None => return true,
                                }
                            }
                        };
                        if lo > hi {
                            return true;
                        }
                        (lo, hi)
                    }
                };
                let mut next_a = skip_lo;
                while let Some((&(cur_a, _), _)) =
                    map.range((next_a, 0u64)..=(skip_hi, u64::MAX)).next()
                {
                    jumps += 1;
                    if jumps > jump_cap {
                        return false;
                    }
                    match cur_a.checked_add(1) {
                        Some(after) if after <= skip_hi => next_a = after,
                        _ => break,
                    }
                }
                true
            }
            CompositeEntries::Generic(map) => {
                let mut prefix_lower: Bound<CompositeKey> = match skip_bounds {
                    Some((Bound::Included(lo), _)) => Bound::Included(
                        CompositeKey::from_prefix_and_tail(fixed_prefix, lo.clone()),
                    ),
                    Some((Bound::Excluded(lo), _)) => Bound::Excluded(
                        CompositeKey::after_prefix_and_tail(fixed_prefix, lo.clone()),
                    ),
                    Some((Bound::Unbounded, _)) => {
                        if skip_target_family.is_some_and(|f| f != CanonicalKeyFamily::Null) {
                            Bound::Excluded(CompositeKey::after_prefix_and_tail(
                                fixed_prefix,
                                CanonicalKey::Null,
                            ))
                        } else if fixed_prefix.is_empty() {
                            Bound::Unbounded
                        } else {
                            Bound::Included(CompositeKey::from_slice(fixed_prefix))
                        }
                    }
                    None => {
                        if fixed_prefix.is_empty() {
                            Bound::Unbounded
                        } else {
                            Bound::Included(CompositeKey::from_slice(fixed_prefix))
                        }
                    }
                };
                let prefix_upper: Bound<CompositeKey> = match skip_bounds {
                    Some((_, Bound::Included(hi))) => Bound::Excluded(
                        CompositeKey::after_prefix_and_tail(fixed_prefix, hi.clone()),
                    ),
                    Some((_, Bound::Excluded(hi))) => Bound::Excluded(
                        CompositeKey::from_prefix_and_tail(fixed_prefix, hi.clone()),
                    ),
                    Some((_, Bound::Unbounded)) | None => {
                        if fixed_prefix.is_empty() {
                            Bound::Unbounded
                        } else {
                            Bound::Excluded(CompositeKey::after_prefix(fixed_prefix))
                        }
                    }
                };
                if let (
                    Bound::Included(lo) | Bound::Excluded(lo),
                    Bound::Included(hi) | Bound::Excluded(hi),
                ) = (&prefix_lower, &prefix_upper)
                {
                    if lo > hi {
                        return true;
                    }
                }
                while let Some((first_key, _)) = map
                    .range((prefix_lower.clone(), prefix_upper.clone()))
                    .next()
                {
                    let slice = first_key.as_slice();
                    if slice.len() <= seek_col {
                        return false;
                    }
                    jumps += 1;
                    if jumps > jump_cap {
                        return false;
                    }
                    prefix_lower = Bound::Excluded(CompositeKey::after_prefix(&slice[..seek_col]));
                    if let Bound::Excluded(ref hi) | Bound::Included(ref hi) = prefix_upper {
                        if let Bound::Excluded(ref lo) = prefix_lower {
                            if lo >= hi {
                                break;
                            }
                        }
                    }
                }
                true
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
        self.build_composite_with_model(collection, columns, entities, false)
    }

    pub(crate) fn build_composite_with_model(
        &self,
        collection: &str,
        columns: &[String],
        entities: &[(EntityId, Vec<(String, Value)>)],
        is_document: bool,
    ) -> usize {
        let mut index = SortedCompositeIndex::new();
        let mut count = 0;
        for (eid, fields) in entities {
            if let Some(key) = SortedCompositeIndex::extract_composite_key_for_entity(
                columns,
                fields,
                is_document,
                *eid,
            ) {
                index.insert_key(key, *eid);
                count += 1;
            } else {
                index.unindexed_rows = index.unindexed_rows.saturating_add(1);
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

    /// Remove a resident single-column sorted index when its last backing
    /// registry entry is dropped or promoted to a disk-paged B-tree.
    pub(crate) fn drop_single(&self, collection: &str, column: &str) {
        write_unpoisoned(&self.indices).remove(&(collection.to_string(), column.to_string()));
    }

    /// Remove a resident composite sorted index when its last backing
    /// registry entry is dropped or promoted to a disk-paged B-tree.
    pub(crate) fn drop_composite(&self, collection: &str, columns: &[String]) {
        write_unpoisoned(&self.composite).remove(&(collection.to_string(), columns.to_vec()));
    }

    /// List all composite sorted index column tuples registered on `collection`.
    pub fn list_composite_columns(&self, collection: &str) -> Vec<Vec<String>> {
        let mut out: Vec<Vec<String>> = read_unpoisoned(&self.composite)
            .keys()
            .filter(|(coll, cols)| coll == collection && cols.len() >= 2)
            .map(|(_, cols)| cols.clone())
            .collect();
        out.sort();
        out
    }

    /// Execute a PG 18/19 B-Tree Skip Scan directly on a resident composite index.
    #[allow(clippy::too_many_arguments)]
    pub fn composite_skip_scan_lookup(
        &self,
        collection: &str,
        columns: &[String],
        fixed_prefix: &[CanonicalKey],
        skip_bounds: Option<(
            std::ops::Bound<&CanonicalKey>,
            std::ops::Bound<&CanonicalKey>,
        )>,
        seek_col: usize,
        seek_bounds: (
            std::ops::Bound<&CanonicalKey>,
            std::ops::Bound<&CanonicalKey>,
        ),
        limit: usize,
        max_prefix_jumps: usize,
    ) -> Option<(Vec<EntityId>, SkipScanStats)> {
        let guard = read_unpoisoned(&self.composite);
        let idx = guard.get(&(collection.to_string(), columns.to_vec()))?;
        idx.skip_scan(
            fixed_prefix,
            skip_bounds,
            seek_col,
            seek_bounds,
            limit,
            max_prefix_jumps,
        )
    }

    /// Check whether skip-scanning `columns` on `collection` stays within the
    /// leading-prefix cardinality guardrail (`EXPLAIN` truth check).
    pub fn composite_skip_scan_is_viable(
        &self,
        collection: &str,
        columns: &[String],
        fixed_prefix: &[CanonicalKey],
        skip_bounds: Option<(
            std::ops::Bound<&CanonicalKey>,
            std::ops::Bound<&CanonicalKey>,
        )>,
        seek_col: usize,
        target_family: CanonicalKeyFamily,
    ) -> bool {
        let guard = read_unpoisoned(&self.composite);
        let Some(idx) = guard.get(&(collection.to_string(), columns.to_vec())) else {
            return false;
        };
        idx.skip_scan_is_viable(
            fixed_prefix,
            skip_bounds,
            seek_col,
            target_family,
            DEFAULT_SKIP_SCAN_MAX_PREFIX_JUMPS,
        )
    }

    /// Composite prefix-eq + trailing range lookup.
    /// `columns` must match a previously-built composite index exactly.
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

    /// Composite exact prefix lookup.
    pub fn composite_prefix_eq_lookup(
        &self,
        collection: &str,
        columns: &[String],
        prefix: &[CanonicalKey],
        limit: usize,
    ) -> Option<Vec<EntityId>> {
        let guard = read_unpoisoned(&self.composite);
        let idx = guard.get(&(collection.to_string(), columns.to_vec()))?;
        Some(idx.prefix_eq(prefix, limit))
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
        self.composite_entity_update_with_model(
            collection, columns, entity_id, old_fields, new_fields, false,
        );
    }

    pub(crate) fn composite_entity_update_with_model(
        &self,
        collection: &str,
        columns: &[String],
        entity_id: EntityId,
        old_fields: &[(String, Value)],
        new_fields: &[(String, Value)],
        is_document: bool,
    ) {
        let old_tuple = SortedCompositeIndex::extract_composite_key_for_entity(
            columns,
            old_fields,
            is_document,
            entity_id,
        );
        let new_tuple = SortedCompositeIndex::extract_composite_key_for_entity(
            columns,
            new_fields,
            is_document,
            entity_id,
        );
        if old_tuple == new_tuple {
            return;
        }
        let mut guard = write_unpoisoned(&self.composite);
        let idx = match guard.get_mut(&(collection.to_string(), columns.to_vec())) {
            Some(i) => i,
            None => return,
        };
        match (old_tuple, new_tuple) {
            (Some(old), Some(new)) => {
                idx.remove_key(&old, entity_id);
                idx.insert_key(new, entity_id);
            }
            (Some(old), None) => {
                idx.remove_key(&old, entity_id);
                idx.unindexed_rows = idx.unindexed_rows.saturating_add(1);
            }
            (None, Some(new)) => {
                idx.unindexed_rows = idx.unindexed_rows.saturating_sub(1);
                idx.insert_key(new, entity_id);
            }
            (None, None) => {}
        }
    }

    /// Insert a single entity into all composite indexes registered on
    /// `collection`. Called from the entity-insert hot path alongside
    /// the existing single-column index maintenance.
    pub fn composite_entity_insert(
        &self,
        collection: &str,
        entity_id: EntityId,
        fields: &[(String, Value)],
    ) {
        let mut guard = write_unpoisoned(&self.composite);
        for ((coll, cols), idx) in guard.iter_mut() {
            if coll != collection {
                continue;
            }
            idx.insert_fields(cols, entity_id, fields);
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
        is_document: bool,
    ) {
        let mut guard = self.composite.write();
        // Borrow the existing key; do not allocate collection/column copies
        // just to address an index in the single-row path.
        if let Some((_, index)) = guard
            .iter_mut()
            .find(|((name, indexed_columns), _)| name == collection && indexed_columns == columns)
        {
            index.insert_fields_with_model(columns, entity_id, fields, is_document);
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
        self.composite_insert_batch_with_model(collection, columns, rows, false);
    }

    pub(crate) fn composite_insert_batch_with_model(
        &self,
        collection: &str,
        columns: &[String],
        rows: &[(EntityId, Vec<(String, Value)>)],
        is_document: bool,
    ) {
        let mut guard = write_unpoisoned(&self.composite);
        let Some(idx) = guard.get_mut(&(collection.to_string(), columns.to_vec())) else {
            return;
        };

        for (entity_id, fields) in rows {
            idx.insert_fields_with_model(columns, *entity_id, fields, is_document);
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
    pub(crate) fn range_lookup(
        &self,
        collection: &str,
        column: &str,
        low: CanonicalKey,
        high: CanonicalKey,
    ) -> Option<Vec<EntityId>> {
        let indices = read_unpoisoned(&self.indices);
        let key = (collection.to_string(), column.to_string());
        match indices.get(&key) {
            Some(index) => index.range(low, high),
            None => None,
        }
    }

    /// Greater-than lookup.
    pub(crate) fn gt_lookup(
        &self,
        collection: &str,
        column: &str,
        threshold: CanonicalKey,
    ) -> Option<Vec<EntityId>> {
        let indices = read_unpoisoned(&self.indices);
        let key = (collection.to_string(), column.to_string());
        match indices.get(&key) {
            Some(index) => index.greater_than(threshold),
            None => None,
        }
    }

    pub(crate) fn ge_lookup(
        &self,
        collection: &str,
        column: &str,
        threshold: CanonicalKey,
    ) -> Option<Vec<EntityId>> {
        let indices = read_unpoisoned(&self.indices);
        let key = (collection.to_string(), column.to_string());
        match indices.get(&key) {
            Some(index) => index.greater_equal(threshold),
            None => None,
        }
    }

    pub(crate) fn lt_lookup(
        &self,
        collection: &str,
        column: &str,
        threshold: CanonicalKey,
    ) -> Option<Vec<EntityId>> {
        let indices = read_unpoisoned(&self.indices);
        let key = (collection.to_string(), column.to_string());
        match indices.get(&key) {
            Some(index) => index.less_than(threshold),
            None => None,
        }
    }

    pub(crate) fn le_lookup(
        &self,
        collection: &str,
        column: &str,
        threshold: CanonicalKey,
    ) -> Option<Vec<EntityId>> {
        let indices = read_unpoisoned(&self.indices);
        let key = (collection.to_string(), column.to_string());
        match indices.get(&key) {
            Some(index) => index.less_equal(threshold),
            None => None,
        }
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

    /// Covered-query range projection: return BTree keys (= column values) for a range.
    /// No entity fetch required — the BTree key IS the column value.
    pub(crate) fn range_lookup_values(
        &self,
        collection: &str,
        column: &str,
        low: CanonicalKey,
        high: CanonicalKey,
        limit: usize,
    ) -> Option<Vec<CanonicalKey>> {
        let indices = read_unpoisoned(&self.indices);
        let key = (collection.to_string(), column.to_string());
        let idx = indices.get(&key)?;
        if !idx.supports_range_key(&low) || low.family() != high.family() {
            return None;
        }
        Some(idx.range_lookup_values((Included(low), Included(high)), limit))
    }

    /// The highest whole number in the index of `column`, or 0 if it has none.
    /// `None` without such an index.
    pub(super) fn highest_whole_number(&self, collection: &str, column: &str) -> Option<i64> {
        let indices = read_unpoisoned(&self.indices);
        let index = indices.get(&(collection.to_string(), column.to_string()))?;
        let families = [CanonicalKeyFamily::Integer, CanonicalKeyFamily::BigInt];
        let highest = families.into_iter().filter_map(|family| {
            let numbers = CanonicalKey::Signed(family, 0)..=CanonicalKey::Signed(family, i64::MAX);
            match index.entries.range(numbers).next_back()? {
                (CanonicalKey::Signed(_, number), _) => Some(*number),
                _ => None,
            }
        });
        Some(highest.max().unwrap_or(0))
    }

    /// Covered-query gt/ge/lt/le projection.
    pub(crate) fn compare_lookup_values(
        &self,
        collection: &str,
        column: &str,
        threshold: CanonicalKey,
        op: &reddb_rql::ast::CompareOp,
        limit: usize,
    ) -> Option<Vec<CanonicalKey>> {
        use reddb_rql::ast::CompareOp;
        let indices = read_unpoisoned(&self.indices);
        let key = (collection.to_string(), column.to_string());
        let idx = indices.get(&key)?;
        if !idx.supports_range_key(&threshold) {
            return None;
        }
        let values = match op {
            CompareOp::Gt => idx.range_lookup_values((Excluded(threshold), Unbounded), limit),
            CompareOp::Ge => idx.range_lookup_values((Included(threshold), Unbounded), limit),
            CompareOp::Lt => idx.range_lookup_values((Unbounded, Excluded(threshold)), limit),
            CompareOp::Le => idx.range_lookup_values((Unbounded, Included(threshold)), limit),
            _ => return None,
        };
        Some(values)
    }

    /// Covered-query IN-list projection.
    pub(crate) fn in_lookup_values(
        &self,
        collection: &str,
        column: &str,
        values: &[CanonicalKey],
        limit: usize,
    ) -> Option<Vec<CanonicalKey>> {
        let indices = read_unpoisoned(&self.indices);
        let key = (collection.to_string(), column.to_string());
        Some(indices.get(&key)?.in_lookup_values(values, limit))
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

/// Convert a canonical sorted key back to a `Value` for covered-query projection.
pub(crate) fn sorted_key_to_value(key: CanonicalKey) -> Value {
    key.into_value()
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
    #[inline]
    pub(crate) fn is_hash(&self) -> bool {
        matches!(self.method, IndexMethodKind::Hash)
    }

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
thread_local! {
    /// How often this thread searched for the index of an equality.
    pub(crate) static HASH_INDEX_SEARCHES: std::cell::Cell<usize> =
        const { std::cell::Cell::new(0) };
}

#[cfg(test)]
type MutationTestHook = std::sync::Arc<dyn Fn(&str, MutationTestPhase) + Send + Sync>;

#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum MutationTestPhase {
    BeforeUpdateTableLock,
    DmlTargetScanCandidate,
    DmlTargetSelectionStarted,
    DmlTargetsSelected,
    DmlIndexLookupStarted,
    DirectWireQueryStarted,
    IndexedReadChecked,
    DmlPostImageCandidate,
    StoragePublished,
    BeforeResultCacheInvalidation,
    TransactionWalCommitted,
    /// The log record of a change is on disk, its xid is still open.
    LoggedBeforeCommit,
    ResultCacheFormatCheckpointed,
    BeforeEvents,
    BeforeUndoTopology,
    UndoIndexRemoved,
    UndoVersionRemoved,
    DeleteVisibilityCommitted,
    CounterKeyContended,
    IndexTopologyPublishing,
    IndexTopologyDropping,
}

type PagedBtreeProviders =
    HashMap<(String, String), std::sync::Arc<super::paged_btree_index::RuntimeBtreeIndex>>;

/// Unified index store aggregating all secondary index managers.
pub struct IndexStore {
    uuid_columns: RwLock<HashMap<String, std::sync::Arc<[String]>>>,
    /// Collections declared as `CollectionModel::Document`. Indexed `"id"`
    /// extracts `document_logical_id_value(entity_id)` when `"id"` is absent
    /// from the document JSON body (`B-90c`).
    document_collections: RwLock<HashSet<String>>,
    /// Lock-free count of `document_collections` so non-document tables skip
    /// the `RwLock::read()` entirely on hot write/index paths.
    document_collections_count: AtomicUsize,
    pub hash: HashIndexManager,
    pub bitmap: BitmapIndexManager,
    cron: RwLock<HashMap<(String, String), CronIndex>>,
    pub sorted: SortedIndexManager,
    pub(super) paged_btrees: RwLock<PagedBtreeProviders>,
    pub(super) has_paged_btrees: std::sync::atomic::AtomicBool,
    /// Held for reading by a save that may copy index trees beside statements.
    pub(super) tree_copies: RwLock<()>,
    /// Registry of all created indices: (collection, index_name) → metadata
    pub(super) registry: RwLock<HashMap<(String, String), RegisteredIndex>>,
    /// Collections whose physical candidate artifacts are not authoritative.
    /// Reconciled from the catalog lifecycle outside query hot paths.
    non_queryable_collections: RwLock<HashSet<String>>,
    /// The collections among them whose indexes lack entries of stored rows.
    /// They stay unusable until the next start builds them from the rows.
    incomplete_collections: Mutex<HashSet<String>>,
    /// Lock-free count of `non_queryable_collections` so point lookups skip the
    /// `RwLock::read()` entirely when all collections are queryable (`M-14`).
    non_queryable_count: AtomicUsize,
    lifecycle_transition: Mutex<()>,
    // Keep identities stable across DROP/recreate, including queued writers.
    // The memory sampler never takes a topology lock.
    topology: RwLock<HashMap<String, super::lock_order::CollectionTopology>>,
    indexed_mutations_active: AtomicUsize,
    indexed_mutation_generation: AtomicU64,
    // Per-collection view of the same interval. A collection's secondary
    // indexes are only published by mutations of that collection, so target
    // selection on one table must not lose its indexes to writes on another.
    collection_mutations: RwLock<HashMap<String, std::sync::Arc<CollectionMutationState>>>,
    /// Monotonic per-collection secondary-index WAL LSN watermarks and
    /// event-driven wakeups for causal read-your-writes waits (ADR 0089 Step 6).
    collection_indexed_watermarks:
        RwLock<HashMap<String, std::sync::Arc<CollectionIndexedWatermark>>>,
    checkpoint_gate: std::sync::Arc<CheckpointGate>,
    /// Versions that an open UPDATE gave another unique key, with their fields.
    /// Their old key stays in the unique indexes until the UPDATE has
    /// committed: a ROLLBACK brings it back, so nobody else may take it.
    moved_keys: Mutex<HashMap<EntityId, (String, Vec<(String, Value)>)>>,
    /// Lock-free count of `moved_keys`: most transactions move no unique key.
    moved_key_count: AtomicUsize,
    /// Indexes with a wrong column name that the start could not repair.
    pub(super) unrepaired: parking_lot::RwLock<Vec<RegisteredIndex>>,
    #[cfg(test)]
    pub(super) before_build: parking_lot::Mutex<Option<std::sync::Arc<dyn Fn() + Send + Sync>>>,
    #[cfg(test)]
    pub(super) mutation_hook: parking_lot::Mutex<Option<MutationTestHook>>,
}

/// Covers the interval in which storage and secondary indexes are published.
/// Scoped to one runtime so unrelated databases do not affect each other.
pub(crate) struct IndexedMutationGuard<'a>(
    &'a IndexStore,
    std::sync::Arc<CollectionMutationState>,
    Interval,
    /// Released after the interval has been closed.
    MutationAdmission,
);

enum Interval {
    /// Entries can leave the indexes. `listed`: every row version whose
    /// entries leave is in the list of
    /// [`will_close`](crate::storage::transaction::snapshot::SnapshotManager::will_close).
    Mutation { listed: bool },
    /// The rows inserted by this xid are stored and not all indexed.
    Insert(u64),
    /// The same for the new versions of an autocommit UPDATE.
    Update(u64),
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
///
/// The gate comes before the publication fence. Whoever holds the fence
/// already does not wait here, on either side: the other side may need the
/// fence to go on, and both would wait until their time runs out.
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
        // A statement already inside and the checkpoint itself never wait: the
        // checkpoint would be waiting for them. Writes of a table with a
        // foreign key or with versions hold the fence when they come here.
        let waits = MUTATION_ADMISSIONS.with(|held| held.get() == 0)
            && !HOLDS_CHECKPOINT_GATE.with(std::cell::Cell::get)
            && !publication_fence::any_held_by_this_thread();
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
        // The checkpoint of a statement may hold the fence when it comes here.
        let wait = if publication_fence::any_held_by_this_thread() {
            std::time::Duration::ZERO
        } else {
            wait
        };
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

struct CollectionIndexedWatermark {
    indexed_lsn: AtomicU64,
    notify: std::sync::Arc<tokio::sync::Notify>,
}

impl Default for CollectionIndexedWatermark {
    fn default() -> Self {
        Self {
            indexed_lsn: AtomicU64::new(0),
            notify: std::sync::Arc::new(tokio::sync::Notify::new()),
        }
    }
}

#[derive(Default)]
pub(crate) struct CollectionMutationState {
    active: AtomicUsize,
    generation: AtomicU64,
    /// `active` and `generation` of the mutations that list nothing.
    unlisted_active: AtomicUsize,
    unlisted_generation: AtomicU64,
    /// The inserts between publishing their row and publishing its index
    /// entries.
    inserting: Publications,
    /// The autocommit UPDATEs that commit their new versions before they
    /// publish the index entries. Kept apart, because readers that do not use
    /// the list of closed versions see an UPDATE as a mutation.
    updating: Publications,
}

/// Statements whose rows can be visible before their index entries are there.
#[derive(Default)]
struct Publications {
    /// The length of `open`, to read without the lock.
    count: std::sync::atomic::AtomicU32,
    /// Xids. `0` stands for one that is not known here.
    open: parking_lot::Mutex<Vec<u64>>,
    /// Signaled when one ends, so that a reader wakes in microseconds.
    ended: parking_lot::Condvar,
}

impl Publications {
    fn begin(&self, xid: u64) {
        let mut open = self.open.lock();
        open.push(xid);
        self.count.store(open.len() as u32, Ordering::Release);
    }

    fn end(&self, xid: u64) {
        let mut open = self.open.lock();
        if let Some(position) = open.iter().position(|other| *other == xid) {
            open.swap_remove(position);
        }
        self.count.store(open.len() as u32, Ordering::Release);
        self.ended.notify_all();
    }

    /// Waits, briefly, for those that `snapshot` can see. Returns whether none
    /// of them is left.
    fn await_visible(
        &self,
        snapshot: Option<&crate::storage::transaction::snapshot::Snapshot>,
    ) -> bool {
        if self.count.load(Ordering::Acquire) == 0 {
            return true;
        }
        let visible = |open: &[u64]| {
            open.iter().any(|xid| {
                *xid == 0
                    || snapshot.is_none_or(|snapshot| {
                        *xid <= snapshot.xid && !snapshot.in_progress.contains(xid)
                    })
            })
        };
        let deadline = std::time::Instant::now() + INSERT_PUBLICATION_WAIT;
        let mut open = self.open.lock();
        while visible(&open) {
            if self.ended.wait_until(&mut open, deadline).timed_out() {
                return !visible(&open);
            }
        }
        true
    }
}

impl CollectionMutationState {
    #[inline]
    pub(crate) fn is_active(&self) -> bool {
        self.active.load(Ordering::SeqCst) != 0
    }

    #[inline]
    pub(crate) fn has_pending_inserts(&self) -> bool {
        self.inserting.count.load(Ordering::Acquire) != 0
    }

    #[inline]
    pub(crate) fn generation(&self) -> u64 {
        self.generation.load(Ordering::SeqCst)
    }
}

impl Drop for IndexedMutationGuard<'_> {
    fn drop(&mut self) {
        match self.2 {
            Interval::Insert(xid) => return self.1.inserting.end(xid),
            Interval::Update(xid) => return self.1.updating.end(xid),
            Interval::Mutation { listed: true } => {}
            Interval::Mutation { listed: false } => {
                self.1.unlisted_generation.fetch_add(1, Ordering::SeqCst);
                self.1.unlisted_active.fetch_sub(1, Ordering::SeqCst);
            }
        }
        self.1.generation.fetch_add(1, Ordering::SeqCst);
        self.1.active.fetch_sub(1, Ordering::SeqCst);
        self.0
            .indexed_mutation_generation
            .fetch_add(1, Ordering::SeqCst);
        self.0
            .indexed_mutations_active
            .fetch_sub(1, Ordering::SeqCst);
    }
}

impl IndexStore {
    pub fn new() -> Self {
        Self {
            uuid_columns: RwLock::default(),
            document_collections: RwLock::new(HashSet::new()),
            document_collections_count: AtomicUsize::new(0),
            hash: HashIndexManager::new(),
            bitmap: BitmapIndexManager::new(),
            cron: RwLock::default(),
            sorted: SortedIndexManager::new(),
            paged_btrees: RwLock::new(HashMap::new()),
            has_paged_btrees: std::sync::atomic::AtomicBool::new(false),
            tree_copies: RwLock::new(()),
            registry: RwLock::new(HashMap::new()),
            non_queryable_collections: RwLock::new(HashSet::new()),
            incomplete_collections: Mutex::new(HashSet::new()),
            non_queryable_count: AtomicUsize::new(0),
            lifecycle_transition: Mutex::new(()),
            topology: RwLock::new(HashMap::new()),
            indexed_mutations_active: AtomicUsize::new(0),
            indexed_mutation_generation: AtomicU64::new(0),
            collection_mutations: RwLock::new(HashMap::new()),
            collection_indexed_watermarks: RwLock::new(HashMap::new()),
            checkpoint_gate: std::sync::Arc::default(),
            moved_keys: Mutex::new(HashMap::new()),
            moved_key_count: AtomicUsize::new(0),
            unrepaired: parking_lot::RwLock::default(),
            #[cfg(test)]
            before_build: parking_lot::Mutex::new(None),
            #[cfg(test)]
            mutation_hook: parking_lot::Mutex::new(None),
        }
    }

    pub(crate) fn clear_all(&self) {
        let _guard = self.lifecycle_transition.lock();
        self.uuid_columns.write().clear();
        self.document_collections.write().clear();
        self.document_collections_count.store(0, Ordering::Release);
        self.hash.clear();
        self.bitmap.clear();
        self.cron.write().clear();
        self.sorted.clear();
        self.paged_btrees.write().clear();
        self.has_paged_btrees.store(false, Ordering::Release);
        self.registry.write().clear();
        self.incomplete_collections.lock().clear();
        self.non_queryable_collections.write().clear();
        self.non_queryable_count.store(0, Ordering::Release);
        self.topology.write().clear();
        self.collection_mutations.write().clear();
        let watermarks: Vec<std::sync::Arc<CollectionIndexedWatermark>> = {
            let mut guard = self.collection_indexed_watermarks.write();
            let drained: Vec<_> = guard.values().cloned().collect();
            guard.clear();
            drained
        };
        drop(_guard);
        for watermark in watermarks {
            watermark.indexed_lsn.store(0, Ordering::Release);
            std::sync::atomic::fence(Ordering::SeqCst);
            watermark.notify.notify_waiters();
        }
    }

    fn collection_indexed_watermark(
        &self,
        collection: &str,
    ) -> std::sync::Arc<CollectionIndexedWatermark> {
        if let Some(watermark) = self.collection_indexed_watermarks.read().get(collection) {
            return std::sync::Arc::clone(watermark);
        }
        std::sync::Arc::clone(
            self.collection_indexed_watermarks
                .write()
                .entry(collection.to_string())
                .or_default(),
        )
    }

    /// Monotonically advance `collection`'s secondary-index WAL LSN watermark
    /// via `fetch_max` and immediately wake any causal readers waiting on it.
    pub fn record_collection_indexed_lsn(&self, collection: &str, lsn: u64) {
        let watermark = self.collection_indexed_watermark(collection);
        let prev = watermark.indexed_lsn.fetch_max(lsn, Ordering::Release);
        if lsn > prev {
            std::sync::atomic::fence(Ordering::SeqCst);
            watermark.notify.notify_waiters();
        }
    }

    /// Return the highest WAL LSN currently reflected in `collection`'s
    /// secondary indexes (`0` if unseen).
    pub fn collection_indexed_lsn(&self, collection: &str) -> u64 {
        self.collection_indexed_watermarks
            .read()
            .get(collection)
            .map_or(0, |watermark| watermark.indexed_lsn.load(Ordering::Acquire))
    }

    /// Return the event-driven notifier signaled whenever `collection`'s
    /// secondary-index LSN advances.
    pub fn collection_indexed_notify(
        &self,
        collection: &str,
    ) -> std::sync::Arc<tokio::sync::Notify> {
        std::sync::Arc::clone(&self.collection_indexed_watermark(collection).notify)
    }

    /// Asynchronously wait up to `timeout` for `collection`'s secondary-index
    /// LSN watermark to reach at least `min_lsn`, waking immediately without
    /// polling whenever `record_collection_indexed_lsn` advances it.
    pub async fn wait_for_collection_indexed_lsn(
        &self,
        collection: &str,
        min_lsn: u64,
        timeout: std::time::Duration,
    ) -> bool {
        if self.collection_indexed_lsn(collection) >= min_lsn {
            return true;
        }
        if timeout.is_zero() {
            return false;
        }
        let watermark = self.collection_indexed_watermark(collection);
        let wait_fut = async {
            loop {
                let notified = watermark.notify.notified();
                tokio::pin!(notified);
                let _ = notified.as_mut().enable();
                std::sync::atomic::fence(Ordering::SeqCst);
                if watermark.indexed_lsn.load(Ordering::Acquire) >= min_lsn {
                    return true;
                }
                notified.await;
            }
        };
        match tokio::time::timeout(timeout, wait_fut).await {
            Ok(reached) => reached,
            Err(_) => watermark.indexed_lsn.load(Ordering::Acquire) >= min_lsn,
        }
    }

    pub(super) fn bind_uuid_columns(&self, collection: &str, db: &crate::storage::RedDB) {
        let names = declared_uuid_columns(db, collection);
        let mut columns = self.uuid_columns.write();
        if names.is_empty() {
            columns.remove(collection);
        } else {
            columns.insert(collection.to_owned(), names);
        }
        drop(columns);
        let is_document = db
            .collection_contract(collection)
            .is_some_and(|c| c.declared_model == crate::catalog::CollectionModel::Document);
        let mut docs = self.document_collections.write();
        if is_document {
            docs.insert(collection.to_owned());
        } else {
            docs.remove(collection);
        }
        self.document_collections_count
            .store(docs.len(), Ordering::Release);
    }

    #[inline]
    pub(crate) fn is_document_collection(&self, collection: &str) -> bool {
        if self.document_collections_count.load(Ordering::Acquire) == 0 {
            return false;
        }
        self.document_collections.read().contains(collection)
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

    /// The value under which the index holds `value`, if it is another one.
    pub(crate) fn bind_column_value(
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

    #[cfg(test)]
    pub(crate) fn checkpoint_closed_the_gate(&self) -> bool {
        self.checkpoint_gate.state.lock().checkpoint
    }

    pub(crate) fn begin_indexed_mutation(&self, collection: &str) -> IndexedMutationGuard<'_> {
        self.begin_mutation(collection, false)
    }

    /// [`begin_indexed_mutation`](Self::begin_indexed_mutation) for a change of
    /// table rows that lists every version whose index entries leave, or
    /// whose rollback they come back by. A reader that takes the list into
    /// account does not have to give up the indexes because of it.
    pub(crate) fn begin_listed_mutation(&self, collection: &str) -> IndexedMutationGuard<'_> {
        self.begin_mutation(collection, true)
    }

    fn begin_mutation(&self, collection: &str, listed: bool) -> IndexedMutationGuard<'_> {
        let admission = self.admit_mutation();
        let state = self.collection_mutation_state(collection);
        self.indexed_mutations_active.fetch_add(1, Ordering::SeqCst);
        self.indexed_mutation_generation
            .fetch_add(1, Ordering::SeqCst);
        state.active.fetch_add(1, Ordering::SeqCst);
        state.generation.fetch_add(1, Ordering::SeqCst);
        if !listed {
            state.unlisted_active.fetch_add(1, Ordering::SeqCst);
            state.unlisted_generation.fetch_add(1, Ordering::SeqCst);
        }
        IndexedMutationGuard(self, state, Interval::Mutation { listed }, admission)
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
        state.inserting.begin(xid);
        IndexedMutationGuard(self, state, Interval::Insert(xid), admission)
    }

    /// The window in which the new versions of an autocommit UPDATE can be
    /// committed and their index entries are not there yet. `xid` is the first
    /// one the statement commits. Unlike the mutation it is a part of, it only
    /// concerns readers whose snapshot sees `xid`.
    pub(crate) fn begin_update_publication(
        &self,
        collection: &str,
        xid: u64,
    ) -> IndexedMutationGuard<'_> {
        let admission = self.admit_mutation();
        let state = self.collection_mutation_state(collection);
        state.updating.begin(xid);
        IndexedMutationGuard(self, state, Interval::Update(xid), admission)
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
        state.inserting.await_visible(snapshot)
    }

    /// [`await_insert_publications`](Self::await_insert_publications) for the
    /// new versions of autocommit UPDATEs.
    pub(crate) fn await_update_publications(
        &self,
        collection: &str,
        snapshot: &crate::storage::transaction::snapshot::Snapshot,
    ) -> bool {
        let state = self.collection_mutations.read().get(collection).cloned();
        state.is_none_or(|state| state.updating.await_visible(Some(snapshot)))
    }

    /// The generation of the mutations of `collection` that list nothing, or
    /// `None` while one is active. If two answers are the same, none was
    /// active in between.
    pub(crate) fn unlisted_mutation_generation(&self, collection: &str) -> Option<u64> {
        let states = self.collection_mutations.read();
        let mut generation = 0u64;
        for key in [collection, UNSCOPED_MUTATION] {
            if let Some(state) = states.get(key) {
                // The generation first: a mutation that begins in between is
                // then active, or it has moved the generation once more.
                generation =
                    generation.wrapping_add(state.unlisted_generation.load(Ordering::SeqCst));
                if state.unlisted_active.load(Ordering::SeqCst) != 0 {
                    return None;
                }
            }
        }
        Some(generation)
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

    /// Whether any insert is currently in its index-publication window on
    /// `collection` (lock-free atomic check on `CollectionMutationState`).
    pub(crate) fn has_pending_insert_publications(&self, collection: &str) -> bool {
        self.collection_mutations
            .read()
            .get(collection)
            .is_some_and(|state| state.has_pending_inserts())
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

    /// Pre-resolve `(collection_state, unscoped_state)` `Arc` handles once per
    /// cached plan so hot point reads never touch `collection_mutations.read()` (`M-14`).
    pub(crate) fn collection_mutation_handles(
        &self,
        collection: &str,
    ) -> (
        std::sync::Arc<CollectionMutationState>,
        std::sync::Arc<CollectionMutationState>,
    ) {
        (
            self.collection_mutation_state(collection),
            self.collection_mutation_state(UNSCOPED_MUTATION),
        )
    }

    pub(crate) fn collection_indexes_queryable(&self, collection: &str) -> bool {
        if self.non_queryable_count.load(Ordering::Acquire) == 0 {
            return true;
        }
        !self.non_queryable_collections.read().contains(collection)
    }

    pub(crate) fn lifecycle_transition(&self) -> MutexGuard<'_, ()> {
        self.lifecycle_transition.lock()
    }

    pub(crate) fn mark_collection_non_queryable(&self, collection: &str) {
        let mut set = self.non_queryable_collections.write();
        set.insert(collection.to_string());
        self.non_queryable_count.store(set.len(), Ordering::Release);
    }

    /// Stored rows of `collection` could not get their index entries.
    pub(crate) fn mark_collection_incomplete(&self, collection: &str) {
        self.incomplete_collections
            .lock()
            .insert(collection.to_string());
        self.mark_collection_non_queryable(collection);
    }

    /// `collection` is dropped. A new one of that name begins with new indexes.
    pub(crate) fn forget_incomplete_collection(&self, collection: &str) {
        if self.non_queryable_count.load(Ordering::Acquire) == 0
            || !self.incomplete_collections.lock().remove(collection)
        {
            return;
        }
        let mut set = self.non_queryable_collections.write();
        set.remove(collection);
        self.non_queryable_count.store(set.len(), Ordering::Release);
    }

    pub(crate) fn replace_non_queryable_collections(
        &self,
        collections: impl IntoIterator<Item = String>,
    ) -> bool {
        let mut next: HashSet<String> = collections.into_iter().collect();
        let mut current = self.non_queryable_collections.write();
        // With the write lock held, so that no new mark is overwritten.
        next.extend(self.incomplete_collections.lock().iter().cloned());
        if *current == next {
            return false;
        }
        *current = next;
        self.non_queryable_count
            .store(current.len(), Ordering::Release);
        true
    }

    /// Install the one private BTREE and its optional equality backing under
    /// the collection topology fence. Other names on the table stay intact.
    pub(super) fn publish_concurrent_btree(&self, table: &str, prepared: Self) {
        let _publication = self.begin_indexed_mutation(table);
        let prepared_lsn = prepared.collection_indexed_lsn(table);
        let mut registry = self.registry.write();
        {
            let mut docs = self.document_collections.write();
            docs.extend(prepared.document_collections.into_inner());
            self.document_collections_count
                .store(docs.len(), Ordering::Release);
        }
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
        drop(registry);
        drop(_publication);
        if prepared_lsn > 0 {
            self.record_collection_indexed_lsn(table, prepared_lsn);
        }
    }

    /// The caller exclusively fences collection topology until publication.
    /// No live backing is changed until the complete replacement is ready.
    pub(crate) fn replace_collection_from(&self, collection: &str, prepared: Self) {
        let _indexed_mutation = self.begin_indexed_mutation(collection);
        let prepared_lsn = prepared.collection_indexed_lsn(collection);
        let mut registry = self.registry.write();
        {
            let mut columns = self.uuid_columns.write();
            columns.remove(collection);
            columns.extend(prepared.uuid_columns.into_inner());
        }
        {
            let mut docs = self.document_collections.write();
            docs.remove(collection);
            docs.extend(prepared.document_collections.into_inner());
            self.document_collections_count
                .store(docs.len(), Ordering::Release);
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
        drop(paged);
        drop(composite);
        drop(sorted);
        drop(registry);
        drop(_indexed_mutation);
        if prepared_lsn > 0 {
            self.record_collection_indexed_lsn(collection, prepared_lsn);
        }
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
    /// See `lock_order` for what may be held when taking it.
    pub(crate) fn collection_topology_lock(
        &self,
        collection: &str,
    ) -> super::lock_order::CollectionTopology {
        if let Some(lock) = self.topology.read().get(collection) {
            return lock.clone();
        }
        self.topology
            .write()
            .entry(collection.to_string())
            .or_default()
            .clone()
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
            growth =
                std::mem::size_of::<crate::storage::unified::hash_index::ShardedHashIndex>() as u64;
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

    /// Zero-allocation growth estimator for private boot-time index restoration
    /// (`B-72c`). Enforces the same per-row `read_bytes_max` workspace bound as
    /// `for_each_index_row` while borrowing columnar values directly without
    /// cloning `Vec<(String, Value)>` per row or re-acquiring `self.registry`.
    pub(crate) fn estimate_collection_restore_growth(
        &self,
        collection: &str,
        manager: &crate::storage::unified::SegmentManager,
        read_bytes_max: usize,
    ) -> crate::api::RedDBResult<(u64, usize)> {
        let registry = self.registry.read();
        let relevant: Vec<&RegisteredIndex> = registry
            .values()
            .filter(|idx| idx.collection == collection && !self.index_is_paged(idx))
            .collect();
        if relevant.is_empty() {
            return Ok((0, 0));
        }
        let primary_schema = manager.column_schema();
        let body_slot = primary_schema
            .as_ref()
            .and_then(|s| s.iter().position(|c| c == "body"));
        let resolved_slots: Vec<Vec<Option<usize>>> = relevant
            .iter()
            .map(|idx| {
                idx.columns
                    .iter()
                    .map(|col| {
                        if col.contains('.') {
                            None
                        } else {
                            primary_schema
                                .as_ref()
                                .and_then(|s| s.iter().position(|c| c == col))
                        }
                    })
                    .collect()
            })
            .collect();

        let is_document = self.is_document_collection(collection);
        let canonical_bytes = std::mem::size_of::<CanonicalKey>() as u64;
        let check_row_bytes =
            manager.has_backing() || manager.resident_bytes() > read_bytes_max as u64;
        let mut growth = 0u64;
        let mut row_count = 0usize;
        let mut failure: Option<crate::api::RedDBError> = None;

        manager.try_for_each_entity(read_bytes_max, |entity| {
            if !matches!(
                entity.kind,
                crate::storage::EntityKind::TableRow { .. }
                    | crate::storage::EntityKind::TimeSeriesPoint(_)
            ) {
                return true;
            }
            if check_row_bytes {
                let required_bytes = crate::storage::unified::memory_size::entity_bytes(entity);
                if required_bytes > read_bytes_max {
                    failure = Some(crate::api::RedDBError::InvalidOperation(format!(
                        "index backfill row needs {required_bytes} bytes; workspace row limit is {read_bytes_max}"
                    )));
                    return false;
                }
            }
            if let crate::storage::EntityData::TimeSeries(point) = &entity.data {
                row_count += 1;
                for index in &relevant {
                    let columns = index.columns.iter();
                    let fields: Vec<_> = columns
                        .filter_map(|column| {
                            let value = index_field_value_of_point(point, column)?;
                            Some((column.clone(), value.into_owned()))
                        })
                        .collect();
                    growth =
                        growth.saturating_add(estimate_registered_index_growth(index, &fields));
                }
                return true;
            }
            let crate::storage::EntityData::Row(row) = &entity.data else {
                return true;
            };
            row_count += 1;
            let row_has_json_body = matches!(
                resolve_direct_row_field(row, primary_schema.as_ref(), "body", body_slot),
                Some(Value::Json(_))
            );
            for (idx, slots) in relevant.iter().zip(resolved_slots.iter()) {
                if matches!(idx.method, IndexMethodKind::BTree | IndexMethodKind::Hash)
                    && idx.columns.len() > 1
                {
                    let mut entry_growth = Some(INDEX_GROWTH_ENTRY_BYTES);
                    for (col, &slot) in idx.columns.iter().zip(slots.iter()) {
                        let Some(val) =
                            resolve_direct_row_field(row, primary_schema.as_ref(), col, slot)
                        else {
                            entry_growth = None;
                            break;
                        };
                        if let Some(acc) = entry_growth.as_mut() {
                            *acc = acc
                                .saturating_add(canonical_bytes)
                                .saturating_add(value_to_bytes_len(val).max(16));
                        }
                    }
                    let mut delta = entry_growth.unwrap_or(0);
                    if matches!(idx.method, IndexMethodKind::BTree) && idx.unique {
                        delta = delta.saturating_mul(2);
                    }
                    growth = growth.saturating_add(delta);
                    continue;
                }
                let Some(col) = idx.columns.first() else {
                    continue;
                };
                let slot = slots.first().copied().flatten();
                let resolved: Option<Cow<'_, Value>> =
                    if row_has_json_body || col.contains('.') || is_document {
                        index_field_value_from_entity(col, is_document, entity.logical_id(), |name| {
                            row.get_field(name)
                        })
                    } else {
                        resolve_direct_row_field(row, primary_schema.as_ref(), col, slot)
                            .map(Cow::Borrowed)
                    };
                let Some(val) = resolved.as_deref() else {
                    continue;
                };
                let delta = match idx.method {
                    IndexMethodKind::Cron => CronIndex::growth(val),
                    IndexMethodKind::H3 { .. } => INDEX_GROWTH_ENTRY_BYTES
                        .saturating_add(canonical_bytes)
                        .saturating_add(16),
                    IndexMethodKind::Hash | IndexMethodKind::Bitmap => {
                        estimate_index_entry_bytes(val)
                    }
                    IndexMethodKind::BTree => {
                        let key_bytes = value_to_bytes_len(val);
                        INDEX_GROWTH_ENTRY_BYTES
                            .saturating_add(key_bytes)
                            .saturating_add(INDEX_GROWTH_ENTRY_BYTES)
                            .saturating_add(canonical_bytes)
                            .saturating_add(key_bytes.max(16))
                    }
                };
                growth = growth.saturating_add(delta);
            }
            true
        })?;
        if let Some(err) = failure {
            return Err(err);
        }
        Ok((growth, row_count))
    }

    /// Zero-allocation single-lock bulk backfill for private boot-time index
    /// restoration (`B-72c`). Returns `Ok(true)` when all resident indexes on
    /// `collection` were populated directly; returns `Ok(false)` (leaving
    /// indexes untouched) when an exotic index shape requires the generic
    /// named-field fallback.
    pub(crate) fn try_backfill_collection_restore_direct(
        &self,
        collection: &str,
        manager: &crate::storage::unified::SegmentManager,
        read_bytes_max: usize,
        expected_rows: usize,
    ) -> crate::api::RedDBResult<bool> {
        let registry = self.registry.read();
        let relevant: Vec<&RegisteredIndex> = registry
            .values()
            .filter(|idx| idx.collection == collection && !self.index_is_paged(idx))
            .collect();
        if relevant.is_empty() {
            return Ok(true);
        }
        let all_direct = relevant.iter().all(|idx| {
            if idx.columns.is_empty() || idx.columns.iter().any(|c| c.contains('.')) {
                return false;
            }
            match idx.method {
                IndexMethodKind::Hash | IndexMethodKind::Bitmap => idx.columns.len() == 1,
                IndexMethodKind::BTree => {
                    idx.columns.len() == 1 || (idx.columns.len() == 2 && !idx.unique)
                }
                IndexMethodKind::Cron | IndexMethodKind::H3 { .. } => false,
            }
        });
        if !all_direct {
            return Ok(false);
        }
        // Only table rows take the short way. A time series has only points,
        // so its first one tells.
        let mut points = false;
        manager.try_for_each_entity(read_bytes_max, |entity| {
            points = matches!(entity.kind, crate::storage::EntityKind::TimeSeriesPoint(_));
            false
        })?;
        if points {
            return Ok(false);
        }

        let uuid_cols = self.uuid_columns.read().get(collection).cloned();
        let primary_schema = manager.column_schema();
        // Single-source document collections store indexed fields inside a JSON
        // `body` column rather than top-level slots; route them to the generic
        // fallback so `index_field_value` handles body extraction identically.
        if self.is_document_collection(collection)
            || primary_schema
                .as_ref()
                .is_some_and(|s| s.iter().any(|c| c == "body"))
            || manager.has_observed_row_field("body")
        {
            return Ok(false);
        }
        let coerce_if_uuid = |col: &str, val: &Value| -> Option<Value> {
            let names = uuid_cols.as_deref()?;
            if let Value::Text(text) = val {
                if names.iter().any(|n| n == col) {
                    return reddb_types::coerce::coerce(
                        text.as_ref(),
                        reddb_types::DataType::Uuid,
                        None,
                    )
                    .ok();
                }
            }
            None
        };

        let check_row_bytes = manager.has_backing();
        for idx in &relevant {
            match idx.method {
                IndexMethodKind::Hash => {
                    let col = idx.columns[0].as_str();
                    let slot = primary_schema
                        .as_ref()
                        .and_then(|s| s.iter().position(|c| c == col));
                    let mut failure: Option<crate::api::RedDBError> = None;
                    let mut stack = [0u8; 16];
                    self.hash
                        .with_index_mut(collection, &idx.name, |hash_index| {
                            hash_index.reserve(expected_rows);
                            if let Err(err) = manager.try_for_each_entity(read_bytes_max, |entity| {
                                if !matches!(
                                    entity.kind,
                                    crate::storage::EntityKind::TableRow { .. }
                                ) {
                                    return true;
                                }
                                if check_row_bytes {
                                    let required_bytes =
                                        crate::storage::unified::memory_size::entity_bytes(entity);
                                    if required_bytes > read_bytes_max {
                                        failure = Some(crate::api::RedDBError::InvalidOperation(
                                            format!(
                                                "index backfill row needs {required_bytes} bytes; workspace row limit is {read_bytes_max}"
                                            ),
                                        ));
                                        return false;
                                    }
                                }
                                let crate::storage::EntityData::Row(row) = &entity.data else {
                                    return true;
                                };
                                let Some(raw_val) = resolve_direct_row_field(
                                    row,
                                    primary_schema.as_ref(),
                                    col,
                                    slot,
                                ) else {
                                    return true;
                                };
                                let coerced = coerce_if_uuid(col, raw_val);
                                let value = coerced.as_ref().unwrap_or(raw_val);
                                if idx.unique && matches!(value, Value::Null) {
                                    return true;
                                }
                                let key = value_to_bytes_cow(value, &mut stack);
                                if let Err(err) = hash_index.insert_slice(&key, entity.id) {
                                    failure = Some(crate::api::RedDBError::Internal(
                                        err.to_string(),
                                    ));
                                    return false;
                                }
                                true
                            }) {
                                failure = Some(crate::api::RedDBError::from(err));
                            }
                            Ok(())
                        })
                        .map_err(|err| crate::api::RedDBError::Internal(err.to_string()))?;
                    if let Some(err) = failure {
                        return Err(err);
                    }
                }
                IndexMethodKind::BTree if idx.columns.len() == 1 => {
                    let col = idx.columns[0].as_str();
                    let slot = primary_schema
                        .as_ref()
                        .and_then(|s| s.iter().position(|c| c == col));
                    let mut name_buf = [0u8; 128];
                    let pocket = hash_pocket_name_cow(&idx.name, &mut name_buf);
                    let mut failure: Option<crate::api::RedDBError> = None;
                    let mut saw_value = false;
                    let mut stack = [0u8; 16];
                    let found = self.sorted.with_index_mut(collection, col, |sorted_index| {
                        let hash_res = self.hash.with_index_mut(collection, &pocket, |hash_index| {
                            hash_index.reserve(expected_rows);
                            if let Err(err) = manager.try_for_each_entity(read_bytes_max, |entity| {
                                if !matches!(
                                    entity.kind,
                                    crate::storage::EntityKind::TableRow { .. }
                                ) {
                                    return true;
                                }
                                if check_row_bytes {
                                    let required_bytes =
                                        crate::storage::unified::memory_size::entity_bytes(entity);
                                    if required_bytes > read_bytes_max {
                                        failure = Some(crate::api::RedDBError::InvalidOperation(
                                            format!(
                                                "index backfill row needs {required_bytes} bytes; workspace row limit is {read_bytes_max}"
                                            ),
                                        ));
                                        return false;
                                    }
                                }
                                let crate::storage::EntityData::Row(row) = &entity.data else {
                                    return true;
                                };
                                let Some(raw_val) = resolve_direct_row_field(
                                    row,
                                    primary_schema.as_ref(),
                                    col,
                                    slot,
                                ) else {
                                    return true;
                                };
                                saw_value = true;
                                let coerced = coerce_if_uuid(col, raw_val);
                                let value = coerced.as_ref().unwrap_or(raw_val);
                                SortedIndexManager::insert_into_index(
                                    sorted_index,
                                    value,
                                    entity.id,
                                );
                                let key = value_to_bytes_cow(value, &mut stack);
                                if let Err(err) = hash_index.insert_slice(&key, entity.id) {
                                    failure = Some(crate::api::RedDBError::Internal(
                                        err.to_string(),
                                    ));
                                    return false;
                                }
                                true
                            }) {
                                failure = Some(crate::api::RedDBError::from(err));
                            }
                            Ok(())
                        });
                        if let Err(err) = hash_res {
                            if failure.is_none() {
                                failure = Some(crate::api::RedDBError::Internal(err.to_string()));
                            }
                        }
                    });
                    if let Some(err) = failure {
                        return Err(err);
                    }
                    if !found {
                        let mut any_row_has_col = false;
                        manager.try_for_each_entity(read_bytes_max, |entity| {
                            if let crate::storage::EntityData::Row(row) = &entity.data {
                                if resolve_direct_row_field(row, primary_schema.as_ref(), col, slot)
                                    .is_some()
                                {
                                    any_row_has_col = true;
                                    return false;
                                }
                            }
                            true
                        })?;
                        if any_row_has_col || saw_value {
                            return Err(crate::api::RedDBError::Internal(format!(
                                "sorted index for collection '{collection}' column '{col}' was not found"
                            )));
                        }
                    }
                }
                IndexMethodKind::BTree if idx.columns.len() == 2 => {
                    let c0_name = idx.columns[0].as_str();
                    let c1_name = idx.columns[1].as_str();
                    let s0 = primary_schema
                        .as_ref()
                        .and_then(|s| s.iter().position(|c| c == c0_name));
                    let s1 = primary_schema
                        .as_ref()
                        .and_then(|s| s.iter().position(|c| c == c1_name));
                    let mut failure: Option<crate::api::RedDBError> = None;
                    self.sorted
                        .with_composite_index_mut(collection, &idx.columns, |comp| {
                            if let Err(err) = manager.try_for_each_entity(read_bytes_max, |entity| {
                                if !matches!(
                                    entity.kind,
                                    crate::storage::EntityKind::TableRow { .. }
                                ) {
                                    return true;
                                }
                                if check_row_bytes {
                                    let required_bytes =
                                        crate::storage::unified::memory_size::entity_bytes(entity);
                                    if required_bytes > read_bytes_max {
                                        failure = Some(crate::api::RedDBError::InvalidOperation(
                                            format!(
                                                "index backfill row needs {required_bytes} bytes; workspace row limit is {read_bytes_max}"
                                            ),
                                        ));
                                        return false;
                                    }
                                }
                                let crate::storage::EntityData::Row(row) = &entity.data else {
                                    return true;
                                };
                                let Some(raw0) = resolve_direct_row_field(
                                    row,
                                    primary_schema.as_ref(),
                                    c0_name,
                                    s0,
                                ) else {
                                    return true;
                                };
                                let Some(raw1) = resolve_direct_row_field(
                                    row,
                                    primary_schema.as_ref(),
                                    c1_name,
                                    s1,
                                ) else {
                                    return true;
                                };
                                let c0 = coerce_if_uuid(c0_name, raw0);
                                let c1 = coerce_if_uuid(c1_name, raw1);
                                comp.insert_pair_values(
                                    c0.as_ref().unwrap_or(raw0),
                                    c1.as_ref().unwrap_or(raw1),
                                    entity.id,
                                );
                                true
                            }) {
                                failure = Some(crate::api::RedDBError::from(err));
                            }
                        });
                    if let Some(err) = failure {
                        return Err(err);
                    }
                }
                IndexMethodKind::Bitmap => {
                    let col = idx.columns[0].as_str();
                    let slot = primary_schema
                        .as_ref()
                        .and_then(|s| s.iter().position(|c| c == col));
                    let mut failure: Option<crate::api::RedDBError> = None;
                    let mut stack = [0u8; 16];
                    manager.try_for_each_entity(read_bytes_max, |entity| {
                        if !matches!(entity.kind, crate::storage::EntityKind::TableRow { .. }) {
                            return true;
                        }
                        if check_row_bytes {
                            let required_bytes =
                                crate::storage::unified::memory_size::entity_bytes(entity);
                            if required_bytes > read_bytes_max {
                                failure = Some(crate::api::RedDBError::InvalidOperation(format!(
                                    "index backfill row needs {required_bytes} bytes; workspace row limit is {read_bytes_max}"
                                )));
                                return false;
                            }
                        }
                        let crate::storage::EntityData::Row(row) = &entity.data else {
                            return true;
                        };
                        let Some(raw_val) =
                            resolve_direct_row_field(row, primary_schema.as_ref(), col, slot)
                        else {
                            return true;
                        };
                        let coerced = coerce_if_uuid(col, raw_val);
                        let value = coerced.as_ref().unwrap_or(raw_val);
                        let key = value_to_bytes_cow(value, &mut stack);
                        if let Err(err) = self.bitmap.insert(collection, col, entity.id, &key) {
                            failure = Some(crate::api::RedDBError::Internal(err.to_string()));
                            return false;
                        }
                        true
                    })?;
                    if let Some(err) = failure {
                        return Err(err);
                    }
                }
                _ => return Ok(false),
            }
        }
        Ok(true)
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
            growth =
                std::mem::size_of::<crate::storage::unified::hash_index::ShardedHashIndex>() as u64;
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
        let is_document = self.is_document_collection(collection);
        let col = columns.first().map(|s| s.as_str()).unwrap_or("");
        check_path_columns(columns)?;

        match method {
            IndexMethodKind::Cron => {
                if unique || columns.len() != 1 {
                    return Err("USING CRON requires a single non-unique CRON column".into());
                }
                let mut index = CronIndex::default();
                for (id, fields) in entities {
                    if let Some(value) = index_field_value_for_entity(fields, col, is_document, *id)
                    {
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
                        // Admission enforces UNIQUE. The index can have one key
                        // for two versions, of which only one can stay.
                        unique: false,
                    })
                    .map_err(|e| e.to_string())?;

                // Index existing entities
                let mut count = 0;
                for (entity_id, fields) in entities {
                    let key = if unique {
                        unique_index_key_for_entity(columns, fields, is_document, *entity_id)
                    } else {
                        hash_index_key_for_entity(columns, fields, is_document, *entity_id)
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
                    if let Some(value) =
                        index_field_value_for_entity(fields, col, is_document, *entity_id)
                    {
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
                    let count = self.sorted.build_composite_with_model(
                        collection,
                        columns,
                        entities,
                        is_document,
                    );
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
                            if let Some(key) =
                                hash_index_key_for_entity(columns, fields, is_document, *entity_id)
                            {
                                self.hash
                                    .insert(collection, &pocket, key, *entity_id)
                                    .map_err(|err| err.to_string())?;
                            }
                        }
                    }
                    return Ok(count);
                }
                // Build sorted in-memory index for range scans (single col).
                // Derive the indexed value for every row via `index_field_value_for_entity`,
                // which resolves a bare promoted field (or a dotted path) from
                // the document body when it is no longer a materialised column
                // (single source of truth), and falls back to the document
                // logical ID when `"id"` is absent from a Document body.
                let derived_entities = derive_index_entities_for_column(entities, col, is_document);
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
                    if let Some(value) =
                        index_field_value_for_entity(fields, col, is_document, *entity_id)
                    {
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
                IndexMethodKind::BTree => {
                    self.drop_unused_sorted(&registry, collection, &info.columns);
                    self.hash.drop_index(collection, &format!("{name}_hash"))
                }
                IndexMethodKind::H3 { .. } => false,
            };
            true
        } else {
            false
        }
    }

    /// Remove the sorted keys of `columns` from memory unless an index in
    /// memory still updates them. An index on disk does not, so a lookup would
    /// miss the rows written since and find others by their old value.
    pub(super) fn drop_unused_sorted(
        &self,
        registry: &HashMap<(String, String), RegisteredIndex>,
        collection: &str,
        columns: &[String],
    ) {
        let in_use = registry.values().any(|index| {
            index.collection == collection
                && index.columns == columns
                && matches!(
                    index.method,
                    IndexMethodKind::BTree | IndexMethodKind::H3 { .. }
                )
                && !self.index_is_paged(index)
        });
        match columns {
            _ if in_use => {}
            [column] => self.sorted.drop_single(collection, column),
            _ => self.sorted.drop_composite(collection, columns),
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

    /// Lookup entity IDs via bitmap index for a collection.column = value
    pub fn bitmap_lookup(
        &self,
        collection: &str,
        column: &str,
        value: &[u8],
    ) -> Result<Vec<EntityId>, String> {
        self.bitmap
            .lookup(collection, column, value)
            .map_err(|err| err.to_string())
    }

    /// Count via bitmap (O(1))
    pub fn bitmap_count(
        &self,
        collection: &str,
        column: &str,
        value: &[u8],
    ) -> Result<u64, String> {
        self.bitmap
            .count(collection, column, value)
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
        #[cfg(test)]
        HASH_INDEX_SEARCHES.with(|searches| searches.set(searches.get() + 1));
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

        let is_document = self.is_document_collection(collection);
        for idx in &relevant {
            if self.index_is_paged(idx) {
                continue;
            }
            let composite_btree =
                matches!(idx.method, IndexMethodKind::BTree) && idx.columns.len() > 1;
            if composite_btree {
                self.sorted.composite_insert_batch_with_model(
                    collection,
                    &idx.columns,
                    rows,
                    is_document,
                );
            }

            // Composite HASH / UNIQUE BTREE keys span several columns.
            if let Some(pocket) = idx.composite_key_pocket() {
                self.hash
                    .with_index_mut(collection, &pocket, |hash_index| {
                        hash_index.reserve(rows.len());
                        for (entity_id, fields) in rows {
                            if let Some(key) = hash_index_key_for_entity(
                                &idx.columns,
                                fields,
                                is_document,
                                *entity_id,
                            ) {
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
                                if let Some(value) = index_field_value_for_entity(
                                    fields,
                                    col,
                                    is_document,
                                    *entity_id,
                                ) {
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
                            if let Some(value) =
                                index_field_value_for_entity(fields, col, is_document, *entity_id)
                            {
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
                        if rows.iter().any(|(entity_id, fields)| {
                            index_field_value_for_entity(fields, col, is_document, *entity_id)
                                .is_some()
                        }) {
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
                                if let Some(value) = index_field_value_for_entity(
                                    fields,
                                    col,
                                    is_document,
                                    *entity_id,
                                ) {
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
                        if let Some(value) =
                            index_field_value_for_entity(fields, col, is_document, *entity_id)
                        {
                            self.update_cron_postings(idx, *entity_id, value.as_ref(), true)?;
                        }
                    }
                }
                IndexMethodKind::Bitmap => {
                    let mut stack = [0u8; 16];
                    for (entity_id, fields) in rows {
                        if let Some(value) =
                            index_field_value_for_entity(fields, col, is_document, *entity_id)
                        {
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
                            if let Some(value) =
                                index_field_value_for_entity(fields, col, is_document, *entity_id)
                            {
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
        if has_legacy_uuid || self.is_document_collection(collection) {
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

        // Fall back to named-field helper only for rare >2-col, unique composite,
        // or body-path non-paged indexes. Check before updating paged overlays so
        // fallback never double-inserts into paged overlays, and drop `registry`
        // before locking paged overlays to preserve lock ordering (`B-35a`).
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

        let (has_non_paged_relevant, fallback_needed) = {
            let registry = self.registry.read();
            let mut any_non_paged = false;
            let mut fallback = false;
            for idx in registry.values().filter(|idx| idx.collection == collection) {
                if self.index_is_paged(idx) {
                    continue;
                }
                any_non_paged = true;
                if needs_named_fallback(idx) {
                    fallback = true;
                    break;
                }
            }
            (any_non_paged, fallback)
        };

        if fallback_needed {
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

        if has_paged {
            // Update paged B-tree and paged HASH overlays directly from columnar
            // values with zero `Vec<(String, Value)>` clones (`B-35a`).
            self.paged_btree_overlay_insert_columnar_batch(collection, ids, schema, rows)?;
            self.hash
                .paged_overlay_insert_columnar_batch(collection, ids, schema, rows);
        }

        if !has_non_paged_relevant {
            return Ok(());
        }

        let registry = self.registry.read();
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
        let has_uuid = self.uuid_columns.read().contains_key(collection);
        if has_uuid || self.is_document_collection(collection) {
            for entity in entities {
                let fields = crate::application::ports::entity_row_fields_snapshot(entity);
                self.index_entity_delete_with_logical_id(
                    collection,
                    entity.id,
                    entity.logical_id(),
                    &fields,
                )?;
            }
            return Ok(());
        }
        let registry = self.registry.read();
        let relevant: Vec<&RegisteredIndex> = registry
            .values()
            .filter(|idx| idx.collection == collection)
            .collect();
        if relevant.is_empty() {
            return Ok(());
        }
        let collection_has_paged = relevant.iter().any(|idx| self.index_is_paged(idx));
        if collection_has_paged {
            drop(registry);
            for entity in entities {
                let fields = crate::application::ports::entity_row_fields_snapshot(entity);
                self.index_entity_delete(collection, entity.id, &fields)?;
            }
            return Ok(());
        }

        // Fast direct lookup of a single-column value on a `UnifiedEntity`
        // without cloning `Vec<(String, Value)>`.
        fn entity_col_value<'e>(
            entity: &'e crate::storage::UnifiedEntity,
            col: &str,
            cached_schema: &mut Option<(*const Vec<String>, Option<usize>)>,
        ) -> Option<&'e Value> {
            let row = entity.data.as_row()?;
            if let Some(schema) = &row.schema {
                let ptr = std::sync::Arc::as_ptr(schema);
                let slot = if let Some((prev_ptr, prev_slot)) = *cached_schema {
                    if prev_ptr == ptr {
                        prev_slot
                    } else {
                        let found = schema.iter().position(|s| s == col);
                        *cached_schema = Some((ptr, found));
                        found
                    }
                } else {
                    let found = schema.iter().position(|s| s == col);
                    *cached_schema = Some((ptr, found));
                    found
                };
                if let Some(i) = slot {
                    if let Some(v) = row.columns.get(i) {
                        return Some(v);
                    }
                }
            }
            row.get_field(col)
        }

        for idx in &relevant {
            if self.index_is_paged(idx) {
                continue;
            }
            let composite_btree =
                matches!(idx.method, IndexMethodKind::BTree) && idx.columns.len() > 1;
            let has_composite_pocket = idx.composite_key_pocket().is_some();
            let single_col = idx.columns.first().map(|s| s.as_str()).unwrap_or("");
            // Non-unique 2-column composite BTrees over ordinary columns are
            // handled directly in the batched loop below (zero per-row clones!).
            let supported_composite_2col = composite_btree
                && !has_composite_pocket
                && idx.columns.len() == 2
                && idx.columns.iter().all(|c| !c.contains('.'));
            if (composite_btree && !supported_composite_2col)
                || has_composite_pocket
                || single_col.contains('.')
            {
                drop(registry);
                for entity in entities {
                    let fields = crate::application::ports::entity_row_fields_snapshot(entity);
                    self.index_entity_delete(collection, entity.id, &fields)?;
                }
                return Ok(());
            }
        }

        let mut removed_id_set: Option<std::collections::HashSet<EntityId>> = None;
        for idx in &relevant {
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
                        if entities.len() >= 256 && comp.distinct_keys() * 4 < entities.len() {
                            let set = removed_id_set
                                .get_or_insert_with(|| entities.iter().map(|e| e.id).collect());
                            comp.remove_entity_ids_bulk(set);
                        } else {
                            let mut cached0: Option<(*const Vec<String>, Option<usize>)> = None;
                            let mut cached1: Option<(*const Vec<String>, Option<usize>)> = None;
                            for entity in entities {
                                if let (Some(v0), Some(v1)) = (
                                    entity_col_value(entity, col0, &mut cached0),
                                    entity_col_value(entity, col1, &mut cached1),
                                ) {
                                    comp.remove_pair_values(v0, v1, entity.id);
                                }
                            }
                        }
                    });
                continue;
            }
            let col = idx.columns.first().map(|s| s.as_str()).unwrap_or("");
            let mut cached_schema: Option<(*const Vec<String>, Option<usize>)> = None;
            match idx.method {
                IndexMethodKind::Hash => {
                    let _ = self
                        .hash
                        .with_index_mut(collection, &idx.name, |hash_index| {
                            let mut stack = [0u8; 16];
                            for entity in entities {
                                if let Some(value) =
                                    entity_col_value(entity, col, &mut cached_schema)
                                {
                                    let key = value_to_bytes_cow(value, &mut stack);
                                    hash_index.remove(&key, entity.id);
                                }
                            }
                            Ok(())
                        });
                }
                IndexMethodKind::BTree => {
                    self.sorted.with_index_mut(collection, col, |sorted_index| {
                        for entity in entities {
                            if let Some(value) = entity_col_value(entity, col, &mut cached_schema) {
                                SortedIndexManager::delete_from_index(
                                    sorted_index,
                                    value,
                                    entity.id,
                                );
                            }
                        }
                    });
                    let hash_name = format!("{}_hash", idx.name);
                    let _ = self
                        .hash
                        .with_index_mut(collection, &hash_name, |hash_index| {
                            let mut stack = [0u8; 16];
                            for entity in entities {
                                if let Some(value) =
                                    entity_col_value(entity, col, &mut cached_schema)
                                {
                                    let key = value_to_bytes_cow(value, &mut stack);
                                    hash_index.remove(&key, entity.id);
                                }
                            }
                            Ok(())
                        });
                }
                IndexMethodKind::Cron => {
                    for entity in entities {
                        if let Some(value) = entity_col_value(entity, col, &mut cached_schema) {
                            self.update_cron_postings(idx, entity.id, value, false)?;
                        }
                    }
                }
                IndexMethodKind::Bitmap => {
                    for entity in entities {
                        if entity_col_value(entity, col, &mut cached_schema).is_some() {
                            let _ = self.bitmap.remove(collection, col, entity.id);
                        }
                    }
                }
                IndexMethodKind::H3 { resolution } => {
                    self.sorted.with_index_mut(collection, col, |sorted_index| {
                        for entity in entities {
                            if let Some(value) = entity_col_value(entity, col, &mut cached_schema) {
                                if let Some(cell) = h3_cell_value(value, resolution) {
                                    SortedIndexManager::delete_from_index(
                                        sorted_index,
                                        &cell,
                                        entity.id,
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
        let has_uuid = self.uuid_columns.read().contains_key(collection);
        if has_uuid || self.is_document_collection(collection) {
            let entities: Vec<crate::storage::UnifiedEntity> =
                ids.iter().filter_map(|&id| manager.get(id)).collect();
            return self.index_entity_delete_batch(collection, &entities);
        }
        let registry = self.registry.read();
        let relevant: Vec<&RegisteredIndex> = registry
            .values()
            .filter(|idx| idx.collection == collection)
            .collect();
        if relevant.is_empty() {
            return Ok(());
        }
        let unsupported = relevant.iter().any(|idx| {
            if self.index_is_paged(idx) {
                return true;
            }
            let composite_btree =
                matches!(idx.method, IndexMethodKind::BTree) && idx.columns.len() > 1;
            let has_composite_pocket = idx.composite_key_pocket().is_some();
            let single_col = idx.columns.first().map(|s| s.as_str()).unwrap_or("");
            let supported_composite_2col = composite_btree
                && !has_composite_pocket
                && idx.columns.len() == 2
                && idx.columns.iter().all(|c| !c.contains('.'));
            (composite_btree && !supported_composite_2col)
                || has_composite_pocket
                || single_col.contains('.')
        });
        if unsupported {
            drop(registry);
            let entities: Vec<crate::storage::UnifiedEntity> =
                ids.iter().filter_map(|&id| manager.get(id)).collect();
            return self.index_entity_delete_batch(collection, &entities);
        }

        fn entity_col_value<'e>(
            entity: &'e crate::storage::UnifiedEntity,
            col: &str,
            cached_schema: &mut Option<(*const Vec<String>, Option<usize>)>,
        ) -> Option<&'e Value> {
            let row = entity.data.as_row()?;
            if let Some(schema) = &row.schema {
                let ptr = std::sync::Arc::as_ptr(schema);
                let slot = if let Some((prev_ptr, prev_slot)) = *cached_schema {
                    if prev_ptr == ptr {
                        prev_slot
                    } else {
                        let found = schema.iter().position(|s| s == col);
                        *cached_schema = Some((ptr, found));
                        found
                    }
                } else {
                    let found = schema.iter().position(|s| s == col);
                    *cached_schema = Some((ptr, found));
                    found
                };
                if let Some(i) = slot {
                    if let Some(v) = row.columns.get(i) {
                        return Some(v);
                    }
                }
            }
            row.get_field(col)
        }

        let mut all_in_growing = false;
        let result: Result<(), String> = manager
            .with_growing_read(|growing| {
                if !ids.iter().all(|&id| growing.get_ref(id).is_some()) {
                    return Ok(());
                }
                all_in_growing = true;
                let mut removed_id_set: Option<std::collections::HashSet<EntityId>> = None;
                for idx in &relevant {
                    if matches!(idx.method, IndexMethodKind::BTree) && idx.columns.len() == 2 {
                        let col0 = idx.columns[0].as_str();
                        let col1 = idx.columns[1].as_str();
                        self.sorted
                            .with_composite_index_mut(collection, &idx.columns, |comp| {
                                if ids.len() >= 256 && comp.distinct_keys() * 4 < ids.len() {
                                    let set = removed_id_set
                                        .get_or_insert_with(|| ids.iter().copied().collect());
                                    comp.remove_entity_ids_bulk(set);
                                } else {
                                    let mut cached0: Option<(*const Vec<String>, Option<usize>)> =
                                        None;
                                    let mut cached1: Option<(*const Vec<String>, Option<usize>)> =
                                        None;
                                    for &id in ids {
                                        if let Some(entity) = growing.get_ref(id) {
                                            if let (Some(v0), Some(v1)) = (
                                                entity_col_value(entity, col0, &mut cached0),
                                                entity_col_value(entity, col1, &mut cached1),
                                            ) {
                                                comp.remove_pair_values(v0, v1, id);
                                            }
                                        }
                                    }
                                }
                            });
                        continue;
                    }
                    let col = idx.columns.first().map(|s| s.as_str()).unwrap_or("");
                    let mut cached_schema: Option<(*const Vec<String>, Option<usize>)> = None;
                    match idx.method {
                        IndexMethodKind::Hash => {
                            let _ = self
                                .hash
                                .with_index_mut(collection, &idx.name, |hash_index| {
                                    let mut stack = [0u8; 16];
                                    for &id in ids {
                                        if let Some(entity) = growing.get_ref(id) {
                                            if let Some(value) =
                                                entity_col_value(entity, col, &mut cached_schema)
                                            {
                                                let key = value_to_bytes_cow(value, &mut stack);
                                                hash_index.remove(&key, id);
                                            }
                                        }
                                    }
                                    Ok(())
                                });
                        }
                        IndexMethodKind::BTree => {
                            self.sorted.with_index_mut(collection, col, |sorted_index| {
                                for &id in ids {
                                    if let Some(entity) = growing.get_ref(id) {
                                        if let Some(value) =
                                            entity_col_value(entity, col, &mut cached_schema)
                                        {
                                            SortedIndexManager::delete_from_index(
                                                sorted_index,
                                                value,
                                                id,
                                            );
                                        }
                                    }
                                }
                            });
                            let hash_name = format!("{}_hash", idx.name);
                            let _ =
                                self.hash
                                    .with_index_mut(collection, &hash_name, |hash_index| {
                                        let mut stack = [0u8; 16];
                                        for &id in ids {
                                            if let Some(entity) = growing.get_ref(id) {
                                                if let Some(value) = entity_col_value(
                                                    entity,
                                                    col,
                                                    &mut cached_schema,
                                                ) {
                                                    let key = value_to_bytes_cow(value, &mut stack);
                                                    hash_index.remove(&key, id);
                                                }
                                            }
                                        }
                                        Ok(())
                                    });
                        }
                        IndexMethodKind::Cron => {
                            for &id in ids {
                                if let Some(entity) = growing.get_ref(id) {
                                    if let Some(value) =
                                        entity_col_value(entity, col, &mut cached_schema)
                                    {
                                        self.update_cron_postings(idx, id, value, false)?;
                                    }
                                }
                            }
                        }
                        IndexMethodKind::Bitmap => {
                            for &id in ids {
                                if let Some(entity) = growing.get_ref(id) {
                                    if entity_col_value(entity, col, &mut cached_schema).is_some() {
                                        let _ = self.bitmap.remove(collection, col, id);
                                    }
                                }
                            }
                        }
                        IndexMethodKind::H3 { resolution } => {
                            self.sorted.with_index_mut(collection, col, |sorted_index| {
                                for &id in ids {
                                    if let Some(entity) = growing.get_ref(id) {
                                        if let Some(value) =
                                            entity_col_value(entity, col, &mut cached_schema)
                                        {
                                            if let Some(cell) = h3_cell_value(value, resolution) {
                                                SortedIndexManager::delete_from_index(
                                                    sorted_index,
                                                    &cell,
                                                    id,
                                                );
                                            }
                                        }
                                    }
                                }
                            });
                        }
                    }
                }
                Ok(())
            })
            .unwrap_or(Ok(()));
        result?;
        if all_in_growing {
            return Ok(());
        }
        drop(registry);
        let entities: Vec<crate::storage::UnifiedEntity> =
            ids.iter().filter_map(|&id| manager.get(id)).collect();
        self.index_entity_delete_batch(collection, &entities)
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
        self.insert_column_entries(collection, entity_id, fields)
    }

    /// Every index but the paged B-trees, whose entries need the whole row:
    /// `fields` may be the one column that changed.
    fn insert_column_entries(
        &self,
        collection: &str,
        entity_id: EntityId,
        fields: &[(String, Value)],
    ) -> Result<(), String> {
        self.hash
            .paged_overlay_insert(collection, entity_id, fields);
        let is_document = self.is_document_collection(collection);
        let registry = self.registry.read();
        for idx in registry.values() {
            if idx.collection != collection || self.index_is_paged(idx) {
                continue;
            }

            // Composite BTree (multi-column) — maintain the tuple index.
            let composite_btree =
                matches!(idx.method, IndexMethodKind::BTree) && idx.columns.len() > 1;
            if composite_btree {
                self.sorted.composite_insert_one(
                    collection,
                    &idx.columns,
                    entity_id,
                    fields,
                    is_document,
                );
            }

            // Composite HASH / UNIQUE BTREE keys span several columns.
            if let Some(pocket) = idx.composite_key_pocket() {
                if let Some(key) =
                    hash_index_key_for_entity(&idx.columns, fields, is_document, entity_id)
                {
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
            if let Some(value) = index_field_value_for_entity(fields, col, is_document, entity_id) {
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
        self.index_entity_delete_with_logical_id(collection, entity_id, entity_id, fields)
    }

    pub(crate) fn index_entity_delete_with_logical_id(
        &self,
        collection: &str,
        entity_id: EntityId,
        logical_id: EntityId,
        fields: &[(String, Value)],
    ) -> Result<(), String> {
        let fields = self.bound_fields(collection, fields);
        let fields = fields.as_ref();
        let is_document = self.is_document_collection(collection);
        let delete_fields: Cow<'_, [(String, Value)]> = if is_document
            && logical_id != entity_id
            && !fields.iter().any(|(name, _)| name == "id")
            && index_field_value(fields, "id").is_none()
            && fields
                .iter()
                .any(|(name, val)| name == "body" && matches!(val, Value::Json(_)))
        {
            let mut augmented = fields.to_vec();
            augmented.push(("id".to_string(), document_logical_id_value(logical_id)));
            Cow::Owned(augmented)
        } else {
            Cow::Borrowed(fields)
        };
        let fields = delete_fields.as_ref();
        self.paged_btree_overlay_delete(collection, entity_id, fields)?;
        self.delete_column_entries(collection, entity_id, fields)
    }

    /// As [`Self::insert_column_entries`], for the entries to remove.
    fn delete_column_entries(
        &self,
        collection: &str,
        entity_id: EntityId,
        fields: &[(String, Value)],
    ) -> Result<(), String> {
        let is_document = self.is_document_collection(collection);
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
                self.sorted.composite_entity_update_with_model(
                    collection,
                    &idx.columns,
                    entity_id,
                    fields,
                    &[],
                    is_document,
                );
            }

            // Composite HASH / UNIQUE BTREE: drop the entry under the full
            // tuple key. Missing index on delete is non-fatal.
            if let Some(pocket) = idx.composite_key_pocket() {
                if let Some(key) =
                    hash_index_key_for_entity(&idx.columns, fields, is_document, entity_id)
                {
                    let _ = self.hash.remove(collection, &pocket, &key, entity_id);
                }
                continue;
            }
            if composite_btree {
                continue;
            }

            let col = idx.columns.first().map(|s| s.as_str()).unwrap_or("");
            if let Some(value) = index_field_value_for_entity(fields, col, is_document, entity_id) {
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

    /// Atomically transition an MVCC row version (`old_id` → `new_id`) across
    /// every secondary index on `collection` in a single `registry.read()` pass.
    ///
    /// For resident hash indexes (and B-tree hash pockets) where the indexed key
    /// is unchanged (the common case for `UPDATE ... SET non_indexed = ... WHERE pk = $1`),
    /// swaps `old_id → new_id` in place under a single per-index write lock,
    /// eliminating the missing-key gap between `delete` and `insert` and
    /// preserving the compact `Fixed8Unique` layout.
    ///
    /// While the UPDATE is `open`, a unique key that it changes stays taken by
    /// `old_id` too: see [`Self::forget_moved_keys`].
    pub fn index_entity_replace_version(
        &self,
        collection: &str,
        old_id: EntityId,
        new_id: EntityId,
        old_fields: &[(String, Value)],
        new_fields: &[(String, Value)],
        open: impl FnOnce() -> bool,
    ) -> Result<(), String> {
        let old_fields = self.bound_fields(collection, old_fields);
        let old_fields = old_fields.as_ref();
        let new_fields = self.bound_fields(collection, new_fields);
        let new_fields = new_fields.as_ref();

        let moved = self.moved_unique_columns(collection, old_fields, new_fields);
        let keep_moved = !moved.is_empty() && open();
        if keep_moved {
            let mut held = self.moved_keys.lock();
            held.entry(old_id)
                .or_insert_with(|| (collection.to_string(), old_fields.to_vec()));
            self.moved_key_count.store(held.len(), Ordering::Release);
        }

        // A row without any indexed column has an entry in a B-tree too.
        self.paged_btree_overlay_insert(collection, new_id, new_fields)?;
        self.paged_btree_overlay_delete(collection, old_id, old_fields)?;
        // The new version first: an INSERT that checks a primary key beside
        // this update must never find the key without any version.
        if !new_fields.is_empty() {
            self.hash
                .paged_overlay_insert(collection, new_id, new_fields);
        }
        if !old_fields.is_empty() {
            if keep_moved {
                let (kept, removed): (Vec<_>, Vec<_>) = old_fields
                    .iter()
                    .cloned()
                    .partition(|(name, _)| moved.contains(name));
                self.hash.paged_overlay_insert(collection, old_id, &kept);
                self.hash.paged_overlay_delete(collection, old_id, &removed);
            } else {
                self.hash
                    .paged_overlay_delete(collection, old_id, old_fields);
            }
            self.hash.note_paged_retired(collection, old_id);
        }

        let is_document = self.is_document_collection(collection);
        let registry = self.registry.read();
        for idx in registry.values() {
            if idx.collection != collection || self.index_is_paged(idx) {
                continue;
            }
            let keep_old = keep_moved && is_enforced_unique(collection, idx);

            let composite_btree =
                matches!(idx.method, IndexMethodKind::BTree) && idx.columns.len() > 1;
            if composite_btree {
                self.sorted.composite_entity_update_with_model(
                    collection,
                    &idx.columns,
                    old_id,
                    old_fields,
                    &[],
                    is_document,
                );
                self.sorted.composite_insert_one(
                    collection,
                    &idx.columns,
                    new_id,
                    new_fields,
                    is_document,
                );
            }

            if let Some(pocket) = idx.composite_key_pocket() {
                let old_key =
                    hash_index_key_for_entity(&idx.columns, old_fields, is_document, old_id);
                let new_key =
                    hash_index_key_for_entity(&idx.columns, new_fields, is_document, new_id);
                match (old_key, new_key) {
                    (Some(ok), Some(nk)) if ok == nk => {
                        if !self
                            .hash
                            .replace_entity_id(collection, &pocket, &ok, old_id, new_id)
                            .unwrap_or(false)
                        {
                            self.hash
                                .insert(collection, &pocket, nk, new_id)
                                .map_err(|err| err.to_string())?;
                        }
                    }
                    (old_k, new_k) => {
                        if let Some(ok) = old_k.filter(|_| !keep_old) {
                            let _ = self.hash.remove(collection, &pocket, &ok, old_id);
                        }
                        if let Some(nk) = new_k {
                            self.hash
                                .insert(collection, &pocket, nk, new_id)
                                .map_err(|err| err.to_string())?;
                        }
                    }
                }
                continue;
            }
            if composite_btree {
                continue;
            }

            let col = idx.columns.first().map(|s| s.as_str()).unwrap_or("");
            let old_val = index_field_value_for_entity(old_fields, col, is_document, old_id);
            let new_val = index_field_value_for_entity(new_fields, col, is_document, new_id);
            let mut old_stack = [0u8; 16];
            let mut new_stack = [0u8; 16];
            match idx.method {
                IndexMethodKind::Cron => {
                    if let Some(v) = old_val {
                        self.update_cron_postings(idx, old_id, v.as_ref(), false)?;
                    }
                    if let Some(v) = new_val {
                        self.update_cron_postings(idx, new_id, v.as_ref(), true)?;
                    }
                }
                IndexMethodKind::Hash => {
                    let old_key = old_val
                        .as_ref()
                        .filter(|v| !(idx.unique && matches!(v.as_ref(), Value::Null)))
                        .map(|v| value_to_bytes_cow(v.as_ref(), &mut old_stack));
                    let new_key = new_val
                        .as_ref()
                        .filter(|v| !(idx.unique && matches!(v.as_ref(), Value::Null)))
                        .map(|v| value_to_bytes_cow(v.as_ref(), &mut new_stack));
                    match (old_key, new_key) {
                        (Some(ok), Some(nk)) if ok.as_ref() == nk.as_ref() => {
                            if !self
                                .hash
                                .replace_entity_id(collection, &idx.name, &ok, old_id, new_id)
                                .unwrap_or(false)
                            {
                                self.hash
                                    .insert_slice(collection, &idx.name, &nk, new_id)
                                    .map_err(|err| err.to_string())?;
                            }
                        }
                        (ok, nk) => {
                            if let Some(ok) = ok.filter(|_| !keep_old) {
                                let _ = self.hash.remove(collection, &idx.name, &ok, old_id);
                            }
                            if let Some(nk) = nk {
                                self.hash
                                    .insert_slice(collection, &idx.name, &nk, new_id)
                                    .map_err(|err| err.to_string())?;
                            }
                        }
                    }
                }
                IndexMethodKind::Bitmap => {
                    if old_val.is_some() {
                        let _ = self.bitmap.remove(collection, col, old_id);
                    }
                    if let Some(v) = new_val {
                        let key = value_to_bytes_cow(v.as_ref(), &mut new_stack);
                        self.bitmap
                            .insert(collection, col, new_id, &key)
                            .map_err(|err| err.to_string())?;
                    }
                }
                IndexMethodKind::BTree => {
                    if let Some(v) = old_val.as_ref() {
                        self.sorted.delete_one(collection, col, v.as_ref(), old_id);
                    }
                    if let Some(v) = new_val.as_ref() {
                        if !self.sorted.has_index(collection, col) {
                            return Err(format!(
                                "sorted index for collection '{collection}' column '{col}' was not found"
                            ));
                        }
                        self.sorted.insert_one(collection, col, v.as_ref(), new_id);
                    }
                    let mut name_buf = [0u8; 128];
                    let pocket = hash_pocket_name_cow(&idx.name, &mut name_buf);
                    let old_key = old_val
                        .as_ref()
                        .map(|v| value_to_bytes_cow(v.as_ref(), &mut old_stack));
                    let new_key = new_val
                        .as_ref()
                        .map(|v| value_to_bytes_cow(v.as_ref(), &mut new_stack));
                    match (old_key, new_key) {
                        (Some(ok), Some(nk)) if ok.as_ref() == nk.as_ref() => {
                            if !self
                                .hash
                                .replace_entity_id(collection, &pocket, &ok, old_id, new_id)
                                .unwrap_or(false)
                            {
                                self.hash
                                    .insert_slice(collection, &pocket, &nk, new_id)
                                    .map_err(|err| err.to_string())?;
                            }
                        }
                        (ok, nk) => {
                            if let Some(ok) = ok.filter(|_| !keep_old) {
                                let _ = self.hash.remove(collection, &pocket, &ok, old_id);
                            }
                            if let Some(nk) = nk {
                                self.hash
                                    .insert_slice(collection, &pocket, &nk, new_id)
                                    .map_err(|err| err.to_string())?;
                            }
                        }
                    }
                }
                IndexMethodKind::H3 { resolution } => {
                    if let Some(v) = old_val {
                        if let Some(cell) = h3_cell_value(v.as_ref(), resolution) {
                            self.sorted.delete_one(collection, col, &cell, old_id);
                        }
                    }
                    if let Some(v) = new_val {
                        if !self.sorted.has_index(collection, col) {
                            return Err(format!(
                                "sorted index for collection '{collection}' column '{col}' was not found"
                            ));
                        }
                        if let Some(cell) = h3_cell_value(v.as_ref(), resolution) {
                            self.sorted.insert_one(collection, col, &cell, new_id);
                        }
                    }
                }
            }
        }
        Ok(())
    }

    /// The columns of the unique indexes in which the two versions of a row
    /// have different keys, and the old one has a key.
    fn moved_unique_columns(
        &self,
        collection: &str,
        old_fields: &[(String, Value)],
        new_fields: &[(String, Value)],
    ) -> Vec<String> {
        let value = |fields: &[(String, Value)], column: &String| {
            fields.iter().rposition(|(name, _)| name == column)
        };
        let mut moved = Vec::new();
        for index in self.registry.read().values() {
            if !is_enforced_unique(collection, index)
                || index.columns.iter().all(|column| {
                    match (value(old_fields, column), value(new_fields, column)) {
                        (Some(old), Some(new)) => old_fields[old].1 == new_fields[new].1,
                        _ => false,
                    }
                })
            {
                continue;
            }
            let old_key = unique_index_key(&index.columns, old_fields);
            if old_key.is_some() && old_key != unique_index_key(&index.columns, new_fields) {
                moved.extend(index.columns.iter().cloned());
            }
        }
        moved
    }

    /// The UPDATEs that replaced these versions have committed: their old
    /// unique keys are free.
    pub(crate) fn forget_moved_keys(&self, old_ids: impl IntoIterator<Item = EntityId>) {
        for old_id in old_ids {
            let Some((collection, fields)) = self.take_moved_keys(old_id) else {
                continue;
            };
            self.hash.paged_overlay_delete(&collection, old_id, &fields);
            for index in self.unique_indexes(&collection) {
                if let Some(key) = unique_index_key(&index.columns, &fields) {
                    // An index dropped meanwhile has no entry to remove.
                    let _ = self
                        .hash
                        .remove(&collection, &index.hash_lookup_name(), &key, old_id);
                }
            }
        }
    }

    fn take_moved_keys(&self, old_id: EntityId) -> Option<(String, Vec<(String, Value)>)> {
        if self.moved_key_count.load(Ordering::Acquire) == 0 {
            return None;
        }
        let mut held = self.moved_keys.lock();
        let taken = held.remove(&old_id);
        self.moved_key_count.store(held.len(), Ordering::Release);
        taken
    }

    /// Insert `new_id` into all non-PK single-column `Hash`/`BTree` secondary
    /// indexes whose columns were untouched by a fast-path versioned `UPDATE`
    /// (`B-35c`), called BEFORE `snap_mgr.commit(xid)` so secondary index
    /// readers never observe an empty candidate gap.
    pub fn insert_unmodified_secondary_version(
        &self,
        collection: &str,
        skip_index_name: &str,
        new_id: EntityId,
        fields: &[(String, Value)],
    ) -> Result<(), String> {
        if fields.is_empty() {
            return Ok(());
        }
        self.paged_btree_overlay_insert(collection, new_id, fields)?;
        self.hash.paged_overlay_insert(collection, new_id, fields);
        let is_document = self.is_document_collection(collection);
        let registry = self.registry.read();
        let mut stack = [0u8; 16];
        let mut name_buf = [0u8; 128];
        for idx in registry.values() {
            if idx.collection != collection
                || idx.name == skip_index_name
                || self.index_is_paged(idx)
                || idx.columns.len() != 1
            {
                continue;
            }
            let col = idx.columns[0].as_str();
            let Some(val) = index_field_value_for_entity(fields, col, is_document, new_id) else {
                continue;
            };
            match idx.method {
                IndexMethodKind::Hash => {
                    let key = value_to_bytes_cow(val.as_ref(), &mut stack);
                    self.hash
                        .insert_slice(collection, &idx.name, &key, new_id)
                        .map_err(|err| err.to_string())?;
                }
                IndexMethodKind::BTree => {
                    if self.sorted.has_index(collection, col) {
                        self.sorted
                            .insert_one(collection, col, val.as_ref(), new_id);
                    }
                    let pocket = hash_pocket_name_cow(&idx.name, &mut name_buf);
                    let key = value_to_bytes_cow(val.as_ref(), &mut stack);
                    self.hash
                        .insert_slice(collection, &pocket, &key, new_id)
                        .map_err(|err| err.to_string())?;
                }
                _ => {}
            }
        }
        Ok(())
    }

    /// Undoes [`Self::index_entity_replace_version`]: the entries of `old` are
    /// put back and those of `new` removed. Without `old` another version has
    /// replaced both. A unique key that both versions have passes from one to
    /// the other in one step.
    pub(crate) fn index_entity_undo_version(
        &self,
        collection: &str,
        new: Option<(EntityId, &[(String, Value)])>,
        old: Option<(EntityId, &[(String, Value)])>,
    ) -> Result<(), String> {
        if let Some((old_id, old_fields)) = old {
            self.take_moved_keys(old_id);
            let old_fields = self.bound_fields(collection, old_fields);
            self.paged_btree_overlay_insert(collection, old_id, &old_fields)?;
            self.hash
                .paged_overlay_insert(collection, old_id, &old_fields);
            if let Some((new_id, new_fields)) = new {
                let new_fields = self.bound_fields(collection, new_fields);
                for index in self.unique_indexes(collection) {
                    let key = unique_index_key(&index.columns, &old_fields);
                    let Some(key) = key.filter(|key| {
                        unique_index_key(&index.columns, &new_fields).as_ref() == Some(key)
                    }) else {
                        continue;
                    };
                    let pocket = index.hash_lookup_name();
                    if self.hash.is_paged(collection, &pocket)
                        || !self
                            .hash_lookup(collection, &pocket, &key)?
                            .contains(&new_id)
                    {
                        continue;
                    }
                    // An undo of another writer may have put it back already.
                    let _ = self.hash.remove(collection, &pocket, &key, old_id);
                    let _ = self
                        .hash
                        .replace_entity_id(collection, &pocket, &key, new_id, old_id);
                }
            }
        }
        let removed = new.map_or(Ok(()), |(new_id, fields)| {
            self.index_entity_delete(collection, new_id, fields)
        });
        let restored = old.map_or(Ok(()), |(old_id, fields)| {
            self.index_entity_insert(collection, old_id, fields)
        });
        removed.and(restored)
    }

    /// Retire `old_id` from all non-PK single-column `Hash`/`BTree` secondary
    /// indexes after `snap_mgr.commit(xid)` in a fast-path versioned `UPDATE`
    /// (`B-35c`).
    pub fn remove_unmodified_secondary_version(
        &self,
        collection: &str,
        skip_index_name: &str,
        old_id: EntityId,
        fields: &[(String, Value)],
    ) -> Result<(), String> {
        if fields.is_empty() {
            return Ok(());
        }
        self.paged_btree_overlay_delete(collection, old_id, fields)?;
        self.hash.paged_overlay_delete(collection, old_id, fields);
        self.hash.note_paged_retired(collection, old_id);
        let is_document = self.is_document_collection(collection);
        let registry = self.registry.read();
        let mut stack = [0u8; 16];
        let mut name_buf = [0u8; 128];
        for idx in registry.values() {
            if idx.collection != collection
                || idx.name == skip_index_name
                || self.index_is_paged(idx)
                || idx.columns.len() != 1
            {
                continue;
            }
            let col = idx.columns[0].as_str();
            let Some(val) = index_field_value_for_entity(fields, col, is_document, old_id) else {
                continue;
            };
            match idx.method {
                IndexMethodKind::Hash => {
                    let key = value_to_bytes_cow(val.as_ref(), &mut stack);
                    let _ = self.hash.remove(collection, &idx.name, &key, old_id);
                }
                IndexMethodKind::BTree => {
                    self.sorted
                        .delete_one(collection, col, val.as_ref(), old_id);
                    let pocket = hash_pocket_name_cow(&idx.name, &mut name_buf);
                    let key = value_to_bytes_cow(val.as_ref(), &mut stack);
                    let _ = self.hash.remove(collection, &pocket, &key, old_id);
                }
                _ => {}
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
        let is_document = self.is_document_collection(collection);
        for (idx, pocket) in &composite_pockets {
            let old_key =
                hash_index_key_for_entity(&idx.columns, old_fields, is_document, entity_id);
            let new_key =
                hash_index_key_for_entity(&idx.columns, new_fields, is_document, entity_id);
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
            self.delete_column_entries(collection, entity_id, &[(col.clone(), old_value.clone())])?;
            self.insert_column_entries(collection, entity_id, &[(col.clone(), new_value.clone())])?;
        }
        for (col, old_value) in &damage.removed {
            if !indexed_cols.contains(col) {
                continue;
            }
            self.delete_column_entries(collection, entity_id, &[(col.clone(), old_value.clone())])?;
        }
        for (col, new_value) in &damage.added {
            if !indexed_cols.contains(col) {
                continue;
            }
            self.insert_column_entries(collection, entity_id, &[(col.clone(), new_value.clone())])?;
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
            let old_value = index_field_value_for_entity(old_fields, col, is_document, entity_id);
            let new_value = index_field_value_for_entity(new_fields, col, is_document, entity_id);
            match (old_value, new_value) {
                (Some(old), Some(new)) => {
                    if old.as_ref() != new.as_ref() {
                        self.delete_column_entries(
                            collection,
                            entity_id,
                            &[(col.clone(), old.into_owned())],
                        )?;
                        self.insert_column_entries(
                            collection,
                            entity_id,
                            &[(col.clone(), new.into_owned())],
                        )?;
                    }
                }
                (Some(old), None) => {
                    self.delete_column_entries(
                        collection,
                        entity_id,
                        &[(col.clone(), old.into_owned())],
                    )?;
                }
                (None, Some(new)) => {
                    self.insert_column_entries(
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

impl crate::cluster::range_causal_wait::IndexedWatermarkProvider for IndexStore {
    fn collection_indexed_lsn(&self, collection: &str) -> u64 {
        IndexStore::collection_indexed_lsn(self, collection)
    }

    fn collection_indexed_notify(&self, collection: &str) -> std::sync::Arc<tokio::sync::Notify> {
        IndexStore::collection_indexed_notify(self, collection)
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

    /// Entity-aware counterpart of [`Self::augment_body_derived_index_fields`]
    /// that also surfaces the fallback logical `id` for `CollectionModel::Document`
    /// rows whose JSON `body` omits `"id"` (`B-90c`).
    pub fn augment_body_derived_index_fields_for_entity(
        &self,
        collection: &str,
        entity_id: EntityId,
        fields: &[(String, Value)],
        indexed_cols: &std::collections::HashSet<String>,
    ) -> Vec<(String, Value)> {
        let is_document = self.is_document_collection(collection);
        let mut out = fields.to_vec();
        for col in indexed_cols {
            if out.iter().any(|(existing, _)| existing == col) {
                continue;
            }
            if let Some(value) = index_field_value_for_entity(fields, col, is_document, entity_id) {
                out.push((col.clone(), value.into_owned()));
            }
        }
        out
    }
}

/// Canonical SQL value for a Document's fallback logical `id` when `"id"` is
/// absent from the document JSON body (`B-90b` / `B-90c`).
///
/// Uses `Value::Integer` whenever the raw entity ID fits in `i64` so both
/// `HASH` and `BTREE` canonical key families match SQL integer literals and
/// JSON integer `"id"` values 1:1.
#[inline]
pub(crate) fn document_logical_id_value(entity_id: EntityId) -> Value {
    match i64::try_from(entity_id.raw()) {
        Ok(id) => Value::Integer(id),
        Err(_) => Value::UnsignedInteger(entity_id.raw()),
    }
}

pub(crate) fn index_field_value_for_entity<'a>(
    fields: &'a [(String, Value)],
    column: &str,
    is_document: bool,
    entity_id: EntityId,
) -> Option<Cow<'a, Value>> {
    index_field_value_from_entity(column, is_document, entity_id, |name| {
        fields
            .iter()
            .find(|(field, _)| field == name)
            .map(|(_, value)| value)
    })
}

pub(crate) fn index_field_value_from_entity<'a>(
    column: &str,
    is_document: bool,
    entity_id: EntityId,
    mut field_value: impl FnMut(&str) -> Option<&'a Value>,
) -> Option<Cow<'a, Value>> {
    if let Some(value) = index_field_value_from(column, &mut field_value) {
        return Some(value);
    }
    if is_document && column == "id" && matches!(field_value("body"), Some(Value::Json(_))) {
        return Some(Cow::Owned(document_logical_id_value(entity_id)));
    }
    None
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

/// A point keeps its metric, time and value outside its other fields.
pub(crate) fn index_field_value_of_point<'a>(
    point: &'a crate::storage::TimeSeriesData,
    column: &str,
) -> Option<Cow<'a, Value>> {
    match column {
        "metric" => Some(Cow::Owned(Value::text(point.metric.as_str()))),
        "timestamp_ns" | "timestamp" | "time" => {
            Some(Cow::Owned(Value::UnsignedInteger(point.timestamp_ns)))
        }
        "value" => Some(Cow::Owned(Value::Float(point.value))),
        _ => index_field_value_from(column, |name| point.fields.get(name)),
    }
}

/// Everything an index can read from `entity`.
pub(crate) fn index_fields_snapshot(
    entity: &crate::storage::UnifiedEntity,
) -> Vec<(String, Value)> {
    let crate::storage::EntityData::TimeSeries(point) = &entity.data else {
        return crate::application::ports::entity_row_fields_snapshot(entity);
    };
    let own = ["metric", "timestamp_ns", "timestamp", "time", "value"];
    let own = own.into_iter().filter_map(|column| {
        let value = index_field_value_of_point(point, column)?;
        Some((column.to_string(), value.into_owned()))
    });
    let others = point.fields.iter();
    let others = others.map(|(name, value)| (name.clone(), value.clone()));
    own.chain(others).collect()
}

fn derive_index_entities_for_column(
    entities: &[(EntityId, Vec<(String, Value)>)],
    column: &str,
    is_document: bool,
) -> Vec<(EntityId, Vec<(String, Value)>)> {
    entities
        .iter()
        .filter_map(|(entity_id, fields)| {
            index_field_value_for_entity(fields, column, is_document, *entity_id)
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

#[inline]
fn resolve_direct_row_field<'a>(
    row: &'a crate::storage::RowData,
    primary_schema: Option<&std::sync::Arc<Vec<String>>>,
    col_name: &str,
    primary_slot: Option<usize>,
) -> Option<&'a Value> {
    if row.named.is_none() {
        if let (Some(slot), Some(primary)) = (primary_slot, primary_schema) {
            if row
                .schema
                .as_ref()
                .is_none_or(|row_schema| std::sync::Arc::ptr_eq(primary, row_schema))
            {
                return row.columns.get(slot);
            }
        }
    }
    row.get_field(col_name)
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
    hash_index_key_for_entity(columns, fields, false, EntityId::new(0))
}

/// An index on several columns cannot reach into documents.
pub(super) fn check_path_columns(columns: &[String]) -> Result<(), String> {
    if columns.len() > 1 && columns.iter().any(|column| column.contains('.')) {
        return Err("document path indexes currently support a single indexed column".to_string());
    }
    Ok(())
}

pub(crate) fn hash_index_key_for_entity(
    columns: &[String],
    fields: &[(String, Value)],
    is_document: bool,
    entity_id: EntityId,
) -> Option<Vec<u8>> {
    match columns {
        [] => None,
        [column] => index_field_value_for_entity(fields, column, is_document, entity_id)
            .map(|value| value_to_bytes(value.as_ref())),
        _ => {
            let mut key = Vec::new();
            for column in columns {
                let value = index_field_value_for_entity(fields, column, is_document, entity_id)?;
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
    unique_index_key_for_entity(columns, fields, false, EntityId::new(0))
}

pub(crate) fn unique_index_key_for_entity(
    columns: &[String],
    fields: &[(String, Value)],
    is_document: bool,
    entity_id: EntityId,
) -> Option<Vec<u8>> {
    if let [column] = columns {
        if matches!(
            index_field_value_for_entity(fields, column, is_document, entity_id).as_deref(),
            Some(Value::Null)
        ) {
            return None;
        }
    }
    hash_index_key_for_entity(columns, fields, is_document, entity_id)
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
        .filter(|c| c.declared_model == crate::catalog::CollectionModel::TABLE)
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
            .map(|(name, value)| ((*name).to_string(), value.clone()))
            .collect()
    }

    #[test]
    fn hash_index_key_single_column_keeps_the_historical_encoding() {
        let columns = vec!["id".to_string()];
        assert_eq!(
            hash_index_key(&columns, &row(&[("id", Value::Integer(7))])),
            Some(7i64.to_le_bytes().to_vec())
        );
        assert_eq!(
            hash_index_key(&columns, &row(&[("name", Value::text("x"))])),
            None
        );
        // An explicit NULL has always keyed a single-column index.
        assert!(hash_index_key(&columns, &row(&[("id", Value::Null)])).is_some());
    }

    #[test]
    fn hash_index_key_composite_covers_every_column_and_cannot_collide() {
        let columns = vec!["a".to_string(), "b".to_string()];
        let key = |a: &str, b: &str| {
            hash_index_key(
                &columns,
                &row(&[("a", Value::text(a)), ("b", Value::text(b))]),
            )
            .expect("both columns present")
        };
        assert_ne!(
            key("x", "1"),
            key("x", "2"),
            "the second column is part of the key"
        );
        assert_ne!(
            key("ab", "c"),
            key("a", "bc"),
            "length prefixes keep tuples apart"
        );
        assert_eq!(key("x", "1"), key("x", "1"));
    }

    #[test]
    fn hash_index_key_composite_has_no_key_for_null_or_absent_columns() {
        let columns = vec!["a".to_string(), "b".to_string()];
        let null_b = row(&[("a", Value::text("x")), ("b", Value::Null)]);
        assert_eq!(hash_index_key(&columns, &null_b), None);
        assert_eq!(
            hash_index_key(&columns, &row(&[("a", Value::text("x"))])),
            None
        );
    }

    #[test]
    fn unique_index_key_never_reserves_a_null_column() {
        let single = vec!["id".to_string()];
        assert_eq!(
            unique_index_key(&single, &row(&[("id", Value::Null)])),
            None,
            "a NULL never equals another NULL"
        );
        assert_eq!(
            unique_index_key(&single, &row(&[("id", Value::Integer(7))])),
            hash_index_key(&single, &row(&[("id", Value::Integer(7))])),
            "non-NULL keys keep the physical encoding"
        );
        let composite = vec!["a".to_string(), "b".to_string()];
        let full = row(&[("a", Value::text("x")), ("b", Value::text("1"))]);
        assert_eq!(
            unique_index_key(&composite, &full),
            hash_index_key(&composite, &full)
        );
    }

    #[test]
    fn first_duplicate_unique_key_reports_the_colliding_pair_and_skips_nulls() {
        let single = vec!["id".to_string()];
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

        let composite = vec!["a".to_string(), "b".to_string()];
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
        assert_eq!(first_duplicate_unique_key(&composite, &tuples), None);
    }

    #[test]
    fn rebuilding_a_unique_btree_index_over_existing_duplicates_never_refuses() {
        // Reopening a database rebuilds its indexes through `create_index`.
        // Data an older release let duplicate must not stop it from opening;
        // only `CREATE UNIQUE INDEX` (DDL) refuses duplicates.
        for columns in [
            vec!["id".to_string()],
            vec!["id".to_string(), "grp".to_string()],
        ] {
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
                .expect("rebuild keeps the duplicates instead of refusing");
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
        let columns = vec!["a".to_string(), "b".to_string()];
        store
            .create_index("ab", "rows", &columns, IndexMethodKind::BTree, true, &[])
            .expect("composite unique btree index");
        store.register(RegisteredIndex {
            name: "ab".to_string(),
            collection: "rows".to_string(),
            columns: columns.clone(),
            method: IndexMethodKind::BTree,
            unique: true,
        });
        let old = row(&[("a", Value::text("x")), ("b", Value::text("1"))]);
        let new = row(&[("a", Value::text("x")), ("b", Value::text("2"))]);
        let old_key = hash_index_key(&columns, &old).expect("old key");
        let new_key = hash_index_key(&columns, &new).expect("new key");
        let id = EntityId::new(7);
        let lookup = |key: &[u8]| store.hash_lookup("rows", "ab_hash", key).expect("pocket");

        store.index_entity_insert("rows", id, &old).expect("insert");
        assert_eq!(lookup(&old_key), vec![id]);

        store
            .index_entity_update("rows", id, &old, &new)
            .expect("update");
        assert!(lookup(&old_key).is_empty(), "the old tuple is released");
        assert_eq!(lookup(&new_key), vec![id]);

        store.index_entity_delete("rows", id, &new).expect("delete");
        assert!(lookup(&new_key).is_empty());

        assert!(store.drop_index("ab", "rows"));
        assert!(
            store.hash_lookup("rows", "ab_hash", &new_key).is_err(),
            "dropping the index drops its pocket so the name can be reused"
        );
    }

    #[test]
    fn composite_hash_index_is_rekeyed_from_the_full_rows_on_update_and_delete() {
        let store = IndexStore::new();
        let columns = vec!["a".to_string(), "b".to_string()];
        store
            .create_index("ab", "rows", &columns, IndexMethodKind::Hash, false, &[])
            .expect("composite hash index");
        store.register(RegisteredIndex {
            name: "ab".to_string(),
            collection: "rows".to_string(),
            columns: columns.clone(),
            method: IndexMethodKind::Hash,
            unique: false,
        });
        let old = row(&[("a", Value::text("x")), ("b", Value::text("1"))]);
        let new = row(&[("a", Value::text("x")), ("b", Value::text("2"))]);
        let key = |fields: &[(String, Value)]| hash_index_key(&columns, fields).expect("key");
        let id = EntityId::new(1);

        store.index_entity_insert("rows", id, &old).expect("insert");
        assert_eq!(
            store.hash_lookup("rows", "ab", &key(&old)).expect("lookup"),
            vec![id]
        );

        // The per-column delete/insert inside an update cannot rebuild a tuple;
        // the index must follow the change through the full old/new rows.
        store
            .index_entity_update("rows", id, &old, &new)
            .expect("update");
        assert!(store
            .hash_lookup("rows", "ab", &key(&old))
            .expect("lookup")
            .is_empty());
        assert_eq!(
            store.hash_lookup("rows", "ab", &key(&new)).expect("lookup"),
            vec![id]
        );

        store.index_entity_delete("rows", id, &new).expect("delete");
        assert!(store
            .hash_lookup("rows", "ab", &key(&new))
            .expect("lookup")
            .is_empty());
    }

    #[test]
    fn row_index_single_insert_updates_each_composite_once() {
        let store = IndexStore::new();
        for (name, columns) in [
            ("first", vec!["a".to_string(), "b".to_string()]),
            ("second", vec!["b".to_string(), "a".to_string()]),
        ] {
            store
                .create_index(name, "rows", &columns, IndexMethodKind::BTree, false, &[])
                .expect("composite index");
            store.register(RegisteredIndex {
                name: name.to_string(),
                collection: "rows".to_string(),
                columns,
                method: IndexMethodKind::BTree,
                unique: false,
            });
        }
        store
            .index_entity_insert(
                "rows",
                EntityId::new(1),
                &[
                    ("a".to_string(), Value::Integer(10)),
                    ("b".to_string(), Value::Integer(20)),
                ],
            )
            .expect("insert");
        for index in store.list_indices("rows") {
            assert_eq!(
                store.entries_indexed(&index),
                Some(1),
                "one posting per composite index"
            );
        }
    }

    #[test]
    fn row_index_estimates_cover_resident_growth_for_single_and_batch_writes() {
        for batch_size in [1, 16] {
            for (method, columns) in [
                (IndexMethodKind::Hash, vec!["a".to_string()]),
                (IndexMethodKind::Bitmap, vec!["a".to_string()]),
                (IndexMethodKind::BTree, vec!["a".to_string()]),
                (
                    IndexMethodKind::BTree,
                    vec!["a".to_string(), "b".to_string()],
                ),
                (
                    IndexMethodKind::H3 { resolution: 9 },
                    vec!["geo".to_string()],
                ),
            ] {
                let store = IndexStore::new();
                for name in ["first", "second"] {
                    store
                        .create_index(name, "rows", &columns, method, false, &[])
                        .expect("index");
                    store.register(RegisteredIndex {
                        name: name.to_string(),
                        collection: "rows".to_string(),
                        columns: columns.clone(),
                        method,
                        unique: false,
                    });
                }
                let rows = (1..=batch_size)
                    .map(|id| {
                        (
                            EntityId::new(id),
                            vec![
                                (
                                    "a".to_string(),
                                    Value::text(format!("{id}-{}", "x".repeat(1024))),
                                ),
                                ("b".to_string(), Value::Integer(id as i64)),
                                ("geo".to_string(), Value::GeoPoint(23_000_000, -46_000_000)),
                            ],
                        )
                    })
                    .collect::<Vec<_>>();
                let estimate = store.estimate_insert_growth(
                    "rows",
                    rows.iter().map(|(_, fields)| fields.as_slice()),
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
                assert!(growth > 0, "fixture must populate {method:?}");
                assert!(
                    estimate >= growth,
                    "{method:?}: estimated {estimate}, resident delta {growth}"
                );
            }
        }
    }

    #[test]
    fn hash_lookup_selection_preserves_method_aware_index_discovery() {
        let store = IndexStore::new();
        let columns = vec!["value".to_string()];
        for (collection, method) in [
            ("hash", IndexMethodKind::Hash),
            ("btree", IndexMethodKind::BTree),
            ("bitmap", IndexMethodKind::Bitmap),
            ("h3", IndexMethodKind::H3 { resolution: 9 }),
        ] {
            store
                .create_index("lookup", collection, &columns, method, false, &[])
                .expect("physical index");
            store.register(RegisteredIndex {
                name: "lookup".into(),
                collection: collection.into(),
                columns: columns.clone(),
                method,
                unique: false,
            });
            assert_eq!(
                store
                    .find_index_for_column(collection, "value")
                    .expect("general discovery")
                    .method,
                method
            );
            assert_eq!(
                store
                    .find_hash_index_for_column(collection, "value")
                    .is_some(),
                matches!(method, IndexMethodKind::Hash | IndexMethodKind::BTree)
            );
        }
        store
            .create_index(
                "other_hash",
                "bitmap",
                &columns,
                IndexMethodKind::Hash,
                false,
                &[],
            )
            .expect("same column hash backing");
        store.register(RegisteredIndex {
            name: "other_hash".into(),
            collection: "bitmap".into(),
            columns,
            method: IndexMethodKind::Hash,
            unique: false,
        });
        assert_eq!(
            store
                .find_hash_index_for_column("bitmap", "value")
                .expect("select actual hash pocket")
                .name,
            "other_hash"
        );
    }

    #[test]
    fn composite_unique_backfill_estimate_covers_sorted_and_hash_backing() {
        let store = IndexStore::new();
        let columns = vec!["a".to_string(), "b".to_string()];
        store
            .create_index(
                "unique_tuple",
                "rows",
                &columns,
                IndexMethodKind::BTree,
                true,
                &[],
            )
            .expect("index");
        store.register(RegisteredIndex {
            name: "unique_tuple".into(),
            collection: "rows".into(),
            columns,
            method: IndexMethodKind::BTree,
            unique: true,
        });
        let fields = row(&[
            ("a", Value::text("a".repeat(2048))),
            ("b", Value::text("b".repeat(2048))),
        ]);
        let before = store.memory_bytes();
        let estimate =
            store.estimate_insert_growth("rows", std::iter::once(fields.as_slice()), false);
        store
            .index_entity_insert("rows", EntityId::new(1), &fields)
            .expect("backfill");
        let actual = store.memory_bytes() - before;
        assert!(
            estimate >= actual,
            "estimated {estimate}, resident growth {actual}"
        );
    }

    #[test]
    fn row_index_auto_estimate_includes_header_and_stops_after_registration() {
        let store = IndexStore::new();
        let fields = vec![("id".to_string(), Value::Integer(1))];
        let rows = std::iter::once(fields.as_slice());
        assert_eq!(store.estimate_insert_growth("rows", rows.clone(), false), 0);
        let estimate = store.estimate_insert_growth("rows", rows.clone(), true);
        let columns = vec!["id".to_string()];
        store
            .create_index(
                "idx_id",
                "rows",
                &columns,
                IndexMethodKind::Hash,
                false,
                &[],
            )
            .expect("auto index");
        store.register(RegisteredIndex {
            name: "idx_id".to_string(),
            collection: "rows".to_string(),
            columns,
            method: IndexMethodKind::Hash,
            unique: false,
        });
        store
            .index_entity_insert("rows", EntityId::new(1), &fields)
            .expect("single");
        assert!(
            estimate >= store.memory_bytes(),
            "initial header and entry must fit"
        );
        assert_eq!(
            store.estimate_insert_growth("rows", rows.clone(), true),
            store.estimate_insert_growth("rows", rows, false),
            "registered id is not charged twice"
        );
        assert_eq!(
            store.estimate_insert_growth("rows", std::iter::once([].as_slice()), true),
            0,
            "missing fields do not create index entries"
        );
    }

    #[test]
    fn row_index_key_size_matches_the_existing_encoding() {
        let uuid = Value::Uuid([0xaa; 16]);
        assert_eq!(value_to_bytes(&uuid), [0xaa; 16]);
        for value in [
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
            assert_eq!(
                value_to_bytes_len(&value),
                value_to_bytes(&value).len() as u64
            );
        }
    }

    fn ids(values: &[EntityId]) -> Vec<u64> {
        values.iter().map(|id| id.raw()).collect()
    }

    fn assert_memory_accounting(manager: &SortedIndexManager) {
        let single = manager
            .indices
            .read()
            .values()
            .map(|index| {
                std::mem::size_of::<SortedColumnIndex>()
                    + index
                        .entries
                        .iter()
                        .map(|(key, ids)| btree_entry_bytes(std::iter::once(key), ids.len()))
                        .sum::<usize>()
            })
            .sum::<usize>();
        let composite = manager
            .composite
            .read()
            .values()
            .map(|index| {
                let entries_bytes = match &index.entries {
                    CompositeEntries::Empty => 0,
                    CompositeEntries::PairScalar { map, .. } => map
                        .values()
                        .map(|ids| {
                            PAIR_SCALAR_ENTRY_BYTES + ids.len() * std::mem::size_of::<EntityId>()
                        })
                        .sum::<usize>(),
                    CompositeEntries::Generic(map) => map
                        .iter()
                        .map(|(key, ids)| btree_entry_bytes(key.iter(), ids.len()))
                        .sum::<usize>(),
                };
                std::mem::size_of::<SortedCompositeIndex>() + entries_bytes
            })
            .sum::<usize>();
        assert_eq!(manager.memory_bytes(), (single + composite) as u64);
    }

    #[test]
    fn memory_accounting_tracks_sorted_updates_deletes_and_rebuilds() {
        let manager = SortedIndexManager::new();
        manager
            .indices
            .write()
            .insert(("items".into(), "key".into()), SortedColumnIndex::new());
        let columns = vec!["key".to_string(), "group".to_string()];
        let mut entities = Vec::new();
        for id in 0..128 {
            let value = Value::text(format!("key-{}", id % 13));
            manager.insert_one("items", "key", &value, EntityId::new(id));
            manager.insert_one("items", "key", &value, EntityId::new(id));
            entities.push((
                EntityId::new(id),
                vec![("key".into(), value), ("group".into(), Value::Integer(1))],
            ));
            assert_memory_accounting(&manager);
        }
        manager.build_composite("items", &columns, &entities);
        assert_memory_accounting(&manager);
        for (id, fields) in &entities {
            manager.delete_one("items", "key", &fields[0].1, *id);
            manager.delete_one("items", "key", &fields[0].1, *id);
            let updated = vec![
                ("key".into(), Value::text("updated")),
                ("group".into(), Value::Integer(2)),
            ];
            manager.composite_entity_update("items", &columns, *id, fields, &updated);
            assert_memory_accounting(&manager);
            manager.composite_entity_update("items", &columns, *id, &updated, &[]);
            assert_memory_accounting(&manager);
        }
        manager.build_composite("items", &columns, &entities);
        assert_memory_accounting(&manager);
        manager.composite.write().clear();
        manager.indices.write().clear();
        assert_eq!(manager.memory_bytes(), 0);
    }

    #[test]
    fn h3_cell_value_encodes_geopoint_to_unsigned_cell() {
        // Paris (Notre-Dame). i32 micro-degrees.
        let paris = Value::GeoPoint(48_856_600, 2_352_200);
        let cell = h3_cell_value(&paris, 9).expect("geopoint must encode to a cell");
        match cell {
            Value::UnsignedInteger(n) => {
                assert_ne!(n, 0, "valid coordinate must not yield the 0 sentinel");
                assert_eq!(
                    n,
                    crate::geo::h3::lat_lng_to_cell(48.8566, 2.3522, 9),
                    "index key must match the slice-1 encode of the same point"
                );
            }
            other => panic!("expected UnsignedInteger cell, got {other:?}"),
        }

        // Finer resolution yields a different (child) cell id.
        let fine = h3_cell_value(&paris, 12).unwrap();
        assert_ne!(
            fine, cell,
            "a finer resolution must produce a distinct cell"
        );
    }

    #[test]
    fn h3_cell_value_rejects_non_geopoint() {
        assert!(h3_cell_value(&Value::Integer(5), 9).is_none());
        assert!(h3_cell_value(&Value::text("48.8,2.3".to_string()), 9).is_none());
    }

    #[test]
    fn h3_cell_value_uses_shared_geo_recognition_for_json_objects() {
        let value = Value::Json(br#"{"latitude":48.8566,"longitude":2.3522}"#.to_vec());
        let cell = h3_cell_value(&value, 9).expect("json object coordinate must encode");
        assert_eq!(
            cell,
            Value::UnsignedInteger(crate::geo::h3::lat_lng_to_cell(48.8566, 2.3522, 9))
        );

        let geojson = Value::Json(br#"{"type":"Point","coordinates":[2.3522,48.8566]}"#.to_vec());
        let cell = h3_cell_value(&geojson, 9).expect("GeoJSON Point must encode");
        assert_eq!(
            cell,
            Value::UnsignedInteger(crate::geo::h3::lat_lng_to_cell(48.8566, 2.3522, 9))
        );
    }

    #[test]
    fn h3_cell_value_rejects_shared_geo_non_goals() {
        for value in [
            Value::Json(br#"{"lat":"48.8566","lon":"2.3522"}"#.to_vec()),
            Value::Json(br#"{"type":"Polygon","coordinates":[[2.3522,48.8566]]}"#.to_vec()),
            Value::Json(br#"{"type":"Point","coordinates":[2.3522]}"#.to_vec()),
            Value::Json(br#"{"type":"Point","coordinates":[2.3522,48.8566,0]}"#.to_vec()),
            Value::Json(br#"{"lat":48.8566}"#.to_vec()),
            Value::Json(br#"{"lat":91.0,"lon":2.3522}"#.to_vec()),
            Value::Json(br#"{"type":"Point","coordinates":[2.3522,91.0]}"#.to_vec()),
        ] {
            assert_eq!(h3_cell_value(&value, 9), None, "{value:?}");
        }
    }

    #[test]
    fn derive_h3_cell_entities_skips_missing_and_non_geo_rows() {
        let entities = vec![
            (
                EntityId::new(1),
                vec![("loc".to_string(), Value::GeoPoint(48_856_600, 2_352_200))],
            ),
            // No `loc` column — skipped.
            (
                EntityId::new(2),
                vec![("id".to_string(), Value::Integer(2))],
            ),
            // `loc` present but not a geo point — skipped.
            (
                EntityId::new(3),
                vec![("loc".to_string(), Value::Integer(0))],
            ),
        ];
        let derived = derive_h3_cell_entities(&entities, "loc", 9);
        assert_eq!(derived.len(), 1, "only the valid geo row is indexed");
        assert_eq!(derived[0].0, EntityId::new(1));
        assert!(matches!(
            derived[0].1.first(),
            Some((c, Value::UnsignedInteger(_))) if c == "loc"
        ));
    }

    #[test]
    fn test_sorted_key_supports_text_ranges() {
        let mut index = SortedColumnIndex::new();
        index.insert(
            value_to_sorted_key(&Value::text("alpha".to_string())).unwrap(),
            EntityId::new(1),
        );
        index.insert(
            value_to_sorted_key(&Value::text("bravo".to_string())).unwrap(),
            EntityId::new(2),
        );
        index.insert(
            value_to_sorted_key(&Value::text("charlie".to_string())).unwrap(),
            EntityId::new(3),
        );

        assert_eq!(
            ids(&index
                .greater_than(value_to_sorted_key(&Value::text("alpha".to_string())).unwrap())
                .unwrap()),
            vec![2, 3]
        );
        assert_eq!(
            ids(&index
                .less_equal(value_to_sorted_key(&Value::text("alpha".to_string())).unwrap())
                .unwrap()),
            vec![1]
        );
        assert_eq!(
            ids(&index
                .range(
                    value_to_sorted_key(&Value::text("bravo".to_string())).unwrap(),
                    value_to_sorted_key(&Value::text("charlie".to_string())).unwrap(),
                )
                .unwrap()),
            vec![2, 3]
        );
    }

    #[test]
    fn test_sorted_index_disables_range_lookup_when_mixed_families_are_present() {
        let manager = SortedIndexManager::new();
        let entities = vec![
            (
                EntityId::new(1),
                vec![("score".to_string(), Value::Integer(10))],
            ),
            (
                EntityId::new(2),
                vec![("score".to_string(), Value::Float(10.5))],
            ),
        ];

        manager.build_index("numbers", "score", &entities);

        assert_eq!(
            manager.range_lookup(
                "numbers",
                "score",
                value_to_sorted_key(&Value::Integer(0)).unwrap(),
                value_to_sorted_key(&Value::Integer(20)).unwrap(),
            ),
            None
        );
    }

    #[test]
    fn test_sorted_index_keeps_exact_in_lookup_when_mixed_families_are_present() {
        let manager = SortedIndexManager::new();
        let entities = vec![
            (
                EntityId::new(1),
                vec![("mixed".to_string(), Value::Integer(10))],
            ),
            (
                EntityId::new(2),
                vec![("mixed".to_string(), Value::text("ten".to_string()))],
            ),
        ];

        manager.build_index("mixed_table", "mixed", &entities);

        let matched = manager
            .in_lookup_limited(
                "mixed_table",
                "mixed",
                &[value_to_sorted_key(&Value::Integer(10)).unwrap()],
                10,
            )
            .unwrap();
        assert_eq!(ids(&matched), vec![1]);
    }

    #[test]
    fn test_index_entity_insert_errors_when_registered_hash_index_is_missing() {
        let store = IndexStore::new();
        store.register(RegisteredIndex {
            name: "idx_email".to_string(),
            collection: "users".to_string(),
            columns: vec!["email".to_string()],
            method: IndexMethodKind::Hash,
            unique: false,
        });

        let err = store
            .index_entity_insert(
                "users",
                EntityId::new(1),
                &[("email".to_string(), Value::text("a@b.com".to_string()))],
            )
            .expect_err("missing backing hash index should surface as an error");

        assert!(err.contains("idx_email"));
        assert!(err.contains("users"));
    }

    #[test]
    fn test_index_entity_insert_batch_maintains_composite_btree() {
        let store = IndexStore::new();
        let columns = vec!["city".to_string(), "age".to_string()];
        store
            .create_index(
                "idx_city_age",
                "users",
                &columns,
                IndexMethodKind::BTree,
                false,
                &[],
            )
            .unwrap();
        store.register(RegisteredIndex {
            name: "idx_city_age".to_string(),
            collection: "users".to_string(),
            columns: columns.clone(),
            method: IndexMethodKind::BTree,
            unique: false,
        });

        let rows = vec![
            (
                EntityId::new(1),
                vec![
                    ("city".to_string(), Value::text("NYC".to_string())),
                    ("age".to_string(), Value::Integer(30)),
                ],
            ),
            (
                EntityId::new(2),
                vec![
                    ("city".to_string(), Value::text("LA".to_string())),
                    ("age".to_string(), Value::Integer(30)),
                ],
            ),
            (
                EntityId::new(3),
                vec![
                    ("city".to_string(), Value::text("NYC".to_string())),
                    ("age".to_string(), Value::Integer(40)),
                ],
            ),
        ];

        store.index_entity_insert_batch("users", &rows).unwrap();

        let found = store
            .sorted
            .composite_prefix_range_lookup(
                "users",
                &columns,
                &[value_to_sorted_key(&Value::text("NYC".to_string())).unwrap()],
                value_to_sorted_key(&Value::Integer(20)).unwrap(),
                value_to_sorted_key(&Value::Integer(45)).unwrap(),
                10,
            )
            .unwrap();
        assert_eq!(ids(&found), vec![1, 3]);
    }

    /// Helper that fully provisions a hash index on `users.email` with
    /// the matching registry entry — the realistic state after a
    /// `CREATE INDEX` call.
    fn provision_hash_index(store: &IndexStore) {
        store
            .create_index(
                "idx_email",
                "users",
                &["email".to_string()],
                IndexMethodKind::Hash,
                false,
                &[],
            )
            .unwrap();
        store.register(RegisteredIndex {
            name: "idx_email".to_string(),
            collection: "users".to_string(),
            columns: vec!["email".to_string()],
            method: IndexMethodKind::Hash,
            unique: false,
        });
    }

    #[test]
    fn test_index_entity_delete_removes_row_from_hash_index() {
        let store = IndexStore::new();
        provision_hash_index(&store);
        let id = EntityId::new(7);
        let key = ("email".to_string(), Value::text("a@b.com".to_string()));

        store
            .index_entity_insert("users", id, &[key.clone()])
            .unwrap();
        assert_eq!(
            ids(&store.hash_lookup("users", "idx_email", b"a@b.com").unwrap()),
            vec![7]
        );

        store
            .index_entity_delete("users", id, &[key.clone()])
            .unwrap();
        assert!(store
            .hash_lookup("users", "idx_email", b"a@b.com")
            .unwrap()
            .is_empty());
    }

    #[test]
    fn test_index_entity_delete_tolerates_missing_index() {
        // No backing hash index exists — delete must still return Ok
        // (deleting from a dropped index is a non-fatal no-op).
        let store = IndexStore::new();
        store.register(RegisteredIndex {
            name: "idx_email".to_string(),
            collection: "users".to_string(),
            columns: vec!["email".to_string()],
            method: IndexMethodKind::Hash,
            unique: false,
        });
        store
            .index_entity_delete(
                "users",
                EntityId::new(1),
                &[("email".to_string(), Value::text("a@b.com".to_string()))],
            )
            .expect("delete must tolerate a missing backing index");
    }

    #[test]
    fn test_index_entity_update_moves_row_to_new_key() {
        let store = IndexStore::new();
        provision_hash_index(&store);
        let id = EntityId::new(11);
        let old = ("email".to_string(), Value::text("old@x.com".to_string()));
        let new = ("email".to_string(), Value::text("new@x.com".to_string()));

        store
            .index_entity_insert("users", id, &[old.clone()])
            .unwrap();

        store
            .index_entity_update("users", id, &[old.clone()], &[new.clone()])
            .unwrap();

        // Lookup under old key returns nothing, new key returns the id.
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
        // Update where the indexed column value didn't change must
        // leave the index untouched (no spurious delete + reinsert).
        let store = IndexStore::new();
        provision_hash_index(&store);
        let id = EntityId::new(13);
        let same = ("email".to_string(), Value::text("a@b.com".to_string()));

        store
            .index_entity_insert("users", id, &[same.clone()])
            .unwrap();
        store
            .index_entity_update("users", id, &[same.clone()], &[same.clone()])
            .unwrap();
        assert_eq!(
            ids(&store.hash_lookup("users", "idx_email", b"a@b.com").unwrap()),
            vec![13]
        );
    }

    #[test]
    fn test_index_entity_update_indexes_newly_added_column() {
        // Column present only in `new_fields` (was absent in `old`)
        // must be inserted into the index via the damage_vector.added
        // bucket.
        let store = IndexStore::new();
        provision_hash_index(&store);
        let id = EntityId::new(17);
        let old: Vec<(String, Value)> = vec![]; // email wasn't set before
        let new = vec![("email".to_string(), Value::text("fresh@x.com".to_string()))];

        store.index_entity_update("users", id, &old, &new).unwrap();

        assert_eq!(
            ids(&store
                .hash_lookup("users", "idx_email", b"fresh@x.com")
                .unwrap()),
            vec![17]
        );
    }

    #[test]
    fn test_index_entity_update_removes_dropped_column() {
        // Column present in `old_fields` but absent from `new_fields`
        // (SET email = NULL / DROP column) must be removed via the
        // damage_vector.removed bucket.
        let store = IndexStore::new();
        provision_hash_index(&store);
        let id = EntityId::new(19);
        let old = vec![("email".to_string(), Value::text("bye@x.com".to_string()))];
        let new: Vec<(String, Value)> = vec![]; // email dropped

        store.index_entity_insert("users", id, &old).unwrap();
        assert_eq!(
            ids(&store
                .hash_lookup("users", "idx_email", b"bye@x.com")
                .unwrap()),
            vec![19]
        );

        store.index_entity_update("users", id, &old, &new).unwrap();

        assert!(store
            .hash_lookup("users", "idx_email", b"bye@x.com")
            .unwrap()
            .is_empty());
    }

    #[test]
    fn test_index_entity_update_ignores_non_indexed_column_changes() {
        // Changing a column that isn't registered in the index
        // registry must be a no-op — touch the index zero times.
        let store = IndexStore::new();
        provision_hash_index(&store); // only idx_email is registered
        let id = EntityId::new(23);

        let insert = vec![("email".to_string(), Value::text("a@b.com".to_string()))];
        store.index_entity_insert("users", id, &insert).unwrap();

        // Update only changes `age` (not registered). email unchanged.
        let old = vec![
            ("email".to_string(), Value::text("a@b.com".to_string())),
            ("age".to_string(), Value::Integer(30)),
        ];
        let new = vec![
            ("email".to_string(), Value::text("a@b.com".to_string())),
            ("age".to_string(), Value::Integer(31)),
        ];
        store.index_entity_update("users", id, &old, &new).unwrap();

        // Index is still intact under the unchanged email key.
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
        let checkpoint = index.admit_checkpoint().expect("no statement is inside");
        let (started_tx, started_rx) = mpsc::channel();
        let (marked_tx, marked_rx) = mpsc::channel();
        let writer = {
            let index = Arc::clone(&index);
            thread::spawn(move || {
                started_tx.send(()).unwrap();
                let _guard = index.begin_indexed_mutation("t");
                marked_tx
                    .send(index.indexed_mutation_active_for("t"))
                    .unwrap();
            })
        };
        started_rx.recv().unwrap();
        assert!(
            marked_rx.recv_timeout(Duration::from_millis(150)).is_err(),
            "the statement marked its table inside the checkpoint"
        );
        assert!(!index.indexed_mutation_active_for("t"));
        drop(checkpoint);
        assert!(marked_rx.recv_timeout(LONG).expect("the statement runs"));
        writer.join().unwrap();
        assert!(!index.indexed_mutation_active_for("t"));
    }

    #[test]
    fn an_insert_that_arrives_during_a_checkpoint_waits_before_it_opens_its_window() {
        let index = Arc::new(IndexStore::new());
        let checkpoint = index.admit_checkpoint().expect("no statement is inside");
        let (opened_tx, opened_rx) = mpsc::channel();
        let writer = {
            let index = Arc::clone(&index);
            thread::spawn(move || {
                let _guard = index.begin_insert_publication("t", 0);
                opened_tx.send(()).unwrap();
            })
        };
        assert!(opened_rx.recv_timeout(Duration::from_millis(150)).is_err());
        // No window is open: a reader does not have to wait for one or scan.
        assert!(index.await_insert_publications("t", None));
        drop(checkpoint);
        opened_rx.recv_timeout(LONG).expect("the insert runs");
        writer.join().unwrap();
    }

    #[test]
    fn a_checkpoint_lets_the_statements_inside_finish_and_gives_up_on_one_that_does_not() {
        let gate = Arc::new(CheckpointGate::default());
        let inside = gate.admit_mutation(LONG);

        let other = Arc::clone(&gate);
        let (admitted, waited) = thread::spawn(move || {
            let began = Instant::now();
            (other.admit_checkpoint(SHORT).is_some(), began.elapsed())
        })
        .join()
        .unwrap();
        assert!(!admitted, "a statement was still inside");
        assert!(waited >= SHORT);

        // It gave the gate up: the next statement does not wait for it.
        let other = Arc::clone(&gate);
        let waited = thread::spawn(move || {
            let began = Instant::now();
            drop(other.admit_mutation(LONG));
            began.elapsed()
        })
        .join()
        .unwrap();
        assert!(waited < Duration::from_secs(1), "waited {waited:?}");

        let other = Arc::clone(&gate);
        let checkpoint = thread::spawn(move || other.admit_checkpoint(LONG).is_some());
        thread::sleep(Duration::from_millis(30));
        drop(inside);
        assert!(checkpoint.join().unwrap(), "the statement finished in time");
    }

    /// A statement inside may need the fence to leave.
    #[test]
    fn a_checkpoint_that_holds_the_fence_does_not_wait_for_the_statements_inside() {
        let gate = Arc::new(CheckpointGate::default());
        let inside = gate.admit_mutation(LONG);
        let other = Arc::clone(&gate);
        let (admitted, waited) = thread::spawn(move || {
            let fence = publication_fence::PublicationFence::new();
            let _held = fence.lock();
            let began = Instant::now();
            (other.admit_checkpoint(LONG).is_some(), began.elapsed())
        })
        .join()
        .unwrap();
        assert!(!admitted, "a statement was still inside");
        assert!(waited < Duration::from_secs(1), "waited {waited:?}");
        drop(inside);
    }

    #[test]
    fn a_statement_already_inside_and_the_checkpoint_itself_never_wait() {
        let gate = Arc::new(CheckpointGate::default());
        let outer = gate.admit_mutation(LONG);
        let other = Arc::clone(&gate);
        let (asked_tx, asked_rx) = mpsc::channel();
        let checkpoint = thread::spawn(move || {
            asked_tx.send(()).unwrap();
            let admission = other.admit_checkpoint(LONG);
            let holds = admission.is_some();
            // The checkpoint runs index maintenance of its own.
            let began = Instant::now();
            drop(other.admit_mutation(LONG));
            (holds, began.elapsed())
        });
        asked_rx.recv().unwrap();
        thread::sleep(Duration::from_millis(30));

        // The checkpoint is waiting for `outer`. A nested interval of the
        // same statement must not wait for the checkpoint in turn.
        let began = Instant::now();
        let nested = gate.admit_mutation(LONG);
        assert!(began.elapsed() < Duration::from_secs(1));
        // Nor does a checkpoint this statement runs wait for the statement.
        let began = Instant::now();
        assert!(gate.admit_checkpoint(LONG).is_none());
        assert!(began.elapsed() < Duration::from_secs(1));

        drop(nested);
        drop(outer);
        let (holds, waited) = checkpoint.join().unwrap();
        assert!(holds);
        assert!(waited < Duration::from_secs(1), "waited {waited:?}");
    }

    #[test]
    fn a_statement_goes_ahead_when_the_checkpoint_outlasts_its_wait() {
        let gate = Arc::new(CheckpointGate::default());
        let other = Arc::clone(&gate);
        let (holds_tx, holds_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel::<()>();
        let checkpoint = thread::spawn(move || {
            let _admission = other.admit_checkpoint(LONG).expect("nothing inside");
            holds_tx.send(()).unwrap();
            release_rx.recv().unwrap();
        });
        holds_rx.recv().unwrap();
        let began = Instant::now();
        let admission = gate.admit_mutation(SHORT);
        let waited = began.elapsed();
        assert!(
            waited >= SHORT && waited < Duration::from_secs(2),
            "waited {waited:?}"
        );
        drop(admission);
        release_tx.send(()).unwrap();
        checkpoint.join().unwrap();
    }
}

#[cfg(test)]
mod skip_scan_tests {
    use super::*;
    use std::ops::Bound;

    #[test]
    fn composite_skip_scan_pair_scalar_eq_and_range_visits_o_d_log_n() {
        let mut idx = SortedCompositeIndex::new();
        let cols = vec!["region_id".to_string(), "score".to_string()];
        // 8 distinct leading prefixes x 2,500 rows each = 20,000 total rows.
        let mut next_id = 1u64;
        let mut expected_1337 = Vec::new();
        let mut expected_range = Vec::new();
        let mut expected_bounded_lead = Vec::new();
        for region in 0..8i64 {
            for score in 0..2500i64 {
                let id = EntityId::new(next_id);
                next_id += 1;
                idx.insert_fields(
                    &cols,
                    id,
                    &[
                        ("region_id".to_string(), Value::Integer(region)),
                        ("score".to_string(), Value::Integer(score)),
                    ],
                );
                if score == 1337 {
                    expected_1337.push(id);
                    if (2..=4).contains(&region) {
                        expected_bounded_lead.push(id);
                    }
                }
                if (100..=102).contains(&score) {
                    expected_range.push(id);
                }
            }
        }
        assert_eq!(idx.len(), 20_000);

        // 1. Trailing equality: WHERE score = 1337
        let k1337 = value_to_sorted_key(&Value::Integer(1337)).unwrap();
        let (ids, stats) = idx
            .skip_scan(
                &[],
                None,
                1,
                (Bound::Included(&k1337), Bound::Included(&k1337)),
                usize::MAX,
                DEFAULT_SKIP_SCAN_MAX_PREFIX_JUMPS,
            )
            .expect("skip scan should succeed for D=8 on N=20,000");
        assert_eq!(ids, expected_1337);
        assert_eq!(stats.prefix_jumps, 8);
        assert_eq!(stats.matched_ids, 8);
        assert!(
            stats.keys_visited < 50,
            "expected O(D * log N) keys visited, got {}",
            stats.keys_visited
        );

        // 2. Trailing range: WHERE score BETWEEN 100 AND 102
        let k100 = value_to_sorted_key(&Value::Integer(100)).unwrap();
        let k102 = value_to_sorted_key(&Value::Integer(102)).unwrap();
        let (ids, stats) = idx
            .skip_scan(
                &[],
                None,
                1,
                (Bound::Included(&k100), Bound::Included(&k102)),
                usize::MAX,
                DEFAULT_SKIP_SCAN_MAX_PREFIX_JUMPS,
            )
            .expect("range skip scan");
        assert_eq!(ids, expected_range);
        assert_eq!(stats.prefix_jumps, 8);
        assert_eq!(stats.matched_ids, 24);
        assert!(stats.keys_visited < 64);

        // 3. Constrained leading range + trailing eq: WHERE region_id BETWEEN 2 AND 4 AND score = 1337
        let r2 = value_to_sorted_key(&Value::Integer(2)).unwrap();
        let r4 = value_to_sorted_key(&Value::Integer(4)).unwrap();
        let (ids, stats) = idx
            .skip_scan(
                &[],
                Some((Bound::Included(&r2), Bound::Included(&r4))),
                1,
                (Bound::Included(&k1337), Bound::Included(&k1337)),
                usize::MAX,
                DEFAULT_SKIP_SCAN_MAX_PREFIX_JUMPS,
            )
            .expect("bounded leading range skip scan");
        assert_eq!(ids, expected_bounded_lead);
        assert_eq!(stats.prefix_jumps, 3);
        assert_eq!(stats.matched_ids, 3);
    }

    #[test]
    fn composite_skip_scan_generic_3col_intermediate_skip_and_null_leading() {
        let mut idx = SortedCompositeIndex::new();
        let cols = vec![
            "tenant".to_string(),
            "status".to_string(),
            "created_at".to_string(),
        ];
        let mut next_id = 1u64;
        let tenants = [Value::Null, Value::text("acme"), Value::text("beta")];
        let statuses = [Value::Null, Value::text("open"), Value::text("closed")];
        let mut expected_ts50 = Vec::new();
        let mut expected_acme_range = Vec::new();
        let mut expected_lt_3 = Vec::new();

        for tenant in &tenants {
            for status in &statuses {
                // Include a NULL created_at row under each (tenant, status) prefix.
                let null_id = EntityId::new(next_id);
                next_id += 1;
                idx.insert_fields(
                    &cols,
                    null_id,
                    &[
                        ("tenant".to_string(), tenant.clone()),
                        ("status".to_string(), status.clone()),
                        ("created_at".to_string(), Value::Null),
                    ],
                );
                for ts in 0..100i64 {
                    let id = EntityId::new(next_id);
                    next_id += 1;
                    idx.insert_fields(
                        &cols,
                        id,
                        &[
                            ("tenant".to_string(), tenant.clone()),
                            ("status".to_string(), status.clone()),
                            ("created_at".to_string(), Value::Integer(ts)),
                        ],
                    );
                    if ts == 50 {
                        expected_ts50.push(id);
                    }
                    if *tenant == Value::text("acme") && (10..=11).contains(&ts) {
                        expected_acme_range.push(id);
                    }
                    if ts < 3 {
                        expected_lt_3.push(id);
                    }
                }
            }
        }

        // 1. Skip 2 leading columns (tenant, status) including NULL leading values.
        let k50 = value_to_sorted_key(&Value::Integer(50)).unwrap();
        let (mut ids, stats) = idx
            .skip_scan(
                &[],
                None,
                2,
                (Bound::Included(&k50), Bound::Included(&k50)),
                usize::MAX,
                DEFAULT_SKIP_SCAN_MAX_PREFIX_JUMPS,
            )
            .expect("3-col skip 2");
        ids.sort_unstable();
        expected_ts50.sort_unstable();
        assert_eq!(ids, expected_ts50);
        assert_eq!(stats.prefix_jumps, 9);

        // 2. Fixed tenant = 'acme', skip intermediate column `status`, seek `created_at BETWEEN 10 AND 11`.
        let k_acme = value_to_sorted_key(&Value::text("acme")).unwrap();
        let k10 = value_to_sorted_key(&Value::Integer(10)).unwrap();
        let k11 = value_to_sorted_key(&Value::Integer(11)).unwrap();
        let (mut ids, stats) = idx
            .skip_scan(
                &[k_acme],
                None,
                2,
                (Bound::Included(&k10), Bound::Included(&k11)),
                usize::MAX,
                DEFAULT_SKIP_SCAN_MAX_PREFIX_JUMPS,
            )
            .expect("3-col intermediate skip");
        ids.sort_unstable();
        expected_acme_range.sort_unstable();
        assert_eq!(ids, expected_acme_range);
        assert_eq!(stats.prefix_jumps, 3);

        // 3. Unbounded lower bound (`created_at < 3`) must NEVER return NULL `created_at` rows!
        let k3 = value_to_sorted_key(&Value::Integer(3)).unwrap();
        let (mut ids, stats) = idx
            .skip_scan(
                &[],
                None,
                2,
                (Bound::Unbounded, Bound::Excluded(&k3)),
                usize::MAX,
                DEFAULT_SKIP_SCAN_MAX_PREFIX_JUMPS,
            )
            .expect("lt skip scan excludes NULL");
        ids.sort_unstable();
        expected_lt_3.sort_unstable();
        assert_eq!(ids, expected_lt_3);
        assert_eq!(stats.prefix_jumps, 9);
    }

    #[test]
    fn composite_skip_scan_high_cardinality_guardrail_aborts_cleanly() {
        let mut idx = SortedCompositeIndex::new();
        let cols = vec!["uid".to_string(), "bucket".to_string()];
        for i in 0..2000u64 {
            idx.insert_fields(
                &cols,
                EntityId::new(i + 1),
                &[
                    ("uid".to_string(), Value::text(format!("uuid-{i:06}"))),
                    ("bucket".to_string(), Value::Integer((i % 10) as i64)),
                ],
            );
        }
        let k5 = value_to_sorted_key(&Value::Integer(5)).unwrap();
        assert!(
            idx.skip_scan(
                &[],
                None,
                1,
                (Bound::Included(&k5), Bound::Included(&k5)),
                usize::MAX,
                DEFAULT_SKIP_SCAN_MAX_PREFIX_JUMPS,
            )
            .is_none(),
            "high-cardinality leading column must abort skip scan via cost guardrail"
        );
        assert!(
            !idx.skip_scan_is_viable(
                &[],
                None,
                1,
                CanonicalKeyFamily::Integer,
                DEFAULT_SKIP_SCAN_MAX_PREFIX_JUMPS,
            ),
            "EXPLAIN viability probe must reject high-cardinality prefix"
        );
    }

    #[test]
    fn composite_skip_scan_mixed_family_fails_closed() {
        let mut idx = SortedCompositeIndex::new();
        let cols = vec!["tenant".to_string(), "val".to_string()];
        idx.insert_fields(
            &cols,
            EntityId::new(1),
            &[
                ("tenant".to_string(), Value::text("a")),
                ("val".to_string(), Value::Integer(1)),
            ],
        );
        idx.insert_fields(
            &cols,
            EntityId::new(2),
            &[
                ("tenant".to_string(), Value::text("b")),
                ("val".to_string(), Value::Float(1.0)),
            ],
        );
        let k1 = value_to_sorted_key(&Value::Integer(1)).unwrap();
        assert!(
            idx.skip_scan(
                &[],
                None,
                1,
                (Bound::Included(&k1), Bound::Included(&k1)),
                usize::MAX,
                DEFAULT_SKIP_SCAN_MAX_PREFIX_JUMPS,
            )
            .is_none(),
            "mixed non-NULL families on seek column must fail closed"
        );
    }
}

#[cfg(test)]
mod indexed_lsn_tests {
    use super::*;
    use crate::cluster::range_causal_wait::IndexedWatermarkProvider;
    use std::sync::Arc;
    use std::time::Duration;

    #[test]
    fn collection_indexed_lsn_is_monotonic_per_collection_and_propagates_on_replace() {
        let store = IndexStore::new();
        assert_eq!(store.collection_indexed_lsn("orders"), 0);
        assert_eq!(store.collection_indexed_lsn("users"), 0);

        store.record_collection_indexed_lsn("orders", 7);
        assert_eq!(store.collection_indexed_lsn("orders"), 7);
        assert_eq!(store.collection_indexed_lsn("users"), 0);

        // Lower LSN never regresses the watermark.
        store.record_collection_indexed_lsn("orders", 5);
        assert_eq!(store.collection_indexed_lsn("orders"), 7);

        // Rebuilt replacement index propagates its watermark into the live store.
        let prepared = IndexStore::new();
        prepared.record_collection_indexed_lsn("orders", 14);
        store.replace_collection_from("orders", prepared);
        assert_eq!(store.collection_indexed_lsn("orders"), 14);

        // Trait delegation returns the identical watermark.
        let provider: &dyn IndexedWatermarkProvider = &store;
        assert_eq!(provider.collection_indexed_lsn("orders"), 14);
        assert_eq!(provider.collection_indexed_lsn("users"), 0);
    }

    #[tokio::test]
    async fn wait_for_collection_indexed_lsn_wakes_immediately_without_polling() {
        let store = Arc::new(IndexStore::new());
        store.record_collection_indexed_lsn("orders", 7);

        assert!(
            store
                .wait_for_collection_indexed_lsn("orders", 7, Duration::ZERO)
                .await
        );
        assert!(
            !store
                .wait_for_collection_indexed_lsn("orders", 10, Duration::from_millis(20))
                .await
        );

        let writer = Arc::clone(&store);
        let updater = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(15)).await;
            writer.record_collection_indexed_lsn("orders", 10);
        });
        assert!(
            store
                .wait_for_collection_indexed_lsn("orders", 10, Duration::from_secs(2))
                .await
        );
        updater.await.expect("invariant: updater task completed");
    }
}
