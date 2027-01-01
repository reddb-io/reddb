use crate::api::{RedDBError, RedDBResult};
use crate::catalog::CollectionModel;
#[cfg(all(feature = "server", not(target_family = "wasm")))]
use crate::cluster::range_causal_wait::IndexedWatermarkProvider;
use crate::storage::transaction::snapshot::Snapshot;
use crate::storage::unified::hash_index::{HashCandidates, ShardedHashIndex};
use crate::storage::{EntityData, EntityKind, RedDB, StoreError, UnifiedEntity};
use parking_lot::{Mutex, MutexGuard, RwLock};
use std::borrow::Cow;
use std::cell::Cell;
use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::marker::PhantomData;
use std::ops::Bound::{self, Excluded, Included, Unbounded};
use std::ops::RangeBounds;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::storage::unified::bitmap_index::BitmapIndexManager;
use crate::storage::unified::entity::EntityId;
use crate::storage::unified::hash_index::{CompactPostings, HashIndexConfig, HashIndexManager};
use crate::storage::unified::store::publication_fence;
use reddb_types::{value_to_canonical_key, CanonicalKey, CanonicalKeyFamily, Value};

pub(crate) mod candidates;
pub(super) mod cron;
use cron::CronIndex;

const BTREE_ENTRY_OVERHEAD_BYTES: usize = 48;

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

fn btree_entry_bytes<'a>(
    key_parts: impl Iterator<Item = &'a CanonicalKey>,
    posted_ids: usize,
) -> usize {
    key_parts.map(canonical_key_bytes).sum::<usize>()
        + posted_ids * std::mem::size_of::<EntityId>()
        + BTREE_ENTRY_OVERHEAD_BYTES
}

pub struct SortedColumnIndex {
    entries: BTreeMap<CanonicalKey, CompactPostings>,
    entry_memory_bytes: usize,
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
        if let Entry::Vacant(ref entry) = entry {
            self.entry_memory_bytes += btree_entry_bytes(std::iter::once(entry.key()), 0);
        }
        self.entry_memory_bytes += std::mem::size_of::<EntityId>();
        entry.or_default().push(entity_id);
    }
    pub fn insert_idempotent(&mut self, key: CanonicalKey, entity_id: EntityId) -> bool {
        if self
            .entries
            .get(&key)
            .is_some_and(|postings| postings.as_slice().contains(&entity_id))
        {
            return false;
        }
        self.insert(key, entity_id);
        true
    }
    fn range_enabled(&self, family: CanonicalKeyFamily) -> bool {
        !self.has_mixed_families && self.range_family == Some(family)
    }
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
    fn range_by<R: RangeBounds<CanonicalKey>>(
        &self,
        family: CanonicalKeyFamily,
        range: R,
        limit: usize,
    ) -> Option<Vec<EntityId>> {
        self.range_enabled(family)
            .then(|| self.collect_range_inner(range, None, limit))
    }
    fn bounded_range(
        &self,
        low: CanonicalKey,
        high: CanonicalKey,
        limit: usize,
    ) -> Option<Vec<EntityId>> {
        if !self.range_enabled(low.family()) || low.family() != high.family() {
            return None;
        }
        Some(if low > high {
            Vec::new()
        } else {
            self.collect_range_inner(low..=high, None, limit)
        })
    }
    pub fn range(&self, low: CanonicalKey, high: CanonicalKey) -> Option<Vec<EntityId>> {
        self.bounded_range(low, high, usize::MAX)
    }
    pub fn greater_than(&self, threshold: CanonicalKey) -> Option<Vec<EntityId>> {
        self.greater_than_limited(threshold, usize::MAX)
    }
    pub fn greater_equal(&self, threshold: CanonicalKey) -> Option<Vec<EntityId>> {
        self.greater_equal_limited(threshold, usize::MAX)
    }
    pub fn less_than(&self, threshold: CanonicalKey) -> Option<Vec<EntityId>> {
        self.less_than_limited(threshold, usize::MAX)
    }
    pub fn less_equal(&self, threshold: CanonicalKey) -> Option<Vec<EntityId>> {
        self.less_equal_limited(threshold, usize::MAX)
    }
    pub fn len(&self) -> usize {
        self.entries.values().map(|v| v.len()).sum()
    }
    pub fn memory_bytes(&self) -> usize {
        std::mem::size_of::<Self>() + self.entry_memory_bytes
    }
    pub fn range_limited(
        &self,
        low: CanonicalKey,
        high: CanonicalKey,
        limit: usize,
    ) -> Option<Vec<EntityId>> {
        self.bounded_range(low, high, limit)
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
        Some(if low > high || !self.families.contains(&low.family()) {
            Vec::new()
        } else {
            self.collect_range_inner(low..=high, None, limit)
        })
    }
    pub fn greater_than_limited(
        &self,
        threshold: CanonicalKey,
        limit: usize,
    ) -> Option<Vec<EntityId>> {
        self.range_by(threshold.family(), (Excluded(threshold), Unbounded), limit)
    }
    pub fn greater_equal_limited(
        &self,
        threshold: CanonicalKey,
        limit: usize,
    ) -> Option<Vec<EntityId>> {
        self.range_by(threshold.family(), (Included(threshold), Unbounded), limit)
    }
    pub fn less_than_limited(
        &self,
        threshold: CanonicalKey,
        limit: usize,
    ) -> Option<Vec<EntityId>> {
        self.range_by(threshold.family(), (Unbounded, Excluded(threshold)), limit)
    }
    pub fn less_equal_limited(
        &self,
        threshold: CanonicalKey,
        limit: usize,
    ) -> Option<Vec<EntityId>> {
        self.range_by(threshold.family(), (Unbounded, Included(threshold)), limit)
    }
    fn in_lookup_inner(
        &self,
        values: &[CanonicalKey],
        filter_set: Option<&HashSet<u64>>,
        limit: usize,
    ) -> Option<Vec<EntityId>> {
        let mut sorted_vals = values.to_vec();
        sorted_vals.sort_unstable();
        sorted_vals.dedup();
        let mut result = Vec::with_capacity(limit.min(sorted_vals.len() * 4));
        for key in &sorted_vals {
            if let Some(ids) = self.entries.get(key) {
                for &id in ids.iter() {
                    if filter_set.is_none_or(|set| set.contains(&id.raw())) {
                        result.push(id);
                        if result.len() >= limit {
                            return Some(result);
                        }
                    }
                }
            }
        }
        Some(result)
    }
    pub fn in_lookup_limited(
        &self,
        values: &[CanonicalKey],
        limit: usize,
    ) -> Option<Vec<EntityId>> {
        self.in_lookup_inner(values, None, limit)
    }
    pub fn in_lookup_limited_filtered_by_set(
        &self,
        values: &[CanonicalKey],
        filter_set: &HashSet<u64>,
        limit: usize,
    ) -> Option<Vec<EntityId>> {
        self.in_lookup_inner(values, Some(filter_set), limit)
    }
    pub fn range_lookup_values<R: RangeBounds<CanonicalKey>>(
        &self,
        range: R,
        limit: usize,
    ) -> Vec<CanonicalKey> {
        self.entries
            .range(range)
            .take(limit)
            .map(|(key, _)| key.clone())
            .collect()
    }
    pub fn in_lookup_values(&self, values: &[CanonicalKey], limit: usize) -> Vec<CanonicalKey> {
        let mut sorted_vals = values.to_vec();
        sorted_vals.sort_unstable();
        sorted_vals.dedup();
        sorted_vals
            .into_iter()
            .filter(|key| self.entries.contains_key(key))
            .take(limit)
            .collect()
    }
    fn collect_range_inner<R: RangeBounds<CanonicalKey>>(
        &self,
        range: R,
        filter_set: Option<&HashSet<u64>>,
        limit: usize,
    ) -> Vec<EntityId> {
        let cap = if filter_set.is_some() || limit == usize::MAX {
            0
        } else {
            limit.min(512)
        };
        let mut result = Vec::with_capacity(cap);
        for (_, ids) in self.entries.range(range) {
            if filter_set.is_none() && limit == usize::MAX {
                result.extend_from_slice(ids.as_slice());
                continue;
            }
            for &id in ids.iter() {
                if filter_set.is_none_or(|set| set.contains(&id.raw())) {
                    result.push(id);
                    if result.len() >= limit {
                        return result;
                    }
                }
            }
        }
        result
    }
    pub fn collect_range_filtered_by_set<R: RangeBounds<CanonicalKey>>(
        &self,
        range: R,
        filter_set: &HashSet<u64>,
        limit: usize,
    ) -> Option<Vec<EntityId>> {
        (!self.has_mixed_families).then(|| self.collect_range_inner(range, Some(filter_set), limit))
    }
}

pub const DEFAULT_SKIP_SCAN_MAX_PREFIX_JUMPS: usize = 256;

const SKIP_SCAN_SELECTIVITY_DIVISOR: usize = 8;
const SKIP_SCAN_MIN_CANDIDATES: usize = 128;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SkipScanStats {
    pub prefix_jumps: usize,
    pub keys_visited: usize,
    pub matched_ids: usize,
}

#[derive(Debug, Clone)]
enum CompositeKey {
    Pair([CanonicalKey; 2]),
    Many(Box<[CanonicalKey]>),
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

const PAIR_SCALAR_ENTRY_BYTES: usize = 40;

enum CompositeEntries {
    Empty,
    PairScalar {
        f0: CanonicalKeyFamily,
        f1: CanonicalKeyFamily,
        map: BTreeMap<(u64, u64), CompactPostings>,
    },
    Generic(BTreeMap<CompositeKey, CompactPostings>),
}

pub struct SortedCompositeIndex {
    entries: CompositeEntries,
    entry_memory_bytes: usize,
    col_non_null_families: Vec<Option<CanonicalKeyFamily>>,
    col_mixed_families: Vec<bool>,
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
                        if matches!(entry, Entry::Vacant(_)) {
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
        if let Entry::Vacant(ref entry) = entry {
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
        let (Some(k0), Some(k1)) = (value_to_canonical_key(v0), value_to_canonical_key(v1)) else {
            self.unindexed_rows = self.unindexed_rows.saturating_add(1);
            return false;
        };
        self.insert_key(CompositeKey::Pair([k0, k1]), entity_id);
        true
    }
    pub(crate) fn remove_pair_values(&mut self, v0: &Value, v1: &Value, entity_id: EntityId) {
        if let (Some(k0), Some(k1)) = (value_to_canonical_key(v0), value_to_canonical_key(v1)) {
            self.remove_key(&CompositeKey::Pair([k0, k1]), entity_id);
        }
    }
    pub(crate) fn remove_entity_ids_bulk(&mut self, removed: &HashSet<EntityId>) {
        if removed.is_empty() {
            return;
        }
        let reclaimed = match &mut self.entries {
            CompositeEntries::Empty => 0,
            CompositeEntries::PairScalar { map, .. } => {
                retain_postings(map, removed, |_| PAIR_SCALAR_ENTRY_BYTES)
            }
            CompositeEntries::Generic(map) => {
                retain_postings(map, removed, |key| btree_entry_bytes(key.iter(), 0))
            }
        };
        self.entry_memory_bytes = self.entry_memory_bytes.saturating_sub(reclaimed);
    }
    pub(crate) fn distinct_keys(&self) -> usize {
        match &self.entries {
            CompositeEntries::Empty => 0,
            CompositeEntries::PairScalar { map, .. } => map.len(),
            CompositeEntries::Generic(map) => map.len(),
        }
    }
    fn remove_key(&mut self, key: &CompositeKey, entity_id: EntityId) {
        let reclaimed = match &mut self.entries {
            CompositeEntries::Empty => 0,
            CompositeEntries::PairScalar { f0, f1, map } => match key {
                CompositeKey::Pair([k0, k1]) => {
                    match (canonical_key_to_scalar(k0), canonical_key_to_scalar(k1)) {
                        (Some((kf0, o0)), Some((kf1, o1))) if kf0 == *f0 && kf1 == *f1 => {
                            remove_posting(map, &(o0, o1), entity_id, PAIR_SCALAR_ENTRY_BYTES)
                        }
                        _ => 0,
                    }
                }
                _ => 0,
            },
            CompositeEntries::Generic(map) => {
                remove_posting(map, key, entity_id, btree_entry_bytes(key.iter(), 0))
            }
        };
        self.entry_memory_bytes = self.entry_memory_bytes.saturating_sub(reclaimed);
    }
    pub fn len(&self) -> usize {
        match &self.entries {
            CompositeEntries::Empty => 0,
            CompositeEntries::PairScalar { map, .. } => map.values().map(|v| v.len()).sum(),
            CompositeEntries::Generic(map) => map.values().map(|v| v.len()).sum(),
        }
    }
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
        let (low_fam, high_fam) = (low.family(), high.family());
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
        (lo_ord <= hi_ord).then_some(((p_ord, lo_ord), (p_ord, hi_ord)))
    }
    fn extract_composite_key_for_entity(
        columns: &[String],
        fields: &[(String, Value)],
        is_document: bool,
        entity_id: EntityId,
    ) -> Option<CompositeKey> {
        let key_of = |col: &str| {
            let v = index_field_value_for_entity(fields, col, is_document, entity_id)?;
            value_to_canonical_key(v.as_ref())
        };
        if let [c0, c1] = columns {
            return Some(CompositeKey::Pair([key_of(c0)?, key_of(c1)?]));
        }
        let mut tuple = Vec::with_capacity(columns.len());
        for col in columns {
            tuple.push(key_of(col)?);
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
    fn insert_key_idempotent(&mut self, key: CompositeKey, entity_id: EntityId) -> bool {
        let already_present = match &self.entries {
            CompositeEntries::Empty => false,
            CompositeEntries::PairScalar { f0, f1, map } => {
                if let CompositeKey::Pair([ref k0, ref k1]) = key {
                    if let (Some((kf0, o0)), Some((kf1, o1))) =
                        (canonical_key_to_scalar(k0), canonical_key_to_scalar(k1))
                    {
                        kf0 == *f0
                            && kf1 == *f1
                            && map
                                .get(&(o0, o1))
                                .is_some_and(|postings| postings.as_slice().contains(&entity_id))
                    } else {
                        false
                    }
                } else {
                    false
                }
            }
            CompositeEntries::Generic(map) => map
                .get(&key)
                .is_some_and(|postings| postings.as_slice().contains(&entity_id)),
        };
        if already_present {
            return false;
        }
        self.insert_key(key, entity_id);
        true
    }
    fn insert_fields_with_model_idempotent(
        &mut self,
        columns: &[String],
        entity_id: EntityId,
        fields: &[(String, Value)],
        is_document: bool,
    ) -> bool {
        if let Some(key) =
            Self::extract_composite_key_for_entity(columns, fields, is_document, entity_id)
        {
            self.insert_key_idempotent(key, entity_id)
        } else {
            false
        }
    }
    pub fn memory_bytes(&self) -> usize {
        std::mem::size_of::<Self>() + self.entry_memory_bytes
    }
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
                        if push_postings(&mut out, ids, limit) {
                            return out;
                        }
                    }
                }
            }
            CompositeEntries::Generic(map) => {
                let low_key = CompositeKey::from_prefix_and_tail(prefix, low);
                let high_key = CompositeKey::from_prefix_and_tail(prefix, high);
                for (_, ids) in map.range(low_key..=high_key) {
                    if push_postings(&mut out, ids, limit) {
                        return out;
                    }
                }
            }
        }
        out
    }
    pub fn prefix_eq(&self, prefix: &[CanonicalKey], limit: usize) -> Vec<EntityId> {
        if limit == 0 || prefix.is_empty() {
            return Vec::new();
        }
        let mut out = Vec::with_capacity(limit.min(128));
        match &self.entries {
            CompositeEntries::Empty => {}
            CompositeEntries::PairScalar { f0, f1, map } => match prefix {
                [p0] => {
                    if let Some((_, p_ord)) = canonical_key_to_scalar(p0).filter(|(f, _)| f == f0) {
                        for (_, ids) in map.range((p_ord, 0)..=(p_ord, u64::MAX)) {
                            if push_postings(&mut out, ids, limit) {
                                return out;
                            }
                        }
                    }
                }
                [p0, p1] => {
                    if let (Some((pf0, o0)), Some((pf1, o1))) =
                        (canonical_key_to_scalar(p0), canonical_key_to_scalar(p1))
                    {
                        if pf0 == *f0 && pf1 == *f1 {
                            if let Some(ids) = map.get(&(o0, o1)) {
                                push_postings(&mut out, ids, limit);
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
                    if push_postings(&mut out, ids, limit) {
                        return out;
                    }
                }
            }
        }
        out
    }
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
    fn supports_skip_seek_family(&self, col_idx: usize, target_family: CanonicalKeyFamily) -> bool {
        self.unindexed_rows == 0 && self.stores_only_family(col_idx, target_family)
    }
    fn stores_only_family(&self, col_idx: usize, target_family: CanonicalKeyFamily) -> bool {
        if self
            .col_mixed_families
            .get(col_idx)
            .copied()
            .unwrap_or(false)
        {
            return false;
        }
        self.col_non_null_families
            .get(col_idx)
            .copied()
            .flatten()
            .is_none_or(|stored| stored == target_family)
    }
    #[inline]
    fn effective_skip_jump_limit(total_entries: usize, max_prefix_jumps: usize) -> usize {
        if total_entries >= 64 {
            max_prefix_jumps.min((total_entries / 2).max(16))
        } else {
            max_prefix_jumps
        }
    }
    fn validate_skip_prefix(
        &self,
        fixed_prefix: &[CanonicalKey],
        skip_bounds: Option<(Bound<&CanonicalKey>, Bound<&CanonicalKey>)>,
        seek_col: usize,
        target_family: CanonicalKeyFamily,
    ) -> Option<Option<CanonicalKeyFamily>> {
        if seek_col <= fixed_prefix.len()
            || !self.supports_skip_seek_family(seek_col, target_family)
            || fixed_prefix.iter().enumerate().any(|(i, fp)| {
                fp.family() != CanonicalKeyFamily::Null
                    && !self.supports_skip_seek_family(i, fp.family())
            })
        {
            return None;
        }
        let Some(sb) = skip_bounds else {
            return Some(None);
        };
        let Some(skip_fam) = bounds_family(sb)? else {
            return Some(None);
        };
        self.supports_skip_seek_family(fixed_prefix.len(), skip_fam)
            .then_some(Some(skip_fam))
    }
    fn walk_skip_prefixes(
        &self,
        fixed_prefix: &[CanonicalKey],
        skip_bounds: Option<(Bound<&CanonicalKey>, Bound<&CanonicalKey>)>,
        skip_target_family: Option<CanonicalKeyFamily>,
        seek_col: usize,
        target_family: CanonicalKeyFamily,
        jump_cap: usize,
        mut on_prefix: impl FnMut(SkipPrefix<'_>) -> Result<bool, ()>,
    ) -> Result<(), ()> {
        let mut jumps = 0usize;
        match &self.entries {
            CompositeEntries::Empty => Ok(()),
            CompositeEntries::PairScalar { f0, f1, map } => {
                if !fixed_prefix.is_empty() || seek_col != 1 || *f1 != target_family {
                    return Err(());
                }
                let (skip_lo, skip_hi) = match skip_bounds {
                    None => (0u64, u64::MAX),
                    Some(sb) => match extract_scalar_bounds(sb, Some(*f0)) {
                        ScalarBounds::Range(lo, hi) => (lo, hi),
                        ScalarBounds::Empty => return Ok(()),
                        ScalarBounds::Invalid => return Err(()),
                    },
                };
                let mut next_a = skip_lo;
                while let Some((&(cur_a, _), _)) =
                    map.range((next_a, 0u64)..=(skip_hi, u64::MAX)).next()
                {
                    jumps += 1;
                    if jumps > jump_cap {
                        return Err(());
                    }
                    if !on_prefix(SkipPrefix::PairScalar { cur_a, map })? {
                        return Ok(());
                    }
                    match cur_a.checked_add(1) {
                        Some(after) if after <= skip_hi => next_a = after,
                        _ => break,
                    }
                }
                Ok(())
            }
            CompositeEntries::Generic(map) => {
                let (mut prefix_lower, prefix_upper) = generic_range_bounds(
                    fixed_prefix,
                    skip_bounds.unwrap_or((Unbounded, Unbounded)),
                    skip_target_family,
                );
                if bounds_empty(prefix_lower.as_ref(), prefix_upper.as_ref()) {
                    return Ok(());
                }
                while let Some((first_key, _)) = map
                    .range((prefix_lower.clone(), prefix_upper.clone()))
                    .next()
                {
                    let slice = first_key.as_slice();
                    if slice.len() <= seek_col {
                        return Err(());
                    }
                    if !fixed_prefix.is_empty() && &slice[..fixed_prefix.len()] != fixed_prefix {
                        break;
                    }
                    jumps += 1;
                    if jumps > jump_cap {
                        return Err(());
                    }
                    let cur_prefix = &slice[..seek_col];
                    if !on_prefix(SkipPrefix::Generic { cur_prefix, map })? {
                        return Ok(());
                    }
                    prefix_lower = Excluded(CompositeKey::after_prefix(cur_prefix));
                    if bounds_empty(prefix_lower.as_ref(), prefix_upper.as_ref()) {
                        break;
                    }
                }
                Ok(())
            }
        }
    }
    #[allow(clippy::too_many_arguments)]
    pub fn skip_scan(
        &self,
        fixed_prefix: &[CanonicalKey],
        skip_bounds: Option<(Bound<&CanonicalKey>, Bound<&CanonicalKey>)>,
        seek_col: usize,
        seek_bounds: (Bound<&CanonicalKey>, Bound<&CanonicalKey>),
        limit: usize,
        max_prefix_jumps: usize,
    ) -> Option<(Vec<EntityId>, SkipScanStats)> {
        if max_prefix_jumps == 0 {
            return None;
        }
        if limit == 0 {
            return (seek_col > fixed_prefix.len()).then(|| (Vec::new(), SkipScanStats::default()));
        }
        let target_family = bounds_family(seek_bounds)??;
        if bounds_empty(seek_bounds.0, seek_bounds.1) {
            return (seek_col > fixed_prefix.len()).then(|| (Vec::new(), SkipScanStats::default()));
        }
        let skip_target_family =
            self.validate_skip_prefix(fixed_prefix, skip_bounds, seek_col, target_family)?;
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
        let pair_target = match &self.entries {
            CompositeEntries::PairScalar { f1, .. } => {
                if !fixed_prefix.is_empty() || seek_col != 1 || *f1 != target_family {
                    return None;
                }
                match extract_scalar_bounds(seek_bounds, None) {
                    ScalarBounds::Range(lo, hi) => Some((lo, hi)),
                    ScalarBounds::Empty => return Some((out, stats)),
                    ScalarBounds::Invalid => return None,
                }
            }
            _ => None,
        };
        self.walk_skip_prefixes(
            fixed_prefix,
            skip_bounds,
            skip_target_family,
            seek_col,
            target_family,
            jump_cap,
            |prefix| {
                stats.prefix_jumps += 1;
                stats.keys_visited += 1;
                let mut push_ids = |ids: &CompactPostings| -> Result<bool, ()> {
                    for &id in ids.iter() {
                        out.push(id);
                        if out.len() >= limit {
                            return Ok(false);
                        }
                        if limit == usize::MAX
                            && total_entries >= 512
                            && out.len() > selectivity_cap
                        {
                            return Err(());
                        }
                    }
                    Ok(true)
                };
                match prefix {
                    SkipPrefix::PairScalar { cur_a, map } => {
                        let (lo, hi) = pair_target.expect("pair target computed");
                        for (_, ids) in map.range((cur_a, lo)..=(cur_a, hi)) {
                            stats.keys_visited += 1;
                            if !push_ids(ids)? {
                                return Ok(false);
                            }
                        }
                    }
                    SkipPrefix::Generic { cur_prefix, map } => {
                        let inner =
                            generic_range_bounds(cur_prefix, seek_bounds, Some(target_family));
                        for (k, ids) in map.range(inner) {
                            stats.keys_visited += 1;
                            if k.as_slice()
                                .get(seek_col)
                                .is_some_and(|v| v.family() != target_family)
                            {
                                continue;
                            }
                            if !push_ids(ids)? {
                                return Ok(false);
                            }
                        }
                    }
                }
                Ok(true)
            },
        )
        .ok()?;
        stats.matched_ids = out.len();
        Some((out, stats))
    }
    pub fn skip_scan_is_viable(
        &self,
        fixed_prefix: &[CanonicalKey],
        skip_bounds: Option<(Bound<&CanonicalKey>, Bound<&CanonicalKey>)>,
        seek_col: usize,
        target_family: CanonicalKeyFamily,
        max_prefix_jumps: usize,
    ) -> bool {
        let Some(skip_target_family) =
            self.validate_skip_prefix(fixed_prefix, skip_bounds, seek_col, target_family)
        else {
            return false;
        };
        let total_entries = self.len();
        if total_entries == 0 {
            return true;
        }
        let jump_cap = Self::effective_skip_jump_limit(total_entries, max_prefix_jumps);
        self.walk_skip_prefixes(
            fixed_prefix,
            skip_bounds,
            skip_target_family,
            seek_col,
            target_family,
            jump_cap,
            |_| Ok(true),
        )
        .is_ok()
    }
}

enum ScalarBounds {
    Range(u64, u64),
    Empty,
    Invalid,
}

enum SkipPrefix<'a> {
    PairScalar {
        cur_a: u64,
        map: &'a BTreeMap<(u64, u64), CompactPostings>,
    },
    Generic {
        cur_prefix: &'a [CanonicalKey],
        map: &'a BTreeMap<CompositeKey, CompactPostings>,
    },
}

fn extract_scalar_bounds(
    (lo_b, hi_b): (Bound<&CanonicalKey>, Bound<&CanonicalKey>),
    expected_family: Option<CanonicalKeyFamily>,
) -> ScalarBounds {
    let scalar = |k: &CanonicalKey| -> Option<u64> {
        let (fam, ord) = canonical_key_to_scalar(k)?;
        expected_family.is_none_or(|ef| ef == fam).then_some(ord)
    };
    let bound = |b: Bound<&CanonicalKey>, is_lo: bool| -> Result<u64, ScalarBounds> {
        match b {
            Unbounded => Ok(if is_lo { 0 } else { u64::MAX }),
            Included(k) => scalar(k).ok_or(ScalarBounds::Invalid),
            Excluded(k) => {
                let v = scalar(k).ok_or(ScalarBounds::Invalid)?;
                (if is_lo {
                    v.checked_add(1)
                } else {
                    v.checked_sub(1)
                })
                .ok_or(ScalarBounds::Empty)
            }
        }
    };
    let lo = match bound(lo_b, true) {
        Ok(v) => v,
        Err(e) => return e,
    };
    let hi = match bound(hi_b, false) {
        Ok(v) => v,
        Err(e) => return e,
    };
    if lo > hi {
        ScalarBounds::Empty
    } else {
        ScalarBounds::Range(lo, hi)
    }
}

fn generic_range_bounds(
    prefix: &[CanonicalKey],
    (lo_b, hi_b): (Bound<&CanonicalKey>, Bound<&CanonicalKey>),
    non_null_family: Option<CanonicalKeyFamily>,
) -> (Bound<CompositeKey>, Bound<CompositeKey>) {
    let lower = match lo_b {
        Included(lo) => Included(CompositeKey::from_prefix_and_tail(prefix, lo.clone())),
        Excluded(lo) => Excluded(CompositeKey::after_prefix_and_tail(prefix, lo.clone())),
        Unbounded => {
            if non_null_family.is_some_and(|f| f != CanonicalKeyFamily::Null) {
                Excluded(CompositeKey::after_prefix_and_tail(
                    prefix,
                    CanonicalKey::Null,
                ))
            } else if prefix.is_empty() {
                Unbounded
            } else {
                Included(CompositeKey::from_slice(prefix))
            }
        }
    };
    let upper = match hi_b {
        Included(hi) => Excluded(CompositeKey::after_prefix_and_tail(prefix, hi.clone())),
        Excluded(hi) => Excluded(CompositeKey::from_prefix_and_tail(prefix, hi.clone())),
        Unbounded => {
            if prefix.is_empty() {
                Unbounded
            } else {
                Excluded(CompositeKey::after_prefix(prefix))
            }
        }
    };
    (lower, upper)
}

fn bounds_family(
    bounds: (Bound<&CanonicalKey>, Bound<&CanonicalKey>),
) -> Option<Option<CanonicalKeyFamily>> {
    match bounds {
        (Included(lo) | Excluded(lo), Included(hi) | Excluded(hi)) => {
            (lo.family() == hi.family()).then(|| Some(lo.family()))
        }
        (Included(k) | Excluded(k), Unbounded) | (Unbounded, Included(k) | Excluded(k)) => {
            Some(Some(k.family()))
        }
        (Unbounded, Unbounded) => Some(None),
    }
}

fn bounds_empty<T: Ord>(lo: Bound<&T>, hi: Bound<&T>) -> bool {
    match (lo, hi) {
        (Included(l), Included(h)) => l > h,
        (Included(l) | Excluded(l), Included(h) | Excluded(h)) => l >= h,
        _ => false,
    }
}

fn retain_postings<K: Ord>(
    map: &mut BTreeMap<K, CompactPostings>,
    removed: &HashSet<EntityId>,
    entry_bytes: impl Fn(&K) -> usize,
) -> usize {
    let mut reclaimed = 0usize;
    map.retain(|key, ids| {
        let before = ids.len();
        ids.retain(|id| !removed.contains(id));
        reclaimed =
            reclaimed.saturating_add((before - ids.len()) * std::mem::size_of::<EntityId>());
        if ids.is_empty() {
            reclaimed = reclaimed.saturating_add(entry_bytes(key));
            false
        } else {
            true
        }
    });
    reclaimed
}

fn remove_posting<K: Ord>(
    map: &mut BTreeMap<K, CompactPostings>,
    key: &K,
    entity_id: EntityId,
    entry_bytes: usize,
) -> usize {
    let Some(ids) = map.get_mut(key) else {
        return 0;
    };
    let before = ids.len();
    ids.retain(|id| *id != entity_id);
    let mut reclaimed = (before - ids.len()) * std::mem::size_of::<EntityId>();
    if ids.is_empty() {
        reclaimed = reclaimed.saturating_add(entry_bytes);
        map.remove(key);
    }
    reclaimed
}

fn push_postings(out: &mut Vec<EntityId>, ids: &CompactPostings, limit: usize) -> bool {
    for &id in ids.iter() {
        out.push(id);
        if out.len() >= limit {
            return true;
        }
    }
    false
}

fn copy_window<'a, K>(
    mut range: std::collections::btree_map::Range<'a, K, CompactPostings>,
    descending: bool,
    skip: usize,
    dst: &mut [EntityId],
) -> (usize, bool) {
    let (mut skipped, mut copied) = (0usize, 0usize);
    let mut take_ids = |ids: &CompactPostings| {
        let mut take = |id: EntityId| {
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
            ids.iter().rev().copied().all(&mut take)
        } else {
            ids.iter().copied().all(&mut take)
        }
    };
    let done = if descending {
        range.rev().all(|(_, ids)| take_ids(ids))
    } else {
        range.all(|(_, ids)| take_ids(ids))
    };
    (copied, done)
}

pub struct SortedIndexManager {
    indices: RwLock<HashMap<(String, String), SortedColumnIndex>>,
    composite: RwLock<HashMap<(String, Vec<String>), SortedCompositeIndex>>,
    pub(super) partial_indices: RwLock<HashMap<(String, String), SortedColumnIndex>>,
    pub(super) partial_composite: RwLock<HashMap<(String, String), SortedCompositeIndex>>,
}

impl SortedIndexManager {
    pub(crate) fn clear(&self) {
        self.indices.write().clear();
        self.composite.write().clear();
        self.partial_indices.write().clear();
        self.partial_composite.write().clear();
    }
    pub fn new() -> Self {
        Self {
            indices: RwLock::new(HashMap::new()),
            composite: RwLock::new(HashMap::new()),
            partial_indices: RwLock::new(HashMap::new()),
            partial_composite: RwLock::new(HashMap::new()),
        }
    }
    fn with_index<R>(
        &self,
        collection: &str,
        column: &str,
        f: impl FnOnce(&SortedColumnIndex) -> R,
    ) -> Option<R> {
        self.indices
            .read()
            .get(&(collection.to_string(), column.to_string()))
            .map(f)
    }
    fn with_composite<R>(
        &self,
        collection: &str,
        columns: &[String],
        f: impl FnOnce(&SortedCompositeIndex) -> R,
    ) -> Option<R> {
        self.composite
            .read()
            .get(&(collection.to_string(), columns.to_vec()))
            .map(f)
    }
    pub fn memory_bytes(&self) -> u64 {
        let single: usize = self
            .indices
            .read()
            .values()
            .map(SortedColumnIndex::memory_bytes)
            .sum();
        let composite: usize = self
            .composite
            .read()
            .values()
            .map(SortedCompositeIndex::memory_bytes)
            .sum();
        let partial_single: usize = self
            .partial_indices
            .read()
            .values()
            .map(SortedColumnIndex::memory_bytes)
            .sum();
        let partial_composite: usize = self
            .partial_composite
            .read()
            .values()
            .map(SortedCompositeIndex::memory_bytes)
            .sum();
        (single + composite + partial_single + partial_composite) as u64
    }
    pub(crate) fn install_partial_single(
        &self,
        collection: &str,
        index_name: &str,
        index: SortedColumnIndex,
    ) {
        self.partial_indices
            .write()
            .insert((collection.to_string(), index_name.to_string()), index);
    }
    pub(crate) fn install_partial_composite(
        &self,
        collection: &str,
        index_name: &str,
        index: SortedCompositeIndex,
    ) {
        self.partial_composite
            .write()
            .insert((collection.to_string(), index_name.to_string()), index);
    }
    pub(crate) fn drop_partial(&self, collection: &str, index_name: &str) {
        let key = (collection.to_string(), index_name.to_string());
        self.partial_indices.write().remove(&key);
        self.partial_composite.write().remove(&key);
    }
    pub(crate) fn with_partial_index_mut(
        &self,
        collection: &str,
        index_name: &str,
        f: impl FnOnce(&mut SortedColumnIndex),
    ) -> bool {
        self.partial_indices
            .write()
            .get_mut(&(collection.to_string(), index_name.to_string()))
            .map(f)
            .is_some()
    }
    pub(crate) fn with_partial_composite_mut(
        &self,
        collection: &str,
        index_name: &str,
        f: impl FnOnce(&mut SortedCompositeIndex),
    ) -> bool {
        self.partial_composite
            .write()
            .get_mut(&(collection.to_string(), index_name.to_string()))
            .map(f)
            .is_some()
    }
    pub(crate) fn partial_entry_count(
        &self,
        collection: &str,
        index_name: &str,
        is_composite: bool,
    ) -> Option<usize> {
        let key = (collection.to_string(), index_name.to_string());
        if is_composite {
            self.partial_composite
                .read()
                .get(&key)
                .map(SortedCompositeIndex::len)
        } else {
            self.partial_indices
                .read()
                .get(&key)
                .map(SortedColumnIndex::len)
        }
    }
    pub(crate) fn partial_insert_one(
        &self,
        collection: &str,
        index_name: &str,
        value: &Value,
        entity_id: EntityId,
    ) {
        self.with_partial_index_mut(collection, index_name, |index| {
            Self::insert_into_index(index, value, entity_id);
        });
    }
    pub(crate) fn partial_insert_one_idempotent(
        &self,
        collection: &str,
        index_name: &str,
        value: &Value,
        entity_id: EntityId,
    ) -> bool {
        let mut inserted = false;
        self.with_partial_index_mut(collection, index_name, |index| {
            inserted = Self::insert_into_index_idempotent(index, value, entity_id);
        });
        inserted
    }
    pub(crate) fn partial_delete_one(
        &self,
        collection: &str,
        index_name: &str,
        value: &Value,
        entity_id: EntityId,
    ) {
        self.with_partial_index_mut(collection, index_name, |index| {
            Self::delete_from_index(index, value, entity_id);
        });
    }
    pub(crate) fn partial_composite_insert_one(
        &self,
        collection: &str,
        index_name: &str,
        columns: &[String],
        entity_id: EntityId,
        fields: &[(String, Value)],
        is_document: bool,
    ) {
        self.with_partial_composite_mut(collection, index_name, |idx| {
            idx.insert_fields_with_model(columns, entity_id, fields, is_document);
        });
    }
    pub(crate) fn partial_composite_insert_one_idempotent(
        &self,
        collection: &str,
        index_name: &str,
        columns: &[String],
        entity_id: EntityId,
        fields: &[(String, Value)],
        is_document: bool,
    ) -> bool {
        let mut inserted = false;
        self.with_partial_composite_mut(collection, index_name, |idx| {
            inserted =
                idx.insert_fields_with_model_idempotent(columns, entity_id, fields, is_document);
        });
        inserted
    }
    pub(crate) fn partial_composite_delete_one(
        &self,
        collection: &str,
        index_name: &str,
        columns: &[String],
        entity_id: EntityId,
        old_fields: &[(String, Value)],
        is_document: bool,
    ) {
        if let Some(old_tuple) = SortedCompositeIndex::extract_composite_key_for_entity(
            columns,
            old_fields,
            is_document,
            entity_id,
        ) {
            self.with_partial_composite_mut(collection, index_name, |idx| {
                idx.remove_key(&old_tuple, entity_id);
            });
        }
    }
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
        self.install_composite_index(collection, columns, index);
        count
    }
    pub(crate) fn install_single_index(
        &self,
        collection: &str,
        column: &str,
        index: SortedColumnIndex,
    ) {
        self.indices
            .write()
            .insert((collection.to_string(), column.to_string()), index);
    }
    pub(crate) fn install_composite_index(
        &self,
        collection: &str,
        columns: &[String],
        index: SortedCompositeIndex,
    ) {
        self.composite
            .write()
            .insert((collection.to_string(), columns.to_vec()), index);
    }
    pub(crate) fn with_composite_index_mut(
        &self,
        collection: &str,
        columns: &[String],
        f: impl FnOnce(&mut SortedCompositeIndex),
    ) -> bool {
        self.composite
            .write()
            .get_mut(&(collection.to_string(), columns.to_vec()))
            .map(f)
            .is_some()
    }
    pub fn has_composite_index(&self, collection: &str, columns: &[String]) -> bool {
        self.composite
            .read()
            .contains_key(&(collection.to_string(), columns.to_vec()))
    }
    pub(crate) fn drop_single(&self, collection: &str, column: &str) {
        self.indices
            .write()
            .remove(&(collection.to_string(), column.to_string()));
    }
    pub(crate) fn drop_composite(&self, collection: &str, columns: &[String]) {
        self.composite
            .write()
            .remove(&(collection.to_string(), columns.to_vec()));
    }
    pub fn list_composite_columns(&self, collection: &str) -> Vec<Vec<String>> {
        let mut out: Vec<Vec<String>> = self
            .composite
            .read()
            .keys()
            .filter(|(coll, cols)| coll == collection && cols.len() >= 2)
            .map(|(_, cols)| cols.clone())
            .collect();
        out.sort();
        out
    }
    #[allow(clippy::too_many_arguments)]
    pub fn composite_skip_scan_lookup(
        &self,
        collection: &str,
        columns: &[String],
        fixed_prefix: &[CanonicalKey],
        skip_bounds: Option<(Bound<&CanonicalKey>, Bound<&CanonicalKey>)>,
        seek_col: usize,
        seek_bounds: (Bound<&CanonicalKey>, Bound<&CanonicalKey>),
        limit: usize,
        max_prefix_jumps: usize,
    ) -> Option<(Vec<EntityId>, SkipScanStats)> {
        self.with_composite(collection, columns, |idx| {
            idx.skip_scan(
                fixed_prefix,
                skip_bounds,
                seek_col,
                seek_bounds,
                limit,
                max_prefix_jumps,
            )
        })
        .flatten()
    }
    pub fn composite_skip_scan_is_viable(
        &self,
        collection: &str,
        columns: &[String],
        fixed_prefix: &[CanonicalKey],
        skip_bounds: Option<(Bound<&CanonicalKey>, Bound<&CanonicalKey>)>,
        seek_col: usize,
        target_family: CanonicalKeyFamily,
    ) -> bool {
        self.with_composite(collection, columns, |idx| {
            idx.skip_scan_is_viable(
                fixed_prefix,
                skip_bounds,
                seek_col,
                target_family,
                DEFAULT_SKIP_SCAN_MAX_PREFIX_JUMPS,
            )
        })
        .unwrap_or(false)
    }
    pub fn composite_prefix_range_lookup(
        &self,
        collection: &str,
        columns: &[String],
        prefix: &[CanonicalKey],
        low: CanonicalKey,
        high: CanonicalKey,
        limit: usize,
    ) -> Option<Vec<EntityId>> {
        self.with_composite(collection, columns, |idx| {
            idx.prefix_range(prefix, low, high, limit)
        })
    }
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
        self.with_composite(collection, columns, |idx| {
            idx.prefix_range_window(prefix, low, high, descending, skip, dst)
        })
    }
    pub fn composite_prefix_eq_lookup(
        &self,
        collection: &str,
        columns: &[String],
        prefix: &[CanonicalKey],
        limit: usize,
    ) -> Option<Vec<EntityId>> {
        self.with_composite(collection, columns, |idx| idx.prefix_eq(prefix, limit))
    }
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
        self.with_composite_index_mut(collection, columns, |idx| match (old_tuple, new_tuple) {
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
        });
    }
    pub fn composite_entity_insert(
        &self,
        collection: &str,
        entity_id: EntityId,
        fields: &[(String, Value)],
    ) {
        for ((coll, cols), idx) in self.composite.write().iter_mut() {
            if coll == collection {
                idx.insert_fields(cols, entity_id, fields);
            }
        }
    }
    fn composite_insert_one(
        &self,
        collection: &str,
        columns: &[String],
        entity_id: EntityId,
        fields: &[(String, Value)],
        is_document: bool,
    ) {
        self.with_composite_index_mut(collection, columns, |idx| {
            idx.insert_fields_with_model(columns, entity_id, fields, is_document);
        });
    }
    fn composite_insert_one_idempotent(
        &self,
        collection: &str,
        columns: &[String],
        entity_id: EntityId,
        fields: &[(String, Value)],
        is_document: bool,
    ) -> bool {
        let mut inserted = false;
        self.with_composite_index_mut(collection, columns, |idx| {
            inserted =
                idx.insert_fields_with_model_idempotent(columns, entity_id, fields, is_document);
        });
        inserted
    }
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
        self.with_composite_index_mut(collection, columns, |idx| {
            for (entity_id, fields) in rows {
                idx.insert_fields_with_model(columns, *entity_id, fields, is_document);
            }
        });
    }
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
                    if let Some(key) = value_to_canonical_key(val) {
                        index.insert(key, *eid);
                        count += 1;
                    }
                }
            }
        }
        self.install_single_index(collection, column, index);
        count
    }
    pub fn entry_count(&self, collection: &str, columns: &[String]) -> Option<usize> {
        if columns.len() > 1 {
            self.with_composite(collection, columns, SortedCompositeIndex::len)
        } else {
            self.with_index(collection, columns.first()?, SortedColumnIndex::len)
        }
    }
    pub(crate) fn range_lookup(
        &self,
        collection: &str,
        column: &str,
        low: CanonicalKey,
        high: CanonicalKey,
    ) -> Option<Vec<EntityId>> {
        self.with_index(collection, column, |idx| idx.range(low, high))
            .flatten()
    }
    pub(crate) fn gt_lookup(
        &self,
        collection: &str,
        column: &str,
        threshold: CanonicalKey,
    ) -> Option<Vec<EntityId>> {
        self.with_index(collection, column, |idx| idx.greater_than(threshold))
            .flatten()
    }
    pub(crate) fn ge_lookup(
        &self,
        collection: &str,
        column: &str,
        threshold: CanonicalKey,
    ) -> Option<Vec<EntityId>> {
        self.with_index(collection, column, |idx| idx.greater_equal(threshold))
            .flatten()
    }
    pub(crate) fn lt_lookup(
        &self,
        collection: &str,
        column: &str,
        threshold: CanonicalKey,
    ) -> Option<Vec<EntityId>> {
        self.with_index(collection, column, |idx| idx.less_than(threshold))
            .flatten()
    }
    pub(crate) fn le_lookup(
        &self,
        collection: &str,
        column: &str,
        threshold: CanonicalKey,
    ) -> Option<Vec<EntityId>> {
        self.with_index(collection, column, |idx| idx.less_equal(threshold))
            .flatten()
    }
    pub(crate) fn in_lookup_limited(
        &self,
        collection: &str,
        column: &str,
        values: &[CanonicalKey],
        limit: usize,
    ) -> Option<Vec<EntityId>> {
        self.with_index(collection, column, |idx| {
            idx.in_lookup_limited(values, limit)
        })
        .flatten()
    }
    pub(crate) fn range_lookup_values(
        &self,
        collection: &str,
        column: &str,
        low: CanonicalKey,
        high: CanonicalKey,
        limit: usize,
    ) -> Option<Vec<CanonicalKey>> {
        self.with_index(collection, column, |idx| {
            (idx.supports_range_key(&low) && low.family() == high.family())
                .then(|| idx.range_lookup_values((Included(low), Included(high)), limit))
        })
        .flatten()
    }
    pub(super) fn highest_whole_number(&self, collection: &str, column: &str) -> Option<i64> {
        self.with_index(collection, column, |index| {
            [CanonicalKeyFamily::Integer, CanonicalKeyFamily::BigInt]
                .into_iter()
                .filter_map(|family| {
                    let numbers =
                        CanonicalKey::Signed(family, 0)..=CanonicalKey::Signed(family, i64::MAX);
                    match index.entries.range(numbers).next_back()? {
                        (CanonicalKey::Signed(_, number), _) => Some(*number),
                        _ => None,
                    }
                })
                .max()
                .unwrap_or(0)
        })
    }
    pub(crate) fn compare_lookup_values(
        &self,
        collection: &str,
        column: &str,
        threshold: CanonicalKey,
        op: &reddb_rql::ast::CompareOp,
        limit: usize,
    ) -> Option<Vec<CanonicalKey>> {
        use reddb_rql::ast::CompareOp;
        self.with_index(collection, column, |idx| {
            if !idx.supports_range_key(&threshold) {
                return None;
            }
            Some(match op {
                CompareOp::Gt => idx.range_lookup_values((Excluded(threshold), Unbounded), limit),
                CompareOp::Ge => idx.range_lookup_values((Included(threshold), Unbounded), limit),
                CompareOp::Lt => idx.range_lookup_values((Unbounded, Excluded(threshold)), limit),
                CompareOp::Le => idx.range_lookup_values((Unbounded, Included(threshold)), limit),
                _ => return None,
            })
        })
        .flatten()
    }
    pub(crate) fn in_lookup_values(
        &self,
        collection: &str,
        column: &str,
        values: &[CanonicalKey],
        limit: usize,
    ) -> Option<Vec<CanonicalKey>> {
        self.with_index(collection, column, |idx| {
            idx.in_lookup_values(values, limit)
        })
    }
    pub fn has_index(&self, collection: &str, column: &str) -> bool {
        self.indices
            .read()
            .contains_key(&(collection.to_string(), column.to_string()))
    }
    pub fn supports_mixed_integral_ranges(&self, collection: &str, column: &str) -> bool {
        self.with_index(
            collection,
            column,
            SortedColumnIndex::supports_mixed_integral_ranges,
        )
        .unwrap_or(false)
    }
    pub(crate) fn insert_one(
        &self,
        collection: &str,
        column: &str,
        value: &Value,
        entity_id: EntityId,
    ) {
        self.with_index_mut(collection, column, |index| {
            Self::insert_into_index(index, value, entity_id);
        });
    }
    pub(crate) fn insert_one_idempotent(
        &self,
        collection: &str,
        column: &str,
        value: &Value,
        entity_id: EntityId,
    ) -> bool {
        let mut inserted = false;
        self.with_index_mut(collection, column, |index| {
            inserted = Self::insert_into_index_idempotent(index, value, entity_id);
        });
        inserted
    }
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
    pub(crate) fn with_index_mut(
        &self,
        collection: &str,
        column: &str,
        f: impl FnOnce(&mut SortedColumnIndex),
    ) -> bool {
        self.indices
            .write()
            .get_mut(&(collection.to_string(), column.to_string()))
            .map(f)
            .is_some()
    }
    #[inline]
    pub(crate) fn insert_into_index(
        index: &mut SortedColumnIndex,
        value: &Value,
        entity_id: EntityId,
    ) {
        if let Some(key) = value_to_canonical_key(value) {
            index.insert(key, entity_id);
        }
    }
    #[inline]
    pub(crate) fn insert_into_index_idempotent(
        index: &mut SortedColumnIndex,
        value: &Value,
        entity_id: EntityId,
    ) -> bool {
        value_to_canonical_key(value).is_some_and(|key| index.insert_idempotent(key, entity_id))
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
        let reclaimed = remove_posting(
            &mut index.entries,
            &key,
            entity_id,
            btree_entry_bytes(std::iter::once(&key), 0),
        );
        index.entry_memory_bytes -= reclaimed;
    }
}

pub(crate) fn value_to_sorted_key(val: &Value) -> Option<CanonicalKey> {
    value_to_canonical_key(val)
}

/// Google F1 online index lifecycle state controlling planner visibility and live write
/// maintenance without blocking concurrent reads or writes.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub enum IndexLifecycleState {
    DeleteOnly,
    WriteOnly,
    #[default]
    Public,
}

impl IndexLifecycleState {
    /// Returns `true` iff query planners may select this index to serve reads.
    #[inline]
    pub const fn is_query_visible(self) -> bool {
        matches!(self, Self::Public)
    }

    /// Returns `true` iff live writes should insert new entries (and enforce uniqueness)
    /// into this index.
    #[inline]
    pub const fn accepts_inserts(self) -> bool {
        matches!(self, Self::WriteOnly | Self::Public)
    }

    /// Returns `true` iff live deletes/updates should remove entries from this index.
    #[inline]
    pub const fn accepts_deletes(self) -> bool {
        matches!(self, Self::DeleteOnly | Self::WriteOnly | Self::Public)
    }

    /// Maps a cluster F1 [`reddb_topology::online_schema::SchemaElementState`] to its
    /// local runtime [`IndexLifecycleState`].
    #[cfg(all(feature = "server", not(target_family = "wasm")))]
    #[inline]
    pub const fn from_schema_element_state(
        state: reddb_topology::online_schema::SchemaElementState,
    ) -> Option<Self> {
        match state {
            reddb_topology::online_schema::SchemaElementState::Absent => None,
            reddb_topology::online_schema::SchemaElementState::DeleteOnly => Some(Self::DeleteOnly),
            reddb_topology::online_schema::SchemaElementState::WriteOnly
            | reddb_topology::online_schema::SchemaElementState::Backfill => Some(Self::WriteOnly),
            reddb_topology::online_schema::SchemaElementState::Public => Some(Self::Public),
        }
    }

    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::DeleteOnly => "delete_only",
            Self::WriteOnly => "write_only",
            Self::Public => "public",
        }
    }
}

impl std::fmt::Display for IndexLifecycleState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Error returned by idempotent online index backfill operations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IndexBackfillError {
    IndexNotFound {
        collection: String,
        index_name: String,
    },
    InvalidLifecycle {
        collection: String,
        index_name: String,
        lifecycle: IndexLifecycleState,
    },
    DuplicateUniqueKey {
        collection: String,
        index_name: String,
        existing_entity_id: u64,
        conflicting_entity_id: u64,
    },
    Storage(String),
}

impl std::fmt::Display for IndexBackfillError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::IndexNotFound {
                collection,
                index_name,
            } => write!(
                f,
                "index '{index_name}' on collection '{collection}' was not found"
            ),
            Self::InvalidLifecycle {
                collection,
                index_name,
                lifecycle,
            } => write!(
                f,
                "index '{index_name}' on collection '{collection}' is in lifecycle state '{lifecycle}' and cannot accept backfill inserts"
            ),
            Self::DuplicateUniqueKey {
                collection,
                index_name,
                existing_entity_id,
                conflicting_entity_id,
            } => write!(
                f,
                "duplicate key violates unique index '{index_name}' on collection '{collection}' (existing entity {existing_entity_id}, conflicting entity {conflicting_entity_id})"
            ),
            Self::Storage(message) => f.write_str(message),
        }
    }
}

impl std::error::Error for IndexBackfillError {}

#[derive(Debug, Clone)]
pub struct RegisteredIndex {
    pub name: String,
    pub collection: String,
    pub columns: Vec<String>,
    pub method: IndexMethodKind,
    pub unique: bool,
    pub predicate: Option<Arc<super::partial_index::CompiledIndexPredicate>>,
}

impl RegisteredIndex {
    #[inline]
    pub(crate) fn is_hash(&self) -> bool {
        matches!(self.method, IndexMethodKind::Hash)
    }
    #[inline]
    pub(crate) fn is_partial(&self) -> bool {
        self.predicate.is_some()
    }
    #[inline]
    pub(crate) fn predicate_sql(&self) -> Option<&str> {
        self.predicate.as_deref().map(|pred| pred.sql.as_ref())
    }
    #[inline]
    pub(crate) fn predicate_columns(&self) -> &[String] {
        self.predicate
            .as_deref()
            .map_or(&[], |pred| pred.columns.as_ref())
    }
    #[inline]
    pub(crate) fn matches_fields(
        &self,
        fields: &[(String, Value)],
        is_document: bool,
        entity_id: EntityId,
    ) -> bool {
        match &self.predicate {
            Some(pred) => pred.matches_fields(fields, is_document, entity_id),
            None => true,
        }
    }
    #[inline]
    pub(crate) fn matches_entity(
        &self,
        entity: &UnifiedEntity,
        schema: Option<&[String]>,
        is_document: bool,
    ) -> bool {
        match &self.predicate {
            Some(pred) => pred.matches_entity(entity, schema, is_document),
            None => true,
        }
    }
    #[inline]
    pub(crate) fn predicate_implied_by(&self, query: Option<&reddb_rql::ast::Filter>) -> bool {
        match &self.predicate {
            Some(pred) => {
                super::partial_index::query_implies_index_predicate(query, pred.filter.as_ref())
            }
            None => true,
        }
    }
    #[inline]
    pub(crate) fn unique_key_for_fields(
        &self,
        fields: &[(String, Value)],
        is_document: bool,
        entity_id: EntityId,
    ) -> Option<Vec<u8>> {
        if !self.matches_fields(fields, is_document, entity_id) {
            return None;
        }
        unique_index_key(&self.columns, fields)
    }
    fn is_cron_on(&self, table: &str, column: &str) -> bool {
        self.collection == table
            && self.method == IndexMethodKind::Cron
            && self.predicate.is_none()
            && self.columns.first().is_some_and(|col| col == column)
    }
    pub fn hash_lookup_name(&self) -> Cow<'_, str> {
        match self.method {
            IndexMethodKind::BTree => Cow::Owned(format!("{}_hash", self.name)),
            IndexMethodKind::Hash
            | IndexMethodKind::Cron
            | IndexMethodKind::Bitmap
            | IndexMethodKind::H3 { .. } => Cow::Borrowed(self.name.as_str()),
        }
    }
    fn composite_key_pocket(&self) -> Option<Cow<'_, str>> {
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
    H3 { resolution: u8 },
}

impl IndexMethodKind {
    pub fn default_spatial() -> Self {
        IndexMethodKind::H3 {
            resolution: DEFAULT_H3_RESOLUTION,
        }
    }
}

pub(crate) const DEFAULT_H3_RESOLUTION: u8 = 9;

#[cfg(test)]
thread_local! {
    pub(crate) static HASH_INDEX_SEARCHES: Cell<usize> = const { Cell::new(0) };
}

#[cfg(test)]
type MutationTestHook = Arc<dyn Fn(&str, MutationTestPhase) + Send + Sync>;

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
    HashMap<(String, String), Arc<super::paged_btree_index::RuntimeBtreeIndex>>;

pub struct IndexStore {
    uuid_columns: RwLock<HashMap<String, Arc<[String]>>>,
    document_collections: RwLock<HashSet<String>>,
    document_collections_count: AtomicUsize,
    pub hash: HashIndexManager,
    pub bitmap: BitmapIndexManager,
    cron: RwLock<HashMap<(String, String), CronIndex>>,
    pub sorted: SortedIndexManager,
    pub(super) paged_btrees: RwLock<PagedBtreeProviders>,
    pub(super) has_paged_btrees: AtomicBool,
    pub(super) tree_copies: RwLock<()>,
    pub(super) registry: RwLock<HashMap<(String, String), RegisteredIndex>>,
    lifecycles: RwLock<HashMap<(String, String), IndexLifecycleState>>,
    non_public_lifecycle_count: AtomicUsize,
    non_queryable_collections: RwLock<HashSet<String>>,
    incomplete_collections: Mutex<HashSet<String>>,
    non_queryable_count: AtomicUsize,
    lifecycle_transition: Mutex<()>,
    topology: RwLock<HashMap<String, super::lock_order::CollectionTopology>>,
    indexed_mutations_active: AtomicUsize,
    indexed_mutation_generation: AtomicU64,
    collection_mutations: RwLock<HashMap<String, Arc<CollectionMutationState>>>,
    collection_indexed_watermarks: RwLock<HashMap<String, Arc<CollectionIndexedWatermark>>>,
    checkpoint_gate: Arc<CheckpointGate>,
    moved_keys: Mutex<HashMap<EntityId, (String, Vec<(String, Value)>)>>,
    moved_key_count: AtomicUsize,
    pub(super) unrepaired: RwLock<Vec<RegisteredIndex>>,
    #[cfg(test)]
    pub(super) before_build: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
    #[cfg(test)]
    pub(super) mutation_hook: Mutex<Option<MutationTestHook>>,
}

pub(crate) struct IndexedMutationGuard<'a>(
    &'a IndexStore,
    Arc<CollectionMutationState>,
    Interval,
    MutationAdmission,
);

enum Interval {
    Mutation { listed: bool },
    Insert(u64),
    Update(u64),
}

const CHECKPOINT_ADMISSION_WAIT: Duration = Duration::from_millis(250);
const MUTATION_ADMISSION_WAIT: Duration = Duration::from_secs(5);

thread_local! {
    static MUTATION_ADMISSIONS: Cell<usize> = const { Cell::new(0) };
    static HOLDS_CHECKPOINT_GATE: Cell<bool> = const { Cell::new(false) };
}

#[derive(Default)]
struct CheckpointGate {
    state: Mutex<CheckpointGateState>,
    changed: parking_lot::Condvar,
}

#[derive(Default)]
struct CheckpointGateState {
    mutations: usize,
    checkpoint: bool,
}

impl CheckpointGate {
    fn admit_mutation(self: &Arc<Self>, wait: Duration) -> MutationAdmission {
        let waits = MUTATION_ADMISSIONS.with(|held| held.get() == 0)
            && !HOLDS_CHECKPOINT_GATE.with(Cell::get)
            && !publication_fence::any_held_by_this_thread();
        let mut state = self.state.lock();
        if waits && state.checkpoint {
            let deadline = Instant::now() + wait;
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
            gate: Arc::clone(self),
            _same_thread: PhantomData,
        }
    }
    fn admit_checkpoint(self: &Arc<Self>, wait: Duration) -> Option<CheckpointAdmission> {
        if MUTATION_ADMISSIONS.with(|held| held.get() != 0) {
            return None;
        }
        let wait = if publication_fence::any_held_by_this_thread() {
            Duration::ZERO
        } else {
            wait
        };
        let mut state = self.state.lock();
        if state.checkpoint {
            return None;
        }
        state.checkpoint = true;
        let deadline = Instant::now() + wait;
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
            gate: Arc::clone(self),
            _same_thread: PhantomData,
        })
    }
}

pub(crate) struct MutationAdmission {
    gate: Arc<CheckpointGate>,
    _same_thread: PhantomData<*const ()>,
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

pub(crate) struct CheckpointAdmission {
    gate: Arc<CheckpointGate>,
    _same_thread: PhantomData<*const ()>,
}

impl Drop for CheckpointAdmission {
    fn drop(&mut self) {
        HOLDS_CHECKPOINT_GATE.with(|holds| holds.set(false));
        self.gate.state.lock().checkpoint = false;
        self.gate.changed.notify_all();
    }
}

const INSERT_PUBLICATION_WAIT: Duration = Duration::from_millis(25);
const UNSCOPED_MUTATION: &str = "\0unscoped";

struct CollectionIndexedWatermark {
    indexed_lsn: AtomicU64,
    notify: Arc<tokio::sync::Notify>,
}

impl Default for CollectionIndexedWatermark {
    fn default() -> Self {
        Self {
            indexed_lsn: AtomicU64::new(0),
            notify: Arc::new(tokio::sync::Notify::new()),
        }
    }
}

#[derive(Default)]
pub(crate) struct CollectionMutationState {
    active: AtomicUsize,
    generation: AtomicU64,
    unlisted_active: AtomicUsize,
    unlisted_generation: AtomicU64,
    inserting: Publications,
    updating: Publications,
}

#[derive(Default)]
struct Publications {
    count: std::sync::atomic::AtomicU32,
    open: Mutex<Vec<u64>>,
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
    fn await_visible(&self, snapshot: Option<&Snapshot>) -> bool {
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
        let deadline = Instant::now() + INSERT_PUBLICATION_WAIT;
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
    pub(crate) fn has_pending_updates(&self) -> bool {
        self.updating.count.load(Ordering::Acquire) != 0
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
            document_collections: RwLock::default(),
            document_collections_count: AtomicUsize::new(0),
            hash: HashIndexManager::new(),
            bitmap: BitmapIndexManager::new(),
            cron: RwLock::default(),
            sorted: SortedIndexManager::new(),
            paged_btrees: RwLock::default(),
            has_paged_btrees: AtomicBool::new(false),
            tree_copies: RwLock::new(()),
            registry: RwLock::default(),
            lifecycles: RwLock::default(),
            non_public_lifecycle_count: AtomicUsize::new(0),
            non_queryable_collections: RwLock::default(),
            incomplete_collections: Mutex::default(),
            non_queryable_count: AtomicUsize::new(0),
            lifecycle_transition: Mutex::new(()),
            topology: RwLock::default(),
            indexed_mutations_active: AtomicUsize::new(0),
            indexed_mutation_generation: AtomicU64::new(0),
            collection_mutations: RwLock::default(),
            collection_indexed_watermarks: RwLock::default(),
            checkpoint_gate: Arc::default(),
            moved_keys: Mutex::default(),
            moved_key_count: AtomicUsize::new(0),
            unrepaired: RwLock::default(),
            #[cfg(test)]
            before_build: Mutex::new(None),
            #[cfg(test)]
            mutation_hook: Mutex::new(None),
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
        self.lifecycles.write().clear();
        self.non_public_lifecycle_count.store(0, Ordering::Release);
        self.incomplete_collections.lock().clear();
        self.non_queryable_collections.write().clear();
        self.non_queryable_count.store(0, Ordering::Release);
        self.topology.write().clear();
        self.collection_mutations.write().clear();
        let watermarks: Vec<Arc<CollectionIndexedWatermark>> = self
            .collection_indexed_watermarks
            .write()
            .drain()
            .map(|(_, v)| v)
            .collect();
        drop(_guard);
        for watermark in watermarks {
            watermark.indexed_lsn.store(0, Ordering::Release);
            std::sync::atomic::fence(Ordering::SeqCst);
            watermark.notify.notify_waiters();
        }
    }
    fn collection_indexed_watermark(&self, collection: &str) -> Arc<CollectionIndexedWatermark> {
        get_or_default_map(&self.collection_indexed_watermarks, collection)
    }
    pub fn record_collection_indexed_lsn(&self, collection: &str, lsn: u64) {
        let watermark = self.collection_indexed_watermark(collection);
        let prev = watermark.indexed_lsn.fetch_max(lsn, Ordering::Release);
        if lsn > prev {
            std::sync::atomic::fence(Ordering::SeqCst);
            watermark.notify.notify_waiters();
        }
    }
    pub fn collection_indexed_lsn(&self, collection: &str) -> u64 {
        self.collection_indexed_watermarks
            .read()
            .get(collection)
            .map_or(0, |w| w.indexed_lsn.load(Ordering::Acquire))
    }
    pub fn collection_indexed_notify(&self, collection: &str) -> Arc<tokio::sync::Notify> {
        Arc::clone(&self.collection_indexed_watermark(collection).notify)
    }
    pub async fn wait_for_collection_indexed_lsn(
        &self,
        collection: &str,
        min_lsn: u64,
        timeout: Duration,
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
        tokio::time::timeout(timeout, wait_fut)
            .await
            .unwrap_or_else(|_| watermark.indexed_lsn.load(Ordering::Acquire) >= min_lsn)
    }
    pub(crate) fn bind_uuid_columns(&self, collection: &str, db: &RedDB) {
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
            .is_some_and(|c| c.declared_model == CollectionModel::Document);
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
        self.document_collections_count.load(Ordering::Acquire) != 0
            && self.document_collections.read().contains(collection)
    }
    pub(super) fn bound_fields<'a>(
        &self,
        collection: &str,
        fields: &'a [(String, Value)],
    ) -> Cow<'a, [(String, Value)]> {
        let columns = self.uuid_columns.read();
        let mut result = Cow::Borrowed(fields);
        if let Some(names) = columns.get(collection) {
            for (i, (column, value)) in fields.iter().enumerate() {
                if let Some(uuid) = legacy_index_uuid(names, column, value) {
                    result.to_mut()[i].1 = uuid;
                }
            }
        }
        result
    }
    pub(crate) fn bind_column_value(
        &self,
        collection: &str,
        column: &str,
        value: &Value,
    ) -> Option<Value> {
        legacy_index_uuid(self.uuid_columns.read().get(collection)?, column, value)
    }
    fn collection_mutation_state(&self, collection: &str) -> Arc<CollectionMutationState> {
        get_or_default_map(&self.collection_mutations, collection)
    }
    pub(crate) fn admit_mutation(&self) -> MutationAdmission {
        self.checkpoint_gate.admit_mutation(MUTATION_ADMISSION_WAIT)
    }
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
    pub(crate) fn await_insert_publications(
        &self,
        collection: &str,
        snapshot: Option<&Snapshot>,
    ) -> bool {
        let state = self.collection_mutations.read().get(collection).cloned();
        state.is_none_or(|state| state.inserting.await_visible(snapshot))
    }
    pub(crate) fn await_update_publications(&self, collection: &str, snapshot: &Snapshot) -> bool {
        let state = self.collection_mutations.read().get(collection).cloned();
        state.is_none_or(|state| state.updating.await_visible(Some(snapshot)))
    }
    pub(crate) fn unlisted_mutation_generation(&self, collection: &str) -> Option<u64> {
        let states = self.collection_mutations.read();
        let mut generation = 0u64;
        for key in [collection, UNSCOPED_MUTATION] {
            if let Some(state) = states.get(key) {
                generation =
                    generation.wrapping_add(state.unlisted_generation.load(Ordering::SeqCst));
                if state.unlisted_active.load(Ordering::SeqCst) != 0 {
                    return None;
                }
            }
        }
        Some(generation)
    }
    pub(crate) fn begin_unscoped_indexed_mutation(&self) -> IndexedMutationGuard<'_> {
        self.begin_indexed_mutation(UNSCOPED_MUTATION)
    }
    pub(crate) fn indexed_mutation_active_for(&self, collection: &str) -> bool {
        let states = self.collection_mutations.read();
        [collection, UNSCOPED_MUTATION].iter().any(|key| {
            states
                .get(*key)
                .is_some_and(|state| state.active.load(Ordering::SeqCst) != 0)
        })
    }
    pub(crate) fn has_pending_insert_publications(&self, collection: &str) -> bool {
        self.collection_mutations
            .read()
            .get(collection)
            .is_some_and(|state| state.has_pending_inserts())
    }
    pub(crate) fn has_pending_update_publications(&self, collection: &str) -> bool {
        self.collection_mutations
            .read()
            .get(collection)
            .is_some_and(|state| state.has_pending_updates())
    }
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
    pub(crate) fn collection_mutation_handles(
        &self,
        collection: &str,
    ) -> (Arc<CollectionMutationState>, Arc<CollectionMutationState>) {
        (
            self.collection_mutation_state(collection),
            self.collection_mutation_state(UNSCOPED_MUTATION),
        )
    }
    pub(crate) fn collection_indexes_queryable(&self, collection: &str) -> bool {
        self.non_queryable_count.load(Ordering::Acquire) == 0
            || !self.non_queryable_collections.read().contains(collection)
    }
    pub(crate) fn lifecycle_transition(&self) -> MutexGuard<'_, ()> {
        self.lifecycle_transition.lock()
    }
    pub(crate) fn mark_collection_non_queryable(&self, collection: &str) {
        let mut set = self.non_queryable_collections.write();
        set.insert(collection.to_string());
        self.non_queryable_count.store(set.len(), Ordering::Release);
    }
    pub(crate) fn mark_collection_incomplete(&self, collection: &str) {
        self.incomplete_collections
            .lock()
            .insert(collection.to_string());
        self.mark_collection_non_queryable(collection);
    }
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
        next.extend(self.incomplete_collections.lock().iter().cloned());
        if *current == next {
            return false;
        }
        *current = next;
        self.non_queryable_count
            .store(current.len(), Ordering::Release);
        true
    }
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
        self.sorted
            .partial_indices
            .write()
            .extend(prepared.sorted.partial_indices.into_inner());
        self.sorted
            .partial_composite
            .write()
            .extend(prepared.sorted.partial_composite.into_inner());
        registry.extend(prepared.registry.into_inner());
        drop(registry);
        drop(_publication);
        if prepared_lsn > 0 {
            self.record_collection_indexed_lsn(table, prepared_lsn);
        }
    }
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
        swap_collection_entries(
            &mut self.cron.write(),
            prepared.cron.into_inner(),
            collection,
        );
        let mut sorted = self.sorted.indices.write();
        swap_collection_entries(
            &mut sorted,
            prepared.sorted.indices.into_inner(),
            collection,
        );
        let mut composite = self.sorted.composite.write();
        swap_collection_entries(
            &mut composite,
            prepared.sorted.composite.into_inner(),
            collection,
        );
        let mut partial_single = self.sorted.partial_indices.write();
        swap_collection_entries(
            &mut partial_single,
            prepared.sorted.partial_indices.into_inner(),
            collection,
        );
        let mut partial_composite = self.sorted.partial_composite.write();
        swap_collection_entries(
            &mut partial_composite,
            prepared.sorted.partial_composite.into_inner(),
            collection,
        );
        let mut paged = self.paged_btrees.write();
        swap_collection_entries(&mut paged, prepared.paged_btrees.into_inner(), collection);
        self.has_paged_btrees
            .store(!paged.is_empty(), Ordering::Release);
        swap_collection_entries(&mut registry, prepared.registry.into_inner(), collection);
        {
            let mut lifecycles = self.lifecycles.write();
            swap_collection_entries(
                &mut lifecycles,
                prepared.lifecycles.into_inner(),
                collection,
            );
            self.non_public_lifecycle_count
                .store(lifecycles.len(), Ordering::Release);
        }
        drop((
            paged,
            partial_composite,
            partial_single,
            composite,
            sorted,
            registry,
            _indexed_mutation,
        ));
        if prepared_lsn > 0 {
            self.record_collection_indexed_lsn(collection, prepared_lsn);
        }
    }
    #[cfg(test)]
    pub(crate) fn set_mutation_test_hook(&self, hook: Option<MutationTestHook>) {
        *self.mutation_hook.lock() = hook;
    }
    #[cfg(test)]
    pub(crate) fn mutation_test_hook(&self, collection: &str, phase: MutationTestPhase) {
        let hook = self.mutation_hook.lock().clone();
        if let Some(hook) = hook {
            hook(collection, phase);
        }
    }
    pub(crate) fn collection_topology_lock(
        &self,
        collection: &str,
    ) -> super::lock_order::CollectionTopology {
        get_or_default_map(&self.topology, collection)
    }
    pub(crate) fn has_uuid_columns(&self, collection: &str) -> bool {
        self.uuid_columns.read().contains_key(collection)
    }
    fn has_single_id_index(&self, collection: &str) -> bool {
        self.registry.read().values().any(|idx| {
            idx.collection == collection
                && idx.predicate.is_none()
                && idx.columns.len() == 1
                && idx.columns[0] == "id"
        })
    }
    pub(crate) fn needs_auto_id_index(
        &self,
        collection: &str,
        fields: &[(String, Value)],
        enabled: bool,
    ) -> bool {
        enabled
            && fields.iter().any(|(name, _)| name == "id")
            && !self.has_single_id_index(collection)
    }
    pub(crate) fn needs_auto_id_index_for_schema(
        &self,
        collection: &str,
        schema: &[String],
        enabled: bool,
    ) -> bool {
        enabled && schema.iter().any(|name| name == "id") && !self.has_single_id_index(collection)
    }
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
            growth = std::mem::size_of::<ShardedHashIndex>() as u64;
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
    pub(crate) fn estimate_collection_restore_growth(
        &self,
        collection: &str,
        manager: &crate::storage::unified::SegmentManager,
        read_bytes_max: usize,
    ) -> RedDBResult<(u64, usize)> {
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
                        (!col.contains('.'))
                            .then(|| primary_schema.as_ref()?.iter().position(|c| c == col))
                            .flatten()
                    })
                    .collect()
            })
            .collect();
        let is_document = self.is_document_collection(collection);
        let check_row_bytes =
            manager.has_backing() || manager.resident_bytes() > read_bytes_max as u64;
        let (mut growth, mut row_count, mut failure) = (0u64, 0usize, None);
        manager.try_for_each_entity(read_bytes_max, |entity| {
            if !matches!(
                entity.kind,
                EntityKind::TableRow { .. } | EntityKind::TimeSeriesPoint(_)
            ) {
                return true;
            }
            if check_row_bytes {
                if let Err(err) = check_backfill_row_bytes(entity, read_bytes_max) {
                    failure = Some(err);
                    return false;
                }
            }
            if let EntityData::TimeSeries(point) = &entity.data {
                row_count += 1;
                for index in &relevant {
                    let fields: Vec<_> = index
                        .columns
                        .iter()
                        .filter_map(|col| {
                            Some((
                                col.clone(),
                                index_field_value_of_point(point, col)?.into_owned(),
                            ))
                        })
                        .collect();
                    growth =
                        growth.saturating_add(estimate_registered_index_growth(index, &fields));
                }
                return true;
            }
            let EntityData::Row(row) = &entity.data else {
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
                    let delta = estimate_composite_index_growth(
                        idx,
                        idx.columns.iter().zip(slots.iter()).map(|(col, &slot)| {
                            resolve_direct_row_field(row, primary_schema.as_ref(), col, slot)
                        }),
                    );
                    growth = growth.saturating_add(delta);
                    continue;
                }
                let Some(col) = idx.columns.first() else {
                    continue;
                };
                let resolved: Option<Cow<'_, Value>> = if row_has_json_body
                    || col.contains('.')
                    || is_document
                {
                    index_field_value_from_entity(col, is_document, entity.logical_id(), |name| {
                        row.get_field(name)
                    })
                } else {
                    resolve_direct_row_field(
                        row,
                        primary_schema.as_ref(),
                        col,
                        slots.first().copied().flatten(),
                    )
                    .map(Cow::Borrowed)
                };
                if let Some(val) = resolved.as_deref() {
                    growth =
                        growth.saturating_add(estimate_single_col_index_growth(idx.method, val));
                }
            }
            true
        })?;
        failure.map_or(Ok((growth, row_count)), Err)
    }
    pub(crate) fn try_backfill_collection_restore_direct(
        &self,
        collection: &str,
        manager: &crate::storage::unified::SegmentManager,
        read_bytes_max: usize,
        expected_rows: usize,
    ) -> RedDBResult<bool> {
        let registry = self.registry.read();
        let relevant: Vec<&RegisteredIndex> = registry
            .values()
            .filter(|idx| idx.collection == collection && !self.index_is_paged(idx))
            .collect();
        if relevant.is_empty() {
            return Ok(true);
        }
        let all_direct = relevant.iter().all(|idx| {
            idx.predicate.is_none()
                && !idx.columns.iter().any(|c| c.contains('.'))
                && match (idx.method, idx.columns.len()) {
                    (
                        IndexMethodKind::Hash | IndexMethodKind::Bitmap | IndexMethodKind::BTree,
                        1,
                    ) => true,
                    (IndexMethodKind::BTree, 2) => !idx.unique,
                    _ => false,
                }
        });
        if !all_direct {
            return Ok(false);
        }
        let mut points = false;
        manager.try_for_each_entity(read_bytes_max, |entity| {
            points = matches!(entity.kind, EntityKind::TimeSeriesPoint(_));
            false
        })?;
        let primary_schema = manager.column_schema();
        if points
            || self.is_document_collection(collection)
            || primary_schema
                .as_ref()
                .is_some_and(|s| s.iter().any(|c| c == "body"))
            || manager.has_observed_row_field("body")
        {
            return Ok(false);
        }
        let uuid_cols = self.uuid_columns.read().get(collection).cloned();
        let bf = DirectBackfill {
            manager,
            read_bytes_max,
            check_row_bytes: manager.has_backing(),
            schema: primary_schema.as_ref(),
            uuids: uuid_cols.as_deref(),
        };
        for idx in &relevant {
            match idx.method {
                IndexMethodKind::Hash => {
                    let col = idx.columns[0].as_str();
                    bf.fill_hash(
                        &self.hash,
                        collection,
                        &idx.name,
                        expected_rows,
                        col,
                        bf.slot(col),
                        idx.unique,
                        |_, _| {},
                    )?;
                }
                IndexMethodKind::BTree if idx.columns.len() == 1 => {
                    let col = idx.columns[0].as_str();
                    let slot = bf.slot(col);
                    let mut name_buf = [0u8; 128];
                    let pocket = hash_pocket_name_cow(&idx.name, &mut name_buf);
                    let (mut res, mut saw_value) = (Ok(()), false);
                    let found = self.sorted.with_index_mut(collection, col, |sorted_idx| {
                        res = bf.fill_hash(
                            &self.hash,
                            collection,
                            &pocket,
                            expected_rows,
                            col,
                            slot,
                            false,
                            |v, id| {
                                saw_value = true;
                                SortedIndexManager::insert_into_index(sorted_idx, v, id);
                            },
                        );
                    });
                    res?;
                    if !found {
                        let mut any_row = false;
                        manager.try_for_each_entity(read_bytes_max, |e| {
                            if let EntityData::Row(row) = &e.data {
                                if resolve_direct_row_field(row, bf.schema, col, slot).is_some() {
                                    any_row = true;
                                    return false;
                                }
                            }
                            true
                        })?;
                        crate::bail_if!(
                            any_row || saw_value,
                            Internal,
                            "sorted index for collection '{collection}' column '{col}' was not found"
                        );
                    }
                }
                IndexMethodKind::BTree if idx.columns.len() == 2 => {
                    let (c0, c1) = (idx.columns[0].as_str(), idx.columns[1].as_str());
                    let (s0, s1) = (bf.slot(c0), bf.slot(c1));
                    let mut res = Ok(());
                    self.sorted
                        .with_composite_index_mut(collection, &idx.columns, |comp| {
                            res = bf.scan(|e, row| {
                                if let (Some(v0), Some(v1)) =
                                    (bf.get(row, c0, s0), bf.get(row, c1, s1))
                                {
                                    comp.insert_pair_values(&v0, &v1, e.id);
                                }
                                Ok(())
                            });
                        });
                    res?;
                }
                IndexMethodKind::Bitmap => {
                    let col = idx.columns[0].as_str();
                    let slot = bf.slot(col);
                    let mut stack = [0u8; 16];
                    bf.scan(|e, row| {
                        let Some(v) = bf.get(row, col, slot) else {
                            return Ok(());
                        };
                        let key = value_to_bytes_cow(&v, &mut stack);
                        self.bitmap
                            .insert(collection, col, e.id, &key)
                            .map_err(|err| RedDBError::Internal(err.to_string()))
                    })?;
                }
                _ => return Ok(false),
            }
        }
        Ok(true)
    }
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
            growth = std::mem::size_of::<ShardedHashIndex>() as u64;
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
            let slots: Vec<usize> = index
                .columns
                .iter()
                .filter_map(|col| schema.iter().position(|s| s == col))
                .collect();
            if slots.is_empty() {
                continue;
            }
            let mult = if matches!(index.method, IndexMethodKind::BTree) && index.columns.len() == 1
            {
                2u64
            } else {
                1u64
            };
            for row in rows {
                let entry = slots
                    .iter()
                    .filter_map(|&slot| row.get(slot))
                    .fold(0u64, |acc, v| {
                        acc.saturating_add(estimate_index_entry_bytes(v))
                    });
                growth = growth.saturating_add(entry.saturating_mul(mult));
            }
        }
        growth
    }
    pub(crate) fn estimate_update_growth(
        &self,
        collection: &str,
        before: &[(String, Value)],
        entity: &UnifiedEntity,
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
        let EntityData::Row(row) = &entity.data else {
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
    fn create_hash_table(
        &self,
        collection: &str,
        name: &str,
        columns: &[String],
    ) -> Result<(), String> {
        self.hash
            .create_index(&HashIndexConfig {
                name: name.to_string(),
                collection: collection.to_string(),
                columns: columns.to_vec(),
                unique: false,
            })
            .map_err(|e| e.to_string())
    }
    pub fn create_index(
        &self,
        name: &str,
        collection: &str,
        columns: &[String],
        method: IndexMethodKind,
        unique: bool,
        entities: &[(EntityId, Vec<(String, Value)>)],
    ) -> Result<usize, String> {
        self.create_index_with_predicate(name, collection, columns, method, unique, None, entities)
    }
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn create_index_with_predicate(
        &self,
        name: &str,
        collection: &str,
        columns: &[String],
        method: IndexMethodKind,
        unique: bool,
        predicate: Option<&super::partial_index::CompiledIndexPredicate>,
        entities: &[(EntityId, Vec<(String, Value)>)],
    ) -> Result<usize, String> {
        #[cfg(test)]
        {
            let hook = self.before_build.lock().clone();
            if let Some(hook) = hook {
                hook();
            }
        }
        let is_document = self.is_document_collection(collection);
        let col = columns.first().map(|s| s.as_str()).unwrap_or("");
        check_path_columns(columns)?;
        let matches = |entity_id: EntityId, fields: &[(String, Value)]| -> bool {
            predicate.is_none_or(|pred| pred.matches_fields(fields, is_document, entity_id))
        };
        let fill_hash = |target: &str, use_unique_key: bool| -> Result<usize, String> {
            self.create_hash_table(collection, target, columns)?;
            let mut count = 0;
            for (entity_id, fields) in entities {
                if !matches(*entity_id, fields) {
                    continue;
                }
                let key = if use_unique_key {
                    unique_index_key_for_entity(columns, fields, is_document, *entity_id)
                } else {
                    hash_index_key_for_entity(columns, fields, is_document, *entity_id)
                };
                if let Some(key) = key {
                    self.hash
                        .insert(collection, target, key, *entity_id)
                        .map_err(|err| err.to_string())?;
                    count += 1;
                }
            }
            Ok(count)
        };
        match method {
            IndexMethodKind::Cron => {
                crate::bail_if!(
                    unique || columns.len() != 1,
                    "USING CRON requires a single non-unique CRON column".into()
                );
                let mut index = CronIndex::default();
                for (id, fields) in entities {
                    if !matches(*id, fields) {
                        continue;
                    }
                    if let Some(value) = index_field_value_for_entity(fields, col, is_document, *id)
                    {
                        index.update(*id, value.as_ref(), true);
                    }
                }
                let count = index.len() as usize;
                self.install_cron_index(collection, name, index);
                Ok(count)
            }
            IndexMethodKind::Hash => fill_hash(name, unique),
            IndexMethodKind::Bitmap => {
                self.bitmap.create_index(collection, col);
                let mut count = 0;
                for (entity_id, fields) in entities {
                    if !matches(*entity_id, fields) {
                        continue;
                    }
                    if let Some(value) =
                        index_field_value_for_entity(fields, col, is_document, *entity_id)
                    {
                        self.bitmap
                            .insert(collection, col, *entity_id, &value_to_bytes(value.as_ref()))
                            .map_err(|err| err.to_string())?;
                        count += 1;
                    }
                }
                Ok(count)
            }
            IndexMethodKind::H3 { resolution } => {
                #[cfg(feature = "geo-h3")]
                {
                    let cell_entities = derive_h3_cell_entities(entities, col, resolution);
                    Ok(self.sorted.build_index(collection, col, &cell_entities))
                }
                #[cfg(not(feature = "geo-h3"))]
                {
                    let _ = resolution;
                    Err("H3 spatial indexes require the `geo-h3` feature".to_string())
                }
            }
            IndexMethodKind::BTree => {
                let pocket = format!("{name}_hash");
                if columns.len() > 1 {
                    let count = if predicate.is_some() {
                        let mut index = SortedCompositeIndex::new();
                        let mut count = 0;
                        for (eid, fields) in entities {
                            if !matches(*eid, fields) {
                                continue;
                            }
                            if let Some(key) =
                                SortedCompositeIndex::extract_composite_key_for_entity(
                                    columns,
                                    fields,
                                    is_document,
                                    *eid,
                                )
                            {
                                index.insert_key(key, *eid);
                                count += 1;
                            } else {
                                index.unindexed_rows = index.unindexed_rows.saturating_add(1);
                            }
                        }
                        self.sorted
                            .install_partial_composite(collection, name, index);
                        count
                    } else {
                        self.sorted.build_composite_with_model(
                            collection,
                            columns,
                            entities,
                            is_document,
                        )
                    };
                    if unique {
                        fill_hash(&pocket, false)?;
                    }
                    return Ok(count);
                }
                let mut sorted = SortedColumnIndex::new();
                let mut count = 0;
                self.create_hash_table(collection, &pocket, columns)?;
                for (entity_id, fields) in entities {
                    if !matches(*entity_id, fields) {
                        continue;
                    }
                    if let Some(value) =
                        index_field_value_for_entity(fields, col, is_document, *entity_id)
                    {
                        if let Some(key) = value_to_canonical_key(value.as_ref()) {
                            sorted.insert(key, *entity_id);
                            count += 1;
                        }
                        self.hash
                            .insert(
                                collection,
                                &pocket,
                                value_to_bytes(value.as_ref()),
                                *entity_id,
                            )
                            .map_err(|err| err.to_string())?;
                    }
                }
                if predicate.is_some() {
                    self.sorted.install_partial_single(collection, name, sorted);
                } else {
                    self.sorted.install_single_index(collection, col, sorted);
                }
                Ok(count)
            }
        }
    }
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
        {
            let hook = self.before_build.lock().clone();
            if let Some(hook) = hook {
                hook();
            }
        }
        match method {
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
            IndexMethodKind::Hash | IndexMethodKind::BTree if columns.len() == 1 => {
                let is_btree = matches!(method, IndexMethodKind::BTree);
                let hash_name = if is_btree {
                    Cow::Owned(format!("{name}_hash"))
                } else {
                    Cow::Borrowed(name)
                };
                self.create_hash_table(collection, &hash_name, columns)?;
                let mut sorted = is_btree.then(SortedColumnIndex::new);
                let mut count = 0usize;
                let mut stack = [0u8; 16];
                let mut err_out: Option<String> = None;
                self.hash
                    .with_index_mut(collection, &hash_name, |hash_idx| {
                        hash_idx.reserve(expected_rows);
                        for_each_row(&mut |eid, v0, _| {
                            if err_out.is_some() {
                                return;
                            }
                            if let Some(val) = v0 {
                                if let Some(s) = sorted.as_mut() {
                                    if let Some(key) = value_to_sorted_key(val) {
                                        s.insert(key, eid);
                                        count += 1;
                                    }
                                }
                                let bytes = value_to_bytes_cow(val, &mut stack);
                                if let Err(err) = hash_idx.insert_slice(&bytes, eid) {
                                    err_out = Some(err.to_string());
                                    return;
                                }
                                if !is_btree {
                                    count += 1;
                                }
                            }
                        });
                        Ok(())
                    })
                    .map_err(|e| e.to_string())?;
                if let Some(err) = err_out {
                    return Err(err);
                }
                if let Some(sorted) = sorted {
                    self.sorted
                        .install_single_index(collection, &columns[0], sorted);
                }
                Ok(count)
            }
            _ => Err("unsupported streaming index configuration".to_string()),
        }
    }
    pub fn drop_index(&self, name: &str, collection: &str) -> bool {
        let _indexed_mutation = self.begin_indexed_mutation(collection);
        let mut registry = self.registry.write();
        let key = (collection.to_string(), name.to_string());
        let Some(info) = registry.remove(&key) else {
            return false;
        };
        if self.non_public_lifecycle_count.load(Ordering::Acquire) != 0 {
            let mut lifecycles = self.lifecycles.write();
            lifecycles.remove(&key);
            self.non_public_lifecycle_count
                .store(lifecycles.len(), Ordering::Release);
        }
        if !registry.keys().any(|(table, _)| table == collection) {
            self.uuid_columns.write().remove(collection);
        }
        #[cfg(test)]
        self.mutation_test_hook(collection, MutationTestPhase::IndexTopologyDropping);
        self.paged_btrees.write().remove(&key);
        match info.method {
            IndexMethodKind::Cron => {
                self.cron.write().remove(&key);
            }
            IndexMethodKind::Hash => {
                self.hash.drop_index(collection, name);
            }
            IndexMethodKind::Bitmap => {
                let col = info.columns.first().map(|s| s.as_str()).unwrap_or("");
                self.bitmap.drop_index(collection, col);
            }
            IndexMethodKind::BTree => {
                if info.is_partial() {
                    self.sorted.drop_partial(collection, name);
                } else {
                    self.drop_unused_sorted(&registry, collection, &info.columns);
                }
                self.hash.drop_index(collection, &format!("{name}_hash"));
            }
            IndexMethodKind::H3 { .. } => {}
        }
        true
    }
    pub(super) fn drop_unused_sorted(
        &self,
        registry: &HashMap<(String, String), RegisteredIndex>,
        collection: &str,
        columns: &[String],
    ) {
        let in_use = registry.values().any(|index| {
            index.collection == collection
                && !index.is_partial()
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
    pub fn register(&self, info: RegisteredIndex) {
        let key = (info.collection.clone(), info.name.clone());
        let mut registry = self.registry.write();
        if self.non_public_lifecycle_count.load(Ordering::Acquire) != 0 {
            let mut lifecycles = self.lifecycles.write();
            lifecycles.remove(&key);
            self.non_public_lifecycle_count
                .store(lifecycles.len(), Ordering::Release);
        }
        registry.insert(key, info);
    }
    pub fn register_with_lifecycle(&self, info: RegisteredIndex, lifecycle: IndexLifecycleState) {
        let key = (info.collection.clone(), info.name.clone());
        let mut registry = self.registry.write();
        let mut lifecycles = self.lifecycles.write();
        if lifecycle == IndexLifecycleState::Public {
            lifecycles.remove(&key);
        } else {
            lifecycles.insert(key.clone(), lifecycle);
        }
        self.non_public_lifecycle_count
            .store(lifecycles.len(), Ordering::Release);
        registry.insert(key, info);
    }
    pub fn set_index_lifecycle(
        &self,
        collection: &str,
        name: &str,
        lifecycle: IndexLifecycleState,
    ) -> bool {
        let registry = self.registry.read();
        let key = (collection.to_owned(), name.to_owned());
        if !registry.contains_key(&key) {
            return false;
        }
        let mut lifecycles = self.lifecycles.write();
        if lifecycle == IndexLifecycleState::Public {
            lifecycles.remove(&key);
        } else {
            lifecycles.insert(key, lifecycle);
        }
        self.non_public_lifecycle_count
            .store(lifecycles.len(), Ordering::Release);
        true
    }
    pub fn index_lifecycle(&self, collection: &str, name: &str) -> Option<IndexLifecycleState> {
        let registry = self.registry.read();
        let key = (collection.to_owned(), name.to_owned());
        if !registry.contains_key(&key) {
            return None;
        }
        Some(self.lifecycle_for_registered(collection, name))
    }
    #[inline]
    fn lifecycle_for_registered(&self, collection: &str, name: &str) -> IndexLifecycleState {
        if self.non_public_lifecycle_count.load(Ordering::Acquire) == 0 {
            return IndexLifecycleState::Public;
        }
        self.lifecycles
            .read()
            .iter()
            .find(|((coll, idx_name), _)| coll == collection && idx_name == name)
            .map_or(IndexLifecycleState::Public, |(_, state)| *state)
    }
    pub fn list_public_indices(&self, collection: &str) -> Vec<RegisteredIndex> {
        self.registry
            .read()
            .values()
            .filter(|idx| {
                idx.collection == collection
                    && self
                        .lifecycle_for_registered(&idx.collection, &idx.name)
                        .is_query_visible()
            })
            .cloned()
            .collect()
    }
    pub fn hash_lookup(
        &self,
        collection: &str,
        index_name: &str,
        key: &[u8],
    ) -> Result<HashCandidates, String> {
        self.hash
            .lookup_owned(collection, index_name, key)
            .map_err(|err| err.to_string())
    }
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
        self.registry.read().values().any(|idx| {
            idx.is_cron_on(table, column)
                && self
                    .lifecycle_for_registered(&idx.collection, &idx.name)
                    .is_query_visible()
        })
    }
    pub(super) fn cron_candidates(
        &self,
        collection: &str,
        column: &str,
        start: i64,
        end: i64,
    ) -> Option<Vec<EntityId>> {
        let registry = self.registry.read();
        let (key, _) = registry.iter().find(|(_, idx)| {
            idx.is_cron_on(collection, column)
                && self
                    .lifecycle_for_registered(&idx.collection, &idx.name)
                    .is_query_visible()
        })?;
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
    pub fn find_index_for_column(&self, collection: &str, column: &str) -> Option<RegisteredIndex> {
        self.registry
            .read()
            .values()
            .find(|index| {
                index.collection == collection
                    && !index.is_partial()
                    && index.columns.len() == 1
                    && index.columns[0] == column
                    && self
                        .lifecycle_for_registered(&index.collection, &index.name)
                        .is_query_visible()
            })
            .cloned()
    }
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
                    && !index.is_partial()
                    && index.columns.len() == 1
                    && index.columns[0] == column
                    && matches!(index.method, IndexMethodKind::Hash | IndexMethodKind::BTree)
                    && self
                        .lifecycle_for_registered(&index.collection, &index.name)
                        .is_query_visible()
            })
            .cloned()
    }
    pub(crate) fn find_hash_index_for_column_matching(
        &self,
        collection: &str,
        column: &str,
        filter: &reddb_rql::ast::Filter,
    ) -> Option<RegisteredIndex> {
        #[cfg(test)]
        HASH_INDEX_SEARCHES.with(|searches| searches.set(searches.get() + 1));
        self.registry
            .read()
            .values()
            .filter(|index| {
                index.collection == collection
                    && index.columns.len() == 1
                    && index.columns[0] == column
                    && matches!(index.method, IndexMethodKind::Hash | IndexMethodKind::BTree)
                    && self
                        .lifecycle_for_registered(&index.collection, &index.name)
                        .is_query_visible()
                    && index.predicate_implied_by(Some(filter))
            })
            .min_by(|left, right| {
                (!left.unique, !left.is_partial(), left.name.as_str()).cmp(&(
                    !right.unique,
                    !right.is_partial(),
                    right.name.as_str(),
                ))
            })
            .cloned()
    }
    pub fn list_indices(&self, collection: &str) -> Vec<RegisteredIndex> {
        self.registry
            .read()
            .values()
            .filter(|idx| idx.collection == collection)
            .cloned()
            .collect()
    }
    pub fn has_any_index_for_collection(&self, collection: &str) -> bool {
        self.has_paged_btrees.load(Ordering::Acquire)
            || self.hash.has_paged_providers()
            || self
                .registry
                .read()
                .values()
                .any(|idx| idx.collection == collection)
    }
    pub(crate) fn list_all_indices(&self) -> Vec<RegisteredIndex> {
        self.registry.read().values().cloned().collect()
    }
    pub(crate) fn unique_indexes(&self, collection: &str) -> Vec<RegisteredIndex> {
        self.registry
            .read()
            .values()
            .filter(|index| {
                is_enforced_unique(collection, index)
                    && self
                        .lifecycle_for_registered(&index.collection, &index.name)
                        .accepts_inserts()
            })
            .cloned()
            .collect()
    }
    pub(crate) fn has_unique_index(&self, collection: &str) -> bool {
        self.registry.read().values().any(|index| {
            is_enforced_unique(collection, index)
                && self
                    .lifecycle_for_registered(&index.collection, &index.name)
                    .accepts_inserts()
        })
    }
    pub(crate) fn touches_unique_index(
        &self,
        collection: &str,
        modified_columns: &[String],
    ) -> bool {
        self.registry.read().values().any(|index| {
            is_enforced_unique(collection, index)
                && self
                    .lifecycle_for_registered(&index.collection, &index.name)
                    .accepts_inserts()
                && index
                    .columns
                    .iter()
                    .chain(index.predicate_columns().iter())
                    .any(|column| {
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
                .map_or(0, |s| s.total_entries as u64),
            IndexMethodKind::BTree | IndexMethodKind::H3 { .. } => {
                if index.is_partial() {
                    self.sorted
                        .partial_entry_count(
                            &index.collection,
                            &index.name,
                            index.columns.len() > 1,
                        )
                        .unwrap_or(0) as u64
                } else {
                    self.sorted
                        .entry_count(&index.collection, &index.columns)
                        .unwrap_or(0) as u64
                }
            }
            IndexMethodKind::Bitmap => index
                .columns
                .first()
                .and_then(|column| self.bitmap.index_stats(&index.collection, column).ok())
                .map_or(0, |s| s.entity_count as u64),
        })
    }
    pub fn indexed_columns_set(&self, collection: &str) -> HashSet<String> {
        self.registry
            .read()
            .values()
            .filter(|idx| idx.collection == collection)
            .flat_map(|idx| {
                idx.columns
                    .iter()
                    .chain(idx.predicate_columns().iter())
                    .cloned()
            })
            .collect()
    }
    pub fn indexed_key_columns_set(&self, collection: &str) -> HashSet<String> {
        self.registry
            .read()
            .values()
            .filter(|idx| idx.collection == collection)
            .flat_map(|idx| idx.columns.iter().cloned())
            .collect()
    }
    pub fn indexed_columns_set_with_parents(&self, collection: &str) -> HashSet<String> {
        let mut out = self.indexed_columns_set(collection);
        let dotted: Vec<String> = out.iter().filter(|c| c.contains('.')).cloned().collect();
        for col in dotted {
            let mut prefix = String::new();
            for segment in col.split('.') {
                if !prefix.is_empty() {
                    out.insert(prefix.clone());
                    prefix.push('.');
                }
                prefix.push_str(segment);
            }
        }
        out
    }
    fn insert_single_column_batch<'a, I>(
        &self,
        collection: &str,
        idx: &RegisteredIndex,
        col: &str,
        reserve_len: usize,
        bail_if_missing_always: bool,
        values: impl Fn() -> I,
    ) -> Result<(), String>
    where
        I: Iterator<Item = (EntityId, Cow<'a, Value>)>,
    {
        let insert_hash = |name: &str, skip_unique_null: bool| -> Result<(), String> {
            self.hash
                .with_index_mut(collection, name, |hash_index| {
                    hash_index.reserve(reserve_len);
                    let mut stack = [0u8; 16];
                    for (entity_id, value) in values() {
                        if skip_unique_null && matches!(value.as_ref(), Value::Null) {
                            continue;
                        }
                        let key = value_to_bytes_cow(value.as_ref(), &mut stack);
                        hash_index.insert_slice(&key, entity_id)?;
                    }
                    Ok(())
                })
                .map_err(|err| err.to_string())
        };
        match idx.method {
            IndexMethodKind::Hash => insert_hash(&idx.name, idx.unique),
            IndexMethodKind::BTree => {
                let found = if idx.is_partial() {
                    self.sorted
                        .with_partial_index_mut(collection, &idx.name, |sorted_index| {
                            for (entity_id, value) in values() {
                                SortedIndexManager::insert_into_index(
                                    sorted_index,
                                    value.as_ref(),
                                    entity_id,
                                );
                            }
                        })
                } else {
                    self.sorted.with_index_mut(collection, col, |sorted_index| {
                        for (entity_id, value) in values() {
                            SortedIndexManager::insert_into_index(
                                sorted_index,
                                value.as_ref(),
                                entity_id,
                            );
                        }
                    })
                };
                if !found {
                    crate::bail_if!(
                        bail_if_missing_always || values().next().is_some(),
                        format!(
                            "sorted index for collection '{collection}' column '{col}' was not found"
                        )
                    );
                    return Ok(());
                }
                let mut name_buf = [0u8; 128];
                let pocket = hash_pocket_name_cow(&idx.name, &mut name_buf);
                insert_hash(&pocket, false)
            }
            IndexMethodKind::Cron => {
                for (entity_id, value) in values() {
                    self.update_cron_postings(idx, entity_id, value.as_ref(), true)?;
                }
                Ok(())
            }
            IndexMethodKind::Bitmap => {
                let mut stack = [0u8; 16];
                for (entity_id, value) in values() {
                    let key = value_to_bytes_cow(value.as_ref(), &mut stack);
                    self.bitmap
                        .insert(collection, col, entity_id, &key)
                        .map_err(|err| err.to_string())?;
                }
                Ok(())
            }
            IndexMethodKind::H3 { resolution } => {
                self.sorted.with_index_mut(collection, col, |sorted_index| {
                    for (entity_id, value) in values() {
                        if let Some(cell) = h3_cell_value(value.as_ref(), resolution) {
                            SortedIndexManager::insert_into_index(sorted_index, &cell, entity_id);
                        }
                    }
                });
                Ok(())
            }
        }
    }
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
        let relevant: Vec<&RegisteredIndex> = registry
            .values()
            .filter(|idx| {
                idx.collection == collection
                    && !self.index_is_paged(idx)
                    && self
                        .lifecycle_for_registered(&idx.collection, &idx.name)
                        .accepts_inserts()
            })
            .collect();
        if relevant.is_empty() {
            return Ok(());
        }
        let is_document = self.is_document_collection(collection);
        for idx in &relevant {
            let composite_btree =
                matches!(idx.method, IndexMethodKind::BTree) && idx.columns.len() > 1;
            if composite_btree {
                if idx.is_partial() {
                    self.sorted
                        .with_partial_composite_mut(collection, &idx.name, |comp| {
                            for (entity_id, fields) in rows {
                                if idx.matches_fields(fields, is_document, *entity_id) {
                                    comp.insert_fields_with_model(
                                        &idx.columns,
                                        *entity_id,
                                        fields,
                                        is_document,
                                    );
                                }
                            }
                        });
                } else {
                    self.sorted.composite_insert_batch_with_model(
                        collection,
                        &idx.columns,
                        rows,
                        is_document,
                    );
                }
            }
            if let Some(pocket) = idx.composite_key_pocket() {
                self.hash
                    .with_index_mut(collection, &pocket, |hash_index| {
                        hash_index.reserve(rows.len());
                        for (entity_id, fields) in rows {
                            if !idx.matches_fields(fields, is_document, *entity_id) {
                                continue;
                            }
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
            self.insert_single_column_batch(collection, idx, col, rows.len(), false, || {
                rows.iter().filter_map(move |(entity_id, fields)| {
                    if !idx.matches_fields(fields, is_document, *entity_id) {
                        return None;
                    }
                    index_field_value_for_entity(fields, col, is_document, *entity_id)
                        .map(|value| (*entity_id, value))
                })
            })?;
        }
        Ok(())
    }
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
        let materialize_and_insert = || {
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
            self.index_entity_insert_batch(collection, &materialized)
        };
        let has_legacy_uuid = self
            .uuid_columns
            .read()
            .get(collection)
            .is_some_and(|names| {
                let uuid_slots: Vec<usize> = schema
                    .iter()
                    .enumerate()
                    .filter_map(|(i, col)| names.iter().any(|n| n == col).then_some(i))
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
            return materialize_and_insert();
        }
        let has_col = |c: &str| !c.contains('.') && schema.iter().any(|s| s == c);
        let (has_non_paged_relevant, fallback_needed) = {
            let registry = self.registry.read();
            let (mut any, mut fallback) = (false, false);
            for idx in registry.values().filter(|idx| idx.collection == collection) {
                if idx.is_partial() {
                    fallback = true;
                    break;
                }
                if self.index_is_paged(idx) {
                    continue;
                }
                any = true;
                let direct = match idx.columns.as_slice() {
                    [c] => has_col(c),
                    [c0, c1] => {
                        matches!(idx.method, IndexMethodKind::BTree)
                            && !idx.unique
                            && has_col(c0)
                            && has_col(c1)
                    }
                    _ => false,
                };
                if !direct {
                    fallback = true;
                    break;
                }
            }
            (any, fallback)
        };
        if fallback_needed {
            return materialize_and_insert();
        }
        if has_paged {
            self.paged_btree_overlay_insert_columnar_batch(collection, ids, schema, rows)?;
            self.hash
                .paged_overlay_insert_columnar_batch(collection, ids, schema, rows);
        }
        if !has_non_paged_relevant {
            return Ok(());
        }
        let registry = self.registry.read();
        for idx in registry.values().filter(|idx| {
            idx.collection == collection
                && !self.index_is_paged(idx)
                && self
                    .lifecycle_for_registered(&idx.collection, &idx.name)
                    .accepts_inserts()
        }) {
            if matches!(idx.method, IndexMethodKind::BTree) && idx.columns.len() == 2 {
                let (Some(c0), Some(c1)) = (
                    schema.iter().position(|s| s == &idx.columns[0]),
                    schema.iter().position(|s| s == &idx.columns[1]),
                ) else {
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
            self.insert_single_column_batch(collection, idx, col, ids.len(), true, || {
                ids.iter()
                    .zip(rows.iter())
                    .filter_map(move |(&entity_id, vals)| {
                        vals.get(col_idx)
                            .map(|value| (entity_id, Cow::Borrowed(value)))
                    })
            })?;
        }
        Ok(())
    }
    fn delete_direct_entities<'a, I>(
        &self,
        collection: &str,
        relevant: &[&RegisteredIndex],
        count: usize,
        entities: impl Fn() -> I,
    ) -> Result<(), String>
    where
        I: Iterator<Item = &'a UnifiedEntity>,
    {
        let mut removed_id_set: Option<HashSet<EntityId>> = None;
        for idx in relevant {
            if matches!(idx.method, IndexMethodKind::BTree) && idx.columns.len() == 2 {
                let (col0, col1) = (idx.columns[0].as_str(), idx.columns[1].as_str());
                self.sorted
                    .with_composite_index_mut(collection, &idx.columns, |comp| {
                        if count >= 256 && comp.distinct_keys() * 4 < count {
                            let set = removed_id_set
                                .get_or_insert_with(|| entities().map(|e| e.id).collect());
                            comp.remove_entity_ids_bulk(set);
                        } else {
                            let (mut c0, mut c1) = (None, None);
                            for entity in entities() {
                                if let (Some(v0), Some(v1)) = (
                                    entity_col_value(entity, col0, &mut c0),
                                    entity_col_value(entity, col1, &mut c1),
                                ) {
                                    comp.remove_pair_values(v0, v1, entity.id);
                                }
                            }
                        }
                    });
                continue;
            }
            let col = idx.columns.first().map(|s| s.as_str()).unwrap_or("");
            let mut cached_schema = None;
            let remove_hash =
                |name: &str, cached: &mut Option<(*const Vec<String>, Option<usize>)>| {
                    let _ = self.hash.with_index_mut(collection, name, |hash_index| {
                        let mut stack = [0u8; 16];
                        for entity in entities() {
                            if let Some(value) = entity_col_value(entity, col, cached) {
                                let key = value_to_bytes_cow(value, &mut stack);
                                hash_index.remove(&key, entity.id);
                            }
                        }
                        Ok(())
                    });
                };
            match idx.method {
                IndexMethodKind::Hash => remove_hash(&idx.name, &mut cached_schema),
                IndexMethodKind::BTree => {
                    self.sorted.with_index_mut(collection, col, |sorted_index| {
                        for entity in entities() {
                            if let Some(value) = entity_col_value(entity, col, &mut cached_schema) {
                                SortedIndexManager::delete_from_index(
                                    sorted_index,
                                    value,
                                    entity.id,
                                );
                            }
                        }
                    });
                    let mut name_buf = [0u8; 128];
                    let pocket = hash_pocket_name_cow(&idx.name, &mut name_buf);
                    remove_hash(&pocket, &mut cached_schema);
                }
                IndexMethodKind::Cron => {
                    for entity in entities() {
                        if let Some(value) = entity_col_value(entity, col, &mut cached_schema) {
                            self.update_cron_postings(idx, entity.id, value, false)?;
                        }
                    }
                }
                IndexMethodKind::Bitmap => {
                    for entity in entities() {
                        if entity_col_value(entity, col, &mut cached_schema).is_some() {
                            let _ = self.bitmap.remove(collection, col, entity.id);
                        }
                    }
                }
                IndexMethodKind::H3 { resolution } => {
                    self.sorted.with_index_mut(collection, col, |sorted_index| {
                        for entity in entities() {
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
    fn direct_delete_indexes<'a>(
        &self,
        collection: &str,
        registry: &'a HashMap<(String, String), RegisteredIndex>,
    ) -> Option<Vec<&'a RegisteredIndex>> {
        if self.uuid_columns.read().contains_key(collection)
            || self.is_document_collection(collection)
        {
            return None;
        }
        let relevant: Vec<&RegisteredIndex> = registry
            .values()
            .filter(|idx| idx.collection == collection)
            .collect();
        if relevant
            .iter()
            .any(|idx| self.index_is_paged(idx) || !direct_batch_delete_supported(idx))
        {
            return None;
        }
        Some(relevant)
    }
    pub fn index_entity_delete_batch(
        &self,
        collection: &str,
        entities: &[UnifiedEntity],
    ) -> Result<(), String> {
        if entities.is_empty() {
            return Ok(());
        }
        let registry = self.registry.read();
        if let Some(relevant) = self.direct_delete_indexes(collection, &registry) {
            return if relevant.is_empty() {
                Ok(())
            } else {
                self.delete_direct_entities(collection, &relevant, entities.len(), || {
                    entities.iter()
                })
            };
        }
        drop(registry);
        for entity in entities {
            let fields = crate::application::ports::entity_row_fields_snapshot(entity);
            self.index_entity_delete_with_logical_id(
                collection,
                entity.id,
                entity.logical_id(),
                &fields,
            )?;
        }
        Ok(())
    }
    pub fn index_entity_delete_from_manager(
        &self,
        collection: &str,
        manager: &crate::storage::SegmentManager,
        ids: &[EntityId],
    ) -> Result<(), String> {
        if ids.is_empty() {
            return Ok(());
        }
        let registry = self.registry.read();
        if let Some(relevant) = self.direct_delete_indexes(collection, &registry) {
            if relevant.is_empty() {
                return Ok(());
            }
            let mut all_in_growing = false;
            manager
                .with_growing_read(|growing| {
                    if !ids.iter().all(|&id| growing.get_ref(id).is_some()) {
                        return Ok(());
                    }
                    all_in_growing = true;
                    self.delete_direct_entities(collection, &relevant, ids.len(), || {
                        ids.iter().filter_map(|&id| growing.get_ref(id))
                    })
                })
                .unwrap_or(Ok(()))?;
            if all_in_growing {
                return Ok(());
            }
        }
        drop(registry);
        let entities: Vec<UnifiedEntity> = ids.iter().filter_map(|&id| manager.get(id)).collect();
        self.index_entity_delete_batch(collection, &entities)
    }
    pub fn index_entity_insert(
        &self,
        collection: &str,
        entity_id: EntityId,
        fields: &[(String, Value)],
    ) -> Result<(), String> {
        let fields = self.bound_fields(collection, fields);
        self.paged_btree_overlay_insert(collection, entity_id, fields.as_ref())?;
        self.mutate_column_entries(collection, entity_id, fields.as_ref(), true)
    }
    fn mutate_hash_slice(
        &self,
        collection: &str,
        name: &str,
        key: &[u8],
        entity_id: EntityId,
        insert: bool,
    ) -> Result<(), String> {
        if insert {
            self.hash
                .insert_slice(collection, name, key, entity_id)
                .map_err(|err| err.to_string())
        } else {
            let _ = self.hash.remove(collection, name, key, entity_id);
            Ok(())
        }
    }
    fn mutate_column_entries(
        &self,
        collection: &str,
        entity_id: EntityId,
        fields: &[(String, Value)],
        insert: bool,
    ) -> Result<(), String> {
        self.mutate_column_entries_inner(collection, entity_id, fields, insert, true)
    }
    fn mutate_column_entries_inner(
        &self,
        collection: &str,
        entity_id: EntityId,
        fields: &[(String, Value)],
        insert: bool,
        include_partial: bool,
    ) -> Result<(), String> {
        if include_partial {
            if insert {
                self.hash
                    .paged_overlay_insert(collection, entity_id, fields);
            } else {
                self.hash
                    .paged_overlay_delete(collection, entity_id, fields);
                self.hash.note_paged_retired(collection, entity_id);
            }
        }
        let is_document = self.is_document_collection(collection);
        let registry = self.registry.read();
        for idx in registry
            .values()
            .filter(|idx| idx.collection == collection && !self.index_is_paged(idx))
        {
            let lifecycle = self.lifecycle_for_registered(&idx.collection, &idx.name);
            if insert && !lifecycle.accepts_inserts() {
                continue;
            }
            if !insert && !lifecycle.accepts_deletes() {
                continue;
            }
            if idx.is_partial() && !include_partial {
                continue;
            }
            if idx.is_partial() && !idx.matches_fields(fields, is_document, entity_id) {
                continue;
            }
            self.mutate_single_resident_index(
                collection,
                idx,
                entity_id,
                fields,
                insert,
                is_document,
            )?;
        }
        Ok(())
    }
    /// Idempotently backfills a single entity into `index_name` during online schema change
    /// (`WriteOnly` / `Backfill` / `Public`).
    ///
    /// Returns `Ok(true)` if the entity was newly inserted, `Ok(false)` if it was already
    /// indexed (e.g., by a concurrent live write) or excluded by a partial predicate / NULL
    /// key, and `Err(IndexBackfillError::DuplicateUniqueKey)` if a different entity already
    /// holds the same unique key.
    pub fn backfill_index_entity_values(
        &self,
        collection: &str,
        index_name: &str,
        entity_id: EntityId,
        fields: &[(String, Value)],
    ) -> Result<bool, IndexBackfillError> {
        let (idx, lifecycle) = {
            let registry = self.registry.read();
            let key = (collection.to_owned(), index_name.to_owned());
            let Some(idx) = registry.get(&key).cloned() else {
                return Err(IndexBackfillError::IndexNotFound {
                    collection: collection.to_owned(),
                    index_name: index_name.to_owned(),
                });
            };
            let lifecycle = self.lifecycle_for_registered(&idx.collection, &idx.name);
            (idx, lifecycle)
        };
        if !lifecycle.accepts_inserts() {
            return Err(IndexBackfillError::InvalidLifecycle {
                collection: collection.to_owned(),
                index_name: index_name.to_owned(),
                lifecycle,
            });
        }
        let fields = self.bound_fields(collection, fields);
        let fields = fields.as_ref();
        let is_document = self.is_document_collection(collection);
        if idx.is_partial() && !idx.matches_fields(fields, is_document, entity_id) {
            return Ok(false);
        }
        if idx.unique && matches!(idx.method, IndexMethodKind::Hash | IndexMethodKind::BTree) {
            if let Some(unique_key) = idx.unique_key_for_fields(fields, is_document, entity_id) {
                let pocket = idx.hash_lookup_name();
                let candidates = self
                    .hash_lookup(collection, &pocket, &unique_key)
                    .map_err(IndexBackfillError::Storage)?;
                if let Some(existing) = candidates.iter().copied().find(|&id| id != entity_id) {
                    return Err(IndexBackfillError::DuplicateUniqueKey {
                        collection: collection.to_owned(),
                        index_name: idx.name.clone(),
                        existing_entity_id: existing.raw(),
                        conflicting_entity_id: entity_id.raw(),
                    });
                }
            }
        }
        let mut inserted = false;
        let composite_btree = matches!(idx.method, IndexMethodKind::BTree) && idx.columns.len() > 1;
        if composite_btree {
            let sorted_inserted = if idx.is_partial() {
                self.sorted.partial_composite_insert_one_idempotent(
                    collection,
                    &idx.name,
                    &idx.columns,
                    entity_id,
                    fields,
                    is_document,
                )
            } else {
                self.sorted.composite_insert_one_idempotent(
                    collection,
                    &idx.columns,
                    entity_id,
                    fields,
                    is_document,
                )
            };
            inserted |= sorted_inserted;
        }
        if let Some(pocket) = idx.composite_key_pocket() {
            let key = if idx.unique {
                unique_index_key_for_entity(&idx.columns, fields, is_document, entity_id)
            } else {
                hash_index_key_for_entity(&idx.columns, fields, is_document, entity_id)
            };
            if let Some(key) = key {
                inserted |= self.insert_hash_slice_idempotent(
                    collection, &idx.name, &pocket, &key, entity_id, idx.unique,
                )?;
            }
            return Ok(inserted);
        }
        if composite_btree {
            return Ok(inserted);
        }
        let col = idx.columns.first().map(|s| s.as_str()).unwrap_or("");
        let Some(value) = index_field_value_for_entity(fields, col, is_document, entity_id) else {
            return Ok(false);
        };
        let mut stack = [0u8; 16];
        match idx.method {
            IndexMethodKind::Cron => {
                self.update_cron_postings(&idx, entity_id, value.as_ref(), true)
                    .map_err(IndexBackfillError::Storage)?;
                Ok(true)
            }
            IndexMethodKind::Hash => {
                if idx.unique && matches!(value.as_ref(), Value::Null) {
                    return Ok(false);
                }
                let key = value_to_bytes_cow(value.as_ref(), &mut stack);
                self.insert_hash_slice_idempotent(
                    collection, &idx.name, &idx.name, &key, entity_id, idx.unique,
                )
            }
            IndexMethodKind::Bitmap => {
                let key = value_to_bytes_cow(value.as_ref(), &mut stack);
                let already_present = self
                    .bitmap_lookup(collection, col, &key)
                    .map_err(IndexBackfillError::Storage)?
                    .contains(&entity_id);
                if already_present {
                    return Ok(false);
                }
                self.bitmap
                    .insert(collection, col, entity_id, &key)
                    .map_err(|err| IndexBackfillError::Storage(err.to_string()))?;
                Ok(true)
            }
            IndexMethodKind::BTree => {
                let key = value_to_bytes_cow(value.as_ref(), &mut stack);
                let mut name_buf = [0u8; 128];
                let pocket = hash_pocket_name_cow(&idx.name, &mut name_buf);
                let sorted_inserted = if idx.is_partial() {
                    self.sorted.partial_insert_one_idempotent(
                        collection,
                        &idx.name,
                        value.as_ref(),
                        entity_id,
                    )
                } else {
                    self.require_sorted(collection, col)
                        .map_err(IndexBackfillError::Storage)?;
                    self.sorted
                        .insert_one_idempotent(collection, col, value.as_ref(), entity_id)
                };
                let hash_inserted = self.insert_hash_slice_idempotent(
                    collection,
                    &idx.name,
                    &pocket,
                    &key,
                    entity_id,
                    idx.unique && !matches!(value.as_ref(), Value::Null),
                )?;
                Ok(sorted_inserted || hash_inserted)
            }
            IndexMethodKind::H3 { resolution } => {
                self.require_sorted(collection, col)
                    .map_err(IndexBackfillError::Storage)?;
                let Some(cell) = h3_cell_value(value.as_ref(), resolution) else {
                    return Ok(false);
                };
                Ok(self
                    .sorted
                    .insert_one_idempotent(collection, col, &cell, entity_id))
            }
        }
    }
    /// Idempotently backfills a batch of `(EntityId, fields)` rows into `index_name`,
    /// returning the count of rows newly inserted.
    pub fn backfill_index_entity_batch(
        &self,
        collection: &str,
        index_name: &str,
        rows: &[(EntityId, Vec<(String, Value)>)],
    ) -> Result<u64, IndexBackfillError> {
        let mut backfilled = 0u64;
        for (entity_id, fields) in rows {
            if self.backfill_index_entity_values(collection, index_name, *entity_id, fields)? {
                backfilled = backfilled.saturating_add(1);
            }
        }
        Ok(backfilled)
    }
    fn insert_hash_slice_idempotent(
        &self,
        collection: &str,
        index_name: &str,
        pocket: &str,
        key: &[u8],
        entity_id: EntityId,
        enforce_unique: bool,
    ) -> Result<bool, IndexBackfillError> {
        let existing = self
            .hash_lookup(collection, pocket, key)
            .map_err(IndexBackfillError::Storage)?;
        if enforce_unique {
            if let Some(other) = existing.iter().copied().find(|&id| id != entity_id) {
                return Err(IndexBackfillError::DuplicateUniqueKey {
                    collection: collection.to_owned(),
                    index_name: index_name.to_owned(),
                    existing_entity_id: other.raw(),
                    conflicting_entity_id: entity_id.raw(),
                });
            }
        }
        if existing.contains(&entity_id) {
            return Ok(false);
        }
        self.hash
            .insert_slice(collection, pocket, key, entity_id)
            .map_err(|err| IndexBackfillError::Storage(err.to_string()))?;
        Ok(true)
    }
    fn mutate_single_resident_index(
        &self,
        collection: &str,
        idx: &RegisteredIndex,
        entity_id: EntityId,
        fields: &[(String, Value)],
        insert: bool,
        is_document: bool,
    ) -> Result<(), String> {
        let composite_btree = matches!(idx.method, IndexMethodKind::BTree) && idx.columns.len() > 1;
        if composite_btree {
            if idx.is_partial() {
                if insert {
                    self.sorted.partial_composite_insert_one(
                        collection,
                        &idx.name,
                        &idx.columns,
                        entity_id,
                        fields,
                        is_document,
                    );
                } else {
                    self.sorted.partial_composite_delete_one(
                        collection,
                        &idx.name,
                        &idx.columns,
                        entity_id,
                        fields,
                        is_document,
                    );
                }
            } else if insert {
                self.sorted.composite_insert_one(
                    collection,
                    &idx.columns,
                    entity_id,
                    fields,
                    is_document,
                );
            } else {
                self.sorted.composite_entity_update_with_model(
                    collection,
                    &idx.columns,
                    entity_id,
                    fields,
                    &[],
                    is_document,
                );
            }
        }
        if let Some(pocket) = idx.composite_key_pocket() {
            if let Some(key) =
                hash_index_key_for_entity(&idx.columns, fields, is_document, entity_id)
            {
                self.mutate_hash_slice(collection, &pocket, &key, entity_id, insert)?;
            }
            return Ok(());
        }
        if composite_btree {
            return Ok(());
        }
        let col = idx.columns.first().map(|s| s.as_str()).unwrap_or("");
        let Some(value) = index_field_value_for_entity(fields, col, is_document, entity_id) else {
            return Ok(());
        };
        let mut stack = [0u8; 16];
        match idx.method {
            IndexMethodKind::Cron => {
                self.update_cron_postings(idx, entity_id, value.as_ref(), insert)?
            }
            IndexMethodKind::Hash => {
                if insert && idx.unique && matches!(value.as_ref(), Value::Null) {
                    return Ok(());
                }
                let key = value_to_bytes_cow(value.as_ref(), &mut stack);
                self.mutate_hash_slice(collection, &idx.name, &key, entity_id, insert)?;
            }
            IndexMethodKind::Bitmap => {
                if insert {
                    let key = value_to_bytes_cow(value.as_ref(), &mut stack);
                    self.bitmap
                        .insert(collection, col, entity_id, &key)
                        .map_err(|err| err.to_string())?;
                } else {
                    let _ = self.bitmap.remove(collection, col, entity_id);
                }
            }
            IndexMethodKind::BTree => {
                let key = value_to_bytes_cow(value.as_ref(), &mut stack);
                let mut name_buf = [0u8; 128];
                let pocket = hash_pocket_name_cow(&idx.name, &mut name_buf);
                if idx.is_partial() {
                    if insert {
                        self.sorted.partial_insert_one(
                            collection,
                            &idx.name,
                            value.as_ref(),
                            entity_id,
                        );
                    } else {
                        self.sorted.partial_delete_one(
                            collection,
                            &idx.name,
                            value.as_ref(),
                            entity_id,
                        );
                    }
                } else if insert {
                    self.require_sorted(collection, col)?;
                    self.sorted
                        .insert_one(collection, col, value.as_ref(), entity_id);
                } else {
                    self.sorted
                        .delete_one(collection, col, value.as_ref(), entity_id);
                }
                self.mutate_hash_slice(collection, &pocket, &key, entity_id, insert)?;
            }
            IndexMethodKind::H3 { resolution } => {
                if insert {
                    self.require_sorted(collection, col)?;
                }
                if let Some(cell) = h3_cell_value(value.as_ref(), resolution) {
                    if insert {
                        self.sorted.insert_one(collection, col, &cell, entity_id);
                    } else {
                        self.sorted.delete_one(collection, col, &cell, entity_id);
                    }
                }
            }
        }
        Ok(())
    }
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
        self.mutate_column_entries(collection, entity_id, fields, false)
    }
    #[allow(clippy::too_many_arguments)]
    fn replace_hash_posting(
        &self,
        collection: &str,
        index_name: &str,
        old_id: EntityId,
        new_id: EntityId,
        old_key: Option<&[u8]>,
        new_key: Option<&[u8]>,
        keep_old: bool,
    ) -> Result<(), String> {
        match (old_key, new_key) {
            (Some(ok), Some(nk)) if ok == nk => {
                if !self
                    .hash
                    .replace_entity_id(collection, index_name, ok, old_id, new_id)
                    .unwrap_or(false)
                {
                    self.hash
                        .insert_slice(collection, index_name, nk, new_id)
                        .map_err(|err| err.to_string())?;
                }
            }
            (ok, nk) => {
                if let Some(ok) = ok.filter(|_| !keep_old) {
                    let _ = self.hash.remove(collection, index_name, ok, old_id);
                }
                if let Some(nk) = nk {
                    self.hash
                        .insert_slice(collection, index_name, nk, new_id)
                        .map_err(|err| err.to_string())?;
                }
            }
        }
        Ok(())
    }
    fn require_sorted(&self, collection: &str, col: &str) -> Result<(), String> {
        crate::bail_if!(
            !self.sorted.has_index(collection, col),
            format!("sorted index for collection '{collection}' column '{col}' was not found")
        );
        Ok(())
    }
    #[allow(clippy::too_many_arguments)]
    fn replace_hash_val(
        &self,
        collection: &str,
        index_name: &str,
        old_id: EntityId,
        new_id: EntityId,
        old_val: Option<&Value>,
        new_val: Option<&Value>,
        skip_null: bool,
        keep_old: bool,
    ) -> Result<(), String> {
        let (mut s0, mut s1) = ([0u8; 16], [0u8; 16]);
        let old_k = old_val
            .filter(|v| !(skip_null && matches!(v, Value::Null)))
            .map(|v| value_to_bytes_cow(v, &mut s0));
        let new_k = new_val
            .filter(|v| !(skip_null && matches!(v, Value::Null)))
            .map(|v| value_to_bytes_cow(v, &mut s1));
        self.replace_hash_posting(
            collection,
            index_name,
            old_id,
            new_id,
            old_k.as_deref(),
            new_k.as_deref(),
            keep_old,
        )
    }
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
        self.paged_btree_overlay_insert(collection, new_id, new_fields)?;
        self.paged_btree_overlay_delete(collection, old_id, old_fields)?;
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
        for idx in registry
            .values()
            .filter(|idx| idx.collection == collection && !self.index_is_paged(idx))
        {
            let lifecycle = self.lifecycle_for_registered(&idx.collection, &idx.name);
            let accepts_inserts = lifecycle.accepts_inserts();
            let old_matches =
                lifecycle.accepts_deletes() && idx.matches_fields(old_fields, is_document, old_id);
            let new_matches =
                accepts_inserts && idx.matches_fields(new_fields, is_document, new_id);
            if !old_matches && !new_matches {
                continue;
            }
            let keep_old =
                keep_moved && old_matches && accepts_inserts && is_enforced_unique(collection, idx);
            let composite_btree =
                matches!(idx.method, IndexMethodKind::BTree) && idx.columns.len() > 1;
            if composite_btree {
                if idx.is_partial() {
                    if old_matches {
                        self.sorted.partial_composite_delete_one(
                            collection,
                            &idx.name,
                            &idx.columns,
                            old_id,
                            old_fields,
                            is_document,
                        );
                    }
                    if new_matches {
                        self.sorted.partial_composite_insert_one(
                            collection,
                            &idx.name,
                            &idx.columns,
                            new_id,
                            new_fields,
                            is_document,
                        );
                    }
                } else {
                    self.sorted.composite_entity_update_with_model(
                        collection,
                        &idx.columns,
                        old_id,
                        old_fields,
                        &[],
                        is_document,
                    );
                    if accepts_inserts {
                        self.sorted.composite_insert_one(
                            collection,
                            &idx.columns,
                            new_id,
                            new_fields,
                            is_document,
                        );
                    }
                }
            }
            if let Some(pocket) = idx.composite_key_pocket() {
                let old_k = old_matches
                    .then(|| {
                        hash_index_key_for_entity(&idx.columns, old_fields, is_document, old_id)
                    })
                    .flatten();
                let new_k = new_matches
                    .then(|| {
                        hash_index_key_for_entity(&idx.columns, new_fields, is_document, new_id)
                    })
                    .flatten();
                self.replace_hash_posting(
                    collection,
                    &pocket,
                    old_id,
                    new_id,
                    old_k.as_deref(),
                    new_k.as_deref(),
                    keep_old,
                )?;
                continue;
            }
            if composite_btree {
                continue;
            }
            let col = idx.columns.first().map(|s| s.as_str()).unwrap_or("");
            let old_val = old_matches
                .then(|| index_field_value_for_entity(old_fields, col, is_document, old_id))
                .flatten();
            let new_val = new_matches
                .then(|| index_field_value_for_entity(new_fields, col, is_document, new_id))
                .flatten();
            match idx.method {
                IndexMethodKind::Cron => {
                    if let Some(v) = old_val {
                        self.update_cron_postings(idx, old_id, &v, false)?;
                    }
                    if let Some(v) = new_val {
                        self.update_cron_postings(idx, new_id, &v, true)?;
                    }
                }
                IndexMethodKind::Hash => self.replace_hash_val(
                    collection,
                    &idx.name,
                    old_id,
                    new_id,
                    old_val.as_deref(),
                    new_val.as_deref(),
                    idx.unique,
                    keep_old,
                )?,
                IndexMethodKind::Bitmap => {
                    if old_val.is_some() {
                        let _ = self.bitmap.remove(collection, col, old_id);
                    }
                    if let Some(v) = new_val {
                        let mut stack = [0u8; 16];
                        let key = value_to_bytes_cow(&v, &mut stack);
                        self.bitmap
                            .insert(collection, col, new_id, &key)
                            .map_err(|err| err.to_string())?;
                    }
                }
                IndexMethodKind::BTree => {
                    if idx.is_partial() {
                        if let Some(v) = old_val.as_deref() {
                            self.sorted
                                .partial_delete_one(collection, &idx.name, v, old_id);
                        }
                        if let Some(v) = new_val.as_deref() {
                            self.sorted
                                .partial_insert_one(collection, &idx.name, v, new_id);
                        }
                    } else {
                        if let Some(v) = old_val.as_deref() {
                            self.sorted.delete_one(collection, col, v, old_id);
                        }
                        if let Some(v) = new_val.as_deref() {
                            self.require_sorted(collection, col)?;
                            self.sorted.insert_one(collection, col, v, new_id);
                        }
                    }
                    let mut name_buf = [0u8; 128];
                    let pocket = hash_pocket_name_cow(&idx.name, &mut name_buf);
                    self.replace_hash_val(
                        collection,
                        &pocket,
                        old_id,
                        new_id,
                        old_val.as_deref(),
                        new_val.as_deref(),
                        false,
                        keep_old,
                    )?;
                }
                IndexMethodKind::H3 { resolution } => {
                    if let Some(cell) = old_val
                        .as_deref()
                        .and_then(|v| h3_cell_value(v, resolution))
                    {
                        self.sorted.delete_one(collection, col, &cell, old_id);
                    }
                    if let Some(v) = new_val.as_deref() {
                        self.require_sorted(collection, col)?;
                        if let Some(cell) = h3_cell_value(v, resolution) {
                            self.sorted.insert_one(collection, col, &cell, new_id);
                        }
                    }
                }
            }
        }
        Ok(())
    }
    fn moved_unique_columns(
        &self,
        collection: &str,
        old_fields: &[(String, Value)],
        new_fields: &[(String, Value)],
    ) -> Vec<String> {
        let value = |fields: &[(String, Value)], column: &String| {
            fields.iter().rposition(|(name, _)| name == column)
        };
        let is_document = self.is_document_collection(collection);
        let mut moved = Vec::new();
        for index in self.registry.read().values() {
            if !is_enforced_unique(collection, index) {
                continue;
            }
            let same_cols = index
                .columns
                .iter()
                .chain(index.predicate_columns().iter())
                .all(
                    |column| match (value(old_fields, column), value(new_fields, column)) {
                        (Some(old), Some(new)) => old_fields[old].1 == new_fields[new].1,
                        (None, None) => true,
                        _ => false,
                    },
                );
            if same_cols {
                continue;
            }
            let old_key = index.unique_key_for_fields(old_fields, is_document, EntityId::new(0));
            let new_key = index.unique_key_for_fields(new_fields, is_document, EntityId::new(0));
            if old_key.is_some() && old_key != new_key {
                moved.extend(index.columns.iter().cloned());
                moved.extend(index.predicate_columns().iter().cloned());
            }
        }
        moved
    }
    pub(crate) fn forget_moved_keys(&self, old_ids: impl IntoIterator<Item = EntityId>) {
        for old_id in old_ids {
            let Some((collection, fields)) = self.take_moved_keys(old_id) else {
                continue;
            };
            let is_document = self.is_document_collection(&collection);
            self.hash.paged_overlay_delete(&collection, old_id, &fields);
            for index in self.unique_indexes(&collection) {
                if let Some(key) = index.unique_key_for_fields(&fields, is_document, old_id) {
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
    fn mutate_unmodified_secondary_version(
        &self,
        collection: &str,
        skip_index_name: &str,
        entity_id: EntityId,
        fields: &[(String, Value)],
        insert: bool,
    ) -> Result<(), String> {
        if fields.is_empty() {
            return Ok(());
        }
        if insert {
            self.paged_btree_overlay_insert(collection, entity_id, fields)?;
            self.hash
                .paged_overlay_insert(collection, entity_id, fields);
        } else {
            self.paged_btree_overlay_delete(collection, entity_id, fields)?;
            self.hash
                .paged_overlay_delete(collection, entity_id, fields);
            self.hash.note_paged_retired(collection, entity_id);
        }
        let is_document = self.is_document_collection(collection);
        let registry = self.registry.read();
        let (mut stack, mut name_buf) = ([0u8; 16], [0u8; 128]);
        for idx in registry.values() {
            if idx.collection != collection
                || idx.name == skip_index_name
                || idx.is_partial()
                || self.index_is_paged(idx)
                || idx.columns.len() != 1
            {
                continue;
            }
            let lifecycle = self.lifecycle_for_registered(&idx.collection, &idx.name);
            if (insert && !lifecycle.accepts_inserts()) || (!insert && !lifecycle.accepts_deletes())
            {
                continue;
            }
            let col = idx.columns[0].as_str();
            let Some(val) = index_field_value_for_entity(fields, col, is_document, entity_id)
            else {
                continue;
            };
            let hash_name = match idx.method {
                IndexMethodKind::Hash => Cow::Borrowed(idx.name.as_str()),
                IndexMethodKind::BTree => {
                    if insert {
                        if self.sorted.has_index(collection, col) {
                            self.sorted
                                .insert_one(collection, col, val.as_ref(), entity_id);
                        }
                    } else {
                        self.sorted
                            .delete_one(collection, col, val.as_ref(), entity_id);
                    }
                    hash_pocket_name_cow(&idx.name, &mut name_buf)
                }
                _ => continue,
            };
            let key = value_to_bytes_cow(val.as_ref(), &mut stack);
            self.mutate_hash_slice(collection, &hash_name, &key, entity_id, insert)?;
        }
        Ok(())
    }
    pub fn insert_unmodified_secondary_version(
        &self,
        collection: &str,
        skip_index_name: &str,
        new_id: EntityId,
        fields: &[(String, Value)],
    ) -> Result<(), String> {
        self.mutate_unmodified_secondary_version(collection, skip_index_name, new_id, fields, true)
    }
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
                let is_document = self.is_document_collection(collection);
                for index in self.unique_indexes(collection) {
                    let key = index.unique_key_for_fields(&old_fields, is_document, old_id);
                    let Some(key) = key.filter(|key| {
                        index
                            .unique_key_for_fields(&new_fields, is_document, new_id)
                            .as_ref()
                            == Some(key)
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
    pub fn remove_unmodified_secondary_version(
        &self,
        collection: &str,
        skip_index_name: &str,
        old_id: EntityId,
        fields: &[(String, Value)],
    ) -> Result<(), String> {
        self.mutate_unmodified_secondary_version(collection, skip_index_name, old_id, fields, false)
    }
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
        let indexed_cols = self.indexed_columns_set_with_parents(collection);
        if indexed_cols.is_empty() {
            return Ok(());
        }
        let is_document = self.is_document_collection(collection);
        // Handle all partial resident indexes on full `old_fields` and `new_fields`
        // (4-way truth table: F->F noop, F->T insert, T->F delete, T->T update if key changed).
        let partial_resident: Vec<RegisteredIndex> = self
            .registry
            .read()
            .values()
            .filter(|idx| {
                idx.collection == collection && idx.is_partial() && !self.index_is_paged(idx)
            })
            .cloned()
            .collect();
        for idx in &partial_resident {
            let lifecycle = self.lifecycle_for_registered(&idx.collection, &idx.name);
            let accepts_inserts = lifecycle.accepts_inserts();
            let old_matches = idx.matches_fields(old_fields, is_document, entity_id);
            let new_matches = idx.matches_fields(new_fields, is_document, entity_id);
            match (old_matches, new_matches) {
                (false, false) => {}
                (false, true) => {
                    if accepts_inserts {
                        self.mutate_single_resident_index(
                            collection,
                            idx,
                            entity_id,
                            new_fields,
                            true,
                            is_document,
                        )?;
                    }
                }
                (true, false) => {
                    self.mutate_single_resident_index(
                        collection,
                        idx,
                        entity_id,
                        old_fields,
                        false,
                        is_document,
                    )?;
                }
                (true, true) => {
                    let key_unchanged = idx.columns.iter().all(|col| {
                        index_field_value_for_entity(old_fields, col, is_document, entity_id)
                            == index_field_value_for_entity(new_fields, col, is_document, entity_id)
                    });
                    if !key_unchanged {
                        self.mutate_single_resident_index(
                            collection,
                            idx,
                            entity_id,
                            old_fields,
                            false,
                            is_document,
                        )?;
                        if accepts_inserts {
                            self.mutate_single_resident_index(
                                collection,
                                idx,
                                entity_id,
                                new_fields,
                                true,
                                is_document,
                            )?;
                        }
                    }
                }
            }
        }
        let composite_pockets: Vec<(RegisteredIndex, String)> = self
            .registry
            .read()
            .values()
            .filter(|idx| idx.collection == collection && !idx.is_partial())
            .filter_map(|idx| Some((idx.clone(), idx.composite_key_pocket()?.into_owned())))
            .collect();
        for (idx, pocket) in &composite_pockets {
            let accepts_inserts = self
                .lifecycle_for_registered(&idx.collection, &idx.name)
                .accepts_inserts();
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
            if accepts_inserts {
                if let Some(key) = new_key {
                    self.hash
                        .insert(collection, pocket, key, entity_id)
                        .map_err(|err| err.to_string())?;
                }
            }
        }
        let damage = crate::application::entity::row_damage_vector(old_fields, new_fields);
        let mutate = |col: &String, val: Value, insert: bool| {
            self.mutate_column_entries_inner(
                collection,
                entity_id,
                &[(col.clone(), val)],
                insert,
                false,
            )
        };
        for (col, old_value, new_value) in &damage.changed {
            if indexed_cols.contains(col) {
                mutate(col, old_value.clone(), false)?;
                mutate(col, new_value.clone(), true)?;
            }
        }
        for (col, old_value) in &damage.removed {
            if indexed_cols.contains(col) {
                mutate(col, old_value.clone(), false)?;
            }
        }
        for (col, new_value) in &damage.added {
            if indexed_cols.contains(col) {
                mutate(col, new_value.clone(), true)?;
            }
        }
        for col in &indexed_cols {
            if old_fields.iter().any(|(f, _)| f == col) || new_fields.iter().any(|(f, _)| f == col)
            {
                continue;
            }
            let old_value = index_field_value_for_entity(old_fields, col, is_document, entity_id);
            let new_value = index_field_value_for_entity(new_fields, col, is_document, entity_id);
            if old_value == new_value {
                continue;
            }
            if let Some(old) = old_value {
                mutate(col, old.into_owned(), false)?;
            }
            if let Some(new) = new_value {
                mutate(col, new.into_owned(), true)?;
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

#[cfg(all(feature = "server", not(target_family = "wasm")))]
impl IndexedWatermarkProvider for IndexStore {
    fn collection_indexed_lsn(&self, collection: &str) -> u64 {
        IndexStore::collection_indexed_lsn(self, collection)
    }
    fn collection_indexed_notify(&self, collection: &str) -> Arc<tokio::sync::Notify> {
        IndexStore::collection_indexed_notify(self, collection)
    }
}

impl IndexStore {
    pub fn resolve_index_field_value(
        &self,
        fields: &[(String, Value)],
        column: &str,
    ) -> Option<Value> {
        index_field_value(fields, column).map(Cow::into_owned)
    }
    pub fn augment_body_derived_index_fields(
        &self,
        fields: &[(String, Value)],
        indexed_cols: &HashSet<String>,
    ) -> Vec<(String, Value)> {
        augment_fields(fields, indexed_cols, |col| index_field_value(fields, col))
    }
    pub fn augment_body_derived_index_fields_for_entity(
        &self,
        collection: &str,
        entity_id: EntityId,
        fields: &[(String, Value)],
        indexed_cols: &HashSet<String>,
    ) -> Vec<(String, Value)> {
        let is_document = self.is_document_collection(collection);
        augment_fields(fields, indexed_cols, |col| {
            index_field_value_for_entity(fields, col, is_document, entity_id)
        })
    }
}

fn get_or_default_map<T: Clone + Default>(map: &RwLock<HashMap<String, T>>, key: &str) -> T {
    if let Some(value) = map.read().get(key) {
        return value.clone();
    }
    map.write().entry(key.to_string()).or_default().clone()
}

fn augment_fields<'a>(
    fields: &'a [(String, Value)],
    indexed_cols: &HashSet<String>,
    mut resolve: impl FnMut(&str) -> Option<Cow<'a, Value>>,
) -> Vec<(String, Value)> {
    let mut out = fields.to_vec();
    for col in indexed_cols {
        if !out.iter().any(|(existing, _)| existing == col) {
            if let Some(value) = resolve(col) {
                out.push((col.clone(), value.into_owned()));
            }
        }
    }
    out
}

fn swap_collection_entries<K: Eq + std::hash::Hash, V>(
    dst: &mut HashMap<(String, K), V>,
    src: HashMap<(String, K), V>,
    collection: &str,
) {
    dst.retain(|(table, _), _| table != collection);
    dst.extend(src);
}

fn check_backfill_row_bytes(entity: &UnifiedEntity, read_bytes_max: usize) -> RedDBResult<()> {
    let required_bytes = crate::storage::unified::memory_size::entity_bytes(entity);
    crate::bail_if!(
        required_bytes > read_bytes_max,
        InvalidOperation,
        "index backfill row needs {required_bytes} bytes; workspace row limit is {read_bytes_max}"
    );
    Ok(())
}

struct DirectBackfill<'a> {
    manager: &'a crate::storage::unified::SegmentManager,
    read_bytes_max: usize,
    check_row_bytes: bool,
    schema: Option<&'a Arc<Vec<String>>>,
    uuids: Option<&'a [String]>,
}

impl<'a> DirectBackfill<'a> {
    fn slot(&self, col: &str) -> Option<usize> {
        self.schema.and_then(|s| s.iter().position(|c| c == col))
    }
    fn get<'r>(
        &self,
        row: &'r crate::storage::RowData,
        col: &str,
        slot: Option<usize>,
    ) -> Option<Cow<'r, Value>> {
        let raw = resolve_direct_row_field(row, self.schema, col, slot)?;
        Some(
            self.uuids
                .and_then(|names| legacy_index_uuid(names, col, raw))
                .map_or(Cow::Borrowed(raw), Cow::Owned),
        )
    }
    #[allow(clippy::too_many_arguments)]
    fn fill_hash(
        &self,
        hash: &HashIndexManager,
        collection: &str,
        hash_name: &str,
        expected_rows: usize,
        col: &str,
        slot: Option<usize>,
        skip_null: bool,
        mut on_val: impl FnMut(&Value, EntityId),
    ) -> RedDBResult<()> {
        let (mut failure, mut stack) = (None, [0u8; 16]);
        hash.with_index_mut(collection, hash_name, |hash_idx| {
            hash_idx.reserve(expected_rows);
            failure = self
                .scan(|e, row| {
                    let Some(v) = self.get(row, col, slot) else {
                        return Ok(());
                    };
                    if skip_null && matches!(v.as_ref(), Value::Null) {
                        return Ok(());
                    }
                    on_val(v.as_ref(), e.id);
                    let key = value_to_bytes_cow(v.as_ref(), &mut stack);
                    hash_idx
                        .insert_slice(&key, e.id)
                        .map_err(RedDBError::internal)
                })
                .err();
            Ok(())
        })
        .map_err(RedDBError::internal)?;
        failure.map_or(Ok(()), Err)
    }
    fn scan(
        &self,
        mut on_row: impl FnMut(&UnifiedEntity, &crate::storage::RowData) -> RedDBResult<()>,
    ) -> RedDBResult<()> {
        let mut failure: Option<RedDBError> = None;
        self.manager
            .try_for_each_entity(self.read_bytes_max, |entity| {
                if !matches!(entity.kind, EntityKind::TableRow { .. }) {
                    return true;
                }
                if self.check_row_bytes {
                    if let Err(err) = check_backfill_row_bytes(entity, self.read_bytes_max) {
                        failure = Some(err);
                        return false;
                    }
                }
                let EntityData::Row(row) = &entity.data else {
                    return true;
                };
                if let Err(err) = on_row(entity, row) {
                    failure = Some(err);
                    return false;
                }
                true
            })?;
        failure.map_or(Ok(()), Err)
    }
}

fn direct_batch_delete_supported(idx: &RegisteredIndex) -> bool {
    if idx.is_partial() {
        return false;
    }
    let composite_btree = matches!(idx.method, IndexMethodKind::BTree) && idx.columns.len() > 1;
    let has_composite_pocket = idx.composite_key_pocket().is_some();
    let single_col = idx.columns.first().map(|s| s.as_str()).unwrap_or("");
    let supported_2col = composite_btree
        && !has_composite_pocket
        && idx.columns.len() == 2
        && idx.columns.iter().all(|c| !c.contains('.'));
    !((composite_btree && !supported_2col) || has_composite_pocket || single_col.contains('.'))
}

fn entity_col_value<'e>(
    entity: &'e UnifiedEntity,
    col: &str,
    cached_schema: &mut Option<(*const Vec<String>, Option<usize>)>,
) -> Option<&'e Value> {
    let row = entity.data.as_row()?;
    if let Some(schema) = &row.schema {
        let ptr = Arc::as_ptr(schema);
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

pub(crate) fn index_fields_snapshot(entity: &UnifiedEntity) -> Vec<(String, Value)> {
    let EntityData::TimeSeries(point) = &entity.data else {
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

fn h3_cell_value(value: &Value, resolution: u8) -> Option<Value> {
    #[cfg(feature = "geo-h3")]
    {
        let (lat, lon) = crate::geo::recognize_geo_value(value)?;
        let cell = crate::geo::h3::lat_lng_to_cell(lat, lon, resolution);
        if cell == 0 {
            return None;
        }
        Some(Value::UnsignedInteger(cell))
    }
    #[cfg(not(feature = "geo-h3"))]
    {
        let _ = (value, resolution);
        None
    }
}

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

const INDEX_GROWTH_ENTRY_BYTES: u64 = 96;

fn estimate_index_entry_bytes(value: &Value) -> u64 {
    INDEX_GROWTH_ENTRY_BYTES.saturating_add(value_to_bytes_len(value))
}

fn estimate_single_col_index_growth(method: IndexMethodKind, value: &Value) -> u64 {
    let canonical_bytes = std::mem::size_of::<CanonicalKey>() as u64;
    match method {
        IndexMethodKind::Cron => CronIndex::growth(value),
        IndexMethodKind::H3 { .. } => INDEX_GROWTH_ENTRY_BYTES
            .saturating_add(canonical_bytes)
            .saturating_add(16),
        IndexMethodKind::Hash | IndexMethodKind::Bitmap => estimate_index_entry_bytes(value),
        IndexMethodKind::BTree => {
            let key_bytes = value_to_bytes_len(value);
            INDEX_GROWTH_ENTRY_BYTES
                .saturating_add(key_bytes)
                .saturating_add(INDEX_GROWTH_ENTRY_BYTES)
                .saturating_add(canonical_bytes)
                .saturating_add(key_bytes.max(16))
        }
    }
}

fn estimate_composite_index_growth<'a>(
    index: &RegisteredIndex,
    values: impl IntoIterator<Item = Option<&'a Value>>,
) -> u64 {
    let canonical_bytes = std::mem::size_of::<CanonicalKey>() as u64;
    let growth = values
        .into_iter()
        .try_fold(INDEX_GROWTH_ENTRY_BYTES, |acc, value| {
            let value = value?;
            Some(
                acc.saturating_add(canonical_bytes)
                    .saturating_add(value_to_bytes_len(value).max(16)),
            )
        })
        .unwrap_or(0);
    if matches!(index.method, IndexMethodKind::BTree) && index.unique {
        growth.saturating_mul(2)
    } else {
        growth
    }
}

fn estimate_registered_index_growth(index: &RegisteredIndex, fields: &[(String, Value)]) -> u64 {
    if matches!(index.method, IndexMethodKind::BTree | IndexMethodKind::Hash)
        && index.columns.len() > 1
    {
        return estimate_composite_index_growth(
            index,
            index.columns.iter().map(|column| {
                fields
                    .iter()
                    .find(|(name, _)| name == column)
                    .map(|(_, v)| v)
            }),
        );
    }
    let Some(column) = index.columns.first() else {
        return 0;
    };
    let Some(value) = index_field_value(fields, column) else {
        return 0;
    };
    estimate_single_col_index_growth(index.method, value.as_ref())
}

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

pub(crate) fn hash_index_key(columns: &[String], fields: &[(String, Value)]) -> Option<Vec<u8>> {
    hash_index_key_for_entity(columns, fields, false, EntityId::new(0))
}

pub(super) fn check_path_columns(columns: &[String]) -> Result<(), String> {
    crate::bail_if!(
        columns.len() > 1 && columns.iter().any(|column| column.contains('.')),
        "document path indexes currently support a single indexed column".to_string()
    );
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

pub(crate) fn bounded_hash_index_key(
    columns: &[String],
    fields: &[(String, Value)],
    bytes_max: usize,
) -> Result<Option<Vec<u8>>, StoreError> {
    bounded_hash_index_key_from(columns, bytes_max, |column| {
        index_field_value(fields, column)
    })
}

pub(crate) fn bounded_hash_index_key_from<'a>(
    columns: &[String],
    bytes_max: usize,
    mut value_for: impl FnMut(&str) -> Option<Cow<'a, Value>>,
) -> Result<Option<Vec<u8>>, StoreError> {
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
        crate::bail_if!(
            composite && component > u32::MAX as u64,
            StoreError::Serialization("HASH component exceeds its canonical length prefix".into(),)
        );
        bytes = bytes
            .saturating_add(component)
            .saturating_add(if composite { 4 } else { 0 });
        crate::bail_if!(
            bytes > bytes_max as u64,
            StoreError::ReadLimitExceeded {
                required_bytes: usize::try_from(bytes).unwrap_or(usize::MAX),
                limit_bytes: bytes_max,
            }
        );
        let component = value_to_bytes(value.as_ref());
        if composite {
            key.extend_from_slice(&(component.len() as u32).to_le_bytes());
        }
        key.extend_from_slice(&component);
    }
    Ok(Some(key))
}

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

pub(super) fn declared_uuid_columns(db: &RedDB, table: &str) -> std::sync::Arc<[String]> {
    db.collection_contract_arc(table)
        .iter()
        .filter(|c| c.declared_model == CollectionModel::TABLE)
        .flat_map(|c| &c.declared_columns)
        .filter(|c| {
            reddb_types::knowledge::resolve_type_name(&c.data_type)
                == Some(reddb_types::DataType::Uuid)
        })
        .map(|c| c.name.clone())
        .collect()
}

pub(super) fn legacy_index_uuid(names: &[String], column: &str, value: &Value) -> Option<Value> {
    let Value::Text(text) = value else {
        return None;
    };
    if !names.iter().any(|name| name == column) {
        return None;
    }
    reddb_types::coerce::coerce(text, reddb_types::DataType::Uuid, None).ok()
}

pub(crate) fn hash_pocket_name_cow<'a>(name: &str, stack: &'a mut [u8; 128]) -> Cow<'a, str> {
    const SUFFIX: &[u8] = b"_hash";
    let total = name.len() + SUFFIX.len();
    if total <= stack.len() {
        stack[..name.len()].copy_from_slice(name.as_bytes());
        stack[name.len()..total].copy_from_slice(SUFFIX);
        Cow::Borrowed(std::str::from_utf8(&stack[..total]).expect("valid utf8"))
    } else {
        Cow::Owned(format!("{name}_hash"))
    }
}

pub(crate) fn value_to_bytes_cow<'a>(value: &'a Value, stack: &'a mut [u8; 16]) -> Cow<'a, [u8]> {
    let bytes8 = match value {
        Value::Text(s) => return Cow::Borrowed(s.as_bytes()),
        Value::Uuid(bytes) => return Cow::Borrowed(bytes.as_slice()),
        Value::Boolean(b) => {
            stack[0] = *b as u8;
            return Cow::Borrowed(&stack[..1]);
        }
        Value::Integer(n) | Value::BigInt(n) => n.to_le_bytes(),
        Value::UnsignedInteger(n) => n.to_le_bytes(),
        Value::Float(n) => n.to_le_bytes(),
        _ => return Cow::Owned(format!("{value:?}").into_bytes()),
    };
    stack[..8].copy_from_slice(&bytes8);
    Cow::Borrowed(&stack[..8])
}

pub(crate) fn value_to_bytes(value: &Value) -> Vec<u8> {
    let mut stack = [0u8; 16];
    value_to_bytes_cow(value, &mut stack).into_owned()
}

#[cfg(test)]
mod tests {
    use super::*;
    use IndexMethodKind::*;
    fn id(n: u64) -> EntityId {
        EntityId::new(n)
    }
    fn int(n: i64) -> Value {
        Value::Integer(n)
    }
    fn txt(s: &str) -> Value {
        Value::text(s)
    }
    fn row(pairs: &[(&str, Value)]) -> Vec<(String, Value)> {
        pairs
            .iter()
            .map(|(k, v)| ((*k).into(), v.clone()))
            .collect()
    }
    fn cols(names: &[&str]) -> Vec<String> {
        names.iter().map(|s| (*s).into()).collect()
    }
    fn ids(values: &[EntityId]) -> Vec<u64> {
        values.iter().map(|e| e.raw()).collect()
    }
    fn ks(s: &str) -> CanonicalKey {
        value_to_sorted_key(&txt(s)).unwrap()
    }
    fn ki(n: i64) -> CanonicalKey {
        value_to_sorted_key(&int(n)).unwrap()
    }
    fn reg(s: &IndexStore, n: &str, c: &str, cs: &[&str], m: IndexMethodKind, u: bool) {
        s.register(RegisteredIndex {
            name: n.into(),
            collection: c.into(),
            columns: cols(cs),
            method: m,
            unique: u,
            predicate: None,
        });
    }
    fn add_idx(s: &IndexStore, n: &str, c: &str, cs: &[&str], m: IndexMethodKind, u: bool) {
        s.create_index(n, c, &cols(cs), m, u, &[]).unwrap();
        reg(s, n, c, cs, m, u);
    }
    fn email_store() -> IndexStore {
        let s = IndexStore::new();
        add_idx(&s, "idx_email", "users", &["email"], Hash, false);
        s
    }
    fn email_ids(s: &IndexStore, key: &[u8]) -> Vec<u64> {
        ids(&s.hash_lookup("users", "idx_email", key).unwrap())
    }
    #[test]
    fn hash_index_key_single_column_keeps_the_historical_encoding() {
        let c = cols(&["id"]);
        assert_eq!(
            hash_index_key(&c, &row(&[("id", int(7))])),
            Some(7i64.to_le_bytes().to_vec())
        );
        assert_eq!(hash_index_key(&c, &row(&[("name", txt("x"))])), None);
        assert!(hash_index_key(&c, &row(&[("id", Value::Null)])).is_some());
    }
    #[test]
    fn hash_index_key_composite_covers_every_column_and_cannot_collide() {
        let c = cols(&["a", "b"]);
        let key = |a, b| hash_index_key(&c, &row(&[("a", txt(a)), ("b", txt(b))])).unwrap();
        assert_ne!(key("x", "1"), key("x", "2"));
        assert_ne!(key("ab", "c"), key("a", "bc"));
        assert_eq!(key("x", "1"), key("x", "1"));
    }
    #[test]
    fn hash_index_key_composite_has_no_key_for_null_or_absent_columns() {
        let c = cols(&["a", "b"]);
        assert_eq!(
            hash_index_key(&c, &row(&[("a", txt("x")), ("b", Value::Null)])),
            None
        );
        assert_eq!(hash_index_key(&c, &row(&[("a", txt("x"))])), None);
    }
    #[test]
    fn unique_index_key_never_reserves_a_null_column() {
        let s = cols(&["id"]);
        assert_eq!(unique_index_key(&s, &row(&[("id", Value::Null)])), None);
        let id7 = row(&[("id", int(7))]);
        assert_eq!(unique_index_key(&s, &id7), hash_index_key(&s, &id7));
        let c = cols(&["a", "b"]);
        let full = row(&[("a", txt("x")), ("b", txt("1"))]);
        assert_eq!(unique_index_key(&c, &full), hash_index_key(&c, &full));
    }
    #[test]
    fn first_duplicate_unique_key_reports_the_colliding_pair_and_skips_nulls() {
        let s = cols(&["id"]);
        let rows = vec![
            (id(1), row(&[("id", Value::Null)])),
            (id(2), row(&[("id", Value::Null)])),
            (id(3), row(&[("id", int(5))])),
            (id(4), row(&[("id", int(6))])),
            (id(5), row(&[("id", int(5))])),
        ];
        assert_eq!(first_duplicate_unique_key(&s, &rows), Some((id(3), id(5))));
        assert_eq!(first_duplicate_unique_key(&s, &rows[..2]), None);
        let c = cols(&["a", "b"]);
        let tuples = vec![
            (id(1), row(&[("a", txt("x")), ("b", txt("1"))])),
            (id(2), row(&[("a", txt("x")), ("b", txt("2"))])),
        ];
        assert_eq!(first_duplicate_unique_key(&c, &tuples), None);
    }
    #[test]
    fn rebuilding_a_unique_btree_index_over_existing_duplicates_never_refuses() {
        for columns in [cols(&["id"]), cols(&["id", "grp"])] {
            let store = IndexStore::new();
            let f = row(&[("id", int(1)), ("grp", txt("g"))]);
            let rows = vec![(id(1), f.clone()), (id(2), f)];
            store
                .create_index("dup", "rows", &columns, BTree, true, &rows)
                .unwrap();
            let key = hash_index_key(&columns, &rows[0].1).unwrap();
            assert_eq!(
                store.hash_lookup("rows", "dup_hash", &key).unwrap().len(),
                2
            );
        }
    }
    #[test]
    fn composite_unique_btree_pocket_follows_insert_update_delete_and_drop() {
        let s = IndexStore::new();
        let c = cols(&["a", "b"]);
        add_idx(&s, "ab", "rows", &["a", "b"], BTree, true);
        let old = row(&[("a", txt("x")), ("b", txt("1"))]);
        let new = row(&[("a", txt("x")), ("b", txt("2"))]);
        let (ok, nk) = (
            hash_index_key(&c, &old).unwrap(),
            hash_index_key(&c, &new).unwrap(),
        );
        let lookup = |k: &[u8]| s.hash_lookup("rows", "ab_hash", k).unwrap();
        s.index_entity_insert("rows", id(7), &old).unwrap();
        assert_eq!(lookup(&ok), vec![id(7)]);
        s.index_entity_update("rows", id(7), &old, &new).unwrap();
        assert!(lookup(&ok).is_empty());
        assert_eq!(lookup(&nk), vec![id(7)]);
        s.index_entity_delete("rows", id(7), &new).unwrap();
        assert!(lookup(&nk).is_empty());
        assert!(s.drop_index("ab", "rows"));
        assert!(s.hash_lookup("rows", "ab_hash", &nk).is_err());
    }
    #[test]
    fn composite_hash_index_is_rekeyed_from_the_full_rows_on_update_and_delete() {
        let s = IndexStore::new();
        let c = cols(&["a", "b"]);
        add_idx(&s, "ab", "rows", &["a", "b"], Hash, false);
        let old = row(&[("a", txt("x")), ("b", txt("1"))]);
        let new = row(&[("a", txt("x")), ("b", txt("2"))]);
        let lookup = |f: &[(String, Value)]| {
            s.hash_lookup("rows", "ab", &hash_index_key(&c, f).unwrap())
                .unwrap()
        };
        s.index_entity_insert("rows", id(1), &old).unwrap();
        assert_eq!(lookup(&old), vec![id(1)]);
        s.index_entity_update("rows", id(1), &old, &new).unwrap();
        assert!(lookup(&old).is_empty());
        assert_eq!(lookup(&new), vec![id(1)]);
        s.index_entity_delete("rows", id(1), &new).unwrap();
        assert!(lookup(&new).is_empty());
    }
    #[test]
    fn row_index_single_insert_updates_each_composite_once() {
        let s = IndexStore::new();
        for (name, c) in [("first", ["a", "b"]), ("second", ["b", "a"])] {
            add_idx(&s, name, "rows", &c, BTree, false);
        }
        s.index_entity_insert("rows", id(1), &row(&[("a", int(10)), ("b", int(20))]))
            .unwrap();
        for index in s.list_indices("rows") {
            assert_eq!(s.entries_indexed(&index), Some(1));
        }
    }
    #[test]
    fn row_index_estimates_cover_resident_growth_for_single_and_batch_writes() {
        for batch_size in [1, 16] {
            for (method, c) in [
                (Hash, &["a"][..]),
                (Bitmap, &["a"]),
                (BTree, &["a"]),
                (BTree, &["a", "b"]),
                (H3 { resolution: 9 }, &["geo"]),
            ] {
                let s = IndexStore::new();
                for name in ["first", "second"] {
                    add_idx(&s, name, "rows", c, method, false);
                }
                let rows: Vec<_> = (1..=batch_size)
                    .map(|n| {
                        (
                            id(n),
                            row(&[
                                ("a", Value::text(format!("{n}-{}", "x".repeat(1024)))),
                                ("b", int(n as i64)),
                                ("geo", Value::GeoPoint(23_000_000, -46_000_000)),
                            ]),
                        )
                    })
                    .collect();
                let est =
                    s.estimate_insert_growth("rows", rows.iter().map(|(_, f)| f.as_slice()), false);
                let before = s.memory_bytes();
                if batch_size == 1 {
                    s.index_entity_insert("rows", rows[0].0, &rows[0].1)
                        .unwrap();
                } else {
                    s.index_entity_insert_batch("rows", &rows).unwrap();
                }
                let growth = s.memory_bytes() - before;
                assert!(growth > 0);
                assert!(est >= growth);
            }
        }
    }
    #[test]
    fn hash_lookup_selection_preserves_method_aware_index_discovery() {
        let s = IndexStore::new();
        for (c, m) in [
            ("hash", Hash),
            ("btree", BTree),
            ("bitmap", Bitmap),
            ("h3", H3 { resolution: 9 }),
        ] {
            add_idx(&s, "lookup", c, &["value"], m, false);
            assert_eq!(s.find_index_for_column(c, "value").unwrap().method, m);
            assert_eq!(
                s.find_hash_index_for_column(c, "value").is_some(),
                matches!(m, Hash | BTree)
            );
        }
        add_idx(&s, "other_hash", "bitmap", &["value"], Hash, false);
        assert_eq!(
            s.find_hash_index_for_column("bitmap", "value")
                .unwrap()
                .name,
            "other_hash"
        );
    }
    #[test]
    fn composite_unique_backfill_estimate_covers_sorted_and_hash_backing() {
        let s = IndexStore::new();
        add_idx(&s, "unique_tuple", "rows", &["a", "b"], BTree, true);
        let f = row(&[("a", txt(&"a".repeat(2048))), ("b", txt(&"b".repeat(2048)))]);
        let before = s.memory_bytes();
        let est = s.estimate_insert_growth("rows", std::iter::once(f.as_slice()), false);
        s.index_entity_insert("rows", id(1), &f).unwrap();
        assert!(est >= s.memory_bytes() - before);
    }
    #[test]
    fn row_index_auto_estimate_includes_header_and_stops_after_registration() {
        let s = IndexStore::new();
        let f = row(&[("id", int(1))]);
        let rows = std::iter::once(f.as_slice());
        assert_eq!(s.estimate_insert_growth("rows", rows.clone(), false), 0);
        let est = s.estimate_insert_growth("rows", rows.clone(), true);
        add_idx(&s, "idx_id", "rows", &["id"], Hash, false);
        s.index_entity_insert("rows", id(1), &f).unwrap();
        assert!(est >= s.memory_bytes());
        assert_eq!(
            s.estimate_insert_growth("rows", rows.clone(), true),
            s.estimate_insert_growth("rows", rows, false)
        );
        assert_eq!(
            s.estimate_insert_growth("rows", std::iter::once([].as_slice()), true),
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
            int(-7),
            Value::UnsignedInteger(u64::MAX),
            Value::Float(1.25),
            Value::Boolean(true),
            txt("ação\n\""),
            Value::Blob(vec![0, 127, 255]),
            Value::RowRef("rows".into(), 42),
            Value::Array(vec![txt("nested"), int(3)]),
        ] {
            assert_eq!(value_to_bytes_len(&v), value_to_bytes(&v).len() as u64);
        }
    }
    fn assert_memory_accounting(manager: &SortedIndexManager) {
        let single: usize = manager
            .indices
            .read()
            .values()
            .map(|idx| {
                std::mem::size_of::<SortedColumnIndex>()
                    + idx
                        .entries
                        .iter()
                        .map(|(k, v)| btree_entry_bytes(std::iter::once(k), v.len()))
                        .sum::<usize>()
            })
            .sum();
        let composite: usize = manager
            .composite
            .read()
            .values()
            .map(|idx| {
                let bytes = match &idx.entries {
                    CompositeEntries::Empty => 0,
                    CompositeEntries::PairScalar { map, .. } => map
                        .values()
                        .map(|v| {
                            PAIR_SCALAR_ENTRY_BYTES + v.len() * std::mem::size_of::<EntityId>()
                        })
                        .sum(),
                    CompositeEntries::Generic(map) => map
                        .iter()
                        .map(|(k, v)| btree_entry_bytes(k.iter(), v.len()))
                        .sum(),
                };
                std::mem::size_of::<SortedCompositeIndex>() + bytes
            })
            .sum();
        assert_eq!(manager.memory_bytes(), (single + composite) as u64);
    }
    #[test]
    fn memory_accounting_tracks_sorted_updates_deletes_and_rebuilds() {
        let m = SortedIndexManager::new();
        m.indices
            .write()
            .insert(("items".into(), "key".into()), SortedColumnIndex::new());
        let c = cols(&["key", "group"]);
        let mut entities = Vec::new();
        for n in 0..128 {
            let v = Value::text(format!("key-{}", n % 13));
            m.insert_one("items", "key", &v, id(n));
            m.insert_one("items", "key", &v, id(n));
            entities.push((id(n), row(&[("key", v), ("group", int(1))])));
            assert_memory_accounting(&m);
        }
        m.build_composite("items", &c, &entities);
        assert_memory_accounting(&m);
        for (eid, fields) in &entities {
            m.delete_one("items", "key", &fields[0].1, *eid);
            m.delete_one("items", "key", &fields[0].1, *eid);
            let updated = row(&[("key", txt("updated")), ("group", int(2))]);
            m.composite_entity_update("items", &c, *eid, fields, &updated);
            assert_memory_accounting(&m);
            m.composite_entity_update("items", &c, *eid, &updated, &[]);
            assert_memory_accounting(&m);
        }
        m.build_composite("items", &c, &entities);
        assert_memory_accounting(&m);
        m.composite.write().clear();
        m.indices.write().clear();
        assert_eq!(m.memory_bytes(), 0);
    }
    #[test]
    fn h3_cell_value_encodes_geopoint_to_unsigned_cell() {
        let paris = Value::GeoPoint(48_856_600, 2_352_200);
        let cell = h3_cell_value(&paris, 9).unwrap();
        match cell {
            Value::UnsignedInteger(n) => {
                assert_ne!(n, 0);
                assert_eq!(n, crate::geo::h3::lat_lng_to_cell(48.8566, 2.3522, 9));
            }
            other => panic!("{other:?}"),
        }
        assert_ne!(h3_cell_value(&paris, 12).unwrap(), cell);
    }
    #[test]
    fn h3_cell_value_rejects_non_geopoint() {
        assert!(h3_cell_value(&int(5), 9).is_none());
        assert!(h3_cell_value(&txt("48.8,2.3"), 9).is_none());
    }
    #[test]
    fn h3_cell_value_uses_shared_geo_recognition_for_json_objects() {
        let expected = Value::UnsignedInteger(crate::geo::h3::lat_lng_to_cell(48.8566, 2.3522, 9));
        for bytes in [
            &br#"{"latitude":48.8566,"longitude":2.3522}"#[..],
            &br#"{"type":"Point","coordinates":[2.3522,48.8566]}"#[..],
        ] {
            assert_eq!(
                h3_cell_value(&Value::Json(bytes.to_vec()), 9).unwrap(),
                expected
            );
        }
    }
    #[test]
    fn h3_cell_value_rejects_shared_geo_non_goals() {
        for bytes in [
            &br#"{"lat":"48.8566","lon":"2.3522"}"#[..],
            &br#"{"type":"Polygon","coordinates":[[2.3522,48.8566]]}"#[..],
            &br#"{"type":"Point","coordinates":[2.3522]}"#[..],
            &br#"{"type":"Point","coordinates":[2.3522,48.8566,0]}"#[..],
            &br#"{"lat":48.8566}"#[..],
            &br#"{"lat":91.0,"lon":2.3522}"#[..],
            &br#"{"type":"Point","coordinates":[2.3522,91.0]}"#[..],
        ] {
            assert_eq!(h3_cell_value(&Value::Json(bytes.to_vec()), 9), None);
        }
    }
    #[test]
    fn derive_h3_cell_entities_skips_missing_and_non_geo_rows() {
        let entities = vec![
            (
                id(1),
                row(&[("loc", Value::GeoPoint(48_856_600, 2_352_200))]),
            ),
            (id(2), row(&[("id", int(2))])),
            (id(3), row(&[("loc", int(0))])),
        ];
        let derived = derive_h3_cell_entities(&entities, "loc", 9);
        assert_eq!(derived.len(), 1);
        assert_eq!(derived[0].0, id(1));
        assert!(matches!(derived[0].1.first(), Some((c, Value::UnsignedInteger(_))) if c == "loc"));
    }
    #[test]
    fn test_sorted_key_supports_text_ranges() {
        let mut idx = SortedColumnIndex::new();
        for (i, s) in [(1, "alpha"), (2, "bravo"), (3, "charlie")] {
            idx.insert(ks(s), id(i));
        }
        assert_eq!(ids(&idx.greater_than(ks("alpha")).unwrap()), vec![2, 3]);
        assert_eq!(ids(&idx.less_equal(ks("alpha")).unwrap()), vec![1]);
        assert_eq!(
            ids(&idx.range(ks("bravo"), ks("charlie")).unwrap()),
            vec![2, 3]
        );
    }
    #[test]
    fn test_sorted_index_disables_range_lookup_when_mixed_families_are_present() {
        let m = SortedIndexManager::new();
        let rows = vec![
            (id(1), row(&[("score", int(10))])),
            (id(2), row(&[("score", Value::Float(10.5))])),
        ];
        m.build_index("numbers", "score", &rows);
        assert_eq!(m.range_lookup("numbers", "score", ki(0), ki(20)), None);
    }
    #[test]
    fn test_sorted_index_keeps_exact_in_lookup_when_mixed_families_are_present() {
        let m = SortedIndexManager::new();
        let rows = vec![
            (id(1), row(&[("mixed", int(10))])),
            (id(2), row(&[("mixed", txt("ten"))])),
        ];
        m.build_index("mixed_table", "mixed", &rows);
        let matched = m
            .in_lookup_limited("mixed_table", "mixed", &[ki(10)], 10)
            .unwrap();
        assert_eq!(ids(&matched), vec![1]);
    }
    #[test]
    fn test_index_entity_insert_errors_when_registered_hash_index_is_missing() {
        let s = IndexStore::new();
        reg(&s, "idx_email", "users", &["email"], Hash, false);
        let err = s
            .index_entity_insert("users", id(1), &row(&[("email", txt("a@b.com"))]))
            .unwrap_err();
        assert!(err.contains("idx_email"));
        assert!(err.contains("users"));
    }
    #[test]
    fn test_index_entity_insert_batch_maintains_composite_btree() {
        let s = IndexStore::new();
        let c = cols(&["city", "age"]);
        add_idx(&s, "idx_city_age", "users", &["city", "age"], BTree, false);
        let rows = vec![
            (id(1), row(&[("city", txt("NYC")), ("age", int(30))])),
            (id(2), row(&[("city", txt("LA")), ("age", int(30))])),
            (id(3), row(&[("city", txt("NYC")), ("age", int(40))])),
        ];
        s.index_entity_insert_batch("users", &rows).unwrap();
        let found = s
            .sorted
            .composite_prefix_range_lookup("users", &c, &[ks("NYC")], ki(20), ki(45), 10)
            .unwrap();
        assert_eq!(ids(&found), vec![1, 3]);
    }
    #[test]
    fn test_index_entity_delete_removes_row_from_hash_index() {
        let s = email_store();
        let f = row(&[("email", txt("a@b.com"))]);
        s.index_entity_insert("users", id(7), &f).unwrap();
        assert_eq!(email_ids(&s, b"a@b.com"), vec![7]);
        s.index_entity_delete("users", id(7), &f).unwrap();
        assert!(email_ids(&s, b"a@b.com").is_empty());
    }
    #[test]
    fn test_index_entity_delete_tolerates_missing_index() {
        let s = IndexStore::new();
        reg(&s, "idx_email", "users", &["email"], Hash, false);
        s.index_entity_delete("users", id(1), &row(&[("email", txt("a@b.com"))]))
            .unwrap();
    }
    #[test]
    fn test_index_entity_update_moves_row_to_new_key() {
        let s = email_store();
        let (old, new) = (
            row(&[("email", txt("old@x.com"))]),
            row(&[("email", txt("new@x.com"))]),
        );
        s.index_entity_insert("users", id(11), &old).unwrap();
        s.index_entity_update("users", id(11), &old, &new).unwrap();
        assert!(email_ids(&s, b"old@x.com").is_empty());
        assert_eq!(email_ids(&s, b"new@x.com"), vec![11]);
    }
    #[test]
    fn test_index_entity_update_skips_unchanged_columns() {
        let s = email_store();
        let same = row(&[("email", txt("a@b.com"))]);
        s.index_entity_insert("users", id(13), &same).unwrap();
        s.index_entity_update("users", id(13), &same, &same)
            .unwrap();
        assert_eq!(email_ids(&s, b"a@b.com"), vec![13]);
    }
    #[test]
    fn test_index_entity_update_indexes_newly_added_column() {
        let s = email_store();
        let new = row(&[("email", txt("fresh@x.com"))]);
        s.index_entity_update("users", id(17), &[], &new).unwrap();
        assert_eq!(email_ids(&s, b"fresh@x.com"), vec![17]);
    }
    #[test]
    fn test_index_entity_update_removes_dropped_column() {
        let s = email_store();
        let old = row(&[("email", txt("bye@x.com"))]);
        s.index_entity_insert("users", id(19), &old).unwrap();
        assert_eq!(email_ids(&s, b"bye@x.com"), vec![19]);
        s.index_entity_update("users", id(19), &old, &[]).unwrap();
        assert!(email_ids(&s, b"bye@x.com").is_empty());
    }
    #[test]
    fn test_index_entity_update_ignores_non_indexed_column_changes() {
        let s = email_store();
        s.index_entity_insert("users", id(23), &row(&[("email", txt("a@b.com"))]))
            .unwrap();
        let old = row(&[("email", txt("a@b.com")), ("age", int(30))]);
        let new = row(&[("email", txt("a@b.com")), ("age", int(31))]);
        s.index_entity_update("users", id(23), &old, &new).unwrap();
        assert_eq!(email_ids(&s, b"a@b.com"), vec![23]);
    }
}

#[cfg(test)]
mod checkpoint_gate_tests {
    use super::*;
    use std::sync::mpsc;
    use std::thread;
    const LONG: Duration = Duration::from_secs(5);
    const SHORT: Duration = Duration::from_millis(60);
    fn spawn_timed<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> (T, Duration) {
        thread::spawn(move || {
            let began = Instant::now();
            (f(), began.elapsed())
        })
        .join()
        .unwrap()
    }
    #[test]
    fn a_statement_that_arrives_during_a_checkpoint_waits_before_it_marks_its_table() {
        let index = Arc::new(IndexStore::new());
        let checkpoint = index.admit_checkpoint().unwrap();
        let (started_tx, started_rx) = mpsc::channel();
        let (marked_tx, marked_rx) = mpsc::channel();
        let other = Arc::clone(&index);
        let writer = thread::spawn(move || {
            started_tx.send(()).unwrap();
            let _guard = other.begin_indexed_mutation("t");
            marked_tx
                .send(other.indexed_mutation_active_for("t"))
                .unwrap();
        });
        started_rx.recv().unwrap();
        assert!(marked_rx.recv_timeout(Duration::from_millis(150)).is_err());
        assert!(!index.indexed_mutation_active_for("t"));
        drop(checkpoint);
        assert!(marked_rx.recv_timeout(LONG).unwrap());
        writer.join().unwrap();
        assert!(!index.indexed_mutation_active_for("t"));
    }
    #[test]
    fn an_insert_that_arrives_during_a_checkpoint_waits_before_it_opens_its_window() {
        let index = Arc::new(IndexStore::new());
        let checkpoint = index.admit_checkpoint().unwrap();
        let (opened_tx, opened_rx) = mpsc::channel();
        let other = Arc::clone(&index);
        let writer = thread::spawn(move || {
            let _guard = other.begin_insert_publication("t", 0);
            opened_tx.send(()).unwrap();
        });
        assert!(opened_rx.recv_timeout(Duration::from_millis(150)).is_err());
        assert!(index.await_insert_publications("t", None));
        drop(checkpoint);
        opened_rx.recv_timeout(LONG).unwrap();
        writer.join().unwrap();
    }
    #[test]
    fn a_checkpoint_lets_the_statements_inside_finish_and_gives_up_on_one_that_does_not() {
        let gate = Arc::new(CheckpointGate::default());
        let inside = gate.admit_mutation(LONG);
        let g = Arc::clone(&gate);
        let (admitted, waited) = spawn_timed(move || g.admit_checkpoint(SHORT).is_some());
        assert!(!admitted);
        assert!(waited >= SHORT);
        let g = Arc::clone(&gate);
        let (_, waited) = spawn_timed(move || drop(g.admit_mutation(LONG)));
        assert!(waited < Duration::from_secs(1));
        let g = Arc::clone(&gate);
        let checkpoint = thread::spawn(move || g.admit_checkpoint(LONG).is_some());
        thread::sleep(Duration::from_millis(30));
        drop(inside);
        assert!(checkpoint.join().unwrap());
    }
    #[test]
    fn a_checkpoint_that_holds_the_fence_does_not_wait_for_the_statements_inside() {
        let gate = Arc::new(CheckpointGate::default());
        let inside = gate.admit_mutation(LONG);
        let g = Arc::clone(&gate);
        let (admitted, waited) = thread::spawn(move || {
            let fence = publication_fence::PublicationFence::new();
            let _held = fence.lock();
            let began = Instant::now();
            (g.admit_checkpoint(LONG).is_some(), began.elapsed())
        })
        .join()
        .unwrap();
        assert!(!admitted);
        assert!(waited < Duration::from_secs(1));
        drop(inside);
    }
    #[test]
    fn a_statement_already_inside_and_the_checkpoint_itself_never_wait() {
        let gate = Arc::new(CheckpointGate::default());
        let outer = gate.admit_mutation(LONG);
        let g = Arc::clone(&gate);
        let (asked_tx, asked_rx) = mpsc::channel();
        let checkpoint = thread::spawn(move || {
            asked_tx.send(()).unwrap();
            let holds = g.admit_checkpoint(LONG).is_some();
            let began = Instant::now();
            drop(g.admit_mutation(LONG));
            (holds, began.elapsed())
        });
        asked_rx.recv().unwrap();
        thread::sleep(Duration::from_millis(30));
        let began = Instant::now();
        let nested = gate.admit_mutation(LONG);
        assert!(began.elapsed() < Duration::from_secs(1));
        let began = Instant::now();
        assert!(gate.admit_checkpoint(LONG).is_none());
        assert!(began.elapsed() < Duration::from_secs(1));
        drop((nested, outer));
        let (holds, waited) = checkpoint.join().unwrap();
        assert!(holds);
        assert!(waited < Duration::from_secs(1));
    }
    #[test]
    fn a_statement_goes_ahead_when_the_checkpoint_outlasts_its_wait() {
        let gate = Arc::new(CheckpointGate::default());
        let g = Arc::clone(&gate);
        let (holds_tx, holds_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel::<()>();
        let checkpoint = thread::spawn(move || {
            let _admission = g.admit_checkpoint(LONG).unwrap();
            holds_tx.send(()).unwrap();
            release_rx.recv().unwrap();
        });
        holds_rx.recv().unwrap();
        let began = Instant::now();
        let admission = gate.admit_mutation(SHORT);
        let waited = began.elapsed();
        assert!(waited >= SHORT && waited < Duration::from_secs(2));
        drop(admission);
        release_tx.send(()).unwrap();
        checkpoint.join().unwrap();
    }
}

#[cfg(test)]
mod skip_scan_tests {
    use super::*;
    fn ki(n: i64) -> CanonicalKey {
        value_to_sorted_key(&Value::Integer(n)).unwrap()
    }
    fn ks(s: &str) -> CanonicalKey {
        value_to_sorted_key(&Value::text(s)).unwrap()
    }
    fn eq_b(k: &CanonicalKey) -> (Bound<&CanonicalKey>, Bound<&CanonicalKey>) {
        (Included(k), Included(k))
    }
    fn run_skip(
        idx: &SortedCompositeIndex,
        fixed: &[CanonicalKey],
        skip: Option<(Bound<&CanonicalKey>, Bound<&CanonicalKey>)>,
        col: usize,
        seek: (Bound<&CanonicalKey>, Bound<&CanonicalKey>),
    ) -> Option<(Vec<EntityId>, SkipScanStats)> {
        idx.skip_scan(
            fixed,
            skip,
            col,
            seek,
            usize::MAX,
            DEFAULT_SKIP_SCAN_MAX_PREFIX_JUMPS,
        )
    }
    fn flds(pairs: &[(&str, Value)]) -> Vec<(String, Value)> {
        pairs
            .iter()
            .map(|(k, v)| ((*k).into(), v.clone()))
            .collect()
    }
    #[test]
    fn composite_skip_scan_pair_scalar_eq_and_range_visits_o_d_log_n() {
        let mut idx = SortedCompositeIndex::new();
        let cols = vec!["region_id".into(), "score".into()];
        let (mut next_id, mut e1337, mut erng, mut ebnd) =
            (1u64, Vec::new(), Vec::new(), Vec::new());
        for region in 0..8i64 {
            for score in 0..2500i64 {
                let eid = EntityId::new(next_id);
                next_id += 1;
                let f = flds(&[
                    ("region_id", Value::Integer(region)),
                    ("score", Value::Integer(score)),
                ]);
                idx.insert_fields(&cols, eid, &f);
                if score == 1337 {
                    e1337.push(eid);
                    if (2..=4).contains(&region) {
                        ebnd.push(eid);
                    }
                }
                if (100..=102).contains(&score) {
                    erng.push(eid);
                }
            }
        }
        assert_eq!(idx.len(), 20_000);
        let (k1337, k100, k102, r2, r4) = (ki(1337), ki(100), ki(102), ki(2), ki(4));
        let (ids, st) = run_skip(&idx, &[], None, 1, eq_b(&k1337)).unwrap();
        assert_eq!((ids, st.prefix_jumps, st.matched_ids), (e1337, 8, 8));
        assert!(st.keys_visited < 50);
        let (ids, st) = run_skip(&idx, &[], None, 1, (Included(&k100), Included(&k102))).unwrap();
        assert_eq!((ids, st.prefix_jumps, st.matched_ids), (erng, 8, 24));
        assert!(st.keys_visited < 64);
        let lead = Some((Included(&r2), Included(&r4)));
        let (ids, st) = run_skip(&idx, &[], lead, 1, eq_b(&k1337)).unwrap();
        assert_eq!((ids, st.prefix_jumps, st.matched_ids), (ebnd, 3, 3));
    }
    #[test]
    fn composite_skip_scan_generic_3col_intermediate_skip_and_null_leading() {
        let mut idx = SortedCompositeIndex::new();
        let cols = vec!["tenant".into(), "status".into(), "created_at".into()];
        let tenants = [Value::Null, Value::text("acme"), Value::text("beta")];
        let statuses = [Value::Null, Value::text("open"), Value::text("closed")];
        let (mut next_id, mut e50, mut eacme, mut elt3) =
            (1u64, Vec::new(), Vec::new(), Vec::new());
        for tenant in &tenants {
            for status in &statuses {
                let mut push = |created: Value| {
                    let eid = EntityId::new(next_id);
                    next_id += 1;
                    let f = flds(&[
                        ("tenant", tenant.clone()),
                        ("status", status.clone()),
                        ("created_at", created),
                    ]);
                    idx.insert_fields(&cols, eid, &f);
                    eid
                };
                push(Value::Null);
                for ts in 0..100i64 {
                    let eid = push(Value::Integer(ts));
                    if ts == 50 {
                        e50.push(eid);
                    }
                    if *tenant == Value::text("acme") && (10..=11).contains(&ts) {
                        eacme.push(eid);
                    }
                    if ts < 3 {
                        elt3.push(eid);
                    }
                }
            }
        }
        let check = |fixed: &[CanonicalKey],
                     seek: (Bound<&CanonicalKey>, Bound<&CanonicalKey>),
                     mut exp: Vec<EntityId>,
                     jumps: usize| {
            let (mut ids, st) = run_skip(&idx, fixed, None, 2, seek).unwrap();
            ids.sort_unstable();
            exp.sort_unstable();
            assert_eq!((ids, st.prefix_jumps), (exp, jumps));
        };
        let (k50, k10, k11, k3) = (ki(50), ki(10), ki(11), ki(3));
        check(&[], eq_b(&k50), e50, 9);
        check(&[ks("acme")], (Included(&k10), Included(&k11)), eacme, 3);
        check(&[], (Unbounded, Excluded(&k3)), elt3, 9);
    }
    #[test]
    fn composite_skip_scan_high_cardinality_guardrail_aborts_cleanly() {
        let mut idx = SortedCompositeIndex::new();
        let cols = vec!["uid".into(), "bucket".into()];
        for i in 0..2000u64 {
            let f = flds(&[
                ("uid", Value::text(format!("uuid-{i:06}"))),
                ("bucket", Value::Integer((i % 10) as i64)),
            ]);
            idx.insert_fields(&cols, EntityId::new(i + 1), &f);
        }
        assert!(run_skip(&idx, &[], None, 1, eq_b(&ki(5))).is_none());
        let cap = DEFAULT_SKIP_SCAN_MAX_PREFIX_JUMPS;
        assert!(!idx.skip_scan_is_viable(&[], None, 1, CanonicalKeyFamily::Integer, cap));
    }
    #[test]
    fn composite_skip_scan_mixed_family_fails_closed() {
        let mut idx = SortedCompositeIndex::new();
        let cols = vec!["tenant".into(), "val".into()];
        let f1 = flds(&[("tenant", Value::text("a")), ("val", Value::Integer(1))]);
        let f2 = flds(&[("tenant", Value::text("b")), ("val", Value::Float(1.0))]);
        idx.insert_fields(&cols, EntityId::new(1), &f1);
        idx.insert_fields(&cols, EntityId::new(2), &f2);
        assert!(run_skip(&idx, &[], None, 1, eq_b(&ki(1))).is_none());
    }
}

#[cfg(test)]
mod indexed_lsn_tests {
    use super::*;
    #[test]
    fn collection_indexed_lsn_is_monotonic_per_collection_and_propagates_on_replace() {
        let store = IndexStore::new();
        assert_eq!(store.collection_indexed_lsn("orders"), 0);
        assert_eq!(store.collection_indexed_lsn("users"), 0);
        store.record_collection_indexed_lsn("orders", 7);
        assert_eq!(store.collection_indexed_lsn("orders"), 7);
        assert_eq!(store.collection_indexed_lsn("users"), 0);
        store.record_collection_indexed_lsn("orders", 5);
        assert_eq!(store.collection_indexed_lsn("orders"), 7);
        let prepared = IndexStore::new();
        prepared.record_collection_indexed_lsn("orders", 14);
        store.replace_collection_from("orders", prepared);
        assert_eq!(store.collection_indexed_lsn("orders"), 14);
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
        updater.await.unwrap();
    }
}

#[cfg(test)]
mod online_index_lifecycle_tests {
    use super::*;

    fn row(pairs: &[(&str, Value)]) -> Vec<(String, Value)> {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), v.clone()))
            .collect()
    }

    fn cols(names: &[&str]) -> Vec<String> {
        names.iter().map(|s| (*s).to_owned()).collect()
    }

    fn create_and_register(
        store: &IndexStore,
        name: &str,
        collection: &str,
        columns: &[&str],
        method: IndexMethodKind,
        unique: bool,
        lifecycle: IndexLifecycleState,
    ) {
        let col_vec = cols(columns);
        store
            .create_index(name, collection, &col_vec, method, unique, &[])
            .expect("create empty index");
        store.register_with_lifecycle(
            RegisteredIndex {
                name: name.to_owned(),
                collection: collection.to_owned(),
                columns: col_vec,
                method,
                unique,
                predicate: None,
            },
            lifecycle,
        );
    }

    #[test]
    fn delete_only_hides_index_from_planners_skips_inserts_and_processes_deletes() {
        let store = IndexStore::new();
        create_and_register(
            &store,
            "idx_email",
            "users",
            &["email"],
            IndexMethodKind::Hash,
            true,
            IndexLifecycleState::Public,
        );
        // Seed one entry while Public, then transition to DeleteOnly (simulating drop or pre-existing key).
        let alice = row(&[("email", Value::text("alice@example.com"))]);
        store
            .index_entity_insert("users", EntityId::new(1), &alice)
            .expect("seed insert");
        assert!(store.set_index_lifecycle("users", "idx_email", IndexLifecycleState::DeleteOnly));
        assert_eq!(
            store.index_lifecycle("users", "idx_email"),
            Some(IndexLifecycleState::DeleteOnly)
        );
        // Hidden from query planners & unique admission in DeleteOnly.
        assert!(store.find_index_for_column("users", "email").is_none());
        assert!(store.find_hash_index_for_column("users", "email").is_none());
        assert!(!store.has_unique_index("users"));
        assert!(store.unique_indexes("users").is_empty());
        assert!(store.list_public_indices("users").is_empty());
        assert_eq!(store.list_indices("users").len(), 1);

        // Live inserts are skipped in DeleteOnly.
        let bob = row(&[("email", Value::text("bob@example.com"))]);
        store
            .index_entity_insert("users", EntityId::new(2), &bob)
            .expect("insert skipped in delete_only");
        store
            .index_entity_insert_batch("users", &[(EntityId::new(3), bob.clone())])
            .expect("batch insert skipped in delete_only");
        assert!(store
            .hash_lookup("users", "idx_email", b"bob@example.com")
            .expect("lookup")
            .is_empty());

        // Live deletes STILL remove existing entries in DeleteOnly.
        store
            .index_entity_delete("users", EntityId::new(1), &alice)
            .expect("delete in delete_only");
        assert!(store
            .hash_lookup("users", "idx_email", b"alice@example.com")
            .expect("lookup")
            .is_empty());

        // Backfill is rejected while in DeleteOnly.
        assert!(matches!(
            store.backfill_index_entity_values("users", "idx_email", EntityId::new(2), &bob),
            Err(IndexBackfillError::InvalidLifecycle {
                lifecycle: IndexLifecycleState::DeleteOnly,
                ..
            })
        ));
    }

    #[test]
    fn write_only_maintains_writes_and_unique_checks_while_hidden_from_planners() {
        let store = IndexStore::new();
        create_and_register(
            &store,
            "idx_code",
            "orders",
            &["code"],
            IndexMethodKind::BTree,
            true,
            IndexLifecycleState::WriteOnly,
        );
        assert!(store.find_index_for_column("orders", "code").is_none());
        assert!(store.find_hash_index_for_column("orders", "code").is_none());
        assert!(store.has_unique_index("orders"));
        assert!(store.touches_unique_index("orders", &["code".to_owned()]));

        // Live insert maintains both BTree and hash pocket while WriteOnly.
        let r1 = row(&[("code", Value::text("A-1"))]);
        store
            .index_entity_insert("orders", EntityId::new(10), &r1)
            .expect("write_only insert");
        assert_eq!(
            store
                .hash_lookup("orders", "idx_code_hash", b"A-1")
                .expect("pocket lookup"),
            vec![EntityId::new(10)]
        );

        // Transition to Public makes the index visible to planners.
        assert!(store.set_index_lifecycle("orders", "idx_code", IndexLifecycleState::Public));
        assert_eq!(
            store.index_lifecycle("orders", "idx_code"),
            Some(IndexLifecycleState::Public)
        );
        assert!(store.find_index_for_column("orders", "code").is_some());
        assert!(store.find_hash_index_for_column("orders", "code").is_some());
        assert_eq!(store.list_public_indices("orders").len(), 1);
        assert!(!store.set_index_lifecycle("orders", "missing", IndexLifecycleState::Public));
        assert_eq!(store.index_lifecycle("orders", "missing"), None);
    }

    #[test]
    fn idempotent_backfill_skips_same_entity_and_rejects_duplicate_unique_other_entity() {
        let store = IndexStore::new();
        create_and_register(
            &store,
            "idx_sku",
            "products",
            &["sku"],
            IndexMethodKind::BTree,
            true,
            IndexLifecycleState::WriteOnly,
        );

        // Concurrent live write already indexed entity 1 with sku="SKU-1".
        let row1 = row(&[("sku", Value::text("SKU-1"))]);
        store
            .index_entity_insert("products", EntityId::new(1), &row1)
            .expect("concurrent live write");

        // Backfilling the same entity 1 again is an idempotent no-op (no error, no duplicate BTree posting).
        let inserted = store
            .backfill_index_entity_values("products", "idx_sku", EntityId::new(1), &row1)
            .expect("idempotent backfill for same entity");
        assert!(!inserted);
        let btree_idx = store
            .list_indices("products")
            .into_iter()
            .next()
            .expect("registered index");
        assert_eq!(store.entries_indexed(&btree_idx), Some(1));

        // Backfilling a new entity 2 with a distinct key succeeds.
        let row2 = row(&[("sku", Value::text("SKU-2"))]);
        let null_row3 = row(&[("sku", Value::Null)]);
        let null_row4 = row(&[("sku", Value::Null)]);
        let count = store
            .backfill_index_entity_batch(
                "products",
                "idx_sku",
                &[
                    (EntityId::new(1), row1.clone()),
                    (EntityId::new(2), row2.clone()),
                    (EntityId::new(3), null_row3),
                    (EntityId::new(4), null_row4),
                ],
            )
            .expect("batch backfill");
        assert!(count >= 1);

        // Backfilling a DIFFERENT entity 99 with duplicate unique key "SKU-1" MUST fail!
        let err = store
            .backfill_index_entity_values("products", "idx_sku", EntityId::new(99), &row1)
            .expect_err("duplicate unique key on different entity must fail");
        assert_eq!(
            err,
            IndexBackfillError::DuplicateUniqueKey {
                collection: "products".to_owned(),
                index_name: "idx_sku".to_owned(),
                existing_entity_id: 1,
                conflicting_entity_id: 99,
            }
        );

        // Dropping the index cleans up lifecycle tracking cleanly.
        assert!(store.drop_index("idx_sku", "products"));
        assert_eq!(store.index_lifecycle("products", "idx_sku"), None);
    }

    #[test]
    fn from_schema_element_state_maps_every_f1_phase() {
        use reddb_topology::online_schema::SchemaElementState;
        assert_eq!(
            IndexLifecycleState::from_schema_element_state(SchemaElementState::Absent),
            None
        );
        assert_eq!(
            IndexLifecycleState::from_schema_element_state(SchemaElementState::DeleteOnly),
            Some(IndexLifecycleState::DeleteOnly)
        );
        assert_eq!(
            IndexLifecycleState::from_schema_element_state(SchemaElementState::WriteOnly),
            Some(IndexLifecycleState::WriteOnly)
        );
        assert_eq!(
            IndexLifecycleState::from_schema_element_state(SchemaElementState::Backfill),
            Some(IndexLifecycleState::WriteOnly)
        );
        assert_eq!(
            IndexLifecycleState::from_schema_element_state(SchemaElementState::Public),
            Some(IndexLifecycleState::Public)
        );
    }
}
