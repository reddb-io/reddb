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
        if let std::collections::btree_map::Entry::Vacant(ref entry) = entry {
            self.entry_memory_bytes += btree_entry_bytes(std::iter::once(entry.key()), 0);
        }
        self.entry_memory_bytes += std::mem::size_of::<EntityId>();
        entry.or_default().push(entity_id);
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

    pub fn range(&self, low: CanonicalKey, high: CanonicalKey) -> Option<Vec<EntityId>> {
        if !self.range_enabled(low.family()) || low.family() != high.family() {
            return None;
        }
        if low > high {
            return Some(Vec::new());
        }
        Some(self.collect_range(low..=high))
    }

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

    pub fn memory_bytes(&self) -> usize {
        std::mem::size_of::<Self>() + self.entry_memory_bytes
    }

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

    pub(crate) fn remove_pair_values(&mut self, v0: &Value, v1: &Value, entity_id: EntityId) {
        let CanonicalizedValue::Exact(k0) = classify_sorted_value(v0) else {
            return;
        };
        let CanonicalizedValue::Exact(k1) = classify_sorted_value(v1) else {
            return;
        };
        self.remove_key(&CompositeKey::Pair([k0, k1]), entity_id);
    }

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
        match self.col_non_null_families.get(col_idx).copied().flatten() {
            None => true,
            Some(stored) => stored == target_family,
        }
    }
    #[inline]
    fn effective_skip_jump_limit(total_entries: usize, max_prefix_jumps: usize) -> usize {
        if total_entries >= 64 {
            max_prefix_jumps.min((total_entries / 2).max(16))
        } else {
            max_prefix_jumps
        }
    }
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
                if !fixed_prefix.is_empty() || seek_col != 1 {
                    return None;
                }
                if *f1 != target_family {
                    return None;
                }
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
                    match cur_a.checked_add(1) {
                        Some(after) if after <= skip_hi => next_a = after,
                        _ => break,
                    }
                }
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

    pub(crate) fn install_single_index(
        &self,
        collection: &str,
        column: &str,
        index: SortedColumnIndex,
    ) {
        write_unpoisoned(&self.indices).insert((collection.to_string(), column.to_string()), index);
    }

    pub(crate) fn install_composite_index(
        &self,
        collection: &str,
        columns: &[String],
        index: SortedCompositeIndex,
    ) {
        write_unpoisoned(&self.composite).insert((collection.to_string(), columns.to_vec()), index);
    }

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

    pub(crate) fn drop_single(&self, collection: &str, column: &str) {
        write_unpoisoned(&self.indices).remove(&(collection.to_string(), column.to_string()));
    }

    pub(crate) fn drop_composite(&self, collection: &str, columns: &[String]) {
        write_unpoisoned(&self.composite).remove(&(collection.to_string(), columns.to_vec()));
    }

    pub fn list_composite_columns(&self, collection: &str) -> Vec<Vec<String>> {
        let mut out: Vec<Vec<String>> = read_unpoisoned(&self.composite)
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

    fn composite_insert_one(
        &self,
        collection: &str,
        columns: &[String],
        entity_id: EntityId,
        fields: &[(String, Value)],
        is_document: bool,
    ) {
        let mut guard = self.composite.write();
        if let Some((_, index)) = guard
            .iter_mut()
            .find(|((name, indexed_columns), _)| name == collection && indexed_columns == columns)
        {
            index.insert_fields_with_model(columns, entity_id, fields, is_document);
        }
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
        let mut guard = write_unpoisoned(&self.composite);
        let Some(idx) = guard.get_mut(&(collection.to_string(), columns.to_vec())) else {
            return;
        };

        for (entity_id, fields) in rows {
            idx.insert_fields_with_model(columns, *entity_id, fields, is_document);
        }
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

    pub fn hash_lookup_name(&self) -> std::borrow::Cow<'_, str> {
        match self.method {
            IndexMethodKind::Hash => std::borrow::Cow::Borrowed(self.name.as_str()),
            IndexMethodKind::BTree => std::borrow::Cow::Owned(format!("{}_hash", self.name)),
            IndexMethodKind::Cron | IndexMethodKind::Bitmap | IndexMethodKind::H3 { .. } => {
                std::borrow::Cow::Borrowed(self.name.as_str())
            }
        }
    }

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

pub struct IndexStore {
    uuid_columns: RwLock<HashMap<String, std::sync::Arc<[String]>>>,
    document_collections: RwLock<HashSet<String>>,
    document_collections_count: AtomicUsize,
    pub hash: HashIndexManager,
    pub bitmap: BitmapIndexManager,
    cron: RwLock<HashMap<(String, String), CronIndex>>,
    pub sorted: SortedIndexManager,
    pub(super) paged_btrees: RwLock<PagedBtreeProviders>,
    pub(super) has_paged_btrees: std::sync::atomic::AtomicBool,
    pub(super) tree_copies: RwLock<()>,
    pub(super) registry: RwLock<HashMap<(String, String), RegisteredIndex>>,
    non_queryable_collections: RwLock<HashSet<String>>,
    incomplete_collections: Mutex<HashSet<String>>,
    non_queryable_count: AtomicUsize,
    lifecycle_transition: Mutex<()>,
    topology: RwLock<HashMap<String, super::lock_order::CollectionTopology>>,
    indexed_mutations_active: AtomicUsize,
    indexed_mutation_generation: AtomicU64,
    collection_mutations: RwLock<HashMap<String, std::sync::Arc<CollectionMutationState>>>,
    collection_indexed_watermarks:
        RwLock<HashMap<String, std::sync::Arc<CollectionIndexedWatermark>>>,
    checkpoint_gate: std::sync::Arc<CheckpointGate>,
    moved_keys: Mutex<HashMap<EntityId, (String, Vec<(String, Value)>)>>,
    moved_key_count: AtomicUsize,
    pub(super) unrepaired: parking_lot::RwLock<Vec<RegisteredIndex>>,
    #[cfg(test)]
    pub(super) before_build: parking_lot::Mutex<Option<std::sync::Arc<dyn Fn() + Send + Sync>>>,
    #[cfg(test)]
    pub(super) mutation_hook: parking_lot::Mutex<Option<MutationTestHook>>,
}

pub(crate) struct IndexedMutationGuard<'a>(
    &'a IndexStore,
    std::sync::Arc<CollectionMutationState>,
    Interval,
    MutationAdmission,
);

enum Interval {
    Mutation { listed: bool },
    Insert(u64),
    Update(u64),
}

const CHECKPOINT_ADMISSION_WAIT: std::time::Duration = std::time::Duration::from_millis(250);

const MUTATION_ADMISSION_WAIT: std::time::Duration = std::time::Duration::from_secs(5);

thread_local! {
    static MUTATION_ADMISSIONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static HOLDS_CHECKPOINT_GATE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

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

pub(crate) struct MutationAdmission {
    gate: std::sync::Arc<CheckpointGate>,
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

const INSERT_PUBLICATION_WAIT: std::time::Duration = std::time::Duration::from_millis(25);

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
    unlisted_active: AtomicUsize,
    unlisted_generation: AtomicU64,
    inserting: Publications,
    updating: Publications,
}

#[derive(Default)]
struct Publications {
    count: std::sync::atomic::AtomicU32,
    open: parking_lot::Mutex<Vec<u64>>,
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
            .map_or(0, |watermark| watermark.indexed_lsn.load(Ordering::Acquire))
    }

    pub fn collection_indexed_notify(
        &self,
        collection: &str,
    ) -> std::sync::Arc<tokio::sync::Notify> {
        std::sync::Arc::clone(&self.collection_indexed_watermark(collection).notify)
    }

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
        snapshot: Option<&crate::storage::transaction::snapshot::Snapshot>,
    ) -> bool {
        let Some(state) = self.collection_mutations.read().get(collection).cloned() else {
            return true;
        };
        state.inserting.await_visible(snapshot)
    }

    pub(crate) fn await_update_publications(
        &self,
        collection: &str,
        snapshot: &crate::storage::transaction::snapshot::Snapshot,
    ) -> bool {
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
                        unique: false,
                    })
                    .map_err(|e| e.to_string())?;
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
                let cell_entities = derive_h3_cell_entities(entities, col, resolution);
                let count = self.sorted.build_index(collection, col, &cell_entities);
                Ok(count)
            }
            IndexMethodKind::BTree => {
                if columns.len() > 1 {
                    let count = self.sorted.build_composite_with_model(
                        collection,
                        columns,
                        entities,
                        is_document,
                    );
                    if unique {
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
                let derived_entities = derive_index_entities_for_column(entities, col, is_document);
                let count = self.sorted.build_index(collection, col, &derived_entities);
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

    pub fn register(&self, info: RegisteredIndex) {
        let mut registry = write_unpoisoned(&self.registry);
        registry.insert((info.collection.clone(), info.name.clone()), info);
    }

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
        self.registry
            .read()
            .values()
            .any(|idx| idx.is_cron_on(table, column))
    }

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

    pub fn list_indices(&self, collection: &str) -> Vec<RegisteredIndex> {
        let registry = read_unpoisoned(&self.registry);
        registry
            .values()
            .filter(|idx| idx.collection == collection)
            .cloned()
            .collect()
    }

    pub fn has_any_index_for_collection(&self, collection: &str) -> bool {
        if self.has_paged_btrees.load(Ordering::Acquire) || self.hash.has_paged_providers() {
            return true;
        }
        let registry = read_unpoisoned(&self.registry);
        registry.values().any(|idx| idx.collection == collection)
    }

    pub(crate) fn list_all_indices(&self) -> Vec<RegisteredIndex> {
        read_unpoisoned(&self.registry).values().cloned().collect()
    }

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

    pub(crate) fn forget_moved_keys(&self, old_ids: impl IntoIterator<Item = EntityId>) {
        for old_id in old_ids {
            let Some((collection, fields)) = self.take_moved_keys(old_id) else {
                continue;
            };
            self.hash.paged_overlay_delete(&collection, old_id, &fields);
            for index in self.unique_indexes(&collection) {
                if let Some(key) = unique_index_key(&index.columns, &fields) {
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
        for col in &indexed_cols {
            if old_fields.iter().any(|(f, _)| f == col) || new_fields.iter().any(|(f, _)| f == col)
            {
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

fn h3_cell_value(value: &Value, resolution: u8) -> Option<Value> {
    let (lat, lon) = crate::geo::recognize_geo_value(value)?;
    let cell = crate::geo::h3::lat_lng_to_cell(lat, lon, resolution);
    if cell == 0 {
        return None;
    }
    Some(Value::UnsignedInteger(cell))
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
        IndexMethodKind::H3 { .. } => INDEX_GROWTH_ENTRY_BYTES
            .saturating_add(canonical_bytes)
            .saturating_add(16),
        IndexMethodKind::Hash | IndexMethodKind::Bitmap => {
            estimate_index_entry_bytes(value.as_ref())
        }
        IndexMethodKind::BTree => {
            let key_bytes = value_to_bytes_len(value.as_ref());
            INDEX_GROWTH_ENTRY_BYTES
                .saturating_add(key_bytes)
                .saturating_add(INDEX_GROWTH_ENTRY_BYTES)
                .saturating_add(canonical_bytes)
                .saturating_add(key_bytes.max(16))
        }
    }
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
            (
                EntityId::new(2),
                vec![("id".to_string(), Value::Integer(2))],
            ),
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
        let store = IndexStore::new();
        provision_hash_index(&store);
        let id = EntityId::new(17);
        let old: Vec<(String, Value)> = vec![];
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
        let store = IndexStore::new();
        provision_hash_index(&store);
        let id = EntityId::new(19);
        let old = vec![("email".to_string(), Value::text("bye@x.com".to_string()))];
        let new: Vec<(String, Value)> = vec![];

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
        let store = IndexStore::new();
        provision_hash_index(&store);
        let id = EntityId::new(23);

        let insert = vec![("email".to_string(), Value::text("a@b.com".to_string()))];
        store.index_entity_insert("users", id, &insert).unwrap();
        let old = vec![
            ("email".to_string(), Value::text("a@b.com".to_string())),
            ("age".to_string(), Value::Integer(30)),
        ];
        let new = vec![
            ("email".to_string(), Value::text("a@b.com".to_string())),
            ("age".to_string(), Value::Integer(31)),
        ];
        store.index_entity_update("users", id, &old, &new).unwrap();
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
            let began = Instant::now();
            drop(other.admit_mutation(LONG));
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
        updater.await.expect("invariant: updater task completed");
    }
}
