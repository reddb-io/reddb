//! Owned resident index candidates and intersection workspaces.

use super::*;
use crate::storage::unified::hash_index::HashCandidates;
use crate::{RedDBError, RedDBResult};
use std::collections::HashSet;
use std::ops::Bound;

pub(crate) struct CandidateSet {
    ids: HashSet<u64>,
    _owner: Option<Box<dyn Send + Sync>>,
}

impl std::ops::Deref for CandidateSet {
    type Target = HashSet<u64>;
    fn deref(&self) -> &Self::Target {
        &self.ids
    }
}

/// Keep the full EntityId. The old u32 TID cast could alias unrelated rows.
pub(crate) struct CandidateBitmap {
    ids: roaring::RoaringTreemap,
    _owner: Option<Box<dyn Send + Sync>>,
}

impl CandidateBitmap {
    pub(crate) fn len(&self) -> u64 {
        self.ids.len()
    }
    pub(crate) fn is_empty(&self) -> bool {
        self.ids.is_empty()
    }
    pub(crate) fn intersect_with(&mut self, other: &Self) {
        self.ids &= &other.ids;
    }
    pub(crate) fn iter(&self) -> impl Iterator<Item = u64> + Clone + '_ {
        self.ids.iter()
    }
}

/// Minimum size ratio (`big.len() >= small.len() * 64`) before choosing
/// verified-sorted binary search over Roaring bitmaps (`selection/README.md` §3).
const SORTED_INTERSECT_MIN_RATIO: usize = 64;

/// Maximum deduplicated small-side cardinality eligible for the stack-only
/// 64-bucket unordered bitset intersection (`selection/README.md` §3).
const TINY_UNORDERED_MAX_LEN: usize = 64;

/// Maximum hash-bucket collision chain allowed in the 64-bucket unordered
/// bitset intersection before falling back to Roaring bitmaps.
const TINY_UNORDERED_MAX_CHAIN: u32 = 4;

#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum IntersectionStrategy {
    Empty,
    Single,
    SortedBinarySearch,
    TinyUnorderedBitset,
    RoaringBitmap,
    Hybrid,
}

#[inline]
fn tiny_intersect_bucket(raw_id: u64) -> usize {
    (raw_id.wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 58) as usize
}

/// Sort `candidates` ascending by `EntityId::raw()` and deduplicate in-place
/// with zero heap allocation.
fn sort_and_dedup_candidates(candidates: &mut HashCandidates) {
    let slice = candidates.as_mut_slice();
    if slice.len() <= 1 {
        return;
    }
    slice.sort_unstable_by_key(|id| id.raw());
    let mut write = 1usize;
    for read in 1..slice.len() {
        if slice[read] != slice[write - 1] {
            slice[write] = slice[read];
            write += 1;
        }
    }
    candidates.truncate(write);
}

/// Filter `candidates` in-place while preserving ascending sorted order.
fn retain_candidates_in_place<F>(candidates: &mut HashCandidates, mut keep: F)
where
    F: FnMut(usize, EntityId) -> bool,
{
    let slice = candidates.as_mut_slice();
    let mut write = 0usize;
    for read in 0..slice.len() {
        let id = slice[read];
        if keep(read, id) {
            slice[write] = id;
            write += 1;
        }
    }
    candidates.truncate(write);
}

#[inline]
fn is_sorted_by_raw(ids: &[EntityId]) -> bool {
    ids.windows(2).all(|pair| pair[0].raw() <= pair[1].raw())
}

/// Intersect a sorted, deduplicated small slice (`acc.len() <= 64`) against an
/// arbitrary (possibly unsorted) `other` slice using a stack-only 64-bucket
/// bitset directory (`512 B`, zero heap allocation).
///
/// Returns `true` when intersection completed in-place on `acc`, or `false`
/// when a collision chain exceeded `TINY_UNORDERED_MAX_CHAIN` (caller falls
/// back to Roaring bitmaps).
fn try_tiny_unordered_intersect(acc: &mut HashCandidates, other: &[EntityId]) -> bool {
    let len = acc.len();
    debug_assert!(len <= TINY_UNORDERED_MAX_LEN);
    if len == 0 {
        return true;
    }
    let mut dir = [0u64; 64];
    let mut pending = 0u64;
    for (i, id) in acc.iter().enumerate() {
        let bit = 1u64 << i;
        let word = &mut dir[tiny_intersect_bucket(id.raw())];
        *word |= bit;
        pending |= bit;
        if word.count_ones() > TINY_UNORDERED_MAX_CHAIN {
            return false;
        }
    }
    let acc_slice = &*acc;
    for id in other {
        let raw = id.raw();
        let mut hits = dir[tiny_intersect_bucket(raw)] & pending;
        while hits != 0 {
            let i = hits.trailing_zeros() as usize;
            if acc_slice[i].raw() == raw {
                pending &= !(1u64 << i);
                break;
            }
            hits &= hits - 1;
        }
        if pending == 0 {
            break;
        }
    }
    retain_candidates_in_place(acc, |i, _| ((pending >> i) & 1) == 0);
    true
}

fn read_error(error: impl std::fmt::Display) -> RedDBError {
    RedDBError::Internal(error.to_string())
}

fn size_overflow() -> RedDBError {
    read_error("index candidate allocation size overflow")
}

impl IndexStore {
    pub(crate) fn candidate_workspace(
        &self,
        bytes: usize,
    ) -> RedDBResult<Option<Box<dyn Send + Sync>>> {
        self.hash.sample_candidate_memory().map_err(read_error)?;
        self.hash
            .reserve_candidate_memory(bytes)
            .map_err(read_error)
    }

    /// The caller samples before acquiring index/storage locks. Counting and
    /// copying use the same immutable iterator while the postings are frozen.
    fn collect_candidates_from_sample<I>(&self, ids: I) -> RedDBResult<HashCandidates>
    where
        I: Iterator<Item = EntityId> + Clone,
    {
        let count = ids
            .clone()
            .try_fold(0usize, |n, _| n.checked_add(1).ok_or_else(size_overflow))?;
        if count == 0 {
            return Ok(Vec::new().into());
        }
        let bytes = count
            .checked_mul(std::mem::size_of::<EntityId>())
            .ok_or_else(size_overflow)?;
        let owner = self
            .hash
            .reserve_candidate_memory(bytes)
            .map_err(read_error)?;
        let mut result = Vec::new();
        result.try_reserve_exact(count).map_err(read_error)?;
        result.extend(ids);
        Ok(match owner {
            Some(owner) => HashCandidates::owned(result, owner),
            None => result.into(),
        })
    }

    pub(crate) fn collect_candidates<I>(&self, ids: I) -> RedDBResult<HashCandidates>
    where
        I: Iterator<Item = EntityId> + Clone,
    {
        self.hash.sample_candidate_memory().map_err(read_error)?;
        self.collect_candidates_from_sample(ids)
    }

    pub(crate) fn candidate_set<I>(&self, ids: I) -> RedDBResult<CandidateSet>
    where
        I: Iterator<Item = u64> + Clone,
    {
        let count = ids.clone().count();
        // std/hashbrown: power-of-two buckets, <=7/8 load, 8-byte value and
        // one control byte per bucket. Include rounding, control tail/alignment.
        let bytes = count
            .checked_mul(32)
            .and_then(|n| n.checked_add(64))
            .ok_or_else(size_overflow)?;
        let owner = self.candidate_workspace(bytes)?;
        let mut set = HashSet::new();
        set.try_reserve(count).map_err(read_error)?;
        set.extend(ids);
        Ok(CandidateSet {
            ids: set,
            _owner: owner,
        })
    }

    pub(crate) fn candidate_bitmap(&self, mut ids: HashCandidates) -> RedDBResult<CandidateBitmap> {
        ids.as_mut_slice().sort_unstable_by_key(|id| id.raw());
        let bytes = bitmap_workspace_bytes(&ids)?;
        let owner = self.candidate_workspace(bytes)?;
        let mut bitmap = roaring::RoaringTreemap::new();
        for id in ids.iter() {
            bitmap.insert(id.raw());
        }
        Ok(CandidateBitmap {
            ids: bitmap,
            _owner: owner,
        })
    }

    /// Intersect one or more admitted candidate lists, returning deduplicated
    /// `EntityId`s sorted ascending by `EntityId::raw()`.
    ///
    /// Selects the cheapest exact intersection algorithm per pair (`selection/README.md` §3):
    /// 1. Empty short-circuit if any input list is empty (zero sorting / allocation).
    /// 2. Verified-sorted binary search when `small.len() <= big.len() / 64`
    ///    and `big` is verified sorted on its owned slice.
    /// 3. Stack-only 64-bucket bitset (`512 B`, zero heap allocation) when
    ///    `small.len() <= 64` and every bucket collision chain is `<= 4`.
    /// 4. Admitted 64-bit `RoaringTreemap` fallback for comparable large lists
    ///    or forced collision chains, transparently switching back to paths 2/3
    ///    if the intermediate intersection shrinks into the tiny/skewed regime.
    pub(crate) fn intersect_candidates(
        &self,
        lists: Vec<HashCandidates>,
    ) -> RedDBResult<HashCandidates> {
        let (ids, _) = self.intersect_candidates_with_trace(lists)?;
        Ok(ids)
    }

    fn intersect_candidates_with_trace(
        &self,
        mut lists: Vec<HashCandidates>,
    ) -> RedDBResult<(HashCandidates, u8)> {
        const STRAT_EMPTY: u8 = 0;
        const STRAT_SINGLE: u8 = 1;
        const STRAT_SORTED: u8 = 2;
        const STRAT_TINY: u8 = 4;
        const STRAT_BITMAP: u8 = 8;

        if lists.is_empty() || lists.iter().any(|list| list.is_empty()) {
            return Ok((Vec::new().into(), STRAT_EMPTY));
        }
        if lists.len() == 1 {
            let mut only = lists.pop().expect("len == 1");
            sort_and_dedup_candidates(&mut only);
            return Ok((only, STRAT_SINGLE));
        }

        lists.sort_unstable_by_key(|list| list.len());
        let mut iter = lists.into_iter();
        let mut acc = iter.next().expect("len >= 2");
        let original_acc_len = acc.len();
        sort_and_dedup_candidates(&mut acc);
        let mut used_mask = 0u8;

        let mut acc_bitmap: Option<CandidateBitmap> = None;

        for other in iter {
            // If we are currently in Roaring bitmap mode, check whether the
            // intermediate result has shrunk enough to switch back to the
            // allocation-free sorted/tiny paths before touching a huge `other`.
            if let Some(bm) = acc_bitmap.take() {
                if bm.is_empty() {
                    return Ok((Vec::new().into(), used_mask));
                }
                let bm_len = bm.len() as usize;
                let can_exit_bitmap = bm_len <= TINY_UNORDERED_MAX_LEN
                    || bm_len <= other.len() / SORTED_INTERSECT_MIN_RATIO;
                if can_exit_bitmap {
                    acc = self.collect_candidates(bm.iter().map(EntityId::new))?;
                    drop(bm);
                } else {
                    let other_bm = self.candidate_bitmap(other)?;
                    let mut bm = bm;
                    bm.intersect_with(&other_bm);
                    drop(other_bm);
                    used_mask |= STRAT_BITMAP;
                    if bm.is_empty() {
                        return Ok((Vec::new().into(), used_mask));
                    }
                    acc_bitmap = Some(bm);
                    continue;
                }
            }

            if acc.is_empty() {
                return Ok((Vec::new().into(), used_mask));
            }

            // Fast-Path 1: verified-sorted binary search on highly skewed slices.
            if acc.len() <= other.len() / SORTED_INTERSECT_MIN_RATIO && is_sorted_by_raw(&other) {
                retain_candidates_in_place(&mut acc, |_, id| {
                    other.binary_search_by_key(&id.raw(), |x| x.raw()).is_ok()
                });
                drop(other);
                used_mask |= STRAT_SORTED;
                if acc.is_empty() {
                    return Ok((Vec::new().into(), used_mask));
                }
                continue;
            }

            // Fast-Path 2: stack-only 64-bucket unordered bitset for tiny sets.
            if acc.len() <= TINY_UNORDERED_MAX_LEN && try_tiny_unordered_intersect(&mut acc, &other)
            {
                drop(other);
                used_mask |= STRAT_TINY;
                if acc.is_empty() {
                    return Ok((Vec::new().into(), used_mask));
                }
                continue;
            }

            // Fast-Path 3: admitted 64-bit Roaring bitmap intersection.
            let mut bm = self.candidate_bitmap(acc)?;
            let other_bm = self.candidate_bitmap(other)?;
            bm.intersect_with(&other_bm);
            drop(other_bm);
            used_mask |= STRAT_BITMAP;
            if bm.is_empty() {
                return Ok((Vec::new().into(), used_mask));
            }
            acc = Vec::new().into();
            acc_bitmap = Some(bm);
        }

        if let Some(bm) = acc_bitmap {
            if bm.is_empty() {
                return Ok((Vec::new().into(), used_mask));
            }
            let result = self.collect_candidates(bm.iter().map(EntityId::new))?;
            drop(bm);
            return Ok((result, used_mask));
        }

        if acc.is_empty() {
            return Ok((Vec::new().into(), used_mask));
        }

        // Release oversized input reservations when intersection shrank a large
        // starting list down to a small surviving set.
        if original_acc_len > 256 && acc.len().saturating_mul(4) <= original_acc_len {
            if let Ok(shrunk) = self.collect_candidates(acc.iter().copied()) {
                drop(acc);
                return Ok((shrunk, used_mask));
            }
        }

        Ok((acc, used_mask))
    }

    #[cfg(test)]
    pub(crate) fn intersect_candidates_strategy_for_test(
        &self,
        lists: Vec<HashCandidates>,
    ) -> RedDBResult<(HashCandidates, IntersectionStrategy)> {
        let (ids, mask) = self.intersect_candidates_with_trace(lists)?;
        let strategy = match mask {
            0 => IntersectionStrategy::Empty,
            1 => IntersectionStrategy::Single,
            2 => IntersectionStrategy::SortedBinarySearch,
            4 => IntersectionStrategy::TinyUnorderedBitset,
            8 => IntersectionStrategy::RoaringBitmap,
            _ => IntersectionStrategy::Hybrid,
        };
        Ok((ids, strategy))
    }

    pub(crate) fn sorted_range_candidates(
        &self,
        collection: &str,
        column: &str,
        bounds: (Bound<CanonicalKey>, Bound<CanonicalKey>),
        limit: usize,
        same_family: bool,
        filter: Option<&HashSet<u64>>,
    ) -> RedDBResult<Option<HashCandidates>> {
        self.hash.sample_candidate_memory().map_err(read_error)?;
        let guard = self.sorted.indices.read();
        let Some(index) = guard.get(&(collection.to_owned(), column.to_owned())) else {
            return Ok(None);
        };
        let (lower, upper) = (&bounds.0, &bounds.1);
        let key = match (lower, upper) {
            (Included(key) | Excluded(key), _) | (_, Included(key) | Excluded(key)) => key,
            _ => return Ok(None),
        };
        if !same_family && !index.supports_range_key(key) {
            return Ok(None);
        }
        if let (Included(low) | Excluded(low), Included(high) | Excluded(high)) = (lower, upper) {
            if low.family() != high.family() {
                return Ok(None);
            }
            if low > high
                || (low == high && (matches!(lower, Excluded(_)) || matches!(upper, Excluded(_))))
            {
                return Ok(Some(Vec::new().into()));
            }
        }
        let ids = index
            .entries
            .range(bounds)
            .flat_map(|(_, ids)| ids.iter().copied())
            .filter(|id| filter.is_none_or(|set| set.contains(&id.raw())))
            .take(limit);
        self.collect_candidates_from_sample(ids).map(Some)
    }

    pub(crate) fn sorted_in_candidates(
        &self,
        collection: &str,
        column: &str,
        mut keys: Vec<CanonicalKey>,
        limit: usize,
        filter: Option<&HashSet<u64>>,
    ) -> RedDBResult<Option<HashCandidates>> {
        keys.sort_unstable();
        keys.dedup();
        let key_pair = (collection.to_owned(), column.to_owned());
        if !self.sorted.indices.read().contains_key(&key_pair) {
            return Ok(None);
        }
        self.hash.sample_candidate_memory().map_err(read_error)?;
        let guard = self.sorted.indices.read();
        let Some(index) = guard.get(&key_pair) else {
            return Ok(None);
        };
        if !keys.iter().all(|key| index.finds_every_equal(key)) {
            return Ok(None);
        }
        let ids = keys
            .iter()
            .filter_map(|key| index.entries.get(key))
            .flat_map(|ids| ids.iter().copied())
            .filter(|id| filter.is_none_or(|set| set.contains(&id.raw())))
            .take(limit);
        self.collect_candidates_from_sample(ids).map(Some)
    }

    pub(crate) fn composite_range_candidates(
        &self,
        collection: &str,
        columns: &[String],
        prefix: &[CanonicalKey],
        low: CanonicalKey,
        high: CanonicalKey,
        limit: usize,
    ) -> RedDBResult<Option<HashCandidates>> {
        let key_pair = (collection.to_owned(), columns.to_vec());
        if !self.sorted.composite.read().contains_key(&key_pair) {
            return Ok(None);
        }
        self.hash.sample_candidate_memory().map_err(read_error)?;
        let guard = self.sorted.composite.read();
        let Some(index) = guard.get(&key_pair) else {
            return Ok(None);
        };
        let same_types = low.family() == high.family()
            && prefix
                .iter()
                .chain([&low])
                .enumerate()
                .all(|(column, key)| index.stores_only_family(column, key.family()));
        if !same_types {
            return Ok(None);
        }
        if limit == 0 || low > high {
            return Ok(Some(Vec::new().into()));
        }
        match &index.entries {
            super::CompositeEntries::Empty => Ok(Some(Vec::new().into())),
            super::CompositeEntries::PairScalar { f0, f1, map } => {
                let Some((lo, hi)) =
                    super::SortedCompositeIndex::pair_scalar_bounds(*f0, *f1, prefix, &low, &high)
                else {
                    return Ok(Some(Vec::new().into()));
                };
                let ids = map
                    .range(lo..=hi)
                    .flat_map(|(_, ids)| ids.iter().copied())
                    .take(limit);
                self.collect_candidates_from_sample(ids).map(Some)
            }
            super::CompositeEntries::Generic(map) => {
                let lower = super::CompositeKey::from_prefix_and_tail(prefix, low);
                let upper = super::CompositeKey::from_prefix_and_tail(prefix, high);
                let ids = map
                    .range(lower..=upper)
                    .flat_map(|(_, ids)| ids.iter().copied())
                    .take(limit);
                self.collect_candidates_from_sample(ids).map(Some)
            }
        }
    }

    /// Memory-admitted composite B-tree skip-scan lookup on the resident
    /// [`super::SortedCompositeIndex`]. Returns `Ok(None)` when the index is
    /// absent or the cost guardrail defers to a sequential/morsel scan.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn composite_skip_scan_candidates(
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
    ) -> RedDBResult<Option<(HashCandidates, super::SkipScanStats)>> {
        let key_pair = (collection.to_owned(), columns.to_vec());
        if !self.sorted.composite.read().contains_key(&key_pair) {
            return Ok(None);
        }
        self.hash.sample_candidate_memory().map_err(read_error)?;
        let guard = self.sorted.composite.read();
        let Some(index) = guard.get(&key_pair) else {
            return Ok(None);
        };
        let Some((ids, stats)) = index.skip_scan(
            fixed_prefix,
            skip_bounds,
            seek_col,
            seek_bounds,
            limit,
            super::DEFAULT_SKIP_SCAN_MAX_PREFIX_JUMPS,
        ) else {
            return Ok(None);
        };
        let candidates = self.collect_candidates_from_sample(ids.into_iter())?;
        Ok(Some((candidates, stats)))
    }
}

/// roaring 0.11: a 16-bit container uses a geometrically grown u16 array or
/// an 8-KiB bitmap. Budget three payload capacities for array growth/conversion
/// and intersection scratch. Container Vec growth costs <=128 bytes/container;
/// each high-32 partition also reserves its BTree node, minimum Vec capacity and
/// the temporary removal-key list used by RoaringTreemap's in-place AND.
fn bitmap_workspace_bytes(ids: &[EntityId]) -> RedDBResult<usize> {
    let mut bytes = 0usize;
    let mut start = 0;
    let mut previous_partition = None;
    while start < ids.len() {
        let group = ids[start].raw() >> 16;
        let partition = ids[start].raw() >> 32;
        if previous_partition != Some(partition) {
            bytes = bytes.checked_add(1024).ok_or_else(size_overflow)?;
            previous_partition = Some(partition);
        }
        let mut end = start + 1;
        while end < ids.len() && ids[end].raw() >> 16 == group {
            end += 1;
        }
        let capacity = (end - start).clamp(4, 4096).next_power_of_two();
        bytes = bytes
            .checked_add(128 + 3 * capacity * 2)
            .ok_or_else(size_overflow)?;
        start = end;
    }
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::unified::hash_index::{HashCandidateAdmission, HashIndexError};
    use std::sync::{Arc, Weak};

    struct ReplaceDuringSample {
        store: Weak<IndexStore>,
    }
    impl HashCandidateAdmission for ReplaceDuringSample {
        fn sample(&self) -> Result<(), HashIndexError> {
            let store = self.store.upgrade().unwrap();
            let mut indices = store
                .sorted
                .indices
                .try_write()
                .expect("sample must run outside index read lock");
            let mut replacement = SortedColumnIndex::new();
            replacement.insert(
                CanonicalKey::Signed(CanonicalKeyFamily::Integer, 1),
                EntityId::new(99),
            );
            indices.insert(("t".into(), "a".into()), replacement);
            Ok(())
        }
        fn reserve(&self, bytes: usize) -> Result<Box<dyn Send + Sync>, HashIndexError> {
            assert_eq!(bytes, std::mem::size_of::<EntityId>());
            assert!(
                self.store
                    .upgrade()
                    .unwrap()
                    .sorted
                    .indices
                    .try_write()
                    .is_none(),
                "freeze the selected generation until copying completes"
            );
            Ok(Box::new(()))
        }
    }

    #[test]
    fn sorted_candidate_sampling_is_unlocked_and_selects_the_current_generation() {
        let store = Arc::new(IndexStore::new());
        store
            .hash
            .install_candidate_admission(Arc::new(ReplaceDuringSample {
                store: Arc::downgrade(&store),
            }));
        let mut old = SortedColumnIndex::new();
        old.insert(
            CanonicalKey::Signed(CanonicalKeyFamily::Integer, 1),
            EntityId::new(1),
        );
        store
            .sorted
            .indices
            .write()
            .insert(("t".into(), "a".into()), old);
        let key = CanonicalKey::Signed(CanonicalKeyFamily::Integer, 1);
        let ids = store
            .sorted_range_candidates(
                "t",
                "a",
                (Included(key.clone()), Included(key)),
                usize::MAX,
                false,
                None,
            )
            .unwrap()
            .unwrap();
        assert_eq!(ids, vec![EntityId::new(99)]);
    }

    fn bitmap_oracle(store: &IndexStore, lists: &[Vec<EntityId>]) -> Vec<EntityId> {
        if lists.is_empty() || lists.iter().any(|l| l.is_empty()) {
            return Vec::new();
        }
        let mut maps: Vec<CandidateBitmap> = lists
            .iter()
            .map(|l| store.candidate_bitmap(l.clone().into()).unwrap())
            .collect();
        maps.sort_unstable_by_key(|b| b.len());
        let mut acc = maps.remove(0);
        for other in &maps {
            acc.intersect_with(other);
        }
        acc.iter().map(EntityId::new).collect()
    }

    #[test]
    fn intersect_candidates_selects_sorted_tiny_and_bitmap_strategies_cleanly() {
        let store = IndexStore::new();

        // 1. Empty short-circuit
        let (ids, strat) = store
            .intersect_candidates_strategy_for_test(vec![
                Vec::new().into(),
                (0..1024u64).map(EntityId::new).collect::<Vec<_>>().into(),
            ])
            .unwrap();
        assert!(ids.is_empty());
        assert_eq!(strat, IntersectionStrategy::Empty);

        // 2. Skewed sorted (8 vs 65,536, including duplicate on small side) -> SortedBinarySearch
        let big_sorted: Vec<EntityId> = (0..65_536u64)
            .map(|j| EntityId::new(j * 3 + (1u64 << 35)))
            .collect();
        let mut small: Vec<EntityId> = (0..8u64)
            .map(|j| EntityId::new(((j * 9103) % (3 * 65_536)) + (1u64 << 35)))
            .collect();
        small[5] = small[0];
        let expected = bitmap_oracle(&store, &[big_sorted.clone(), small.clone()]);
        let (got, strat) = store
            .intersect_candidates_strategy_for_test(vec![
                big_sorted.clone().into(),
                small.clone().into(),
            ])
            .unwrap();
        assert_eq!(got.as_ref(), expected.as_slice());
        assert_eq!(strat, IntersectionStrategy::SortedBinarySearch);

        // 3. Unordered big (swap-removed / reversed pair) with tiny small (<=64) -> TinyUnorderedBitset
        let mut big_unsorted = big_sorted.clone();
        big_unsorted.swap(100, 65_000);
        let expected_unsorted = bitmap_oracle(&store, &[big_unsorted.clone(), small.clone()]);
        let (got, strat) = store
            .intersect_candidates_strategy_for_test(vec![big_unsorted.into(), small.into()])
            .unwrap();
        assert_eq!(got.as_ref(), expected_unsorted.as_slice());
        assert_eq!(strat, IntersectionStrategy::TinyUnorderedBitset);

        // 4. Forced 64-way hash collision in bucket 0 -> falls back safely to RoaringBitmap
        let forced_same_bucket: Vec<EntityId> = (0..10_000u64)
            .filter(|&x| tiny_intersect_bucket(x) == 0)
            .take(64)
            .map(EntityId::new)
            .collect();
        assert_eq!(forced_same_bucket.len(), 64);
        let (got, strat) = store
            .intersect_candidates_strategy_for_test(vec![
                forced_same_bucket.clone().into(),
                forced_same_bucket.clone().into(),
            ])
            .unwrap();
        assert_eq!(got.as_ref(), forced_same_bucket.as_slice());
        assert_eq!(strat, IntersectionStrategy::RoaringBitmap);

        // 5. Comparable large sizes (32,768 vs 65,536) -> RoaringBitmap
        let half: Vec<EntityId> = (0..32_768u64)
            .map(|j| EntityId::new(j * 6 + (1u64 << 35)))
            .collect();
        let expected_half = bitmap_oracle(&store, &[big_sorted.clone(), half.clone()]);
        let (got, strat) = store
            .intersect_candidates_strategy_for_test(vec![big_sorted.clone().into(), half.into()])
            .unwrap();
        assert_eq!(got.as_ref(), expected_half.as_slice());
        assert_eq!(strat, IntersectionStrategy::RoaringBitmap);

        // 6. 3-way hybrid: two comparable medium sets shrink to 8 IDs -> switches out of bitmap
        //    before touching a 65,536-entry 3rd list!
        let med_a: Vec<EntityId> = (0..500u64)
            .map(|j| EntityId::new(j * 3 + (1u64 << 35)))
            .collect();
        let med_b: Vec<EntityId> = (492..992u64)
            .map(|j| EntityId::new(j * 3 + (1u64 << 35)))
            .collect();
        let expected_3way =
            bitmap_oracle(&store, &[med_a.clone(), med_b.clone(), big_sorted.clone()]);
        assert_eq!(expected_3way.len(), 8);
        let (got, strat) = store
            .intersect_candidates_strategy_for_test(vec![
                big_sorted.into(),
                med_a.into(),
                med_b.into(),
            ])
            .unwrap();
        assert_eq!(got.as_ref(), expected_3way.as_slice());
        assert_eq!(strat, IntersectionStrategy::Hybrid);
    }

    #[test]
    fn intersect_candidates_matches_roaring_oracle_across_2500_randomized_trials_and_extremes() {
        let store = IndexStore::new();
        let mut state = 12_937_913u64;
        let mut next_rand = || -> u64 {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };

        for i in 0..2500usize {
            let mut a: Vec<EntityId> = (0..(i % 66))
                .map(|_| EntityId::new(next_rand() % 100))
                .collect();
            let mut b: Vec<EntityId> = (0..(i % 511))
                .map(|_| EntityId::new(next_rand() % 400))
                .collect();
            if i % 2 == 0 {
                a.extend([EntityId::new(0), EntityId::new(u64::MAX)]);
                b.extend([EntityId::new(u64::MAX), EntityId::new(0), EntityId::new(0)]);
            }
            if i % 5 == 0 {
                // High-32 bits distinct from low-32 bits (must never alias u32).
                a.push(EntityId::new((1u64 << 32) + 7));
                b.push(EntityId::new(7));
            }
            let expected = bitmap_oracle(&store, &[a.clone(), b.clone()]);
            let got = store
                .intersect_candidates(vec![a.into(), b.into()])
                .unwrap();
            assert_eq!(got.as_ref(), expected.as_slice(), "trial {i}");
        }
    }
}
