//! HASH equality over generation-bound secondary pages and the live WAL overlay.
//!
//! One lookup holds bounded decode scratch and an admitted candidate allocation.
//! It reads only matching postings plus resident changes; full raw keys are
//! rechecked, so two keys with the same stored bytes cannot create a match. No
//! posting map is hydrated on reopen. Missing generations use a fallible bounded physical scan.
use super::index_store::{
    bounded_hash_index_key, bounded_hash_index_key_from, index_field_value_from_entity,
    RegisteredIndex,
};
use super::{RedDBRuntime, RuntimeInner};
use crate::storage::unified::hash_index::{
    HashCandidates, HashIndexError, JoinHashCandidates, JoinHashKey, PagedHashIndex,
    PublishedPackedPrecheck,
};
use crate::storage::unified::store::secondary_index::{
    secondary_index_mutation_epoch, SecondaryIndexIdentity, SecondaryIndexProjector,
    SecondaryIndexRead, SECONDARY_KEY_BYTES_MAX,
};
use crate::storage::{EntityData, EntityId, EntityKind, StoreError, UnifiedEntity};
use sha2::{Digest, Sha256};
use std::cell::UnsafeCell;
use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};
use std::sync::{Arc, Weak};

#[path = "paged_hash_join.rs"]
mod join;
pub(super) use join::{join_hash_key, join_storage_name, PROBE_KEYS_MAX, PROBE_ROW_BYTES_MAX};

/// Number of cache-line-padded shards for the paged HASH overlay (`M-14`).
const OVERLAY_SHARDS: usize = 64;

#[repr(align(128))]
struct CacheAligned<T>(T);

impl<T: Default> Default for CacheAligned<T> {
    fn default() -> Self {
        Self(T::default())
    }
}

/// Compact sorted postings list for a single key in the paged HASH overlay.
/// Single-ID PK buckets stay inline with zero heap allocation (`M-14`).
enum OverlayPostings {
    One(EntityId),
    Many(Vec<EntityId>),
}

impl OverlayPostings {
    #[inline]
    fn insert(&mut self, id: EntityId) -> bool {
        match self {
            Self::One(existing) => {
                if *existing == id {
                    false
                } else {
                    let prev = *existing;
                    *self = if prev < id {
                        Self::Many(vec![prev, id])
                    } else {
                        Self::Many(vec![id, prev])
                    };
                    true
                }
            }
            Self::Many(ids) => match ids.binary_search(&id) {
                Ok(_) => false,
                Err(pos) => {
                    ids.insert(pos, id);
                    true
                }
            },
        }
    }

    /// Remove `id`, returning `(was_present, is_now_empty)`.
    #[inline]
    fn remove(&mut self, id: EntityId) -> (bool, bool) {
        match self {
            Self::One(existing) => {
                if *existing == id {
                    (true, true)
                } else {
                    (false, false)
                }
            }
            Self::Many(ids) => match ids.binary_search(&id) {
                Ok(pos) => {
                    ids.remove(pos);
                    if ids.len() == 1 {
                        let only = ids[0];
                        *self = Self::One(only);
                    }
                    (true, false)
                }
                Err(_) => (false, false),
            },
        }
    }

    #[inline]
    fn as_slice(&self) -> &[EntityId] {
        match self {
            Self::One(id) => std::slice::from_ref(id),
            Self::Many(ids) => ids.as_slice(),
        }
    }
}

#[repr(align(128))]
#[derive(Default)]
struct OverlayPostingsShard {
    map: parking_lot::RwLock<std::collections::HashMap<Vec<u8>, OverlayPostings>>,
    bytes: std::sync::atomic::AtomicUsize,
}

#[derive(Default)]
struct OverlayTouchedInner {
    /// Every row changed since publication and its current key, if any. A
    /// published posting of a touched row is superseded by the overlay.
    touched: std::collections::HashMap<EntityId, Option<Vec<u8>>>,
    /// Rows whose key could not be captured; they force the scanning lookup.
    scan_required: std::collections::HashSet<EntityId>,
}

#[repr(align(128))]
#[derive(Default)]
struct OverlayTouchedShard {
    inner: parking_lot::RwLock<OverlayTouchedInner>,
    bytes: std::sync::atomic::AtomicUsize,
}

#[inline]
fn overlay_key_shard(key: &[u8]) -> usize {
    if key.len() == 8 {
        let k = u64::from_le_bytes([
            key[0], key[1], key[2], key[3], key[4], key[5], key[6], key[7],
        ]);
        (k.wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 58) as usize
    } else {
        let mut h: u64 = 0xcbf2_9ce4_8422_2325;
        for &b in key {
            h ^= u64::from(b);
            h = h.wrapping_mul(0x0100_0000_01b3);
        }
        ((h ^ (h >> 32)) as usize) & (OVERLAY_SHARDS - 1)
    }
}

#[inline]
fn overlay_id_shard(id: EntityId) -> usize {
    (id.raw().wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 58) as usize
}

/// Empties a map and gives back the memory a large load left in it.
fn release_map<K, V>(map: &mut std::collections::HashMap<K, V>) {
    const KEPT_CAPACITY: usize = 4_096;
    if map.capacity() > KEPT_CAPACITY {
        *map = std::collections::HashMap::new();
    } else {
        map.clear();
    }
}

#[inline]
fn sub_atomic_sat(atom: &std::sync::atomic::AtomicUsize, delta: usize) {
    let _ = atom.fetch_update(
        std::sync::atomic::Ordering::Relaxed,
        std::sync::atomic::Ordering::Relaxed,
        |cur| Some(cur.saturating_sub(delta)),
    );
}

/// Conservative lock-free 8-byte `i64` key bounds for the published disk base
/// and live overlay (`B-35a`).
///
/// `published_exact` is `true` iff every raw key ever present in the published
/// disk base has length 8 and its `i64::from_le_bytes` value lies inside
/// `[published_min, published_max]` (or the base is empty when
/// `published_min > published_max`). Any non-8-byte key, scan-required row,
/// or reopen over an existing non-empty disk base permanently clears
/// `published_exact` so callers conservatively fall back to the published tree.
#[repr(align(128))]
struct OverlayI64Bounds {
    published_exact: std::sync::atomic::AtomicBool,
    overlay_exact: std::sync::atomic::AtomicBool,
    published_min: std::sync::atomic::AtomicI64,
    published_max: std::sync::atomic::AtomicI64,
    overlay_min: std::sync::atomic::AtomicI64,
    overlay_max: std::sync::atomic::AtomicI64,
}

impl Default for OverlayI64Bounds {
    fn default() -> Self {
        Self {
            published_exact: std::sync::atomic::AtomicBool::new(false),
            overlay_exact: std::sync::atomic::AtomicBool::new(true),
            published_min: std::sync::atomic::AtomicI64::new(i64::MAX),
            published_max: std::sync::atomic::AtomicI64::new(i64::MIN),
            overlay_min: std::sync::atomic::AtomicI64::new(i64::MAX),
            overlay_max: std::sync::atomic::AtomicI64::new(i64::MIN),
        }
    }
}

/// Resident changes since the published index was built, keyed like the
/// lookup: the full raw key, not its digest. Sharded across 64 cache-line-padded
/// buckets (`M-14`) so concurrent point reads, single writes, updates, and
/// parallel multi-row batch inserts never serialize on a single overlay lock.
///
/// Nothing here limits the number of rows, and no lookup depends on it staying
/// small. Every row an insert or update adds is resident too, in memory several
/// times larger, and that memory makes a checkpoint due, which empties this.
/// `memory_bytes` counts towards the process budget. A fixed limit of a million
/// rows turned each lookup into a walk over the collection during large loads.
///
/// Lock hierarchy (deadlock-free): `touched[0..64]` -> `postings[0..64]`.
/// Never acquire `touched` while holding `postings`.
struct OverlayHash {
    postings: Box<[OverlayPostingsShard; OVERLAY_SHARDS]>,
    touched: Box<[OverlayTouchedShard; OVERLAY_SHARDS]>,
    /// The overlay was seeded with every row of a collection that had no
    /// disk base yet, so it answers lookups alone until the first
    /// publication. Cleared with the overlay.
    holds_every_row: CacheAligned<std::sync::atomic::AtomicBool>,
    /// Total rows across all shards in `scan_required`.
    scan_required_count: CacheAligned<std::sync::atomic::AtomicUsize>,
    /// Conservative published/overlay 8-byte key envelope (`B-35a`).
    i64_bounds: OverlayI64Bounds,
}

impl Default for OverlayHash {
    fn default() -> Self {
        let postings: Box<[OverlayPostingsShard; OVERLAY_SHARDS]> = (0..OVERLAY_SHARDS)
            .map(|_| OverlayPostingsShard::default())
            .collect::<Vec<_>>()
            .into_boxed_slice()
            .try_into()
            .ok()
            .expect("exact overlay postings shard count");
        let touched: Box<[OverlayTouchedShard; OVERLAY_SHARDS]> = (0..OVERLAY_SHARDS)
            .map(|_| OverlayTouchedShard::default())
            .collect::<Vec<_>>()
            .into_boxed_slice()
            .try_into()
            .ok()
            .expect("exact overlay touched shard count");
        Self {
            postings,
            touched,
            holds_every_row: CacheAligned(std::sync::atomic::AtomicBool::new(false)),
            scan_required_count: CacheAligned(std::sync::atomic::AtomicUsize::new(0)),
            i64_bounds: OverlayI64Bounds::default(),
        }
    }
}

/// Accounting weights of the overlay's entries.
const OVERLAY_POSTING_BYTES: usize = 96;
const OVERLAY_ROW_BYTES: usize = 48;
const OVERLAY_ID_BYTES: usize = std::mem::size_of::<EntityId>();

impl OverlayHash {
    /// True while postings plus this overlay answer a lookup on their own.
    #[inline]
    fn is_authoritative(&self) -> bool {
        use std::sync::atomic::Ordering;
        self.scan_required_count.0.load(Ordering::Acquire) == 0
    }

    #[inline]
    fn holds_every_row(&self) -> bool {
        self.holds_every_row
            .0
            .load(std::sync::atomic::Ordering::Acquire)
    }

    #[inline]
    fn set_holds_every_row(&self, value: bool) {
        use std::sync::atomic::Ordering;
        self.holds_every_row.0.store(value, Ordering::Release);
        if value && self.i64_bounds.overlay_exact.load(Ordering::Acquire) {
            // Disk base is empty right now; every subsequent publication folds
            // `overlay_min..=overlay_max` into `published_min..=published_max`.
            self.i64_bounds
                .published_exact
                .store(true, Ordering::Release);
        }
    }

    #[inline]
    fn note_overlay_key(&self, key: &[u8]) {
        use std::sync::atomic::Ordering;
        if !self.i64_bounds.overlay_exact.load(Ordering::Relaxed) {
            return;
        }
        if key.len() == 8 {
            let v = i64::from_le_bytes([
                key[0], key[1], key[2], key[3], key[4], key[5], key[6], key[7],
            ]);
            if v < self.i64_bounds.overlay_min.load(Ordering::Relaxed) {
                self.i64_bounds.overlay_min.fetch_min(v, Ordering::Release);
            }
            if v > self.i64_bounds.overlay_max.load(Ordering::Relaxed) {
                self.i64_bounds.overlay_max.fetch_max(v, Ordering::Release);
            }
        } else {
            self.i64_bounds
                .overlay_exact
                .store(false, Ordering::Release);
        }
    }

    #[inline]
    fn note_overlay_packed_batch(&self, buf: &[u8], ranges: &[(usize, usize)]) {
        use std::sync::atomic::Ordering;
        if ranges.is_empty() || !self.i64_bounds.overlay_exact.load(Ordering::Relaxed) {
            return;
        }
        let mut bmin = i64::MAX;
        let mut bmax = i64::MIN;
        for &(start, end) in ranges {
            if end - start != 8 {
                self.i64_bounds
                    .overlay_exact
                    .store(false, Ordering::Release);
                return;
            }
            let slice = &buf[start..end];
            let v = i64::from_le_bytes([
                slice[0], slice[1], slice[2], slice[3], slice[4], slice[5], slice[6], slice[7],
            ]);
            bmin = bmin.min(v);
            bmax = bmax.max(v);
        }
        if bmin < self.i64_bounds.overlay_min.load(Ordering::Relaxed) {
            self.i64_bounds
                .overlay_min
                .fetch_min(bmin, Ordering::Release);
        }
        if bmax > self.i64_bounds.overlay_max.load(Ordering::Relaxed) {
            self.i64_bounds
                .overlay_max
                .fetch_max(bmax, Ordering::Release);
        }
    }

    #[inline]
    fn invalidate_i64_bounds(&self) {
        use std::sync::atomic::Ordering;
        self.i64_bounds
            .overlay_exact
            .store(false, Ordering::Release);
        self.i64_bounds
            .published_exact
            .store(false, Ordering::Release);
    }

    /// Fold conservative overlay 8-byte key bounds into published bounds while
    /// the seqlock `generation` is odd (called from `clear_all` / `retain_deferred`).
    #[inline]
    fn fold_overlay_bounds_into_published(&self) {
        use std::sync::atomic::Ordering;
        if !self.i64_bounds.overlay_exact.load(Ordering::Acquire) {
            self.i64_bounds
                .published_exact
                .store(false, Ordering::Release);
            return;
        }
        if self.i64_bounds.published_exact.load(Ordering::Acquire) {
            let omin = self.i64_bounds.overlay_min.load(Ordering::Acquire);
            let omax = self.i64_bounds.overlay_max.load(Ordering::Acquire);
            if omin <= omax {
                self.i64_bounds
                    .published_min
                    .fetch_min(omin, Ordering::Release);
                self.i64_bounds
                    .published_max
                    .fetch_max(omax, Ordering::Release);
            }
        }
    }

    /// Return `true` iff every packed key in `ranges` is mathematically proven
    /// absent from the published disk base by the exact 8-byte key envelope.
    #[inline]
    fn published_disjoint_from_packed_i64(&self, buf: &[u8], ranges: &[(usize, usize)]) -> bool {
        use std::sync::atomic::Ordering;
        if !self.i64_bounds.published_exact.load(Ordering::Acquire) {
            return false;
        }
        let pmin = self.i64_bounds.published_min.load(Ordering::Acquire);
        let pmax = self.i64_bounds.published_max.load(Ordering::Acquire);
        if pmin > pmax {
            return self.i64_bounds.published_exact.load(Ordering::Acquire);
        }
        for &(start, end) in ranges {
            if end - start != 8 {
                return false;
            }
            let slice = &buf[start..end];
            let v = i64::from_le_bytes([
                slice[0], slice[1], slice[2], slice[3], slice[4], slice[5], slice[6], slice[7],
            ]);
            if v >= pmin && v <= pmax {
                return false;
            }
        }
        self.i64_bounds.published_exact.load(Ordering::Acquire)
    }

    fn remove_current_in_shard(
        &self,
        t_inner: &mut OverlayTouchedInner,
        t_shard: &OverlayTouchedShard,
        entity_id: EntityId,
    ) {
        use std::sync::atomic::Ordering;
        if t_inner.scan_required.remove(&entity_id) {
            self.scan_required_count.0.fetch_sub(1, Ordering::AcqRel);
            sub_atomic_sat(&t_shard.bytes, OVERLAY_ROW_BYTES);
        }
        let Some(previous) = t_inner.touched.remove(&entity_id) else {
            return;
        };
        sub_atomic_sat(&t_shard.bytes, OVERLAY_ROW_BYTES);
        let Some(key) = previous else {
            return;
        };
        sub_atomic_sat(&t_shard.bytes, key.len());
        let p_shard = &self.postings[overlay_key_shard(&key)];
        let mut p_map = p_shard.map.write();
        let Some(ids) = p_map.get_mut(&key) else {
            return;
        };
        let (removed, emptied) = ids.remove(entity_id);
        if removed {
            sub_atomic_sat(&p_shard.bytes, OVERLAY_ID_BYTES);
        }
        if emptied {
            p_map.remove(&key);
            sub_atomic_sat(&p_shard.bytes, key.len() + OVERLAY_POSTING_BYTES);
        }
    }

    fn insert(&self, key: Vec<u8>, entity_id: EntityId) {
        use std::sync::atomic::Ordering;
        // Record bounds BEFORE publishing into `postings`/`touched` so any
        // concurrent checkpoint that captures this row observes its key range.
        self.note_overlay_key(&key);
        let t_shard = &self.touched[overlay_id_shard(entity_id)];
        let mut t_inner = t_shard.inner.write();
        self.remove_current_in_shard(&mut t_inner, t_shard, entity_id);
        let key_len = key.len();
        let p_shard = &self.postings[overlay_key_shard(&key)];
        {
            let mut p_map = p_shard.map.write();
            if let Some(ids) = p_map.get_mut(&key) {
                if ids.insert(entity_id) {
                    p_shard.bytes.fetch_add(OVERLAY_ID_BYTES, Ordering::Relaxed);
                }
            } else {
                p_map.insert(key.clone(), OverlayPostings::One(entity_id));
                p_shard.bytes.fetch_add(
                    key_len + OVERLAY_POSTING_BYTES + OVERLAY_ID_BYTES,
                    Ordering::Relaxed,
                );
            }
        }
        t_inner.touched.insert(entity_id, Some(key));
        t_shard
            .bytes
            .fetch_add(OVERLAY_ROW_BYTES + key_len, Ordering::Relaxed);
    }

    fn remove(&self, entity_id: EntityId) {
        use std::sync::atomic::Ordering;
        let t_shard = &self.touched[overlay_id_shard(entity_id)];
        let mut t_inner = t_shard.inner.write();
        self.remove_current_in_shard(&mut t_inner, t_shard, entity_id);
        t_inner.touched.insert(entity_id, None);
        t_shard
            .bytes
            .fetch_add(OVERLAY_ROW_BYTES, Ordering::Relaxed);
    }

    fn require_scan(&self, entity_id: EntityId) {
        use std::sync::atomic::Ordering;
        self.invalidate_i64_bounds();
        let t_shard = &self.touched[overlay_id_shard(entity_id)];
        let mut t_inner = t_shard.inner.write();
        self.remove_current_in_shard(&mut t_inner, t_shard, entity_id);
        if t_inner.scan_required.insert(entity_id) {
            self.scan_required_count.0.fetch_add(1, Ordering::AcqRel);
            t_shard
                .bytes
                .fetch_add(OVERLAY_ROW_BYTES, Ordering::Relaxed);
        }
        t_inner.touched.insert(entity_id, None);
        t_shard
            .bytes
            .fetch_add(OVERLAY_ROW_BYTES, Ordering::Relaxed);
    }

    /// Insert a batch of packed raw keys paired with freshly allocated `ids`,
    /// grouping by shard so each touched shard and postings shard is locked at
    /// most once (`M-14`).
    fn insert_packed_batch(
        &self,
        buf: &[u8],
        ranges: &[(usize, usize)],
        ids: &[EntityId],
        key_bytes_max: usize,
    ) {
        use std::sync::atomic::Ordering;
        if ranges.is_empty() {
            return;
        }
        self.note_overlay_packed_batch(buf, ranges);
        if ranges.iter().any(|&(s, e)| e - s > key_bytes_max) {
            for (&(start, end), &id) in ranges.iter().zip(ids.iter()) {
                let key = &buf[start..end];
                if key.len() > key_bytes_max {
                    self.require_scan(id);
                } else {
                    self.insert(key.to_vec(), id);
                }
            }
            return;
        }

        // Phase 1: batch-insert into `touched` shards (grouped by id_shard).
        let mut by_id: Vec<(usize, usize)> = Vec::with_capacity(ranges.len());
        for (idx, &id) in ids.iter().enumerate() {
            by_id.push((overlay_id_shard(id), idx));
        }
        by_id.sort_unstable_by_key(|&(shard, _)| shard);
        let mut fallback_indices: Vec<usize> = Vec::new();
        let mut pos = 0usize;
        while pos < by_id.len() {
            let shard_idx = by_id[pos].0;
            let run_start = pos;
            while pos < by_id.len() && by_id[pos].0 == shard_idx {
                pos += 1;
            }
            let t_shard = &self.touched[shard_idx];
            let mut t_inner = t_shard.inner.write();
            let mut added_bytes = 0usize;
            for &(_, idx) in &by_id[run_start..pos] {
                let eid = ids[idx];
                if t_inner.touched.contains_key(&eid) {
                    fallback_indices.push(idx);
                    continue;
                }
                let (start, end) = ranges[idx];
                let key = buf[start..end].to_vec();
                added_bytes += OVERLAY_ROW_BYTES + key.len();
                t_inner.touched.insert(eid, Some(key));
            }
            if added_bytes > 0 {
                t_shard.bytes.fetch_add(added_bytes, Ordering::Relaxed);
            }
        }

        // Phase 2: batch-insert into `postings` shards (grouped by key_shard).
        let mut by_key: Vec<(usize, usize)> = Vec::with_capacity(by_id.len());
        for &(_, idx) in &by_id {
            if !fallback_indices.is_empty() && fallback_indices.contains(&idx) {
                continue;
            }
            let (start, end) = ranges[idx];
            by_key.push((overlay_key_shard(&buf[start..end]), idx));
        }
        by_key.sort_unstable_by_key(|&(shard, _)| shard);
        let mut kpos = 0usize;
        while kpos < by_key.len() {
            let shard_idx = by_key[kpos].0;
            let run_start = kpos;
            while kpos < by_key.len() && by_key[kpos].0 == shard_idx {
                kpos += 1;
            }
            let p_shard = &self.postings[shard_idx];
            let mut p_map = p_shard.map.write();
            let mut added_bytes = 0usize;
            for &(_, idx) in &by_key[run_start..kpos] {
                let (start, end) = ranges[idx];
                let slice = &buf[start..end];
                let eid = ids[idx];
                if let Some(existing) = p_map.get_mut(slice) {
                    if existing.insert(eid) {
                        added_bytes += OVERLAY_ID_BYTES;
                    }
                } else {
                    p_map.insert(slice.to_vec(), OverlayPostings::One(eid));
                    added_bytes += slice.len() + OVERLAY_POSTING_BYTES + OVERLAY_ID_BYTES;
                }
            }
            if added_bytes > 0 {
                p_shard.bytes.fetch_add(added_bytes, Ordering::Relaxed);
            }
        }

        for idx in fallback_indices {
            let (start, end) = ranges[idx];
            self.insert(buf[start..end].to_vec(), ids[idx]);
        }
    }

    #[inline]
    fn is_touched(&self, entity_id: EntityId) -> bool {
        self.touched[overlay_id_shard(entity_id)]
            .inner
            .read()
            .touched
            .contains_key(&entity_id)
    }

    #[inline]
    fn contains_key(&self, key: &[u8]) -> bool {
        self.postings[overlay_key_shard(key)]
            .map
            .read()
            .contains_key(key)
    }

    #[inline]
    fn with_postings<R>(&self, key: &[u8], visit: impl FnOnce(&[EntityId]) -> R) -> R {
        let p_map = self.postings[overlay_key_shard(key)].map.read();
        let slice = p_map.get(key).map_or(&[][..], OverlayPostings::as_slice);
        visit(slice)
    }

    fn any_key_present_packed(&self, buf: &[u8], ranges: &[(usize, usize)]) -> bool {
        if ranges.is_empty() {
            return false;
        }
        let mut grouped: Vec<(usize, usize)> = Vec::with_capacity(ranges.len());
        for (idx, &(start, end)) in ranges.iter().enumerate() {
            grouped.push((overlay_key_shard(&buf[start..end]), idx));
        }
        grouped.sort_unstable_by_key(|&(shard, _)| shard);
        let mut pos = 0usize;
        while pos < grouped.len() {
            let shard_idx = grouped[pos].0;
            let run_start = pos;
            while pos < grouped.len() && grouped[pos].0 == shard_idx {
                pos += 1;
            }
            let p_map = self.postings[shard_idx].map.read();
            for &(_, key_idx) in &grouped[run_start..pos] {
                let (start, end) = ranges[key_idx];
                if p_map.contains_key(&buf[start..end]) {
                    return true;
                }
            }
        }
        false
    }

    fn clear_all(&self) {
        use std::sync::atomic::Ordering;
        self.fold_overlay_bounds_into_published();
        self.holds_every_row.0.store(false, Ordering::Release);
        for t in self.touched.iter() {
            let mut inner = t.inner.write();
            release_map(&mut inner.touched);
            inner.scan_required.clear();
            t.bytes.store(0, Ordering::Relaxed);
        }
        self.scan_required_count.0.store(0, Ordering::Release);
        for p in self.postings.iter() {
            release_map(&mut p.map.write());
            p.bytes.store(0, Ordering::Relaxed);
        }
    }

    fn retain_deferred(&self, rows: &std::collections::HashSet<EntityId>) {
        use std::sync::atomic::Ordering;
        self.fold_overlay_bounds_into_published();
        self.holds_every_row.0.store(false, Ordering::Release);
        let mut retained_touched: Vec<(EntityId, Option<Vec<u8>>)> = Vec::new();
        let mut retained_scan: Vec<EntityId> = Vec::new();
        for t in self.touched.iter() {
            let mut inner = t.inner.write();
            for (id, key) in std::mem::take(&mut inner.touched) {
                if rows.contains(&id) {
                    retained_touched.push((id, key));
                }
            }
            for id in inner.scan_required.drain() {
                if rows.contains(&id) {
                    retained_scan.push(id);
                }
            }
            t.bytes.store(0, Ordering::Relaxed);
        }
        self.scan_required_count.0.store(0, Ordering::Release);
        for p in self.postings.iter() {
            release_map(&mut p.map.write());
            p.bytes.store(0, Ordering::Relaxed);
        }
        for (id, key) in retained_touched {
            match key {
                Some(key) => self.insert(key, id),
                None => self.remove(id),
            }
        }
        for id in retained_scan {
            self.require_scan(id);
        }
    }

    fn memory_bytes(&self) -> usize {
        use std::sync::atomic::Ordering;
        let postings_bytes: usize = self
            .postings
            .iter()
            .map(|p| p.bytes.load(Ordering::Relaxed))
            .sum();
        let touched_bytes: usize = self
            .touched
            .iter()
            .map(|t| t.bytes.load(Ordering::Relaxed))
            .sum();
        postings_bytes.saturating_add(touched_bytes)
    }

    /// The same total, recounted from the entries.
    #[cfg(test)]
    fn recounted_bytes(&self) -> usize {
        let postings: usize = self
            .postings
            .iter()
            .map(|shard| {
                shard
                    .map
                    .read()
                    .iter()
                    .map(|(key, ids)| {
                        key.len() + OVERLAY_POSTING_BYTES + ids.as_slice().len() * OVERLAY_ID_BYTES
                    })
                    .sum::<usize>()
            })
            .sum();
        let touched: usize = self
            .touched
            .iter()
            .map(|shard| {
                let inner = shard.inner.read();
                let t: usize = inner
                    .touched
                    .values()
                    .map(|key| key.as_ref().map_or(0, Vec::len) + OVERLAY_ROW_BYTES)
                    .sum();
                t + inner.scan_required.len() * OVERLAY_ROW_BYTES
            })
            .sum();
        postings + touched
    }

    #[cfg(test)]
    fn touched_is_empty(&self) -> bool {
        self.touched
            .iter()
            .all(|s| s.inner.read().touched.is_empty())
    }

    #[cfg(test)]
    fn postings_is_empty(&self) -> bool {
        self.postings.iter().all(|s| s.map.read().is_empty())
    }

    #[cfg(test)]
    fn scan_required_is_empty(&self) -> bool {
        self.touched
            .iter()
            .all(|s| s.inner.read().scan_required.is_empty())
    }
}

#[cfg(test)]
thread_local! {
    /// Lookups on this thread that had to walk the collection instead of
    /// using postings.
    static SCANNING_LOOKUPS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// What a tree stores in place of a raw key.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum StoredKeys {
    /// The SHA-256 of every key. Rows with growing keys then change leaves all
    /// over the tree. Trees published before `InOrder` stay like this.
    Digest,
    /// Keys as long as a number or a UUID are stored themselves, in order:
    /// rows with growing keys change the last leaves only. Longer ones, and
    /// those of other lengths, are stored as their SHA-256.
    InOrder,
}

/// At most 32 bytes. A lookup compares the whole raw key of the row it finds,
/// so two raw keys may share their stored bytes.
#[derive(Clone, Copy)]
struct StoredKey {
    bytes: [u8; 32],
    len: u8,
}

impl StoredKey {
    fn of(raw: &[u8], form: StoredKeys) -> Self {
        if form == StoredKeys::InOrder {
            let mut bytes = [0; 32];
            // Raw numbers are little-endian; reversed, they sort by value.
            if let Ok(number) = <[u8; 8]>::try_from(raw) {
                bytes[..8].copy_from_slice(&u64::from_le_bytes(number).to_be_bytes());
                return Self { bytes, len: 8 };
            }
            if raw.len() == 16 {
                bytes[..16].copy_from_slice(raw);
                return Self { bytes, len: 16 };
            }
        }
        Self {
            bytes: Sha256::digest(raw).into(),
            len: 32,
        }
    }
}

impl std::ops::Deref for StoredKey {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        &self.bytes[..usize::from(self.len)]
    }
}

pub(super) struct HashProjection {
    stored_keys: StoredKeys,
    uuid_columns: Arc<[String]>,
    columns: Vec<String>,
    key_bytes_max: usize,
    schema: Option<Arc<Vec<String>>>,
    pub(super) is_document: bool,
    #[cfg(test)]
    forced_digest: Option<[u8; 32]>,
}

impl HashProjection {
    fn stored_key(&self, key: &[u8]) -> StoredKey {
        #[cfg(test)]
        if let Some(bytes) = self.forced_digest {
            return StoredKey { bytes, len: 32 };
        }
        StoredKey::of(key, self.stored_keys)
    }

    /// The stored keys of `ranges` of `buf`, in the order of the tree.
    fn sorted_stored_keys(&self, buf: &[u8], ranges: &[(usize, usize)]) -> Vec<StoredKey> {
        let mut keys: Vec<StoredKey> = ranges
            .iter()
            .map(|&(start, end)| self.stored_key(&buf[start..end]))
            .collect();
        keys.sort_unstable_by(|a, b| a[..].cmp(&b[..]));
        keys.dedup_by(|a, b| a[..] == b[..]);
        keys
    }

    fn field<'a>(
        &self,
        column: &str,
        entity_id: EntityId,
        get: impl FnMut(&str) -> Option<&'a reddb_types::Value>,
    ) -> Option<std::borrow::Cow<'a, reddb_types::Value>> {
        let value = index_field_value_from_entity(column, self.is_document, entity_id, get)?;
        Some(
            super::index_store::legacy_index_uuid(&self.uuid_columns, column, value.as_ref())
                .map(std::borrow::Cow::Owned)
                .unwrap_or(value),
        )
    }
    fn raw_key(
        &self,
        entity: &UnifiedEntity,
        bytes_max: usize,
    ) -> Result<Option<Vec<u8>>, StoreError> {
        if entity.xmax != 0 {
            return Ok(None);
        }
        match (&entity.kind, &entity.data) {
            (EntityKind::TableRow { .. }, EntityData::Row(row)) => {
                if let Some(named) = &row.named {
                    bounded_hash_index_key_from(
                        &self.columns,
                        bytes_max.min(self.key_bytes_max),
                        |column| self.field(column, entity.logical_id(), |name| named.get(name)),
                    )
                } else if let Some(schema) = row.schema.as_ref().or(self.schema.as_ref()) {
                    bounded_hash_index_key_from(
                        &self.columns,
                        bytes_max.min(self.key_bytes_max),
                        |column| {
                            self.field(column, entity.logical_id(), |name| {
                                schema
                                    .iter()
                                    .position(|candidate| candidate == name)
                                    .and_then(|position| row.columns.get(position))
                            })
                        },
                    )
                } else {
                    Ok(None)
                }
            }
            (EntityKind::TimeSeriesPoint(_), EntityData::TimeSeries(ts)) => {
                bounded_hash_index_key_from(
                    &self.columns,
                    bytes_max.min(self.key_bytes_max),
                    |column| match column {
                        "metric" => Some(std::borrow::Cow::Owned(reddb_types::Value::text(
                            ts.metric.as_str(),
                        ))),
                        "timestamp_ns" | "timestamp" | "time" => Some(std::borrow::Cow::Owned(
                            reddb_types::Value::UnsignedInteger(ts.timestamp_ns),
                        )),
                        "value" => {
                            Some(std::borrow::Cow::Owned(reddb_types::Value::Float(ts.value)))
                        }
                        _ => self.field(column, entity.logical_id(), |name| ts.fields.get(name)),
                    },
                )
            }
            _ => Ok(None),
        }
    }

    /// The key a row's field snapshot projects to. `Ok(None)` when the
    /// snapshot does not carry the whole key (partial update hooks).
    fn raw_key_from_fields(
        &self,
        entity_id: EntityId,
        fields: &[(String, reddb_types::Value)],
    ) -> Result<Option<Vec<u8>>, StoreError> {
        bounded_hash_index_key_from(&self.columns, self.key_bytes_max, |column| {
            self.field(column, entity_id, |name| {
                fields
                    .iter()
                    .find(|(candidate, _)| candidate == name)
                    .map(|(_, value)| value)
            })
        })
    }

    fn probe_workspace_factor(&self) -> usize {
        if self.columns.len() > 1
            || self.columns.iter().any(|column| column.contains('.'))
            || self
                .schema
                .as_ref()
                .is_none_or(|schema| schema.iter().any(|column| column == "body"))
        {
            3
        } else {
            2
        }
    }
}

impl SecondaryIndexProjector for HashProjection {
    fn project(
        &self,
        entity: &UnifiedEntity,
        key: &mut [u8; SECONDARY_KEY_BYTES_MAX],
    ) -> Result<Option<usize>, StoreError> {
        let Some(raw) = self.raw_key(entity, self.key_bytes_max)? else {
            return Ok(None);
        };
        let stored = self.stored_key(&raw);
        key[..stored.len()].copy_from_slice(&stored);
        Ok(Some(stored.len()))
    }
}

/// The schemas a collection can have had before columns were appended to
/// reach `schema`: none, and every shorter prefix. A row's key is the same
/// under each of them. Rows that carry their own names do not consult the
/// shared schema, and a positional row keeps its columns at the same offsets,
/// with nothing where an appended column would be.
pub(super) fn earlier_schemas(schema: Option<&[String]>) -> Vec<Option<&[String]>> {
    let Some(schema) = schema else {
        return Vec::new();
    };
    std::iter::once(None)
        .chain((1..schema.len()).map(|columns| Some(&schema[..columns])))
        .collect()
}

/// Whether new trees store digests too, as before `StoredKeys::InOrder`.
fn digests_only() -> bool {
    #[cfg(test)]
    if DIGESTS_ONLY.with(std::cell::Cell::get) {
        return true;
    }
    crate::storage::unified::store::secondary_index::runtime_secondary_index_codec_version() == 2
}

#[cfg(test)]
thread_local! {
    static DIGESTS_ONLY: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

fn projection_identity(
    stored_keys: StoredKeys,
    columns: &[String],
    schema: Option<&[String]>,
    uuid_keys: bool,
    uuid_columns: &[String],
    bigint_columns: &[String],
    is_document: bool,
) -> SecondaryIndexIdentity {
    let codec_version =
        crate::storage::unified::store::secondary_index::runtime_secondary_index_codec_version();
    let mut digest = Sha256::new();
    digest.update(match codec_version {
        2 => b"runtime-current-hash-sha256-v2".as_slice(),
        _ if !uuid_keys => b"runtime-current-hash-sha256-v3".as_slice(),
        // The equality projection stores UUIDs as 16 raw bytes. Older roots
        // contain debug strings and cannot answer a miss under this identity.
        _ => b"runtime-current-hash-sha256-v4".as_slice(),
    });
    if stored_keys == StoredKeys::InOrder {
        digest.update(b"short-keys-in-order-v1");
    }
    if is_document && columns.iter().any(|name| name == "id") {
        // Older persisted Document(id) trees omitted documents without a JSON `"id"` key.
        digest.update(b"doc-logical-id-v1");
    }
    for (position, name) in columns.iter().enumerate() {
        if uuid_columns.contains(name) {
            digest.update(b"uuid-16");
            digest.update((position as u64).to_le_bytes());
        }
        if bigint_columns.contains(name) {
            digest.update(b"bigint-8");
            digest.update((position as u64).to_le_bytes());
        }
    }
    digest.update([u8::from(schema.is_some())]);
    for names in [columns, schema.unwrap_or(&[])] {
        digest.update((names.len() as u64).to_le_bytes());
        for name in names {
            digest.update((name.len() as u64).to_le_bytes());
            digest.update(name.as_bytes());
        }
    }
    SecondaryIndexIdentity {
        codec_version,
        definition: digest.finalize().into(),
    }
}

/// Number of 128-byte-padded reader lock slots protecting each
/// `RuntimeHashIndex`'s weak secondary-tree cache (`16` on 64-bit servers so
/// 8+ concurrent `c1` point readers never contend on a shared lock word; `1`
/// on 32-bit embedded builds, `B-105`).
#[cfg(target_pointer_width = "64")]
const SECONDARY_CACHE_LOCK_SLOTS: usize = 16;
#[cfg(not(target_pointer_width = "64"))]
const SECONDARY_CACHE_LOCK_SLOTS: usize = 1;

static NEXT_SECONDARY_CACHE_SLOT: AtomicUsize = AtomicUsize::new(0);

#[inline]
fn current_secondary_cache_slot() -> usize {
    if SECONDARY_CACHE_LOCK_SLOTS == 1 {
        0
    } else {
        thread_local! {
            static SLOT: usize = NEXT_SECONDARY_CACHE_SLOT
                .fetch_add(1, AtomicOrdering::Relaxed)
                & (SECONDARY_CACHE_LOCK_SLOTS - 1);
        }
        SLOT.with(|&idx| idx)
    }
}

#[repr(align(128))]
struct SecondaryCacheReadSlot(parking_lot::RwLock<()>);

/// Reader-sharded `RwLock` for [`CachedSecondaryTree`] (`B-105`). Readers lock
/// only their thread-assigned 128-byte slot; writers lock all slots in strict
/// ascending order `0..SECONDARY_CACHE_LOCK_SLOTS`.
struct SecondaryCacheRwLock<T> {
    slots: Box<[SecondaryCacheReadSlot]>,
    data: UnsafeCell<T>,
}

// SAFETY: Shared `&T` access holds one slot's read guard (excluding writers);
// exclusive `&mut T` access holds every slot's write guard simultaneously.
unsafe impl<T: Send> Send for SecondaryCacheRwLock<T> {}
unsafe impl<T: Send + Sync> Sync for SecondaryCacheRwLock<T> {}

impl<T> SecondaryCacheRwLock<T> {
    fn new(value: T) -> Self {
        Self {
            slots: (0..SECONDARY_CACHE_LOCK_SLOTS)
                .map(|_| SecondaryCacheReadSlot(parking_lot::RwLock::new(())))
                .collect::<Vec<_>>()
                .into_boxed_slice(),
            data: UnsafeCell::new(value),
        }
    }

    #[inline]
    fn with_read<R>(&self, f: impl FnOnce(&T) -> R) -> R {
        let _guard = self.slots[current_secondary_cache_slot()].0.read();
        // SAFETY: Holding any slot read guard excludes all writers.
        f(unsafe { &*self.data.get() })
    }

    #[inline]
    fn with_write<R>(&self, f: impl FnOnce(&mut T) -> R) -> R {
        let mut guards = Vec::with_capacity(self.slots.len());
        for slot in self.slots.iter() {
            guards.push(slot.0.write());
        }
        // SAFETY: Holding all slot write guards in ascending order guarantees
        // exclusive access against all readers and all other writers.
        let out = f(unsafe { &mut *self.data.get() });
        drop(guards);
        out
    }
}

/// Generation-pinned weak handle to a collection's published secondary B-tree
/// (`B-105`). Stores only `Weak<BTree>` so retired trees drop straight to
/// `Arc::strong_count == 1` for immediate page reclamation.
struct CachedSecondaryTree {
    store_ptr: usize,
    backing_revision: u64,
    secondary_epoch: u64,
    hash_generation: u64,
    tree: Weak<crate::storage::engine::BTree>,
    data: Weak<crate::storage::engine::BTree>,
}

struct RuntimeHashIndex {
    runtime: Weak<RuntimeInner>,
    collection: String,
    name: String,
    identity: SecondaryIndexIdentity,
    projection: Arc<HashProjection>,
    join_index: Option<(String, SecondaryIndexIdentity)>,
    /// Rows removed since the published index was built. Their postings
    /// dangle by construction and say nothing about the rest of the index.
    retired: parking_lot::RwLock<std::collections::HashSet<EntityId>>,
    retired_count: CacheAligned<std::sync::atomic::AtomicUsize>,
    overlay: OverlayHash,
    /// Seqlock generation: even when stable, odd while `clear_retired` is
    /// resetting `retired` and `overlay` after a checkpoint publication.
    /// Unfenced lookups verify `g1 == g2 && (g1 & 1) == 0` around reading the
    /// tree/overlay so they never mix pre- and post-checkpoint state (`M-14`).
    generation: CacheAligned<std::sync::atomic::AtomicU64>,
    /// Reader-sharded weak cache of the published secondary B-tree handle
    /// (`B-105`), avoiding global `btree_indices.read()` + `key_indices.read()`
    /// + data `Arc::clone` contention on every published point read.
    cached_secondary: SecondaryCacheRwLock<Option<CachedSecondaryTree>>,
}

/// Attempts of a lookup without the publication lock before it takes it.
const UNFENCED_ATTEMPTS: usize = 3;

/// What a lookup without the publication lock found.
enum Unfenced {
    Found(Vec<EntityId>),
    /// A checkpoint reset the overlay during the reads: try again.
    Retry,
    /// Only the fenced lookup can answer.
    Fenced,
}

enum UnfencedEntities {
    Done,
    /// A checkpoint reset the overlay during the reads: try again.
    Retry,
    /// Caller should fall back to `lookup` + `try_get` (fenced path or large bucket).
    Fallback,
}

/// True while no row of the collection is on disk: it has no base, or the
/// empty one the catalog records for a table when it is created. A table that
/// crashes before its first checkpoint reopens with that empty base and every
/// row replayed into memory, exactly like a table with no base at all.
pub(super) fn no_rows_on_disk(manager: &crate::storage::unified::SegmentManager) -> bool {
    manager.backing_root_page().unwrap_or(0) == 0
}

fn read_error(error: impl std::fmt::Display) -> HashIndexError {
    HashIndexError::Read(error.to_string())
}

fn storage_error(error: StoreError) -> HashIndexError {
    match error {
        StoreError::ReadLimitExceeded {
            required_bytes,
            limit_bytes,
        } => HashIndexError::ReadLimit {
            required_bytes,
            limit_bytes,
        },
        other => read_error(other),
    }
}

impl PagedHashIndex for RuntimeHashIndex {
    fn note_retired(&self, entity_id: EntityId) {
        let mut retired = self.retired.write();
        if retired.insert(entity_id) {
            self.retired_count
                .0
                .store(retired.len(), std::sync::atomic::Ordering::Release);
        }
    }

    fn clear_retired(&self, deferred: crate::storage::unified::hash_index::DeferredRows<'_>) {
        use crate::storage::unified::hash_index::DeferredRows;
        use std::sync::atomic::Ordering;
        if matches!(deferred, DeferredRows::Unknown) {
            return;
        }
        // Seqlock write begin: transition generation to odd so lock-free readers
        // retry instead of mixing pre- and post-checkpoint overlay state.
        self.generation.0.fetch_add(1, Ordering::AcqRel);
        self.cached_secondary.with_write(|slot| {
            *slot = None;
        });
        match deferred {
            DeferredRows::None => {
                let mut retired = self.retired.write();
                retired.clear();
                self.retired_count.0.store(0, Ordering::Release);
                drop(retired);
                self.overlay.clear_all();
            }
            DeferredRows::Unknown => unreachable!(),
            DeferredRows::Rows(rows) => {
                let mut retired = self.retired.write();
                retired.retain(|id| rows.contains(id));
                self.retired_count.0.store(retired.len(), Ordering::Release);
                drop(retired);
                self.overlay.retain_deferred(rows);
            }
        }
        // Seqlock write end: transition generation back to even.
        self.generation.0.fetch_add(1, Ordering::Release);
    }

    fn overlay_insert(&self, entity_id: EntityId, fields: &[(String, reddb_types::Value)]) {
        match self.projection.raw_key_from_fields(entity_id, fields) {
            Ok(Some(key)) => self.overlay.insert(key, entity_id),
            // A partial snapshot says nothing about the whole key.
            Ok(None) => {}
            Err(_) => self.overlay.require_scan(entity_id),
        }
    }

    fn overlay_delete(&self, entity_id: EntityId, fields: &[(String, reddb_types::Value)]) {
        match self.projection.raw_key_from_fields(entity_id, fields) {
            Ok(Some(_)) => self.overlay.remove(entity_id),
            // Update hooks also publish one changed column at a time; a partial
            // key must not erase the full-row projection `overlay_update` set.
            Ok(None) => {}
            Err(_) => self.overlay.require_scan(entity_id),
        }
    }

    fn overlay_update(
        &self,
        entity_id: EntityId,
        old_fields: &[(String, reddb_types::Value)],
        new_fields: &[(String, reddb_types::Value)],
    ) {
        let old_key = self.projection.raw_key_from_fields(entity_id, old_fields);
        let new_key = self.projection.raw_key_from_fields(entity_id, new_fields);
        match (old_key, new_key) {
            (Ok(old), Ok(new)) if old == new => {}
            (_, Ok(Some(key))) => self.overlay.insert(key, entity_id),
            (_, Ok(None)) => self.overlay.remove(entity_id),
            (_, Err(_)) => self.overlay.require_scan(entity_id),
        }
    }

    fn try_lookup_fast_with(&self, key: &[u8], visit: &mut dyn FnMut(&[EntityId])) -> bool {
        use std::sync::atomic::Ordering;
        let g1 = self.generation.0.load(Ordering::Acquire);
        if (g1 & 1) != 0 || !self.overlay.holds_every_row() || !self.overlay.is_authoritative() {
            return false;
        }
        let mut stack_ids = [EntityId::new(0); 4];
        let mut stack_len = 0usize;
        let mut spill: Option<Vec<EntityId>> = None;
        self.overlay.with_postings(key, |slice| {
            if slice.len() <= stack_ids.len() {
                stack_ids[..slice.len()].copy_from_slice(slice);
                stack_len = slice.len();
            } else {
                spill = Some(slice.to_vec());
            }
        });
        if self.generation.0.load(Ordering::Acquire) != g1 {
            return false;
        }
        if let Some(ref v) = spill {
            visit(v);
        } else {
            visit(&stack_ids[..stack_len]);
        }
        true
    }

    fn try_contains_key(&self, key: &[u8]) -> Option<bool> {
        use std::sync::atomic::Ordering;
        let g1 = self.generation.0.load(Ordering::Acquire);
        if (g1 & 1) != 0 || !self.overlay.is_authoritative() {
            return None;
        }
        if self.overlay.contains_key(key) {
            return Some(true);
        }
        let published_disjoint = self.overlay.holds_every_row()
            || self
                .overlay
                .published_disjoint_from_packed_i64(key, &[(0, key.len())]);
        if !published_disjoint {
            return None;
        }
        if self.generation.0.load(Ordering::Acquire) != g1 {
            return None;
        }
        Some(false)
    }

    fn precheck_published_packed(
        &self,
        buf: &[u8],
        ranges: &[(usize, usize)],
    ) -> PublishedPackedPrecheck {
        use std::sync::atomic::Ordering;
        let g1 = self.generation.0.load(Ordering::Acquire);
        if (g1 & 1) != 0 || !self.overlay.is_authoritative() {
            return PublishedPackedPrecheck::MaybePresent;
        }
        if ranges.is_empty()
            || self.overlay.holds_every_row()
            || self.overlay.published_disjoint_from_packed_i64(buf, ranges)
        {
            return if self.generation.0.load(Ordering::Acquire) == g1
                && self.overlay.is_authoritative()
            {
                PublishedPackedPrecheck::CleanAtGeneration(g1)
            } else {
                PublishedPackedPrecheck::MaybePresent
            };
        }
        // Overlapping keys or cold reopen: compute & sort stored keys and probe the
        // published secondary B-tree OFF-LOCK via `SortedProbe::has_prefix`,
        // dropping the `Arc<BTree>` immediately before acquiring any write lock.
        let Some(inner) = self.runtime.upgrade() else {
            return PublishedPackedPrecheck::MaybePresent;
        };
        let runtime = RedDBRuntime {
            inner,
            background_tasks: None,
        };
        let store = runtime.db().store();
        let Some(index) =
            store.secondary_index_unfenced(&self.collection, &self.name, &self.identity)
        else {
            return PublishedPackedPrecheck::MaybePresent;
        };
        let keys = self.projection.sorted_stored_keys(buf, ranges);
        let present = index.any_key_present_sorted(keys.iter().map(|key| &key[..]));
        drop(index);
        match present {
            Ok(false)
                if self.generation.0.load(Ordering::Acquire) == g1
                    && self.overlay.is_authoritative() =>
            {
                PublishedPackedPrecheck::CleanAtGeneration(g1)
            }
            _ => PublishedPackedPrecheck::MaybePresent,
        }
    }

    fn try_any_key_present_packed_overlay_at(
        &self,
        buf: &[u8],
        ranges: &[(usize, usize)],
        expected_generation: u64,
    ) -> Option<bool> {
        use std::sync::atomic::Ordering;
        let g1 = self.generation.0.load(Ordering::Acquire);
        if g1 != expected_generation || (g1 & 1) != 0 || !self.overlay.is_authoritative() {
            return None;
        }
        if self.overlay.any_key_present_packed(buf, ranges) {
            return Some(true);
        }
        (self.generation.0.load(Ordering::Acquire) == g1).then_some(false)
    }

    fn try_any_key_present_packed(&self, buf: &[u8], ranges: &[(usize, usize)]) -> Option<bool> {
        use std::sync::atomic::Ordering;
        let g1 = self.generation.0.load(Ordering::Acquire);
        if (g1 & 1) != 0 || !self.overlay.is_authoritative() {
            return None;
        }
        if self.overlay.any_key_present_packed(buf, ranges) {
            return Some(true);
        }
        if self.overlay.holds_every_row()
            || self.overlay.published_disjoint_from_packed_i64(buf, ranges)
        {
            return (self.generation.0.load(Ordering::Acquire) == g1).then_some(false);
        }
        // Post-checkpoint fallback when keys overlap the published range or on
        // cold reopen: pin once and probe sorted keys via `SortedProbe`.
        let inner = self.runtime.upgrade()?;
        let runtime = RedDBRuntime {
            inner,
            background_tasks: None,
        };
        let store = runtime.db().store();
        let index = store.secondary_index_unfenced(&self.collection, &self.name, &self.identity)?;
        let keys = self.projection.sorted_stored_keys(buf, ranges);
        let present = index
            .any_key_present_sorted(keys.iter().map(|key| &key[..]))
            .ok()?;
        drop(index);
        if present {
            return Some(true);
        }
        (self.generation.0.load(Ordering::Acquire) == g1).then_some(false)
    }

    fn overlay_insert_columnar_batch(
        &self,
        ids: &[EntityId],
        schema: &[String],
        rows: &[Vec<reddb_types::Value>],
    ) -> bool {
        if ids.is_empty() || rows.is_empty() {
            return true;
        }
        if self.projection.is_document
            || self.projection.columns.is_empty()
            || self.projection.columns.iter().any(|c| c.contains('.'))
        {
            return false;
        }
        let mut slots = Vec::with_capacity(self.projection.columns.len());
        for col in &self.projection.columns {
            let Some(pos) = schema.iter().position(|s| s == col) else {
                // Column absent from this batch's schema: matches `raw_key_from_fields -> Ok(None)`.
                return true;
            };
            slots.push(pos);
        }
        let mut buf = Vec::with_capacity(ids.len() * 16);
        let mut ranges = Vec::with_capacity(ids.len());
        let mut valid_ids = Vec::with_capacity(ids.len());
        if slots.len() == 1 {
            let col = &self.projection.columns[0];
            let slot = slots[0];
            let has_uuid_col = self.projection.uuid_columns.iter().any(|u| u == col);
            let mut stack = [0u8; 16];
            for (&entity_id, vals) in ids.iter().zip(rows.iter()) {
                let Some(raw_val) = vals.get(slot) else {
                    continue;
                };
                let legacy = if has_uuid_col {
                    super::index_store::legacy_index_uuid(
                        &self.projection.uuid_columns,
                        col,
                        raw_val,
                    )
                } else {
                    None
                };
                let val = legacy.as_ref().unwrap_or(raw_val);
                let key = super::index_store::value_to_bytes_cow(val, &mut stack);
                if key.len() > self.projection.key_bytes_max {
                    self.overlay.require_scan(entity_id);
                } else {
                    let start = buf.len();
                    buf.extend_from_slice(&key);
                    ranges.push((start, buf.len()));
                    valid_ids.push(entity_id);
                }
            }
        } else {
            for (&entity_id, vals) in ids.iter().zip(rows.iter()) {
                match bounded_hash_index_key_from(
                    &self.projection.columns,
                    self.projection.key_bytes_max,
                    |column| {
                        let idx = self.projection.columns.iter().position(|c| c == column)?;
                        let raw_val = vals.get(slots[idx])?;
                        Some(
                            super::index_store::legacy_index_uuid(
                                &self.projection.uuid_columns,
                                column,
                                raw_val,
                            )
                            .map(std::borrow::Cow::Owned)
                            .unwrap_or(std::borrow::Cow::Borrowed(raw_val)),
                        )
                    },
                ) {
                    Ok(Some(key)) => {
                        let start = buf.len();
                        buf.extend_from_slice(&key);
                        ranges.push((start, buf.len()));
                        valid_ids.push(entity_id);
                    }
                    Ok(None) => {}
                    Err(_) => self.overlay.require_scan(entity_id),
                }
            }
        }
        if !ranges.is_empty() {
            self.overlay.insert_packed_batch(
                &buf,
                &ranges,
                &valid_ids,
                self.projection.key_bytes_max,
            );
        }
        true
    }

    fn overlay_insert_raw(&self, key: &[u8], entity_id: EntityId) {
        if key.len() > self.projection.key_bytes_max {
            self.overlay.require_scan(entity_id);
        } else {
            self.overlay.insert(key.to_vec(), entity_id);
        }
    }

    fn overlay_delete_raw(&self, entity_id: EntityId) {
        self.overlay.remove(entity_id);
    }

    fn overlay_insert_packed_batch(&self, buf: &[u8], ranges: &[(usize, usize)], ids: &[EntityId]) {
        self.overlay
            .insert_packed_batch(buf, ranges, ids, self.projection.key_bytes_max);
    }

    fn memory_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
            + std::mem::size_of::<HashProjection>()
            + 32 // Arc control blocks for the provider and projection.
            + self.collection.len()
            + self.name.len()
            + self.join_index.as_ref().map_or(0, |(name, _)| name.len())
            + self
                .projection
                .columns
                .iter()
                .map(|s| s.len() + 24)
                .sum::<usize>()
            + self.projection.schema.as_ref().map_or(0, |schema| {
                schema.iter().map(|s| s.len() + 24).sum::<usize>()
            })
            + self.overlay.memory_bytes()
    }

    fn try_lookup_entities_with(
        &self,
        runtime: &RedDBRuntime,
        manager: &crate::storage::unified::SegmentManager,
        key: &[u8],
        visit: &mut dyn FnMut(&UnifiedEntity) -> bool,
    ) -> Result<Option<()>, HashIndexError> {
        let ceiling = usize::try_from(runtime.memory_accounting().budget().resolved_bytes / 4)
            .unwrap_or(usize::MAX)
            .max(1);
        let mut limit = ceiling.min(64 * 1024);
        loop {
            match self.try_lookup_entities_with_limit(runtime, manager, key, limit, visit) {
                Err(HashIndexError::ReadLimit { required_bytes, .. })
                    if required_bytes > limit && required_bytes <= ceiling =>
                {
                    limit = required_bytes;
                }
                result => return result,
            }
        }
    }

    fn lookup(&self, key: &[u8]) -> Result<HashCandidates, HashIndexError> {
        let inner = self
            .runtime
            .upgrade()
            .ok_or_else(|| read_error("runtime closed"))?;
        let runtime = RedDBRuntime {
            inner,
            background_tasks: None,
        };
        // Small lookups start with a bounded allowance. A row can be larger
        // than its indexed key, so retry the exact reported decode requirement
        // up to the per-row share of the process budget.
        let ceiling = usize::try_from(runtime.memory_accounting().budget().resolved_bytes / 4)
            .unwrap_or(usize::MAX)
            .max(1);
        let mut limit = ceiling.min(64 * 1024);
        loop {
            match self.lookup_with_limit(&runtime, key, limit) {
                Err(HashIndexError::ReadLimit { required_bytes, .. })
                    if required_bytes > limit && required_bytes <= ceiling =>
                {
                    limit = required_bytes;
                }
                result => return result,
            }
        }
    }

    fn lookup_join_batch(
        &self,
        keys: &[JoinHashKey],
    ) -> Result<Option<JoinHashCandidates>, HashIndexError> {
        self.join_postings(keys)
    }

    fn lookup_integer_range(
        &self,
        keys: std::ops::RangeInclusive<i64>,
    ) -> Result<Option<HashCandidates>, HashIndexError> {
        let Some(key_count) =
            crate::storage::unified::hash_index::bounded_integer_range_size(&keys)
        else {
            return Ok(None);
        };
        let inner = self
            .runtime
            .upgrade()
            .ok_or_else(|| read_error("runtime closed"))?;
        let runtime = RedDBRuntime {
            inner,
            background_tasks: None,
        };
        let store = runtime.db().store();
        let manager = store
            .get_collection(&self.collection)
            .ok_or_else(|| read_error("indexed collection missing"))?;
        let read_bytes_max = 64 * 1024;
        let Some(_scratch) = runtime
            .try_reserve_query_buffer(read_bytes_max * self.projection.probe_workspace_factor())
        else {
            return Ok(None);
        };
        let Some(output) = runtime
            .try_reserve_query_buffer_from_sample(key_count * std::mem::size_of::<EntityId>())
        else {
            return Ok(None);
        };
        let mut ids = Vec::with_capacity(key_count);
        for value in keys {
            let key = value.to_le_bytes();
            let matches =
                |entity: &UnifiedEntity| self.matches_probe_key(entity, &key, read_bytes_max);
            match self.unfenced_lookup(&store, &manager, &key, &matches, read_bytes_max) {
                Ok(Unfenced::Found(postings)) if postings.len() <= key_count - ids.len() => {
                    ids.extend(postings);
                }
                Ok(_) | Err(HashIndexError::ReadLimit { .. }) => return Ok(None),
                Err(error) => return Err(error),
            }
        }
        // Keep the same physical ID order as the merged collection scan.
        ids.sort_unstable();
        ids.dedup();
        Ok(Some(HashCandidates::owned(ids, Box::new(output))))
    }
}

impl RuntimeHashIndex {
    /// Resolve this index's published secondary B-tree for an unfenced
    /// candidate probe (`B-105`), hitting the per-index reader-sharded weak
    /// cache on steady-state reads so concurrent point readers never touch
    /// `UnifiedStore::btree_indices` or `key_indices`.
    ///
    /// Invalidates immediately whenever `manager.backing_revision()`,
    /// `secondary_index_mutation_epoch()`, `self.generation`, `store_ptr`, or
    /// the data tree's liveness (`data.strong_count() > 0`) changes.
    fn resolve_published_secondary_for_candidates(
        &self,
        store: &crate::storage::unified::UnifiedStore,
        manager: &crate::storage::unified::SegmentManager,
        generation: u64,
    ) -> Option<SecondaryIndexRead> {
        use std::sync::atomic::Ordering;
        let store_ptr = store as *const crate::storage::unified::UnifiedStore as usize;
        let backing_revision = manager.backing_revision();
        let secondary_epoch = secondary_index_mutation_epoch();

        if let Some(tree) = self.cached_secondary.with_read(|slot| {
            let entry = slot.as_ref()?;
            if entry.store_ptr == store_ptr
                && entry.backing_revision == backing_revision
                && entry.secondary_epoch == secondary_epoch
                && entry.hash_generation == generation
                && entry.data.strong_count() > 0
            {
                entry.tree.upgrade()
            } else {
                None
            }
        }) {
            return Some(SecondaryIndexRead::new(tree));
        }

        let Some((tree, tree_weak, data_weak)) = store.resolve_secondary_index_unfenced_handles(
            &self.collection,
            &self.name,
            &self.identity,
        ) else {
            self.cached_secondary.with_write(|slot| {
                *slot = None;
            });
            return None;
        };

        if manager.backing_revision() == backing_revision
            && secondary_index_mutation_epoch() == secondary_epoch
            && self.generation.0.load(Ordering::Acquire) == generation
        {
            self.cached_secondary.with_write(|slot| {
                *slot = Some(CachedSecondaryTree {
                    store_ptr,
                    backing_revision,
                    secondary_epoch,
                    hash_generation: generation,
                    tree: tree_weak,
                    data: data_weak,
                });
            });
        }
        Some(SecondaryIndexRead::new(tree))
    }

    fn matches_probe_key(
        &self,
        entity: &UnifiedEntity,
        key: &[u8],
        read_bytes_max: usize,
    ) -> Result<bool, HashIndexError> {
        let required_bytes = crate::storage::unified::memory_size::entity_bytes(entity);
        if required_bytes > read_bytes_max {
            return Err(HashIndexError::ReadLimit {
                required_bytes,
                limit_bytes: read_bytes_max,
            });
        }
        Ok(self
            .projection
            .raw_key(entity, read_bytes_max)
            .map_err(storage_error)?
            .as_deref()
            == Some(key))
    }

    /// The postings path of the fenced lookup, without the publication lock.
    ///
    /// A checkpoint publishes the new index and only then resets the overlay
    /// and the retired rows, bumping `generation` first. The published tree is
    /// read first and released before any row is read, so a reader never keeps
    /// a checkpoint's delta waiting for its tree; the overlay and the retired
    /// rows are read next, and an unchanged generation proves they belong with
    /// that tree (the overlay still holds every change the tree may lack). A
    /// row this read cannot vouch for sends the lookup to the fenced path.
    fn unfenced_lookup(
        &self,
        store: &crate::storage::unified::UnifiedStore,
        manager: &crate::storage::unified::SegmentManager,
        key: &[u8],
        matches: &dyn Fn(&UnifiedEntity) -> Result<bool, HashIndexError>,
        read_bytes_max: usize,
    ) -> Result<Unfenced, HashIndexError> {
        use std::sync::atomic::Ordering;
        let generation = self.generation.0.load(Ordering::Acquire);
        if (generation & 1) != 0 {
            return Ok(Unfenced::Retry);
        }
        // Before the first checkpoint, the sharded overlay holds 100% of every
        // row in the collection: answer directly without taking
        // `vault_publication_lock`, opening the pager, or hashing with SHA-256.
        let mut candidates = Vec::new();
        let (untouched_published, retired) =
            if self.overlay.holds_every_row() && no_rows_on_disk(manager) {
                if !self.overlay.is_authoritative() {
                    return Ok(Unfenced::Fenced);
                }
                let mut reserve_err = None;
                self.overlay.with_postings(key, |ids| {
                    if let Err(err) = candidates.try_reserve(ids.len()) {
                        reserve_err = Some(err);
                    } else {
                        candidates.extend_from_slice(ids);
                    }
                });
                if let Some(err) = reserve_err {
                    return Err(read_error(err));
                }
                (0usize, Vec::new())
            } else {
                let Some(index) =
                    self.resolve_published_secondary_for_candidates(store, manager, generation)
                else {
                    return Ok(Unfenced::Fenced);
                };
                index
                    .collect_candidates_borrowed(&self.projection.stored_key(key), &mut candidates)
                    .map_err(storage_error)?;
                drop(index);
                if !self.overlay.is_authoritative() {
                    return Ok(Unfenced::Fenced);
                }
                // Snapshot `retired` BEFORE probing `overlay.with_postings(key)`:
                // an update inserts `new_id` into the overlay BEFORE calling
                // `note_retired(old_id)`. Therefore any `old_id` already retired
                // here has its replacement already visible in `with_postings`; if
                // a candidate disappears from `manager` because it was retired
                // AFTER this point, we must retry rather than return an empty hit.
                let retired_before: Vec<EntityId> =
                    if self.retired_count.0.load(Ordering::Acquire) == 0 || candidates.is_empty() {
                        Vec::new()
                    } else {
                        let retired = self.retired.read();
                        candidates
                            .iter()
                            .copied()
                            .filter(|id| retired.contains(id))
                            .collect()
                    };
                candidates.retain(|id| !self.overlay.is_touched(*id));
                let untouched_published = candidates.len();
                let mut reserve_err = None;
                self.overlay.with_postings(key, |ids| {
                    if let Err(err) = candidates.try_reserve(ids.len()) {
                        reserve_err = Some(err);
                    } else {
                        candidates.extend_from_slice(ids);
                    }
                });
                if let Some(err) = reserve_err {
                    return Err(read_error(err));
                }
                (untouched_published, retired_before)
            };
        if self.generation.0.load(Ordering::Acquire) != generation {
            return Ok(Unfenced::Retry);
        }
        let mut ids = Vec::new();
        for (position, id) in candidates.iter().enumerate() {
            // Borrow resident entities zero-copy via `get_with`; fall back to
            // `try_get` only when the row is cold on disk.
            enum ProbeOutcome {
                Fenced,
                Matched(EntityId),
                Skipped,
            }
            let resident = manager.get_with(*id, |entity| {
                if position < untouched_published && entity.xmax != 0 {
                    Ok(ProbeOutcome::Fenced)
                } else if matches(entity)? {
                    Ok(ProbeOutcome::Matched(entity.id))
                } else {
                    Ok(ProbeOutcome::Skipped)
                }
            });
            match resident {
                Some(Ok(ProbeOutcome::Fenced)) => return Ok(Unfenced::Fenced),
                Some(Ok(ProbeOutcome::Matched(matched_id))) => {
                    ids.try_reserve(1).map_err(read_error)?;
                    ids.push(matched_id);
                }
                Some(Ok(ProbeOutcome::Skipped)) => {}
                Some(Err(err)) => return Err(err),
                None => match manager
                    .try_get(*id, read_bytes_max)
                    .map_err(storage_error)?
                {
                    Some(entity) if position < untouched_published && entity.xmax != 0 => {
                        return Ok(Unfenced::Fenced);
                    }
                    Some(entity) => {
                        if matches(&entity)? {
                            ids.try_reserve(1).map_err(read_error)?;
                            ids.push(entity.id);
                        }
                    }
                    None if position < untouched_published && retired.contains(id) => {}
                    None if position >= untouched_published
                        || (self.retired_count.0.load(Ordering::Acquire) > 0
                            && self.retired.read().contains(id)) =>
                    {
                        return Ok(Unfenced::Retry);
                    }
                    None => return Ok(Unfenced::Fenced),
                },
            }
        }
        Ok(Unfenced::Found(ids))
    }

    /// Lock-free-fingerprint probe scratch reservation (`M-14`).
    ///
    /// Avoids acquiring the global `memory_reservations` mutex and walking all
    /// collections/indexes on steady-state reads when no non-query memory pool
    /// or pending mutation reservation changed since the last exact sample,
    /// falling back to full `reserve_index_probe_with_limit` whenever anything
    /// changed or headroom is tight.
    fn reserve_index_probe_fast(
        &self,
        runtime: &RedDBRuntime,
        limit: usize,
    ) -> Result<(super::memory_admission::QueryBufferReservation, usize), HashIndexError> {
        use std::sync::atomic::Ordering;
        let scratch = limit.saturating_mul(self.projection.probe_workspace_factor());
        if !runtime
            .inner
            .accounting_has_pending_reservations
            .load(Ordering::Acquire)
        {
            let cached = runtime
                .inner
                .last_accounting_fingerprint
                .load(Ordering::Acquire);
            if cached != 0 && cached == runtime.accounting_state_fingerprint() {
                if let Some(reservation) = runtime.try_reserve_query_buffer_from_sample(scratch) {
                    return Ok((reservation, limit));
                }
            }
        }
        runtime
            .reserve_index_probe_with_limit(limit, self.projection.probe_workspace_factor())
            .map_err(read_error)
    }

    /// Reserve candidate output bytes right after `reserve_index_probe_fast`
    /// already validated accounting in this call, falling back to a full
    /// refresh only when sampled headroom is tight.
    fn reserve_output_buffer_fast(
        runtime: &RedDBRuntime,
        bytes: usize,
    ) -> Option<super::memory_admission::QueryBufferReservation> {
        runtime
            .try_reserve_query_buffer_from_sample(bytes)
            .or_else(|| runtime.try_reserve_query_buffer(bytes))
    }

    /// Single-pass unfenced point lookup delivering verified matching entities
    /// straight to `visit` in ascending `EntityId` order (`M-14`).
    fn try_lookup_entities_with_limit(
        &self,
        runtime: &RedDBRuntime,
        manager: &crate::storage::unified::SegmentManager,
        key: &[u8],
        limit: usize,
        visit: &mut dyn FnMut(&UnifiedEntity) -> bool,
    ) -> Result<Option<()>, HashIndexError> {
        let store = runtime.db().store();
        let (_scratch, read_bytes_max) = self.reserve_index_probe_fast(runtime, limit)?;
        let matches = |entity: &UnifiedEntity| self.matches_probe_key(entity, key, read_bytes_max);
        for _ in 0..UNFENCED_ATTEMPTS {
            match self.unfenced_lookup_entities(
                &store,
                manager,
                key,
                &matches,
                read_bytes_max,
                visit,
            )? {
                UnfencedEntities::Done => return Ok(Some(())),
                UnfencedEntities::Retry => continue,
                UnfencedEntities::Fallback => return Ok(None),
            }
        }
        Ok(None)
    }

    fn unfenced_lookup_entities(
        &self,
        store: &crate::storage::unified::UnifiedStore,
        manager: &crate::storage::unified::SegmentManager,
        key: &[u8],
        matches: &dyn Fn(&UnifiedEntity) -> Result<bool, HashIndexError>,
        read_bytes_max: usize,
        visit: &mut dyn FnMut(&UnifiedEntity) -> bool,
    ) -> Result<UnfencedEntities, HashIndexError> {
        use std::sync::atomic::Ordering;
        const MULTI_CANDIDATE_INLINE_MAX: usize = 8;

        let generation = self.generation.0.load(Ordering::Acquire);
        if (generation & 1) != 0 {
            return Ok(UnfencedEntities::Retry);
        }
        let mut candidates = Vec::new();
        let (untouched_published, retired) =
            if self.overlay.holds_every_row() && no_rows_on_disk(manager) {
                if !self.overlay.is_authoritative() {
                    return Ok(UnfencedEntities::Fallback);
                }
                let mut reserve_err = None;
                self.overlay.with_postings(key, |ids| {
                    if let Err(err) = candidates.try_reserve(ids.len()) {
                        reserve_err = Some(err);
                    } else {
                        candidates.extend_from_slice(ids);
                    }
                });
                if let Some(err) = reserve_err {
                    return Err(read_error(err));
                }
                (0usize, Vec::new())
            } else {
                let Some(index) =
                    self.resolve_published_secondary_for_candidates(store, manager, generation)
                else {
                    return Ok(UnfencedEntities::Fallback);
                };
                index
                    .collect_candidates_borrowed(&self.projection.stored_key(key), &mut candidates)
                    .map_err(storage_error)?;
                drop(index);
                if !self.overlay.is_authoritative() {
                    return Ok(UnfencedEntities::Fallback);
                }
                let retired_before: Vec<EntityId> =
                    if self.retired_count.0.load(Ordering::Acquire) == 0 || candidates.is_empty() {
                        Vec::new()
                    } else {
                        let retired = self.retired.read();
                        candidates
                            .iter()
                            .copied()
                            .filter(|id| retired.contains(id))
                            .collect()
                    };
                candidates.retain(|id| !self.overlay.is_touched(*id));
                let untouched_published = candidates.len();
                let mut reserve_err = None;
                self.overlay.with_postings(key, |ids| {
                    if let Err(err) = candidates.try_reserve(ids.len()) {
                        reserve_err = Some(err);
                    } else {
                        candidates.extend_from_slice(ids);
                    }
                });
                if let Some(err) = reserve_err {
                    return Err(read_error(err));
                }
                (untouched_published, retired_before)
            };
        if self.generation.0.load(Ordering::Acquire) != generation {
            return Ok(UnfencedEntities::Retry);
        }
        if candidates.is_empty() {
            return Ok(UnfencedEntities::Done);
        }

        // Common single-candidate path (PK / unique point lookups): verify and
        // deliver `&UnifiedEntity` directly with zero extra `Vec` allocation,
        // zero cloning, and zero second primary B-tree lookup.
        if candidates.len() == 1 {
            let id = candidates[0];
            let is_published = untouched_published == 1;
            enum SingleOutcome {
                Fallback,
                Done,
            }
            let resident = manager.get_with(id, |entity| {
                if is_published && entity.xmax != 0 {
                    Ok(SingleOutcome::Fallback)
                } else {
                    if matches(entity)? {
                        let _ = visit(entity);
                    }
                    Ok(SingleOutcome::Done)
                }
            });
            return match resident {
                Some(Ok(SingleOutcome::Fallback)) => Ok(UnfencedEntities::Fallback),
                Some(Ok(SingleOutcome::Done)) => Ok(UnfencedEntities::Done),
                Some(Err(err)) => Err(err),
                None => match manager.try_get(id, read_bytes_max).map_err(storage_error)? {
                    Some(entity) if is_published && entity.xmax != 0 => {
                        Ok(UnfencedEntities::Fallback)
                    }
                    Some(entity) => {
                        if matches(&entity)? {
                            let _ = visit(&entity);
                        }
                        Ok(UnfencedEntities::Done)
                    }
                    None if is_published && retired.contains(&id) => Ok(UnfencedEntities::Done),
                    None if !is_published
                        || (self.retired_count.0.load(Ordering::Acquire) > 0
                            && self.retired.read().contains(&id)) =>
                    {
                        Ok(UnfencedEntities::Retry)
                    }
                    None => Ok(UnfencedEntities::Fallback),
                },
            };
        }

        // Large non-unique buckets fall back cleanly to the standard bounded
        // `HashCandidates` path so retained entity memory stays strictly capped.
        if candidates.len() > MULTI_CANDIDATE_INLINE_MAX {
            return Ok(UnfencedEntities::Fallback);
        }

        // Small multi-candidate buckets (2..=8): verify every candidate in
        // ascending `EntityId` order BEFORE invoking `visit`, so any mid-loop
        // `Retry`/`Fallback` never delivers partial or duplicate rows.
        let mut tagged: Vec<(EntityId, bool)> = candidates
            .into_iter()
            .enumerate()
            .map(|(pos, id)| (id, pos < untouched_published))
            .collect();
        tagged.sort_unstable_by_key(|&(id, is_pub)| (id, is_pub));
        tagged.dedup_by_key(|(id, _)| *id);

        let mut verified: Vec<UnifiedEntity> = Vec::with_capacity(tagged.len());
        let mut retained_bytes = 0usize;
        for (id, is_published) in tagged {
            enum MultiOutcome {
                Fallback,
                Matched(UnifiedEntity),
                Skipped,
            }
            let resident = manager.get_with(id, |entity| {
                if is_published && entity.xmax != 0 {
                    Ok(MultiOutcome::Fallback)
                } else if matches(entity)? {
                    Ok(MultiOutcome::Matched(entity.clone()))
                } else {
                    Ok(MultiOutcome::Skipped)
                }
            });
            match resident {
                Some(Ok(MultiOutcome::Fallback)) => return Ok(UnfencedEntities::Fallback),
                Some(Ok(MultiOutcome::Matched(entity))) => {
                    retained_bytes = retained_bytes.saturating_add(
                        crate::storage::unified::memory_size::entity_bytes(&entity),
                    );
                    if retained_bytes > read_bytes_max {
                        return Ok(UnfencedEntities::Fallback);
                    }
                    verified.push(entity);
                }
                Some(Ok(MultiOutcome::Skipped)) => {}
                Some(Err(err)) => return Err(err),
                None => match manager.try_get(id, read_bytes_max).map_err(storage_error)? {
                    Some(entity) if is_published && entity.xmax != 0 => {
                        return Ok(UnfencedEntities::Fallback);
                    }
                    Some(entity) => {
                        if matches(&entity)? {
                            retained_bytes = retained_bytes.saturating_add(
                                crate::storage::unified::memory_size::entity_bytes(&entity),
                            );
                            if retained_bytes > read_bytes_max {
                                return Ok(UnfencedEntities::Fallback);
                            }
                            verified.push(entity);
                        }
                    }
                    None if is_published && retired.contains(&id) => {}
                    None if !is_published
                        || (self.retired_count.0.load(Ordering::Acquire) > 0
                            && self.retired.read().contains(&id)) =>
                    {
                        return Ok(UnfencedEntities::Retry);
                    }
                    None => return Ok(UnfencedEntities::Fallback),
                },
            }
        }
        for entity in &verified {
            if !visit(entity) {
                break;
            }
        }
        Ok(UnfencedEntities::Done)
    }

    fn lookup_with_limit(
        &self,
        runtime: &RedDBRuntime,
        key: &[u8],
        limit: usize,
    ) -> Result<HashCandidates, HashIndexError> {
        let store = runtime.db().store();
        let manager = store
            .get_collection(&self.collection)
            .ok_or_else(|| read_error("indexed collection missing"))?;
        // Admission samples managers; finish it before taking publication or
        // source locks. The output owner outlives both scanning and this runtime.
        let (_scratch, read_bytes_max) = self.reserve_index_probe_fast(runtime, limit)?;
        let matches = |entity: &UnifiedEntity| self.matches_probe_key(entity, key, read_bytes_max);
        // A lookup by key does not wait for a checkpoint: it reads the
        // published postings and the overlay without the publication lock and
        // takes it only when that read cannot answer on its own.
        for _ in 0..UNFENCED_ATTEMPTS {
            match self.unfenced_lookup(&store, &manager, key, &matches, read_bytes_max)? {
                Unfenced::Found(mut ids) => {
                    let output = Self::reserve_output_buffer_fast(
                        runtime,
                        ids.len().saturating_mul(std::mem::size_of::<EntityId>()),
                    )
                    .ok_or_else(|| read_error("HASH candidates exceed shared memory budget"))?;
                    ids.sort_unstable();
                    ids.dedup();
                    return Ok(HashCandidates::owned(ids, Box::new(output)));
                }
                Unfenced::Retry => continue,
                Unfenced::Fenced => break,
            }
        }
        // Freeze publication across base capture, source recheck and overlay.
        // Native handles additionally pin both trees against page reclamation.
        let _publication = store.vault_publication_lock.lock();
        let index = store.secondary_index(&self.collection, &self.name, &self.identity);
        let scan = |accept: &mut dyn FnMut(&UnifiedEntity) -> Result<(), HashIndexError>| {
            if let Some(index) = &index {
                let mut dangling_posting = false;
                let mut cursor = index
                    .candidates(&self.projection.stored_key(key))
                    .map_err(storage_error)?;
                while let Some(id) = cursor.next_id().map_err(storage_error)? {
                    if let Some(entity) =
                        manager.try_get(id, read_bytes_max).map_err(storage_error)?
                    {
                        accept(&entity)?;
                    } else if !self.retired.read().contains(&id) {
                        // Not a row this index saw removed: the published
                        // postings cannot be trusted to be complete.
                        dangling_posting = true;
                    }
                }
                let mut failure = None;
                if dangling_posting {
                    manager
                        .try_for_each_entity(read_bytes_max, |entity| {
                            if let Err(error) = accept(entity) {
                                failure = Some(error);
                                return false;
                            }
                            true
                        })
                        .map_err(storage_error)?;
                } else {
                    manager.for_each_entity(|entity| {
                        if let Err(error) = accept(entity) {
                            failure = Some(error);
                            return false;
                        }
                        true
                    });
                }
                if let Some(error) = failure {
                    return Err(error);
                }
            } else {
                let mut failure = None;
                manager
                    .try_for_each_entity(read_bytes_max, |entity| {
                        if let Err(error) = accept(entity) {
                            failure = Some(error);
                            return false;
                        }
                        true
                    })
                    .map_err(storage_error)?;
                if let Some(error) = failure {
                    return Err(error);
                }
            }
            Ok(())
        };

        // Postings first: the published candidates this index has not seen
        // change, plus the overlay's resident rows for exactly this key. No
        // walk over the collection, however many rows are resident. Before
        // the first publication there is no published index and no row on
        // disk: every row is resident and in the overlay.
        let overlay_alone =
            index.is_none() && no_rows_on_disk(&manager) && self.overlay.holds_every_row();
        if index.is_some() || overlay_alone {
            let mut candidates = Vec::new();
            if let Some(index) = &index {
                index
                    .collect_candidates_borrowed(&self.projection.stored_key(key), &mut candidates)
                    .map_err(storage_error)?;
            }
            // Published postings the overlay has not seen change come first.
            let mut untouched_published = 0;
            let mut authoritative = if self.overlay.is_authoritative() {
                candidates.retain(|id| !self.overlay.is_touched(*id));
                untouched_published = candidates.len();
                let mut reserve_err = None;
                self.overlay.with_postings(key, |ids| {
                    if let Err(err) = candidates.try_reserve(ids.len()) {
                        reserve_err = Some(err);
                    } else {
                        candidates.extend_from_slice(ids);
                    }
                });
                if let Some(err) = reserve_err {
                    return Err(read_error(err));
                }
                true
            } else {
                false
            };
            let mut ids = Vec::new();
            for (position, id) in candidates.iter().enumerate() {
                if !authoritative {
                    break;
                }
                match manager
                    .try_get(*id, read_bytes_max)
                    .map_err(storage_error)?
                {
                    // WAL recovery may retire a published row before its
                    // replacement reaches the overlay; that posting cannot
                    // speak for the key (same rule as the paged BTREE).
                    Some(entity) if position < untouched_published && entity.xmax != 0 => {
                        authoritative = false;
                    }
                    Some(entity) => {
                        if matches(&entity)? {
                            ids.try_reserve(1).map_err(read_error)?;
                            ids.push(entity.id);
                        }
                    }
                    // A row this index saw retired is expected to be gone.
                    None if self.retired.read().contains(id) => {}
                    None => authoritative = false,
                }
            }
            if authoritative {
                let output = Self::reserve_output_buffer_fast(
                    runtime,
                    ids.len().saturating_mul(std::mem::size_of::<EntityId>()),
                )
                .ok_or_else(|| read_error("HASH candidates exceed shared memory budget"))?;
                ids.sort_unstable();
                ids.dedup();
                return Ok(HashCandidates::owned(ids, Box::new(output)));
            }
        }
        #[cfg(test)]
        SCANNING_LOOKUPS.with(|count| count.set(count.get() + 1));

        // One pass. The allocation grows with the matches, each step admitted
        // first: reserving the whole decode ceiling made a one-row primary-key
        // lookup fail when the bounded store had enough headroom for its result.
        let mut output = runtime
            .try_reserve_query_buffer(0)
            .ok_or_else(|| read_error("HASH candidates exceed shared memory budget"))?;
        let mut ids: Vec<EntityId> = Vec::new();
        scan(&mut |entity| {
            if matches(entity)? {
                if ids.len() == ids.capacity() {
                    let more = ids.len().max(8);
                    if !output.try_grow(more.saturating_mul(std::mem::size_of::<EntityId>())) {
                        return Err(read_error("HASH candidates exceed shared memory budget"));
                    }
                    ids.try_reserve_exact(more).map_err(read_error)?;
                }
                ids.push(entity.id);
            }
            Ok(())
        })?;
        // A replacement may be reached through both base and overlay. Sorting
        // in place avoids another set allocation and retains all physical MVCC IDs.
        ids.sort_unstable();
        ids.dedup();
        Ok(HashCandidates::owned(ids, Box::new(output)))
    }
}

impl RedDBRuntime {
    pub(super) fn prepare_paged_hash(
        &self,
        index: &RegisteredIndex,
        prepared: &super::index_store::IndexStore,
    ) -> crate::RedDBResult<()> {
        self.prepare_paged_hash_named(index, prepared, &index.name)
    }

    pub(super) fn prepare_paged_hash_named(
        &self,
        index: &RegisteredIndex,
        prepared: &super::index_store::IndexStore,
        storage_name: &str,
    ) -> crate::RedDBResult<()> {
        let store = self.db().store();
        let schema = store
            .get_collection(&index.collection)
            .and_then(|m| m.column_schema());
        // Encoding and schema bind the root to the complete immutable projection.
        // Only projections that may contain physical UUIDs need a new identity.
        // Schemaless collections can store a UUID under any field name.
        let contract = self.db().collection_contract_arc(&index.collection);
        let is_document = contract
            .as_ref()
            .is_some_and(|c| c.declared_model == crate::catalog::CollectionModel::Document);
        let uuid_keys = index.columns.iter().any(|name| {
            let ty = contract
                .as_ref()
                .filter(|c| c.declared_model == crate::catalog::CollectionModel::TABLE)
                .and_then(|c| {
                    c.declared_columns
                        .iter()
                        .find(|column| column.name == *name)
                })
                .and_then(|column| reddb_types::knowledge::resolve_type_name(&column.data_type));
            matches!(
                ty,
                None | Some(
                    reddb_types::DataType::Uuid
                        | reddb_types::DataType::Unknown
                        | reddb_types::DataType::Nullable
                )
            )
        });
        let uuid_columns = super::index_store::declared_uuid_columns(&self.db(), &index.collection);
        let bigint_columns: Vec<String> = contract
            .as_ref()
            .filter(|c| c.declared_model == crate::catalog::CollectionModel::TABLE)
            .map(|c| {
                c.declared_columns
                    .iter()
                    .filter(|column| {
                        reddb_types::DataType::from_sql_name(&column.data_type).or_else(|| {
                            reddb_types::knowledge::resolve_type_name(&column.data_type)
                        }) == Some(reddb_types::DataType::BigInt)
                    })
                    .map(|column| column.name.clone())
                    .collect()
            })
            .unwrap_or_default();
        // Declaring a column changes the schema and with it the identity; the
        // tree published before still holds every row's key. Before an indexed
        // column was declared, `ty` was `None`, so its predecessor identity used
        // `uuid_keys = true` and omitted any not-yet-declared typed columns.
        let identities =
            |stored_keys: StoredKeys| -> (SecondaryIndexIdentity, Vec<SecondaryIndexIdentity>) {
                let identity = projection_identity(
                    stored_keys,
                    &index.columns,
                    schema.as_deref().map(Vec::as_slice),
                    uuid_keys,
                    &uuid_columns,
                    &bigint_columns,
                    is_document,
                );
                let predecessors = earlier_schemas(schema.as_deref().map(Vec::as_slice))
                    .into_iter()
                    .map(|earlier| {
                        let earlier_uuid_keys = uuid_keys
                            || earlier.is_none_or(|cols| {
                                index.columns.iter().any(|name| !cols.contains(name))
                            });
                        let earlier_uuid_cols: Vec<String> = earlier
                            .map(|cols| {
                                uuid_columns
                                    .iter()
                                    .filter(|name| cols.contains(name))
                                    .cloned()
                                    .collect()
                            })
                            .unwrap_or_default();
                        let earlier_bigint_cols: Vec<String> = earlier
                            .map(|cols| {
                                bigint_columns
                                    .iter()
                                    .filter(|name| cols.contains(name))
                                    .cloned()
                                    .collect()
                            })
                            .unwrap_or_default();
                        projection_identity(
                            stored_keys,
                            &index.columns,
                            earlier,
                            earlier_uuid_keys,
                            &earlier_uuid_cols,
                            &earlier_bigint_cols,
                            is_document,
                        )
                    })
                    .collect();
                (identity, predecessors)
            };
        // A tree already published with digests keeps them: another identity
        // would have the next checkpoint build it again from the whole table.
        let mut stored_keys = StoredKeys::Digest;
        let (mut identity, mut predecessors) = identities(stored_keys);
        let keeps_digests = store
            .published_secondary_identity(&index.collection, storage_name)
            .is_some_and(|published| published == identity || predecessors.contains(&published));
        if !keeps_digests && !digests_only() {
            stored_keys = StoredKeys::InOrder;
            (identity, predecessors) = identities(stored_keys);
        }
        let projection = Arc::new(HashProjection {
            stored_keys,
            uuid_columns,
            columns: index.columns.clone(),
            key_bytes_max: usize::try_from(self.memory_accounting().budget().resolved_bytes / 16)
                .unwrap_or(usize::MAX)
                .max(1),
            schema,
            is_document,
            #[cfg(test)]
            forced_digest: None,
        });
        store.register_optional_secondary_index_after(
            &index.collection,
            storage_name,
            identity.clone(),
            predecessors,
            projection.clone(),
        )?;
        let mut join_index = None;
        if matches!(index.method, super::index_store::IndexMethodKind::Hash)
            && index.columns.len() == 1
            && join::JoinProjection::supports(&index.columns[0])
            && self
                .db()
                .collection_contract_arc(&index.collection)
                .is_some_and(|contract| {
                    contract.declared_model == crate::catalog::CollectionModel::Document
                })
        {
            let name = join_storage_name(storage_name);
            let join_identity = join::projection_identity(&identity);
            // The ordinary HASH is already registered. A full secondary
            // registry can decline the optional join projection.
            if store
                .register_optional_secondary_index_after(
                    &index.collection,
                    &name,
                    join_identity.clone(),
                    Vec::new(),
                    Arc::new(join::JoinProjection(Arc::clone(&projection))),
                )
                .is_ok()
            {
                join_index = Some((name, join_identity));
            }
        }
        // The overlay speaks for every row that is not in the published
        // postings, so it starts from the rows resident now: the ones recovery
        // replayed from the WAL, and, for a collection without a disk base,
        // all of them. Later changes reach it through the index hooks.
        let overlay = OverlayHash::default();
        // The rows removed before this open are retired too: the published
        // postings still name them, and nothing else remembers they left.
        let mut retired = std::collections::HashSet::new();
        if let Some(manager) = store.get_collection(&index.collection) {
            retired.extend(manager.backing_removed_rows());
            manager.for_each_entity(|entity| {
                match projection.raw_key(entity, projection.key_bytes_max) {
                    Ok(Some(key)) => overlay.insert(key, entity.id),
                    // No key, but still a row the published postings may be
                    // stale about.
                    Ok(None) => overlay.remove(entity.id),
                    Err(_) => overlay.require_scan(entity.id),
                }
                true
            });
            overlay.set_holds_every_row(no_rows_on_disk(&manager));
        }
        let retired_len = retired.len();
        prepared.hash.install_paged(
            &index.collection,
            &index.name,
            Arc::new(RuntimeHashIndex {
                runtime: Arc::downgrade(&self.inner),
                collection: index.collection.clone(),
                name: storage_name.to_string(),
                identity,
                projection,
                join_index,
                retired: parking_lot::RwLock::new(retired),
                retired_count: CacheAligned(std::sync::atomic::AtomicUsize::new(retired_len)),
                overlay,
                generation: CacheAligned(std::sync::atomic::AtomicU64::new(0)),
                cached_secondary: SecondaryCacheRwLock::new(None),
            }),
        );
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::RedDBOptions;
    use crate::storage::memory_pools::MemoryPool;
    use reddb_types::Value;

    fn fixture() -> (tempfile::TempDir, RedDBRuntime) {
        let directory = tempfile::tempdir().expect("paged HASH fixture");
        let options = RedDBOptions::persistent(directory.path().join("hash.rdb"))
            .with_memory_budget(64 * 1024 * 1024)
            .with_storage_profile(
                crate::storage::profile::StorageDeployPreset::PrimaryReplicaDev.selection(),
            )
            .expect("profile");
        let seed = RedDBRuntime::with_options(options.clone()).expect("seed");
        for sql in [
            "CREATE TABLE hash_rows (id INTEGER, email TEXT, payload TEXT)",
            "CREATE UNIQUE INDEX by_email ON hash_rows (email) USING HASH",
            "INSERT INTO hash_rows (id, email) VALUES (1, 'alpha')",
            "INSERT INTO hash_rows (id, email) VALUES (2, 'beta')",
        ] {
            seed.execute_query(sql).expect(sql);
        }
        seed.flush().expect("seed checkpoint");
        drop(seed);
        (directory, open_cold(options))
    }

    fn open_cold(options: RedDBOptions) -> RedDBRuntime {
        let runtime = crate::storage::RedDB::with_disk_residency_for_qualification(|| {
            RedDBRuntime::with_options(options)
        })
        .expect("cold runtime");
        assert!(runtime
            .index_store_ref()
            .hash
            .is_paged("hash_rows", "by_email"));
        runtime
    }

    fn lookup(runtime: &RedDBRuntime, key: &str) -> HashCandidates {
        runtime
            .index_store_ref()
            .hash
            .lookup_owned("hash_rows", "by_email", key.as_bytes())
            .expect("lookup")
    }

    #[test]
    fn stored_keys_of_growing_numbers_grow() {
        let stored = |raw: &[u8]| StoredKey::of(raw, StoredKeys::InOrder).to_vec();
        let numbers = [0u64, 1, 255, 256, 65_535, 65_536, 1 << 40];
        let keys: Vec<_> = numbers.iter().map(|n| stored(&n.to_le_bytes())).collect();
        assert!(keys.is_sorted());
        assert_eq!(keys[1], [0, 0, 0, 0, 0, 0, 0, 1]);
        assert_eq!(stored(&[7; 16]), [7; 16]);
        let digest = |raw: &[u8]| StoredKey::of(raw, StoredKeys::Digest).to_vec();
        for raw in [&b""[..], b"alpha", &[7; 9], &[7; 32]] {
            assert_eq!(stored(raw), digest(raw));
            assert_eq!(stored(raw).len(), 32);
        }
        assert_eq!(digest(&1u64.to_le_bytes()).len(), 32);
    }

    /// Runs `body` as a server that knows digests only.
    fn with_digests_only<T>(body: impl FnOnce() -> T) -> T {
        DIGESTS_ONLY.with(|only| only.set(true));
        let result = body();
        DIGESTS_ONLY.with(|only| only.set(false));
        result
    }

    fn open_keyed(directory: &tempfile::TempDir) -> RedDBRuntime {
        let options = RedDBOptions::persistent(directory.path().join("keyed.rdb"))
            .with_memory_budget(64 * 1024 * 1024)
            .with_bounded_disk_residency(true);
        RedDBRuntime::with_options(options).expect("open")
    }

    /// Every index of `table` holds exactly the entries of its rows.
    fn assert_trees_complete(runtime: &RedDBRuntime, table: &str) {
        for index in runtime.index_store_ref().list_indices(table) {
            assert_eq!(
                runtime
                    .db()
                    .store()
                    .verify_persisted_secondary_index(table, &index.name, usize::MAX)
                    .unwrap(),
                None,
                "{}",
                index.name
            );
        }
    }

    fn rows_where(runtime: &RedDBRuntime, table: &str, condition: &str) -> usize {
        let sql = format!("SELECT * FROM {table} WHERE {condition}");
        runtime
            .execute_query(&sql)
            .expect(&sql)
            .result
            .records
            .len()
    }

    #[test]
    fn keys_of_every_length_are_found_after_a_checkpoint_and_a_restart() {
        const SAME_BYTES: &str = "abcdefgh";
        let directory = tempfile::tempdir().unwrap();
        let mut runtime = open_keyed(&directory);
        let columns = [
            ("whole", "INTEGER"),
            ("big", "BIGINT"),
            ("part", "FLOAT"),
            ("uid", "UUID"),
            ("word", "TEXT"),
        ];
        let declared: Vec<_> = columns.iter().map(|(c, t)| format!("{c} {t}")).collect();
        runtime
            .execute_query(&format!("CREATE TABLE keyed ({})", declared.join(", ")))
            .unwrap();
        for (column, _) in columns {
            runtime
                .execute_query(&format!(
                    "CREATE INDEX on_{column} ON keyed ({column}) USING HASH"
                ))
                .unwrap();
        }
        let uid = |n: i64| format!("'00000000-0000-4000-8000-{:012}'", n + 500);
        // Words of 8 and 16 characters, of others, and one whose bytes are
        // those of a number.
        let word = |n: i64| match n.rem_euclid(4) {
            0 => format!("'w{:07}'", n + 500),
            1 => format!("'w{:015}'", n + 500),
            2 => format!("'w{}'", n + 500),
            _ => format!("'{SAME_BYTES}{n}'"),
        };
        let row = |n: i64| {
            format!(
                "({n}, {}, {n}.5, {}, {})",
                n * 5_000_000_000,
                uid(n),
                word(n)
            )
        };
        let rows: Vec<_> = (-300..300).map(row).collect();
        let insert = |runtime: &RedDBRuntime, rows: &[String]| {
            let sql = format!(
                "INSERT INTO keyed (whole, big, part, uid, word) VALUES {}",
                rows.join(", ")
            );
            runtime.execute_query(&sql).expect("rows");
        };
        let check = |runtime: &RedDBRuntime, moved: i64| {
            for n in [-300, -256, -1, 0, 1, 2, 3, 255, 256, 299] {
                for condition in [
                    format!("whole = {}", if n == 1 { moved } else { n }),
                    format!("big = {}", n * 5_000_000_000),
                    format!("part = {n}.5"),
                    format!("uid = {}", uid(n)),
                    format!("word = {}", word(n)),
                ] {
                    let before = SCANNING_LOOKUPS.with(std::cell::Cell::get);
                    assert_eq!(rows_where(runtime, "keyed", &condition), 1, "{condition}");
                    assert_eq!(
                        SCANNING_LOOKUPS.with(std::cell::Cell::get),
                        before,
                        "{condition} read the whole table"
                    );
                }
            }
            for condition in ["whole = 300", "big = 1", "part = 0.25", "word = 'w'"] {
                assert_eq!(rows_where(runtime, "keyed", condition), 0, "{condition}");
            }
            assert_eq!(
                rows_where(runtime, "keyed", "whole IN (-300, 0, 299, 300)"),
                3
            );
        };
        insert(&runtime, &rows[..400]);
        runtime.checkpoint().unwrap();
        insert(&runtime, &rows[400..]);
        runtime
            .execute_query("INSERT INTO keyed (word) VALUES ('no number')")
            .unwrap();
        runtime.checkpoint().unwrap();
        check(&runtime, 1);
        assert_trees_complete(&runtime, "keyed");
        runtime
            .execute_query("UPDATE keyed SET whole = 1000 WHERE whole = 1")
            .unwrap();
        check(&runtime, 1000);
        runtime.checkpoint().unwrap();
        assert_eq!(rows_where(&runtime, "keyed", "whole = 1"), 0);
        assert_trees_complete(&runtime, "keyed");
        drop(runtime);
        runtime = open_keyed(&directory);
        check(&runtime, 1000);
        assert_trees_complete(&runtime, "keyed");
    }

    /// Two values of different types can have the same raw key, and then share
    /// their stored bytes in both forms.
    #[test]
    fn values_of_two_types_with_the_same_bytes_stay_apart() {
        let pairs = [
            ("'abcdefgh'", i64::from_le_bytes(*b"abcdefgh").to_string()),
            ("1.5", (1.5f64.to_bits() as i64).to_string()),
        ];
        let outcome = |checkpoint: bool| {
            let directory = tempfile::tempdir().unwrap();
            let runtime = open_keyed(&directory);
            let mut seen = Vec::new();
            for sql in [
                "CREATE DOCUMENT plain_docs",
                "CREATE INDEX plain_v ON plain_docs (v) USING HASH",
                "CREATE DOCUMENT unique_docs",
                "CREATE UNIQUE INDEX unique_v ON unique_docs (v) USING HASH",
            ] {
                runtime.execute_query(sql).expect(sql);
            }
            let insert = |docs: &str, value: &str| {
                let value = value.replace('\'', "\"");
                runtime.execute_query(&format!(
                    "INSERT INTO {docs} DOCUMENT VALUES ({{\"v\":{value}}})"
                ))
            };
            for (one, other) in &pairs {
                for value in [*one, other.as_str()] {
                    insert("plain_docs", value).unwrap();
                    seen.push(format!(
                        "UNIQUE {value}: {:?}",
                        insert("unique_docs", value)
                            .map(|_| ())
                            .map_err(|e| e.to_string())
                    ));
                    assert!(insert("unique_docs", value).is_err(), "{value} twice");
                    if checkpoint {
                        runtime.checkpoint().unwrap();
                    }
                }
            }
            for (one, other) in &pairs {
                for value in [*one, other.as_str()] {
                    let condition = format!("v = {value}");
                    seen.push(format!(
                        "read {value}: {}",
                        rows_where(&runtime, "plain_docs", &condition)
                    ));
                }
                let delete = format!("DELETE FROM plain_docs WHERE v = {one}");
                seen.push(format!(
                    "{delete}: {}",
                    runtime.execute_query(&delete).unwrap().affected_rows
                ));
                for value in [*one, other.as_str()] {
                    let left = rows_where(&runtime, "plain_docs", &format!("v = {value}"));
                    seen.push(format!("left {value}: {left}"));
                }
            }
            seen
        };
        for checkpoint in [false, true] {
            let digests = with_digests_only(|| outcome(checkpoint));
            let in_order = outcome(checkpoint);
            println!("checkpoint={checkpoint} {in_order:#?}");
            assert_eq!(in_order, digests);
            for line in in_order {
                let expected = match line.split_once(' ').unwrap().0 {
                    // UNIQUE compares the bytes without the type (B-903). Both
                    // forms must agree, checked above.
                    "UNIQUE" => true,
                    "read" | "DELETE" => line.ends_with(": 1"),
                    _ if pairs.iter().any(|(one, _)| line.contains(one)) => line.ends_with(": 0"),
                    _ => line.ends_with(": 1"),
                };
                assert!(expected, "checkpoint={checkpoint} {line}");
            }
        }
    }

    /// The same 16 bytes as a UUID, as a text and as a reference to a node,
    /// whose raw key is its debug text.
    #[test]
    fn a_uuid_a_text_and_a_reference_of_the_same_16_bytes_are_found() {
        let text = r#"NodeRef("node1")"#;
        assert_eq!(text.len(), 16);
        let hex: String = text.bytes().map(|byte| format!("{byte:02x}")).collect();
        let uuid = [
            &hex[..8],
            &hex[8..12],
            &hex[12..16],
            &hex[16..20],
            &hex[20..],
        ]
        .join("-");
        let columns = [
            ("uid", "UUID", uuid.as_str()),
            ("word", "TEXT", text),
            ("pointed", "NODEREF", "node1"),
        ];
        let outcome = |checkpoint: bool| {
            let directory = tempfile::tempdir().unwrap();
            let mut runtime = open_keyed(&directory);
            let mut seen = Vec::new();
            runtime
                .execute_query(
                    "CREATE TABLE same16 (n INTEGER, uid UUID, word TEXT, pointed NODEREF)",
                )
                .unwrap();
            for (n, (column, _, value)) in columns.iter().enumerate() {
                let index =
                    format!("CREATE UNIQUE INDEX one_{column} ON same16 ({column}) USING HASH");
                runtime.execute_query(&index).expect(&index);
                let sql = format!("INSERT INTO same16 (n, {column}) VALUES ({n}, '{value}')");
                runtime.execute_query(&sql).expect(&sql);
                assert!(runtime.execute_query(&sql).is_err(), "{sql} twice");
            }
            if checkpoint {
                runtime.checkpoint().unwrap();
                assert_trees_complete(&runtime, "same16");
                drop(runtime);
                runtime = open_keyed(&directory);
            }
            for (n, (column, kind, value)) in columns.iter().enumerate() {
                let condition = format!("{column} = CAST('{value}' AS {kind})");
                let sql = format!("INSERT INTO same16 (n, {column}) VALUES (9, '{value}')");
                assert!(runtime.execute_query(&sql).is_err(), "{sql} twice");
                seen.push(rows_where(&runtime, "same16", &condition));
                seen.push(rows_where(
                    &runtime,
                    "same16",
                    &format!("{condition} AND n = {n}"),
                ));
                let delete = format!("DELETE FROM same16 WHERE {condition}");
                let deleted = runtime.execute_query(&delete).expect(&delete);
                seen.push(deleted.affected_rows as usize);
                seen.push(rows_where(&runtime, "same16", "n >= 0"));
            }
            seen
        };
        for checkpoint in [false, true] {
            let digests = with_digests_only(|| outcome(checkpoint));
            assert_eq!(outcome(checkpoint), digests);
            assert_eq!(digests, [1, 1, 1, 2, 1, 1, 1, 1, 1, 1, 1, 0]);
        }
    }

    /// Changing the form of a tree means building it again from the whole
    /// table, at the first checkpoint after an upgrade.
    #[test]
    fn a_tree_published_with_digests_keeps_them_and_a_new_table_does_not() {
        let directory = tempfile::tempdir().unwrap();
        let published = |runtime: &RedDBRuntime, table: &str| {
            runtime
                .db()
                .store()
                .published_secondary_identity(table, &format!("__pk_idx_{table}"))
                .expect("a published key index")
        };
        let create = |runtime: &RedDBRuntime, table: &str| {
            for sql in [
                format!("CREATE TABLE {table} (id INTEGER PRIMARY KEY, n INTEGER)"),
                format!("INSERT INTO {table} (id, n) VALUES (1, 1), (2, 1), (300, 1)"),
            ] {
                runtime.execute_query(&sql).expect(&sql);
            }
            runtime.checkpoint().unwrap();
        };
        let old = with_digests_only(|| {
            let runtime = open_keyed(&directory);
            create(&runtime, "old_rows");
            published(&runtime, "old_rows")
        });

        let runtime = open_keyed(&directory);
        create(&runtime, "new_rows");
        for (table, id) in [("old_rows", 4), ("new_rows", 4)] {
            for sql in [
                format!("INSERT INTO {table} (id, n) VALUES ({id}, 1)"),
                format!("UPDATE {table} SET n = 2 WHERE id = 300"),
                format!("DELETE FROM {table} WHERE id = 1"),
            ] {
                assert_eq!(runtime.execute_query(&sql).expect(&sql).affected_rows, 1);
            }
            let twice = format!("INSERT INTO {table} (id, n) VALUES (2, 1)");
            assert!(runtime.execute_query(&twice).is_err(), "{twice}");
        }
        runtime.checkpoint().unwrap();
        assert_eq!(published(&runtime, "old_rows"), old);
        // Another schema has another identity, and still the same keys. The
        // next checkpoint that changes the table publishes it.
        for sql in [
            "ALTER TABLE old_rows ADD COLUMN note TEXT",
            "INSERT INTO old_rows (id, n) VALUES (6, 1)",
        ] {
            runtime.execute_query(sql).expect(sql);
        }
        runtime.checkpoint().unwrap();
        let widened = published(&runtime, "old_rows");
        assert_ne!(widened, old);
        let new = published(&runtime, "new_rows");
        let check = |runtime: &RedDBRuntime| {
            for table in ["old_rows", "new_rows"] {
                for (condition, rows) in [("id = 1", 0), ("id = 2", 1), ("id = 4", 1)] {
                    assert_eq!(
                        rows_where(runtime, table, condition),
                        rows,
                        "{table}: {condition}"
                    );
                }
                assert_eq!(rows_where(runtime, table, "id = 300 AND n = 2"), 1);
                assert_trees_complete(runtime, table);
            }
        };
        check(&runtime);
        drop(runtime);
        let runtime = open_keyed(&directory);
        check(&runtime);
        assert_eq!(published(&runtime, "old_rows"), widened);
        assert_eq!(published(&runtime, "new_rows"), new);
        drop(runtime);

        // An older server takes a tree in order for one of another index: it
        // reads the table until its next checkpoint has built its own.
        with_digests_only(|| {
            let runtime = open_keyed(&directory);
            assert_eq!(rows_where(&runtime, "new_rows", "id = 300 AND n = 2"), 1);
            assert_eq!(rows_where(&runtime, "new_rows", "id = 1"), 0);
            runtime
                .execute_query("INSERT INTO new_rows (id, n) VALUES (5, 1)")
                .unwrap();
            runtime.checkpoint().unwrap();
            check(&runtime);
            assert_ne!(published(&runtime, "new_rows"), new);
        });
        let runtime = open_keyed(&directory);
        check(&runtime);
        assert_eq!(rows_where(&runtime, "new_rows", "id = 5"), 1);
    }

    #[test]
    fn cold_update_uses_bounded_integer_primary_key_postings() {
        use crate::runtime::index_store::MutationTestPhase;
        use std::sync::atomic::{AtomicUsize, Ordering};

        let directory = tempfile::tempdir().expect("range fixture");
        let options = RedDBOptions::persistent(directory.path().join("range.rdb"))
            .with_memory_budget(64 * 1024 * 1024)
            .with_bounded_disk_residency(true);
        let seed = RedDBRuntime::with_options(options.clone()).expect("seed");
        seed.execute_query("CREATE TABLE range_rows (id INTEGER PRIMARY KEY, payload INTEGER)")
            .expect("table");
        let rows = (-128..128)
            .map(|id| format!("({},0)", id * 2))
            .collect::<Vec<_>>()
            .join(",");
        seed.execute_query(&format!(
            "INSERT INTO range_rows (id, payload) VALUES {rows}"
        ))
        .expect("sparse rows");
        seed.flush().expect("checkpoint");
        drop(seed);

        let runtime = RedDBRuntime::with_options(options).expect("cold runtime");
        let indexes = runtime.index_store_ref();
        let primary = indexes
            .find_hash_index_for_column("range_rows", "id")
            .expect("registered primary key");
        assert!(indexes
            .hash
            .is_paged("range_rows", &primary.hash_lookup_name()));
        let visits = Arc::new(AtomicUsize::new(0));
        let scanned = Arc::clone(&visits);
        runtime
            .index_store_ref()
            .set_mutation_test_hook(Some(Arc::new(move |table, phase| {
                if table == "range_rows"
                    && matches!(phase, MutationTestPhase::DmlTargetScanCandidate)
                {
                    scanned.fetch_add(1, Ordering::Relaxed);
                }
            })));
        let affected = |sql: &str| runtime.execute_query(sql).expect(sql).affected_rows;
        assert_eq!(
            affected("UPDATE range_rows SET payload = 1 WHERE id >= -4 AND id < 2"),
            3
        );
        assert_eq!(
            visits.load(Ordering::Relaxed),
            0,
            "bounded range uses postings"
        );
        assert_eq!(affected("UPDATE range_rows SET id = 1 WHERE id = 0"), 1);
        visits.store(0, Ordering::Relaxed);
        assert_eq!(
            affected("UPDATE range_rows SET payload = 2 WHERE id BETWEEN -2 AND 1"),
            2
        );
        assert_eq!(
            visits.load(Ordering::Relaxed),
            0,
            "BETWEEN uses postings after a key change"
        );
        let rows = runtime
            .execute_query("SELECT id FROM range_rows WHERE payload = 2 ORDER BY id")
            .expect("read updated rows");
        let ids: Vec<_> = rows
            .result
            .records
            .iter()
            .map(|record| record.get("id").cloned().expect("id"))
            .collect();
        assert_eq!(ids, [Value::Integer(-2), Value::Integer(1)]);
        assert_eq!(
            affected("UPDATE range_rows SET payload = 3 WHERE id >= 0 AND id < 200"),
            100
        );
        assert!(visits.load(Ordering::Relaxed) > 0, "broad range scans");
        runtime
            .execute_query("ALTER TABLE range_rows ADD COLUMN note TEXT")
            .expect("schema-on-read ALTER");
        visits.store(0, Ordering::Relaxed);
        assert_eq!(
            affected("UPDATE range_rows SET payload = 4 WHERE id BETWEEN -2 AND 1"),
            2
        );
        assert!(
            visits.load(Ordering::Relaxed) > 0,
            "revised contracts use the scan"
        );
    }

    /// `IN` in an UPDATE or DELETE finds its rows through a HASH index on disk,
    /// and changes the same rows as a walk of the table.
    #[test]
    fn cold_update_and_delete_use_the_hash_index_for_in_lists() {
        use crate::runtime::index_store::MutationTestPhase;
        use std::sync::atomic::{AtomicUsize, Ordering};

        let directory = tempfile::tempdir().expect("in fixture");
        let options = RedDBOptions::persistent(directory.path().join("in.rdb"))
            .with_memory_budget(64 * 1024 * 1024)
            .with_bounded_disk_residency(true);
        let seed = RedDBRuntime::with_options(options.clone()).expect("seed");
        for sql in [
            "CREATE TABLE in_rows (id INTEGER PRIMARY KEY, email TEXT, n INTEGER)",
            "CREATE INDEX in_email ON in_rows (email) USING HASH",
        ] {
            seed.execute_query(sql).expect(sql);
        }
        let rows = (0..256)
            .map(|id| format!("({id},'mail-{id}',0)"))
            .collect::<Vec<_>>()
            .join(",");
        seed.execute_query(&format!("INSERT INTO in_rows (id, email, n) VALUES {rows}"))
            .expect("rows");
        seed.flush().expect("checkpoint");
        drop(seed);

        let runtime = RedDBRuntime::with_options(options).expect("cold runtime");
        let indexes = runtime.index_store_ref();
        for column in ["id", "email"] {
            let index = indexes
                .find_hash_index_for_column("in_rows", column)
                .expect("registered index");
            assert!(indexes.hash.is_paged("in_rows", &index.hash_lookup_name()));
        }
        let visits = Arc::new(AtomicUsize::new(0));
        let scanned = Arc::clone(&visits);
        indexes.set_mutation_test_hook(Some(Arc::new(move |table, phase| {
            if table == "in_rows" && matches!(phase, MutationTestPhase::DmlTargetScanCandidate) {
                scanned.fetch_add(1, Ordering::Relaxed);
            }
        })));
        let affected = |sql: &str| runtime.execute_query(sql).expect(sql).affected_rows;
        let changed = || {
            runtime
                .execute_query("SELECT id, n FROM in_rows WHERE n <> 0 ORDER BY id")
                .expect("changed rows")
                .result
                .records
                .iter()
                .map(|record| match (record.get("id"), record.get("n")) {
                    (Some(Value::Integer(id)), Some(Value::Integer(n))) => (*id, *n),
                    other => panic!("unexpected row {other:?}"),
                })
                .collect::<Vec<_>>()
        };
        // A key twice, and one that no row has.
        assert_eq!(
            affected("UPDATE in_rows SET n = n + 1 WHERE id IN (3, 7, 7, 200, 9000)"),
            3
        );
        assert_eq!(
            affected("UPDATE in_rows SET n = n + 1 WHERE email IN ('mail-7', 'mail-8', 'none')"),
            2
        );
        // One of several conditions, on either side of the AND.
        assert_eq!(
            affected("UPDATE in_rows SET n = n + 10 WHERE id IN (3, 7, 8) AND n = 1"),
            2
        );
        assert_eq!(
            affected("UPDATE in_rows SET n = n + 10 WHERE n = 2 AND id IN (3, 7, 8)"),
            1
        );
        assert_eq!(changed(), [(3, 11), (7, 12), (8, 11), (200, 1)]);
        // A row that has moved to another key counts once, under its new key.
        assert_eq!(affected("UPDATE in_rows SET id = 500 WHERE id IN (200)"), 1);
        assert_eq!(
            affected("UPDATE in_rows SET n = n + 1 WHERE id IN (200, 500)"),
            1
        );
        assert_eq!(affected("UPDATE in_rows SET n = 99 WHERE id IN (200)"), 0);
        // Rows written after the checkpoint, and rows deleted before.
        assert_eq!(
            affected("INSERT INTO in_rows (id, email, n) VALUES (600, 'mail-600', 0)"),
            1
        );
        assert_eq!(affected("DELETE FROM in_rows WHERE id IN (8, 10)"), 2);
        assert_eq!(
            affected("UPDATE in_rows SET n = n + 1 WHERE id IN (8, 10, 600)"),
            1
        );
        assert_eq!(changed(), [(3, 11), (7, 12), (500, 2), (600, 1)]);
        assert_eq!(visits.load(Ordering::Relaxed), 0, "no walk of the table");

        // More keys than a walk is worth.
        let many = (0..200).map(|id| id.to_string()).collect::<Vec<_>>();
        assert_eq!(
            affected(&format!(
                "UPDATE in_rows SET n = 5 WHERE id IN ({})",
                many.join(",")
            )),
            198
        );
        assert!(visits.load(Ordering::Relaxed) > 0, "long list walks");
    }

    #[test]
    fn paged_hash_restore_and_lookup_do_not_scan_prepared_source() {
        use crate::storage::engine::BTree;
        use reddb_engine::storage::collection_read::{
            CollectionCursor, CollectionRead, EncodedRecord, PagedCollection,
        };
        struct NoScan(Arc<dyn CollectionRead + Send + Sync>);
        impl CollectionRead for NoScan {
            fn get_record(
                &self,
                id: EntityId,
                limit: usize,
            ) -> Result<Option<EncodedRecord>, StoreError> {
                self.0.get_record(id, limit)
            }
            fn cursor(&self) -> Result<Box<dyn CollectionCursor + '_>, StoreError> {
                Err(StoreError::Serialization(
                    "unexpected source-wide scan".into(),
                ))
            }
            fn owned_cursor(&self) -> Result<Box<dyn CollectionCursor>, StoreError> {
                Err(StoreError::Serialization(
                    "unexpected source-wide scan".into(),
                ))
            }
        }
        let (_directory, runtime) = fixture();
        let store = runtime.db().store();
        let root = store.collection_root_page("hash_rows").expect("root");
        let manager = store.get_collection("hash_rows").expect("hash_rows");
        manager.install_backing(
            Arc::new(NoScan(Arc::new(PagedCollection::new(Arc::new(
                BTree::with_root(Arc::clone(store.pager().expect("pager")), root),
            ))))),
            root,
            store.format_version(),
            1024 * 1024,
            2,
        );
        runtime
            .rebuild_runtime_indexes_for_table("hash_rows")
            .expect("metadata-only restore");
        assert_eq!(lookup(&runtime, "alpha").len(), 1);
        assert!(lookup(&runtime, "missing").is_empty());
    }

    /// Route the collection's cold reads through a probe that records any
    /// cursor (i.e. scan) over the backing.
    fn track_backing_scans(
        runtime: &RedDBRuntime,
    ) -> std::sync::Arc<std::sync::atomic::AtomicBool> {
        use crate::storage::engine::BTree;
        use reddb_engine::storage::collection_read::{
            CollectionCursor, CollectionRead, EncodedRecord, PagedCollection,
        };
        use std::sync::atomic::{AtomicBool, Ordering};

        struct TrackScan {
            source: Arc<dyn CollectionRead + Send + Sync>,
            scanned: Arc<AtomicBool>,
        }
        impl CollectionRead for TrackScan {
            fn get_record(
                &self,
                id: EntityId,
                limit: usize,
            ) -> Result<Option<EncodedRecord>, StoreError> {
                self.source.get_record(id, limit)
            }
            fn cursor(&self) -> Result<Box<dyn CollectionCursor + '_>, StoreError> {
                self.scanned.store(true, Ordering::SeqCst);
                self.source.cursor()
            }
            fn owned_cursor(&self) -> Result<Box<dyn CollectionCursor>, StoreError> {
                self.scanned.store(true, Ordering::SeqCst);
                self.source.owned_cursor()
            }
        }

        let store = runtime.db().store();
        let root = store.collection_root_page("hash_rows").expect("root");
        let manager = store.get_collection("hash_rows").expect("hash rows");
        let scanned = Arc::new(AtomicBool::new(false));
        manager.install_backing(
            Arc::new(TrackScan {
                source: Arc::new(PagedCollection::new(Arc::new(BTree::with_root(
                    Arc::clone(store.pager().expect("pager")),
                    root,
                )))),
                scanned: Arc::clone(&scanned),
            }),
            root,
            store.format_version(),
            1024 * 1024,
            2,
        );
        scanned
    }

    #[test]
    fn paged_hash_dangling_posting_scans_authoritative_backing() {
        use std::sync::atomic::Ordering;

        let (_directory, runtime) = fixture();
        let physical_id = lookup(&runtime, "alpha")[0];
        let scanned = track_backing_scans(&runtime);
        let manager = runtime
            .db()
            .store()
            .get_collection("hash_rows")
            .expect("hash rows");
        manager
            .delete(physical_id)
            .expect("remove indexed physical row");
        assert!(!scanned.load(Ordering::SeqCst));

        assert!(lookup(&runtime, "alpha").is_empty());
        assert!(
            scanned.load(Ordering::SeqCst),
            "a dangling posting must invalidate the fast path and scan the backing"
        );
    }

    #[test]
    fn paged_hash_retired_posting_does_not_scan_the_backing() {
        use std::sync::atomic::Ordering;

        let (_directory, runtime) = fixture();
        let physical_id = lookup(&runtime, "alpha")[0];
        let scanned = track_backing_scans(&runtime);
        let hash = &runtime.index_store_ref().hash;
        runtime
            .db()
            .store()
            .get_collection("hash_rows")
            .expect("hash rows")
            .delete(physical_id)
            .expect("remove indexed physical row");
        // The delete path tells the index which row it removed.
        hash.note_paged_retired("hash_rows", physical_id);

        assert!(lookup(&runtime, "alpha").is_empty());
        assert_eq!(lookup(&runtime, "beta").len(), 1);
        assert!(
            !scanned.load(Ordering::SeqCst),
            "a posting the index saw retired must not scan the backing"
        );

        // After a republication nothing retired earlier may excuse a dangle.
        hash.clear_paged_retired(&Default::default());
        assert!(lookup(&runtime, "alpha").is_empty());
        assert!(scanned.load(Ordering::SeqCst));
    }

    #[test]
    fn paged_hash_key_expansion_is_bounded_before_allocation() {
        let fields = vec![("payload".into(), Value::text("x".repeat(1024)))];
        let columns = vec!["payload".into(); 128];
        let error = bounded_hash_index_key(&columns, &fields, 4096)
            .expect_err("bound repeated composite fields");
        assert!(matches!(error, StoreError::ReadLimitExceeded { .. }));
        let single = bounded_hash_index_key(&columns[..1], &fields, 1024)
            .expect("exact bound")
            .expect("key");
        assert_eq!(single.len(), 1024);
    }

    #[test]
    fn paged_hash_concurrent_lookup_mutation_and_checkpoint_finish() {
        let (_directory, runtime) = fixture();
        let (send, receive) = std::sync::mpsc::channel();
        let mut workers = Vec::new();
        for writer in [false, true] {
            let runtime = runtime.clone();
            let send = send.clone();
            workers.push(std::thread::spawn(move || {
                for round in 0..24 {
                    if writer {
                        let sql = format!(
                            "INSERT INTO hash_rows (id, email) VALUES ({}, 'concurrent-{round}')",
                            round + 10
                        );
                        runtime.execute_query(&sql).expect("concurrent insert");
                        runtime.flush().expect("concurrent checkpoint");
                    } else {
                        assert_eq!(lookup(&runtime, "alpha").len(), 1);
                        assert!(runtime
                            .index_store_ref()
                            .hash
                            .lookup_resident("hash_rows", "by_email", b"alpha")
                            .expect("resident probe")
                            .is_none());
                    }
                }
                send.send(()).expect("completion");
            }));
        }
        for _ in 0..2 {
            receive
                .recv_timeout(std::time::Duration::from_secs(30))
                .expect("no publication/admission/index lock inversion");
        }
        for worker in workers {
            worker.join().expect("worker");
        }
    }

    /// A checkpoint holds the publication lock while it writes; a lookup by
    /// key, on disk or resident, answers meanwhile instead of waiting for it.
    #[test]
    fn key_lookups_do_not_wait_for_the_publication_lock() {
        let (_directory, runtime) = fixture();
        runtime
            .execute_query("INSERT INTO hash_rows (id, email) VALUES (3, 'gamma')")
            .expect("resident row");
        // A store that has served statements has its result-cache format
        // fenced, as every running store does; the first statement fences it.
        runtime
            .execute_query("SELECT id FROM hash_rows WHERE email = 'beta'")
            .expect("first statement");
        assert!(runtime.db().store().result_cache_format_fenced());
        let (held, wait_held) = std::sync::mpsc::channel();
        let (release, wait_release) = std::sync::mpsc::channel::<()>();
        let holder = {
            let runtime = runtime.clone();
            std::thread::spawn(move || {
                let store = runtime.db().store();
                let _publication = store.vault_publication_lock.lock();
                held.send(()).expect("held");
                let _ = wait_release.recv();
            })
        };
        wait_held.recv().expect("lock taken");
        let (done, finished) = std::sync::mpsc::channel();
        let reader = {
            let runtime = runtime.clone();
            std::thread::spawn(move || {
                let found = ["alpha", "gamma", "absent"].map(|key| lookup(&runtime, key).len());
                let selected = ["alpha", "gamma"].map(|key| {
                    runtime
                        .execute_query(&format!("SELECT id FROM hash_rows WHERE email = '{key}'"))
                        .expect("select by key")
                        .result
                        .records
                        .len()
                });
                let _ = done.send((found, selected));
            })
        };
        let found = finished
            .recv_timeout(std::time::Duration::from_secs(10))
            .expect("a lookup by key waited for the publication lock");
        release.send(()).expect("release");
        holder.join().expect("holder");
        reader.join().expect("reader");
        assert_eq!(found, ([1, 1, 0], [1, 1]));
    }

    /// Lookups without the publication lock see the published index and the
    /// overlay as one: every committed key is found while checkpoints publish
    /// new indexes and reset the overlay under them.
    #[test]
    fn unfenced_lookups_find_every_committed_key_across_checkpoints() {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        let (_directory, runtime) = fixture();
        let inserted = Arc::new(AtomicUsize::new(0));
        let stop = Arc::new(AtomicBool::new(false));
        let readers: Vec<_> = (0..2)
            .map(|_| {
                let runtime = runtime.clone();
                let inserted = Arc::clone(&inserted);
                let stop = Arc::clone(&stop);
                std::thread::spawn(move || {
                    let mut lookups = 0usize;
                    while !stop.load(Ordering::SeqCst) {
                        let upto = inserted.load(Ordering::SeqCst);
                        for n in upto.saturating_sub(6)..upto {
                            assert_eq!(
                                lookup(&runtime, &format!("key-{n}")).len(),
                                1,
                                "committed key-{n} not found"
                            );
                            lookups += 1;
                        }
                        assert_eq!(lookup(&runtime, "alpha").len(), 1);
                    }
                    lookups
                })
            })
            .collect();
        for n in 0..40 {
            runtime
                .execute_query(&format!(
                    "INSERT INTO hash_rows (id, email) VALUES ({}, 'key-{n}')",
                    100 + n
                ))
                .expect("insert");
            inserted.store(n + 1, Ordering::SeqCst);
            if n % 4 == 3 {
                runtime.flush().expect("checkpoint");
            }
        }
        stop.store(true, Ordering::SeqCst);
        for reader in readers {
            assert!(reader.join().expect("reader") > 0);
        }
        for n in 0..40 {
            assert_eq!(lookup(&runtime, &format!("key-{n}")).len(), 1);
        }
    }

    #[test]
    fn paged_hash_sixteen_clients_retain_small_results_within_shared_budget() {
        let (_directory, runtime) = fixture();
        let accounting = runtime.memory_accounting();
        let before = accounting.used_bytes(MemoryPool::QueryBuffers);
        let release = Arc::new(std::sync::Barrier::new(17));
        let (send, receive) = std::sync::mpsc::channel();
        let mut workers = Vec::new();
        for _ in 0..16 {
            let runtime = runtime.clone();
            let release = Arc::clone(&release);
            let send = send.clone();
            workers.push(std::thread::spawn(move || {
                let candidates =
                    runtime
                        .index_store_ref()
                        .hash
                        .lookup_owned("hash_rows", "by_email", b"alpha");
                send.send(
                    candidates
                        .as_ref()
                        .map(|ids| ids.len())
                        .map_err(ToString::to_string),
                )
                .expect("result");
                release.wait();
                drop(candidates);
            }));
        }
        let results: Vec<_> = (0..16)
            .map(|_| {
                receive
                    .recv_timeout(std::time::Duration::from_secs(30))
                    .expect("all clients finish admission")
            })
            .collect();
        let retained = accounting.used_bytes(MemoryPool::QueryBuffers) - before;
        release.wait();
        for worker in workers {
            worker.join().expect("client");
        }
        for result in results {
            assert_eq!(result.expect("small concurrent lookup admitted"), 1);
        }
        assert!(retained <= 16 * 64 * 1024, "{retained}");
        assert_eq!(accounting.used_bytes(MemoryPool::QueryBuffers), before);
    }

    #[test]
    fn paged_hash_large_key_retries_with_admitted_scratch() {
        let (_directory, runtime) = fixture();
        let key = "x".repeat(256 * 1024);
        runtime
            .execute_query_with_params(
                "INSERT INTO hash_rows (id, email) VALUES (3, $1)",
                &[Value::text(key.clone())],
            )
            .expect("large key");
        for checkpoint in [false, true] {
            if checkpoint {
                runtime.flush().expect("publish large key");
            }
            assert_eq!(lookup(&runtime, &key).len(), 1);
        }
    }

    #[test]
    fn paged_hash_large_unindexed_payload_uses_exact_row_scratch() {
        let (_directory, mut runtime) = fixture();
        runtime
            .execute_query_with_params(
                "INSERT INTO hash_rows (id, email, payload) VALUES (3, 'large-row', $1)",
                &[Value::text("x".repeat(64 * 1024))],
            )
            .expect("large unindexed payload");
        let manager = runtime
            .db()
            .store()
            .get_collection("hash_rows")
            .expect("hash_rows");
        let row_id = lookup(&runtime, "large-row")
            .into_iter()
            .next()
            .expect("large row candidate");
        let row_bytes = crate::storage::unified::memory_size::entity_bytes(
            &manager
                .try_get(row_id, usize::MAX)
                .expect("read large row")
                .expect("large row exists"),
        );
        drop(runtime.background_tasks.take());
        runtime.refresh_memory_accounting();
        let accounting = runtime.memory_accounting();
        let available = accounting.budget().resolved_bytes - accounting.total_used_bytes();
        let headroom = (row_bytes
            .max(64 * 1024)
            .saturating_mul(2)
            .saturating_add(4096)) as u64;
        assert!(
            available > headroom,
            "fixture must admit controlled pressure"
        );
        let held = runtime
            .try_reserve_query_buffer((available - headroom) as usize)
            .expect("leave exact HASH probe headroom");
        assert_eq!(lookup(&runtime, "large-row").len(), 1);
        drop(held);
    }

    #[test]
    fn paged_hash_overlay_mutations_and_checkpoint_rebase() {
        let (_directory, runtime) = fixture();
        assert_eq!(lookup(&runtime, "alpha").len(), 1);
        for sql in [
            "INSERT INTO hash_rows (id, email) VALUES (3, 'gamma')",
            "UPDATE hash_rows SET email = 'renamed' WHERE email = 'alpha'",
            "DELETE FROM hash_rows WHERE email = 'beta'",
        ] {
            assert_eq!(runtime.execute_query(sql).expect(sql).affected_rows, 1);
        }
        for checkpoint in [false, true] {
            if checkpoint {
                runtime.flush().expect("rebase");
            }
            // Physical candidates may include obsolete MVCC versions. SQL must
            // recheck visibility; direct lookup must find the new overlay keys.
            for key in ["gamma", "renamed"] {
                assert!(!lookup(&runtime, key).is_empty(), "{key}");
                let result = runtime
                    .execute_query_with_params(
                        "SELECT id FROM hash_rows WHERE email = $1",
                        &[Value::text(key)],
                    )
                    .expect("visible new key");
                assert_eq!(result.result.records.len(), 1, "{key}");
            }
            for key in ["alpha", "beta"] {
                let result = runtime
                    .execute_query_with_params(
                        "SELECT id FROM hash_rows WHERE email = $1",
                        &[Value::text(key)],
                    )
                    .expect("obsolete key");
                assert!(result.result.records.is_empty(), "{key}");
            }
            assert!(runtime
                .execute_query("INSERT INTO hash_rows (id, email) VALUES (4, 'renamed')")
                .is_err());
        }
        assert!(runtime.index_store_ref().hash.memory_bytes() < 8192);
    }

    #[test]
    fn autocommit_insert_does_not_turn_indexed_statements_into_scans() {
        let (_directory, runtime) = fixture();
        // The insert reserves a batch of autocommit xids and uses one. The
        // rest sit in every later snapshot's in-progress set having written
        // nothing: they must not push SELECT/UPDATE/DELETE off the index.
        runtime
            .execute_query("INSERT INTO hash_rows (id, email) VALUES (3, 'gamma')")
            .expect("autocommit insert");
        let scanned = track_backing_scans(&runtime);
        let selected = runtime
            .execute_query("SELECT id FROM hash_rows WHERE email = 'alpha'")
            .expect("indexed select");
        assert_eq!(selected.result.records.len(), 1);
        assert!(
            !scanned.load(std::sync::atomic::Ordering::SeqCst),
            "a SELECT by indexed key scanned the collection after an autocommit INSERT"
        );
        runtime
            .execute_query("INSERT INTO hash_rows (id, email) VALUES (4, 'delta')")
            .expect("second autocommit insert");
        let updated = runtime
            .execute_query("UPDATE hash_rows SET payload = 'x' WHERE email = 'beta'")
            .expect("indexed update");
        assert_eq!(updated.affected_rows, 1);
        assert!(
            !scanned.load(std::sync::atomic::Ordering::SeqCst),
            "an UPDATE by indexed key scanned the collection after an autocommit INSERT"
        );
    }

    #[test]
    fn paged_hash_resident_changes_are_found_without_walking_the_collection() {
        let (_directory, runtime) = fixture();
        let scans = || SCANNING_LOOKUPS.with(std::cell::Cell::get);
        for sql in [
            "INSERT INTO hash_rows (id, email) VALUES (3, 'gamma')",
            "UPDATE hash_rows SET email = 'renamed' WHERE email = 'alpha'",
            "UPDATE hash_rows SET payload = 'touched' WHERE email = 'gamma'",
            "DELETE FROM hash_rows WHERE email = 'beta'",
            "INSERT INTO hash_rows (id, email) VALUES (5, 'beta')",
        ] {
            assert_eq!(runtime.execute_query(sql).expect(sql).affected_rows, 1);
        }
        let visible = |key: &str| {
            runtime
                .execute_query_with_params(
                    "SELECT id FROM hash_rows WHERE email = $1",
                    &[Value::text(key)],
                )
                .expect("lookup by key")
                .result
                .records
                .len()
        };
        // Every key is answered from postings: published ones the index has
        // not seen change, plus the overlay's resident rows.
        let before = scans();
        for (key, rows) in [("gamma", 1), ("renamed", 1), ("beta", 1), ("alpha", 0)] {
            assert_eq!(visible(key), rows, "{key}");
            assert_eq!(lookup(&runtime, key).is_empty(), rows == 0, "{key}");
        }
        assert_eq!(lookup(&runtime, "never-indexed").len(), 0);
        assert_eq!(scans(), before, "resident changes must not force a scan");

        // Publication folds the overlay into the index; answers do not move.
        runtime.flush().expect("rebase");
        let before = scans();
        for (key, rows) in [("gamma", 1), ("renamed", 1), ("beta", 1), ("alpha", 0)] {
            assert_eq!(visible(key), rows, "{key} after publication");
        }
        assert_eq!(scans(), before);
    }

    #[test]
    fn overlay_memory_is_kept_current_without_recounting() {
        let overlay = OverlayHash::default();
        let mut state = 0x9e3779b97f4a7c15_u64;
        let mut next = || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        for step in 0..20_000 {
            let id = EntityId::new(next() % 512);
            let key = vec![b'k'; 1 + (next() % 24) as usize];
            match next() % 4 {
                0 | 1 => overlay.insert(key, id),
                2 => overlay.remove(id),
                _ => overlay.require_scan(id),
            }
            if step % 997 == 0 {
                assert_eq!(
                    overlay.memory_bytes(),
                    overlay.recounted_bytes(),
                    "step {step}"
                );
            }
        }
        assert_eq!(overlay.memory_bytes(), overlay.recounted_bytes());
        assert!(overlay.memory_bytes() > 0);
    }

    /// More rows than a fast server loads before its first checkpoint ends.
    const LARGE_LOAD_ROWS: u64 = 1_200_000;

    #[test]
    fn overlay_keeps_every_row_of_a_large_load() {
        let overlay = OverlayHash::default();
        for id in 0..LARGE_LOAD_ROWS {
            overlay.insert(id.to_be_bytes().to_vec(), EntityId::new(id + 1));
        }
        overlay.remove(EntityId::new(1));
        assert!(overlay.is_authoritative());
        for id in [0, 1, LARGE_LOAD_ROWS - 1, LARGE_LOAD_ROWS] {
            let expected: Vec<EntityId> = (id > 0 && id < LARGE_LOAD_ROWS)
                .then(|| EntityId::new(id + 1))
                .into_iter()
                .collect();
            overlay.with_postings(&id.to_be_bytes(), |ids| assert_eq!(ids, expected));
        }
        assert_eq!(overlay.memory_bytes(), overlay.recounted_bytes());
        // A checkpoint gives the memory back, except for the rows it left out.
        overlay.retain_deferred(&std::collections::HashSet::from([EntityId::new(2)]));
        assert!(overlay.is_authoritative());
        overlay.with_postings(&1_u64.to_be_bytes(), |ids| {
            assert_eq!(ids, [EntityId::new(2)]);
        });
        overlay.with_postings(&2_u64.to_be_bytes(), |ids| assert!(ids.is_empty()));
        assert_eq!(overlay.memory_bytes(), overlay.recounted_bytes());
        overlay.clear_all();
        assert_eq!(overlay.memory_bytes(), 0);
    }

    /// A load can add more than a million rows while its first checkpoint is
    /// still being prepared. The rows of that load are only added to the primary
    /// key's index here: what a key lookup reads does not depend on them.
    #[test]
    fn a_large_load_before_the_first_checkpoint_never_walks_the_collection() {
        let directory = tempfile::tempdir().expect("large load fixture");
        let options = RedDBOptions::persistent(directory.path().join("loading.rdb"))
            .with_memory_budget(1024 * 1024 * 1024)
            .with_storage_profile(
                crate::storage::profile::StorageDeployPreset::PrimaryReplicaDev.selection(),
            )
            .expect("profile");
        let runtime = crate::storage::RedDB::with_disk_residency_for_qualification(|| {
            RedDBRuntime::with_options(options)
        })
        .expect("disk-resident runtime");
        for sql in [
            "CREATE TABLE loading (id INTEGER PRIMARY KEY, code TEXT)",
            "CREATE UNIQUE INDEX loading_code ON loading (code) USING HASH",
            "INSERT INTO loading (id, code) VALUES (1, 'a'), (2, 'b')",
        ] {
            runtime.execute_query(sql).expect(sql);
        }
        const BATCH: u64 = 10_000;
        const FIRST: u64 = 1 << 40;
        for batch in 0..LARGE_LOAD_ROWS / BATCH {
            let numbers = batch * BATCH..(batch + 1) * BATCH;
            let ids: Vec<EntityId> = numbers.clone().map(|n| EntityId::new(FIRST + n)).collect();
            let rows: Vec<Vec<reddb_types::Value>> = numbers
                .map(|n| vec![reddb_types::Value::Integer((FIRST + n) as i64)])
                .collect();
            runtime
                .index_store_ref()
                .hash
                .paged_overlay_insert_columnar_batch("loading", &ids, &["id".to_string()], &rows);
        }
        let before = SCANNING_LOOKUPS.with(std::cell::Cell::get);
        let rows = |sql: &str| runtime.execute_query(sql).expect(sql).result.records.len();
        assert_eq!(rows("SELECT code FROM loading WHERE id = 2"), 1);
        assert_eq!(rows("SELECT id FROM loading WHERE code = 'absent'"), 0);
        runtime
            .execute_query("INSERT INTO loading (id, code) VALUES (3, 'c'), (4, 'd')")
            .expect("new keys");
        for (duplicate, sql) in [
            (
                "primary key",
                "INSERT INTO loading (id, code) VALUES (1, 'e')",
            ),
            (
                "primary key",
                "INSERT INTO loading (id, code) VALUES (4, 'e')",
            ),
            (
                "unique index",
                "INSERT INTO loading (id, code) VALUES (5, 'b')",
            ),
        ] {
            assert!(runtime.execute_query(sql).is_err(), "{duplicate}: {sql}");
        }
        assert_eq!(
            SCANNING_LOOKUPS.with(std::cell::Cell::get),
            before,
            "a lookup by key walked the collection"
        );
        assert_eq!(rows("SELECT id FROM loading"), 4);
    }

    #[test]
    fn paged_hash_answers_from_the_overlay_before_the_first_publication() {
        let directory = tempfile::tempdir().expect("unpublished HASH fixture");
        let options = RedDBOptions::persistent(directory.path().join("unpublished.rdb"))
            .with_memory_budget(64 * 1024 * 1024)
            .with_storage_profile(
                crate::storage::profile::StorageDeployPreset::PrimaryReplicaDev.selection(),
            )
            .expect("profile");
        let runtime = crate::storage::RedDB::with_disk_residency_for_qualification(|| {
            RedDBRuntime::with_options(options)
        })
        .expect("disk-resident runtime");
        for sql in [
            // An index that exists before its rows, and one built over rows.
            "CREATE TABLE early (id INTEGER, email TEXT)",
            "CREATE INDEX early_email ON early (email) USING HASH",
            "INSERT INTO early (id, email) VALUES (1, 'a'), (2, 'b')",
            "CREATE TABLE late (id INTEGER, email TEXT)",
            "INSERT INTO late (id, email) VALUES (1, 'a'), (2, 'b')",
            "CREATE INDEX late_email ON late (email) USING HASH",
            "UPDATE early SET email = 'c' WHERE id = 2",
            "DELETE FROM late WHERE id = 1",
        ] {
            runtime.execute_query(sql).expect(sql);
        }
        for (table, index) in [("early", "early_email"), ("late", "late_email")] {
            assert!(runtime.index_store_ref().hash.is_paged(table, index));
        }
        let rows = |sql: &str| runtime.execute_query(sql).expect(sql).result.records.len();
        // Nothing was checkpointed: there is no published index to read, and
        // the overlay holds every row, so no lookup walks the collection.
        let before = SCANNING_LOOKUPS.with(std::cell::Cell::get);
        for (sql, expected) in [
            ("SELECT id FROM early WHERE email = 'a'", 1),
            ("SELECT id FROM early WHERE email = 'b'", 0),
            ("SELECT id FROM early WHERE email = 'c'", 1),
            ("SELECT id FROM late WHERE email = 'a'", 0),
            ("SELECT id FROM late WHERE email = 'b'", 1),
        ] {
            assert_eq!(rows(sql), expected, "{sql}");
        }
        assert_eq!(
            SCANNING_LOOKUPS.with(std::cell::Cell::get),
            before,
            "a lookup walked the collection before the first checkpoint"
        );
    }

    const REPLAY_CHILD: &str = "REDDB_HASH_OVERLAY_REPLAY_PATH";
    const REPLAY_TEST: &str =
        "runtime::paged_hash_index::tests::rows_replayed_after_a_crash_are_found_by_key";

    fn replay_runtime(path: &std::path::Path) -> RedDBRuntime {
        replay_runtime_with(path, 64)
    }

    fn replay_runtime_with(path: &std::path::Path, budget_mib: u64) -> RedDBRuntime {
        let options = RedDBOptions::persistent(path)
            .with_memory_budget(budget_mib * 1024 * 1024)
            .with_storage_profile(
                crate::storage::profile::StorageDeployPreset::PrimaryReplicaDev.selection(),
            )
            .expect("profile");
        crate::storage::RedDB::with_disk_residency_for_qualification(|| {
            RedDBRuntime::with_options(options)
        })
        .expect("cold runtime")
    }

    #[test]
    fn rows_replayed_after_a_crash_are_found_by_key() {
        if let Some(path) = std::env::var_os(REPLAY_CHILD) {
            // The writer dies without a checkpoint: only the WAL has these.
            let runtime = replay_runtime(std::path::Path::new(&path));
            for sql in [
                "INSERT INTO replayed (id, email, v) VALUES ('fresh', 'fresh@x', 'new')",
                "UPDATE replayed SET v = 'changed' WHERE id = 'b'",
                "DELETE FROM replayed WHERE id = 'c'",
            ] {
                runtime.execute_query(sql).expect(sql);
            }
            std::process::exit(0);
        }
        let directory = tempfile::tempdir().expect("replay fixture");
        let path = directory.path().join("replay.rdb");
        {
            let seed = replay_runtime(&path);
            for sql in [
                "CREATE TABLE replayed (id TEXT PRIMARY KEY, email TEXT, v TEXT)",
                "CREATE UNIQUE INDEX replayed_email ON replayed (email) USING HASH",
                "INSERT INTO replayed (id, email, v) VALUES \
                 ('a', 'a@x', '1'), ('b', 'b@x', '2'), ('c', 'c@x', '3')",
            ] {
                seed.execute_query(sql).expect(sql);
            }
            seed.flush().expect("publish the base");
        }
        let status = std::process::Command::new(std::env::current_exe().expect("test binary"))
            .args(["--exact", REPLAY_TEST, "--nocapture"])
            .env(REPLAY_CHILD, &path)
            .status()
            .expect("writer child");
        assert!(status.success(), "writer child failed: {status}");

        let runtime = replay_runtime(&path);
        let affected = |sql: &str| runtime.execute_query(sql).expect(sql).affected_rows;
        let rows = |sql: &str| runtime.execute_query(sql).expect(sql).result.records.len();
        // Every statement below reaches its row through a HASH index.
        assert_eq!(rows("SELECT v FROM replayed WHERE id = 'fresh'"), 1);
        assert_eq!(rows("SELECT v FROM replayed WHERE id = 'c'"), 0);
        assert_eq!(
            affected("UPDATE replayed SET v = 'touched' WHERE id = 'fresh'"),
            1,
            "a row inserted before the crash must be updatable by key"
        );
        assert_eq!(
            affected("UPDATE replayed SET v = 'again' WHERE id = 'b'"),
            1,
            "a row updated before the crash must be updatable by key"
        );
        assert!(
            runtime
                .execute_query(
                    "INSERT INTO replayed (id, email, v) VALUES ('other', 'fresh@x', 'dup')"
                )
                .is_err(),
            "the unique index must still see the replayed row"
        );
        assert_eq!(affected("DELETE FROM replayed WHERE id = 'fresh'"), 1);
        assert_eq!(rows("SELECT v FROM replayed WHERE id = 'fresh'"), 0);
        assert_eq!(rows("SELECT id FROM replayed"), 2);
    }

    const UNPUBLISHED_REPLAY_CHILD: &str = "REDDB_HASH_UNPUBLISHED_REPLAY_PATH";
    const UNPUBLISHED_REPLAY_TEST: &str =
        "runtime::paged_hash_index::tests::a_table_that_crashed_before_its_first_checkpoint_is_read_by_key_without_a_scan";

    #[test]
    fn a_table_that_crashed_before_its_first_checkpoint_is_read_by_key_without_a_scan() {
        if let Some(path) = std::env::var_os(UNPUBLISHED_REPLAY_CHILD) {
            // The table is created, filled and lost with the process: no
            // checkpoint ever saw it, only the WAL has it.
            let runtime = replay_runtime(std::path::Path::new(&path));
            for sql in [
                "CREATE TABLE loaded (id TEXT PRIMARY KEY, email TEXT, v TEXT)",
                "CREATE UNIQUE INDEX loaded_email ON loaded (email) USING HASH",
                "INSERT INTO loaded (id, email, v) VALUES \
                 ('a', 'a@x', '1'), ('b', 'b@x', '2'), ('c', 'c@x', '3')",
            ] {
                runtime.execute_query(sql).expect(sql);
            }
            std::process::exit(0);
        }
        let directory = tempfile::tempdir().expect("replay fixture");
        let path = directory.path().join("unpublished-replay.rdb");
        drop(replay_runtime(&path));
        let status = std::process::Command::new(std::env::current_exe().expect("test binary"))
            .args(["--exact", UNPUBLISHED_REPLAY_TEST, "--nocapture"])
            .env(UNPUBLISHED_REPLAY_CHILD, &path)
            .status()
            .expect("writer child");
        assert!(status.success(), "writer child failed: {status}");

        let runtime = replay_runtime(&path);
        let rows = |sql: &str| runtime.execute_query(sql).expect(sql).result.records.len();
        let before = SCANNING_LOOKUPS.with(std::cell::Cell::get);
        assert_eq!(rows("SELECT v FROM loaded WHERE id = 'b'"), 1);
        assert_eq!(rows("SELECT v FROM loaded WHERE id = 'absent'"), 0);
        assert_eq!(rows("SELECT v FROM loaded WHERE email = 'c@x'"), 1);
        runtime
            .execute_query("INSERT INTO loaded (id, email, v) VALUES ('d', 'd@x', '4')")
            .expect("a new key is admitted");
        assert!(
            runtime
                .execute_query("INSERT INTO loaded (id, email, v) VALUES ('a', 'e@x', '5')")
                .is_err(),
            "the primary key must still see the replayed row"
        );
        assert!(
            runtime
                .execute_query("INSERT INTO loaded (id, email, v) VALUES ('f', 'b@x', '6')")
                .is_err(),
            "the unique index must still see the replayed row"
        );
        // A load that dies before its first checkpoint leaves every row in
        // the WAL. Reading each key by walking them all made a 1,000-row
        // INSERT into 358,000 replayed rows take five minutes.
        assert_eq!(
            SCANNING_LOOKUPS.with(std::cell::Cell::get),
            before,
            "a lookup walked the replayed rows"
        );
        assert_eq!(rows("SELECT id FROM loaded"), 4);
    }

    const LONG_REPLAY_CHILD: &str = "REDDB_HASH_LONG_REPLAY_PATH";
    const LONG_REPLAY_TEST: &str =
        "runtime::paged_hash_index::tests::a_replay_that_saves_in_the_middle_leaves_usable_indexes";

    #[test]
    fn a_replay_that_saves_in_the_middle_leaves_usable_indexes() {
        const ROWS: usize = 2_000;
        if let Some(path) = std::env::var_os(LONG_REPLAY_CHILD) {
            // More rows than the next start keeps in memory, only in the WAL.
            let runtime = replay_runtime_with(std::path::Path::new(&path), 1024);
            runtime
                .execute_query("CREATE TABLE long_replay (id INTEGER PRIMARY KEY, note TEXT)")
                .expect("table");
            let note = "x".repeat(8 * 1024);
            for first in (0..ROWS).step_by(100) {
                let rows: Vec<_> = (first..first + 100)
                    .map(|id| format!("({id}, '{note}')"))
                    .collect();
                runtime
                    .execute_query(&format!(
                        "INSERT INTO long_replay (id, note) VALUES {}",
                        rows.join(",")
                    ))
                    .expect("rows");
            }
            std::process::exit(0);
        }
        let directory = tempfile::tempdir().expect("replay fixture");
        let path = directory.path().join("long-replay.rdb");
        drop(replay_runtime(&path));
        let status = std::process::Command::new(std::env::current_exe().expect("test binary"))
            .args(["--exact", LONG_REPLAY_TEST, "--nocapture"])
            .env(LONG_REPLAY_CHILD, &path)
            .status()
            .expect("writer child");
        assert!(status.success(), "writer child failed: {status}");

        let runtime = replay_runtime(&path);
        assert!(
            runtime.db().store().replay_checkpoint_flushes() > 0,
            "the replay has to save in the middle for this test"
        );
        let rows = |sql: &str| runtime.execute_query(sql).expect(sql).result.records.len();
        let before = SCANNING_LOOKUPS.with(std::cell::Cell::get);
        for id in [0, ROWS / 2, ROWS - 1] {
            assert_eq!(
                rows(&format!("SELECT id FROM long_replay WHERE id = {id}")),
                1
            );
            assert!(
                runtime
                    .execute_query(&format!(
                        "INSERT INTO long_replay (id, note) VALUES ({id}, 'twice')"
                    ))
                    .is_err(),
                "the primary key must still see row {id}"
            );
        }
        runtime
            .execute_query(&format!(
                "INSERT INTO long_replay (id, note) VALUES ({ROWS}, 'new')"
            ))
            .expect("a new key is admitted");
        assert_eq!(
            SCANNING_LOOKUPS.with(std::cell::Cell::get),
            before,
            "a lookup walked the table"
        );
        assert_eq!(rows("SELECT id FROM long_replay"), ROWS + 1);
    }

    const RANGE_REPLAY_CHILD: &str = "REDDB_RANGE_OVERLAY_REPLAY_PATH";
    const RANGE_REPLAY_TEST: &str =
        "runtime::paged_hash_index::tests::rows_replayed_after_a_crash_are_found_by_range";

    #[test]
    fn rows_replayed_after_a_crash_are_found_by_range() {
        if let Some(path) = std::env::var_os(RANGE_REPLAY_CHILD) {
            // The writer dies without a checkpoint: only the WAL has these.
            let runtime = replay_runtime(std::path::Path::new(&path));
            for sql in [
                "INSERT INTO ranged (id, score) VALUES ('fresh', 15)",
                "UPDATE ranged SET score = 25 WHERE id = 'b'",
                "DELETE FROM ranged WHERE id = 'c'",
            ] {
                runtime.execute_query(sql).expect(sql);
            }
            // Maintenance removes the versions those statements retired.
            let store = runtime.db().store();
            let mut retired = Vec::new();
            store
                .get_collection("ranged")
                .expect("collection")
                .for_each_entity(|entity| {
                    if entity.xmax != 0 {
                        retired.push(entity.id);
                    }
                    true
                });
            let removed = store.delete_batch("ranged", &retired).expect("removal");
            assert_eq!(removed.len(), 2, "the old version of b, and c");
            std::process::exit(0);
        }
        let directory = tempfile::tempdir().expect("replay fixture");
        let path = directory.path().join("replay.rdb");
        {
            let seed = replay_runtime(&path);
            for sql in [
                "CREATE TABLE ranged (id TEXT PRIMARY KEY, score INTEGER)",
                "CREATE INDEX ranged_score ON ranged (score) USING BTREE",
                "INSERT INTO ranged (id, score) VALUES ('a', 10), ('b', 20), ('c', 30)",
            ] {
                seed.execute_query(sql).expect(sql);
            }
            seed.flush().expect("publish the base");
        }
        let status = std::process::Command::new(std::env::current_exe().expect("test binary"))
            .args(["--exact", RANGE_REPLAY_TEST, "--nocapture"])
            .env(RANGE_REPLAY_CHILD, &path)
            .status()
            .expect("writer child");
        assert!(status.success(), "writer child failed: {status}");

        let runtime = replay_runtime(&path);
        let ids = |sql: &str| {
            let mut ids: Vec<String> = runtime
                .execute_query(sql)
                .expect(sql)
                .result
                .records
                .iter()
                .filter_map(|record| match record.get("id") {
                    Some(Value::Text(id)) => Some(id.to_string()),
                    _ => None,
                })
                .collect();
            ids.sort();
            ids
        };
        assert_eq!(ids("SELECT id FROM ranged"), ["a", "b", "fresh"]);
        // The row inserted before the crash.
        assert_eq!(
            ids("SELECT id FROM ranged WHERE score BETWEEN 11 AND 19"),
            ["fresh"]
        );
        // The row that moved is at its new key and not at its old one.
        assert_eq!(
            ids("SELECT id FROM ranged WHERE score BETWEEN 21 AND 29"),
            ["b"]
        );
        assert!(ids("SELECT id FROM ranged WHERE score BETWEEN 19 AND 21").is_empty());
        // The deleted row is gone.
        assert!(ids("SELECT id FROM ranged WHERE score BETWEEN 29 AND 31").is_empty());

        // The published postings of the removed versions do not send a
        // statement back to walking the collection: the ordered index still
        // answers the range, and the equality index the key.
        let below = reddb_rql::ast::Filter::Compare {
            field: reddb_rql::ast::FieldRef::column("ranged", "score"),
            op: reddb_rql::ast::CompareOp::Lt,
            value: Value::Integer(100),
        };
        assert_eq!(
            runtime
                .index_store_ref()
                .paged_btree_lookup("ranged", &below)
                .expect("lookup")
                .map(|candidates| candidates.len()),
            Some(3)
        );
        let before = SCANNING_LOOKUPS.with(std::cell::Cell::get);
        assert_eq!(ids("SELECT id FROM ranged WHERE id = 'b'"), ["b"]);
        assert!(ids("SELECT id FROM ranged WHERE id = 'c'").is_empty());
        assert_eq!(SCANNING_LOOKUPS.with(std::cell::Cell::get), before);
    }

    #[test]
    fn indexes_keep_answering_after_a_column_is_declared() {
        let directory = tempfile::tempdir().expect("declared column fixture");
        let path = directory.path().join("declared.rdb");
        {
            let seed = replay_runtime(&path);
            for sql in [
                "CREATE TABLE declared (id TEXT PRIMARY KEY, email TEXT, score INTEGER)",
                "CREATE INDEX declared_email ON declared (email) USING HASH",
                "CREATE INDEX declared_score ON declared (score) USING BTREE",
                "INSERT INTO declared (id, email, score) VALUES \
                 ('a', 'a@x', 10), ('b', 'b@x', 20), ('c', 'c@x', 30)",
                // A collection that never had a declared schema.
                "INSERT INTO legacy (id, v) VALUES ('k1', '1'), ('k2', '2'), ('k3', '3')",
                "CREATE INDEX idx_id ON legacy (id) USING HASH",
            ] {
                seed.execute_query(sql).expect(sql);
            }
            seed.flush().expect("publish the base");
        }
        // The trees are published under the identity a reopened store computes.
        replay_runtime(&path).flush().expect("settle");
        {
            let runtime = replay_runtime(&path);
            for sql in [
                "ALTER TABLE declared ADD COLUMN note TEXT",
                "ALTER TABLE legacy ADD COLUMN id TEXT",
                "INSERT INTO declared (id, email, score, note) VALUES ('d', 'd@x', 25, 'new')",
                "INSERT INTO legacy (id, v) VALUES ('k4', '4')",
            ] {
                runtime.execute_query(sql).expect(sql);
            }
        }

        let runtime = replay_runtime(&path);
        let rows = |sql: &str| runtime.execute_query(sql).expect(sql).result.records.len();
        let scans = || SCANNING_LOOKUPS.with(std::cell::Cell::get);
        let before = scans();
        assert_eq!(rows("SELECT id FROM declared WHERE email = 'b@x'"), 1);
        assert_eq!(rows("SELECT id FROM declared WHERE email = 'd@x'"), 1);
        assert_eq!(rows("SELECT id FROM declared WHERE email = 'nobody@x'"), 0);
        assert_eq!(rows("SELECT v FROM legacy WHERE id = 'k2'"), 1);
        assert_eq!(rows("SELECT v FROM legacy WHERE id = 'k4'"), 1);
        assert_eq!(rows("SELECT v FROM legacy WHERE id = 'k9'"), 0);
        assert_eq!(
            scans(),
            before,
            "declaring a column sent lookups back to walking the collection"
        );
        let range = reddb_rql::ast::Filter::Between {
            field: reddb_rql::ast::FieldRef::column("declared", "score"),
            low: Value::Integer(15),
            high: Value::Integer(26),
        };
        assert_eq!(
            runtime
                .index_store_ref()
                .paged_btree_lookup("declared", &range)
                .expect("lookup")
                .map(|candidates| candidates.len()),
            Some(2),
            "the ordered index stopped answering after a column was declared"
        );

        // The next checkpoint publishes the trees under the current identity.
        runtime.flush().expect("republish");
        drop(runtime);
        let runtime = replay_runtime(&path);
        let rows = |sql: &str| runtime.execute_query(sql).expect(sql).result.records.len();
        let before = scans();
        assert_eq!(rows("SELECT id FROM declared WHERE email = 'd@x'"), 1);
        assert_eq!(rows("SELECT v FROM legacy WHERE id = 'k4'"), 1);
        assert_eq!(scans(), before);
    }

    #[test]
    fn select_of_an_absent_key_does_not_walk_the_collection() {
        // More rows than the reopened page cache can hold, so walking the
        // collection shows up as page loads. The payload is noise: a repeated
        // byte compresses until the whole collection fits in the cache.
        const ROWS: usize = 8_000;
        let directory = tempfile::tempdir().expect("absent key fixture");
        let options = RedDBOptions::persistent(directory.path().join("absent.rdb"))
            .with_memory_budget(64 * 1024 * 1024)
            .with_storage_profile(
                crate::storage::profile::StorageDeployPreset::PrimaryReplicaDev.selection(),
            )
            .expect("profile");
        let seed = RedDBRuntime::with_options(options.clone()).expect("seed");
        seed.execute_query("CREATE TABLE ledger (id TEXT PRIMARY KEY, code TEXT, payload TEXT)")
            .expect("create");
        let mut state = 0x4d595df4d0f33173_u64;
        let mut payload = || {
            (0..2000)
                .map(|_| {
                    state ^= state << 13;
                    state ^= state >> 7;
                    state ^= state << 17;
                    char::from(b'a' + (state % 26) as u8)
                })
                .collect::<String>()
        };
        for batch in 0..ROWS / 100 {
            let rows = (0..100)
                .map(|row| {
                    let row = batch * 100 + row;
                    format!("('{row}', '{row}', '{}')", payload())
                })
                .collect::<Vec<_>>()
                .join(",");
            seed.execute_query(&format!(
                "INSERT INTO ledger (id, code, payload) VALUES {rows}"
            ))
            .expect("seed rows");
        }
        seed.flush().expect("seed checkpoint");
        drop(seed);
        let runtime = crate::storage::RedDB::with_disk_residency_for_qualification(|| {
            RedDBRuntime::with_options(options.with_memory_budget(16 * 1024 * 1024))
        })
        .expect("cold runtime");
        let pager = Arc::clone(runtime.db().store().pager().expect("pager"));
        let loads = |sql: &str| {
            let before = pager.cache_stats().misses;
            let rows = runtime.execute_query(sql).expect(sql).result.records.len();
            (rows, pager.cache_stats().misses - before)
        };

        // The automatic index on `id` knows no row has the key.
        let (rows, absent) = loads("SELECT id FROM ledger WHERE id = 'never-inserted'");
        assert_eq!(rows, 0);
        // The same question without an index has to read the collection.
        let (rows, walked) = loads("SELECT id FROM ledger WHERE code = 'never-inserted'");
        assert_eq!(rows, 0);
        assert!(
            walked > 200,
            "fixture must be larger than the page cache: a walk loaded {walked} pages"
        );
        assert!(
            absent < 32,
            "an absent indexed key loaded {absent} pages; a walk loads {walked}"
        );

        // A present key still answers, and a literal of another type than the
        // declared column keeps the scan and its comparison rules.
        assert_eq!(loads("SELECT id FROM ledger WHERE id = '4321'").0, 1);
        assert_eq!(
            loads("SELECT id FROM ledger WHERE id = 4321").0,
            loads("SELECT id FROM ledger WHERE code = 4321").0,
            "an indexed and an unindexed TEXT column must agree on a numeric literal"
        );
    }

    #[test]
    fn cold_scan_does_not_wait_for_a_checkpoint_appending_to_its_base() {
        // More rows than the reopened page cache can hold, so the scan has to
        // load pages whatever the boot already read.
        const ROWS: usize = 10_000;
        let directory = tempfile::tempdir().expect("wide fixture");
        let options = RedDBOptions::persistent(directory.path().join("wide.rdb"))
            .with_memory_budget(64 * 1024 * 1024)
            .with_storage_profile(
                crate::storage::profile::StorageDeployPreset::PrimaryReplicaDev.selection(),
            )
            .expect("profile");
        let seed = RedDBRuntime::with_options(options.clone()).expect("seed");
        seed.execute_query("CREATE TABLE wide (seq INTEGER, payload TEXT)")
            .expect("create");
        let payload = "x".repeat(2000);
        for batch in 0..ROWS / 100 {
            let rows = (0..100)
                .map(|row| format!("({}, '{payload}')", batch * 100 + row))
                .collect::<Vec<_>>()
                .join(",");
            seed.execute_query(&format!("INSERT INTO wide (seq, payload) VALUES {rows}"))
                .expect("seed rows");
        }
        seed.flush().expect("seed checkpoint");
        drop(seed);
        let runtime = crate::storage::RedDB::with_disk_residency_for_qualification(|| {
            RedDBRuntime::with_options(options.with_memory_budget(16 * 1024 * 1024))
        })
        .expect("cold runtime");
        // One resident row gives the next checkpoint an append to the base.
        runtime
            .execute_query("INSERT INTO wide (seq, payload) VALUES (10000, 'new')")
            .expect("pending row");
        let store = runtime.db().store();
        let pager = Arc::clone(store.pager().expect("pager"));
        let manager = store.get_collection("wide").expect("wide");

        // The scan holds the collection's base while it reads. A checkpoint
        // holds the ownership epoch throughout and needs that base to itself
        // to append to it, so a scan that waited for the epoch on every page
        // it had to load kept the base from the checkpoint until it was over.
        // The scan takes those pages from the file instead.
        let epoch = pager.lock_ownership_mutations();
        let scanned = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let (scan_ended, scan_done) = std::sync::mpsc::channel();
        let reader = {
            let scanned = Arc::clone(&scanned);
            std::thread::spawn(move || {
                let result = manager
                    .try_for_each_entity(usize::MAX, |_| {
                        scanned.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        true
                    })
                    .map_err(|error| error.to_string());
                scan_ended.send(()).expect("report scan");
                result
            })
        };
        scan_done
            .recv_timeout(std::time::Duration::from_secs(60))
            .expect("a cold scan waited for another thread's ownership epoch");
        assert_eq!(scanned.load(std::sync::atomic::Ordering::Relaxed), ROWS + 1);
        let (checkpointed, checkpoint_done) = std::sync::mpsc::channel();
        let checkpoint = {
            let runtime = runtime.clone();
            std::thread::spawn(move || {
                let result = runtime.flush().map_err(|error| error.to_string());
                checkpointed.send(result).expect("report checkpoint");
            })
        };
        std::thread::sleep(std::time::Duration::from_millis(300));
        drop(epoch);
        checkpoint_done
            .recv_timeout(std::time::Duration::from_secs(60))
            .expect("a checkpoint did not finish after a cold scan of the base it appends to")
            .expect("checkpoint");
        checkpoint.join().expect("checkpoint thread");
        reader.join().expect("reader thread").expect("scan");
        assert_eq!(scanned.load(std::sync::atomic::Ordering::Relaxed), ROWS + 1);
    }

    #[test]
    fn cold_read_does_not_deadlock_with_a_publication_sealing_its_tree() {
        let (_directory, runtime) = fixture();
        let store = runtime.db().store();
        let pager = Arc::clone(store.pager().expect("pager"));
        let manager = store.get_collection("hash_rows").expect("hash_rows");
        let (reading, reader_started) = std::sync::mpsc::channel();
        let (published, publication_done) = std::sync::mpsc::channel();
        let (store, pager, manager) = (&store, &pager, &manager);
        std::thread::scope(|scope| {
            let publication = scope.spawn(move || {
                // A publication holds the fence and the pager's ownership
                // epoch for its whole duration, and seals each tree inside.
                let _fence = store.vault_publication_lock.lock();
                let _epoch = pager.lock_ownership_mutations();
                reader_started.recv().expect("reader is about to read");
                // Let the reader reach a page that is not cached.
                std::thread::sleep(std::time::Duration::from_millis(300));
                let result = store
                    .flush_paged_registry()
                    .map_err(|error| error.to_string());
                published.send(result).expect("report publication");
            });
            let reader = scope.spawn(move || {
                reading.send(()).expect("announce read");
                let mut rows = 0;
                manager
                    .try_for_each_entity(usize::MAX, |_| {
                        rows += 1;
                        true
                    })
                    .map(|()| rows)
                    .map_err(|error| error.to_string())
            });
            publication_done
                .recv_timeout(std::time::Duration::from_secs(30))
                .expect("a publication deadlocked with a cold read of the tree it was sealing")
                .expect("publication");
            publication.join().expect("publication thread");
            assert_eq!(reader.join().expect("reader thread").expect("cold read"), 2);
        });
    }

    #[test]
    fn paged_hash_candidates_retain_admission_until_iterator_is_dropped() {
        let (_directory, runtime) = fixture();
        let accounting = runtime.memory_accounting();
        let before = accounting.used_bytes(MemoryPool::QueryBuffers);
        let ids = lookup(&runtime, "alpha");
        let retained = accounting.used_bytes(MemoryPool::QueryBuffers);
        assert!(retained > before);
        let mut iterator = ids.into_iter();
        assert!(iterator.next().is_some());
        assert_eq!(accounting.used_bytes(MemoryPool::QueryBuffers), retained);
        drop(iterator);
        assert_eq!(accounting.used_bytes(MemoryPool::QueryBuffers), before);
        drop(runtime.try_reserve_query_buffer(0).expect("sample"));
        let available = accounting.budget().resolved_bytes - accounting.total_used_bytes();
        let held = runtime
            .try_reserve_query_buffer((available - 16 * 1024) as usize)
            .expect("pressure");
        let error = runtime
            .index_store_ref()
            .hash
            .lookup_owned("hash_rows", "by_email", b"alpha")
            .expect_err("deny before allocating");
        assert!(error.to_string().contains("workspace exceeds"), "{error}");
        drop(held);
        assert_eq!(lookup(&runtime, "alpha").len(), 1);
    }

    #[test]
    fn paged_hash_digest_collisions_recheck_full_keys() {
        let (_directory, runtime) = fixture();
        let store = runtime.db().store();
        let projection = Arc::new(HashProjection {
            stored_keys: StoredKeys::InOrder,
            uuid_columns: Arc::default(),
            columns: vec!["email".into()],
            key_bytes_max: 4 * 1024 * 1024,
            schema: store
                .get_collection("hash_rows")
                .expect("hash_rows")
                .column_schema(),
            is_document: false,
            forced_digest: Some([7; 32]),
        });
        let identity = SecondaryIndexIdentity {
            codec_version: 1,
            definition: [9; 32],
        };
        store.unregister_secondary_index("hash_rows", "by_email");
        store
            .register_secondary_index(
                "hash_rows",
                "by_email",
                identity.clone(),
                projection.clone(),
            )
            .expect("colliding projection");
        store.persist().expect("publish collision fixture");
        runtime.index_store_ref().hash.install_paged(
            "hash_rows",
            "by_email",
            Arc::new(RuntimeHashIndex {
                runtime: Arc::downgrade(&runtime.inner),
                collection: "hash_rows".into(),
                name: "by_email".into(),
                identity,
                projection,
                join_index: None,
                retired: parking_lot::RwLock::new(std::collections::HashSet::new()),
                retired_count: CacheAligned(std::sync::atomic::AtomicUsize::new(0)),
                overlay: OverlayHash::default(),
                generation: CacheAligned(std::sync::atomic::AtomicU64::new(0)),
                cached_secondary: SecondaryCacheRwLock::new(None),
            }),
        );
        assert_eq!(lookup(&runtime, "alpha").len(), 1);
        assert_eq!(lookup(&runtime, "beta").len(), 1);
        assert_ne!(lookup(&runtime, "alpha")[0], lookup(&runtime, "beta")[0]);
        assert!(lookup(&runtime, "absent").is_empty());
    }

    #[test]
    fn paged_hash_page_errors_reach_select_update_delete_and_unique_admission() {
        use crate::storage::engine::{Page, PageType};
        let (directory, runtime) = fixture();
        let store = runtime.db().store();
        let schema = store
            .get_collection("hash_rows")
            .expect("hash_rows")
            .column_schema();
        let identity = projection_identity(
            StoredKeys::InOrder,
            &["email".into()],
            schema.as_deref().map(Vec::as_slice),
            false,
            &[],
            &[],
            false,
        );
        let native = store
            .secondary_index("hash_rows", "by_email", &identity)
            .expect("published native root");
        let pager = store.pager().expect("pager");
        let root = native.root_page_id();
        let original = pager.read_page(root).expect("original");
        pager
            .write_page(root, Page::new(PageType::Overflow, root))
            .expect("corrupt fixture index");
        let read = "SELECT id FROM hash_rows WHERE email = 'alpha'";
        for sql in [
            read,
            "UPDATE hash_rows SET email = 'changed' WHERE email = 'alpha'",
            "DELETE FROM hash_rows WHERE email = 'alpha'",
            "INSERT INTO hash_rows (id, email) VALUES (3, 'alpha')",
        ] {
            let error = runtime
                .execute_query(sql)
                .err()
                .expect("index failure must propagate");
            assert!(
                error.to_string().contains("hash index read failed"),
                "{sql}: {error}"
            );
        }
        pager.write_page(root, original).expect("restore");
        // Proof-verified trees fail closed after page corruption until reopen;
        // once the page image is restored, reopening cleanly serves the key again.
        drop(native);
        drop(store);
        drop(runtime);
        let reopened = replay_runtime(&directory.path().join("hash.rdb"));
        assert_eq!(lookup(&reopened, "alpha").len(), 1);
    }

    #[test]
    fn m14_published_point_reads_zero_page_clones_and_zero_blake3_recomputes() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("m14-zero-clone-secidx.rdb");
        let opts = crate::RedDBOptions::persistent(&path)
            .with_memory_budget(64 * 1024 * 1024)
            .with_bounded_disk_residency(true)
            .with_auto_checkpoint(0);
        let mut runtime = RedDBRuntime::with_options(opts).expect("runtime");
        runtime.stop_background_tasks_for_test();
        runtime
            .execute_query("SET CONFIG runtime.result_cache.enabled = false")
            .expect("disable result cache");
        runtime
            .execute_query(
                "CREATE TABLE m14_zc (id INTEGER PRIMARY KEY, grp INTEGER, payload BLOB)",
            )
            .expect("create table");
        runtime
            .execute_query("CREATE INDEX idx_m14_zc_grp ON m14_zc (grp)")
            .expect("create secondary index");

        let inline_payload: Vec<u8> = (0..128u32).map(|i| (i & 0xFF) as u8).collect();
        let mut prng: u64 = 0x9E37_79B9_7F4A_7C15;
        let overflow_payload: Vec<u8> = (0..9_000usize)
            .map(|_| {
                prng ^= prng << 13;
                prng ^= prng >> 7;
                prng ^= prng << 17;
                (prng >> 56) as u8
            })
            .collect();

        // 200 inline rows, 16 incompressible 9,000 B overflow rows, and 1,200
        // duplicate-group rows (spanning multiple secondary-index leaves).
        runtime.execute_query("BEGIN").expect("begin bulk load");
        for id in 1i64..=200 {
            runtime
                .execute_query_with_params(
                    "INSERT INTO m14_zc (id, grp, payload) VALUES ($1, $2, $3)",
                    &[
                        Value::Integer(id),
                        Value::Integer(id % 10),
                        Value::Blob(inline_payload.clone()),
                    ],
                )
                .expect("insert inline");
        }
        for id in 1_001i64..=1_016 {
            runtime
                .execute_query_with_params(
                    "INSERT INTO m14_zc (id, grp, payload) VALUES ($1, $2, $3)",
                    &[
                        Value::Integer(id),
                        Value::Integer(99),
                        Value::Blob(overflow_payload.clone()),
                    ],
                )
                .expect("insert overflow");
        }
        for id in 2_001i64..=3_200 {
            runtime
                .execute_query_with_params(
                    "INSERT INTO m14_zc (id, grp, payload) VALUES ($1, $2, $3)",
                    &[
                        Value::Integer(id),
                        Value::Integer(777),
                        Value::Blob(inline_payload.clone()),
                    ],
                )
                .expect("insert multi-leaf dup group");
        }
        runtime.execute_query("COMMIT").expect("commit bulk load");
        runtime.checkpoint().expect("publish paged B-trees");

        let store = runtime.db().store();
        let pager = store.pager().expect("pager");
        let inline_sql = "SELECT id, grp, payload FROM m14_zc WHERE id = 42";
        let overflow_sql = "SELECT id, grp, payload FROM m14_zc WHERE id = 1007";
        let miss_sql = "SELECT id, grp, payload FROM m14_zc WHERE id = 999999";

        // Warm secondary index, primary B-tree, overflow chain, and proof digests once.
        let r_inline = runtime.execute_query(inline_sql).expect("warm inline");
        assert_eq!(r_inline.result.records.len(), 1);
        assert_eq!(
            r_inline.result.records[0].get("payload"),
            Some(&Value::Blob(inline_payload.clone()))
        );
        let r_ovf = runtime.execute_query(overflow_sql).expect("warm overflow");
        assert_eq!(r_ovf.result.records.len(), 1);
        assert_eq!(
            r_ovf.result.records[0].get("payload"),
            Some(&Value::Blob(overflow_payload.clone()))
        );
        let r_miss = runtime.execute_query(miss_sql).expect("warm miss");
        assert!(r_miss.result.records.is_empty());

        let before = pager.cache_stats();
        for _ in 0..32 {
            let res = runtime.execute_query(inline_sql).expect("hot inline");
            assert_eq!(res.result.records.len(), 1);
            assert_eq!(res.result.records[0].get("id"), Some(&Value::Integer(42)));
            assert_eq!(
                res.result.records[0].get("payload"),
                Some(&Value::Blob(inline_payload.clone()))
            );

            let res = runtime.execute_query(overflow_sql).expect("hot overflow");
            assert_eq!(res.result.records.len(), 1);
            assert_eq!(res.result.records[0].get("id"), Some(&Value::Integer(1007)));
            assert_eq!(
                res.result.records[0].get("payload"),
                Some(&Value::Blob(overflow_payload.clone()))
            );

            let res = runtime.execute_query(miss_sql).expect("hot miss");
            assert!(res.result.records.is_empty());
        }
        let after = pager.cache_stats();
        assert_eq!(
            after
                .owned_clone_hits
                .saturating_sub(before.owned_clone_hits),
            0,
            "warm published inline, 9 KiB overflow, and miss point reads must perform 0 hot 16 KiB Page::clones"
        );
        assert_eq!(
            after.misses.saturating_sub(before.misses),
            0,
            "warm published point reads must incur 0 cache misses / cold BLAKE3 recomputes"
        );
        assert!(
            after.hits.saturating_sub(before.hits) >= 192,
            "warm lookups must actually traverse borrowed cached B-tree pages: delta={}",
            after.hits.saturating_sub(before.hits)
        );

        // Multi-leaf duplicate-group secondary index lookup (1,200 postings) & MVCC update/delete.
        let dup_grp = runtime
            .execute_query("SELECT COUNT(*) AS cnt FROM m14_zc WHERE grp = 777")
            .expect("multi-leaf group count");
        assert_eq!(
            dup_grp.result.records[0].get("cnt"),
            Some(&Value::Integer(1_200))
        );

        let ovf_grp = runtime
            .execute_query("SELECT COUNT(*) AS cnt FROM m14_zc WHERE grp = 99")
            .expect("overflow group count");
        assert_eq!(
            ovf_grp.result.records[0].get("cnt"),
            Some(&Value::Integer(16))
        );

        runtime
            .execute_query("UPDATE m14_zc SET grp = 888 WHERE id = 1007")
            .expect("update published row");
        runtime
            .execute_query("DELETE FROM m14_zc WHERE id = 42")
            .expect("delete published row");
        assert!(runtime
            .execute_query(inline_sql)
            .expect("deleted row")
            .result
            .records
            .is_empty());
        let updated = runtime.execute_query(overflow_sql).expect("updated row");
        assert_eq!(updated.result.records.len(), 1);
        assert_eq!(
            updated.result.records[0].get("grp"),
            Some(&Value::Integer(888))
        );
    }

    fn b90c_sorted_names(runtime: &RedDBRuntime, sql: &str) -> Vec<String> {
        let mut names: Vec<String> = runtime
            .execute_query(sql)
            .expect(sql)
            .result
            .records
            .into_iter()
            .filter_map(|rec| match rec.get("name") {
                Some(Value::Text(s)) => Some(s.to_string()),
                _ => None,
            })
            .collect();
        names.sort();
        names
    }

    fn b90c_rid_for_name(runtime: &RedDBRuntime, table: &str, name: &str) -> i64 {
        let sql = format!("SELECT rid FROM {table} WHERE name = '{name}'");
        let res = runtime.execute_query(&sql).expect(&sql);
        assert_eq!(
            res.result.records.len(),
            1,
            "expected exactly 1 row for {name} in {table}, got {:?}",
            res.result.records
        );
        match res.result.records[0].get("rid") {
            Some(Value::Integer(v)) => *v,
            Some(Value::UnsignedInteger(v)) => i64::try_from(*v).expect("rid fits i64"),
            other => panic!("unexpected rid for {name}: {other:?}"),
        }
    }

    fn b90c_open_runtime(path: std::path::PathBuf, paged: bool) -> (RedDBOptions, RedDBRuntime) {
        let options = if paged {
            RedDBOptions::persistent(path)
                .with_memory_budget(64 * 1024 * 1024)
                .with_storage_profile(
                    crate::storage::profile::StorageDeployPreset::PrimaryReplicaDev.selection(),
                )
                .expect("profile")
        } else {
            RedDBOptions::persistent(path)
        };
        let runtime = if paged {
            crate::storage::RedDB::with_disk_residency_for_qualification(|| {
                RedDBRuntime::with_options(options.clone())
            })
            .expect("paged runtime")
        } else {
            RedDBRuntime::with_options(options.clone()).expect("resident runtime")
        };
        (options, runtime)
    }

    #[test]
    fn b90c_document_hash_and_btree_id_coexistence_before_after_checkpoint_reopen() {
        for method in ["HASH", "BTREE"] {
            for insert_before_index in [true, false] {
                for paged in [false, true] {
                    let dir = tempfile::tempdir().expect("b90c tempdir");
                    let path = dir.path().join("b90c.rdb");
                    let (options, runtime) = b90c_open_runtime(path, paged);

                    runtime
                        .execute_query("CREATE COLLECTION docs KIND DOCUMENT")
                        .expect("create docs");

                    let create_idx_sql =
                        format!("CREATE INDEX idx_docs_id ON docs (id) USING {method}");
                    if !insert_before_index {
                        runtime.execute_query(&create_idx_sql).expect("create idx");
                    }

                    // 1. Solo id-less doc.
                    runtime
                        .execute_query(r#"INSERT INTO docs DOCUMENT VALUES ({"name":"solo"})"#)
                        .expect("insert solo");
                    let r_solo = b90c_rid_for_name(&runtime, "docs", "solo");

                    // 2. Coexistence pair: id-less `absent` (rid=R) + explicit `{"id": R, "name":"also"}`.
                    runtime
                        .execute_query(r#"INSERT INTO docs DOCUMENT VALUES ({"name":"absent"})"#)
                        .expect("insert absent");
                    let r_absent = b90c_rid_for_name(&runtime, "docs", "absent");
                    runtime
                        .execute_query(&format!(
                            r#"INSERT INTO docs DOCUMENT VALUES ({{"id":{r_absent},"name":"also"}})"#
                        ))
                        .expect("insert also");

                    // 3. Explicit `"id": null` must never fall back to LogicalId.
                    runtime
                        .execute_query(
                            r#"INSERT INTO docs DOCUMENT VALUES ({"id":null,"name":"null_id"})"#,
                        )
                        .expect("insert null_id");
                    let r_null = b90c_rid_for_name(&runtime, "docs", "null_id");

                    // 4. Explicit `"id": 50` (rid=R_other) + another doc with explicit `"id": R_other`.
                    runtime
                        .execute_query(
                            r#"INSERT INTO docs DOCUMENT VALUES ({"id":50,"name":"other"})"#,
                        )
                        .expect("insert other");
                    let r_other = b90c_rid_for_name(&runtime, "docs", "other");
                    runtime
                        .execute_query(&format!(
                            r#"INSERT INTO docs DOCUMENT VALUES ({{"id":{r_other},"name":"collision"}})"#
                        ))
                        .expect("insert collision");

                    if insert_before_index {
                        runtime.execute_query(&create_idx_sql).expect("create idx");
                    }

                    let verify = |rt: &RedDBRuntime, phase: &str| {
                        let ctx = format!(
                            "method={method} insert_before={insert_before_index} paged={paged} phase={phase}"
                        );
                        assert_eq!(
                            b90c_sorted_names(
                                rt,
                                &format!("SELECT name FROM docs WHERE id = {r_solo}")
                            ),
                            vec!["solo".to_string()],
                            "solo id-less lookup failed ({ctx})"
                        );
                        assert_eq!(
                            b90c_sorted_names(
                                rt,
                                &format!("SELECT name FROM docs WHERE id = {r_absent}")
                            ),
                            vec!["absent".to_string(), "also".to_string()],
                            "coexistence equality lookup failed ({ctx})"
                        );
                        assert_eq!(
                            b90c_sorted_names(
                                rt,
                                &format!(
                                    "SELECT name FROM docs WHERE id BETWEEN {r_absent} AND {r_absent}"
                                )
                            ),
                            vec!["absent".to_string(), "also".to_string()],
                            "coexistence range lookup failed ({ctx})"
                        );
                        assert!(
                            b90c_sorted_names(
                                rt,
                                &format!("SELECT name FROM docs WHERE id = {r_null}")
                            )
                            .is_empty(),
                            "explicit id:null must not match LogicalId ({ctx})"
                        );
                        assert_eq!(
                            b90c_sorted_names(
                                rt,
                                &format!("SELECT name FROM docs WHERE id = {r_other}")
                            ),
                            vec!["collision".to_string()],
                            "explicit id:50 doc must not match its LogicalId ({ctx})"
                        );
                        assert_eq!(
                            b90c_sorted_names(rt, "SELECT name FROM docs WHERE id = 50"),
                            vec!["other".to_string()],
                            "explicit id:50 lookup failed ({ctx})"
                        );
                    };

                    // Phase 1: live RAM / overlay.
                    verify(&runtime, "live");

                    // Phase 2: post-checkpoint.
                    runtime.flush().expect("flush checkpoint");
                    verify(&runtime, "post_checkpoint");
                    drop(runtime);

                    // Phase 3: cold reopen.
                    let reopened = if paged {
                        crate::storage::RedDB::with_disk_residency_for_qualification(|| {
                            RedDBRuntime::with_options(options.clone())
                        })
                        .expect("reopen paged")
                    } else {
                        RedDBRuntime::with_options(options.clone()).expect("reopen resident")
                    };
                    if paged && method == "HASH" {
                        assert!(
                            reopened
                                .index_store_ref()
                                .hash
                                .is_paged("docs", "idx_docs_id"),
                            "expected paged HASH provider after reopen"
                        );
                    }
                    verify(&reopened, "cold_reopen");
                }
            }
        }
    }

    #[test]
    fn b90c_document_id_index_live_update_and_delete_maintenance() {
        for method in ["HASH", "BTREE"] {
            for paged in [false, true] {
                let dir = tempfile::tempdir().expect("b90c dml tempdir");
                let path = dir.path().join("b90c_dml.rdb");
                let (options, runtime) = b90c_open_runtime(path, paged);

                runtime
                    .execute_query("CREATE COLLECTION docs KIND DOCUMENT")
                    .expect("create docs");
                runtime
                    .execute_query(&format!(
                        "CREATE INDEX idx_docs_id ON docs (id) USING {method}"
                    ))
                    .expect("create idx");

                for doc in [
                    r#"{"name":"upd_add"}"#,
                    r#"{"name":"upd_null"}"#,
                    r#"{"name":"upd_rename"}"#,
                    r#"{"name":"del_me"}"#,
                    r#"{"id":77,"name":"keep"}"#,
                ] {
                    runtime
                        .execute_query(&format!("INSERT INTO docs DOCUMENT VALUES ({doc})"))
                        .expect("insert doc");
                }

                let r_add = b90c_rid_for_name(&runtime, "docs", "upd_add");
                let r_null = b90c_rid_for_name(&runtime, "docs", "upd_null");
                let r_rename = b90c_rid_for_name(&runtime, "docs", "upd_rename");
                let r_del = b90c_rid_for_name(&runtime, "docs", "del_me");

                assert_eq!(
                    b90c_sorted_names(
                        &runtime,
                        &format!("SELECT name FROM docs WHERE id = {r_add}")
                    ),
                    vec!["upd_add".to_string()]
                );
                assert_eq!(
                    b90c_sorted_names(
                        &runtime,
                        &format!("SELECT name FROM docs WHERE id = {r_null}")
                    ),
                    vec!["upd_null".to_string()]
                );
                assert_eq!(
                    b90c_sorted_names(
                        &runtime,
                        &format!("SELECT name FROM docs WHERE id = {r_rename}")
                    ),
                    vec!["upd_rename".to_string()]
                );
                assert_eq!(
                    b90c_sorted_names(
                        &runtime,
                        &format!("SELECT name FROM docs WHERE id = {r_del}")
                    ),
                    vec!["del_me".to_string()]
                );

                // Promote id-less doc to explicit id = 9999.
                runtime
                    .execute_query(&format!("UPDATE docs SET id = 9999 WHERE id = {r_add}"))
                    .expect("update add explicit id");
                // Set id-less doc to explicit id = NULL.
                runtime
                    .execute_query(&format!("UPDATE docs SET id = NULL WHERE id = {r_null}"))
                    .expect("update set id null");
                // Update non-id field on id-less doc (MVCC new physical version, same logical_id).
                runtime
                    .execute_query(&format!(
                        "UPDATE docs SET name = 'renamed' WHERE id = {r_rename}"
                    ))
                    .expect("update non-id field on id-less doc");
                // Delete id-less doc by its fallback LogicalId.
                runtime
                    .execute_query(&format!("DELETE FROM docs WHERE id = {r_del}"))
                    .expect("delete id-less doc");

                let verify = |rt: &RedDBRuntime, phase: &str| {
                    let ctx = format!("method={method} paged={paged} phase={phase}");
                    assert!(
                        b90c_sorted_names(rt, &format!("SELECT name FROM docs WHERE id = {r_add}"))
                            .is_empty(),
                        "old LogicalId must be retired after adding explicit id ({ctx})"
                    );
                    assert_eq!(
                        b90c_sorted_names(rt, "SELECT name FROM docs WHERE id = 9999"),
                        vec!["upd_add".to_string()],
                        "new explicit id=9999 must be indexed ({ctx})"
                    );
                    assert!(
                        b90c_sorted_names(
                            rt,
                            &format!("SELECT name FROM docs WHERE id = {r_null}")
                        )
                        .is_empty(),
                        "old LogicalId must be retired after setting id=NULL ({ctx})"
                    );
                    assert_eq!(
                        b90c_sorted_names(
                            rt,
                            &format!("SELECT name FROM docs WHERE id = {r_rename}")
                        ),
                        vec!["renamed".to_string()],
                        "MVCC-updated id-less doc must remain indexed under stable logical_id ({ctx})"
                    );
                    assert!(
                        b90c_sorted_names(rt, &format!("SELECT name FROM docs WHERE id = {r_del}"))
                            .is_empty(),
                        "deleted id-less doc must not remain indexed ({ctx})"
                    );
                    assert_eq!(
                        b90c_sorted_names(rt, "SELECT name FROM docs WHERE id = 77"),
                        vec!["keep".to_string()],
                        "unrelated doc must remain indexed ({ctx})"
                    );
                };

                verify(&runtime, "live");
                runtime.flush().expect("flush");
                verify(&runtime, "post_checkpoint");
                drop(runtime);

                let reopened = if paged {
                    crate::storage::RedDB::with_disk_residency_for_qualification(|| {
                        RedDBRuntime::with_options(options.clone())
                    })
                    .expect("reopen paged")
                } else {
                    RedDBRuntime::with_options(options.clone()).expect("reopen resident")
                };
                verify(&reopened, "cold_reopen");
                // Also verify deleting the MVCC-updated id-less doc after reopen cleans up cleanly.
                reopened
                    .execute_query(&format!("DELETE FROM docs WHERE id = {r_rename}"))
                    .expect("delete renamed id-less doc");
                assert!(
                    b90c_sorted_names(
                        &reopened,
                        &format!("SELECT name FROM docs WHERE id = {r_rename}")
                    )
                    .is_empty(),
                    "deleted MVCC-updated id-less doc must not remain indexed"
                );
            }
        }
    }

    #[test]
    fn b90c_document_body_dot_id_and_table_no_spurious_logical_id_fallback() {
        // 1. Identity salting only affects `is_document && columns.contains("id")`.
        let non_doc_id = projection_identity(
            StoredKeys::InOrder,
            &["id".into()],
            None,
            false,
            &[],
            &[],
            false,
        );
        let doc_id = projection_identity(
            StoredKeys::InOrder,
            &["id".into()],
            None,
            false,
            &[],
            &[],
            true,
        );
        assert_ne!(
            non_doc_id, doc_id,
            "Document(id) identity must salt so older incomplete disk trees rebuild"
        );
        let non_doc_name = projection_identity(
            StoredKeys::InOrder,
            &["name".into()],
            None,
            false,
            &[],
            &[],
            false,
        );
        let doc_name = projection_identity(
            StoredKeys::InOrder,
            &["name".into()],
            None,
            false,
            &[],
            &[],
            true,
        );
        assert_eq!(
            non_doc_name, doc_name,
            "Non-id Document indexes must keep byte-identical identity"
        );

        let dir = tempfile::tempdir().expect("b90c negative tempdir");
        let (_, runtime) = b90c_open_runtime(dir.path().join("b90c_neg.rdb"), false);

        // 2. Regular TABLE with nullable `id` and JSON `body` must NEVER fall back to LogicalId.
        runtime
            .execute_query("CREATE TABLE tbl (id INTEGER, body JSON, name TEXT)")
            .expect("create tbl");
        runtime
            .execute_query("CREATE INDEX idx_tbl_id ON tbl (id) USING BTREE")
            .expect("create idx_tbl_id");
        runtime
            .execute_query(r#"INSERT INTO tbl (id, body, name) VALUES (NULL, {"x":1}, 'row1')"#)
            .expect("insert tbl");
        let tbl_rid = b90c_rid_for_name(&runtime, "tbl", "row1");
        assert!(
            b90c_sorted_names(
                &runtime,
                &format!("SELECT name FROM tbl WHERE id = {tbl_rid}")
            )
            .is_empty(),
            "regular TABLE rows with id=NULL must never match LogicalId"
        );

        // 3. Explicit `body.id` index on DOCUMENT must NOT fabricate LogicalId for id-less docs.
        runtime
            .execute_query("CREATE COLLECTION docs KIND DOCUMENT")
            .expect("create docs");
        runtime
            .execute_query("CREATE INDEX idx_docs_body_id ON docs (body.id) USING HASH")
            .expect("create body.id idx");
        runtime
            .execute_query(r#"INSERT INTO docs DOCUMENT VALUES ({"name":"absent"})"#)
            .expect("insert absent");
        let r_absent = b90c_rid_for_name(&runtime, "docs", "absent");
        runtime
            .execute_query(&format!(
                r#"INSERT INTO docs DOCUMENT VALUES ({{"id":{r_absent},"name":"explicit"}})"#
            ))
            .expect("insert explicit");
        assert_eq!(
            b90c_sorted_names(
                &runtime,
                &format!("SELECT name FROM docs WHERE body.id = {r_absent}")
            ),
            vec!["explicit".to_string()],
            "body.id must only match explicit body.id, never LogicalId"
        );
    }

    #[test]
    fn b105_secondary_index_cache_concurrent_reads_and_invalidation_on_drop_rebuild_checkpoint() {
        let dir = tempfile::tempdir().expect("b105 secondary cache tempdir");
        let path = dir.path().join("b105_sec_cache.rdb");
        let (_, rt) = b90c_open_runtime(path, true);
        let runtime = Arc::new(rt);

        runtime
            .execute_query("CREATE TABLE items (id INTEGER PRIMARY KEY, code INTEGER, label TEXT)")
            .expect("create table");
        runtime
            .execute_query("CREATE INDEX idx_items_code ON items (code) USING HASH")
            .expect("create hash index");

        for i in 1..=200i64 {
            runtime
                .execute_query(&format!(
                    "INSERT INTO items (id, code, label) VALUES ({i}, {}, 'v1_{i}')",
                    i * 10
                ))
                .expect("insert v1");
        }
        runtime
            .flush()
            .expect("checkpoint 1 publishes secondary tree");

        // 1. 8 concurrent threads run published point reads through the reader-sharded weak cache.
        let bar = Arc::new(std::sync::Barrier::new(8));
        let mut readers = Vec::with_capacity(8);
        for tid in 0..8usize {
            let rt = Arc::clone(&runtime);
            let b = Arc::clone(&bar);
            readers.push(
                std::thread::Builder::new()
                    .stack_size(8 * 1024 * 1024)
                    .spawn(move || {
                        b.wait();
                        for step in 0..100i64 {
                            let id = ((tid as i64 * 17 + step) % 200) + 1;
                            let code = id * 10;
                            let res = rt
                                .execute_query(&format!(
                                    "SELECT id, label FROM items WHERE code = {code}"
                                ))
                                .expect("published point read");
                            assert_eq!(res.result.records.len(), 1);
                            assert_eq!(
                                res.result.records[0].get("id"),
                                Some(&reddb_types::Value::Integer(id))
                            );
                            assert_eq!(
                                res.result.records[0].get("label"),
                                Some(&reddb_types::Value::text(format!("v1_{id}")))
                            );
                        }
                    })
                    .expect("spawn b105 reader"),
            );
        }
        for r in readers {
            r.join().expect("b105 reader thread");
        }

        // 2. Checkpoint #2 updates rows and inserts new rows: cached weak tree must invalidate cleanly.
        for i in 201..=250i64 {
            runtime
                .execute_query(&format!(
                    "INSERT INTO items (id, code, label) VALUES ({i}, {}, 'v2_{i}')",
                    i * 10
                ))
                .expect("insert v2");
        }
        runtime
            .execute_query("UPDATE items SET label = 'updated_42' WHERE id = 42")
            .expect("update 42");
        runtime.flush().expect("checkpoint 2 swaps generation");

        let hit_new = runtime
            .execute_query("SELECT id, label FROM items WHERE code = 2500")
            .expect("read new row after ckpt 2");
        assert_eq!(hit_new.result.records.len(), 1);
        assert_eq!(
            hit_new.result.records[0].get("label"),
            Some(&reddb_types::Value::text("v2_250"))
        );
        let hit_upd = runtime
            .execute_query("SELECT id, label FROM items WHERE code = 420")
            .expect("read updated row after ckpt 2");
        assert_eq!(hit_upd.result.records.len(), 1);
        assert_eq!(
            hit_upd.result.records[0].get("label"),
            Some(&reddb_types::Value::text("updated_42"))
        );

        // 3. Direct store unregistration (`DROP INDEX` path) must bump epoch and immediately
        //    invalidate any cached secondary tree handle (zero stale tree reads).
        let epoch_before = secondary_index_mutation_epoch();
        runtime
            .execute_query("DROP INDEX idx_items_code ON items")
            .expect("drop index");
        assert!(
            secondary_index_mutation_epoch() > epoch_before,
            "DROP INDEX must advance secondary_index_mutation_epoch"
        );
        let after_drop = runtime
            .execute_query("SELECT id, label FROM items WHERE code = 2500")
            .expect("read after drop falls back cleanly");
        assert_eq!(after_drop.result.records.len(), 1);
        assert_eq!(
            after_drop.result.records[0].get("label"),
            Some(&reddb_types::Value::text("v2_250"))
        );

        // 4. Recreating the same index name on a DIFFERENT column (`label`) + checkpoint
        //    must serve exact results from the newly built tree without ever touching old handles.
        runtime
            .execute_query("CREATE INDEX idx_items_code ON items (label) USING HASH")
            .expect("recreate index on label");
        runtime
            .flush()
            .expect("checkpoint 3 builds recreated index");
        let recreated = runtime
            .execute_query("SELECT id FROM items WHERE label = 'v2_250'")
            .expect("read via recreated index");
        assert_eq!(recreated.result.records.len(), 1);
        assert_eq!(
            recreated.result.records[0].get("id"),
            Some(&reddb_types::Value::Integer(250))
        );
    }
}
