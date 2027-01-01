use super::index_store::{
    bounded_hash_index_key_from, index_field_value_from_entity, legacy_index_uuid,
    value_to_bytes_cow, IndexMethodKind, IndexStore, RegisteredIndex,
};
use super::memory_admission::QueryBufferReservation;
use super::{RedDBRuntime, RuntimeInner};
use crate::storage::unified::hash_index::{
    bounded_integer_range_size, DeferredRows, HashCandidates, HashIndexError, JoinHashCandidates,
    JoinHashKey, PagedHashIndex, PublishedPackedPrecheck,
};
use crate::storage::unified::memory_size::entity_bytes;
use crate::storage::unified::store::secondary_index::{
    runtime_secondary_index_codec_version, secondary_index_mutation_epoch, SecondaryIndexIdentity,
    SecondaryIndexProjector, SecondaryIndexRead, SECONDARY_KEY_BYTES_MAX,
};
use crate::storage::unified::{SegmentManager, UnifiedStore};
use crate::storage::{EntityData, EntityId, EntityKind, StoreError, UnifiedEntity};
use parking_lot::RwLock;
use reddb_types::Value as DbValue;
use sha2::{Digest, Sha256};
use std::borrow::Cow;
use std::cell::UnsafeCell;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Weak};

#[path = "paged_hash_join.rs"]
mod join;
#[path = "paged_hash_key_order.rs"]
mod key_order;
pub(super) use join::{join_hash_key, join_storage_name, PROBE_KEYS_MAX, PROBE_ROW_BYTES_MAX};

const OVERLAY_SHARDS: usize = 64;

#[repr(align(128))]
struct CacheAligned<T>(T);

impl<T: Default> Default for CacheAligned<T> {
    fn default() -> Self {
        Self(T::default())
    }
}

enum OverlayPostings {
    One(EntityId),
    Many(Vec<EntityId>),
}

impl OverlayPostings {
    #[inline]
    fn insert(&mut self, id: EntityId) -> bool {
        match self {
            Self::One(existing) if *existing == id => false,
            Self::One(existing) => {
                let prev = *existing;
                let pair = if prev < id { [prev, id] } else { [id, prev] };
                *self = Self::Many(pair.into());
                true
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
    #[inline]
    fn remove(&mut self, id: EntityId) -> (bool, bool) {
        match self {
            Self::One(existing) => (*existing == id, *existing == id),
            Self::Many(ids) => match ids.binary_search(&id) {
                Ok(pos) => {
                    ids.remove(pos);
                    if ids.len() == 1 {
                        *self = Self::One(ids[0]);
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
    map: RwLock<HashMap<Vec<u8>, OverlayPostings>>,
    bytes: AtomicUsize,
}

#[derive(Default)]
struct OverlayTouchedInner {
    touched: HashMap<EntityId, Option<Vec<u8>>>,
    scan_required: HashSet<EntityId>,
}

#[repr(align(128))]
#[derive(Default)]
struct OverlayTouchedShard {
    inner: RwLock<OverlayTouchedInner>,
    bytes: AtomicUsize,
}

#[inline]
fn key_i64(bytes: &[u8]) -> Option<i64> {
    bytes.try_into().ok().map(i64::from_le_bytes)
}

#[inline]
fn overlay_key_shard(key: &[u8]) -> usize {
    if let Ok(arr) = <[u8; 8]>::try_from(key) {
        return (u64::from_le_bytes(arr).wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 58) as usize;
    }
    let mut h = 0xcbf2_9ce4_8422_2325_u64;
    for &b in key {
        h = (h ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3);
    }
    ((h ^ (h >> 32)) as usize) & (OVERLAY_SHARDS - 1)
}

#[inline]
fn overlay_id_shard(id: EntityId) -> usize {
    (id.raw().wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 58) as usize
}

fn boxed_shards<T: Default>() -> Box<[T; OVERLAY_SHARDS]> {
    (0..OVERLAY_SHARDS)
        .map(|_| T::default())
        .collect::<Vec<_>>()
        .into_boxed_slice()
        .try_into()
        .ok()
        .expect("exact overlay shard count")
}

fn visit_shard_runs(
    mut grouped: Vec<(usize, usize)>,
    mut visit: impl FnMut(usize, &[(usize, usize)]) -> bool,
) -> bool {
    grouped.sort_unstable_by_key(|&(shard, _)| shard);
    for run in grouped.chunk_by(|a, b| a.0 == b.0) {
        if !visit(run[0].0, run) {
            return false;
        }
    }
    true
}

fn release_map<K, V>(map: &mut HashMap<K, V>) {
    const KEPT_CAPACITY: usize = 4_096;
    if map.capacity() > KEPT_CAPACITY {
        *map = HashMap::new();
    } else {
        map.clear();
    }
}

#[inline]
fn sub_atomic_sat(atom: &AtomicUsize, delta: usize) {
    let _ = atom.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |cur| {
        Some(cur.saturating_sub(delta))
    });
}

fn insert_posting(map: &mut HashMap<Vec<u8>, OverlayPostings>, key: &[u8], id: EntityId) -> usize {
    if let Some(existing) = map.get_mut(key) {
        if existing.insert(id) {
            OVERLAY_ID_BYTES
        } else {
            0
        }
    } else {
        map.insert(key.to_vec(), OverlayPostings::One(id));
        key.len() + OVERLAY_POSTING_BYTES + OVERLAY_ID_BYTES
    }
}

#[repr(align(128))]
struct OverlayI64Bounds {
    published_exact: AtomicBool,
    overlay_exact: AtomicBool,
    published_min: AtomicI64,
    published_max: AtomicI64,
    overlay_min: AtomicI64,
    overlay_max: AtomicI64,
}

impl Default for OverlayI64Bounds {
    fn default() -> Self {
        Self {
            published_exact: AtomicBool::new(false),
            overlay_exact: AtomicBool::new(true),
            published_min: AtomicI64::new(i64::MAX),
            published_max: AtomicI64::new(i64::MIN),
            overlay_min: AtomicI64::new(i64::MAX),
            overlay_max: AtomicI64::new(i64::MIN),
        }
    }
}

impl OverlayI64Bounds {
    #[inline]
    fn update_overlay(&self, min: i64, max: i64) {
        if min < self.overlay_min.load(Ordering::Relaxed) {
            self.overlay_min.fetch_min(min, Ordering::Release);
        }
        if max > self.overlay_max.load(Ordering::Relaxed) {
            self.overlay_max.fetch_max(max, Ordering::Release);
        }
    }
    #[inline]
    fn note_packed(&self, buf: &[u8], ranges: &[(usize, usize)]) {
        if ranges.is_empty() || !self.overlay_exact.load(Ordering::Relaxed) {
            return;
        }
        let (mut bmin, mut bmax) = (i64::MAX, i64::MIN);
        for &(start, end) in ranges {
            let Some(v) = key_i64(&buf[start..end]) else {
                self.overlay_exact.store(false, Ordering::Release);
                return;
            };
            bmin = bmin.min(v);
            bmax = bmax.max(v);
        }
        self.update_overlay(bmin, bmax);
    }
    #[inline]
    fn fold_into_published(&self) {
        if !self.overlay_exact.load(Ordering::Acquire) {
            self.published_exact.store(false, Ordering::Release);
        } else if self.published_exact.load(Ordering::Acquire) {
            let omin = self.overlay_min.load(Ordering::Acquire);
            let omax = self.overlay_max.load(Ordering::Acquire);
            if omin <= omax {
                self.published_min.fetch_min(omin, Ordering::Release);
                self.published_max.fetch_max(omax, Ordering::Release);
            }
        }
    }
    #[inline]
    fn published_disjoint(&self, buf: &[u8], ranges: &[(usize, usize)]) -> bool {
        if !self.published_exact.load(Ordering::Acquire) {
            return false;
        }
        let pmin = self.published_min.load(Ordering::Acquire);
        let pmax = self.published_max.load(Ordering::Acquire);
        let ok = pmin > pmax
            || ranges
                .iter()
                .all(|&(s, e)| key_i64(&buf[s..e]).is_some_and(|v| v < pmin || v > pmax));
        ok && self.published_exact.load(Ordering::Acquire)
    }
}

struct OverlayHash {
    postings: Box<[OverlayPostingsShard; OVERLAY_SHARDS]>,
    touched: Box<[OverlayTouchedShard; OVERLAY_SHARDS]>,
    holds_every_row: CacheAligned<AtomicBool>,
    scan_required_count: CacheAligned<AtomicUsize>,
    i64_bounds: OverlayI64Bounds,
}

impl Default for OverlayHash {
    fn default() -> Self {
        Self {
            postings: boxed_shards(),
            touched: boxed_shards(),
            holds_every_row: CacheAligned(AtomicBool::new(false)),
            scan_required_count: CacheAligned(AtomicUsize::new(0)),
            i64_bounds: OverlayI64Bounds::default(),
        }
    }
}

const OVERLAY_POSTING_BYTES: usize = 96;
const OVERLAY_ROW_BYTES: usize = 48;
const OVERLAY_ID_BYTES: usize = std::mem::size_of::<EntityId>();

impl OverlayHash {
    #[inline]
    fn is_authoritative(&self) -> bool {
        self.scan_required_count.0.load(Ordering::Acquire) == 0
    }
    #[inline]
    fn holds_every_row(&self) -> bool {
        self.holds_every_row.0.load(Ordering::Acquire)
    }
    fn remove_current_in_shard(
        &self,
        t_inner: &mut OverlayTouchedInner,
        t_shard: &OverlayTouchedShard,
        entity_id: EntityId,
    ) {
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
        if self.i64_bounds.overlay_exact.load(Ordering::Relaxed) {
            if let Some(v) = key_i64(&key) {
                self.i64_bounds.update_overlay(v, v);
            } else {
                self.i64_bounds
                    .overlay_exact
                    .store(false, Ordering::Release);
            }
        }
        let t_shard = &self.touched[overlay_id_shard(entity_id)];
        let mut t_inner = t_shard.inner.write();
        self.remove_current_in_shard(&mut t_inner, t_shard, entity_id);
        let key_len = key.len();
        let p_shard = &self.postings[overlay_key_shard(&key)];
        let added = insert_posting(&mut p_shard.map.write(), &key, entity_id);
        if added > 0 {
            p_shard.bytes.fetch_add(added, Ordering::Relaxed);
        }
        t_inner.touched.insert(entity_id, Some(key));
        t_shard
            .bytes
            .fetch_add(OVERLAY_ROW_BYTES + key_len, Ordering::Relaxed);
    }
    fn mark_removed(&self, entity_id: EntityId, scan: bool) {
        if scan {
            self.i64_bounds
                .overlay_exact
                .store(false, Ordering::Release);
            self.i64_bounds
                .published_exact
                .store(false, Ordering::Release);
        }
        let t_shard = &self.touched[overlay_id_shard(entity_id)];
        let mut t_inner = t_shard.inner.write();
        self.remove_current_in_shard(&mut t_inner, t_shard, entity_id);
        let mut added = OVERLAY_ROW_BYTES;
        if scan && t_inner.scan_required.insert(entity_id) {
            self.scan_required_count.0.fetch_add(1, Ordering::AcqRel);
            added += OVERLAY_ROW_BYTES;
        }
        t_inner.touched.insert(entity_id, None);
        t_shard.bytes.fetch_add(added, Ordering::Relaxed);
    }
    fn remove(&self, entity_id: EntityId) {
        self.mark_removed(entity_id, false);
    }
    fn require_scan(&self, entity_id: EntityId) {
        self.mark_removed(entity_id, true);
    }
    fn insert_packed_batch(
        &self,
        buf: &[u8],
        ranges: &[(usize, usize)],
        ids: &[EntityId],
        key_bytes_max: usize,
    ) {
        if ranges.is_empty() {
            return;
        }
        let slice = |i: usize| &buf[ranges[i].0..ranges[i].1];
        self.i64_bounds.note_packed(buf, ranges);
        if ranges.iter().any(|&(s, e)| e - s > key_bytes_max) {
            for (i, &id) in ids.iter().enumerate() {
                let key = slice(i);
                if key.len() > key_bytes_max {
                    self.require_scan(id);
                } else {
                    self.insert(key.to_vec(), id);
                }
            }
            return;
        }
        let by_id = ids
            .iter()
            .enumerate()
            .map(|(i, &id)| (overlay_id_shard(id), i))
            .collect();
        let mut fallback = Vec::new();
        visit_shard_runs(by_id, |shard_idx, run| {
            let t_shard = &self.touched[shard_idx];
            let mut t_inner = t_shard.inner.write();
            let mut added = 0usize;
            for &(_, idx) in run {
                let eid = ids[idx];
                if t_inner.touched.contains_key(&eid) {
                    fallback.push(idx);
                    continue;
                }
                let key = slice(idx);
                added += OVERLAY_ROW_BYTES + key.len();
                t_inner.touched.insert(eid, Some(key.to_vec()));
            }
            if added > 0 {
                t_shard.bytes.fetch_add(added, Ordering::Relaxed);
            }
            true
        });
        let by_key = (0..ranges.len())
            .filter(|i| !fallback.contains(i))
            .map(|i| (overlay_key_shard(slice(i)), i))
            .collect();
        visit_shard_runs(by_key, |shard_idx, run| {
            let p_shard = &self.postings[shard_idx];
            let mut p_map = p_shard.map.write();
            let added: usize = run
                .iter()
                .map(|&(_, i)| insert_posting(&mut p_map, slice(i), ids[i]))
                .sum();
            if added > 0 {
                p_shard.bytes.fetch_add(added, Ordering::Relaxed);
            }
            true
        });
        for idx in fallback {
            self.insert(slice(idx).to_vec(), ids[idx]);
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
        visit(p_map.get(key).map_or(&[][..], OverlayPostings::as_slice))
    }
    fn any_key_present_packed(&self, buf: &[u8], ranges: &[(usize, usize)]) -> bool {
        if ranges.is_empty() {
            return false;
        }
        let grouped = ranges
            .iter()
            .enumerate()
            .map(|(idx, &(s, e))| (overlay_key_shard(&buf[s..e]), idx))
            .collect();
        !visit_shard_runs(grouped, |shard_idx, run| {
            let p_map = self.postings[shard_idx].map.read();
            !run.iter()
                .any(|&(_, i)| p_map.contains_key(&buf[ranges[i].0..ranges[i].1]))
        })
    }
    fn reset_shards(&self) {
        self.scan_required_count.0.store(0, Ordering::Release);
        for p in self.postings.iter() {
            release_map(&mut p.map.write());
            p.bytes.store(0, Ordering::Relaxed);
        }
    }
    fn clear_all(&self) {
        self.i64_bounds.fold_into_published();
        self.holds_every_row.0.store(false, Ordering::Release);
        for t in self.touched.iter() {
            let mut inner = t.inner.write();
            release_map(&mut inner.touched);
            inner.scan_required.clear();
            t.bytes.store(0, Ordering::Relaxed);
        }
        self.reset_shards();
    }
    fn retain_deferred(&self, rows: &HashSet<EntityId>) {
        self.i64_bounds.fold_into_published();
        self.holds_every_row.0.store(false, Ordering::Release);
        let (mut retained_touched, mut retained_scan) = (Vec::new(), Vec::new());
        for t in self.touched.iter() {
            let mut inner = t.inner.write();
            retained_touched.extend(
                std::mem::take(&mut inner.touched)
                    .into_iter()
                    .filter(|(id, _)| rows.contains(id)),
            );
            retained_scan.extend(inner.scan_required.drain().filter(|id| rows.contains(id)));
            t.bytes.store(0, Ordering::Relaxed);
        }
        self.reset_shards();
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
        let mut total = 0usize;
        for s in self.postings.iter() {
            total = total.saturating_add(s.bytes.load(Ordering::Relaxed));
        }
        for s in self.touched.iter() {
            total = total.saturating_add(s.bytes.load(Ordering::Relaxed));
        }
        total
    }
    #[cfg(test)]
    fn recounted_bytes(&self) -> usize {
        let mut total = 0usize;
        for s in self.postings.iter() {
            for (k, ids) in s.map.read().iter() {
                total += k.len() + OVERLAY_POSTING_BYTES + ids.as_slice().len() * OVERLAY_ID_BYTES;
            }
        }
        for s in self.touched.iter() {
            let inner = s.inner.read();
            for k in inner.touched.values() {
                total += k.as_ref().map_or(0, Vec::len) + OVERLAY_ROW_BYTES;
            }
            total += inner.scan_required.len() * OVERLAY_ROW_BYTES;
        }
        total
    }
}

#[cfg(test)]
thread_local! {
    static SCANNING_LOOKUPS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static HASHED_KEYS_ONLY: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

pub(super) struct HashProjection {
    uuid_columns: Arc<[String]>,
    columns: Vec<String>,
    key_order: Vec<key_order::KeyOrder>,
    key_bytes_max: usize,
    schema: Option<Arc<Vec<String>>>,
    pub(super) is_document: bool,
    pub(super) predicate: Option<Arc<super::partial_index::CompiledIndexPredicate>>,
    #[cfg(test)]
    forced_digest: Option<[u8; 32]>,
}

impl HashProjection {
    fn digest(&self, key: &[u8]) -> [u8; 32] {
        #[cfg(test)]
        if let Some(digest) = self.forced_digest {
            return digest;
        }
        let mut stored: [u8; 32] = Sha256::digest(key).into();
        key_order::put_in_front(&self.key_order, self.columns.len() > 1, key, &mut stored);
        stored
    }
    fn field<'a>(
        &self,
        column: &str,
        entity_id: EntityId,
        get: impl FnMut(&str) -> Option<&'a DbValue>,
    ) -> Option<Cow<'a, DbValue>> {
        let value = index_field_value_from_entity(column, self.is_document, entity_id, get)?;
        Some(
            legacy_index_uuid(&self.uuid_columns, column, value.as_ref())
                .map(Cow::Owned)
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
        self.key_of_any_version(entity, bytes_max)
    }
    fn key_of_any_version(
        &self,
        entity: &UnifiedEntity,
        bytes_max: usize,
    ) -> Result<Option<Vec<u8>>, StoreError> {
        if let Some(pred) = &self.predicate {
            if !pred.matches_entity(
                entity,
                self.schema.as_deref().map(Vec::as_slice),
                self.is_document,
            ) {
                return Ok(None);
            }
        }
        let limit = bytes_max.min(self.key_bytes_max);
        let id = entity.logical_id();
        match (&entity.kind, &entity.data) {
            (EntityKind::TableRow { .. }, EntityData::Row(row)) => {
                if let Some(named) = &row.named {
                    bounded_hash_index_key_from(&self.columns, limit, |c| {
                        self.field(c, id, |n| named.get(n))
                    })
                } else if let Some(schema) = row.schema.as_ref().or(self.schema.as_ref()) {
                    let get = |n: &str| {
                        schema
                            .iter()
                            .position(|c| c == n)
                            .and_then(|i| row.columns.get(i))
                    };
                    bounded_hash_index_key_from(&self.columns, limit, |c| self.field(c, id, get))
                } else {
                    Ok(None)
                }
            }
            (EntityKind::TimeSeriesPoint(_), EntityData::TimeSeries(ts)) => {
                bounded_hash_index_key_from(&self.columns, limit, |col| match col {
                    "metric" => Some(Cow::Owned(DbValue::text(ts.metric.as_str()))),
                    "timestamp_ns" | "timestamp" | "time" => {
                        Some(Cow::Owned(DbValue::UnsignedInteger(ts.timestamp_ns)))
                    }
                    "value" => Some(Cow::Owned(DbValue::Float(ts.value))),
                    _ => self.field(col, id, |n| ts.fields.get(n)),
                })
            }
            _ => Ok(None),
        }
    }
    fn raw_key_from_fields(
        &self,
        entity_id: EntityId,
        fields: &[(String, DbValue)],
    ) -> Result<Option<Vec<u8>>, StoreError> {
        if let Some(pred) = &self.predicate {
            if !pred.matches_fields(fields, self.is_document, entity_id) {
                return Ok(None);
            }
        }
        bounded_hash_index_key_from(&self.columns, self.key_bytes_max, |column| {
            self.field(column, entity_id, |name| {
                fields.iter().find(|(c, _)| c == name).map(|(_, v)| v)
            })
        })
    }
    fn probe_workspace_factor(&self) -> usize {
        if self.columns.len() > 1
            || self.columns.iter().any(|c| c.contains('.'))
            || self
                .schema
                .as_ref()
                .is_none_or(|s| s.iter().any(|c| c == "body"))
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
        key[..32].copy_from_slice(&self.digest(&raw));
        Ok(Some(32))
    }
}

pub(super) fn earlier_schemas(schema: Option<&[String]>) -> Vec<Option<&[String]>> {
    let Some(schema) = schema else {
        return Vec::new();
    };
    std::iter::once(None)
        .chain((1..schema.len()).map(|columns| Some(&schema[..columns])))
        .collect()
}

pub(super) fn projection_identity(
    columns: &[String],
    schema: Option<&[String]>,
    uuid_keys: bool,
    uuid_columns: &[String],
    bigint_columns: &[String],
    is_document: bool,
    predicate: Option<&super::partial_index::CompiledIndexPredicate>,
) -> SecondaryIndexIdentity {
    let codec_version = runtime_secondary_index_codec_version();
    let mut digest = Sha256::new();
    digest.update(match codec_version {
        2 => b"runtime-current-hash-sha256-v2".as_slice(),
        _ if !uuid_keys => b"runtime-current-hash-sha256-v3".as_slice(),
        _ => b"runtime-current-hash-sha256-v4".as_slice(),
    });
    if is_document && columns.iter().any(|name| name == "id") {
        digest.update(b"doc-logical-id-v1");
    }
    for (position, name) in columns.iter().enumerate() {
        for (tag, list) in [
            (b"uuid-16".as_slice(), uuid_columns),
            (b"bigint-8", bigint_columns),
        ] {
            if list.contains(name) {
                digest.update(tag);
                digest.update((position as u64).to_le_bytes());
            }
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
    if let Some(pred) = predicate {
        digest.update(b"partial-predicate-v1");
        digest.update((pred.canonical_identity.len() as u64).to_le_bytes());
        digest.update(pred.canonical_identity.as_bytes());
    }
    SecondaryIndexIdentity {
        codec_version,
        definition: digest.finalize().into(),
    }
}

#[cfg(target_pointer_width = "64")]
const SECONDARY_CACHE_LOCK_SLOTS: usize = 16;
#[cfg(not(target_pointer_width = "64"))]
const SECONDARY_CACHE_LOCK_SLOTS: usize = 1;

static NEXT_SECONDARY_CACHE_SLOT: AtomicUsize = AtomicUsize::new(0);

#[repr(align(128))]
struct SecondaryCacheReadSlot(RwLock<()>);

struct SecondaryCacheRwLock<T> {
    slots: Box<[SecondaryCacheReadSlot]>,
    data: UnsafeCell<T>,
}

unsafe impl<T: Send> Send for SecondaryCacheRwLock<T> {}
unsafe impl<T: Send + Sync> Sync for SecondaryCacheRwLock<T> {}

impl<T> SecondaryCacheRwLock<T> {
    fn new(value: T) -> Self {
        Self {
            slots: (0..SECONDARY_CACHE_LOCK_SLOTS)
                .map(|_| SecondaryCacheReadSlot(RwLock::new(())))
                .collect::<Vec<_>>()
                .into_boxed_slice(),
            data: UnsafeCell::new(value),
        }
    }
    #[inline]
    fn with_read<R>(&self, f: impl FnOnce(&T) -> R) -> R {
        let idx = if SECONDARY_CACHE_LOCK_SLOTS == 1 {
            0
        } else {
            thread_local! {
                static SLOT: usize = NEXT_SECONDARY_CACHE_SLOT.fetch_add(1, Ordering::Relaxed)
                    & (SECONDARY_CACHE_LOCK_SLOTS - 1);
            }
            SLOT.with(|&i| i)
        };
        let _guard = self.slots[idx].0.read();
        f(unsafe { &*self.data.get() })
    }
    #[inline]
    fn with_write<R>(&self, f: impl FnOnce(&mut T) -> R) -> R {
        let guards: Vec<_> = self.slots.iter().map(|s| s.0.write()).collect();
        let out = f(unsafe { &mut *self.data.get() });
        drop(guards);
        out
    }
}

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
    retired: RwLock<HashSet<EntityId>>,
    retired_count: CacheAligned<AtomicUsize>,
    overlay: OverlayHash,
    generation: CacheAligned<AtomicU64>,
    cached_secondary: SecondaryCacheRwLock<Option<CachedSecondaryTree>>,
}

const UNFENCED_ATTEMPTS: usize = 3;

enum UnfencedPrep {
    Ready(Vec<EntityId>, usize, Vec<EntityId>, u64),
    Retry,
    Fallback,
}

enum Unfenced {
    Found(Vec<EntityId>),
    Retry,
    Fenced,
}

enum ProbeOutcome {
    Complete(Vec<EntityId>),
    Stale(EntityId),
    Missing(EntityId, bool),
}

pub(super) fn no_rows_on_disk(manager: &SegmentManager) -> bool {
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
            self.retired_count.0.store(retired.len(), Ordering::Release);
        }
    }
    fn clear_retired(&self, deferred: DeferredRows<'_>) {
        if matches!(deferred, DeferredRows::Unknown) {
            return;
        }
        self.generation.0.fetch_add(1, Ordering::AcqRel);
        self.cached_secondary.with_write(|slot| *slot = None);
        {
            let mut retired = self.retired.write();
            match deferred {
                DeferredRows::Rows(rows) => retired.retain(|id| rows.contains(id)),
                _ => retired.clear(),
            }
            self.retired_count.0.store(retired.len(), Ordering::Release);
        }
        match deferred {
            DeferredRows::Rows(rows) => self.overlay.retain_deferred(rows),
            _ => self.overlay.clear_all(),
        }
        self.generation.0.fetch_add(1, Ordering::Release);
    }
    fn overlay_insert(&self, entity_id: EntityId, fields: &[(String, DbValue)]) {
        match self.projection.raw_key_from_fields(entity_id, fields) {
            Ok(Some(key)) => self.overlay.insert(key, entity_id),
            Ok(None) => {}
            Err(_) => self.overlay.require_scan(entity_id),
        }
    }
    fn overlay_delete(&self, entity_id: EntityId, fields: &[(String, DbValue)]) {
        if fields.is_empty() && self.projection.predicate.is_some() {
            self.overlay.remove(entity_id);
            return;
        }
        match self.projection.raw_key_from_fields(entity_id, fields) {
            Ok(Some(_)) => self.overlay.remove(entity_id),
            Ok(None) => {}
            Err(_) => self.overlay.require_scan(entity_id),
        }
    }
    fn overlay_update(
        &self,
        entity_id: EntityId,
        old_fields: &[(String, DbValue)],
        new_fields: &[(String, DbValue)],
    ) {
        match (
            self.projection.raw_key_from_fields(entity_id, old_fields),
            self.projection.raw_key_from_fields(entity_id, new_fields),
        ) {
            (Ok(old), Ok(new)) if old == new => {}
            (_, Ok(Some(key))) => self.overlay.insert(key, entity_id),
            (_, Ok(None)) => self.overlay.remove(entity_id),
            (_, Err(_)) => self.overlay.require_scan(entity_id),
        }
    }
    fn try_lookup_fast_with(&self, key: &[u8], visit: &mut dyn FnMut(&[EntityId])) -> bool {
        let Some(g1) = self
            .stable_auth_gen()
            .filter(|_| self.overlay.holds_every_row())
        else {
            return false;
        };
        let mut stack_ids = [EntityId::new(0); 4];
        let mut stack_len = 0usize;
        let mut spill = None;
        self.overlay.with_postings(key, |slice| {
            if slice.len() <= stack_ids.len() {
                stack_ids[..slice.len()].copy_from_slice(slice);
                stack_len = slice.len();
            } else {
                spill = Some(slice.to_vec());
            }
        });
        if !self.gen_matches(g1) {
            return false;
        }
        visit(spill.as_deref().unwrap_or(&stack_ids[..stack_len]));
        true
    }
    fn try_lookup_fast_integer_range(&self, first: i64, out: &mut [EntityId]) -> Option<bool> {
        if out.is_empty() {
            return Some(true);
        }
        let span = i64::try_from(out.len() - 1).ok()?;
        if first.checked_add(span).is_none() {
            return Some(false);
        }
        let g1 = self
            .stable_auth_gen()
            .filter(|_| self.overlay.holds_every_row())?;
        if out.len() <= 128 {
            let mut order = [(0u8, 0u8); 128];
            for (slot, dst) in order[..out.len()].iter_mut().enumerate() {
                let k = (first.wrapping_add(slot as i64)) as u64;
                let shard = (k.wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 58) as u8;
                *dst = (shard, slot as u8);
            }
            order[..out.len()].sort_unstable_by_key(|&(shard, _)| shard);
            let mut pos = 0usize;
            while pos < out.len() {
                let shard_idx = order[pos].0 as usize;
                let p_map = self.overlay.postings[shard_idx].map.read();
                while pos < out.len() && order[pos].0 as usize == shard_idx {
                    let slot = order[pos].1 as usize;
                    let bytes = first.wrapping_add(slot as i64).to_le_bytes();
                    let Some(postings) = p_map.get(&bytes[..]) else {
                        return self.gen_matches(g1).then_some(false);
                    };
                    let slice = postings.as_slice();
                    if slice.len() != 1 {
                        return self.gen_matches(g1).then_some(false);
                    }
                    out[slot] = slice[0];
                    pos += 1;
                }
            }
        } else {
            for (slot, dst) in out.iter_mut().enumerate() {
                let bytes = first.wrapping_add(slot as i64).to_le_bytes();
                let mut found = None;
                self.overlay.with_postings(&bytes, |slice| {
                    if slice.len() == 1 {
                        found = Some(slice[0]);
                    }
                });
                let Some(id) = found else {
                    return self.gen_matches(g1).then_some(false);
                };
                *dst = id;
            }
        }
        self.gen_matches(g1).then_some(true)
    }
    fn try_contains_key(&self, key: &[u8]) -> Option<bool> {
        let g1 = self.stable_auth_gen()?;
        if self.overlay.contains_key(key) {
            return Some(true);
        }
        let disjoint = self.overlay.holds_every_row()
            || self
                .overlay
                .i64_bounds
                .published_disjoint(key, &[(0, key.len())]);
        (disjoint && self.gen_matches(g1)).then_some(false)
    }
    fn precheck_published_packed(
        &self,
        buf: &[u8],
        ranges: &[(usize, usize)],
    ) -> PublishedPackedPrecheck {
        let Some(g1) = self.stable_auth_gen() else {
            return PublishedPackedPrecheck::MaybePresent;
        };
        let clean = ranges.is_empty()
            || matches!(self.published_any_digest_present(buf, ranges), Some(false));
        if clean && self.gen_matches(g1) && self.overlay.is_authoritative() {
            PublishedPackedPrecheck::CleanAtGeneration(g1)
        } else {
            PublishedPackedPrecheck::MaybePresent
        }
    }
    fn try_any_key_present_packed_overlay_at(
        &self,
        buf: &[u8],
        ranges: &[(usize, usize)],
        expected_generation: u64,
    ) -> Option<bool> {
        let g1 = self
            .stable_auth_gen()
            .filter(|&g| g == expected_generation)?;
        if self.overlay.any_key_present_packed(buf, ranges) {
            return Some(true);
        }
        self.gen_matches(g1).then_some(false)
    }
    fn try_any_key_present_packed(&self, buf: &[u8], ranges: &[(usize, usize)]) -> Option<bool> {
        let g1 = self.stable_auth_gen()?;
        if self.overlay.any_key_present_packed(buf, ranges)
            || self.published_any_digest_present(buf, ranges)?
        {
            return Some(true);
        }
        self.gen_matches(g1).then_some(false)
    }
    fn overlay_insert_columnar_batch(
        &self,
        ids: &[EntityId],
        schema: &[String],
        rows: &[Vec<DbValue>],
    ) -> bool {
        if ids.is_empty() || rows.is_empty() {
            return true;
        }
        let proj = &self.projection;
        if proj.is_document
            || proj.predicate.is_some()
            || proj.columns.is_empty()
            || proj.columns.iter().any(|c| c.contains('.'))
        {
            return false;
        }
        let Some(slots): Option<Vec<_>> = proj
            .columns
            .iter()
            .map(|col| schema.iter().position(|s| s == col))
            .collect()
        else {
            return true;
        };
        let n = ids.len();
        let mut buf = Vec::with_capacity(n * 16);
        let mut ranges = Vec::with_capacity(n);
        let mut valid_ids = Vec::with_capacity(n);
        let mut push_key = |id: EntityId, key: &[u8]| {
            if key.len() > proj.key_bytes_max {
                self.overlay.require_scan(id);
            } else {
                let start = buf.len();
                buf.extend_from_slice(key);
                ranges.push((start, buf.len()));
                valid_ids.push(id);
            }
        };
        if slots.len() == 1 {
            let (col, slot) = (&proj.columns[0], slots[0]);
            let has_uuid = proj.uuid_columns.iter().any(|u| u == col);
            let mut stack = [0u8; 16];
            for (&id, vals) in ids.iter().zip(rows) {
                let Some(raw) = vals.get(slot) else { continue };
                let leg = has_uuid
                    .then(|| legacy_index_uuid(&proj.uuid_columns, col, raw))
                    .flatten();
                let key = value_to_bytes_cow(leg.as_ref().unwrap_or(raw), &mut stack);
                push_key(id, &key);
            }
        } else {
            for (&id, vals) in ids.iter().zip(rows) {
                match bounded_hash_index_key_from(&proj.columns, proj.key_bytes_max, |col| {
                    let idx = proj.columns.iter().position(|c| c == col)?;
                    let raw = vals.get(slots[idx])?;
                    Some(
                        legacy_index_uuid(&proj.uuid_columns, col, raw)
                            .map(Cow::Owned)
                            .unwrap_or(Cow::Borrowed(raw)),
                    )
                }) {
                    Ok(Some(key)) => push_key(id, &key),
                    Ok(None) => {}
                    Err(_) => self.overlay.require_scan(id),
                }
            }
        }
        if !ranges.is_empty() {
            self.overlay
                .insert_packed_batch(&buf, &ranges, &valid_ids, proj.key_bytes_max);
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
    fn overlay_adopt_raw(&self, key: &[u8], entity_id: EntityId) {
        if key.len() <= self.projection.key_bytes_max && !self.overlay.is_touched(entity_id) {
            self.overlay.insert(key.to_vec(), entity_id);
        }
    }
    fn overlay_adopt(&self, entity_id: EntityId, fields: &[(String, DbValue)]) {
        if let Ok(Some(key)) = self.projection.raw_key_from_fields(entity_id, fields) {
            self.overlay_adopt_raw(&key, entity_id);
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
        let strings = |v: &[String]| v.iter().map(|s| s.len() + 24).sum::<usize>();
        std::mem::size_of::<Self>()
            + std::mem::size_of::<HashProjection>()
            + 32
            + self.collection.len()
            + self.name.len()
            + self.join_index.as_ref().map_or(0, |(name, _)| name.len())
            + strings(&self.projection.columns)
            + self.projection.schema.as_ref().map_or(0, |s| strings(s))
            + self
                .projection
                .predicate
                .as_ref()
                .map_or(0, |p| p.memory_bytes())
            + self.overlay.memory_bytes()
    }
    fn try_lookup_entities_with(
        &self,
        runtime: &RedDBRuntime,
        manager: &SegmentManager,
        key: &[u8],
        projected_columns: Option<&[&str]>,
        row_limit: usize,
        visit: &mut dyn FnMut(&UnifiedEntity) -> bool,
    ) -> Result<Option<()>, HashIndexError> {
        const MULTI_CANDIDATE_INLINE_MAX: usize = 8;
        const INLINE_LIMIT_MAX: usize = 64;
        if row_limit == 0 {
            return Ok(Some(()));
        }
        Self::with_adaptive_limit(runtime, |limit| {
            let (_scratch, max_bytes) = self.reserve_index_probe_fast(runtime, limit)?;
            let matches = |e: &UnifiedEntity| self.matches_probe_key(e, key, max_bytes);
            let store = runtime.db().store();
            let mut effective_projected: Vec<&str> = Vec::new();
            if let Some(cols) = projected_columns.filter(|c| !c.is_empty()) {
                if let Some(probe_cols) = self.projected_probe_columns(manager) {
                    effective_projected.extend(probe_cols);
                    for &col in cols {
                        if !effective_projected.contains(&col) {
                            effective_projected.push(col);
                        }
                    }
                }
            }
            enum Step {
                Next,
                Stop,
                Retry,
                Fallback,
            }
            'attempt: for _ in 0..UNFENCED_ATTEMPTS {
                let (cands, untouched, retired, g) =
                    match self.prepare_unfenced(&store, manager, key)? {
                        UnfencedPrep::Ready(c, u, r, g) => (c, u, r, g),
                        UnfencedPrep::Retry => continue,
                        UnfencedPrep::Fallback => return Ok(None),
                    };
                if cands.is_empty() {
                    return Ok(Some(()));
                }
                let fetch = |id: EntityId,
                             is_pub: bool,
                             on_match: &mut dyn FnMut(&UnifiedEntity) -> Step|
                 -> Result<Step, HashIndexError> {
                    let mut handle = |e: &UnifiedEntity| {
                        if is_pub && e.xmax != 0 && !runtime.snapshot_manager().is_active(e.xmax) {
                            return Ok(if self.overlay.is_touched(id) {
                                Step::Retry
                            } else {
                                Step::Fallback
                            });
                        }
                        Ok(if matches(e)? { on_match(e) } else { Step::Next })
                    };
                    if let Some(res) = manager.get_with(id, &mut handle) {
                        return res;
                    }
                    match manager
                        .try_get_projected(id, max_bytes, &effective_projected)
                        .map_err(storage_error)?
                    {
                        Some(entity) => handle(&entity),
                        None if is_pub && retired.contains(&id) => Ok(Step::Next),
                        None if !is_pub || self.is_retired_id(id) => Ok(Step::Retry),
                        None => Ok(Step::Fallback),
                    }
                };
                if cands.len() == 1 {
                    match fetch(cands[0], untouched == 1, &mut |e| {
                        let _ = visit(e);
                        Step::Next
                    })? {
                        Step::Next | Step::Stop => return Ok(Some(())),
                        Step::Retry => continue,
                        Step::Fallback => return Ok(None),
                    }
                }
                let bounded_stop = cands.len() > MULTI_CANDIDATE_INLINE_MAX;
                if bounded_stop && (row_limit > INLINE_LIMIT_MAX || self.projection.is_document) {
                    return Ok(None);
                }
                let mut tagged: Vec<_> = cands
                    .into_iter()
                    .enumerate()
                    .map(|(i, id)| (id, i < untouched))
                    .collect();
                if !tagged.windows(2).all(|w| w[0].0 < w[1].0) {
                    tagged.sort_unstable();
                    tagged.dedup_by_key(|(id, _)| *id);
                }
                let mut verified = Vec::with_capacity(if bounded_stop {
                    tagged.len().min(row_limit)
                } else {
                    tagged.len()
                });
                let mut bytes = 0usize;
                for (id, is_pub) in tagged {
                    match fetch(id, is_pub, &mut |e| {
                        if bounded_stop {
                            match runtime
                                .snapshot_manager()
                                .try_autocommit_point_visible(e.xmin, e.xmax)
                            {
                                Some(true) => {}
                                Some(false) => return Step::Next,
                                None => return Step::Fallback,
                            }
                        }
                        bytes = bytes.saturating_add(entity_bytes(e));
                        if bytes > max_bytes {
                            return Step::Fallback;
                        }
                        verified.push(e.clone());
                        if bounded_stop && verified.len() >= row_limit {
                            Step::Stop
                        } else {
                            Step::Next
                        }
                    })? {
                        Step::Next => {}
                        Step::Stop => break,
                        Step::Retry => continue 'attempt,
                        Step::Fallback => return Ok(None),
                    }
                }
                if !self.gen_matches(g) {
                    continue 'attempt;
                }
                for e in &verified {
                    if !visit(e) {
                        break;
                    }
                }
                return Ok(Some(()));
            }
            Ok(None)
        })
    }
    fn lookup(&self, key: &[u8]) -> Result<HashCandidates, HashIndexError> {
        let runtime = self
            .upgrade_runtime()
            .ok_or_else(|| read_error("runtime closed"))?;
        Self::with_adaptive_limit(&runtime, |limit| {
            let store = runtime.db().store();
            let manager = store
                .get_collection(&self.collection)
                .ok_or_else(|| read_error("indexed collection missing"))?;
            let (_scratch, max) = self.reserve_index_probe_fast(&runtime, limit)?;
            let matches = |e: &UnifiedEntity| self.matches_probe_key(e, key, max);
            for _ in 0..UNFENCED_ATTEMPTS {
                match self.unfenced_lookup(&store, &manager, key, &matches, max)? {
                    Unfenced::Found(ids) => return Self::finish_candidates(&runtime, ids),
                    Unfenced::Retry => continue,
                    Unfenced::Fenced => break,
                }
            }
            let _publication = store.vault_publication_lock.lock();
            let index = store.secondary_index(&self.collection, &self.name, &self.identity);
            let overlay_only =
                index.is_none() && no_rows_on_disk(&manager) && self.overlay.holds_every_row();
            if (index.is_some() || overlay_only) && self.overlay.is_authoritative() {
                let mut cands = Vec::new();
                if let Some(idx) = &index {
                    idx.collect_candidates_borrowed(&self.projection.digest(key), &mut cands)
                        .map_err(storage_error)?;
                }
                let untouched = self.finalize_candidates(key, &mut cands)?;
                let is_ret = |id: EntityId, _: bool| self.retired.read().contains(&id);
                if let ProbeOutcome::Complete(ids) =
                    self.probe_candidate_ids(&manager, &cands, untouched, max, &matches, &is_ret)?
                {
                    return Self::finish_candidates(&runtime, ids);
                }
            }
            #[cfg(test)]
            SCANNING_LOOKUPS.with(|c| c.set(c.get() + 1));
            let budget_err = || read_error("HASH candidates exceed shared memory budget");
            let mut output = runtime.try_reserve_query_buffer(0).ok_or_else(budget_err)?;
            let mut ids: Vec<EntityId> = Vec::new();
            let mut accept = |e: &UnifiedEntity| -> Result<(), HashIndexError> {
                if matches(e)? {
                    if ids.len() == ids.capacity() {
                        let more = ids.len().max(8);
                        crate::bail_if!(
                            !output.try_grow(more.saturating_mul(OVERLAY_ID_BYTES)),
                            budget_err()
                        );
                        ids.try_reserve_exact(more).map_err(read_error)?;
                    }
                    ids.push(e.id);
                }
                Ok(())
            };
            let mut full_scan = index.is_none();
            if let Some(idx) = &index {
                let mut cur = idx
                    .candidates(&self.projection.digest(key))
                    .map_err(storage_error)?;
                while let Some(id) = cur.next_id().map_err(storage_error)? {
                    if let Some(e) = manager.try_get(id, max).map_err(storage_error)? {
                        accept(&e)?;
                    } else if !self.retired.read().contains(&id) {
                        full_scan = true;
                    }
                }
            }
            let mut failure = None;
            let step = |e: &UnifiedEntity| match accept(e) {
                Ok(()) => true,
                Err(err) => {
                    failure = Some(err);
                    false
                }
            };
            if full_scan {
                manager
                    .try_for_each_entity(max, step)
                    .map_err(storage_error)?;
            } else {
                manager.for_each_entity(step);
            }
            if let Some(err) = failure {
                return Err(err);
            }
            ids.sort_unstable();
            ids.dedup();
            Ok(HashCandidates::owned(ids, Box::new(output)))
        })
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
        let Some(key_count) = bounded_integer_range_size(&keys) else {
            return Ok(None);
        };
        let runtime = self
            .upgrade_runtime()
            .ok_or_else(|| read_error("runtime closed"))?;
        let store = runtime.db().store();
        let manager = store
            .get_collection(&self.collection)
            .ok_or_else(|| read_error("indexed collection missing"))?;
        let read_max = 64 * 1024;
        let Some(_scratch) =
            runtime.try_reserve_query_buffer(read_max * self.projection.probe_workspace_factor())
        else {
            return Ok(None);
        };
        let Some(output) =
            runtime.try_reserve_query_buffer_from_sample(key_count * OVERLAY_ID_BYTES)
        else {
            return Ok(None);
        };
        let mut ids = Vec::with_capacity(key_count);
        for value in keys {
            let key = value.to_le_bytes();
            let matches = |e: &UnifiedEntity| self.matches_probe_key(e, &key, read_max);
            match self.unfenced_lookup(&store, &manager, &key, &matches, read_max) {
                Ok(Unfenced::Found(postings)) if postings.len() <= key_count - ids.len() => {
                    ids.extend(postings);
                }
                Ok(_) | Err(HashIndexError::ReadLimit { .. }) => return Ok(None),
                Err(error) => return Err(error),
            }
        }
        ids.sort_unstable();
        ids.dedup();
        Ok(Some(HashCandidates::owned(ids, Box::new(output))))
    }
    fn lookup_integer_range_candidates(
        &self,
        keys: std::ops::RangeInclusive<i64>,
    ) -> Result<Option<HashCandidates>, HashIndexError> {
        let Some(key_count) = bounded_integer_range_size(&keys) else {
            return Ok(None);
        };
        if self.projection.key_order.as_slice() != [key_order::KeyOrder::Signed]
            || self.projection.columns.len() != 1
            || self.projection.is_document
            || self.projection.predicate.is_some()
        {
            return self.lookup_integer_range(keys);
        }
        let runtime = self
            .upgrade_runtime()
            .ok_or_else(|| read_error("runtime closed"))?;
        let store = runtime.db().store();
        let manager = store
            .get_collection(&self.collection)
            .ok_or_else(|| read_error("indexed collection missing"))?;
        let max_published = key_count.saturating_mul(2).max(key_count);
        let Some(output) =
            runtime.try_reserve_query_buffer_from_sample(max_published * OVERLAY_ID_BYTES)
        else {
            return Ok(None);
        };
        let (first, last) = (*keys.start(), *keys.end());
        for _ in 0..UNFENCED_ATTEMPTS {
            let g = self.generation.0.load(Ordering::Acquire);
            if (g & 1) != 0 {
                continue;
            }
            if !self.overlay.is_authoritative() {
                return self.lookup_integer_range(keys);
            }
            let sptr = store.as_ref() as *const UnifiedStore as usize;
            let rev = manager.backing_revision();
            let epoch = secondary_index_mutation_epoch();
            let same =
                || manager.backing_revision() == rev && secondary_index_mutation_epoch() == epoch;
            let cached = self
                .cached_secondary
                .with_read(|slot| {
                    slot.as_ref()
                        .filter(|e| {
                            (
                                e.store_ptr,
                                e.backing_revision,
                                e.secondary_epoch,
                                e.hash_generation,
                            ) == (sptr, rev, epoch, g)
                                && e.data.strong_count() > 0
                        })
                        .and_then(|e| e.tree.upgrade())
                })
                .filter(|_| {
                    std::sync::atomic::fence(Ordering::SeqCst);
                    same()
                });
            let tree = match cached {
                Some(t) => t,
                None => {
                    let Some((t, tw, dw)) = store.resolve_secondary_index_unfenced_handles(
                        &self.collection,
                        &self.name,
                        &self.identity,
                    ) else {
                        self.cached_secondary.with_write(|slot| *slot = None);
                        return self.lookup_integer_range(keys);
                    };
                    if same() && self.gen_matches(g) {
                        let entry = CachedSecondaryTree {
                            store_ptr: sptr,
                            backing_revision: rev,
                            secondary_epoch: epoch,
                            hash_generation: g,
                            tree: tw,
                            data: dw,
                        };
                        self.cached_secondary.with_write(|slot| *slot = Some(entry));
                    }
                    t
                }
            };
            let mut ids = Vec::with_capacity(key_count);
            let complete = SecondaryIndexRead::new(tree)
                .collect_signed_i64_range_candidates(first, last, max_published, &mut ids)
                .map_err(storage_error)?;
            if !complete {
                return self.lookup_integer_range(keys);
            }
            if self.retired_count.0.load(Ordering::Acquire) > 0 && !ids.is_empty() {
                let r = self.retired.read();
                ids.retain(|id| !r.contains(id));
            }
            ids.retain(|id| !self.overlay.is_touched(*id));
            let o_min = self.overlay.i64_bounds.overlay_min.load(Ordering::Acquire);
            let o_max = self.overlay.i64_bounds.overlay_max.load(Ordering::Acquire);
            let overlay_may_overlap = !self
                .overlay
                .i64_bounds
                .overlay_exact
                .load(Ordering::Acquire)
                || (o_min <= o_max && o_min <= last && o_max >= first);
            if overlay_may_overlap {
                for value in first..=last {
                    let key_bytes = value.to_le_bytes();
                    self.overlay.with_postings(&key_bytes, |slice| {
                        ids.extend_from_slice(slice);
                    });
                }
            }
            if !self.overlay.is_authoritative() || !self.gen_matches(g) {
                continue;
            }
            ids.sort_unstable();
            ids.dedup();
            return Ok(Some(HashCandidates::owned(ids, Box::new(output))));
        }
        self.lookup_integer_range(keys)
    }
}

impl RuntimeHashIndex {
    #[allow(clippy::too_many_arguments)]
    fn new(
        runtime: Weak<RuntimeInner>,
        collection: String,
        name: String,
        identity: SecondaryIndexIdentity,
        projection: Arc<HashProjection>,
        join_index: Option<(String, SecondaryIndexIdentity)>,
        retired: HashSet<EntityId>,
        overlay: OverlayHash,
    ) -> Self {
        let retired_len = retired.len();
        Self {
            runtime,
            collection,
            name,
            identity,
            projection,
            join_index,
            retired: RwLock::new(retired),
            retired_count: CacheAligned(AtomicUsize::new(retired_len)),
            overlay,
            generation: CacheAligned(AtomicU64::new(0)),
            cached_secondary: SecondaryCacheRwLock::new(None),
        }
    }
    fn upgrade_runtime(&self) -> Option<RedDBRuntime> {
        Some(RedDBRuntime {
            inner: self.runtime.upgrade()?,
            background_tasks: None,
        })
    }
    fn with_adaptive_limit<T>(
        runtime: &RedDBRuntime,
        mut f: impl FnMut(usize) -> Result<T, HashIndexError>,
    ) -> Result<T, HashIndexError> {
        let ceiling = usize::try_from(runtime.memory_accounting().budget().resolved_bytes / 4)
            .unwrap_or(usize::MAX)
            .max(1);
        let mut limit = ceiling.min(64 * 1024);
        loop {
            match f(limit) {
                Err(HashIndexError::ReadLimit { required_bytes, .. })
                    if required_bytes > limit && required_bytes <= ceiling =>
                {
                    limit = required_bytes;
                }
                result => return result,
            }
        }
    }
    #[inline]
    fn stable_auth_gen(&self) -> Option<u64> {
        let g = self.generation.0.load(Ordering::Acquire);
        ((g & 1) == 0 && self.overlay.is_authoritative()).then_some(g)
    }
    #[inline]
    fn gen_matches(&self, expected: u64) -> bool {
        self.generation.0.load(Ordering::Acquire) == expected
    }
    fn is_retired_id(&self, id: EntityId) -> bool {
        self.retired_count.0.load(Ordering::Acquire) > 0 && self.retired.read().contains(&id)
    }
    fn append_overlay_postings(
        &self,
        key: &[u8],
        out: &mut Vec<EntityId>,
    ) -> Result<(), HashIndexError> {
        let mut err = None;
        self.overlay.with_postings(key, |ids| {
            if let Err(e) = out.try_reserve(ids.len()) {
                err = Some(e);
            } else {
                out.extend_from_slice(ids);
            }
        });
        err.map_or(Ok(()), |e| Err(read_error(e)))
    }
    fn published_any_digest_present(&self, buf: &[u8], ranges: &[(usize, usize)]) -> Option<bool> {
        if self.overlay.holds_every_row() || self.overlay.i64_bounds.published_disjoint(buf, ranges)
        {
            return Some(false);
        }
        let runtime = self.upgrade_runtime()?;
        let store = runtime.db().store();
        let index = store.secondary_index_unfenced(&self.collection, &self.name, &self.identity)?;
        let mut digests: Vec<[u8; 32]> = ranges
            .iter()
            .map(|&(s, e)| self.projection.digest(&buf[s..e]))
            .collect();
        digests.sort_unstable();
        digests.dedup();
        let present = index.any_digest_present_sorted(&digests).ok()?;
        drop(index);
        Some(present)
    }
    fn finalize_candidates(
        &self,
        key: &[u8],
        cands: &mut Vec<EntityId>,
    ) -> Result<usize, HashIndexError> {
        cands.retain(|id| !self.overlay.is_touched(*id));
        let untouched = cands.len();
        self.append_overlay_postings(key, cands)?;
        Ok(untouched)
    }
    fn matches_probe_key(
        &self,
        entity: &UnifiedEntity,
        key: &[u8],
        read_bytes_max: usize,
    ) -> Result<bool, HashIndexError> {
        let required_bytes = entity_bytes(entity);
        crate::bail_if!(
            required_bytes > read_bytes_max,
            HashIndexError::ReadLimit {
                required_bytes,
                limit_bytes: read_bytes_max,
            }
        );
        Ok(self
            .projection
            .key_of_any_version(entity, read_bytes_max)
            .map_err(storage_error)?
            .as_deref()
            == Some(key))
    }
    fn projected_probe_columns(&self, manager: &SegmentManager) -> Option<Vec<&str>> {
        let proj = &self.projection;
        if proj.is_document
            || proj.columns.is_empty()
            || proj.columns.iter().any(|c| c.contains('.'))
            || manager
                .column_schema()
                .is_some_and(|s| s.iter().any(|c| c.eq_ignore_ascii_case("body")))
        {
            return None;
        }
        let mut out: Vec<&str> = proj.columns.iter().map(String::as_str).collect();
        if let Some(pred) = &proj.predicate {
            for col in pred.columns.iter() {
                if col.contains('.') {
                    return None;
                }
                if !out.contains(&col.as_str()) {
                    out.push(col.as_str());
                }
            }
        }
        Some(out)
    }
    fn probe_candidate_ids(
        &self,
        manager: &SegmentManager,
        candidates: &[EntityId],
        untouched_published: usize,
        read_bytes_max: usize,
        matches: &dyn Fn(&UnifiedEntity) -> Result<bool, HashIndexError>,
        is_retired: &dyn Fn(EntityId, bool) -> bool,
    ) -> Result<ProbeOutcome, HashIndexError> {
        let cols = self.projected_probe_columns(manager).unwrap_or_default();
        let mut ids = Vec::new();
        for (slice, is_pub) in [
            (&candidates[..untouched_published], true),
            (&candidates[untouched_published..], false),
        ] {
            if slice.is_empty() {
                continue;
            }
            let mut stop: Option<Result<ProbeOutcome, HashIndexError>> = None;
            manager
                .try_visit_ids_projected(slice, read_bytes_max, &cols, |pos, opt| {
                    let id = slice[pos];
                    let mut halt = |res| {
                        stop = Some(res);
                        Ok(false)
                    };
                    match opt {
                        Some(e)
                            if is_pub && super::closed_rows::stamp_leaves_index_behind(e.xmax) =>
                        {
                            halt(Ok(ProbeOutcome::Stale(id)))
                        }
                        Some(e) => match matches(&e) {
                            Ok(true) => match ids.try_reserve(1) {
                                Ok(()) => {
                                    ids.push(e.id);
                                    Ok(true)
                                }
                                Err(err) => halt(Err(read_error(err))),
                            },
                            Ok(false) => Ok(true),
                            Err(err) => halt(Err(err)),
                        },
                        None if is_retired(id, is_pub) => Ok(true),
                        None => halt(Ok(ProbeOutcome::Missing(id, is_pub))),
                    }
                })
                .map_err(storage_error)?;
            if let Some(res) = stop {
                return res;
            }
        }
        Ok(ProbeOutcome::Complete(ids))
    }
    fn finish_candidates(
        runtime: &RedDBRuntime,
        mut ids: Vec<EntityId>,
    ) -> Result<HashCandidates, HashIndexError> {
        let bytes = ids.len().saturating_mul(OVERLAY_ID_BYTES);
        let output = runtime
            .try_reserve_query_buffer_from_sample(bytes)
            .or_else(|| runtime.try_reserve_query_buffer(bytes))
            .ok_or_else(|| read_error("HASH candidates exceed shared memory budget"))?;
        ids.sort_unstable();
        ids.dedup();
        Ok(HashCandidates::owned(ids, Box::new(output)))
    }
    fn prepare_unfenced(
        &self,
        store: &UnifiedStore,
        manager: &SegmentManager,
        key: &[u8],
    ) -> Result<UnfencedPrep, HashIndexError> {
        let g = self.generation.0.load(Ordering::Acquire);
        if (g & 1) != 0 {
            return Ok(UnfencedPrep::Retry);
        }
        let mut cands = Vec::new();
        let (untouched, retired) = if self.overlay.holds_every_row() && no_rows_on_disk(manager) {
            if !self.overlay.is_authoritative() {
                return Ok(UnfencedPrep::Fallback);
            }
            self.append_overlay_postings(key, &mut cands)?;
            (0usize, Vec::new())
        } else {
            let sptr = store as *const UnifiedStore as usize;
            let rev = manager.backing_revision();
            let epoch = secondary_index_mutation_epoch();
            let same =
                || manager.backing_revision() == rev && secondary_index_mutation_epoch() == epoch;
            let cached = self
                .cached_secondary
                .with_read(|slot| {
                    slot.as_ref()
                        .filter(|e| {
                            (
                                e.store_ptr,
                                e.backing_revision,
                                e.secondary_epoch,
                                e.hash_generation,
                            ) == (sptr, rev, epoch, g)
                                && e.data.strong_count() > 0
                        })
                        .and_then(|e| e.tree.upgrade())
                })
                .filter(|_| {
                    std::sync::atomic::fence(Ordering::SeqCst);
                    same()
                });
            let tree = match cached {
                Some(t) => t,
                None => {
                    let Some((t, tw, dw)) = store.resolve_secondary_index_unfenced_handles(
                        &self.collection,
                        &self.name,
                        &self.identity,
                    ) else {
                        self.cached_secondary.with_write(|slot| *slot = None);
                        return Ok(UnfencedPrep::Fallback);
                    };
                    if same() && self.gen_matches(g) {
                        let entry = CachedSecondaryTree {
                            store_ptr: sptr,
                            backing_revision: rev,
                            secondary_epoch: epoch,
                            hash_generation: g,
                            tree: tw,
                            data: dw,
                        };
                        self.cached_secondary.with_write(|slot| *slot = Some(entry));
                    }
                    t
                }
            };
            SecondaryIndexRead::new(tree)
                .collect_candidates_borrowed(&self.projection.digest(key), &mut cands)
                .map_err(storage_error)?;
            if !self.overlay.is_authoritative() {
                return Ok(UnfencedPrep::Fallback);
            }
            let retired = if self.retired_count.0.load(Ordering::Acquire) == 0 || cands.is_empty() {
                Vec::new()
            } else {
                let r = self.retired.read();
                cands.iter().copied().filter(|id| r.contains(id)).collect()
            };
            (self.finalize_candidates(key, &mut cands)?, retired)
        };
        if !self.gen_matches(g) {
            return Ok(UnfencedPrep::Retry);
        }
        Ok(UnfencedPrep::Ready(cands, untouched, retired, g))
    }
    fn unfenced_lookup(
        &self,
        store: &UnifiedStore,
        manager: &SegmentManager,
        key: &[u8],
        matches: &dyn Fn(&UnifiedEntity) -> Result<bool, HashIndexError>,
        read_bytes_max: usize,
    ) -> Result<Unfenced, HashIndexError> {
        let (candidates, untouched, retired, _) =
            match self.prepare_unfenced(store, manager, key)? {
                UnfencedPrep::Ready(c, u, r, g) => (c, u, r, g),
                UnfencedPrep::Retry => return Ok(Unfenced::Retry),
                UnfencedPrep::Fallback => return Ok(Unfenced::Fenced),
            };
        let is_retired = |id: EntityId, is_pub: bool| is_pub && retired.contains(&id);
        let outcome = self.probe_candidate_ids(
            manager,
            &candidates,
            untouched,
            read_bytes_max,
            matches,
            &is_retired,
        )?;
        Ok(match outcome {
            ProbeOutcome::Complete(ids) => Unfenced::Found(ids),
            ProbeOutcome::Stale(id) if self.overlay.is_touched(id) => Unfenced::Retry,
            ProbeOutcome::Missing(id, was_pub) if !was_pub || self.is_retired_id(id) => {
                Unfenced::Retry
            }
            ProbeOutcome::Stale(_) | ProbeOutcome::Missing(_, _) => Unfenced::Fenced,
        })
    }
    fn reserve_index_probe_fast(
        &self,
        runtime: &RedDBRuntime,
        limit: usize,
    ) -> Result<(QueryBufferReservation, usize), HashIndexError> {
        let factor = self.projection.probe_workspace_factor();
        let scratch = limit.saturating_mul(factor);
        if !runtime
            .memory_accounting()
            .has_plenty_of_room(scratch as u64)
            && runtime.nothing_changed_since_last_count()
        {
            if let Some(res) = runtime.try_reserve_query_buffer_from_sample(scratch) {
                return Ok((res, limit));
            }
        }
        runtime
            .reserve_index_probe_with_limit(limit, factor)
            .map_err(read_error)
    }
}

impl RedDBRuntime {
    pub(super) fn prepare_paged_hash(
        &self,
        index: &RegisteredIndex,
        prepared: &IndexStore,
    ) -> crate::RedDBResult<()> {
        self.prepare_paged_hash_named(index, prepared, &index.name)
    }
    pub(super) fn prepare_paged_hash_named(
        &self,
        index: &RegisteredIndex,
        prepared: &IndexStore,
        storage_name: &str,
    ) -> crate::RedDBResult<()> {
        use crate::catalog::CollectionModel;
        use reddb_types::{knowledge::resolve_type_name, DataType};
        let (store, col, cols) = (self.db().store(), &index.collection, &index.columns);
        let schema = store.get_collection(col).and_then(|m| m.column_schema());
        let s_slice = schema.as_deref().map(Vec::as_slice);
        let contract = self.db().collection_contract_arc(col);
        let is_doc = contract
            .as_ref()
            .is_some_and(|c| c.declared_model == CollectionModel::Document);
        let dcols = contract
            .as_deref()
            .filter(|c| c.declared_model == CollectionModel::TABLE)
            .map(|c| c.declared_columns.as_slice())
            .unwrap_or(&[]);
        let uuid_keys = cols.iter().any(|name| {
            let ty = dcols
                .iter()
                .find(|d| d.name == *name)
                .and_then(|d| resolve_type_name(&d.data_type));
            matches!(
                ty,
                None | Some(DataType::Uuid | DataType::Unknown | DataType::Nullable)
            )
        });
        let uuid_cols = super::index_store::declared_uuid_columns(&self.db(), col);
        let bi_cols: Vec<String> = dcols
            .iter()
            .filter(|d| {
                DataType::from_sql_name(&d.data_type).or_else(|| resolve_type_name(&d.data_type))
                    == Some(DataType::BigInt)
            })
            .map(|d| d.name.clone())
            .collect();
        let pred_ref = index.predicate.as_deref();
        let make_id = |s, u, uc: &[String], bc: &[String]| {
            projection_identity(cols, s, u, uc, bc, is_doc, pred_ref)
        };
        let fcols = |c: Option<&[String]>, list: &[String]| -> Vec<String> {
            c.map(|c| list.iter().filter(|&n| c.contains(n)).cloned().collect())
                .unwrap_or_default()
        };
        let id0 = make_id(s_slice, uuid_keys, &uuid_cols, &bi_cols);
        let preds0: Vec<_> = earlier_schemas(s_slice)
            .into_iter()
            .map(|s| {
                let u = uuid_keys || s.is_none_or(|c| cols.iter().any(|n| !c.contains(n)));
                make_id(s, u, &fcols(s, &uuid_cols), &fcols(s, &bi_cols))
            })
            .collect();
        let mut key_order = key_order::of_columns(contract.as_deref(), cols);
        let pub_id = store.published_secondary_identity(col, storage_name);
        if pub_id.is_some_and(|p| p == id0 || preds0.contains(&p)) {
            key_order.clear();
        }
        #[cfg(test)]
        if HASHED_KEYS_ONLY.get() {
            key_order.clear();
        }
        let (identity, preds) = if key_order.is_empty() {
            (id0, preds0)
        } else {
            let ord = |h: &SecondaryIndexIdentity| key_order::identity(h, &key_order);
            (ord(&id0), preds0.iter().map(ord).collect())
        };
        let max_b = usize::try_from(self.memory_accounting().budget().resolved_bytes / 16)
            .unwrap_or(usize::MAX)
            .max(1);
        let proj = Arc::new(HashProjection {
            uuid_columns: uuid_cols,
            columns: cols.clone(),
            key_order,
            key_bytes_max: max_b,
            schema,
            is_document: is_doc,
            predicate: index.predicate.clone(),
            #[cfg(test)]
            forced_digest: None,
        });
        store.register_optional_secondary_index_after(
            col,
            storage_name,
            identity.clone(),
            preds,
            proj.clone(),
        )?;
        let join_index = if matches!(index.method, IndexMethodKind::Hash)
            && index.predicate.is_none()
            && cols.len() == 1
            && join::JoinProjection::supports(&cols[0])
            && is_doc
        {
            let (jn, jid) = (
                join_storage_name(storage_name),
                join::projection_identity(&identity),
            );
            let jp = Arc::new(join::JoinProjection(Arc::clone(&proj)));
            store
                .register_optional_secondary_index_after(col, &jn, jid.clone(), Vec::new(), jp)
                .ok()
                .map(|()| (jn, jid))
        } else {
            None
        };
        let (overlay, mut retired) = (OverlayHash::default(), HashSet::new());
        if let Some(mgr) = store.get_collection(col) {
            retired.extend(mgr.backing_removed_rows());
            mgr.for_each_entity(|e| {
                match proj.raw_key(e, proj.key_bytes_max) {
                    Ok(Some(k)) => overlay.insert(k, e.id),
                    Ok(None) => overlay.remove(e.id),
                    Err(_) => overlay.require_scan(e.id),
                }
                true
            });
            let all_res = no_rows_on_disk(&mgr);
            overlay.holds_every_row.0.store(all_res, Ordering::Release);
            if all_res && overlay.i64_bounds.overlay_exact.load(Ordering::Acquire) {
                overlay
                    .i64_bounds
                    .published_exact
                    .store(true, Ordering::Release);
            }
        }
        let rt_idx = RuntimeHashIndex::new(
            Arc::downgrade(&self.inner),
            col.clone(),
            storage_name.into(),
            identity,
            proj,
            join_index,
            retired,
            overlay,
        );
        prepared
            .hash
            .install_paged(col, &index.name, Arc::new(rt_idx));
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::super::index_store::bounded_hash_index_key;
    use super::*;
    use crate::api::RedDBOptions;
    use crate::runtime::index_store::MutationTestPhase;
    use crate::runtime::mvcc::set_current_connection_id;
    use crate::storage::engine::{BTree, Page, PageType};
    use crate::storage::memory_pools::MemoryPool;
    use crate::storage::profile::StorageDeployPreset;
    use reddb_engine::storage::collection_read::{
        CollectionCursor, CollectionRead, EncodedRecord, PagedCollection,
    };
    use reddb_rql::ast::{CompareOp, FieldRef, Filter};
    use reddb_types::Value;
    use std::path::{Path, PathBuf};
    use std::sync::mpsc::{channel, Receiver};
    use std::time::Duration;
    const LARGE_LOAD_ROWS: u64 = 1_200_000;
    trait TestRt {
        fn run(&self, stmts: &[&str]);
        fn n(&self, sql: &str, exp: usize);
        fn aff(&self, sql: &str, exp: u64);
        fn col(&self, sql: &str, col: &str, exp: Value);
        fn chunks(&self, head: &str, n: usize, row: impl FnMut(usize) -> String);
        fn lk_res(&self, key: &str) -> Result<HashCandidates, HashIndexError>;
        fn lk(&self, key: &str) -> HashCandidates {
            self.lk_res(key).unwrap()
        }
        fn email(&self, key: &str) -> usize;
    }
    impl TestRt for RedDBRuntime {
        fn run(&self, stmts: &[&str]) {
            for sql in stmts {
                self.exec(sql);
            }
        }
        fn n(&self, sql: &str, exp: usize) {
            assert_eq!(self.rows(sql).len(), exp);
        }
        fn aff(&self, sql: &str, exp: u64) {
            assert_eq!(self.exec(sql).affected_rows, exp);
        }
        fn col(&self, sql: &str, col: &str, exp: Value) {
            let rows = self.rows(sql);
            assert_eq!(
                (rows.len(), rows.first().and_then(|r| r.get(col))),
                (1, Some(&exp))
            );
        }
        fn chunks(&self, head: &str, n: usize, mut row: impl FnMut(usize) -> String) {
            let step = if n <= 256 { n } else { 100 };
            for start in (0..n).step_by(step) {
                let vals: Vec<_> = (start..(start + step).min(n)).map(&mut row).collect();
                self.exec(&format!("{head} VALUES {}", vals.join(",")));
            }
        }
        fn lk_res(&self, key: &str) -> Result<HashCandidates, HashIndexError> {
            self.index_store_ref()
                .hash
                .lookup_owned("hash_rows", "by_email", key.as_bytes())
        }
        fn email(&self, key: &str) -> usize {
            let sql = "SELECT id FROM hash_rows WHERE email = $1";
            self.exec_params(sql, &[Value::text(key)])
                .result
                .records
                .len()
        }
    }
    fn scans() -> usize {
        SCANNING_LOOKUPS.with(std::cell::Cell::get)
    }
    fn no_scan(f: impl FnOnce()) {
        let before = scans();
        f();
        assert_eq!(scans(), before);
    }
    fn next_u64(s: &mut u64) -> u64 {
        *s ^= *s << 13;
        *s ^= *s >> 7;
        *s ^= *s << 17;
        *s
    }
    fn recv<T>(rx: &Receiver<T>, secs: u64) -> T {
        rx.recv_timeout(Duration::from_secs(secs)).unwrap()
    }
    fn qual_opts(path: &Path, mib: u64) -> RedDBOptions {
        let sel = StorageDeployPreset::PrimaryReplicaDev.selection();
        RedDBOptions::persistent(path)
            .with_memory_budget(mib * 1024 * 1024)
            .with_storage_profile(sel)
            .unwrap()
    }
    fn open_qual(opts: RedDBOptions) -> RedDBRuntime {
        crate::storage::RedDB::with_disk_residency_for_qualification(|| {
            RedDBRuntime::with_options(opts)
        })
        .unwrap()
    }
    fn replay_rt(path: &Path, mib: u64) -> RedDBRuntime {
        open_qual(qual_opts(path, mib))
    }
    fn open_opts(opts: &RedDBOptions, paged: bool) -> RedDBRuntime {
        if paged {
            open_qual(opts.clone())
        } else {
            RedDBRuntime::with_options(opts.clone()).unwrap()
        }
    }
    fn b90c_open(file: &str, paged: bool) -> (tempfile::TempDir, RedDBOptions, RedDBRuntime) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(file);
        let opts = if paged {
            qual_opts(&path, 64)
        } else {
            RedDBOptions::persistent(path)
        };
        let rt = open_opts(&opts, paged);
        (dir, opts, rt)
    }
    fn flush_reopen(
        opts: &RedDBOptions,
        rt: RedDBRuntime,
        paged: bool,
        check: impl Fn(&RedDBRuntime),
    ) -> RedDBRuntime {
        check(&rt);
        rt.flush().unwrap();
        check(&rt);
        drop(rt);
        open_opts(opts, paged)
    }
    fn seed_reopen(
        opts: RedDBOptions,
        reopen: RedDBOptions,
        qual: bool,
        init: impl FnOnce(&RedDBRuntime),
    ) -> RedDBRuntime {
        let seed = RedDBRuntime::with_options(opts).unwrap();
        init(&seed);
        seed.flush().unwrap();
        drop(seed);
        open_opts(&reopen, qual)
    }
    fn seed_bounded(
        file: &str,
        init: impl FnOnce(&RedDBRuntime),
    ) -> (tempfile::TempDir, RedDBRuntime) {
        let dir = tempfile::tempdir().unwrap();
        let opts = RedDBOptions::persistent(dir.path().join(file))
            .with_memory_budget(64 * 1024 * 1024)
            .with_bounded_disk_residency(true);
        let rt = seed_reopen(opts.clone(), opts, false, init);
        (dir, rt)
    }
    fn seed_cold_16m(
        file: &str,
        init: impl FnOnce(&RedDBRuntime),
    ) -> (tempfile::TempDir, RedDBRuntime) {
        let dir = tempfile::tempdir().unwrap();
        let opts = qual_opts(&dir.path().join(file), 64);
        let reopen = opts.clone().with_memory_budget(16 * 1024 * 1024);
        (dir, seed_reopen(opts, reopen, true, init))
    }
    fn seed_replay(file: &str, stmts: &[&str]) -> (tempfile::TempDir, PathBuf, RedDBRuntime) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(file);
        {
            let seed = replay_rt(&path, 64);
            seed.run(stmts);
            seed.flush().unwrap();
        }
        (dir, path.clone(), replay_rt(&path, 64))
    }
    fn fixture() -> (tempfile::TempDir, RedDBRuntime) {
        let dir = tempfile::tempdir().unwrap();
        let opts = qual_opts(&dir.path().join("hash.rdb"), 64);
        let rt = seed_reopen(opts.clone(), opts, true, |seed| {
            seed.run(&[
                "CREATE TABLE hash_rows (id INTEGER, email TEXT, payload TEXT)",
                "CREATE UNIQUE INDEX by_email ON hash_rows (email) USING HASH",
                "INSERT INTO hash_rows (id, email) VALUES (1, 'alpha')",
                "INSERT INTO hash_rows (id, email) VALUES (2, 'beta')",
            ]);
        });
        assert_paged(&rt, "hash_rows", "by_email");
        (dir, rt)
    }
    fn assert_paged(rt: &RedDBRuntime, table: &str, index: &str) {
        assert!(rt.index_store_ref().hash.is_paged(table, index));
    }
    fn assert_paged_col(rt: &RedDBRuntime, table: &str, col: &str) {
        let idx = rt
            .index_store_ref()
            .find_hash_index_for_column(table, col)
            .unwrap();
        assert_paged(rt, table, &idx.hash_lookup_name());
    }
    fn delete_hash_row(rt: &RedDBRuntime, id: EntityId) {
        rt.db()
            .store()
            .get_collection("hash_rows")
            .unwrap()
            .delete(id)
            .unwrap();
    }
    fn track_dml_scans(rt: &RedDBRuntime, table: &'static str) -> Arc<AtomicUsize> {
        let visits = Arc::new(AtomicUsize::new(0));
        let sc = Arc::clone(&visits);
        let hook = Arc::new(move |t: &str, phase: MutationTestPhase| {
            if t == table && matches!(phase, MutationTestPhase::DmlTargetScanCandidate) {
                sc.fetch_add(1, Ordering::Relaxed);
            }
        });
        rt.index_store_ref().set_mutation_test_hook(Some(hook));
        visits
    }
    struct GuardScan {
        source: Arc<dyn CollectionRead + Send + Sync>,
        scanned: Arc<AtomicBool>,
        fail: bool,
    }
    impl GuardScan {
        fn gate(&self) -> Result<(), StoreError> {
            if self.fail {
                return Err(StoreError::Serialization(
                    "unexpected source-wide scan".into(),
                ));
            }
            self.scanned.store(true, Ordering::SeqCst);
            Ok(())
        }
    }
    impl CollectionRead for GuardScan {
        fn get_record(
            &self,
            id: EntityId,
            limit: usize,
        ) -> Result<Option<EncodedRecord>, StoreError> {
            self.source.get_record(id, limit)
        }
        fn cursor(&self) -> Result<Box<dyn CollectionCursor + '_>, StoreError> {
            self.gate()?;
            self.source.cursor()
        }
        fn owned_cursor(&self) -> Result<Box<dyn CollectionCursor>, StoreError> {
            self.gate()?;
            self.source.owned_cursor()
        }
    }
    fn install_backing_guard(rt: &RedDBRuntime, fail: bool) -> Arc<AtomicBool> {
        let store = rt.db().store();
        let root = store.collection_root_page("hash_rows").unwrap();
        let scanned = Arc::new(AtomicBool::new(false));
        let pager = Arc::clone(store.pager().unwrap());
        let source = Arc::new(PagedCollection::new(Arc::new(BTree::with_root(
            pager, root,
        ))));
        let guard = Arc::new(GuardScan {
            source,
            scanned: Arc::clone(&scanned),
            fail,
        });
        let mgr = store.get_collection("hash_rows").unwrap();
        mgr.install_backing(guard, root, store.format_version(), 1024 * 1024, 2);
        scanned
    }
    fn with_paused_fast_update(rt: &RedDBRuntime, sql: &str, id: i64, f: impl FnOnce()) -> u64 {
        let ((logged, is_logged), (go_on, may_go_on)) = (channel(), channel::<()>());
        std::thread::scope(|scope| {
            let writer = scope.spawn(move || {
                crate::runtime::FAST_UPDATE_LOGGED.set(Some(Box::new(move || {
                    logged.send(()).unwrap();
                    let _ = may_go_on.recv_timeout(Duration::from_secs(20));
                })));
                rt.execute_query_with_params(sql, &[Value::Integer(id)])
            });
            recv(&is_logged, 20);
            f();
            go_on.send(()).unwrap();
            writer.join().unwrap().unwrap().affected_rows
        })
    }
    fn maybe_run_child(env_var: &str, run: impl FnOnce(&Path)) {
        if let Some(path) = std::env::var_os(env_var) {
            run(Path::new(&path));
            std::process::exit(0);
        }
    }
    fn crash_replay(
        env: &str,
        test: &str,
        file: &str,
        seed: &[&str],
    ) -> (tempfile::TempDir, RedDBRuntime) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(file);
        {
            let rt = replay_rt(&path, 64);
            if !seed.is_empty() {
                rt.run(seed);
                rt.flush().unwrap();
            }
        }
        let tp = format!("runtime::paged_hash_index::tests::{test}");
        let exe = std::env::current_exe().unwrap();
        let status = std::process::Command::new(exe)
            .args(["--exact", &tp, "--nocapture"])
            .env(env, &path)
            .status()
            .unwrap();
        assert!(status.success());
        (dir, replay_rt(&path, 64))
    }
    fn sorted_col(rt: &RedDBRuntime, sql: &str, col: &str) -> Vec<String> {
        let mut vals: Vec<String> = rt
            .rows(sql)
            .into_iter()
            .filter_map(|r| match r.get(col) {
                Some(Value::Text(s)) => Some(s.to_string()),
                _ => None,
            })
            .collect();
        vals.sort();
        vals
    }
    fn ins_doc(rt: &RedDBRuntime, json: &str) {
        rt.exec(&format!("INSERT INTO docs DOCUMENT VALUES ({json})"));
    }
    fn ins_doc_rid(rt: &RedDBRuntime, name: &str, json: &str) -> i64 {
        ins_doc(rt, json);
        rid_of(rt, "docs", name)
    }
    fn assert_docs(rt: &RedDBRuntime, pred: &str, exp: &[&str]) {
        let sql = format!("SELECT name FROM docs WHERE {pred}");
        assert_eq!(sorted_col(rt, &sql, "name"), exp);
    }
    fn assert_id_docs(rt: &RedDBRuntime, id: i64, exp: &[&str]) {
        assert_docs(rt, &format!("id = {id}"), exp);
    }
    fn rid_of(rt: &RedDBRuntime, table: &str, name: &str) -> i64 {
        let rows = rt.rows(&format!("SELECT rid FROM {table} WHERE name = '{name}'"));
        assert_eq!(rows.len(), 1);
        match rows[0].get("rid") {
            Some(Value::Integer(v)) => *v,
            Some(Value::UnsignedInteger(v)) => i64::try_from(*v).unwrap(),
            other => panic!("{name} {other:?}"),
        }
    }
    fn btree_hits(rt: &RedDBRuntime, table: &str, f: &Filter, exp: usize) {
        let hits = rt.index_store_ref().paged_btree_lookup(table, f).unwrap();
        assert_eq!(hits.map(|c| c.len()), Some(exp));
    }
    #[test]
    fn cold_update_uses_bounded_integer_primary_key_postings() {
        let (_dir, rt) = seed_bounded("range.rdb", |seed| {
            seed.exec("CREATE TABLE range_rows (id INTEGER PRIMARY KEY, payload INTEGER)");
            seed.chunks("INSERT INTO range_rows (id, payload)", 256, |i| {
                format!("({},0)", (i as i64 - 128) * 2)
            });
        });
        assert_paged_col(&rt, "range_rows", "id");
        let visits = track_dml_scans(&rt, "range_rows");
        let upd = |set, wh, n| rt.aff(&format!("UPDATE range_rows SET {set} WHERE {wh}"), n);
        upd("payload = 1", "id >= -4 AND id < 2", 3);
        assert_eq!(visits.load(Ordering::Relaxed), 0);
        upd("id = 1", "id = 0", 1);
        visits.store(0, Ordering::Relaxed);
        upd("payload = 2", "id BETWEEN -2 AND 1", 2);
        assert_eq!(visits.load(Ordering::Relaxed), 0);
        let rows = rt.rows("SELECT id FROM range_rows WHERE payload = 2 ORDER BY id");
        let ids: Vec<_> = rows.iter().map(|r| r.get("id").cloned().unwrap()).collect();
        assert_eq!(ids, [Value::Integer(-2), Value::Integer(1)]);
        upd("payload = 3", "id >= 0 AND id < 200", 100);
        assert!(visits.load(Ordering::Relaxed) > 0);
        rt.exec("ALTER TABLE range_rows ADD COLUMN note TEXT");
        visits.store(0, Ordering::Relaxed);
        upd("payload = 4", "id BETWEEN -2 AND 1", 2);
        assert!(visits.load(Ordering::Relaxed) > 0);
    }
    #[test]
    fn cold_update_and_delete_use_the_hash_index_for_in_lists() {
        let (_dir, rt) = seed_bounded("in.rdb", |seed| {
            seed.run(&[
                "CREATE TABLE in_rows (id INTEGER PRIMARY KEY, email TEXT, n INTEGER)",
                "CREATE INDEX in_email ON in_rows (email) USING HASH",
            ]);
            seed.chunks("INSERT INTO in_rows (id, email, n)", 256, |id| {
                format!("({id},'mail-{id}',0)")
            });
        });
        assert_paged_col(&rt, "in_rows", "id");
        assert_paged_col(&rt, "in_rows", "email");
        let visits = track_dml_scans(&rt, "in_rows");
        let changed = || {
            rt.rows("SELECT id, n FROM in_rows WHERE n <> 0 ORDER BY id")
                .iter()
                .map(|r| match (r.get("id"), r.get("n")) {
                    (Some(Value::Integer(id)), Some(Value::Integer(n))) => (*id, *n),
                    other => panic!("{other:?}"),
                })
                .collect::<Vec<_>>()
        };
        let upd = |set, wh, n| rt.aff(&format!("UPDATE in_rows SET {set} WHERE {wh}"), n);
        upd("n = n + 1", "id IN (3, 7, 7, 200, 9000)", 3);
        upd("n = n + 1", "email IN ('mail-7', 'mail-8', 'none')", 2);
        upd("n = n + 10", "id IN (3, 7, 8) AND n = 1", 2);
        upd("n = n + 10", "n = 2 AND id IN (3, 7, 8)", 1);
        assert_eq!(changed(), [(3, 11), (7, 12), (8, 11), (200, 1)]);
        upd("id = 500", "id IN (200)", 1);
        upd("n = n + 1", "id IN (200, 500)", 1);
        upd("n = 99", "id IN (200)", 0);
        let ins = "INSERT INTO in_rows (id, email, n) VALUES (600, 'mail-600', 0)";
        rt.aff(ins, 1);
        rt.aff("DELETE FROM in_rows WHERE id IN (8, 10)", 2);
        upd("n = n + 1", "id IN (8, 10, 600)", 1);
        assert_eq!(changed(), [(3, 11), (7, 12), (500, 2), (600, 1)]);
        assert_eq!(visits.load(Ordering::Relaxed), 0);
        let many: Vec<_> = (0..200).map(|id| id.to_string()).collect();
        upd("n = 5", &format!("id IN ({})", many.join(",")), 198);
        assert!(visits.load(Ordering::Relaxed) > 0);
    }
    #[test]
    fn paged_hash_restore_and_lookup_do_not_scan_prepared_source() {
        let (_dir, rt) = fixture();
        install_backing_guard(&rt, true);
        rt.rebuild_runtime_indexes_for_table("hash_rows").unwrap();
        assert_eq!(rt.lk("alpha").len(), 1);
        assert!(rt.lk("missing").is_empty());
    }
    #[test]
    fn paged_hash_dangling_posting_scans_authoritative_backing() {
        let (_dir, rt) = fixture();
        let id = rt.lk("alpha")[0];
        let scanned = install_backing_guard(&rt, false);
        delete_hash_row(&rt, id);
        assert!(!scanned.load(Ordering::SeqCst));
        assert!(rt.lk("alpha").is_empty() && scanned.load(Ordering::SeqCst));
    }
    #[test]
    fn paged_hash_retired_posting_does_not_scan_the_backing() {
        let (_dir, rt) = fixture();
        let id = rt.lk("alpha")[0];
        let scanned = install_backing_guard(&rt, false);
        let hash = &rt.index_store_ref().hash;
        delete_hash_row(&rt, id);
        hash.note_paged_retired("hash_rows", id);
        assert!(rt.lk("alpha").is_empty() && rt.lk("beta").len() == 1);
        assert!(!scanned.load(Ordering::SeqCst));
        hash.clear_paged_retired(&Default::default());
        assert!(rt.lk("alpha").is_empty() && scanned.load(Ordering::SeqCst));
    }
    #[test]
    fn paged_hash_key_expansion_is_bounded_before_allocation() {
        let fields = vec![("payload".into(), Value::text("x".repeat(1024)))];
        let cols = vec!["payload".into(); 128];
        let err = bounded_hash_index_key(&cols, &fields, 4096).unwrap_err();
        assert!(matches!(err, StoreError::ReadLimitExceeded { .. }));
        let one = bounded_hash_index_key(&cols[..1], &fields, 1024).unwrap();
        assert_eq!(one.unwrap().len(), 1024);
    }
    #[test]
    fn paged_hash_concurrent_lookup_mutation_and_checkpoint_finish() {
        let (_dir, rt) = fixture();
        let (send, rx) = channel();
        let workers = [false, true].map(|writer| {
            let (rt, send) = (rt.clone(), send.clone());
            std::thread::spawn(move || {
                for r in 0..24 {
                    if writer {
                        let q = format!(
                            "INSERT INTO hash_rows (id, email) VALUES ({}, 'concurrent-{r}')",
                            r + 10
                        );
                        rt.exec(&q);
                        rt.flush().unwrap();
                    } else {
                        assert_eq!(rt.lk("alpha").len(), 1);
                        let h = &rt.index_store_ref().hash;
                        let res = h
                            .lookup_resident("hash_rows", "by_email", b"alpha")
                            .unwrap();
                        assert!(res.is_none());
                    }
                }
                send.send(()).unwrap();
            })
        });
        for _ in 0..2 {
            recv(&rx, 30);
        }
        workers.into_iter().for_each(|w| w.join().unwrap());
    }
    #[test]
    fn key_lookups_do_not_wait_for_the_publication_lock() {
        let (_dir, rt) = fixture();
        rt.run(&[
            "INSERT INTO hash_rows (id, email) VALUES (3, 'gamma')",
            "SELECT id FROM hash_rows WHERE email = 'beta'",
        ]);
        assert!(rt.db().store().result_cache_format_fenced());
        let ((held, wait_held), (release, wait_release), (done, finished)) =
            (channel(), channel::<()>(), channel());
        let (r1, r2) = (rt.clone(), rt.clone());
        let holder = std::thread::spawn(move || {
            let store = r1.db().store();
            let _pub = store.vault_publication_lock.lock();
            held.send(()).unwrap();
            let _ = wait_release.recv();
        });
        wait_held.recv().unwrap();
        let reader = std::thread::spawn(move || {
            let found = ["alpha", "gamma", "absent"].map(|k| r2.lk(k).len());
            let sel = ["alpha", "gamma"].map(|k| r2.email(k));
            let _ = done.send((found, sel));
        });
        let found = recv(&finished, 10);
        release.send(()).unwrap();
        holder.join().unwrap();
        reader.join().unwrap();
        assert_eq!(found, ([1, 1, 0], [1, 1]));
    }
    #[test]
    fn unfenced_lookups_find_every_committed_key_across_checkpoints() {
        let (_dir, rt) = fixture();
        let (inserted, stop) = (
            Arc::new(AtomicUsize::new(0)),
            Arc::new(AtomicBool::new(false)),
        );
        let readers: Vec<_> = (0..2)
            .map(|_| {
                let (rt, ins, stop) = (rt.clone(), Arc::clone(&inserted), Arc::clone(&stop));
                std::thread::spawn(move || {
                    let mut lookups = 0usize;
                    while !stop.load(Ordering::SeqCst) {
                        let upto = ins.load(Ordering::SeqCst);
                        for n in upto.saturating_sub(6)..upto {
                            assert_eq!(rt.lk(&format!("key-{n}")).len(), 1);
                            lookups += 1;
                        }
                        assert_eq!(rt.lk("alpha").len(), 1);
                    }
                    lookups
                })
            })
            .collect();
        for n in 0..40 {
            let q = format!(
                "INSERT INTO hash_rows (id, email) VALUES ({}, 'key-{n}')",
                100 + n
            );
            rt.exec(&q);
            inserted.store(n + 1, Ordering::SeqCst);
            if n % 4 == 3 {
                rt.flush().unwrap();
            }
        }
        stop.store(true, Ordering::SeqCst);
        readers
            .into_iter()
            .for_each(|r| assert!(r.join().unwrap() > 0));
        for n in 0..40 {
            assert_eq!(rt.lk(&format!("key-{n}")).len(), 1);
        }
    }
    #[test]
    fn paged_hash_sixteen_clients_retain_small_results_within_shared_budget() {
        let (_dir, rt) = fixture();
        let acct = rt.memory_accounting();
        let before = acct.used_bytes(MemoryPool::QueryBuffers);
        let release = Arc::new(std::sync::Barrier::new(17));
        let (send, rx) = channel();
        let workers: Vec<_> = (0..16)
            .map(|_| {
                let (rt, rel, send) = (rt.clone(), Arc::clone(&release), send.clone());
                std::thread::spawn(move || {
                    let c = rt.lk_res("alpha");
                    let res = c.as_ref().map(|ids| ids.len()).map_err(ToString::to_string);
                    send.send(res).unwrap();
                    rel.wait();
                    drop(c);
                })
            })
            .collect();
        let results: Vec<_> = (0..16).map(|_| recv(&rx, 30)).collect();
        let retained = acct.used_bytes(MemoryPool::QueryBuffers) - before;
        release.wait();
        workers.into_iter().for_each(|w| w.join().unwrap());
        assert!(results.into_iter().all(|r| r.unwrap() == 1));
        assert!(retained <= 16 * 64 * 1024);
        assert_eq!(acct.used_bytes(MemoryPool::QueryBuffers), before);
    }
    #[test]
    fn paged_hash_large_key_retries_with_admitted_scratch() {
        let (_dir, rt) = fixture();
        let key = "x".repeat(256 * 1024);
        let sql = "INSERT INTO hash_rows (id, email) VALUES (3, $1)";
        rt.exec_params(sql, &[Value::text(key.clone())]);
        for checkpoint in [false, true] {
            if checkpoint {
                rt.flush().unwrap();
            }
            assert_eq!(rt.lk(&key).len(), 1);
        }
    }
    #[test]
    fn paged_hash_large_unindexed_payload_uses_exact_row_scratch() {
        let (_dir, mut rt) = fixture();
        let sql = "INSERT INTO hash_rows (id, email, payload) VALUES (3, 'large-row', $1)";
        rt.exec_params(sql, &[Value::text("x".repeat(64 * 1024))]);
        let mgr = rt.db().store().get_collection("hash_rows").unwrap();
        let row_id = rt.lk("large-row").into_iter().next().unwrap();
        let row_bytes = entity_bytes(&mgr.try_get(row_id, usize::MAX).unwrap().unwrap());
        drop(rt.background_tasks.take());
        rt.refresh_memory_accounting();
        let acct = rt.memory_accounting();
        let avail = acct.budget().resolved_bytes - acct.total_used_bytes();
        let headroom = row_bytes
            .max(64 * 1024)
            .saturating_mul(2)
            .saturating_add(4096) as u64;
        assert!(avail > headroom);
        let held = rt
            .try_reserve_query_buffer((avail - headroom) as usize)
            .unwrap();
        assert_eq!(rt.lk("large-row").len(), 1);
        drop(held);
    }
    #[test]
    fn paged_hash_overlay_mutations_and_checkpoint_rebase() {
        let (_dir, rt) = fixture();
        assert_eq!(rt.lk("alpha").len(), 1);
        for sql in [
            "INSERT INTO hash_rows (id, email) VALUES (3, 'gamma')",
            "UPDATE hash_rows SET email = 'renamed' WHERE email = 'alpha'",
            "DELETE FROM hash_rows WHERE email = 'beta'",
        ] {
            rt.aff(sql, 1);
        }
        for checkpoint in [false, true] {
            if checkpoint {
                rt.flush().unwrap();
            }
            for key in ["gamma", "renamed"] {
                assert!(!rt.lk(key).is_empty() && rt.email(key) == 1);
            }
            for key in ["alpha", "beta"] {
                assert_eq!(rt.email(key), 0);
            }
            rt.exec_err("INSERT INTO hash_rows (id, email) VALUES (4, 'renamed')");
        }
        assert!(rt.index_store_ref().hash.memory_bytes() < 8192);
    }
    #[test]
    fn autocommit_insert_does_not_turn_indexed_statements_into_scans() {
        let (_dir, rt) = fixture();
        rt.exec("INSERT INTO hash_rows (id, email) VALUES (3, 'gamma')");
        let scanned = install_backing_guard(&rt, false);
        rt.n("SELECT id FROM hash_rows WHERE email = 'alpha'", 1);
        assert!(!scanned.load(Ordering::SeqCst));
        rt.exec("INSERT INTO hash_rows (id, email) VALUES (4, 'delta')");
        rt.aff("UPDATE hash_rows SET payload = 'x' WHERE email = 'beta'", 1);
        assert!(!scanned.load(Ordering::SeqCst));
    }
    #[test]
    fn paged_hash_resident_changes_are_found_without_walking_the_collection() {
        let (_dir, rt) = fixture();
        for sql in [
            "INSERT INTO hash_rows (id, email) VALUES (3, 'gamma')",
            "UPDATE hash_rows SET email = 'renamed' WHERE email = 'alpha'",
            "UPDATE hash_rows SET payload = 'touched' WHERE email = 'gamma'",
            "DELETE FROM hash_rows WHERE email = 'beta'",
            "INSERT INTO hash_rows (id, email) VALUES (5, 'beta')",
        ] {
            rt.aff(sql, 1);
        }
        let expected = [("gamma", 1), ("renamed", 1), ("beta", 1), ("alpha", 0)];
        no_scan(|| {
            for (k, r) in expected {
                assert_eq!((rt.email(k), rt.lk(k).is_empty()), (r, r == 0));
            }
            assert_eq!(rt.lk("never-indexed").len(), 0);
        });
        rt.flush().unwrap();
        no_scan(|| {
            for (k, r) in expected {
                assert_eq!(rt.email(k), r);
            }
        });
    }
    #[test]
    fn a_key_whose_row_is_being_changed_is_read_without_walking_the_collection() {
        let (_dir, _path, rt) = seed_replay(
            "changed.rdb",
            &[
                "CREATE TABLE changed (id INTEGER PRIMARY KEY, code INTEGER, n INTEGER)",
                "CREATE INDEX changed_code ON changed (code) USING HASH",
                "INSERT INTO changed (id, code, n) VALUES (1, 10, 0), (2, 20, 0), (3, 30, 0)",
            ],
        );
        let (by_id, by_code) = (
            "SELECT n FROM changed WHERE id = $1",
            "SELECT n FROM changed WHERE code = $1",
        );
        let read = |sql: &str, key: i64| {
            rt.invalidate_result_cache();
            std::thread::scope(|s| {
                s.spawn(|| {
                    set_current_connection_id(77);
                    let recs = rt.exec_params(sql, &[Value::Integer(key)]).result.records;
                    let nums: Vec<_> = recs.iter().map(|r| r.get("n").cloned()).collect();
                    let (f, _) = crate::runtime::impl_fast_path::fast_point_lookup_test_counters();
                    (nums, scans(), sql == by_id && f == 1)
                })
                .join()
                .unwrap()
            })
        };
        let exp = |n: i64, fast: bool| (vec![Some(Value::Integer(n))], 0, fast);
        assert_eq!(read(by_id, 1), exp(0, true));
        let upd = "UPDATE changed SET n = n + 1 WHERE id = $1";
        let n = with_paused_fast_update(&rt, upd, 1, || {
            assert_eq!(read(by_id, 1), exp(0, true));
            assert_eq!(read(by_code, 10), exp(0, false));
        });
        assert_eq!(n, 1);
        assert_eq!(read(by_id, 1), exp(1, true));
        assert_eq!(read(by_code, 10), exp(1, false));
        set_current_connection_id(5);
        rt.run(&[
            "BEGIN",
            "UPDATE changed SET n = 7 WHERE id = 2",
            "DELETE FROM changed WHERE id = 3",
        ]);
        assert_eq!(read(by_id, 2).0, exp(0, true).0);
        assert_eq!(read(by_id, 3), exp(0, true));
        rt.exec("COMMIT");
        assert_eq!(read(by_id, 2), exp(7, true));
        assert!(read(by_id, 3).0.is_empty());
    }
    #[test]
    fn a_read_by_key_beside_a_waiting_write_follows_its_snapshot() {
        const OLD: u64 = 78;
        const NEW: u64 = 77;
        const WRITER: u64 = 5;
        let (_dir, _path, rt) = seed_replay(
            "snapshot.rdb",
            &[
                "CREATE TABLE seen (id INTEGER PRIMARY KEY, code INTEGER, n INTEGER)",
                "CREATE INDEX seen_code ON seen (code) USING HASH",
                "INSERT INTO seen (id, code, n) VALUES (1, 10, 0), (2, 20, 0)",
            ],
        );
        let run = |conn: u64, sql: &str| {
            set_current_connection_id(conn);
            rt.exec(sql);
        };
        let read = |conn: u64, id: i64| {
            set_current_connection_id(conn);
            rt.invalidate_result_cache();
            let [by_id, by_code] = [("id", id), ("code", id * 10)].map(|(col, key)| {
                let sql = format!("SELECT n FROM seen WHERE {col} = $1");
                let recs = rt.exec_params(&sql, &[Value::Integer(key)]).result.records;
                recs.iter().map(|r| r.get("n").cloned()).collect::<Vec<_>>()
            });
            assert_eq!(by_id, by_code);
            by_id
        };
        let found = |n: i64| vec![Some(Value::Integer(n))];
        let none: Vec<Option<Value>> = Vec::new();
        let upd = "UPDATE seen SET n = n + 1 WHERE id = $1";
        with_paused_fast_update(&rt, upd, 1, || {
            run(OLD, "BEGIN");
            assert_eq!((read(OLD, 1), read(NEW, 1)), (found(0), found(0)));
        });
        assert_eq!((read(OLD, 1), read(NEW, 1)), (found(0), found(1)));
        set_current_connection_id(WRITER);
        rt.run(&[
            "BEGIN",
            "UPDATE seen SET n = 7 WHERE id = 2",
            "INSERT INTO seen (id, code, n) VALUES (4, 40, 9)",
        ]);
        for r in [OLD, NEW] {
            assert_eq!((read(r, 2), read(r, 4)), (found(0), none.clone()));
        }
        assert_eq!((read(WRITER, 2), read(WRITER, 4)), (found(7), found(9)));
        run(WRITER, "COMMIT");
        assert_eq!((read(OLD, 2), read(OLD, 4)), (found(0), none));
        assert_eq!((read(NEW, 2), read(NEW, 4)), (found(7), found(9)));
        run(OLD, "COMMIT");
        for (id, n) in [(1, 1), (2, 7), (4, 9)] {
            assert_eq!(read(OLD, id), found(n));
        }
    }
    #[test]
    fn overlay_memory_is_kept_current_without_recounting() {
        let overlay = OverlayHash::default();
        let mut s = 0x9e3779b97f4a7c15_u64;
        for step in 0..20_000 {
            let id = EntityId::new(next_u64(&mut s) % 512);
            let key = vec![b'k'; 1 + (next_u64(&mut s) % 24) as usize];
            match next_u64(&mut s) % 4 {
                0 | 1 => overlay.insert(key, id),
                2 => overlay.remove(id),
                _ => overlay.require_scan(id),
            }
            if step % 997 == 0 {
                assert_eq!(overlay.memory_bytes(), overlay.recounted_bytes());
            }
        }
        assert_eq!(overlay.memory_bytes(), overlay.recounted_bytes());
        assert!(overlay.memory_bytes() > 0);
    }
    #[test]
    fn overlay_keeps_every_row_of_a_large_load() {
        let overlay = OverlayHash::default();
        for id in 0..LARGE_LOAD_ROWS {
            overlay.insert(id.to_be_bytes().to_vec(), EntityId::new(id + 1));
        }
        overlay.remove(EntityId::new(1));
        assert!(overlay.is_authoritative());
        for id in [0, 1, LARGE_LOAD_ROWS - 1, LARGE_LOAD_ROWS] {
            let exp: Vec<_> = (id > 0 && id < LARGE_LOAD_ROWS)
                .then(|| EntityId::new(id + 1))
                .into_iter()
                .collect();
            overlay.with_postings(&id.to_be_bytes(), |ids| assert_eq!(ids, exp));
        }
        assert_eq!(overlay.memory_bytes(), overlay.recounted_bytes());
        overlay.retain_deferred(&HashSet::from([EntityId::new(2)]));
        assert!(overlay.is_authoritative());
        overlay.with_postings(&1_u64.to_be_bytes(), |ids| {
            assert_eq!(ids, [EntityId::new(2)])
        });
        overlay.with_postings(&2_u64.to_be_bytes(), |ids| assert!(ids.is_empty()));
        assert_eq!(overlay.memory_bytes(), overlay.recounted_bytes());
        overlay.clear_all();
        assert_eq!(overlay.memory_bytes(), 0);
    }
    #[test]
    fn a_large_load_before_the_first_checkpoint_never_walks_the_collection() {
        let dir = tempfile::tempdir().unwrap();
        let rt = replay_rt(&dir.path().join("loading.rdb"), 1024);
        rt.run(&[
            "CREATE TABLE loading (id INTEGER PRIMARY KEY, code TEXT)",
            "CREATE UNIQUE INDEX loading_code ON loading (code) USING HASH",
            "INSERT INTO loading (id, code) VALUES (1, 'a'), (2, 'b')",
        ]);
        const BATCH: u64 = 10_000;
        const FIRST: u64 = 1 << 40;
        let col = ["id".to_string()];
        for batch in 0..LARGE_LOAD_ROWS / BATCH {
            let nums = batch * BATCH..(batch + 1) * BATCH;
            let ids: Vec<_> = nums.clone().map(|n| EntityId::new(FIRST + n)).collect();
            let rows: Vec<_> = nums
                .map(|n| vec![Value::Integer((FIRST + n) as i64)])
                .collect();
            rt.index_store_ref()
                .hash
                .paged_overlay_insert_columnar_batch("loading", &ids, &col, &rows);
        }
        no_scan(|| {
            rt.n("SELECT code FROM loading WHERE id = 2", 1);
            rt.n("SELECT id FROM loading WHERE code = 'absent'", 0);
            rt.exec("INSERT INTO loading (id, code) VALUES (3, 'c'), (4, 'd')");
            for vals in ["(1, 'e')", "(4, 'e')", "(5, 'b')"] {
                rt.exec_err(&format!("INSERT INTO loading (id, code) VALUES {vals}"));
            }
        });
        rt.n("SELECT id FROM loading", 4);
    }
    #[test]
    fn paged_hash_answers_from_the_overlay_before_the_first_publication() {
        let dir = tempfile::tempdir().unwrap();
        let rt = replay_rt(&dir.path().join("unpublished.rdb"), 64);
        rt.run(&[
            "CREATE TABLE early (id INTEGER, email TEXT)",
            "CREATE INDEX early_email ON early (email) USING HASH",
            "INSERT INTO early (id, email) VALUES (1, 'a'), (2, 'b')",
            "CREATE TABLE late (id INTEGER, email TEXT)",
            "INSERT INTO late (id, email) VALUES (1, 'a'), (2, 'b')",
            "CREATE INDEX late_email ON late (email) USING HASH",
            "UPDATE early SET email = 'c' WHERE id = 2",
            "DELETE FROM late WHERE id = 1",
        ]);
        assert_paged(&rt, "early", "early_email");
        assert_paged(&rt, "late", "late_email");
        no_scan(|| {
            for (t, k, n) in [
                ("early", "a", 1),
                ("early", "b", 0),
                ("early", "c", 1),
                ("late", "a", 0),
                ("late", "b", 1),
            ] {
                rt.n(&format!("SELECT id FROM {t} WHERE email = '{k}'"), n);
            }
        });
    }
    #[test]
    fn rows_replayed_after_a_crash_are_found_by_key() {
        const ENV: &str = "REDDB_HASH_OVERLAY_REPLAY_PATH";
        maybe_run_child(ENV, |path| {
            replay_rt(path, 64).run(&[
                "INSERT INTO replayed (id, email, v) VALUES ('fresh', 'fresh@x', 'new')",
                "UPDATE replayed SET v = 'changed' WHERE id = 'b'",
                "DELETE FROM replayed WHERE id = 'c'",
            ]);
        });
        let (_dir, rt) = crash_replay(
            ENV,
            "rows_replayed_after_a_crash_are_found_by_key",
            "replay.rdb",
            &[
                "CREATE TABLE replayed (id TEXT PRIMARY KEY, email TEXT, v TEXT)",
                "CREATE UNIQUE INDEX replayed_email ON replayed (email) USING HASH",
                "INSERT INTO replayed (id, email, v) VALUES ('a', 'a@x', '1'), ('b', 'b@x', '2'), ('c', 'c@x', '3')",
            ],
        );
        let q = |id, n| rt.n(&format!("SELECT v FROM replayed WHERE id = '{id}'"), n);
        q("fresh", 1);
        q("c", 0);
        rt.aff("UPDATE replayed SET v = 'touched' WHERE id = 'fresh'", 1);
        rt.aff("UPDATE replayed SET v = 'again' WHERE id = 'b'", 1);
        rt.exec_err("INSERT INTO replayed (id, email, v) VALUES ('other', 'fresh@x', 'dup')");
        rt.aff("DELETE FROM replayed WHERE id = 'fresh'", 1);
        q("fresh", 0);
        rt.n("SELECT id FROM replayed", 2);
    }
    #[test]
    fn a_table_that_crashed_before_its_first_checkpoint_is_read_by_key_without_a_scan() {
        const ENV: &str = "REDDB_HASH_UNPUBLISHED_REPLAY_PATH";
        maybe_run_child(ENV, |path| {
            replay_rt(path, 64).run(&[
                "CREATE TABLE loaded (id TEXT PRIMARY KEY, email TEXT, v TEXT)",
                "CREATE UNIQUE INDEX loaded_email ON loaded (email) USING HASH",
                "INSERT INTO loaded (id, email, v) VALUES ('a', 'a@x', '1'), ('b', 'b@x', '2'), ('c', 'c@x', '3')",
            ]);
        });
        let (_dir, rt) = crash_replay(
            ENV,
            "a_table_that_crashed_before_its_first_checkpoint_is_read_by_key_without_a_scan",
            "unpublished-replay.rdb",
            &[],
        );
        no_scan(|| {
            let q = |w, n| rt.n(&format!("SELECT v FROM loaded WHERE {w}"), n);
            q("id = 'b'", 1);
            q("id = 'absent'", 0);
            q("email = 'c@x'", 1);
            rt.exec("INSERT INTO loaded (id, email, v) VALUES ('d', 'd@x', '4')");
            rt.exec_err("INSERT INTO loaded (id, email, v) VALUES ('a', 'e@x', '5')");
            rt.exec_err("INSERT INTO loaded (id, email, v) VALUES ('f', 'b@x', '6')");
        });
        rt.n("SELECT id FROM loaded", 4);
    }
    #[test]
    fn a_replay_that_saves_in_the_middle_leaves_usable_indexes() {
        const ENV: &str = "REDDB_HASH_LONG_REPLAY_PATH";
        const ROWS: usize = 2_000;
        maybe_run_child(ENV, |path| {
            let rt = replay_rt(path, 1024);
            rt.exec("CREATE TABLE long_replay (id INTEGER PRIMARY KEY, note TEXT)");
            let note = "x".repeat(8 * 1024);
            rt.chunks("INSERT INTO long_replay (id, note)", ROWS, |id| {
                format!("({id}, '{note}')")
            });
        });
        let (_dir, rt) = crash_replay(
            ENV,
            "a_replay_that_saves_in_the_middle_leaves_usable_indexes",
            "long-replay.rdb",
            &[],
        );
        assert!(rt.db().store().replay_checkpoint_flushes() > 0);
        no_scan(|| {
            for id in [0, ROWS / 2, ROWS - 1] {
                let q = format!("SELECT id FROM long_replay WHERE id = {id}");
                let dup = format!("INSERT INTO long_replay (id, note) VALUES ({id}, 'twice')");
                rt.n(&q, 1);
                rt.exec_err(&dup);
            }
            let ins = format!("INSERT INTO long_replay (id, note) VALUES ({ROWS}, 'new')");
            rt.exec(&ins);
        });
        rt.n("SELECT id FROM long_replay", ROWS + 1);
    }
    #[test]
    fn rows_replayed_after_a_crash_are_found_by_range() {
        const ENV: &str = "REDDB_RANGE_OVERLAY_REPLAY_PATH";
        maybe_run_child(ENV, |path| {
            let rt = replay_rt(path, 64);
            rt.run(&[
                "INSERT INTO ranged (id, score) VALUES ('fresh', 15)",
                "UPDATE ranged SET score = 25 WHERE id = 'b'",
                "DELETE FROM ranged WHERE id = 'c'",
            ]);
            let store = rt.db().store();
            let mut retired = Vec::new();
            store
                .get_collection("ranged")
                .unwrap()
                .for_each_entity(|e| {
                    if e.xmax != 0 {
                        retired.push(e.id);
                    }
                    true
                });
            assert_eq!(store.delete_batch("ranged", &retired).unwrap().len(), 2);
        });
        let (_dir, rt) = crash_replay(
            ENV,
            "rows_replayed_after_a_crash_are_found_by_range",
            "replay.rdb",
            &[
                "CREATE TABLE ranged (id TEXT PRIMARY KEY, score INTEGER)",
                "CREATE INDEX ranged_score ON ranged (score) USING BTREE",
                "INSERT INTO ranged (id, score) VALUES ('a', 10), ('b', 20), ('c', 30)",
            ],
        );
        let ids = |sql: &str| sorted_col(&rt, sql, "id");
        let bw = |lo, hi| {
            let q = format!("SELECT id FROM ranged WHERE score BETWEEN {lo} AND {hi}");
            ids(&q)
        };
        assert_eq!(ids("SELECT id FROM ranged"), ["a", "b", "fresh"]);
        assert_eq!(bw(11, 19), ["fresh"]);
        assert_eq!(bw(21, 29), ["b"]);
        assert!(bw(19, 21).is_empty() && bw(29, 31).is_empty());
        let below = Filter::Compare {
            field: FieldRef::column("ranged", "score"),
            op: CompareOp::Lt,
            value: Value::Integer(100),
        };
        btree_hits(&rt, "ranged", &below, 3);
        no_scan(|| {
            assert_eq!(ids("SELECT id FROM ranged WHERE id = 'b'"), ["b"]);
            assert!(ids("SELECT id FROM ranged WHERE id = 'c'").is_empty());
        });
    }
    #[test]
    fn indexes_keep_answering_after_a_column_is_declared() {
        let (_dir, path, rt) = seed_replay(
            "declared.rdb",
            &[
                "CREATE TABLE declared (id TEXT PRIMARY KEY, email TEXT, score INTEGER)",
                "CREATE INDEX declared_email ON declared (email) USING HASH",
                "CREATE INDEX declared_score ON declared (score) USING BTREE",
                "INSERT INTO declared (id, email, score) VALUES ('a', 'a@x', 10), ('b', 'b@x', 20), ('c', 'c@x', 30)",
                "INSERT INTO legacy (id, v) VALUES ('k1', '1'), ('k2', '2'), ('k3', '3')",
                "CREATE INDEX idx_id ON legacy (id) USING HASH",
            ],
        );
        rt.flush().unwrap();
        drop(rt);
        replay_rt(&path, 64).run(&[
            "ALTER TABLE declared ADD COLUMN note TEXT",
            "ALTER TABLE legacy ADD COLUMN id TEXT",
            "INSERT INTO declared (id, email, score, note) VALUES ('d', 'd@x', 25, 'new')",
            "INSERT INTO legacy (id, v) VALUES ('k4', '4')",
        ]);
        let rt = replay_rt(&path, 64);
        let check = |rt: &RedDBRuntime, em: &[(&str, usize)], leg: &[(&str, usize)]| {
            no_scan(|| {
                for &(e, n) in em {
                    rt.n(&format!("SELECT id FROM declared WHERE email = '{e}'"), n);
                }
                for &(k, n) in leg {
                    rt.n(&format!("SELECT v FROM legacy WHERE id = '{k}'"), n);
                }
            });
        };
        let em = [("b@x", 1), ("d@x", 1), ("nobody@x", 0)];
        let leg = [("k2", 1), ("k4", 1), ("k9", 0)];
        check(&rt, &em, &leg);
        let range = Filter::Between {
            field: FieldRef::column("declared", "score"),
            low: Value::Integer(15),
            high: Value::Integer(26),
        };
        btree_hits(&rt, "declared", &range, 2);
        rt.flush().unwrap();
        drop(rt);
        check(&replay_rt(&path, 64), &[("d@x", 1)], &[("k4", 1)]);
    }
    #[test]
    fn select_of_an_absent_key_does_not_walk_the_collection() {
        const ROWS: usize = 8_000;
        let (_dir, rt) = seed_cold_16m("absent.rdb", |seed| {
            seed.exec("CREATE TABLE ledger (id TEXT PRIMARY KEY, code TEXT, payload TEXT)");
            let mut s = 0x4d595df4d0f33173_u64;
            seed.chunks("INSERT INTO ledger (id, code, payload)", ROWS, |id| {
                let p: String = (0..2000)
                    .map(|_| char::from(b'a' + (next_u64(&mut s) % 26) as u8))
                    .collect();
                format!("('{id}', '{id}', '{p}')")
            });
        });
        let pager = Arc::clone(rt.db().store().pager().unwrap());
        let loads = |sql: &str| {
            let before = pager.cache_stats().misses;
            (rt.rows(sql).len(), pager.cache_stats().misses - before)
        };
        let (r1, absent) = loads("SELECT id FROM ledger WHERE id = 'never-inserted'");
        let (r2, walked) = loads("SELECT id FROM ledger WHERE code = 'never-inserted'");
        assert_eq!((r1, r2), (0, 0));
        assert!(walked > 200 && absent < 32);
        assert_eq!(loads("SELECT id FROM ledger WHERE id = '4321'").0, 1);
        assert_eq!(
            loads("SELECT id FROM ledger WHERE id = 4321").0,
            loads("SELECT id FROM ledger WHERE code = 4321").0
        );
    }
    #[test]
    fn cold_scan_does_not_wait_for_a_checkpoint_appending_to_its_base() {
        const ROWS: usize = 10_000;
        let (_dir, rt) = seed_cold_16m("wide.rdb", |seed| {
            seed.exec("CREATE TABLE wide (seq INTEGER, payload TEXT)");
            let payload = "x".repeat(2000);
            seed.chunks("INSERT INTO wide (seq, payload)", ROWS, |id| {
                format!("({id}, '{payload}')")
            });
        });
        rt.exec("INSERT INTO wide (seq, payload) VALUES (10000, 'new')");
        let store = rt.db().store();
        let (pager, mgr) = (
            Arc::clone(store.pager().unwrap()),
            store.get_collection("wide").unwrap(),
        );
        let epoch = pager.lock_ownership_mutations();
        let scanned = Arc::new(AtomicUsize::new(0));
        let ((scan_ended, scan_done), (cp_tx, cp_rx)) = (channel(), channel());
        let sc = Arc::clone(&scanned);
        let reader = std::thread::spawn(move || {
            let res = mgr.try_for_each_entity(usize::MAX, |_| {
                sc.fetch_add(1, Ordering::Relaxed);
                true
            });
            scan_ended.send(()).unwrap();
            res.map_err(|e| e.to_string())
        });
        recv(&scan_done, 60);
        assert_eq!(scanned.load(Ordering::Relaxed), ROWS + 1);
        let r_cp = rt.clone();
        let cp = std::thread::spawn(move || {
            cp_tx.send(r_cp.flush().map_err(|e| e.to_string())).unwrap();
        });
        std::thread::sleep(Duration::from_millis(300));
        drop(epoch);
        recv(&cp_rx, 60).unwrap();
        cp.join().unwrap();
        reader.join().unwrap().unwrap();
        assert_eq!(scanned.load(Ordering::Relaxed), ROWS + 1);
    }
    #[test]
    fn cold_read_does_not_deadlock_with_a_publication_sealing_its_tree() {
        let (_dir, rt) = fixture();
        let store = rt.db().store();
        let pager = Arc::clone(store.pager().unwrap());
        let mgr = store.get_collection("hash_rows").unwrap();
        let ((reading, reader_started), (published, pub_done)) = (channel(), channel());
        let (store, pager, mgr) = (&store, &pager, &mgr);
        std::thread::scope(|scope| {
            let publication = scope.spawn(move || {
                let _fence = store.vault_publication_lock.lock();
                let _epoch = pager.lock_ownership_mutations();
                reader_started.recv().unwrap();
                std::thread::sleep(Duration::from_millis(300));
                let res = store.flush_paged_registry().map_err(|e| e.to_string());
                published.send(res).unwrap();
            });
            let reader = scope.spawn(move || {
                reading.send(()).unwrap();
                let mut rows = 0;
                let res = mgr.try_for_each_entity(usize::MAX, |_| {
                    rows += 1;
                    true
                });
                res.map(|()| rows).map_err(|e| e.to_string())
            });
            recv(&pub_done, 30).unwrap();
            publication.join().unwrap();
            assert_eq!(reader.join().unwrap().unwrap(), 2);
        });
    }
    #[test]
    fn paged_hash_candidates_retain_admission_until_iterator_is_dropped() {
        let (_dir, rt) = fixture();
        let acct = rt.memory_accounting();
        let before = acct.used_bytes(MemoryPool::QueryBuffers);
        let ids = rt.lk("alpha");
        let retained = acct.used_bytes(MemoryPool::QueryBuffers);
        assert!(retained > before);
        let mut iter = ids.into_iter();
        assert!(iter.next().is_some());
        assert_eq!(acct.used_bytes(MemoryPool::QueryBuffers), retained);
        drop(iter);
        assert_eq!(acct.used_bytes(MemoryPool::QueryBuffers), before);
        drop(rt.try_reserve_query_buffer(0).unwrap());
        let avail = acct.budget().resolved_bytes - acct.total_used_bytes();
        let held = rt
            .try_reserve_query_buffer((avail - 16 * 1024) as usize)
            .unwrap();
        let err = rt.lk_res("alpha").unwrap_err().to_string();
        assert!(err.contains("workspace exceeds"));
        drop(held);
        assert_eq!(rt.lk("alpha").len(), 1);
    }
    #[test]
    fn paged_hash_digest_collisions_recheck_full_keys() {
        let (_dir, rt) = fixture();
        let store = rt.db().store();
        let proj = Arc::new(HashProjection {
            uuid_columns: Arc::default(),
            columns: vec!["email".into()],
            key_order: Vec::new(),
            key_bytes_max: 4 * 1024 * 1024,
            schema: store.get_collection("hash_rows").unwrap().column_schema(),
            is_document: false,
            predicate: None,
            forced_digest: Some([7; 32]),
        });
        let id = SecondaryIndexIdentity {
            codec_version: 1,
            definition: [9; 32],
        };
        store.unregister_secondary_index("hash_rows", "by_email");
        store
            .register_secondary_index("hash_rows", "by_email", id.clone(), proj.clone())
            .unwrap();
        store.persist().unwrap();
        let idx = RuntimeHashIndex::new(
            Arc::downgrade(&rt.inner),
            "hash_rows".into(),
            "by_email".into(),
            id,
            proj,
            None,
            HashSet::new(),
            OverlayHash::default(),
        );
        rt.index_store_ref()
            .hash
            .install_paged("hash_rows", "by_email", Arc::new(idx));
        let (a, b) = (rt.lk("alpha"), rt.lk("beta"));
        assert_eq!((a.len(), b.len()), (1, 1));
        assert_ne!(a[0], b[0]);
        assert!(rt.lk("absent").is_empty());
    }
    #[test]
    fn paged_hash_page_errors_reach_select_update_delete_and_unique_admission() {
        let (dir, rt) = fixture();
        let store = rt.db().store();
        let schema = store.get_collection("hash_rows").unwrap().column_schema();
        let s = schema.as_deref().map(Vec::as_slice);
        let base = projection_identity(&["email".into()], s, false, &[], &[], false, None);
        let id = key_order::identity(&base, &[key_order::KeyOrder::Text]);
        let native = store.secondary_index("hash_rows", "by_email", &id).unwrap();
        let (pager, root) = (store.pager().unwrap(), native.root_page_id());
        let original = pager.read_page(root).unwrap();
        pager
            .write_page(root, Page::new(PageType::Overflow, root))
            .unwrap();
        for sql in [
            "SELECT id FROM hash_rows WHERE email = 'alpha'",
            "UPDATE hash_rows SET email = 'changed' WHERE email = 'alpha'",
            "DELETE FROM hash_rows WHERE email = 'alpha'",
            "INSERT INTO hash_rows (id, email) VALUES (3, 'alpha')",
        ] {
            let err = rt.exec_err(sql).to_string();
            assert!(err.contains("hash index read failed"));
        }
        pager.write_page(root, original).unwrap();
        drop((native, store, rt));
        let re = replay_rt(&dir.path().join("hash.rdb"), 64);
        assert_eq!(re.lk("alpha").len(), 1);
    }
    #[test]
    fn m14_published_point_reads_zero_page_clones_and_zero_blake3_recomputes() {
        let dir = tempfile::tempdir().unwrap();
        let opts = RedDBOptions::persistent(dir.path().join("m14-zero-clone-secidx.rdb"))
            .with_memory_budget(64 * 1024 * 1024)
            .with_bounded_disk_residency(true)
            .with_auto_checkpoint(0);
        let mut rt = RedDBRuntime::with_options(opts).unwrap();
        rt.stop_background_tasks_for_test();
        rt.run(&[
            "SET CONFIG runtime.result_cache.enabled = false",
            "CREATE TABLE m14_zc (id INTEGER PRIMARY KEY, grp INTEGER, payload BLOB)",
            "CREATE INDEX idx_m14_zc_grp ON m14_zc (grp)",
            "BEGIN",
        ]);
        let inline: Vec<u8> = (0..128u32).map(|i| (i & 0xFF) as u8).collect();
        let mut prng = 0x9E37_79B9_7F4A_7C15_u64;
        let overflow: Vec<u8> = (0..9_000)
            .map(|_| (next_u64(&mut prng) >> 56) as u8)
            .collect();
        let ins = |ids: std::ops::RangeInclusive<i64>, grp: fn(i64) -> i64, p: &[u8]| {
            let sql = "INSERT INTO m14_zc (id, grp, payload) VALUES ($1, $2, $3)";
            for id in ids {
                let args = [
                    Value::Integer(id),
                    Value::Integer(grp(id)),
                    Value::Blob(p.to_vec()),
                ];
                rt.exec_params(sql, &args);
            }
        };
        ins(1..=200, |id| id % 10, &inline);
        ins(1_001..=1_016, |_| 99, &overflow);
        ins(2_001..=3_200, |_| 777, &inline);
        rt.exec("COMMIT");
        rt.checkpoint().unwrap();
        let store = rt.db().store();
        let pager = store.pager().unwrap();
        let inl_q = "SELECT id, grp, payload FROM m14_zc WHERE id = 42";
        let ovf_q = "SELECT id, grp, payload FROM m14_zc WHERE id = 1007";
        let miss_q = "SELECT id, grp, payload FROM m14_zc WHERE id = 999999";
        let check = || {
            for (sql, id, p) in [(inl_q, 42, &inline), (ovf_q, 1007, &overflow)] {
                let rows = rt.rows(sql);
                assert_eq!(rows.len(), 1);
                assert_eq!(rows[0].get("id"), Some(&Value::Integer(id)));
                assert_eq!(rows[0].get("payload"), Some(&Value::Blob(p.clone())));
            }
            assert!(rt.rows(miss_q).is_empty());
        };
        check();
        let b = pager.cache_stats();
        (0..32).for_each(|_| check());
        let a = pager.cache_stats();
        assert_eq!(a.owned_clone_hits.saturating_sub(b.owned_clone_hits), 0);
        assert_eq!(a.misses.saturating_sub(b.misses), 0);
        assert!(a.hits.saturating_sub(b.hits) >= 192);
        for (g, exp) in [(777, 1_200), (99, 16)] {
            let q = format!("SELECT COUNT(*) AS cnt FROM m14_zc WHERE grp = {g}");
            rt.col(&q, "cnt", Value::Integer(exp));
        }
        rt.run(&[
            "UPDATE m14_zc SET grp = 888 WHERE id = 1007",
            "DELETE FROM m14_zc WHERE id = 42",
        ]);
        assert!(rt.rows(inl_q).is_empty());
        rt.col(ovf_q, "grp", Value::Integer(888));
    }
    #[test]
    fn b90c_document_hash_and_btree_id_coexistence_before_after_checkpoint_reopen() {
        for method in ["HASH", "BTREE"] {
            for insert_before in [true, false] {
                for paged in [false, true] {
                    let (_dir, opts, rt) = b90c_open("b90c.rdb", paged);
                    rt.exec("CREATE COLLECTION docs KIND DOCUMENT");
                    let idx = format!("CREATE INDEX idx_docs_id ON docs (id) USING {method}");
                    if !insert_before {
                        rt.exec(&idx);
                    }
                    let r_solo = ins_doc_rid(&rt, "solo", r#"{"name":"solo"}"#);
                    let r_abs = ins_doc_rid(&rt, "absent", r#"{"name":"absent"}"#);
                    ins_doc(&rt, &format!(r#"{{"id":{r_abs},"name":"also"}}"#));
                    let r_null = ins_doc_rid(&rt, "null_id", r#"{"id":null,"name":"null_id"}"#);
                    let r_oth = ins_doc_rid(&rt, "other", r#"{"id":50,"name":"other"}"#);
                    ins_doc(&rt, &format!(r#"{{"id":{r_oth},"name":"collision"}}"#));
                    if insert_before {
                        rt.exec(&idx);
                    }
                    let verify = |rt: &RedDBRuntime| {
                        assert_id_docs(rt, r_solo, &["solo"]);
                        assert_id_docs(rt, r_abs, &["absent", "also"]);
                        let bw = format!("id BETWEEN {r_abs} AND {r_abs}");
                        assert_docs(rt, &bw, &["absent", "also"]);
                        assert_id_docs(rt, r_null, &[]);
                        assert_id_docs(rt, r_oth, &["collision"]);
                        assert_id_docs(rt, 50, &["other"]);
                    };
                    let reopened = flush_reopen(&opts, rt, paged, &verify);
                    if paged && method == "HASH" {
                        assert_paged(&reopened, "docs", "idx_docs_id");
                    }
                    verify(&reopened);
                }
            }
        }
    }
    #[test]
    fn b90c_document_id_index_live_update_and_delete_maintenance() {
        for method in ["HASH", "BTREE"] {
            for paged in [false, true] {
                let (_dir, opts, rt) = b90c_open("b90c_dml.rdb", paged);
                rt.exec("CREATE COLLECTION docs KIND DOCUMENT");
                let idx = format!("CREATE INDEX idx_docs_id ON docs (id) USING {method}");
                rt.exec(&idx);
                let r_add = ins_doc_rid(&rt, "upd_add", r#"{"name":"upd_add"}"#);
                let r_null = ins_doc_rid(&rt, "upd_null", r#"{"name":"upd_null"}"#);
                let r_ren = ins_doc_rid(&rt, "upd_rename", r#"{"name":"upd_rename"}"#);
                let r_del = ins_doc_rid(&rt, "del_me", r#"{"name":"del_me"}"#);
                ins_doc(&rt, r#"{"id":77,"name":"keep"}"#);
                for (r, n) in [
                    (r_add, "upd_add"),
                    (r_null, "upd_null"),
                    (r_ren, "upd_rename"),
                    (r_del, "del_me"),
                ] {
                    assert_id_docs(&rt, r, &[n]);
                }
                for sql in [
                    format!("UPDATE docs SET id = 9999 WHERE id = {r_add}"),
                    format!("UPDATE docs SET id = NULL WHERE id = {r_null}"),
                    format!("UPDATE docs SET name = 'renamed' WHERE id = {r_ren}"),
                    format!("DELETE FROM docs WHERE id = {r_del}"),
                ] {
                    rt.exec(&sql);
                }
                let verify = |rt: &RedDBRuntime| {
                    assert_id_docs(rt, r_add, &[]);
                    assert_id_docs(rt, 9999, &["upd_add"]);
                    assert_id_docs(rt, r_null, &[]);
                    assert_id_docs(rt, r_ren, &["renamed"]);
                    assert_id_docs(rt, r_del, &[]);
                    assert_id_docs(rt, 77, &["keep"]);
                };
                let reopened = flush_reopen(&opts, rt, paged, &verify);
                verify(&reopened);
                reopened.exec(&format!("DELETE FROM docs WHERE id = {r_ren}"));
                assert_id_docs(&reopened, r_ren, &[]);
            }
        }
    }
    #[test]
    fn b90c_document_body_dot_id_and_table_no_spurious_logical_id_fallback() {
        let id =
            |c: &str, d: bool| projection_identity(&[c.into()], None, false, &[], &[], d, None);
        assert_ne!(id("id", false), id("id", true));
        assert_eq!(id("name", false), id("name", true));
        let (_dir, _, rt) = b90c_open("b90c_neg.rdb", false);
        rt.run(&[
            "CREATE TABLE tbl (id INTEGER, body JSON, name TEXT)",
            "CREATE INDEX idx_tbl_id ON tbl (id) USING BTREE",
            r#"INSERT INTO tbl (id, body, name) VALUES (NULL, {"x":1}, 'row1')"#,
        ]);
        let rid = rid_of(&rt, "tbl", "row1");
        let q = format!("SELECT name FROM tbl WHERE id = {rid}");
        assert!(sorted_col(&rt, &q, "name").is_empty());
        rt.run(&[
            "CREATE COLLECTION docs KIND DOCUMENT",
            "CREATE INDEX idx_docs_body_id ON docs (body.id) USING HASH",
        ]);
        let r_abs = ins_doc_rid(&rt, "absent", r#"{"name":"absent"}"#);
        ins_doc(&rt, &format!(r#"{{"id":{r_abs},"name":"explicit"}}"#));
        assert_docs(&rt, &format!("body.id = {r_abs}"), &["explicit"]);
    }
    #[test]
    fn b105_secondary_index_cache_concurrent_reads_and_invalidation_on_drop_rebuild_checkpoint() {
        let (_dir, _, rt) = b90c_open("b105_sec_cache.rdb", true);
        let rt = Arc::new(rt);
        rt.run(&[
            "CREATE TABLE items (id INTEGER PRIMARY KEY, code INTEGER, label TEXT)",
            "CREATE INDEX idx_items_code ON items (code) USING HASH",
        ]);
        let ins = |r: std::ops::RangeInclusive<i64>, p: &str| {
            for i in r {
                let c = i * 10;
                let q = format!("INSERT INTO items (id, code, label) VALUES ({i}, {c}, '{p}_{i}')");
                rt.exec(&q);
            }
        };
        ins(1..=200, "v1");
        rt.flush().unwrap();
        let bar = Arc::new(std::sync::Barrier::new(8));
        let readers: Vec<_> = (0..8usize)
            .map(|tid| {
                let (rt, b) = (Arc::clone(&rt), Arc::clone(&bar));
                std::thread::Builder::new()
                    .stack_size(8 * 1024 * 1024)
                    .spawn(move || {
                        b.wait();
                        for step in 0..100i64 {
                            let id = ((tid as i64 * 17 + step) % 200) + 1;
                            let q = format!("SELECT id, label FROM items WHERE code = {}", id * 10);
                            let rows = rt.rows(&q);
                            assert_eq!(rows.len(), 1);
                            assert_eq!(rows[0].get("id"), Some(&Value::Integer(id)));
                            let exp = Value::text(format!("v1_{id}"));
                            assert_eq!(rows[0].get("label"), Some(&exp));
                        }
                    })
                    .unwrap()
            })
            .collect();
        readers.into_iter().for_each(|r| r.join().unwrap());
        ins(201..=250, "v2");
        rt.exec("UPDATE items SET label = 'updated_42' WHERE id = 42");
        rt.flush().unwrap();
        let q2500 = "SELECT id, label FROM items WHERE code = 2500";
        let q420 = "SELECT id, label FROM items WHERE code = 420";
        let q_lbl = "SELECT id FROM items WHERE label = 'v2_250'";
        rt.col(q2500, "label", Value::text("v2_250"));
        rt.col(q420, "label", Value::text("updated_42"));
        let epoch_before = secondary_index_mutation_epoch();
        rt.exec("DROP INDEX idx_items_code ON items");
        assert!(secondary_index_mutation_epoch() > epoch_before);
        rt.col(q2500, "label", Value::text("v2_250"));
        rt.exec("CREATE INDEX idx_items_code ON items (label) USING HASH");
        rt.flush().unwrap();
        rt.col(q_lbl, "id", Value::Integer(250));
    }
}
