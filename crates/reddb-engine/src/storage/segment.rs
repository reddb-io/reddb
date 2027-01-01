use std::cmp::Ordering as CmpOrd;
use std::collections::{hash_map::Entry, HashMap, HashSet, VecDeque};
use std::sync::{
    atomic::{AtomicU64, AtomicUsize, Ordering},
    Arc,
};

use parking_lot::{Mutex, RwLock, RwLockReadGuard, RwLockWriteGuard};

use super::entity::{
    CrossRef, EntityData, EntityId, EntityKind, EntityKinds, RefType, UnifiedEntity,
};
use super::memory_size::{canonical_heap_bytes, entity_bytes, value_heap_bytes};
use super::metadata::{Metadata, MetadataFields, MetadataFilter, MetadataStorage};
use super::segment_graph_index::SegmentGraphIndex;
use super::segment_key_lookup::SegmentKeyLookup;
use super::segment_unique_key::SegmentUniqueKey;
use crate::clock::current_unix_secs;
use reddb_types::value_compare::partial_compare_values;
use reddb_types::{value_to_canonical_key, CanonicalKey, Value};

pub type SegmentId = u64;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SegmentState {
    Growing,
    Sealing,
    Sealed,
    Flushed,
    Archived,
}

impl SegmentState {
    pub fn is_writable(&self) -> bool {
        matches!(self, Self::Growing)
    }
    pub fn is_queryable(&self) -> bool {
        !matches!(self, Self::Sealing)
    }
    pub fn is_immutable(&self) -> bool {
        matches!(self, Self::Sealed | Self::Flushed | Self::Archived)
    }
}

#[derive(Debug, Clone)]
pub struct SegmentConfig {
    pub max_entities: usize,
    pub max_bytes: usize,
    pub max_age_secs: u64,
    pub build_vector_index: bool,
    pub build_graph_index: bool,
    pub compression_level: u8,
}

impl Default for SegmentConfig {
    fn default() -> Self {
        Self {
            max_entities: 100_000,
            max_bytes: 256 * 1024 * 1024,
            max_age_secs: 3600,
            build_vector_index: true,
            build_graph_index: true,
            compression_level: 6,
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct SegmentStats {
    pub entity_count: usize,
    pub deleted_count: usize,
    pub memory_bytes: usize,
    pub vector_count: usize,
    pub node_count: usize,
    pub edge_count: usize,
    pub row_count: usize,
    pub cross_ref_count: usize,
}

#[derive(Debug, Clone)]
pub enum SegmentError {
    NotWritable,
    NotFound(EntityId),
    AlreadyExists(EntityId),
    Full,
    InvalidState(SegmentState),
    Internal(String),
    BackingRead(String),
}

impl std::fmt::Display for SegmentError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotWritable => write!(f, "segment is not writable"),
            Self::NotFound(id) => write!(f, "entity not found: {}", id),
            Self::AlreadyExists(id) => write!(f, "entity already exists: {}", id),
            Self::Full => write!(f, "segment is full"),
            Self::InvalidState(state) => write!(f, "invalid operation for state: {:?}", state),
            Self::Internal(msg) => write!(f, "internal error: {}", msg),
            Self::BackingRead(msg) => write!(f, "backing read failed: {msg}"),
        }
    }
}

impl std::error::Error for SegmentError {}

const SEALED_MULTI_ZONE_MAX_INTERVALS: usize = 4;
const TOMBSTONE_ENTRY_BYTES: u64 = 24;

fn add_cross_refs(
    fwd: &mut HashMap<EntityId, Vec<(EntityId, RefType)>>,
    rev: &mut HashMap<EntityId, Vec<(EntityId, RefType)>>,
    refs: &[CrossRef],
) {
    for cr in refs {
        fwd.entry(cr.source)
            .or_default()
            .push((cr.target, cr.ref_type));
        rev.entry(cr.target)
            .or_default()
            .push((cr.source, cr.ref_type));
    }
}

#[derive(Default)]
struct BatchZones {
    schema: Option<Arc<Vec<String>>>,
    columnar: Vec<Option<ColZone>>,
    named: HashMap<String, ColZone>,
}

impl BatchZones {
    fn record(&mut self, entity: &UnifiedEntity) -> bool {
        let EntityData::Row(row) = &entity.data else {
            return false;
        };
        if row.named.is_none() && !row.columns.is_empty() {
            if let Some(ref schema) = row.schema {
                if self.schema.is_none() {
                    self.columnar = vec![None; row.columns.len()];
                    self.schema = Some(Arc::clone(schema));
                }
                if self.schema.as_ref().is_some_and(|p| Arc::ptr_eq(p, schema))
                    && row.columns.len() == self.columnar.len()
                {
                    for (slot, val) in self.columnar.iter_mut().zip(&row.columns) {
                        if !matches!(val, Value::Null) {
                            match slot {
                                Some(z) => z.update(val),
                                None => *slot = Some(ColZone::new(val.clone())),
                            }
                        }
                    }
                    return true;
                }
            }
        }
        for (col, val) in row.iter_fields() {
            if !matches!(val, Value::Null) {
                if let Some(z) = self.named.get_mut(col) {
                    z.update(val);
                } else {
                    self.named.insert(col.to_owned(), ColZone::new(val.clone()));
                }
            }
        }
        false
    }
}

enum FlatBatchPlan {
    PrimaryAppend,
    ExtendTailRun(usize),
    InsertNewRun(usize),
    PerEntityFallback,
}

fn sorted_ids(flat: &[UnifiedEntity], map: &HashMap<EntityId, UnifiedEntity>) -> Vec<EntityId> {
    let mut ids: Vec<EntityId> = flat
        .iter()
        .map(|e| e.id)
        .chain(map.keys().copied())
        .collect();
    ids.sort_unstable_by_key(|id| id.raw());
    ids
}

enum SegmentKindIndex {
    Empty,
    Homogeneous(&'static str),
    Mixed(HashMap<&'static str, HashSet<EntityId>>),
}

pub trait UnifiedSegment: Send + Sync {
    fn id(&self) -> SegmentId;
    fn state(&self) -> SegmentState;
    fn collection(&self) -> &str;
    fn stats(&self) -> SegmentStats;
    fn entity_count(&self) -> usize;
    fn contains(&self, id: EntityId) -> bool;
    fn get(&self, id: EntityId) -> Option<&UnifiedEntity>;
    fn get_mut(&mut self, id: EntityId) -> Option<&mut UnifiedEntity>;
    fn insert(&mut self, entity: UnifiedEntity) -> Result<EntityId, SegmentError>;
    fn update(&mut self, entity: UnifiedEntity) -> Result<(), SegmentError>;
    fn update_hot(
        &mut self,
        entity: UnifiedEntity,
        modified_columns: &[String],
    ) -> Result<(), SegmentError> {
        let _ = modified_columns;
        self.update(entity)
    }
    fn delete(&mut self, id: EntityId) -> Result<bool, SegmentError>;
    fn get_metadata(&self, id: EntityId) -> Option<Metadata>;
    fn set_metadata(&mut self, id: EntityId, metadata: Metadata) -> Result<(), SegmentError>;
    fn seal(&mut self) -> Result<(), SegmentError>;
    fn should_seal(&self, config: &SegmentConfig) -> bool;
    fn iter(&self) -> Box<dyn Iterator<Item = &UnifiedEntity> + '_>;
    fn iter_kind(&self, kind_filter: &str) -> Box<dyn Iterator<Item = &UnifiedEntity> + '_>;
    fn filter_metadata(
        &self,
        filters: &[(String, super::metadata::MetadataFilter)],
    ) -> Vec<EntityId>;
}

#[derive(Debug, Clone)]
pub struct ColZone {
    pub min: Value,
    pub max: Value,
    min_key: Option<CanonicalKey>,
    max_key: Option<CanonicalKey>,
}

impl ColZone {
    fn payload_bytes(&self) -> usize {
        value_heap_bytes(&self.min)
            .saturating_add(value_heap_bytes(&self.max))
            .saturating_add(self.min_key.as_ref().map_or(0, canonical_heap_bytes))
            .saturating_add(self.max_key.as_ref().map_or(0, canonical_heap_bytes))
    }
    fn new(v: Value) -> Self {
        let key = value_to_canonical_key(&v);
        Self {
            min_key: key.clone(),
            max_key: key,
            min: v.clone(),
            max: v,
        }
    }
    fn update(&mut self, v: &Value) {
        if compare_zone_values(v, None, &self.min, self.min_key.as_ref()) == Some(CmpOrd::Less) {
            self.min = v.clone();
            self.min_key = value_to_canonical_key(v);
        }
        if compare_zone_values(v, None, &self.max, self.max_key.as_ref()) == Some(CmpOrd::Greater) {
            self.max = v.clone();
            self.max_key = value_to_canonical_key(v);
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct MultiColZone {
    pub intervals: Vec<ColZone>,
}

impl MultiColZone {
    fn can_skip(&self, pred: &ZoneColPred<'_>) -> bool {
        !self.intervals.is_empty() && self.intervals.iter().all(|zone| pred.can_skip(zone))
    }
    fn payload_bytes(&self) -> usize {
        self.intervals
            .iter()
            .map(ColZone::payload_bytes)
            .fold(0, usize::saturating_add)
    }
}

fn compare_zone_values(
    left: &Value,
    left_key: Option<&CanonicalKey>,
    right: &Value,
    right_key: Option<&CanonicalKey>,
) -> Option<CmpOrd> {
    partial_compare_values(left, right).or_else(|| {
        let lk = left_key.cloned().or_else(|| value_to_canonical_key(left))?;
        let rk = right_key
            .cloned()
            .or_else(|| value_to_canonical_key(right))?;
        (lk.family() == rk.family()).then(|| lk.cmp(&rk))
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ZoneColPredKind {
    Eq,
    Gt,
    Gte,
    Lt,
    Lte,
}

#[derive(Debug, Clone)]
pub enum ZoneColPred<'a> {
    Eq(&'a Value),
    Gt(&'a Value),
    Gte(&'a Value),
    Lt(&'a Value),
    Lte(&'a Value),
}

impl<'a> ZoneColPred<'a> {
    pub fn can_skip(&self, zone: &ColZone) -> bool {
        let cmp = compare_zone_values;
        match self {
            Self::Eq(v) => {
                cmp(v, None, &zone.min, zone.min_key.as_ref()) == Some(CmpOrd::Less)
                    || cmp(v, None, &zone.max, zone.max_key.as_ref()) == Some(CmpOrd::Greater)
            }
            Self::Gt(v) => {
                cmp(&zone.max, zone.max_key.as_ref(), v, None).is_some_and(|o| o != CmpOrd::Greater)
            }
            Self::Gte(v) => cmp(&zone.max, zone.max_key.as_ref(), v, None) == Some(CmpOrd::Less),
            Self::Lt(v) => {
                cmp(&zone.min, zone.min_key.as_ref(), v, None).is_some_and(|o| o != CmpOrd::Less)
            }
            Self::Lte(v) => cmp(&zone.min, zone.min_key.as_ref(), v, None) == Some(CmpOrd::Greater),
        }
    }
}

#[derive(Clone, Copy)]
pub enum GraphEntityKind {
    Node,
    Edge,
}

impl GraphEntityKind {
    fn mask(self) -> u8 {
        match self {
            Self::Node => 1,
            Self::Edge => 2,
        }
    }
    pub fn matches(self, kind: &EntityKind) -> bool {
        matches!(
            (self, kind),
            (Self::Node, EntityKind::GraphNode(_)) | (Self::Edge, EntityKind::GraphEdge(_))
        )
    }
}

pub const SCAN_BATCH_SIZE: usize = 256;

pub const SOA_L2_CHUNK_ROWS: usize = 2048;

#[repr(C)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FlatRowHeader {
    pub id: u64,
    pub xmin: u64,
    pub xmax: u64,
    pub field_bloom: u64,
}

impl FlatRowHeader {
    #[inline]
    pub fn from_entity(entity: &UnifiedEntity) -> Self {
        Self {
            id: entity.id.raw(),
            xmin: entity.xmin,
            xmax: entity.xmax,
            field_bloom: entity.field_bloom,
        }
    }
}

pub const CHECKPOINT_MUTATIONS_MAX: usize = 16_384;

#[cfg(test)]
thread_local! {
    pub(crate) static CHECKPOINT_JOURNALS_READ: std::cell::Cell<usize> =
        const { std::cell::Cell::new(0) };
}

pub struct SegmentScanCursor {
    layout: u64,
    flat_end: usize,
    hash_end: usize,
    deleted_end: usize,
    position: usize,
}

impl SegmentScanCursor {
    pub fn remaining(&self) -> usize {
        self.flat_end + self.hash_end - self.position
    }
    pub fn finished(&self) -> bool {
        self.remaining() == 0
    }
}

pub struct GraphIndexCursor {
    key_index: usize,
    after: Option<EntityId>,
    upper: EntityId,
}

impl GraphIndexCursor {
    pub fn finished(&self, keys: &[EntityId]) -> bool {
        self.key_index == keys.len()
    }
}

#[derive(Default)]
struct RowCount {
    rows: u64,
    max_xid: u64,
    min_xid: Option<u64>,
    unavailable: bool,
}

impl RowCount {
    fn includes(entity: &UnifiedEntity) -> bool {
        entity.xmax == 0 && !super::visibility::entity_moderation_hidden(entity)
    }
    fn add(&mut self, entity: &UnifiedEntity) {
        self.add_with_moderation(entity, true);
    }
    fn add_with_moderation(&mut self, entity: &UnifiedEntity, check_moderation: bool) {
        if self.unavailable {
            return;
        }
        if !matches!(entity.kind, EntityKind::TableRow { .. })
            || !matches!(entity.data, EntityData::Row(_))
            || entity.branch_version().is_some()
        {
            self.unavailable = true;
            return;
        }
        let included = entity.xmax == 0
            && (!check_moderation || !super::visibility::entity_moderation_hidden(entity));
        self.rows += u64::from(included);
        for xid in [entity.xmin, entity.xmax] {
            if xid != 0 {
                self.min_xid = Some(self.min_xid.map_or(xid, |min| min.min(xid)));
                self.max_xid = self.max_xid.max(xid);
            }
        }
    }
    fn replace(&mut self, old_included: bool, entity: &UnifiedEntity) {
        if !self.unavailable {
            self.rows -= u64::from(old_included);
            self.add(entity);
        }
    }
    fn remove(&mut self, entity: &UnifiedEntity) {
        if !self.unavailable && Self::includes(entity) {
            self.rows -= 1;
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ResidentSummary {
    pub kinds: EntityKinds,
    pub cross_refs: usize,
    pub visited: usize,
}

#[derive(Default)]
pub(super) struct SealedRowCount {
    pub(super) rows: u64,
    pub(super) blocked_segments: usize,
    pub(super) xid_range: Option<(u64, u64)>,
}

#[derive(Clone, Copy, Debug)]
struct FlatIdRun {
    base_entity_id: u64,
    flat_offset: usize,
    len: usize,
}

const FLAT_ID_RUNS_MAX: usize = 2_048;

pub struct GrowingSegment {
    id: SegmentId,
    collection: String,
    state: SegmentState,
    created_at: u64,
    last_write_at: u64,
    entities: HashMap<EntityId, UnifiedEntity>,
    hash_scan_ids: Vec<EntityId>,
    flat_entities: Vec<UnifiedEntity>,
    flat_headers: Vec<FlatRowHeader>,
    base_entity_id: u64,
    flat_main_len: usize,
    flat_runs: Vec<FlatIdRun>,
    flat_tail_run_idx: Option<usize>,
    use_flat: bool,
    layout: u64,
    deleted: HashMap<EntityId, usize>,
    metadata: MetadataStorage,
    unique_key_lookup: RwLock<Vec<SegmentUniqueKey>>,
    unique_key_lookup_bytes: AtomicU64,
    key_lookup: Option<SegmentKeyLookup>,
    rows_walked: Arc<AtomicU64>,
    kind_index: SegmentKindIndex,
    graph_kind_mask: u8,
    kinds_seen: EntityKinds,
    cross_ref_seen: bool,
    graph_read_index: RwLock<Option<SegmentGraphIndex>>,
    graph_read_index_bytes: AtomicU64,
    cross_ref_forward: HashMap<EntityId, Vec<(EntityId, RefType)>>,
    cross_ref_reverse: HashMap<EntityId, Vec<(EntityId, RefType)>>,
    col_zones: HashMap<String, ColZone>,
    zone_payload_bytes: usize,
    sealed_col_zones: HashMap<String, MultiColZone>,
    sequence: AtomicU64,
    row_count: RowCount,
    count_owner: Option<Arc<Mutex<SealedRowCount>>>,
    published_count: (u64, bool),
    checkpoint_revision: u64,
    track_checkpoint_mutations: bool,
    checkpoint_mutations: VecDeque<(u64, EntityId)>,
    checkpoint_latest_mutations: HashMap<EntityId, u64>,
    checkpoint_mutation_floor: u64,
    memory_bytes: AtomicU64,
    dead_entity_bytes: u64,
    dead_resident_count: usize,
    max_observed_xid: u64,
    published_flat_len: AtomicUsize,
}

impl GrowingSegment {
    pub(super) fn count_rows_for_snapshot(
        &self,
        snapshot: Option<&crate::transaction::read::SnapshotContext>,
        scan: &mut super::scan_metrics::CountScan,
    ) -> Option<()> {
        if self.row_count.unavailable || self.has_entity_metadata() {
            return None;
        }
        if let (Some(ctx), Some(min)) = (snapshot, self.row_count.min_xid) {
            if !ctx
                .manager
                .snapshot_covers_count(&ctx.snapshot, min, self.row_count.max_xid)
            {
                self.for_each_fast(|e| {
                    scan.resident += 1;
                    let vis = super::visibility::entity_visible_with_context(Some(ctx), e);
                    scan.matched += u64::from(vis);
                    true
                });
                return Some(());
            }
        }
        scan.matched += self.row_count.rows;
        Some(())
    }
    pub(super) fn attach_count(&mut self, owner: &Arc<Mutex<SealedRowCount>>) {
        self.count_owner = Some(owner.clone());
        self.publish_count();
    }
    pub(super) fn detach_count(&mut self) {
        if let Some(owner) = self.count_owner.take() {
            let mut total = owner.lock();
            total.rows -= self.published_count.0;
            total.blocked_segments -= usize::from(self.published_count.1);
            self.published_count = (0, false);
        }
    }
    fn publish_count(&mut self) {
        let Some(owner) = &self.count_owner else {
            return;
        };
        if self.row_count.unavailable && self.published_count.1 {
            return;
        }
        let blocked = self.row_count.unavailable || self.has_entity_metadata();
        let mut total = owner.lock();
        total.rows = total.rows - self.published_count.0 + self.row_count.rows;
        total.blocked_segments =
            total.blocked_segments - usize::from(self.published_count.1) + usize::from(blocked);
        if let Some(min) = self.row_count.min_xid {
            let bounds = total.xid_range.get_or_insert((min, self.row_count.max_xid));
            bounds.0 = bounds.0.min(min);
            bounds.1 = bounds.1.max(self.row_count.max_xid);
        }
        self.published_count = (self.row_count.rows, blocked);
    }
    pub(crate) fn metadata_fields(&self, id: EntityId) -> Option<&MetadataFields> {
        self.metadata.fields(id)
    }
    pub(crate) fn has_entity_metadata(&self) -> bool {
        self.metadata.entity_count() != 0
    }
    pub fn may_contain_graph_kind(&self, kind: GraphEntityKind) -> bool {
        self.graph_kind_mask & kind.mask() != 0
    }
    fn observe_kind(&mut self, entities: &[UnifiedEntity]) {
        let kind = &entities[0].kind;
        self.graph_kind_mask |= match kind {
            EntityKind::GraphNode(_) => GraphEntityKind::Node.mask(),
            EntityKind::GraphEdge(_) => GraphEntityKind::Edge.mask(),
            _ => 0,
        };
        self.kinds_seen.insert(EntityKinds::of(kind));
        self.cross_ref_seen |= entities
            .iter()
            .any(|entity| !entity.cross_refs().is_empty());
    }
    pub(crate) fn add_to_summary(&self, summary: &mut ResidentSummary) {
        if self.live_entity_count() == 0 {
            return;
        }
        if self.kinds_seen.is_one() && !self.cross_ref_seen {
            summary.kinds.insert(self.kinds_seen);
            return;
        }
        self.for_each_fast(|entity| {
            summary.visited += 1;
            summary.kinds.insert(EntityKinds::of(&entity.kind));
            summary.cross_refs += entity.cross_refs().len();
            true
        });
    }
    pub fn scan_cursor(&self) -> SegmentScanCursor {
        SegmentScanCursor {
            layout: self.layout,
            flat_end: self.flat_entities.len(),
            hash_end: self.hash_scan_ids.len(),
            deleted_end: self.deleted.len(),
            position: 0,
        }
    }
    pub fn scan_batch(
        &self,
        cursor: &mut SegmentScanCursor,
        before_work: &mut impl FnMut() -> bool,
        visit: &mut impl FnMut(EntityId),
    ) -> bool {
        if cursor.layout != self.layout {
            *cursor = self.scan_cursor();
        }
        for _ in 0..SCAN_BATCH_SIZE {
            if cursor.finished() {
                break;
            }
            if !before_work() {
                return false;
            }
            let id = if cursor.position < cursor.flat_end {
                self.flat_entities[cursor.position].id
            } else {
                self.hash_scan_ids[cursor.position - cursor.flat_end]
            };
            cursor.position += 1;
            let eligible = match self.deleted.get(&id) {
                Some(&ordinal) => ordinal >= cursor.deleted_end,
                None => self.get(id).is_some(),
            };
            if eligible {
                visit(id);
            }
        }
        true
    }
    #[inline]
    pub fn flat_headers(&self) -> &[FlatRowHeader] {
        &self.flat_headers
    }
    #[inline]
    pub fn for_each_fast_filtered<H, F>(&self, mut header_match: H, mut f: F) -> bool
    where
        H: FnMut(&FlatRowHeader) -> bool,
        F: FnMut(&UnifiedEntity) -> bool,
    {
        if !self.use_flat {
            return self.for_each_fast(|e| !header_match(&FlatRowHeader::from_entity(e)) || f(e));
        }
        self.note_full_walk();
        let live = |id| self.deleted.is_empty() || !self.deleted.contains_key(&id);
        let len = self.flat_headers.len().min(self.flat_entities.len());
        for offset in (0..len).step_by(SOA_L2_CHUNK_ROWS) {
            for idx in offset..(offset + SOA_L2_CHUNK_ROWS).min(len) {
                let hdr = &self.flat_headers[idx];
                if header_match(hdr) && live(EntityId::new(hdr.id)) && !f(&self.flat_entities[idx])
                {
                    return false;
                }
            }
        }
        self.entities
            .values()
            .all(|e| !header_match(&FlatRowHeader::from_entity(e)) || !live(e.id) || f(e))
    }
    #[inline]
    pub(super) fn flat_slice_and_has_deleted(&self) -> Option<(&[UnifiedEntity], bool)> {
        (self.use_flat && !self.flat_entities.is_empty())
            .then_some((self.flat_entities.as_slice(), !self.deleted.is_empty()))
    }
    #[inline]
    pub(super) fn is_deleted_id(&self, id: EntityId) -> bool {
        !self.deleted.is_empty() && self.deleted.contains_key(&id)
    }
    #[inline]
    pub(super) fn for_each_overflow_fast<F>(&self, mut f: F) -> bool
    where
        F: FnMut(&UnifiedEntity) -> bool,
    {
        if self.entities.is_empty() {
            return true;
        }
        let live =
            |e: &&UnifiedEntity| self.deleted.is_empty() || !self.deleted.contains_key(&e.id);
        self.entities.values().filter(live).all(&mut f)
    }
    #[inline]
    pub fn for_each_fast<F>(&self, mut f: F) -> bool
    where
        F: FnMut(&UnifiedEntity) -> bool,
    {
        self.note_full_walk();
        let live =
            |e: &&UnifiedEntity| self.deleted.is_empty() || !self.deleted.contains_key(&e.id);
        (!self.use_flat || self.flat_entities.iter().filter(live).all(&mut f))
            && self.entities.values().filter(live).all(f)
    }
    fn resident_iter(&self) -> impl Iterator<Item = &UnifiedEntity> {
        self.flat_entities.iter().chain(self.entities.values())
    }
    fn init_flat(&mut self, base_id: u64) {
        self.use_flat = true;
        self.base_entity_id = base_id;
        self.flat_main_len = 0;
        self.flat_runs.clear();
        self.flat_tail_run_idx = None;
    }
    fn push_flat(&mut self, entity: UnifiedEntity) {
        self.flat_headers.push(FlatRowHeader::from_entity(&entity));
        self.flat_entities.push(entity);
    }
    fn push_flat_run(&mut self, in_main: &mut bool, base: u64, off: usize, len: usize) {
        if std::mem::replace(in_main, false) {
            self.flat_main_len = len;
        } else {
            self.flat_runs.push(FlatIdRun {
                base_entity_id: base,
                flat_offset: off,
                len,
            });
        }
    }
    fn plan_flat_range(&self, first: u64, len: usize, allow_new_run: bool) -> FlatBatchPlan {
        let Some(end_id) = first.checked_add(len as u64).filter(|_| self.use_flat) else {
            return FlatBatchPlan::PerEntityFallback;
        };
        if self.flat_runs.is_empty()
            && first == self.base_entity_id + self.flat_entities.len() as u64
        {
            return FlatBatchPlan::PrimaryAppend;
        }
        let main_end = self
            .base_entity_id
            .saturating_add(self.flat_main_len as u64);
        if self.flat_main_len > 0 && first < main_end && end_id > self.base_entity_id {
            return FlatBatchPlan::PerEntityFallback;
        }
        if let Some(ti) = self.flat_tail_run_idx.filter(|&ti| {
            let t = self.flat_runs[ti];
            t.flat_offset + t.len == self.flat_entities.len()
                && t.base_entity_id.saturating_add(t.len as u64) == first
                && (ti + 1 == self.flat_runs.len()
                    || end_id <= self.flat_runs[ti + 1].base_entity_id)
        }) {
            return FlatBatchPlan::ExtendTailRun(ti);
        }
        if allow_new_run && self.flat_runs.len() < FLAT_ID_RUNS_MAX {
            let pos = self.flat_runs.partition_point(|r| r.base_entity_id < first);
            let clear_prev = pos == 0 || {
                let p = self.flat_runs[pos - 1];
                p.base_entity_id.saturating_add(p.len as u64) <= first
            };
            let clear_next =
                pos == self.flat_runs.len() || end_id <= self.flat_runs[pos].base_entity_id;
            if clear_prev && clear_next {
                return FlatBatchPlan::InsertNewRun(pos);
            }
        }
        FlatBatchPlan::PerEntityFallback
    }
    fn commit_flat_plan(&mut self, plan: FlatBatchPlan, first: u64, offset: usize, len: usize) {
        match plan {
            FlatBatchPlan::PrimaryAppend => self.flat_main_len = self.flat_entities.len(),
            FlatBatchPlan::ExtendTailRun(ti) => self.flat_runs[ti].len += len,
            FlatBatchPlan::InsertNewRun(pos) => {
                if self.flat_runs.is_empty() {
                    self.flat_main_len = offset;
                }
                let run = FlatIdRun {
                    base_entity_id: first,
                    flat_offset: offset,
                    len,
                };
                self.flat_runs.insert(pos, run);
                self.flat_tail_run_idx = Some(pos);
            }
            FlatBatchPlan::PerEntityFallback => {}
        }
        if self.use_flat {
            self.published_flat_len
                .store(self.flat_entities.len(), Ordering::Release);
        }
    }
    pub fn new(id: SegmentId, collection: impl Into<String>) -> Self {
        let now = current_unix_secs();
        Self {
            id,
            collection: collection.into(),
            state: SegmentState::Growing,
            created_at: now,
            last_write_at: now,
            entities: HashMap::new(),
            hash_scan_ids: Vec::new(),
            flat_entities: Vec::new(),
            flat_headers: Vec::new(),
            base_entity_id: 0,
            flat_main_len: 0,
            flat_runs: Vec::new(),
            flat_tail_run_idx: None,
            use_flat: false,
            layout: 0,
            deleted: HashMap::new(),
            metadata: MetadataStorage::new(),
            unique_key_lookup: RwLock::new(Vec::new()),
            unique_key_lookup_bytes: AtomicU64::new(0),
            key_lookup: Some(SegmentKeyLookup::default()),
            rows_walked: Default::default(),
            kind_index: SegmentKindIndex::Empty,
            graph_read_index: RwLock::new(Some(SegmentGraphIndex::default())),
            graph_read_index_bytes: AtomicU64::new(0),
            graph_kind_mask: 0,
            kinds_seen: EntityKinds::default(),
            cross_ref_seen: false,
            cross_ref_forward: HashMap::new(),
            cross_ref_reverse: HashMap::new(),
            col_zones: HashMap::new(),
            zone_payload_bytes: 0,
            sealed_col_zones: HashMap::new(),
            sequence: AtomicU64::new(0),
            row_count: RowCount::default(),
            count_owner: None,
            published_count: (0, false),
            checkpoint_revision: 0,
            track_checkpoint_mutations: true,
            checkpoint_mutations: VecDeque::new(),
            checkpoint_latest_mutations: HashMap::new(),
            checkpoint_mutation_floor: 0,
            memory_bytes: AtomicU64::new(0),
            dead_entity_bytes: 0,
            dead_resident_count: 0,
            max_observed_xid: 0,
            published_flat_len: AtomicUsize::new(0),
        }
    }
    pub(super) fn count_walks_in(&mut self, rows_walked: &Arc<AtomicU64>) {
        self.rows_walked = Arc::clone(rows_walked);
    }
    #[inline]
    fn note_walk(&self, rows: usize) {
        if rows != 0 {
            self.rows_walked.fetch_add(rows as u64, Ordering::Relaxed);
        }
    }
    #[inline]
    pub(super) fn note_full_walk(&self) {
        self.note_walk(self.flat_entities.len() + self.entities.len());
    }
    #[inline]
    pub fn max_observed_xid(&self) -> u64 {
        self.max_observed_xid
    }
    #[inline]
    fn observe_entity_xid(&mut self, entity: &UnifiedEntity) {
        self.max_observed_xid = self.max_observed_xid.max(entity.xmin).max(entity.xmax);
    }
    pub(super) fn sequence_id_next(&self) -> u64 {
        self.sequence.load(Ordering::SeqCst)
    }
    pub(super) fn restore_sequence_id_next(&self, next: u64) {
        self.sequence.fetch_max(next, Ordering::SeqCst);
    }
    pub fn reserve_sequence_range(&self, n: u64) -> u64 {
        self.sequence.fetch_add(n, Ordering::Relaxed)
    }
    pub fn set_track_checkpoint_mutations(&mut self, enabled: bool) {
        self.track_checkpoint_mutations = enabled;
        if !enabled {
            self.forget_checkpoint_mutations();
        }
    }
    pub fn disable_key_lookup(&mut self) {
        self.key_lookup = None;
    }
    pub fn checkpoint_revision(&self) -> u64 {
        self.checkpoint_revision
    }
    fn bump_checkpoint_revision(&mut self, delta: u64) -> u64 {
        self.checkpoint_revision = self
            .checkpoint_revision
            .checked_add(delta)
            .expect("segment mutation counter must not overflow");
        self.checkpoint_revision
    }
    fn mark_checkpoint_entity_dirty(&mut self, id: EntityId) {
        const MAX: usize = CHECKPOINT_MUTATIONS_MAX;
        let rev = self.bump_checkpoint_revision(1);
        if !self.track_checkpoint_mutations {
            self.checkpoint_mutation_floor = rev;
            return;
        }
        let latest = &mut self.checkpoint_latest_mutations;
        if !latest.contains_key(&id) && latest.len() == MAX {
            while let Some((r, prev)) = self.checkpoint_mutations.pop_front() {
                if latest.get(&prev) == Some(&r) {
                    latest.remove(&prev);
                    self.checkpoint_mutation_floor = self.checkpoint_mutation_floor.max(r);
                    break;
                }
            }
        }
        latest.insert(id, rev);
        if self.checkpoint_mutations.len() >= 2 * MAX - 1 {
            self.checkpoint_mutations
                .retain(|(r, prev)| latest.get(prev) == Some(r));
        }
        self.checkpoint_mutations.push_back((rev, id));
    }
    fn mark_checkpoint_batch_dirty(&mut self, entities: &[UnifiedEntity]) {
        const MAX: usize = CHECKPOINT_MUTATIONS_MAX;
        let n = entities.len();
        if !self.track_checkpoint_mutations {
            self.checkpoint_mutation_floor = self.bump_checkpoint_revision(n as u64);
        } else if n > MAX {
            let floor = self.bump_checkpoint_revision(n as u64) - MAX as u64;
            self.checkpoint_mutation_floor = self.checkpoint_mutation_floor.max(floor);
            self.checkpoint_mutations.clear();
            self.checkpoint_latest_mutations.clear();
            self.checkpoint_mutations.reserve(MAX);
            self.checkpoint_latest_mutations.reserve(MAX);
            for (off, entity) in entities[n - MAX..].iter().enumerate() {
                let rev = floor + off as u64 + 1;
                self.checkpoint_latest_mutations.insert(entity.id, rev);
                self.checkpoint_mutations.push_back((rev, entity.id));
            }
        } else {
            for entity in entities {
                self.mark_checkpoint_entity_dirty(entity.id);
            }
        }
    }
    pub(crate) fn checkpoint_row_bound(&self, revision: u64) -> Option<usize> {
        if revision < self.checkpoint_mutation_floor || revision > self.checkpoint_revision {
            return None;
        }
        let changes = usize::try_from(self.checkpoint_revision - revision).unwrap_or(usize::MAX);
        Some(changes.min(self.checkpoint_latest_mutations.len()))
    }
    pub fn checkpoint_mutations_since(&self, revision: u64) -> Option<Vec<EntityId>> {
        if revision == self.checkpoint_revision {
            return Some(Vec::new());
        }
        if revision < self.checkpoint_mutation_floor || revision > self.checkpoint_revision {
            return None;
        }
        #[cfg(test)]
        CHECKPOINT_JOURNALS_READ.with(|count| count.set(count.get() + 1));
        let known = self
            .checkpoint_mutations
            .partition_point(|&(seq, _)| seq <= revision);
        let ids = self
            .checkpoint_mutations
            .range(known..)
            .copied()
            .filter(|(seq, id)| self.checkpoint_latest_mutations.get(id) == Some(seq))
            .map(|(_, id)| id)
            .collect();
        Some(ids)
    }
    pub fn checkpoint_tracking_bytes(&self) -> usize {
        self.checkpoint_mutations.capacity() * std::mem::size_of::<(u64, EntityId)>()
            + self.checkpoint_latest_mutations.capacity()
                * (std::mem::size_of::<(EntityId, u64)>() + 16)
    }
    #[inline]
    fn flat_index(&self, id: EntityId) -> Option<usize> {
        if !self.use_flat {
            return None;
        }
        let raw = id.raw();
        if raw >= self.base_entity_id {
            let off = (raw - self.base_entity_id) as usize;
            let main_len = if self.flat_runs.is_empty() {
                self.flat_entities.len()
            } else {
                self.flat_main_len
            };
            if off < main_len && self.flat_entities[off].id == id {
                return Some(off);
            }
        }
        let pos = self.flat_runs.partition_point(|r| r.base_entity_id <= raw);
        let run = pos.checked_sub(1).map(|i| self.flat_runs[i])?;
        let off = (raw - run.base_entity_id) as usize;
        let idx = (off < run.len).then_some(run.flat_offset + off)?;
        self.flat_entities
            .get(idx)
            .is_some_and(|e| e.id == id)
            .then_some(idx)
    }
    fn has_live_entity(&self, id: EntityId) -> bool {
        !self.deleted.contains_key(&id)
            && (self.flat_index(id).is_some() || self.entities.contains_key(&id))
    }
    fn apply_update_with_metadata(
        &mut self,
        entity: &UnifiedEntity,
        metadata: Option<&Metadata>,
    ) -> Result<(), SegmentError> {
        let id = entity.id;
        self.mark_checkpoint_entity_dirty(id);
        let (inv_u, key_chg, graph_chg, old_inc) = {
            let old = self.get(id);
            let idxs = self.unique_key_lookup.read();
            let inv_u = !idxs.is_empty()
                && !old.is_some_and(|o| idxs.iter().all(|i| i.same_values(o, entity)));
            let key_chg = old.is_some_and(|o| {
                SegmentKeyLookup::key(o) != SegmentKeyLookup::key(entity)
                    || SegmentKeyLookup::queue_dedup(o) != SegmentKeyLookup::queue_dedup(entity)
            });
            let graph = self.graph_kind_mask != 0
                || matches!(
                    entity.kind,
                    EntityKind::GraphNode(_) | EntityKind::GraphEdge(_)
                );
            let graph_chg = graph && old.is_some_and(|o| !SegmentGraphIndex::same_keys(o, entity));
            (inv_u, key_chg, graph_chg, old.map(RowCount::includes))
        };
        if inv_u {
            self.invalidate_unique_key_lookup();
        }
        if let Some(index) = self.key_lookup.as_mut() {
            index.note_positional(entity);
        }
        if key_chg {
            if let Some(mut index) = self.key_lookup.take() {
                index.remove(self.get(id).expect("invariant: existing replacement row"));
                index.insert(entity);
                self.key_lookup = Some(index);
            }
        }
        if graph_chg {
            self.invalidate_graph_read_index();
        }
        self.observe_kind(std::slice::from_ref(entity));
        match old_inc {
            Some(included) => self.row_count.replace(included, entity),
            None => self.row_count.unavailable = true,
        }
        let flat_idx = self.flat_index(id);
        let slot = match flat_idx {
            Some(idx) => &mut self.flat_entities[idx],
            None => self
                .entities
                .get_mut(&id)
                .ok_or(SegmentError::NotFound(id))?,
        };
        let (old_refs, old_bytes) = (slot.cross_refs().to_vec(), entity_bytes(slot));
        slot.clone_from(entity);
        if let Some(hdr) = flat_idx.and_then(|idx| self.flat_headers.get_mut(idx)) {
            *hdr = FlatRowHeader::from_entity(slot);
        }
        self.replace_entity_memory(old_bytes, entity_bytes(entity));
        self.observe_entity_xid(entity);
        let new_refs = entity.cross_refs();
        if old_refs.as_slice() != new_refs {
            self.cross_ref_forward.remove(&id);
            self.remove_reverse_refs(id, &old_refs);
            add_cross_refs(
                &mut self.cross_ref_forward,
                &mut self.cross_ref_reverse,
                new_refs,
            );
        }
        self.update_col_zones_from_entity(entity);
        if let Some(metadata) = metadata {
            self.metadata.set_all(id, metadata);
        }
        self.publish_count();
        Ok(())
    }
    pub fn update_hot_batch_with_metadata<'a, I>(&mut self, items: I) -> Result<(), SegmentError>
    where
        I: IntoIterator<Item = (&'a UnifiedEntity, &'a [String], Option<&'a Metadata>)>,
    {
        crate::bail_if!(!self.state.is_writable(), SegmentError::NotWritable);
        let items: Vec<_> = items.into_iter().collect();
        if items.is_empty() {
            return Ok(());
        }
        for &(entity, _, _) in &items {
            crate::bail_if!(
                !self.has_live_entity(entity.id),
                SegmentError::NotFound(entity.id)
            );
        }
        for (entity, _, metadata) in items {
            self.apply_update_with_metadata(entity, metadata)?;
        }
        self.last_write_at = current_unix_secs();
        Ok(())
    }
    fn apply_xmax(
        &mut self,
        id: EntityId,
        stamp: u64,
        branch_epoch: Option<u64>,
        record_dirty: bool,
        clone_out: bool,
    ) -> (bool, Option<UnifiedEntity>) {
        if !self.state.is_writable() || (!self.deleted.is_empty() && self.deleted.contains_key(&id))
        {
            return (false, None);
        }
        let flat_idx = self.flat_index(id);
        let Some(slot) = (match flat_idx {
            Some(idx) => Some(&mut self.flat_entities[idx]),
            None => self.entities.get_mut(&id),
        }) else {
            return (false, None);
        };
        let old_included = RowCount::includes(slot);
        match branch_epoch {
            Some(epoch) => slot.set_branch_xmax(epoch, stamp),
            None => slot.set_xmax(stamp),
        }
        if stamp == 0 {
            slot.clear_delete_hlc();
        } else if let Some(commit) = slot.commit_hlc() {
            let now_ms = u64::try_from(crate::clock::current_unix_ms()).unwrap_or(0);
            let mut ts = crate::hlc::HlcTimestamp::new(now_ms, 0);
            if ts <= commit {
                ts = commit.next_logical().unwrap_or_else(|| {
                    crate::hlc::HlcTimestamp::new(commit.physical_ms.saturating_add(1), 0)
                });
            }
            slot.set_delete_hlc(ts);
        }
        let updated_xmax = slot.xmax;
        self.row_count.replace(old_included, slot);
        let postimage = clone_out.then(|| slot.clone());
        self.max_observed_xid = self.max_observed_xid.max(stamp);
        if let Some(hdr) = flat_idx.and_then(|idx| self.flat_headers.get_mut(idx)) {
            hdr.xmax = updated_xmax;
        }
        if record_dirty {
            self.mark_checkpoint_entity_dirty(id);
        }
        (true, postimage)
    }
    pub fn set_xmax_in_place(
        &mut self,
        id: EntityId,
        stamp: u64,
        branch_epoch: Option<u64>,
    ) -> Option<UnifiedEntity> {
        self.apply_xmax(id, stamp, branch_epoch, true, true).1
    }
    pub fn set_xmax_in_place_no_clone(
        &mut self,
        id: EntityId,
        stamp: u64,
        branch_epoch: Option<u64>,
        record_dirty: bool,
    ) -> bool {
        self.apply_xmax(id, stamp, branch_epoch, record_dirty, false)
            .0
    }
    pub fn mark_checkpoint_mutations_overflow(&mut self) {
        self.checkpoint_mutation_floor = self.bump_checkpoint_revision(1);
        self.checkpoint_latest_mutations.clear();
        self.checkpoint_mutations.clear();
    }
    #[inline]
    pub fn get_ref(&self, id: EntityId) -> Option<&UnifiedEntity> {
        <Self as UnifiedSegment>::get(self, id)
    }
    pub fn finish_xmax_batch(&mut self) {
        self.publish_count();
        self.last_write_at = current_unix_secs();
    }
    fn record_tombstone(&mut self, id: EntityId) -> bool {
        self.mark_checkpoint_entity_dirty(id);
        let ordinal = self.deleted.len();
        match self.deleted.entry(id) {
            Entry::Vacant(entry) => {
                entry.insert(ordinal);
                true
            }
            Entry::Occupied(_) => false,
        }
    }
    fn tombstone_flat_entity_deferred(&mut self, idx: usize, id: EntityId) -> bool {
        if !self.record_tombstone(id) {
            return false;
        }
        let entity = &self.flat_entities[idx];
        if let Some(index) = self.key_lookup.as_mut() {
            index.remove(entity);
        }
        if let Some(index) = self.graph_read_index.get_mut() {
            index.remove(entity);
            self.graph_read_index_bytes
                .store(index.memory_bytes(), Ordering::Relaxed);
        }
        self.row_count.remove(entity);
        self.dead_entity_bytes += entity_bytes(entity) as u64;
        self.dead_resident_count += 1;
        self.metadata.remove_all(id);
        true
    }
    fn remove_hashmap_entity_deferred(&mut self, id: EntityId) -> bool {
        let Some(entity) = self.entities.remove(&id) else {
            return false;
        };
        self.release_memory(entity_bytes(&entity));
        self.unindex_entity(&entity);
        self.metadata.remove_all(id);
        self.record_tombstone(id);
        true
    }
    pub fn delete_batch(&mut self, ids: &[EntityId]) -> Result<Vec<EntityId>, SegmentError> {
        crate::bail_if!(!self.state.is_writable(), SegmentError::NotWritable);
        Ok(self.force_delete_batch(ids))
    }
    pub fn force_delete_batch(&mut self, ids: &[EntityId]) -> Vec<EntityId> {
        if ids.is_empty() {
            return Vec::new();
        }
        let mut deleted_ids = Vec::with_capacity(ids.len());
        for &id in ids {
            let deleted = match self.flat_index(id) {
                Some(idx) => self.tombstone_flat_entity_deferred(idx, id),
                None => self.remove_hashmap_entity_deferred(id),
            };
            if deleted {
                deleted_ids.push(id);
            }
        }
        if !deleted_ids.is_empty() {
            self.invalidate_unique_key_lookup();
            self.publish_count();
            self.last_write_at = current_unix_secs();
        }
        deleted_ids
    }
    fn add_memory(&self, bytes: usize) {
        self.memory_bytes.fetch_add(bytes as u64, Ordering::Relaxed);
    }
    fn replace_entity_memory(&self, previous: usize, current: usize) {
        if current >= previous {
            self.add_memory(current - previous);
        } else {
            self.release_memory(previous - current);
        }
    }
    pub(crate) fn compact_recovered_rows(&mut self, schema: &Arc<Vec<String>>) -> usize {
        enum Align {
            Same,
            Permute(Vec<usize>),
            None,
        }
        let (mut removed, mut added, mut compacted) = (0usize, 0usize, 0usize);
        let mut cached: Option<(*const Vec<String>, Align)> = None;
        for entity in self
            .entities
            .values_mut()
            .chain(self.flat_entities.iter_mut())
        {
            let is_named = matches!(&entity.data, EntityData::Row(r) if r.named.is_some());
            if is_named {
                let before = entity_bytes(entity);
                if let EntityData::Row(row) = &mut entity.data {
                    if row.compact_with_schema(schema) {
                        removed = removed.saturating_add(before);
                        added = added.saturating_add(entity_bytes(entity));
                        compacted += 1;
                    }
                }
                continue;
            }
            let EntityData::Row(row) = &mut entity.data else {
                continue;
            };
            let Some(existing) = &row.schema else {
                continue;
            };
            if row.columns.len() != schema.len() || Arc::ptr_eq(existing, schema) {
                continue;
            }
            let ptr = Arc::as_ptr(existing);
            if !matches!(&cached, Some((p, _)) if *p == ptr) {
                let align = if existing.as_slice() == schema.as_slice() {
                    Align::Same
                } else if let Some(p) = super::entity::RowData::schema_permutation(existing, schema)
                {
                    Align::Permute(p)
                } else {
                    Align::None
                };
                cached = Some((ptr, align));
            }
            match &cached.as_ref().expect("just inserted").1 {
                Align::Same => row.schema = Some(Arc::clone(schema)),
                Align::Permute(perm) => row.realign_columns_with_permutation(schema, perm),
                Align::None => {}
            }
        }
        self.release_memory(removed);
        self.add_memory(added);
        compacted
    }
    pub(crate) fn positional_rows(&self) -> (usize, usize) {
        self.resident_iter()
            .filter_map(|e| e.data.as_row().filter(|r| r.is_positional()))
            .fold((0, 0), |(rows, widest), r| {
                (rows + 1, widest.max(r.columns.len()))
            })
    }
    pub(crate) fn name_positional_rows(&mut self, schema: &Arc<Vec<String>>) {
        let mut flat = std::mem::take(&mut self.flat_entities);
        let mut hashed = std::mem::take(&mut self.entities);
        for entity in flat.iter_mut().chain(hashed.values_mut()) {
            match &mut entity.data {
                EntityData::Row(row) if row.is_positional() => {
                    row.schema = Some(Arc::clone(schema));
                }
                _ => continue,
            }
            self.update_col_zones_from_entity(entity);
            if let Some(index) = self.key_lookup.as_mut() {
                index.insert(entity);
            }
        }
        self.flat_entities = flat;
        self.entities = hashed;
        self.invalidate_unique_key_lookup();
        if !self.sealed_col_zones.is_empty() {
            self.rebuild_sealed_col_zones();
        }
    }
    pub fn memory_bytes(&self) -> u64 {
        self.memory_bytes.load(Ordering::Relaxed)
            + self.zone_payload_bytes as u64
            + self.unique_key_lookup_bytes.load(Ordering::Relaxed)
            + self
                .key_lookup
                .as_ref()
                .map_or(0, SegmentKeyLookup::memory_bytes)
            + self.graph_read_index_bytes.load(Ordering::Relaxed)
            + (self.hash_scan_ids.capacity() * std::mem::size_of::<EntityId>()) as u64
    }
    fn release_memory(&self, bytes: usize) {
        let _ = self
            .memory_bytes
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |cur| {
                Some(cur.saturating_sub(bytes as u64))
            });
    }
    pub fn resident_entity_count(&self) -> usize {
        self.flat_entities.len() + self.entities.len()
    }
    pub fn live_entity_count(&self) -> usize {
        self.resident_entity_count()
            .saturating_sub(self.dead_resident_count)
    }
    pub(crate) fn is_tombstoned(&self, id: EntityId) -> bool {
        self.deleted.contains_key(&id)
    }
    pub fn tombstone_count(&self) -> usize {
        self.deleted.len()
    }
    pub fn resident_bytes(&self) -> u64 {
        self.memory_bytes() + self.deleted.len() as u64 * TOMBSTONE_ENTRY_BYTES
    }
    pub fn reclaimable_bytes(&self) -> u64 {
        self.dead_entity_bytes + self.deleted.len() as u64 * TOMBSTONE_ENTRY_BYTES
    }
    pub fn live_entity_ids(&self) -> Vec<EntityId> {
        let mut ids = Vec::with_capacity(self.live_entity_count());
        self.for_each_fast(|entity| {
            ids.push(entity.id);
            true
        });
        ids
    }
    pub fn insert_preserving_sequence(
        &mut self,
        entity: UnifiedEntity,
    ) -> Result<EntityId, SegmentError> {
        crate::bail_if!(!self.state.is_writable(), SegmentError::NotWritable);
        crate::bail_if!(
            self.entities.contains_key(&entity.id),
            SegmentError::AlreadyExists(entity.id)
        );
        let id = entity.id;
        self.adopt_entity(entity, None);
        self.last_write_at = current_unix_secs();
        Ok(id)
    }
    fn advance_sequence_past(&self, seq: u64) {
        self.sequence
            .fetch_max(seq.saturating_add(1), Ordering::Relaxed);
    }
    fn index_unique_keys(&mut self, entities: &[UnifiedEntity]) {
        let indexes = self.unique_key_lookup.get_mut();
        if indexes.is_empty() {
            return;
        }
        for index in indexes.iter_mut() {
            for entity in entities {
                index.insert(entity);
            }
        }
        self.unique_key_lookup_bytes.store(
            indexes.iter().map(|i| i.memory_bytes() as u64).sum(),
            Ordering::Relaxed,
        );
    }
    fn index_kind_and_graph_batch(&mut self, entities: &[UnifiedEntity]) {
        let mut indexed = 0usize;
        for run in entities.chunk_by(|l, r| l.kind.storage_type() == r.kind.storage_type()) {
            self.observe_kind(run);
            if matches!(
                run[0].kind,
                EntityKind::GraphNode(_) | EntityKind::GraphEdge(_)
            ) {
                if let Some(index) = self.graph_read_index.get_mut() {
                    for entity in run {
                        index.insert(entity);
                    }
                    self.graph_read_index_bytes
                        .store(index.memory_bytes(), Ordering::Relaxed);
                }
            }
            self.record_kind_ids(
                run[0].kind.storage_type(),
                run.iter().map(|e| e.id),
                &entities[..indexed],
            );
            indexed += run.len();
        }
    }
    fn merge_col_zone(&mut self, col_name: String, batch_zone: ColZone) {
        let previous = self
            .col_zones
            .get(&col_name)
            .map_or(0, ColZone::payload_bytes);
        let zone = self
            .col_zones
            .entry(col_name)
            .and_modify(|z| {
                z.update(&batch_zone.min);
                z.update(&batch_zone.max);
            })
            .or_insert(batch_zone);
        self.zone_payload_bytes = self
            .zone_payload_bytes
            .saturating_sub(previous)
            .saturating_add(zone.payload_bytes());
    }
    fn merge_batch_zones(&mut self, zones: BatchZones) {
        if let Some(schema) = &zones.schema {
            for (ci, maybe_zone) in zones.columnar.into_iter().enumerate() {
                if let (Some(batch_zone), Some(col_name)) = (maybe_zone, schema.get(ci)) {
                    self.merge_col_zone(col_name.clone(), batch_zone);
                }
            }
        }
        for (col_name, batch_zone) in zones.named {
            self.merge_col_zone(col_name, batch_zone);
        }
    }
    pub(crate) fn adopt_snapshot_batch(
        &mut self,
        entities: Vec<UnifiedEntity>,
        metadatas: Vec<(EntityId, Metadata)>,
    ) {
        if entities.is_empty() {
            return;
        }
        let n = entities.len();
        let has_deleted = !self.deleted.is_empty();
        let fresh = self.flat_entities.is_empty() && self.entities.is_empty() && !has_deleted;
        let primary_schema = match &entities[0].data {
            EntityData::Row(row) if row.named.is_none() => row.schema.clone(),
            _ => None,
        };
        let skip_key = fresh
            && !primary_schema
                .as_ref()
                .is_some_and(|s| s.iter().any(|c| c == "key" || c == "kind"));
        let skip_mod = !primary_schema.as_ref().is_some_and(|s| {
            s.iter()
                .any(|c| c == super::visibility::MODERATION_STATUS_FIELD)
        });
        self.mark_checkpoint_batch_dirty(&entities);
        self.index_unique_keys(&entities);
        self.index_kind_and_graph_batch(&entities);
        let mut gaps = 0usize;
        let can_flat = fresh
            && entities.windows(2).all(|w| {
                let (prev, cur) = (w[0].id.raw(), w[1].id.raw());
                if cur <= prev {
                    return false;
                }
                gaps += usize::from(cur != prev.wrapping_add(1));
                gaps <= FLAT_ID_RUNS_MAX
            });
        let columnar = primary_schema
            .as_ref()
            .map_or_else(Vec::new, |s| vec![None; s.len()]);
        let mut zones = BatchZones {
            schema: primary_schema,
            columnar,
            named: HashMap::new(),
        };
        let (mut batch_bytes, mut max_seq, mut max_xid) = (0usize, 0u64, self.max_observed_xid);
        let (mut cur_base, mut cur_off, mut cur_len, mut in_main) =
            (entities[0].id.raw(), 0usize, 0usize, true);
        if can_flat {
            self.init_flat(cur_base);
            self.flat_entities.reserve_exact(n);
            self.flat_headers.reserve_exact(n);
        } else {
            self.entities.reserve(n);
            self.hash_scan_ids.reserve(n);
        }
        for entity in entities {
            let id = entity.id;
            max_seq = max_seq.max(entity.sequence_id);
            max_xid = max_xid.max(entity.xmin).max(entity.xmax);
            batch_bytes += entity_bytes(&entity);
            add_cross_refs(
                &mut self.cross_ref_forward,
                &mut self.cross_ref_reverse,
                entity.cross_refs(),
            );
            let matched = zones.record(&entity);
            self.row_count
                .add_with_moderation(&entity, !(matched && skip_mod));
            if let Some(index) = self.key_lookup.as_mut().filter(|_| !(matched && skip_key)) {
                index.insert(&entity);
            }
            if can_flat {
                let raw = id.raw();
                if cur_len > 0 && raw != cur_base.wrapping_add(cur_len as u64) {
                    self.push_flat_run(&mut in_main, cur_base, cur_off, cur_len);
                    cur_base = raw;
                    cur_off = self.flat_entities.len();
                    cur_len = 0;
                }
                self.push_flat(entity);
                cur_len += 1;
            } else {
                if (has_deleted && self.deleted.contains_key(&id)) || self.flat_index(id).is_some()
                {
                    self.row_count.unavailable = true;
                }
                self.hash_scan_ids.push(id);
                if let Some(old) = self.entities.insert(id, entity) {
                    self.row_count.remove(&old);
                }
            }
        }
        if can_flat {
            self.push_flat_run(&mut in_main, cur_base, cur_off, cur_len);
            self.flat_tail_run_idx = self.flat_runs.len().checked_sub(1);
            self.published_flat_len
                .store(self.flat_entities.len(), Ordering::Release);
        }
        self.max_observed_xid = max_xid;
        self.advance_sequence_past(max_seq);
        self.merge_batch_zones(zones);
        for (id, metadata) in metadatas {
            if !metadata.is_empty() {
                self.metadata.set_all(id, &metadata);
            }
        }
        self.add_memory(batch_bytes);
        self.publish_count();
    }
    pub fn adopt_entity(&mut self, entity: UnifiedEntity, metadata: Option<Metadata>) {
        let id = entity.id;
        self.advance_sequence_past(entity.sequence_id);
        self.add_memory(entity_bytes(&entity));
        self.index_entity(&entity, true);
        self.update_col_zones_from_entity(&entity);
        if let Some(old) = self.entities.insert(id, entity) {
            self.row_count.remove(&old);
        }
        if let Some(metadata) = metadata {
            if !metadata.is_empty() {
                self.metadata.set_all(id, &metadata);
            }
        }
        self.publish_count();
    }
    pub fn adopt_dirty_entity(&mut self, entity: UnifiedEntity, metadata: Option<Metadata>) {
        self.mark_checkpoint_entity_dirty(entity.id);
        self.adopt_entity(entity, metadata);
        self.last_write_at = current_unix_secs();
    }
    pub fn evict_entity(&mut self, id: EntityId) -> bool {
        self.mark_checkpoint_entity_dirty(id);
        self.invalidate_unique_key_lookup();
        let Some(entity) = self.entities.remove(&id) else {
            return false;
        };
        self.release_memory(entity_bytes(&entity));
        self.unindex_entity(&entity);
        self.remove_reverse_refs(id, entity.cross_refs());
        self.metadata.remove_all(id);
        self.publish_count();
        true
    }
    fn reserve_flat_entities(&mut self, additional: usize) {
        let needed = self.flat_entities.len().saturating_add(additional);
        let cap = self.flat_entities.capacity();
        if needed <= cap {
            return;
        }
        if cap >= 4_096 {
            let target = needed.max(cap.saturating_add(cap / 8));
            self.flat_entities
                .reserve_exact(target - self.flat_entities.len());
            self.flat_headers
                .reserve_exact(target.saturating_sub(self.flat_headers.len()));
        } else {
            self.flat_entities.reserve(additional);
            self.flat_headers.reserve(additional);
        }
    }
    fn update_column_zone(&mut self, column: &str, value: &Value) {
        if matches!(value, Value::Null) {
            return;
        }
        if let Some(zone) = self.col_zones.get_mut(column) {
            let before = zone.payload_bytes();
            zone.update(value);
            self.zone_payload_bytes = self
                .zone_payload_bytes
                .saturating_sub(before)
                .saturating_add(zone.payload_bytes());
            return;
        }
        let zone = ColZone::new(value.clone());
        self.zone_payload_bytes = self.zone_payload_bytes.saturating_add(zone.payload_bytes());
        self.col_zones.insert(column.to_owned(), zone);
    }
    fn update_col_zones_from_entity(&mut self, entity: &UnifiedEntity) {
        if let EntityData::Row(row) = &entity.data {
            if let Some(named) = &row.named {
                for (column, value) in named.iter() {
                    self.update_column_zone(column, value);
                }
            } else if let Some(schema) = &row.schema {
                for (column, value) in schema.iter().zip(&row.columns) {
                    self.update_column_zone(column, value);
                }
            }
        }
    }
    fn rebuild_sealed_col_zones(&mut self) {
        let mut by_col: HashMap<&str, Option<Vec<(CanonicalKey, &Value)>>> = HashMap::new();
        for entity in self.iter() {
            let EntityData::Row(row) = &entity.data else {
                continue;
            };
            for (col, val) in row.iter_fields() {
                if matches!(val, Value::Null) {
                    continue;
                }
                let slot = by_col.entry(col).or_insert_with(|| Some(Vec::new()));
                let Some(entries) = slot else { continue };
                match value_to_canonical_key(val) {
                    Some(k)
                        if entries
                            .first()
                            .is_none_or(|(f, _)| f.family() == k.family()) =>
                    {
                        entries.push((k, val));
                    }
                    _ => *slot = None,
                }
            }
        }
        let mut next = HashMap::new();
        for (col, entries) in by_col {
            let Some(mut entries) = entries else { continue };
            entries.sort_unstable_by(|l, r| l.0.cmp(&r.0));
            entries.dedup_by(|l, r| l.0 == r.0);
            let intervals = build_minmax_multi_intervals(&entries, SEALED_MULTI_ZONE_MAX_INTERVALS);
            if intervals.len() > 1 {
                next.insert(col.to_owned(), MultiColZone { intervals });
            }
        }
        let sz = |m: &HashMap<String, MultiColZone>| {
            m.values()
                .map(MultiColZone::payload_bytes)
                .fold(0, usize::saturating_add)
        };
        self.zone_payload_bytes = self
            .zone_payload_bytes
            .saturating_sub(sz(&self.sealed_col_zones))
            .saturating_add(sz(&next));
        self.sealed_col_zones = next;
    }
    pub fn can_skip_zone_preds(&self, preds: &[(&str, ZoneColPred<'_>)]) -> bool {
        preds.iter().any(|(col, pred)| {
            if let Some(zone) = self.sealed_col_zones.get(*col) {
                zone.can_skip(pred)
            } else {
                self.col_zones.get(*col).is_some_and(|z| pred.can_skip(z))
            }
        })
    }
    fn record_kind_ids(
        &mut self,
        kind: &'static str,
        ids: impl ExactSizeIterator<Item = EntityId>,
        earlier: &[UnifiedEntity],
    ) {
        let prev = match &mut self.kind_index {
            SegmentKindIndex::Empty => {
                self.kind_index = SegmentKindIndex::Homogeneous(kind);
                return;
            }
            SegmentKindIndex::Homogeneous(p) if *p == kind => return,
            SegmentKindIndex::Homogeneous(p) => Some(*p),
            SegmentKindIndex::Mixed(_) => None,
        };
        if let Some(prev_kind) = prev {
            let mut set = HashSet::with_capacity(self.live_entity_count());
            set.extend(
                self.resident_iter()
                    .filter(|e| !self.deleted.contains_key(&e.id))
                    .map(|e| e.id)
                    .chain(earlier.iter().map(|e| e.id)),
            );
            self.kind_index = SegmentKindIndex::Mixed(HashMap::from([(prev_kind, set)]));
        }
        let SegmentKindIndex::Mixed(map) = &mut self.kind_index else {
            unreachable!()
        };
        let set = map.entry(kind).or_default();
        set.reserve(ids.len());
        set.extend(ids);
    }
    fn index_entity(&mut self, entity: &UnifiedEntity, in_hash_map: bool) {
        self.observe_entity_xid(entity);
        if self.deleted.contains_key(&entity.id) || self.flat_index(entity.id).is_some() {
            self.row_count.unavailable = true;
        }
        self.row_count.add(entity);
        self.mark_checkpoint_entity_dirty(entity.id);
        if let Some(index) = self.key_lookup.as_mut() {
            index.insert(entity);
        }
        if in_hash_map {
            self.hash_scan_ids.push(entity.id);
        }
        self.observe_kind(std::slice::from_ref(entity));
        if let Some(index) = self.graph_read_index.get_mut() {
            index.insert(entity);
            self.graph_read_index_bytes
                .store(index.memory_bytes(), Ordering::Relaxed);
        }
        self.index_unique_keys(std::slice::from_ref(entity));
        self.record_kind_ids(entity.kind.storage_type(), std::iter::once(entity.id), &[]);
        add_cross_refs(
            &mut self.cross_ref_forward,
            &mut self.cross_ref_reverse,
            entity.cross_refs(),
        );
    }
    fn invalidate_graph_read_index(&mut self) {
        *self.graph_read_index.get_mut() = None;
        self.graph_read_index_bytes.store(0, Ordering::Relaxed);
    }
    #[cfg(test)]
    pub fn visit_graph_index_candidates(
        &self,
        kind: GraphEntityKind,
        keys: &[EntityId],
        before_work: &mut impl FnMut() -> bool,
        visit: &mut impl FnMut(&UnifiedEntity) -> bool,
    ) -> bool {
        let Some(cached) = self.graph_read_index_for_query(before_work) else {
            return false;
        };
        let index = cached.as_ref().expect("");
        for &key in keys {
            if !before_work() {
                return false;
            }
            for id in index.candidates(kind, key) {
                if !before_work() || self.get(id).is_some_and(|e| !visit(e)) {
                    return false;
                }
            }
        }
        true
    }
    fn graph_read_index_for_query(
        &self,
        before_work: &mut impl FnMut() -> bool,
    ) -> Option<RwLockReadGuard<'_, Option<SegmentGraphIndex>>> {
        let mut cached = self.graph_read_index.read();
        if cached.is_none() {
            drop(cached);
            let mut writer = self.graph_read_index.write();
            if writer.is_none() {
                let mut index = SegmentGraphIndex::default();
                if !self.for_each_fast(|entity| {
                    if !before_work() {
                        return false;
                    }
                    index.insert(entity);
                    true
                }) {
                    return None;
                }
                self.graph_read_index_bytes
                    .store(index.memory_bytes(), Ordering::Relaxed);
                *writer = Some(index);
            }
            cached = RwLockWriteGuard::downgrade(writer);
        }
        Some(cached)
    }
    pub fn graph_index_cursor(
        &self,
        kind: GraphEntityKind,
        keys: &[EntityId],
        before_work: &mut impl FnMut() -> bool,
    ) -> Option<GraphIndexCursor> {
        let cached = self.graph_read_index_for_query(before_work)?;
        let index = cached.as_ref().expect("complete graph index");
        let mut upper = EntityId::new(0);
        for key in keys {
            if !before_work() {
                return None;
            }
            if let Some(last) = index.candidates(kind, *key).next_back() {
                upper = upper.max(last);
            }
        }
        Some(GraphIndexCursor {
            key_index: 0,
            after: None,
            upper,
        })
    }
    pub fn graph_index_batch(
        &self,
        kind: GraphEntityKind,
        keys: &[EntityId],
        cursor: &mut GraphIndexCursor,
        before_work: &mut impl FnMut() -> bool,
        visit: &mut impl FnMut(EntityId),
    ) -> bool {
        self.graph_index_batch_with_limit(kind, keys, cursor, before_work, visit, SCAN_BATCH_SIZE)
    }
    pub fn graph_index_batch_with_limit(
        &self,
        kind: GraphEntityKind,
        keys: &[EntityId],
        cursor: &mut GraphIndexCursor,
        before_work: &mut impl FnMut() -> bool,
        visit: &mut impl FnMut(EntityId),
        limit: usize,
    ) -> bool {
        assert!(
            limit > 0 && limit <= SCAN_BATCH_SIZE,
            "bounded graph index batch"
        );
        let Some(cached) = self.graph_read_index_for_query(before_work) else {
            return false;
        };
        let index = cached.as_ref().expect("complete graph index");
        let mut count = 0;
        while !cursor.finished(keys) && count < limit {
            let key = keys[cursor.key_index];
            if !before_work() {
                return false;
            }
            for id in index
                .candidates_after(kind, key, cursor.after, cursor.upper)
                .take(limit - count)
            {
                if !before_work() {
                    return false;
                }
                cursor.after = Some(id);
                count += 1;
                visit(id);
            }
            if count == limit && cursor.after != Some(cursor.upper) {
                break;
            }
            cursor.key_index += 1;
            cursor.after = None;
        }
        true
    }
    pub fn find_unique_key_conflict(
        &self,
        columns: &[Vec<String>],
        key_index: usize,
        signatures: &[String],
        exclude_id: Option<EntityId>,
        reserves_key: &impl Fn(&UnifiedEntity) -> bool,
    ) -> Option<EntityId> {
        assert!(
            key_index < columns.len(),
            "constraint index belongs to current schema"
        );
        let same_defs = |c: &[SegmentUniqueKey]| c.iter().map(|i| &i.columns).eq(columns.iter());
        let mut cached = self.unique_key_lookup.read();
        if !same_defs(&cached) {
            drop(cached);
            let mut writer = self.unique_key_lookup.write();
            if !same_defs(&writer) {
                let mut indexes: Vec<_> =
                    columns.iter().map(|c| SegmentUniqueKey::new(c)).collect();
                self.for_each_fast(|entity| {
                    indexes.iter_mut().for_each(|index| index.insert(entity));
                    true
                });
                let bytes: u64 = indexes.iter().map(|i| i.memory_bytes() as u64).sum();
                self.unique_key_lookup_bytes.store(bytes, Ordering::Relaxed);
                *writer = indexes;
            }
            cached = RwLockWriteGuard::downgrade(writer);
        }
        let index = &cached[key_index];
        index.candidates(signatures).iter().copied().find(|&id| {
            Some(id) != exclude_id
                && self.get(id).is_some_and(|entity| {
                    entity.data.as_row().is_some_and(|row| {
                        index.columns.iter().zip(signatures).all(|(col, sig)| {
                            row.get_field(col).is_some_and(|v| format!("{v:?}") == *sig)
                        })
                    }) && reserves_key(entity)
                })
        })
    }
    fn invalidate_unique_key_lookup(&mut self) {
        *self.unique_key_lookup.get_mut() = Vec::new();
        self.unique_key_lookup_bytes.store(0, Ordering::Relaxed);
    }
    pub fn find_key_entity(
        &self,
        key: &str,
        newest: bool,
        visible: &mut impl FnMut(&UnifiedEntity) -> bool,
    ) -> Option<&UnifiedEntity> {
        let Some(index) = self.key_lookup.as_ref() else {
            self.note_full_walk();
            return self.select_key_entity(
                self.flat_entities
                    .iter()
                    .chain(self.entities.values())
                    .filter(|entity| !self.deleted.contains_key(&entity.id)),
                key,
                newest,
                visible,
            );
        };
        self.find_key_candidate(index, key, newest, visible)
    }
    pub(crate) fn for_each_key_entity(
        &self,
        key: &str,
        position: Option<usize>,
        visit: &mut impl FnMut(&UnifiedEntity),
    ) {
        let Some(index) = self.key_lookup.as_ref() else {
            self.for_each_fast(|entity| {
                let matched = SegmentKeyLookup::key(entity) == Some(key)
                    || position.is_some_and(|pos| {
                        entity
                            .data
                            .as_row()
                            .filter(|row| row.is_positional())
                            .is_some_and(|row| {
                                matches!(row.columns.get(pos), Some(Value::Text(stored)) if stored.as_ref() == key)
                            })
                    });
                if matched {
                    visit(entity);
                }
                true
            });
            return;
        };
        if let Some(pos) = position.filter(|_| index.may_miss_positional_rows()) {
            self.for_each_fast(|entity| {
                if let Some(row) = entity.data.as_row().filter(|r| r.is_positional()) {
                    if matches!(row.columns.get(pos), Some(Value::Text(s)) if s.as_ref() == key) {
                        visit(entity);
                    }
                }
                true
            });
        }
        self.find_key_candidate(index, key, true, &mut |entity| {
            visit(entity);
            false
        });
    }
    fn find_key_candidate(
        &self,
        index: &SegmentKeyLookup,
        key: &str,
        newest: bool,
        visible: &mut impl FnMut(&UnifiedEntity) -> bool,
    ) -> Option<&UnifiedEntity> {
        self.note_walk(index.mutated_candidates().len());
        self.select_key_entity(
            index
                .candidates(key)
                .iter()
                .chain(index.mutated_candidates())
                .filter_map(|id| self.get(*id)),
            key,
            newest,
            visible,
        )
    }
    fn select_key_entity<'a>(
        &self,
        entities: impl Iterator<Item = &'a UnifiedEntity>,
        key: &str,
        newest: bool,
        visible: &mut impl FnMut(&UnifiedEntity) -> bool,
    ) -> Option<&'a UnifiedEntity> {
        let mut best: Option<&UnifiedEntity> = None;
        for entity in entities {
            if SegmentKeyLookup::key(entity) != Some(key) || !visible(entity) {
                continue;
            }
            if !newest {
                return Some(entity);
            }
            if best.is_none_or(|cur| entity.xmin >= cur.xmin) {
                best = Some(entity);
            }
        }
        best
    }
    pub fn visit_queue_dedup(
        &self,
        queue: &str,
        key: Option<&str>,
        now: u64,
        visit: &mut impl FnMut(&UnifiedEntity) -> bool,
    ) -> bool {
        let Some(index) = self.key_lookup.as_ref() else {
            return self.for_each_fast(|entity| {
                let Some((candidate_queue, candidate_key, expires)) =
                    SegmentKeyLookup::queue_dedup(entity)
                else {
                    return true;
                };
                if candidate_queue == queue
                    && key.map_or(expires <= now, |key| {
                        candidate_key == Some(key) && expires > now
                    })
                {
                    return visit(entity);
                }
                true
            });
        };
        let mut inspect = |id| {
            let Some(entity) = self.get(id) else {
                return true;
            };
            let Some((cq, ck, exp)) = SegmentKeyLookup::queue_dedup(entity) else {
                return true;
            };
            if cq == queue && key.map_or(exp <= now, |k| ck == Some(k) && exp > now) {
                visit(entity)
            } else {
                true
            }
        };
        let ok = match key {
            Some(k) => index
                .queue_candidates(queue, k)
                .iter()
                .copied()
                .all(&mut inspect),
            None => index.queue_expired(queue, now).all(&mut inspect),
        };
        ok && index.mutated_candidates().copied().all(inspect)
    }
    pub fn may_contain_exact_key(&self, key: &[u8]) -> bool {
        let raw = std::str::from_utf8(key)
            .ok()
            .and_then(|t| t.parse::<u64>().ok())
            .or_else(|| key.try_into().ok().map(u64::from_le_bytes));
        raw.is_none_or(|id| self.has_live_entity(EntityId::new(id)))
    }
    fn unindex_entity(&mut self, entity: &UnifiedEntity) {
        self.row_count.remove(entity);
        if let Some(index) = self.key_lookup.as_mut() {
            index.remove(entity);
        }
        if let Some(index) = self.graph_read_index.get_mut() {
            index.remove(entity);
            self.graph_read_index_bytes
                .store(index.memory_bytes(), Ordering::Relaxed);
        }
        if let SegmentKindIndex::Mixed(map) = &mut self.kind_index {
            if let Some(set) = map.get_mut(entity.kind.storage_type()) {
                set.remove(&entity.id);
            }
        }
        self.cross_ref_forward.remove(&entity.id);
    }
    fn remove_reverse_refs(&mut self, id: EntityId, refs: &[CrossRef]) {
        for cr in refs {
            if let Some(rev) = self.cross_ref_reverse.get_mut(&cr.target) {
                rev.retain(|(src, _)| *src != id);
            }
        }
    }
    pub fn get_references_to(&self, id: EntityId) -> Vec<(EntityId, RefType)> {
        self.cross_ref_reverse.get(&id).cloned().unwrap_or_default()
    }
    pub fn get_references_from(&self, id: EntityId) -> Vec<(EntityId, RefType)> {
        self.cross_ref_forward.get(&id).cloned().unwrap_or_default()
    }
    pub fn age_secs(&self) -> u64 {
        current_unix_secs().saturating_sub(self.created_at)
    }
    pub fn idle_secs(&self) -> u64 {
        current_unix_secs().saturating_sub(self.last_write_at)
    }
    pub fn flat_slice_for_contiguous_ids(&self, ids: &[EntityId]) -> Option<&[UnifiedEntity]> {
        if !self.use_flat || ids.is_empty() {
            return None;
        }
        let first = ids[0].raw();
        let start = self.flat_index(ids[0])?;
        let slice = self
            .flat_entities
            .get(start..start.checked_add(ids.len())?)?;
        if slice[0].id.raw() != first
            || slice[ids.len() - 1].id.raw() != first + ids.len() as u64 - 1
        {
            return None;
        }
        ids.iter()
            .zip(slice)
            .all(|(expected, stored)| stored.id == *expected)
            .then_some(slice)
    }
    pub fn bulk_insert(
        &mut self,
        entities: Vec<UnifiedEntity>,
    ) -> Result<Vec<EntityId>, SegmentError> {
        self.bulk_insert_inner(entities, false)
    }
    pub fn bulk_insert_preserving_sequence(
        &mut self,
        entities: Vec<UnifiedEntity>,
    ) -> Result<Vec<EntityId>, SegmentError> {
        self.bulk_insert_inner(entities, true)
    }
    fn bulk_insert_inner(
        &mut self,
        entities: Vec<UnifiedEntity>,
        preserve_sequence: bool,
    ) -> Result<Vec<EntityId>, SegmentError> {
        crate::bail_if!(!self.state.is_writable(), SegmentError::NotWritable);
        let n = entities.len();
        if n == 0 {
            return Ok(Vec::new());
        }
        let previous_len = self.live_entity_count();
        let has_deleted = !self.deleted.is_empty();
        self.mark_checkpoint_batch_dirty(&entities);
        self.index_unique_keys(&entities);
        self.index_kind_and_graph_batch(&entities);
        let now = current_unix_secs();
        let base_seq = if preserve_sequence {
            if let Some(max_seq) = entities.iter().map(|e| e.sequence_id).max() {
                self.advance_sequence_past(max_seq);
            }
            0
        } else {
            self.sequence.fetch_add(n as u64, Ordering::Relaxed)
        };
        let mut ids = Vec::with_capacity(n);
        let batch_first = entities[0].id.raw();
        if self.flat_entities.is_empty() && self.entities.is_empty() {
            self.init_flat(batch_first);
        }
        let mut zones = BatchZones::default();
        let mut batch_bytes = 0usize;
        let flat_plan = if !self.use_flat {
            self.entities.reserve(n);
            self.hash_scan_ids.reserve(n);
            FlatBatchPlan::PerEntityFallback
        } else if entities
            .windows(2)
            .all(|w| w[1].id.raw() == w[0].id.raw().wrapping_add(1))
        {
            self.plan_flat_range(batch_first, n, true)
        } else {
            FlatBatchPlan::PerEntityFallback
        };
        let direct_flat = !matches!(flat_plan, FlatBatchPlan::PerEntityFallback);
        let run_flat_offset = self.flat_entities.len();
        if direct_flat {
            self.reserve_flat_entities(n);
        }
        for (i, mut entity) in entities.into_iter().enumerate() {
            if !preserve_sequence {
                entity.sequence_id = base_seq + i as u64;
            }
            let id = entity.id;
            if has_deleted && self.deleted.contains_key(&id) {
                self.row_count.unavailable = true;
            }
            self.row_count.add(&entity);
            self.observe_entity_xid(&entity);
            if let Some(index) = self.key_lookup.as_mut() {
                index.insert(&entity);
            }
            ids.push(id);
            batch_bytes += entity_bytes(&entity);
            zones.record(&entity);
            if direct_flat
                || (self.use_flat
                    && self.flat_runs.is_empty()
                    && id.raw() == self.base_entity_id + self.flat_entities.len() as u64)
            {
                if !self.entities.is_empty() && self.entities.contains_key(&id) {
                    self.row_count.unavailable = true;
                }
                self.push_flat(entity);
                if !direct_flat {
                    self.flat_main_len = self.flat_entities.len();
                }
            } else {
                if self.flat_index(id).is_some() {
                    self.row_count.unavailable = true;
                }
                self.hash_scan_ids.push(id);
                self.entities.insert(id, entity);
            }
        }
        self.commit_flat_plan(flat_plan, batch_first, run_flat_offset, n);
        self.merge_batch_zones(zones);
        self.add_memory(batch_bytes);
        self.last_write_at = now;
        if self.live_entity_count() != previous_len + ids.len() {
            self.row_count.unavailable = true;
        }
        self.publish_count();
        Ok(ids)
    }
    pub fn force_delete(&mut self, id: EntityId) -> bool {
        self.invalidate_unique_key_lookup();
        if let Some(idx) = self.flat_index(id) {
            if self.tombstone_flat_entity_deferred(idx, id) {
                self.publish_count();
            }
            return true;
        }
        let deleted = self.remove_hashmap_entity_deferred(id);
        if deleted {
            self.publish_count();
        }
        deleted
    }
    pub(crate) fn has_deleted_rows(&self) -> bool {
        self.dead_resident_count > 0 || !self.deleted.is_empty()
    }
    #[cfg(test)]
    pub(crate) fn all_rows_flat(&self) -> bool {
        self.use_flat && self.entities.is_empty() && self.hash_scan_ids.is_empty()
    }
    pub(crate) fn many_rows_deleted(&self) -> bool {
        self.dead_resident_count >= 1_000
            && self.dead_resident_count >= self.resident_entity_count() / 4
    }
    fn flat_layout(&self, ids: &[EntityId]) -> Option<(usize, Vec<FlatIdRun>)> {
        let mut main_len = 0;
        let mut runs: Vec<FlatIdRun> = Vec::new();
        let mut offset = 0;
        for run in ids.chunk_by(|left, right| left.raw().checked_add(1) == Some(right.raw())) {
            if offset == 0 {
                main_len = run.len();
            } else {
                let twice = ids[offset - 1] == run[0];
                let only_rows = matches!(self.kind_index, SegmentKindIndex::Homogeneous("table"));
                if twice || !only_rows {
                    return None;
                }
                runs.push(FlatIdRun {
                    base_entity_id: run[0].raw(),
                    flat_offset: offset,
                    len: run.len(),
                });
            }
            offset += run.len();
        }
        runs.shrink_to_fit();
        (main_len > 0).then_some((main_len, runs))
    }
    fn store_flat(
        &mut self,
        mut rows: Vec<UnifiedEntity>,
        (main_len, runs): (usize, Vec<FlatIdRun>),
    ) {
        rows.sort_unstable_by_key(|entity| entity.id.raw());
        rows.shrink_to_fit();
        self.base_entity_id = rows[0].id.raw();
        self.flat_main_len = main_len;
        self.flat_tail_run_idx = runs.len().checked_sub(1);
        self.flat_runs = runs;
        self.use_flat = true;
        self.flat_headers = rows.iter().map(FlatRowHeader::from_entity).collect();
        self.flat_entities = rows;
        self.published_flat_len
            .store(self.flat_entities.len(), Ordering::Release);
    }
    pub(crate) fn move_rows_to_flat(&mut self) {
        if self.has_deleted_rows() {
            self.compact_dead_tombstones(false);
            return;
        }
        if self.entities.is_empty() {
            return;
        }
        let ids = sorted_ids(&self.flat_entities, &self.entities);
        if let Some(layout) = self.flat_layout(&ids) {
            self.layout += 1;
            self.hash_scan_ids = Vec::new();
            let mut rows = std::mem::take(&mut self.flat_entities);
            rows.reserve_exact(self.entities.len());
            rows.extend(std::mem::take(&mut self.entities).into_values());
            self.store_flat(rows, layout);
        }
    }
    pub fn compact_dead_tombstones(&mut self, clear_checkpoint_mutations: bool) {
        if clear_checkpoint_mutations || !self.track_checkpoint_mutations {
            self.forget_checkpoint_mutations();
        }
        if !self.has_deleted_rows() {
            self.flat_entities.shrink_to_fit();
            self.flat_headers.shrink_to_fit();
            self.entities.shrink_to_fit();
            self.hash_scan_ids.shrink_to_fit();
            self.deleted.shrink_to_fit();
            return;
        }
        self.layout += 1;
        let deleted = std::mem::take(&mut self.deleted);
        let mut live = std::mem::take(&mut self.flat_entities);
        live.retain(|e| !deleted.contains_key(&e.id));
        self.entities.retain(|id, _| !deleted.contains_key(id));
        drop(deleted);
        self.flat_headers = Vec::new();
        self.dead_entity_bytes = 0;
        self.dead_resident_count = 0;
        let mut ids = sorted_ids(&live, &self.entities);
        let total: usize = live
            .iter()
            .chain(self.entities.values())
            .map(entity_bytes)
            .sum();
        self.memory_bytes.store(total as u64, Ordering::Relaxed);
        self.hash_scan_ids = Vec::new();
        if let Some(layout) = self.flat_layout(&ids) {
            live.extend(std::mem::take(&mut self.entities).into_values());
            self.store_flat(live, layout);
        } else {
            self.init_flat(0);
            self.use_flat = false;
            self.published_flat_len.store(0, Ordering::Release);
            self.entities.reserve(live.len());
            self.entities.extend(live.into_iter().map(|e| (e.id, e)));
            self.entities.shrink_to_fit();
            ids.dedup();
            self.hash_scan_ids = ids;
        }
        self.invalidate_unique_key_lookup();
        self.invalidate_graph_read_index();
        if self.key_lookup.is_some() {
            let mut rebuilt = SegmentKeyLookup::default();
            self.for_each_fast(|e| {
                rebuilt.insert(e);
                true
            });
            self.key_lookup = Some(rebuilt);
        }
        let kind_index = {
            let mut all = self.resident_iter();
            match all.next() {
                None => SegmentKindIndex::Empty,
                Some(first) => {
                    let k0 = first.kind.storage_type();
                    if all.all(|e| e.kind.storage_type() == k0) {
                        SegmentKindIndex::Homogeneous(k0)
                    } else {
                        let mut map: HashMap<&'static str, HashSet<EntityId>> = HashMap::new();
                        for e in self.resident_iter() {
                            map.entry(e.kind.storage_type()).or_default().insert(e.id);
                        }
                        SegmentKindIndex::Mixed(map)
                    }
                }
            }
        };
        self.kind_index = kind_index;
        self.publish_count();
    }
    pub(crate) fn forget_checkpoint_mutations(&mut self) {
        self.checkpoint_mutations = VecDeque::new();
        self.checkpoint_latest_mutations = HashMap::new();
        self.checkpoint_mutation_floor = self.checkpoint_revision;
    }
    pub fn force_update_with_metadata(
        &mut self,
        entity: &UnifiedEntity,
        modified_columns: &[String],
        metadata: Option<&Metadata>,
    ) -> Result<(), SegmentError> {
        let _ = modified_columns;
        crate::bail_if!(
            !self.has_live_entity(entity.id),
            SegmentError::NotFound(entity.id)
        );
        if !self.sealed_col_zones.is_empty() {
            if let EntityData::Row(new) = &entity.data {
                let old = self.get(entity.id).and_then(|o| o.data.as_row());
                let changed: Vec<&str> = new
                    .iter_fields()
                    .filter(|(c, v)| {
                        self.sealed_col_zones.contains_key(*c)
                            && old.and_then(|o| o.get_field(c)) != Some(*v)
                    })
                    .map(|(c, _)| c)
                    .collect();
                for col in changed {
                    if let Some(z) = self.sealed_col_zones.remove(col) {
                        self.zone_payload_bytes =
                            self.zone_payload_bytes.saturating_sub(z.payload_bytes());
                    }
                }
            }
        }
        self.apply_update_with_metadata(entity, metadata)?;
        self.last_write_at = current_unix_secs();
        Ok(())
    }
}

impl UnifiedSegment for GrowingSegment {
    fn id(&self) -> SegmentId {
        self.id
    }
    fn state(&self) -> SegmentState {
        self.state
    }
    fn collection(&self) -> &str {
        &self.collection
    }
    fn stats(&self) -> SegmentStats {
        let mut stats = SegmentStats {
            entity_count: self.live_entity_count(),
            deleted_count: self.deleted.len(),
            memory_bytes: self.resident_bytes() as usize,
            ..Default::default()
        };
        for entity in self
            .resident_iter()
            .filter(|e| !self.deleted.contains_key(&e.id))
        {
            match &entity.kind {
                EntityKind::TableRow { .. }
                | EntityKind::TimeSeriesPoint(_)
                | EntityKind::QueueMessage { .. } => stats.row_count += 1,
                EntityKind::GraphNode(_) => stats.node_count += 1,
                EntityKind::GraphEdge(_) => stats.edge_count += 1,
                EntityKind::Vector { .. } => stats.vector_count += 1,
            }
            stats.cross_ref_count += entity.cross_refs().len();
        }
        stats
    }
    fn entity_count(&self) -> usize {
        self.live_entity_count()
    }
    fn contains(&self, id: EntityId) -> bool {
        self.has_live_entity(id)
    }
    fn get(&self, id: EntityId) -> Option<&UnifiedEntity> {
        if self.deleted.contains_key(&id) {
            return None;
        }
        if let Some(idx) = self.flat_index(id) {
            return Some(&self.flat_entities[idx]);
        }
        self.entities.get(&id)
    }
    fn get_mut(&mut self, id: EntityId) -> Option<&mut UnifiedEntity> {
        self.row_count.unavailable = true;
        self.publish_count();
        self.mark_checkpoint_entity_dirty(id);
        self.invalidate_unique_key_lookup();
        self.invalidate_graph_read_index();
        if self.deleted.contains_key(&id) || !self.state.is_writable() {
            return None;
        }
        if let Some(mut index) = self.key_lookup.take() {
            if let Some(entity) = self.get(id) {
                index.mark_mutated(entity);
            }
            self.key_lookup = Some(index);
        }
        self.graph_kind_mask = GraphEntityKind::Node.mask() | GraphEntityKind::Edge.mask();
        self.kinds_seen = EntityKinds::ANY;
        self.cross_ref_seen = true;
        if let Some(idx) = self.flat_index(id) {
            return self.flat_entities.get_mut(idx);
        }
        self.entities.get_mut(&id)
    }
    fn insert(&mut self, mut entity: UnifiedEntity) -> Result<EntityId, SegmentError> {
        crate::bail_if!(!self.state.is_writable(), SegmentError::NotWritable);
        let id = entity.id;
        let was_deleted = self.deleted.contains_key(&id);
        let flat_idx = self.flat_index(id);
        crate::bail_if!(
            !was_deleted && (flat_idx.is_some() || self.entities.contains_key(&id)),
            SegmentError::AlreadyExists(id)
        );
        if was_deleted {
            self.deleted.remove(&id);
            self.invalidate_unique_key_lookup();
            self.mark_checkpoint_entity_dirty(id);
        }
        entity.sequence_id = self.sequence.fetch_add(1, Ordering::SeqCst);
        if let Some(idx) = flat_idx {
            let old_size = entity_bytes(&self.flat_entities[idx]);
            self.dead_entity_bytes = self.dead_entity_bytes.saturating_sub(old_size as u64);
            self.dead_resident_count = self.dead_resident_count.saturating_sub(1);
            self.replace_entity_memory(old_size, entity_bytes(&entity));
            self.index_entity(&entity, false);
            self.update_col_zones_from_entity(&entity);
            self.flat_headers[idx] = FlatRowHeader::from_entity(&entity);
            self.flat_entities[idx] = entity;
        } else {
            self.add_memory(entity_bytes(&entity));
            let plan = self.plan_flat_range(id.raw(), 1, false);
            let append_flat = !matches!(plan, FlatBatchPlan::PerEntityFallback);
            self.index_entity(&entity, !append_flat);
            self.update_col_zones_from_entity(&entity);
            if append_flat {
                self.reserve_flat_entities(1);
                self.push_flat(entity);
                self.commit_flat_plan(plan, id.raw(), 0, 1);
            } else {
                self.entities.insert(id, entity);
            }
        }
        self.publish_count();
        self.last_write_at = current_unix_secs();
        Ok(id)
    }
    fn update(&mut self, entity: UnifiedEntity) -> Result<(), SegmentError> {
        crate::bail_if!(!self.state.is_writable(), SegmentError::NotWritable);
        self.apply_update_with_metadata(&entity, None)?;
        self.last_write_at = current_unix_secs();
        Ok(())
    }
    fn update_hot(
        &mut self,
        entity: UnifiedEntity,
        modified_columns: &[String],
    ) -> Result<(), SegmentError> {
        let _ = modified_columns;
        self.update(entity)
    }
    fn delete(&mut self, id: EntityId) -> Result<bool, SegmentError> {
        crate::bail_if!(!self.state.is_writable(), SegmentError::NotWritable);
        Ok(self.force_delete(id))
    }
    fn get_metadata(&self, id: EntityId) -> Option<Metadata> {
        self.has_live_entity(id).then(|| self.metadata.get_all(id))
    }
    fn set_metadata(&mut self, id: EntityId, metadata: Metadata) -> Result<(), SegmentError> {
        self.mark_checkpoint_entity_dirty(id);
        crate::bail_if!(!self.state.is_writable(), SegmentError::NotWritable);
        crate::bail_if!(!self.has_live_entity(id), SegmentError::NotFound(id));
        self.metadata.set_all(id, &metadata);
        self.publish_count();
        Ok(())
    }
    fn seal(&mut self) -> Result<(), SegmentError> {
        crate::bail_if!(
            self.state != SegmentState::Growing,
            SegmentError::InvalidState(self.state)
        );
        self.state = SegmentState::Sealing;
        self.rebuild_sealed_col_zones();
        self.state = SegmentState::Sealed;
        Ok(())
    }
    fn should_seal(&self, config: &SegmentConfig) -> bool {
        self.live_entity_count() >= config.max_entities
            || self.memory_bytes.load(Ordering::Relaxed) as usize >= config.max_bytes
            || self.age_secs() >= config.max_age_secs
    }
    fn iter(&self) -> Box<dyn Iterator<Item = &UnifiedEntity> + '_> {
        self.note_full_walk();
        let base: Box<dyn Iterator<Item = &UnifiedEntity>> = if self.use_flat {
            Box::new(self.flat_entities.iter().chain(self.entities.values()))
        } else {
            Box::new(self.entities.values())
        };
        if self.deleted.is_empty() {
            base
        } else {
            Box::new(base.filter(|e| !self.deleted.contains_key(&e.id)))
        }
    }
    fn iter_kind(&self, kind_filter: &str) -> Box<dyn Iterator<Item = &UnifiedEntity> + '_> {
        match &self.kind_index {
            SegmentKindIndex::Empty => {
                self.note_full_walk();
                Box::new(std::iter::empty())
            }
            SegmentKindIndex::Homogeneous(kind) if *kind != kind_filter => {
                self.note_full_walk();
                Box::new(std::iter::empty())
            }
            SegmentKindIndex::Homogeneous(_) => self.iter(),
            SegmentKindIndex::Mixed(map) => {
                let ids = map.get(kind_filter);
                Box::new(
                    self.iter()
                        .filter(move |e| ids.is_some_and(|s| s.contains(&e.id))),
                )
            }
        }
    }
    fn filter_metadata(&self, filters: &[(String, MetadataFilter)]) -> Vec<EntityId> {
        self.iter()
            .filter(|e| self.metadata.get_all(e.id).matches_all(filters))
            .map(|e| e.id)
            .collect()
    }
}

fn build_minmax_multi_intervals(
    entries: &[(CanonicalKey, &Value)],
    max_intervals: usize,
) -> Vec<ColZone> {
    if entries.is_empty() {
        return Vec::new();
    }
    let zone = |s: usize, e: usize| {
        let (min, max) = (entries[s].1.clone(), entries[e - 1].1.clone());
        ColZone {
            min_key: value_to_canonical_key(&min),
            max_key: value_to_canonical_key(&max),
            min,
            max,
        }
    };
    if entries.len() == 1 || max_intervals <= 1 {
        return vec![zone(0, entries.len())];
    }
    let mut splits = if entries.len() <= max_intervals {
        (1..entries.len()).collect::<Vec<_>>()
    } else {
        let target = max_intervals - 1;
        let mut gaps: Vec<_> = (1..entries.len())
            .filter_map(|idx| {
                let score = match (&entries[idx - 1].0, &entries[idx].0) {
                    (CanonicalKey::Signed(fl, l), CanonicalKey::Signed(fr, r)) if fl == fr => {
                        Some(r.saturating_sub(*l) as f64)
                    }
                    (CanonicalKey::Unsigned(fl, l), CanonicalKey::Unsigned(fr, r)) if fl == fr => {
                        Some(r.saturating_sub(*l) as f64)
                    }
                    (CanonicalKey::Float(l), CanonicalKey::Float(r)) => {
                        Some((f64::from_bits(*r) - f64::from_bits(*l)).abs())
                    }
                    _ => None,
                };
                score.filter(|&s| s > 0.0).map(|s| (s, idx))
            })
            .collect();
        gaps.sort_by(|l, r| {
            r.0.partial_cmp(&l.0)
                .unwrap_or(CmpOrd::Equal)
                .then_with(|| l.1.cmp(&r.1))
        });
        let mut selected: Vec<_> = gaps.into_iter().take(target).map(|(_, i)| i).collect();
        for bucket in 1..max_intervals {
            if selected.len() >= target {
                break;
            }
            let idx = bucket * entries.len() / max_intervals;
            if idx > 0 && idx < entries.len() && !selected.contains(&idx) {
                selected.push(idx);
            }
        }
        selected.sort_unstable();
        selected.dedup();
        selected
    };
    splits.push(entries.len());
    let mut out = Vec::with_capacity(splits.len());
    let mut start = 0usize;
    for end in splits {
        if end > start {
            out.push(zone(start, end));
            start = end;
        }
    }
    out
}

impl UnifiedSegment for Arc<RwLock<GrowingSegment>> {
    fn id(&self) -> SegmentId {
        self.read().id()
    }
    fn state(&self) -> SegmentState {
        self.read().state()
    }
    fn collection(&self) -> &str {
        "unknown"
    }
    fn stats(&self) -> SegmentStats {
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::entity::RowData;
    use crate::storage::metadata::MetadataValue;
    use std::collections::BTreeSet;
    fn eid(id: u64) -> EntityId {
        EntityId::new(id)
    }
    fn kseg() -> GrowingSegment {
        GrowingSegment::new(1, "keys")
    }
    fn tseg() -> GrowingSegment {
        GrowingSegment::new(1, "test")
    }
    fn named_row(id: u64, table: &str, cols: &[(&str, Value)]) -> UnifiedEntity {
        let (names, vals): (Vec<String>, Vec<Value>) =
            cols.iter().map(|(k, v)| ((*k).into(), v.clone())).unzip();
        UnifiedEntity::new(
            eid(id),
            EntityKind::TableRow {
                table: table.into(),
                row_id: id,
            },
            EntityData::Row(RowData::with_names(vals, names)),
        )
    }
    fn krow(id: u64, key: &str, xmin: u64, xmax: u64) -> UnifiedEntity {
        let mut e = named_row(
            id,
            "keys",
            &[
                ("key", Value::text(key)),
                ("value", Value::Integer(id as i64)),
            ],
        );
        e.set_xmin(xmin);
        e.set_xmax(xmax);
        e
    }
    fn kprobe(seg: &GrowingSegment, key: &str) -> Option<u64> {
        seg.find_key_entity(key, true, &mut |_| true)
            .map(|e| e.id.raw())
    }
    fn cp_set(seg: &GrowingSegment, rev: u64) -> BTreeSet<EntityId> {
        seg.checkpoint_mutations_since(rev)
            .unwrap()
            .into_iter()
            .collect()
    }
    fn fupd(seg: &mut GrowingSegment, e: &UnifiedEntity, cols: &[&str]) {
        let cols: Vec<String> = cols.iter().map(|c| (*c).into()).collect();
        seg.force_update_with_metadata(e, &cols, None).unwrap();
    }
    fn ubytes(seg: &GrowingSegment) -> u64 {
        seg.unique_key_lookup_bytes.load(Ordering::Relaxed)
    }
    fn trow(id: u64, table: &str, v: Value) -> UnifiedEntity {
        UnifiedEntity::table_row(eid(id), table, id, vec![v])
    }
    fn vec_e(id: u64, col: &str, v: Vec<f32>) -> UnifiedEntity {
        UnifiedEntity::vector(eid(id), col, v)
    }
    fn can_skip_int(seg: &GrowingSegment, col: &str, v: i64) -> bool {
        seg.can_skip_zone_preds(&[(col, ZoneColPred::Eq(&Value::Integer(v)))])
    }
    #[test]
    fn bulk_checkpoint_journal_preserves_prior_changes_and_ignores_rejected_batches() {
        let mut seg = kseg();
        seg.insert(krow(1, "one", 1, 0)).unwrap();
        seg.bulk_insert(vec![krow(2, "two", 1, 0), krow(3, "three", 1, 0)])
            .unwrap();
        assert_eq!(
            seg.checkpoint_mutations_since(0),
            Some(vec![eid(1), eid(2), eid(3)])
        );
        let rev = seg.checkpoint_revision();
        seg.bulk_insert(Vec::new()).unwrap();
        assert_eq!(seg.checkpoint_revision(), rev);
        seg.seal().unwrap();
        assert!(matches!(
            seg.bulk_insert(vec![krow(4, "four", 1, 0)]),
            Err(SegmentError::NotWritable)
        ));
        assert_eq!(
            (
                seg.checkpoint_revision(),
                seg.checkpoint_mutations_since(rev)
            ),
            (rev, Some(vec![]))
        );
    }
    #[test]
    fn checkpoint_journal_retains_bounded_row_versions_through_repeated_updates_and_gc() {
        const ROWS: u64 = 1700;
        let mut seg = kseg();
        for id in 1..=ROWS {
            seg.insert(krow(id, "export", 1, 0)).unwrap();
        }
        let baseline = seg.checkpoint_revision();
        for id in 1..=ROWS {
            let del = ROWS + id;
            seg.update(krow(id, "export", 1, 2)).unwrap();
            seg.insert(krow(del, "export", 2, 0)).unwrap();
            seg.update(krow(del, "export", 2, 3)).unwrap();
            seg.insert(krow(2 * ROWS + id, "export", 3, 0)).unwrap();
            assert_eq!(seg.delete_batch(&[eid(id), eid(del)]).unwrap().len(), 2);
        }
        assert_eq!(cp_set(&seg, baseline), (1..=3 * ROWS).map(eid).collect());
    }
    #[test]
    fn b129_checkpoint_bound_rejects_incomplete_history() {
        const MAX: usize = CHECKPOINT_MUTATIONS_MAX;
        let mut seg = GrowingSegment::new(1, "rows");
        for _ in 0..2 * MAX {
            seg.mark_checkpoint_entity_dirty(eid(1));
        }
        assert_eq!(seg.checkpoint_row_bound(0), Some(1));
        let prev = seg.checkpoint_revision();
        assert_eq!(seg.checkpoint_row_bound(prev), Some(0));
        assert_eq!(seg.checkpoint_row_bound(prev + 1), None);
        for id in 2..=MAX as u64 {
            seg.mark_checkpoint_entity_dirty(eid(id));
        }
        assert_eq!(seg.checkpoint_row_bound(0), Some(MAX));
        seg.mark_checkpoint_entity_dirty(eid(MAX as u64 + 1));
        assert_eq!(seg.checkpoint_row_bound(0), None);
        assert_eq!(seg.checkpoint_row_bound(prev), Some(MAX));
        seg.set_track_checkpoint_mutations(false);
        assert_eq!(seg.checkpoint_row_bound(prev), None);
    }
    #[test]
    fn checkpoint_journal_preserves_cold_changes_during_hot_row_churn() {
        let mut seg = kseg();
        seg.insert(krow(1, "cold", 1, 0)).unwrap();
        seg.insert(krow(2, "hot", 1, 0)).unwrap();
        for xid in 2..=(5 * CHECKPOINT_MUTATIONS_MAX) as u64 {
            seg.update(krow(2, "hot", xid, 0)).unwrap();
        }
        assert_eq!(cp_set(&seg, 0), [eid(1), eid(2)].into_iter().collect());
        assert!(seg.checkpoint_tracking_bytes() <= 1024 * 1024);
    }
    #[test]
    fn checkpoint_journal_complete_suffix_matches_uncompressed_mutation_history() {
        const MAX: usize = CHECKPOINT_MUTATIONS_MAX;
        let mut seg = kseg();
        let mut history = Vec::new();
        let mut seed = 0x7b3d_5961_a902_4c85_u64;
        for n in 0..3 * MAX {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            let raw = if n < MAX + 17 {
                n as u64 + 1
            } else {
                seed % (MAX as u64 + 17) + 1
            };
            let id = eid(raw);
            seg.mark_checkpoint_entity_dirty(id);
            history.push(id);
        }
        let now = seg.checkpoint_revision();
        assert!(seg.checkpoint_mutations_since(0).is_none());
        let mut complete = 0;
        for base in [0, 1, now / 3, now / 2, now - 2048, now - 128, now] {
            if let Some(ids) = seg.checkpoint_mutations_since(base) {
                let actual: BTreeSet<_> = ids.into_iter().collect();
                let exp: BTreeSet<_> = history[base as usize..].iter().copied().collect();
                assert_eq!(actual, exp);
                assert!(seg.checkpoint_row_bound(base).unwrap() >= actual.len());
                complete += 1;
            }
        }
        assert!(complete >= 3);
        assert!(seg.checkpoint_mutations_since(now + 1).is_none());
        assert!(seg.checkpoint_tracking_bytes() <= MAX * 96);
    }
    #[test]
    fn bulk_checkpoint_journal_exhaustion_keeps_a_bounded_complete_suffix() {
        const MAX: usize = CHECKPOINT_MUTATIONS_MAX;
        let mut seg = kseg();
        let rows: Vec<_> = (1..=MAX as u64 + 1)
            .map(|id| krow(id, "key", 1, 0))
            .collect();
        seg.bulk_insert(rows).unwrap();
        assert!(seg.checkpoint_mutations_since(0).is_none());
        assert_eq!(seg.checkpoint_mutations_since(1).unwrap().len(), MAX);
        let rev = seg.checkpoint_revision();
        let id = eid(MAX as u64 + 2);
        seg.bulk_insert(vec![krow(id.raw(), "next", 1, 0)]).unwrap();
        assert_eq!(seg.checkpoint_mutations_since(rev), Some(vec![id]));
        assert_eq!(seg.checkpoint_mutations.len(), MAX);
    }
    fn dedup_row(id: u64, queue: &str, key: &str, expires: u64) -> UnifiedEntity {
        let mut e = named_row(
            id,
            "keys",
            &[
                ("kind", Value::text("queue_push_dedup")),
                ("queue", Value::text(queue)),
                ("dedup_key", Value::text(key)),
                ("expires_at_ns", Value::UnsignedInteger(expires)),
            ],
        );
        e.set_xmin(1);
        e
    }
    #[test]
    fn queue_dedup_candidates_exclude_unrelated_history_and_track_mutations() {
        let mut seg = GrowingSegment::new(1, "meta");
        let rows: Vec<_> = (1..=4096)
            .map(|id| dedup_row(id, "other", "same", 1))
            .collect();
        seg.bulk_insert(rows).unwrap();
        seg.insert(dedup_row(5000, "wanted", "same", 100)).unwrap();
        seg.insert(dedup_row(5001, "wanted", "old", 50)).unwrap();
        let cands = |seg: &GrowingSegment, key, now| {
            let mut ids = Vec::new();
            seg.visit_queue_dedup("wanted", key, now, &mut |e| {
                ids.push(e.id.raw());
                true
            });
            ids.sort_unstable();
            ids
        };
        assert_eq!(cands(&seg, Some("same"), 50), vec![5000]);
        assert!(cands(&seg, Some("absent"), 50).is_empty());
        assert_eq!(cands(&seg, None, 50), vec![5001]);
        seg.update(dedup_row(5000, "wanted", "changed", 40))
            .unwrap();
        assert!(cands(&seg, Some("same"), 50).is_empty());
        assert_eq!(cands(&seg, None, 50), vec![5000, 5001]);
        *seg.get_mut(eid(5000)).unwrap() = dedup_row(5000, "wanted", "raw", 200);
        assert_eq!(cands(&seg, Some("raw"), 100), vec![5000]);
        assert_eq!(cands(&seg, None, 100), vec![5001]);
        seg.force_delete(eid(5001));
        assert!(cands(&seg, None, 100).is_empty());
    }
    #[test]
    fn key_lookup_visits_only_requested_key_versions() {
        let mut seg = kseg();
        let rows: Vec<_> = (1..=4096)
            .map(|id| krow(id, &format!("other-{id}"), 1, 0))
            .collect();
        seg.bulk_insert(rows).unwrap();
        seg.insert(krow(5000, "wanted", 2, 8)).unwrap();
        seg.insert(krow(5001, "wanted", 8, 0)).unwrap();
        let mut visits = 0;
        let res = seg.find_key_entity("wanted", true, &mut |e| {
            visits += 1;
            e.xmin < 8
        });
        assert_eq!((res.map(|e| e.id), visits), (Some(eid(5000)), 2));
        assert_eq!(kprobe(&seg, "wanted"), Some(5001));
        let mut misses = 0;
        let miss = seg.find_key_entity("absent", true, &mut |_| {
            misses += 1;
            true
        });
        assert!((miss.is_none(), misses) == (true, 0));
        let mut collision = SegmentKeyLookup::default();
        collision.insert(&krow(1, "wanted", 1, 0));
        assert!(seg
            .find_key_candidate(&collision, "wanted", true, &mut |_| true)
            .is_none());
    }
    #[test]
    fn raw_mutation_does_not_disable_unrelated_key_candidates() {
        let mut seg = kseg();
        let rows: Vec<_> = (1..=4096)
            .map(|id| krow(id, &format!("key-{id}"), 1, 0))
            .collect();
        seg.bulk_insert(rows).unwrap();
        for _ in 0..3 {
            *seg.get_mut(eid(1)).unwrap() = krow(1, "renamed", 2, 0);
        }
        let idx = seg.key_lookup.as_ref().unwrap();
        assert_eq!(idx.candidates("key-4096"), &[eid(4096)]);
        assert_eq!(idx.mutated_candidates().count(), 1);
        assert!(idx.candidates("key-1").is_empty());
        assert_eq!(
            (kprobe(&seg, "renamed"), kprobe(&seg, "key-4096")),
            (Some(1), Some(4096))
        );
        seg.delete(eid(1)).unwrap();
        let mut_cnt = seg
            .key_lookup
            .as_ref()
            .unwrap()
            .mutated_candidates()
            .count();
        assert_eq!((mut_cnt, kprobe(&seg, "renamed")), (0, None));
    }
    #[test]
    fn key_lookup_tracks_mutations_sealing_and_adoption() {
        let mut seg = kseg();
        seg.bulk_insert(vec![krow(1, "flat", 1, 0)]).unwrap();
        seg.insert(krow(3, "hash", 1, 0)).unwrap();
        seg.bulk_insert(vec![krow(5, "gap", 1, 0)]).unwrap();
        assert!(seg.key_lookup.as_ref().unwrap().memory_bytes() > 0);
        assert_eq!(kprobe(&seg, "gap"), Some(5));
        seg.update(krow(3, "renamed", 2, 0)).unwrap();
        assert!(seg.key_lookup.is_some());
        assert_eq!(
            (kprobe(&seg, "hash"), kprobe(&seg, "renamed")),
            (None, Some(3))
        );
        *seg.get_mut(eid(3)).unwrap() = krow(3, "raw", 3, 0);
        assert!(seg.key_lookup.is_some());
        assert_eq!(
            (kprobe(&seg, "renamed"), kprobe(&seg, "raw")),
            (None, Some(3))
        );
        seg.seal().unwrap();
        fupd(&mut seg, &krow(5, "sealed", 4, 0), &["key"]);
        assert_eq!(
            (kprobe(&seg, "gap"), kprobe(&seg, "sealed")),
            (None, Some(5))
        );
        assert!(seg.force_delete(eid(1)) && seg.force_delete(eid(3)));
        assert_eq!((kprobe(&seg, "flat"), kprobe(&seg, "raw")), (None, None));
        let mut adopted = GrowingSegment::new(2, "keys");
        seg.for_each_fast(|e| {
            adopted.adopt_entity(e.clone(), None);
            true
        });
        assert_eq!(kprobe(&adopted, "sealed"), Some(5));
        assert!(adopted.evict_entity(eid(5)));
        assert_eq!(kprobe(&adopted, "sealed"), None);
    }
    fn pruning_node(id: u64) -> UnifiedEntity {
        UnifiedEntity::graph_node(eid(id), "mixed", "person", Default::default())
    }
    fn pruning_edge(id: u64) -> UnifiedEntity {
        UnifiedEntity::graph_edge(eid(id), "mixed", "a", "b", 1.0, Default::default())
    }
    #[test]
    fn graph_presence_covers_bulk_gaps_inserts_and_adoption() {
        let (node, edge) = (GraphEntityKind::Node, GraphEntityKind::Edge);
        let mut seg = GrowingSegment::new(1, "mixed");
        assert!(!seg.may_contain_graph_kind(node) && !seg.may_contain_graph_kind(edge));
        seg.bulk_insert(vec![
            vec_e(1, "mixed", vec![]),
            pruning_node(2),
            pruning_edge(4),
        ])
        .unwrap();
        assert!(seg.may_contain_graph_kind(node) && seg.may_contain_graph_kind(edge));
        seg.seal().unwrap();
        assert!(seg.force_delete(eid(2)) && seg.force_delete(eid(4)));
        assert!(seg.may_contain_graph_kind(node));
        let mut rebuilt = GrowingSegment::new(2, "mixed");
        for item in seg.iter() {
            rebuilt.adopt_entity(item.clone(), None);
        }
        assert!(!rebuilt.may_contain_graph_kind(node) && !rebuilt.may_contain_graph_kind(edge));
        rebuilt.adopt_entity(pruning_node(5), None);
        assert!(rebuilt.may_contain_graph_kind(node));
        rebuilt.insert(pruning_edge(6)).unwrap();
        assert!(rebuilt.may_contain_graph_kind(edge));
    }
    #[test]
    fn graph_presence_covers_replacement_and_unrestricted_mutation() {
        let (node, edge) = (GraphEntityKind::Node, GraphEntityKind::Edge);
        for flat in [false, true] {
            for op in 0..4 {
                let mut seg = GrowingSegment::new(1, "mixed");
                let v = vec_e(1, "mixed", vec![]);
                if flat {
                    seg.bulk_insert(vec![v]).unwrap();
                } else {
                    seg.insert(v).unwrap();
                }
                match op {
                    0 => seg.update(pruning_node(1)).unwrap(),
                    1 => seg.update_hot(pruning_node(1), &[]).unwrap(),
                    2 => {
                        seg.seal().unwrap();
                        fupd(&mut seg, &pruning_node(1), &[]);
                    }
                    _ => *seg.get_mut(eid(1)).unwrap() = pruning_node(1),
                }
                assert!(seg.may_contain_graph_kind(node));
                assert!(matches!(
                    seg.get(eid(1)).unwrap().kind,
                    EntityKind::GraphNode(_)
                ));
                if op == 3 {
                    assert!(seg.may_contain_graph_kind(edge));
                }
                fupd(&mut seg, &pruning_edge(1), &[]);
                assert!(seg.may_contain_graph_kind(edge) && seg.may_contain_graph_kind(node));
            }
        }
    }
    fn pk_row(id: u64, key: Value) -> UnifiedEntity {
        named_row(
            id,
            "keys",
            &[("payload", Value::text("payload")), ("primary", key)],
        )
    }
    fn pk(id: u64, v: i64) -> UnifiedEntity {
        pk_row(id, Value::Integer(v))
    }
    fn pk_probe(seg: &GrowingSegment, key: Value, exclude: Option<u64>) -> Option<u64> {
        seg.find_unique_key_conflict(
            &[vec!["primary".into()]],
            0,
            &[format!("{key:?}")],
            exclude.map(eid),
            &|_| true,
        )
        .map(|id| id.raw())
    }
    fn pk_int(seg: &GrowingSegment, v: i64) -> Option<u64> {
        pk_probe(seg, Value::Integer(v), None)
    }
    #[test]
    fn unique_key_lookup_follows_segment_mutations_and_sealing() {
        let mut seg = kseg();
        seg.bulk_insert(vec![pk(1, 10)]).unwrap();
        let payload_bytes = seg.memory_bytes();
        assert_eq!(pk_int(&seg, 10), Some(1));
        assert!(seg.memory_bytes() > payload_bytes);
        seg.insert(pk(3, 30)).unwrap();
        seg.bulk_insert(vec![pk(4, 40)]).unwrap();
        assert_eq!((pk_int(&seg, 40), pk_int(&seg, 30)), (Some(4), Some(3)));
        seg.update_hot(pk(1, 11), &["primary".into()]).unwrap();
        assert_eq!(ubytes(&seg), 0);
        assert_eq!((pk_int(&seg, 10), pk_int(&seg, 11)), (None, Some(1)));
        seg.delete_batch(&[eid(1), eid(3)]).unwrap();
        assert_eq!((pk_int(&seg, 11), pk_int(&seg, 30)), (None, None));
        seg.seal().unwrap();
        assert_eq!(pk_int(&seg, 40), Some(4));
        fupd(&mut seg, &pk(4, 41), &["primary"]);
        assert_eq!((pk_int(&seg, 40), pk_int(&seg, 41)), (None, Some(4)));
        assert!(seg.force_delete(eid(4)));
        assert_eq!(pk_int(&seg, 41), None);
    }
    #[test]
    fn unique_key_lookup_survives_mvcc_xmax_update() {
        let mut seg = kseg();
        seg.bulk_insert(vec![pk(1, 10), pk(2, 20)]).unwrap();
        assert_eq!(pk_int(&seg, 10), Some(1));
        let bytes = ubytes(&seg);
        assert!(bytes > 0);
        let mut retired = pk(1, 10);
        retired.xmax = 42;
        seg.update_hot(retired, &[]).unwrap();
        assert_eq!(ubytes(&seg), bytes);
        let sig = [format!("{:?}", Value::Integer(10))];
        let defs = [vec!["primary".into()]];
        assert_eq!(
            seg.find_unique_key_conflict(&defs, 0, &sig, None, &|e| e.xmax == 0),
            None
        );
    }
    #[test]
    fn unique_lookup_retains_all_current_definitions_and_rechecks_candidates() {
        let mut seg = kseg();
        seg.bulk_insert(vec![pk(1, 10), pk(2, 20)]).unwrap();
        let defs = vec![
            vec!["primary".into()],
            vec!["payload".into()],
            vec!["primary".into(), "payload".into()],
        ];
        let pay = format!("{:?}", Value::text("payload"));
        let sig = |v: i64| format!("{:?}", Value::Integer(v));
        let hit = seg.find_unique_key_conflict(&defs, 1, std::slice::from_ref(&pay), None, &|e| {
            e.id != eid(1)
        });
        assert_eq!((hit, seg.unique_key_lookup.read().len()), (Some(eid(2)), 3));
        seg.insert(pk(3, 30)).unwrap();
        let hit = seg.find_unique_key_conflict(&defs, 2, &[sig(30), pay.clone()], None, &|_| true);
        assert_eq!(hit, Some(eid(3)));
        let bytes = ubytes(&seg);
        let hit = seg.find_unique_key_conflict(&defs, 0, &[sig(20)], None, &|_| true);
        assert_eq!(
            (hit, seg.unique_key_lookup.read().len(), ubytes(&seg)),
            (Some(eid(2)), 3, bytes)
        );
        let one = [vec!["payload".into()]];
        let hit = seg.find_unique_key_conflict(&one, 0, &[pay], None, &|_| true);
        assert_eq!((hit, seg.unique_key_lookup.read().len()), (Some(eid(1)), 1));
        assert!(ubytes(&seg) < bytes);
    }
    #[test]
    fn unique_key_lookup_preserves_signature_semantics_and_exclusion() {
        let mut seg = kseg();
        let vals = [
            Value::Float(f64::NAN),
            Value::Float(-0.0),
            Value::Float(0.0),
            Value::Integer(1),
            Value::UnsignedInteger(1),
            Value::text("1"),
        ];
        for (i, val) in vals.iter().enumerate() {
            let id = i as u64 + 1;
            seg.insert(pk_row(id, val.clone())).unwrap();
            assert_eq!(pk_probe(&seg, val.clone(), None), Some(id));
            assert_eq!(pk_probe(&seg, val.clone(), Some(id)), None);
        }
        seg.insert(pk(20, 1)).unwrap();
        assert_eq!(pk_probe(&seg, Value::Integer(1), Some(4)), Some(20));
        seg.entities.insert(eid(4), pk(4, 99));
        assert_eq!(pk_probe(&seg, Value::Integer(1), Some(20)), None);
        *seg.get_mut(eid(4)).unwrap() = pk(4, 100);
        assert_eq!(pk_int(&seg, 100), Some(4));
    }
    #[test]
    fn test_growing_segment_basic() {
        let mut seg = tseg();
        let id = seg.insert(trow(1, "users", Value::text("Alice"))).unwrap();
        assert!(id == eid(1) && seg.contains(id));
        let stats = seg.stats();
        assert_eq!((stats.entity_count, stats.row_count), (1, 1));
    }
    #[test]
    fn test_segment_metadata() {
        let mut seg = tseg();
        seg.insert(trow(1, "users", Value::text("Alice"))).unwrap();
        let mut meta = Metadata::new();
        meta.set("role", MetadataValue::String("admin".into()));
        meta.set("level", MetadataValue::Int(5));
        seg.set_metadata(eid(1), meta).unwrap();
        let role = seg.get_metadata(eid(1)).unwrap().get("role").cloned();
        assert_eq!(role, Some(MetadataValue::String("admin".into())));
    }
    #[test]
    fn test_segment_seal() {
        let mut seg = tseg();
        seg.insert(vec_e(1, "embeddings", vec![0.1, 0.2, 0.3]))
            .unwrap();
        assert!(seg.state().is_writable());
        seg.seal().unwrap();
        assert_eq!(seg.state(), SegmentState::Sealed);
        assert!(seg
            .insert(vec_e(2, "embeddings", vec![0.4, 0.5, 0.6]))
            .is_err());
    }
    #[test]
    fn test_should_seal() {
        let mut seg = tseg();
        let cfg = SegmentConfig {
            max_entities: 2,
            ..Default::default()
        };
        assert!(!seg.should_seal(&cfg));
        seg.insert(vec_e(1, "v", vec![0.1])).unwrap();
        assert!(!seg.should_seal(&cfg));
        seg.insert(vec_e(2, "v", vec![0.2])).unwrap();
        assert!(seg.should_seal(&cfg));
    }
    #[test]
    fn test_cross_references() {
        let mut seg = tseg();
        let mut e1 = trow(1, "hosts", Value::text("192.168.1.1"));
        e1.add_cross_ref(CrossRef::new(eid(1), eid(2), "nodes", RefType::RowToNode));
        seg.insert(e1).unwrap();
        assert_eq!(
            seg.get_references_from(eid(1)),
            [(eid(2), RefType::RowToNode)]
        );
        assert_eq!(
            seg.get_references_to(eid(2)),
            [(eid(1), RefType::RowToNode)]
        );
    }
    #[test]
    fn test_zone_predicate_uses_canonical_fallback_for_email_values() {
        let mut zone = ColZone::new(Value::Email("bravo@example.com".into()));
        zone.update(&Value::Email("delta@example.com".into()));
        assert!(ZoneColPred::Eq(&Value::Email("alpha@example.com".into())).can_skip(&zone));
        assert!(!ZoneColPred::Eq(&Value::Email("charlie@example.com".into())).can_skip(&zone));
    }
    #[test]
    fn sealed_zone_includes_individual_inserts_after_bulk_load() {
        let mut seg = kseg();
        seg.bulk_insert(vec![krow(1, "one", 1, 0), krow(2, "two", 1, 0)])
            .unwrap();
        seg.insert(krow(9, "nine", 1, 0)).unwrap();
        seg.seal().unwrap();
        assert!(!can_skip_int(&seg, "value", 9));
    }
    #[test]
    fn test_sealed_multi_zone_prunes_numeric_gap_outlier() {
        let mut seg = tseg();
        for (id, age) in [(1, 1), (2, 2), (3, 3), (4, 1000)] {
            seg.insert(named_row(id, "users", &[("age", Value::Integer(age))]))
                .unwrap();
        }
        seg.seal().unwrap();
        assert!(can_skip_int(&seg, "age", 500) && !can_skip_int(&seg, "age", 1000));
        let bytes = seg.zone_payload_bytes;
        let mut row = seg.get(eid(2)).unwrap().clone();
        row.set_xmax(7);
        fupd(&mut seg, &row, &[]);
        assert!(can_skip_int(&seg, "age", 500) && seg.zone_payload_bytes == bytes);
        let vals = vec![Value::Integer(500)];
        row.data = EntityData::Row(RowData::with_names(vals, vec!["age".into()]));
        fupd(&mut seg, &row, &[]);
        assert!(!can_skip_int(&seg, "age", 500) && can_skip_int(&seg, "age", 1001));
        assert!(seg.force_delete(eid(2)));
        assert!(seg.force_update_with_metadata(&row, &[], None).is_err());
    }
    #[test]
    fn reinsert_same_entity_id_after_delete_clears_tombstone_in_hashmap_and_flat_modes() {
        let state = |s: &GrowingSegment, id| (s.entity_count(), s.get(eid(id)).is_some());
        let dup_err = |s: &mut GrowingSegment, r: UnifiedEntity, id| matches!(s.insert(r), Err(SegmentError::AlreadyExists(e)) if e == eid(id));
        let mut hm = GrowingSegment::new(1, "events");
        hm.insert(krow(100, "v1", 1, 0)).unwrap();
        assert!(hm.entity_count() == 1 && hm.delete(eid(100)).unwrap());
        assert_eq!(state(&hm, 100), (0, false));
        hm.insert(krow(100, "v2", 2, 0)).unwrap();
        assert_eq!(state(&hm, 100), (1, true));
        assert!(dup_err(&mut hm, krow(100, "dup", 3, 0), 100));
        assert!(hm.delete(eid(100)).unwrap());
        hm.insert(krow(100, "v3", 4, 0)).unwrap();
        assert_eq!(state(&hm, 100), (1, true));
        let mut flat = GrowingSegment::new(2, "events");
        let init = vec![
            krow(50, "a", 1, 0),
            krow(51, "b", 2, 0),
            krow(52, "c", 3, 0),
        ];
        flat.bulk_insert(init).unwrap();
        assert_eq!(flat.entity_count(), 3);
        assert_eq!(flat.delete_batch(&[eid(51)]).unwrap(), [eid(51)]);
        assert_eq!(state(&flat, 51), (2, false));
        flat.insert(krow(51, "b_restored", 2, 0)).unwrap();
        assert_eq!(state(&flat, 51), (3, true));
        let mut scanned = 0usize;
        flat.for_each_fast(|_| {
            scanned += 1;
            true
        });
        assert_eq!(scanned, 3);
        assert!(dup_err(&mut flat, krow(51, "dup", 2, 0), 51));
    }
    #[test]
    fn flat_soa_headers_stay_in_lockstep_and_filter_in_l2_chunks() {
        let sz = std::mem::size_of::<FlatRowHeader>();
        assert_eq!((sz, SOA_L2_CHUNK_ROWS * sz), (32, 64 * 1024));
        let mut seg = GrowingSegment::new(7, "orders");
        let rows: Vec<_> = (1..=64u64)
            .map(|id| {
                let mut e = trow(id, "orders", Value::Integer(id as i64));
                e.xmin = id;
                e
            })
            .collect();
        seg.bulk_insert(rows).unwrap();
        assert_eq!(seg.flat_headers().len(), 64);
        for id in (2..=64u64).step_by(2) {
            assert!(seg.set_xmax_in_place_no_clone(eid(id), 100, None, false));
        }
        let mut live_ids = Vec::new();
        seg.for_each_fast_filtered(
            |h| h.xmin <= 50 && h.xmax == 0,
            |e| {
                live_ids.push(e.id.raw());
                true
            },
        );
        assert_eq!(live_ids, (1..=50u64).step_by(2).collect::<Vec<_>>());
        seg.delete_batch(&[eid(1), eid(2)]).unwrap();
        seg.compact_dead_tombstones(false);
        let h = seg.flat_headers();
        assert_eq!(
            (h.len(), h[0].id, h[0].xmax, h[1].id, h[1].xmax),
            (62, 3, 0, 4, 100)
        );
    }
}
