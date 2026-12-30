use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use super::entity::{
    CrossRef, EntityData, EntityId, EntityKind, EntityKinds, RefType, UnifiedEntity,
};
use super::metadata::{Metadata, MetadataFields, MetadataFilter, MetadataStorage};
use super::segment_graph_index::SegmentGraphIndex;
use super::segment_key_lookup::SegmentKeyLookup;
use super::segment_unique_key::SegmentUniqueKey;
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

use crate::clock::current_unix_secs;

fn entity_id_from_probe_key(key: &[u8]) -> Option<EntityId> {
    if let Ok(text) = std::str::from_utf8(key) {
        if let Ok(raw) = text.parse::<u64>() {
            return Some(EntityId::new(raw));
        }
    }

    let bytes: [u8; 8] = key.try_into().ok()?;
    Some(EntityId::new(u64::from_le_bytes(bytes)))
}

const SEALED_MULTI_ZONE_MAX_INTERVALS: usize = 4;

const TOMBSTONE_ENTRY_BYTES: u64 = 24;

#[derive(Debug, Clone)]
struct UpdateIndexSnapshot {
    cross_refs: Vec<CrossRef>,
}

impl UpdateIndexSnapshot {
    fn from_entity(entity: &UnifiedEntity) -> Self {
        Self {
            cross_refs: entity.cross_refs().to_vec(),
        }
    }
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
        super::memory_size::value_heap_bytes(&self.min)
            .saturating_add(super::memory_size::value_heap_bytes(&self.max))
            .saturating_add(
                self.min_key
                    .as_ref()
                    .map_or(0, super::memory_size::canonical_heap_bytes),
            )
            .saturating_add(
                self.max_key
                    .as_ref()
                    .map_or(0, super::memory_size::canonical_heap_bytes),
            )
    }

    fn new(v: Value) -> Self {
        Self {
            min_key: value_to_canonical_key(&v),
            max_key: value_to_canonical_key(&v),
            min: v.clone(),
            max: v,
        }
    }

    fn with_bounds(min: Value, max: Value) -> Self {
        Self {
            min_key: value_to_canonical_key(&min),
            max_key: value_to_canonical_key(&max),
            min,
            max,
        }
    }

    fn update(&mut self, v: &Value) {
        if compare_zone_values(v, None, &self.min, self.min_key.as_ref())
            .map(|o| o == std::cmp::Ordering::Less)
            .unwrap_or(false)
        {
            self.min = v.clone();
            self.min_key = value_to_canonical_key(v);
        }
        if compare_zone_values(v, None, &self.max, self.max_key.as_ref())
            .map(|o| o == std::cmp::Ordering::Greater)
            .unwrap_or(false)
        {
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
}

fn compare_zone_values(
    left: &Value,
    left_key: Option<&CanonicalKey>,
    right: &Value,
    right_key: Option<&CanonicalKey>,
) -> Option<std::cmp::Ordering> {
    partial_compare_values(left, right).or_else(|| {
        let left_key = left_key.cloned().or_else(|| value_to_canonical_key(left))?;
        let right_key = right_key
            .cloned()
            .or_else(|| value_to_canonical_key(right))?;
        (left_key.family() == right_key.family()).then(|| left_key.cmp(&right_key))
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
        match self {
            ZoneColPred::Eq(val) => {
                compare_zone_values(val, None, &zone.min, zone.min_key.as_ref())
                    .map(|o| o == std::cmp::Ordering::Less)
                    .unwrap_or(false)
                    || compare_zone_values(val, None, &zone.max, zone.max_key.as_ref())
                        .map(|o| o == std::cmp::Ordering::Greater)
                        .unwrap_or(false)
            }
            ZoneColPred::Gt(val) => {
                compare_zone_values(&zone.max, zone.max_key.as_ref(), val, None)
                    .map(|o| o != std::cmp::Ordering::Greater)
                    .unwrap_or(false)
            }
            ZoneColPred::Gte(val) => {
                compare_zone_values(&zone.max, zone.max_key.as_ref(), val, None)
                    .map(|o| o == std::cmp::Ordering::Less)
                    .unwrap_or(false)
            }
            ZoneColPred::Lt(val) => {
                compare_zone_values(&zone.min, zone.min_key.as_ref(), val, None)
                    .map(|o| o != std::cmp::Ordering::Less)
                    .unwrap_or(false)
            }
            ZoneColPred::Lte(val) => {
                compare_zone_values(&zone.min, zone.min_key.as_ref(), val, None)
                    .map(|o| o == std::cmp::Ordering::Greater)
                    .unwrap_or(false)
            }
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
        self.rows += u64::from(Self::includes(entity));
        for xid in [entity.xmin, entity.xmax] {
            if xid != 0 {
                self.min_xid = Some(self.min_xid.map_or(xid, |min| min.min(xid)));
                self.max_xid = self.max_xid.max(xid);
            }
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

const FLAT_ID_RUNS_MAX: usize = 256;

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
    unique_key_lookup: parking_lot::RwLock<Vec<SegmentUniqueKey>>,
    unique_key_lookup_bytes: AtomicU64,
    key_lookup: Option<SegmentKeyLookup>,
    rows_walked: std::sync::Arc<AtomicU64>,
    kind_index: SegmentKindIndex,
    graph_kind_mask: u8,
    kinds_seen: EntityKinds,
    cross_ref_seen: bool,
    graph_read_index: parking_lot::RwLock<Option<SegmentGraphIndex>>,
    graph_read_index_bytes: AtomicU64,
    cross_ref_forward: HashMap<EntityId, Vec<(EntityId, RefType)>>,
    cross_ref_reverse: HashMap<EntityId, Vec<(EntityId, RefType)>>,
    col_zones: HashMap<String, ColZone>,
    zone_payload_bytes: usize,
    sealed_col_zones: HashMap<String, MultiColZone>,
    sequence: AtomicU64,
    row_count: RowCount,
    count_owner: Option<std::sync::Arc<parking_lot::Mutex<SealedRowCount>>>,
    published_count: (u64, bool),
    checkpoint_revision: u64,
    track_checkpoint_mutations: bool,
    checkpoint_mutations: std::collections::VecDeque<(u64, EntityId)>,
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
                self.for_each_fast(|entity| {
                    scan.resident += 1;
                    scan.matched += u64::from(super::visibility::entity_visible_with_context(
                        Some(ctx),
                        entity,
                    ));
                    true
                });
                return Some(());
            }
        }
        scan.matched += self.row_count.rows;
        Some(())
    }

    pub(super) fn attach_count(
        &mut self,
        owner: &std::sync::Arc<parking_lot::Mutex<SealedRowCount>>,
    ) {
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
        if self.use_flat {
            self.note_full_walk();
            let headers = &self.flat_headers;
            let entities = &self.flat_entities;
            let len = headers.len().min(entities.len());
            let mut offset = 0;
            if self.deleted.is_empty() {
                while offset < len {
                    let end = (offset + SOA_L2_CHUNK_ROWS).min(len);
                    for idx in offset..end {
                        if header_match(&headers[idx]) && !f(&entities[idx]) {
                            return false;
                        }
                    }
                    offset = end;
                }
                for entity in self.entities.values() {
                    let h = FlatRowHeader::from_entity(entity);
                    if header_match(&h) && !f(entity) {
                        return false;
                    }
                }
            } else {
                while offset < len {
                    let end = (offset + SOA_L2_CHUNK_ROWS).min(len);
                    for idx in offset..end {
                        let header = &headers[idx];
                        if !header_match(header)
                            || self.deleted.contains_key(&EntityId::new(header.id))
                        {
                            continue;
                        }
                        if !f(&entities[idx]) {
                            return false;
                        }
                    }
                    offset = end;
                }
                for entity in self.entities.values() {
                    let h = FlatRowHeader::from_entity(entity);
                    if !header_match(&h) || self.deleted.contains_key(&entity.id) {
                        continue;
                    }
                    if !f(entity) {
                        return false;
                    }
                }
            }
            return true;
        }
        self.for_each_fast(|entity| {
            let h = FlatRowHeader::from_entity(entity);
            if header_match(&h) {
                f(entity)
            } else {
                true
            }
        })
    }
    #[inline]
    pub fn for_each_fast<F>(&self, mut f: F) -> bool
    where
        F: FnMut(&UnifiedEntity) -> bool,
    {
        self.note_full_walk();
        if self.use_flat {
            if self.deleted.is_empty() {
                for entity in &self.flat_entities {
                    if !f(entity) {
                        return false;
                    }
                }
                for entity in self.entities.values() {
                    if !f(entity) {
                        return false;
                    }
                }
            } else {
                for entity in &self.flat_entities {
                    if self.deleted.contains_key(&entity.id) {
                        continue;
                    }
                    if !f(entity) {
                        return false;
                    }
                }
                for entity in self.entities.values() {
                    if self.deleted.contains_key(&entity.id) {
                        continue;
                    }
                    if !f(entity) {
                        return false;
                    }
                }
            }
        } else {
            if self.deleted.is_empty() {
                for entity in self.entities.values() {
                    if !f(entity) {
                        return false;
                    }
                }
            } else {
                for entity in self.entities.values() {
                    if self.deleted.contains_key(&entity.id) {
                        continue;
                    }
                    if !f(entity) {
                        return false;
                    }
                }
            }
        }
        true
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
            unique_key_lookup: parking_lot::RwLock::new(Vec::new()),
            unique_key_lookup_bytes: AtomicU64::new(0),
            key_lookup: Some(SegmentKeyLookup::default()),
            rows_walked: Default::default(),
            kind_index: SegmentKindIndex::Empty,
            graph_read_index: parking_lot::RwLock::new(Some(SegmentGraphIndex::default())),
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
            checkpoint_mutations: std::collections::VecDeque::new(),
            checkpoint_latest_mutations: HashMap::new(),
            checkpoint_mutation_floor: 0,
            memory_bytes: AtomicU64::new(0),
            dead_entity_bytes: 0,
            dead_resident_count: 0,
            max_observed_xid: 0,
            published_flat_len: AtomicUsize::new(0),
        }
    }

    pub(super) fn count_walks_in(&mut self, rows_walked: &std::sync::Arc<AtomicU64>) {
        self.rows_walked = std::sync::Arc::clone(rows_walked);
    }
    #[inline]
    fn note_walk(&self, rows: usize) {
        if rows != 0 {
            self.rows_walked.fetch_add(rows as u64, Ordering::Relaxed);
        }
    }
    #[inline]
    fn note_full_walk(&self) {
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

    fn next_sequence(&self) -> u64 {
        self.sequence.fetch_add(1, Ordering::SeqCst)
    }

    pub fn reserve_sequence_range(&self, n: u64) -> u64 {
        self.sequence.fetch_add(n, Ordering::Relaxed)
    }

    pub fn set_track_checkpoint_mutations(&mut self, enabled: bool) {
        self.track_checkpoint_mutations = enabled;
        if !enabled {
            self.checkpoint_mutations = std::collections::VecDeque::new();
            self.checkpoint_latest_mutations = HashMap::new();
            self.checkpoint_mutation_floor = self.checkpoint_revision;
        }
    }

    /// Disable per-segment KV `key` / queue-dedup hash indexing on collections
    /// (such as Durable Streams) that never serve KV key lookups.
    pub fn disable_key_lookup(&mut self) {
        self.key_lookup = None;
    }

    pub fn checkpoint_revision(&self) -> u64 {
        self.checkpoint_revision
    }

    fn mark_checkpoint_entity_dirty(&mut self, id: EntityId) {
        self.checkpoint_revision = self
            .checkpoint_revision
            .checked_add(1)
            .expect("segment mutation counter must not overflow");
        if !self.track_checkpoint_mutations {
            self.checkpoint_mutation_floor = self.checkpoint_revision;
            return;
        }
        if !self.checkpoint_latest_mutations.contains_key(&id)
            && self.checkpoint_latest_mutations.len() == CHECKPOINT_MUTATIONS_MAX
        {
            while let Some((revision, previous)) = self.checkpoint_mutations.pop_front() {
                if self.checkpoint_latest_mutations.get(&previous) == Some(&revision) {
                    self.checkpoint_latest_mutations.remove(&previous);
                    self.checkpoint_mutation_floor = self.checkpoint_mutation_floor.max(revision);
                    break;
                }
            }
        }
        self.checkpoint_latest_mutations
            .insert(id, self.checkpoint_revision);
        if self.checkpoint_mutations.len() >= 2 * CHECKPOINT_MUTATIONS_MAX - 1 {
            self.checkpoint_mutations.retain(|(revision, previous)| {
                self.checkpoint_latest_mutations.get(previous) == Some(revision)
            });
        }
        self.checkpoint_mutations
            .push_back((self.checkpoint_revision, id));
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
        let mut ids = Vec::new();
        let known = self
            .checkpoint_mutations
            .partition_point(|&(sequence, _)| sequence <= revision);
        for &(sequence, id) in self.checkpoint_mutations.range(known..) {
            if self.checkpoint_latest_mutations.get(&id) == Some(&sequence) {
                ids.push(id);
            }
        }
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
        if !self.flat_runs.is_empty() {
            let pos = self.flat_runs.partition_point(|r| r.base_entity_id <= raw);
            if pos > 0 {
                let run = self.flat_runs[pos - 1];
                let off = (raw - run.base_entity_id) as usize;
                if off < run.len {
                    let idx = run.flat_offset + off;
                    if self.flat_entities.get(idx).is_some_and(|e| e.id == id) {
                        return Some(idx);
                    }
                }
            }
        }
        None
    }

    fn has_live_entity(&self, id: EntityId) -> bool {
        if self.deleted.contains_key(&id) {
            return false;
        }
        if self.flat_index(id).is_some() {
            return true;
        }
        self.entities.contains_key(&id)
    }

    fn update_existing_entity_in_place(
        &mut self,
        entity: &UnifiedEntity,
    ) -> Result<UpdateIndexSnapshot, SegmentError> {
        self.mark_checkpoint_entity_dirty(entity.id);
        let invalidate_unique = {
            let indexes = self.unique_key_lookup.read();
            !indexes.is_empty()
                && !self
                    .get(entity.id)
                    .is_some_and(|old| indexes.iter().all(|index| index.same_values(old, entity)))
        };
        if invalidate_unique {
            self.invalidate_unique_key_lookup();
        }
        if let Some(index) = self.key_lookup.as_mut() {
            index.note_positional(entity);
        }
        if self.get(entity.id).is_some_and(|old| {
            SegmentKeyLookup::key(old) != SegmentKeyLookup::key(entity)
                || SegmentKeyLookup::queue_dedup(old) != SegmentKeyLookup::queue_dedup(entity)
        }) {
            if let Some(mut index) = self.key_lookup.take() {
                index.remove(
                    self.get(entity.id)
                        .expect("invariant: existing replacement row"),
                );
                index.insert(entity);
                self.key_lookup = Some(index);
            }
        }
        if (self.graph_kind_mask != 0
            || matches!(
                entity.kind,
                EntityKind::GraphNode(_) | EntityKind::GraphEdge(_)
            ))
            && self
                .get(entity.id)
                .is_some_and(|old| !SegmentGraphIndex::same_keys(old, entity))
        {
            self.invalidate_graph_read_index();
        }
        self.observe_kind(std::slice::from_ref(entity));
        let old_included = self.get(entity.id).map(RowCount::includes);
        if let Some(included) = old_included {
            if !self.row_count.unavailable {
                self.row_count.rows -= u64::from(included);
                self.row_count.add(entity);
            }
        } else {
            self.row_count.unavailable = true;
        }
        if let Some(idx) = self.flat_index(entity.id) {
            let slot = &mut self.flat_entities[idx];
            let snapshot = UpdateIndexSnapshot::from_entity(slot);
            let old_bytes = Self::estimate_entity_size(slot);
            slot.clone_from(entity);
            if let Some(hdr) = self.flat_headers.get_mut(idx) {
                *hdr = FlatRowHeader::from_entity(slot);
            }
            self.replace_entity_memory(old_bytes, Self::estimate_entity_size(entity));
            return Ok(snapshot);
        }
        let Some(slot) = self.entities.get_mut(&entity.id) else {
            return Err(SegmentError::NotFound(entity.id));
        };
        let snapshot = UpdateIndexSnapshot::from_entity(slot);
        let old_bytes = Self::estimate_entity_size(slot);
        slot.clone_from(entity);
        self.replace_entity_memory(old_bytes, Self::estimate_entity_size(entity));
        Ok(snapshot)
    }

    fn apply_hot_update_with_metadata(
        &mut self,
        entity: &UnifiedEntity,
        modified_columns: &[String],
        metadata: Option<&Metadata>,
    ) -> Result<(), SegmentError> {
        let old = self.update_existing_entity_in_place(entity)?;
        self.observe_entity_xid(entity);
        self.reindex_for_update(&old, entity, Some(modified_columns));
        self.update_col_zones_from_entity(entity);
        if let Some(metadata) = metadata {
            self.metadata.set_all(entity.id, metadata);
        }
        self.publish_count();
        Ok(())
    }

    fn apply_update_with_metadata(
        &mut self,
        entity: &UnifiedEntity,
        metadata: Option<&Metadata>,
    ) -> Result<(), SegmentError> {
        let old = self.update_existing_entity_in_place(entity)?;
        self.observe_entity_xid(entity);
        self.reindex_for_update(&old, entity, None);
        self.update_col_zones_from_entity(entity);
        if let Some(metadata) = metadata {
            self.metadata.set_all(entity.id, metadata);
        }
        self.publish_count();
        Ok(())
    }

    pub fn update_hot_batch_with_metadata<'a, I>(&mut self, items: I) -> Result<(), SegmentError>
    where
        I: IntoIterator<Item = (&'a UnifiedEntity, &'a [String], Option<&'a Metadata>)>,
    {
        if !self.state.is_writable() {
            return Err(SegmentError::NotWritable);
        }

        let items: Vec<(&UnifiedEntity, &[String], Option<&Metadata>)> =
            items.into_iter().collect();
        if items.is_empty() {
            return Ok(());
        }

        for (entity, _, _) in &items {
            if !self.has_live_entity(entity.id) {
                return Err(SegmentError::NotFound(entity.id));
            }
        }

        for (entity, modified_columns, metadata) in items {
            self.apply_hot_update_with_metadata(entity, modified_columns, metadata)?;
        }

        self.last_write_at = current_unix_secs();
        Ok(())
    }

    pub fn set_xmax_in_place(
        &mut self,
        id: EntityId,
        stamp: u64,
        branch_epoch: Option<u64>,
    ) -> Option<UnifiedEntity> {
        if !self.state.is_writable() || self.deleted.contains_key(&id) {
            return None;
        }
        let mut flat_idx: Option<usize> = None;
        let slot: &mut UnifiedEntity = if let Some(idx) = self.flat_index(id) {
            flat_idx = Some(idx);
            &mut self.flat_entities[idx]
        } else {
            self.entities.get_mut(&id)?
        };
        let old_included = RowCount::includes(slot);
        if let Some(epoch) = branch_epoch {
            slot.set_branch_xmax(epoch, stamp);
        } else {
            slot.set_xmax(stamp);
        }
        let updated_xmax = slot.xmax;
        if !self.row_count.unavailable {
            self.row_count.rows -= u64::from(old_included);
            self.row_count.add(slot);
        }
        let postimage = slot.clone();
        self.max_observed_xid = self.max_observed_xid.max(stamp);
        if let Some(idx) = flat_idx {
            if let Some(hdr) = self.flat_headers.get_mut(idx) {
                hdr.xmax = updated_xmax;
            }
        }
        self.mark_checkpoint_entity_dirty(id);
        Some(postimage)
    }

    pub fn set_xmax_in_place_no_clone(
        &mut self,
        id: EntityId,
        stamp: u64,
        branch_epoch: Option<u64>,
        record_dirty: bool,
    ) -> bool {
        if !self.state.is_writable() || (!self.deleted.is_empty() && self.deleted.contains_key(&id))
        {
            return false;
        }
        let mut flat_idx: Option<usize> = None;
        let slot: Option<&mut UnifiedEntity> = if let Some(idx) = self.flat_index(id) {
            flat_idx = Some(idx);
            Some(&mut self.flat_entities[idx])
        } else {
            self.entities.get_mut(&id)
        };
        let Some(slot) = slot else {
            return false;
        };
        let old_included = RowCount::includes(slot);
        if let Some(epoch) = branch_epoch {
            slot.set_branch_xmax(epoch, stamp);
        } else {
            slot.set_xmax(stamp);
        }
        let updated_xmax = slot.xmax;
        if !self.row_count.unavailable {
            self.row_count.rows -= u64::from(old_included);
            self.row_count.add(slot);
        }
        self.max_observed_xid = self.max_observed_xid.max(stamp);
        if let Some(idx) = flat_idx {
            if let Some(hdr) = self.flat_headers.get_mut(idx) {
                hdr.xmax = updated_xmax;
            }
        }
        if record_dirty {
            self.mark_checkpoint_entity_dirty(id);
        }
        true
    }

    pub fn mark_checkpoint_mutations_overflow(&mut self) {
        self.checkpoint_revision = self
            .checkpoint_revision
            .checked_add(1)
            .expect("segment mutation counter must not overflow");
        self.checkpoint_mutation_floor = self.checkpoint_revision;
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
            std::collections::hash_map::Entry::Vacant(entry) => {
                entry.insert(ordinal);
                true
            }
            std::collections::hash_map::Entry::Occupied(_) => false,
        }
    }

    fn tombstone_flat_entity(&mut self, idx: usize, id: EntityId) -> bool {
        self.invalidate_unique_key_lookup();
        if !self.record_tombstone(id) {
            return false;
        }
        if let Some(index) = self.key_lookup.as_mut() {
            index.remove(&self.flat_entities[idx]);
        }
        if let Some(index) = self.graph_read_index.get_mut() {
            index.remove(&self.flat_entities[idx]);
            self.graph_read_index_bytes
                .store(index.memory_bytes(), Ordering::Relaxed);
        }
        self.row_count.remove(&self.flat_entities[idx]);
        let size = Self::estimate_entity_size(&self.flat_entities[idx]) as u64;
        self.dead_entity_bytes += size;
        self.dead_resident_count += 1;
        self.metadata.remove_all(id);
        self.publish_count();
        true
    }

    fn remove_hashmap_entity(&mut self, id: EntityId) -> bool {
        self.invalidate_unique_key_lookup();
        let Some(entity) = self.entities.remove(&id) else {
            return false;
        };
        self.release_memory(Self::estimate_entity_size(&entity));
        self.unindex_entity(&entity);
        self.metadata.remove_all(id);
        self.record_tombstone(id);
        self.publish_count();
        true
    }

    fn tombstone_flat_entity_deferred(&mut self, idx: usize, id: EntityId) -> bool {
        if !self.record_tombstone(id) {
            return false;
        }
        if let Some(index) = self.key_lookup.as_mut() {
            index.remove(&self.flat_entities[idx]);
        }
        if let Some(index) = self.graph_read_index.get_mut() {
            index.remove(&self.flat_entities[idx]);
            self.graph_read_index_bytes
                .store(index.memory_bytes(), Ordering::Relaxed);
        }
        self.row_count.remove(&self.flat_entities[idx]);
        let size = Self::estimate_entity_size(&self.flat_entities[idx]) as u64;
        self.dead_entity_bytes += size;
        self.dead_resident_count += 1;
        self.metadata.remove_all(id);
        true
    }

    fn remove_hashmap_entity_deferred(&mut self, id: EntityId) -> bool {
        let Some(entity) = self.entities.remove(&id) else {
            return false;
        };
        self.release_memory(Self::estimate_entity_size(&entity));
        self.unindex_entity(&entity);
        self.metadata.remove_all(id);
        self.record_tombstone(id);
        true
    }

    pub fn delete_batch(&mut self, ids: &[EntityId]) -> Result<Vec<EntityId>, SegmentError> {
        if !self.state.is_writable() {
            return Err(SegmentError::NotWritable);
        }
        Ok(self.force_delete_batch(ids))
    }

    pub fn force_delete_batch(&mut self, ids: &[EntityId]) -> Vec<EntityId> {
        if ids.is_empty() {
            return Vec::new();
        }
        let mut deleted_ids = Vec::with_capacity(ids.len());
        if self.use_flat {
            for &id in ids {
                if let Some(idx) = self.flat_index(id) {
                    if self.tombstone_flat_entity_deferred(idx, id) {
                        deleted_ids.push(id);
                    }
                } else if self.remove_hashmap_entity_deferred(id) {
                    deleted_ids.push(id);
                }
            }
        } else {
            for &id in ids {
                if self.remove_hashmap_entity_deferred(id) {
                    deleted_ids.push(id);
                }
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

    pub(crate) fn compact_recovered_rows(&mut self, schema: &std::sync::Arc<Vec<String>>) -> usize {
        enum CachedAlign {
            SameOrder,
            Permute(Vec<usize>),
            Incompatible,
        }
        let mut removed = 0usize;
        let mut added = 0usize;
        let mut compacted = 0;
        let mut cached: Option<(*const Vec<String>, CachedAlign)> = None;
        for entity in self
            .entities
            .values_mut()
            .chain(self.flat_entities.iter_mut())
        {
            if matches!(&entity.data, EntityData::Row(row) if row.named.is_some()) {
                let before = super::memory_size::entity_bytes(entity);
                if let EntityData::Row(row) = &mut entity.data {
                    if row.compact_with_schema(schema) {
                        removed = removed.saturating_add(before);
                        added = added.saturating_add(super::memory_size::entity_bytes(entity));
                        compacted += 1;
                    }
                }
                continue;
            }
            if let EntityData::Row(row) = &mut entity.data {
                let Some(existing) = &row.schema else {
                    continue;
                };
                if row.columns.len() != schema.len() || std::sync::Arc::ptr_eq(existing, schema) {
                    continue;
                }
                let existing_ptr = std::sync::Arc::as_ptr(existing);
                let align = match &cached {
                    Some((ptr, align)) if *ptr == existing_ptr => align,
                    _ => {
                        let computed = if existing.as_slice() == schema.as_slice() {
                            CachedAlign::SameOrder
                        } else if let Some(perm) =
                            super::entity::RowData::schema_permutation(existing, schema)
                        {
                            CachedAlign::Permute(perm)
                        } else {
                            CachedAlign::Incompatible
                        };
                        cached = Some((existing_ptr, computed));
                        &cached.as_ref().expect("just inserted").1
                    }
                };
                match align {
                    CachedAlign::SameOrder => {
                        row.schema = Some(std::sync::Arc::clone(schema));
                    }
                    CachedAlign::Permute(perm) => {
                        row.realign_columns_with_permutation(schema, perm);
                    }
                    CachedAlign::Incompatible => {}
                }
            }
        }
        self.release_memory(removed);
        self.add_memory(added);
        compacted
    }

    pub(crate) fn positional_rows(&self) -> (usize, usize) {
        self.flat_entities
            .iter()
            .chain(self.entities.values())
            .filter_map(|entity| entity.data.as_row())
            .filter(|row| row.is_positional())
            .fold((0, 0), |(rows, widest), row| {
                (rows + 1, widest.max(row.columns.len()))
            })
    }

    pub(crate) fn name_positional_rows(&mut self, schema: &std::sync::Arc<Vec<String>>) {
        let mut flat = std::mem::take(&mut self.flat_entities);
        let mut hashed = std::mem::take(&mut self.entities);
        for entity in flat.iter_mut().chain(hashed.values_mut()) {
            match &mut entity.data {
                EntityData::Row(row) if row.is_positional() => {
                    row.schema = Some(std::sync::Arc::clone(schema));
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
        let mut current = self.memory_bytes.load(Ordering::Relaxed);
        loop {
            let next = current.saturating_sub(bytes as u64);
            match self.memory_bytes.compare_exchange_weak(
                current,
                next,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(observed) => current = observed,
            }
        }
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
        if !self.state.is_writable() {
            return Err(SegmentError::NotWritable);
        }
        if self.entities.contains_key(&entity.id) {
            return Err(SegmentError::AlreadyExists(entity.id));
        }
        let id = entity.id;
        self.adopt_entity(entity, None);
        self.last_write_at = current_unix_secs();
        Ok(id)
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
        let fresh_segment =
            self.flat_entities.is_empty() && self.entities.is_empty() && !has_deleted;
        let primary_schema = match &entities[0].data {
            EntityData::Row(row) if row.named.is_none() => row.schema.clone(),
            _ => None,
        };
        let primary_has_key_or_kind = primary_schema
            .as_ref()
            .is_some_and(|s| s.iter().any(|c| c == "key" || c == "kind"));
        let primary_has_moderation = primary_schema.as_ref().is_some_and(|s| {
            s.iter()
                .any(|c| c == super::visibility::MODERATION_STATUS_FIELD)
        });
        let can_skip_key_lookup_on_primary = fresh_segment && !primary_has_key_or_kind;
        let can_skip_moderation_on_primary = !primary_has_moderation;

        if !self.track_checkpoint_mutations {
            self.checkpoint_revision = self
                .checkpoint_revision
                .checked_add(n as u64)
                .expect("segment mutation counter must not overflow");
            self.checkpoint_mutation_floor = self.checkpoint_revision;
        } else if n > CHECKPOINT_MUTATIONS_MAX {
            let new_rev = self
                .checkpoint_revision
                .checked_add(n as u64)
                .expect("segment mutation counter must not overflow");
            let keep_start = n - CHECKPOINT_MUTATIONS_MAX;
            let floor_rev = new_rev - CHECKPOINT_MUTATIONS_MAX as u64;
            self.checkpoint_revision = new_rev;
            self.checkpoint_mutation_floor = self.checkpoint_mutation_floor.max(floor_rev);
            self.checkpoint_mutations.clear();
            self.checkpoint_latest_mutations.clear();
            self.checkpoint_mutations.reserve(CHECKPOINT_MUTATIONS_MAX);
            self.checkpoint_latest_mutations
                .reserve(CHECKPOINT_MUTATIONS_MAX);
            for (offset, entity) in entities[keep_start..].iter().enumerate() {
                let rev = floor_rev + offset as u64 + 1;
                self.checkpoint_latest_mutations.insert(entity.id, rev);
                self.checkpoint_mutations.push_back((rev, entity.id));
            }
        } else {
            for entity in &entities {
                self.mark_checkpoint_entity_dirty(entity.id);
            }
        }

        let indexes = self.unique_key_lookup.get_mut();
        if !indexes.is_empty() {
            for index in indexes.iter_mut() {
                for entity in &entities {
                    index.insert(entity);
                }
            }
            self.unique_key_lookup_bytes.store(
                indexes
                    .iter()
                    .map(|index| index.memory_bytes() as u64)
                    .sum(),
                Ordering::Relaxed,
            );
        }

        let mut indexed = 0usize;
        for run in
            entities.chunk_by(|left, right| left.kind.storage_type() == right.kind.storage_type())
        {
            let kind = run[0].kind.storage_type();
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
            self.record_kind_batch(kind, run, &entities[..indexed]);
            indexed += run.len();
        }
        let can_adopt_flat = fresh_segment && {
            let mut prev = entities[0].id.raw();
            let mut gaps = 0usize;
            let mut ascending = true;
            for entity in &entities[1..] {
                let cur = entity.id.raw();
                if cur <= prev {
                    ascending = false;
                    break;
                }
                if cur != prev.wrapping_add(1) {
                    gaps += 1;
                    if gaps > FLAT_ID_RUNS_MAX {
                        ascending = false;
                        break;
                    }
                }
                prev = cur;
            }
            ascending
        };

        let mut columnar_zones: Vec<Option<ColZone>> = primary_schema
            .as_ref()
            .map_or_else(Vec::new, |s| vec![None; s.len()]);
        let mut columnar_schema: Option<std::sync::Arc<Vec<String>>> = primary_schema;
        let mut named_zones: HashMap<String, ColZone> = HashMap::new();
        let mut batch_bytes = 0usize;
        let mut max_seq = 0u64;
        let mut max_xid = self.max_observed_xid;

        let mut accumulate_entity_meta =
            |entity: &UnifiedEntity,
             row_count: &mut RowCount,
             key_lookup: &mut Option<SegmentKeyLookup>,
             cross_fwd: &mut HashMap<EntityId, Vec<(EntityId, RefType)>>,
             cross_rev: &mut HashMap<EntityId, Vec<(EntityId, RefType)>>| {
                max_seq = max_seq.max(entity.sequence_id);
                max_xid = max_xid.max(entity.xmin).max(entity.xmax);
                batch_bytes += Self::estimate_entity_size(entity);
                for cross_ref in entity.cross_refs() {
                    cross_fwd
                        .entry(cross_ref.source)
                        .or_default()
                        .push((cross_ref.target, cross_ref.ref_type));
                    cross_rev
                        .entry(cross_ref.target)
                        .or_default()
                        .push((cross_ref.source, cross_ref.ref_type));
                }
                let mut matches_primary = false;
                if let EntityData::Row(row) = &entity.data {
                    if row.named.is_none() && !row.columns.is_empty() {
                        if let Some(ref schema) = row.schema {
                            if columnar_schema.is_none() {
                                columnar_zones = vec![None; row.columns.len()];
                                columnar_schema = Some(std::sync::Arc::clone(schema));
                            }
                            if columnar_schema
                                .as_ref()
                                .is_some_and(|primary| std::sync::Arc::ptr_eq(primary, schema))
                                && row.columns.len() == columnar_zones.len()
                            {
                                matches_primary = true;
                                for (ci, val) in row.columns.iter().enumerate() {
                                    if !matches!(val, Value::Null) {
                                        match &mut columnar_zones[ci] {
                                            Some(zone) => zone.update(val),
                                            None => {
                                                columnar_zones[ci] = Some(ColZone::new(val.clone()))
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                    if !matches_primary {
                        for (col, val) in row.iter_fields() {
                            if !matches!(val, Value::Null) {
                                if let Some(zone) = named_zones.get_mut(col) {
                                    zone.update(val);
                                } else {
                                    named_zones.insert(col.to_owned(), ColZone::new(val.clone()));
                                }
                            }
                        }
                    }
                }
                if matches_primary && can_skip_moderation_on_primary {
                    if !row_count.unavailable {
                        if !matches!(entity.kind, EntityKind::TableRow { .. })
                            || entity.branch_version().is_some()
                        {
                            row_count.unavailable = true;
                        } else {
                            row_count.rows += u64::from(entity.xmax == 0);
                            for xid in [entity.xmin, entity.xmax] {
                                if xid != 0 {
                                    row_count.min_xid =
                                        Some(row_count.min_xid.map_or(xid, |min| min.min(xid)));
                                    row_count.max_xid = row_count.max_xid.max(xid);
                                }
                            }
                        }
                    }
                } else {
                    row_count.add(entity);
                }
                if !(matches_primary && can_skip_key_lookup_on_primary) {
                    if let Some(index) = key_lookup.as_mut() {
                        index.insert(entity);
                    }
                }
            };

        if can_adopt_flat {
            self.use_flat = true;
            self.base_entity_id = entities[0].id.raw();
            self.flat_main_len = 0;
            self.flat_runs.clear();
            self.flat_tail_run_idx = None;
            self.flat_entities.reserve_exact(n);
            self.flat_headers.reserve_exact(n);

            let mut cur_run_base = entities[0].id.raw();
            let mut cur_run_offset = 0usize;
            let mut cur_run_len = 0usize;
            let mut in_main = true;

            for entity in entities {
                let raw = entity.id.raw();
                if cur_run_len > 0 && raw != cur_run_base.wrapping_add(cur_run_len as u64) {
                    if in_main {
                        self.flat_main_len = cur_run_len;
                        in_main = false;
                    } else {
                        self.flat_runs.push(FlatIdRun {
                            base_entity_id: cur_run_base,
                            flat_offset: cur_run_offset,
                            len: cur_run_len,
                        });
                    }
                    cur_run_base = raw;
                    cur_run_offset = self.flat_entities.len();
                    cur_run_len = 0;
                }
                accumulate_entity_meta(
                    &entity,
                    &mut self.row_count,
                    &mut self.key_lookup,
                    &mut self.cross_ref_forward,
                    &mut self.cross_ref_reverse,
                );
                self.flat_headers.push(FlatRowHeader::from_entity(&entity));
                self.flat_entities.push(entity);
                cur_run_len += 1;
            }
            if in_main {
                self.flat_main_len = cur_run_len;
            } else {
                self.flat_runs.push(FlatIdRun {
                    base_entity_id: cur_run_base,
                    flat_offset: cur_run_offset,
                    len: cur_run_len,
                });
                self.flat_tail_run_idx = Some(self.flat_runs.len() - 1);
            }
            self.published_flat_len
                .store(self.flat_entities.len(), Ordering::Release);
        } else {
            self.entities.reserve(n);
            self.hash_scan_ids.reserve(n);
            for entity in entities {
                let id = entity.id;
                if (has_deleted && self.deleted.contains_key(&id)) || self.flat_index(id).is_some()
                {
                    self.row_count.unavailable = true;
                }
                accumulate_entity_meta(
                    &entity,
                    &mut self.row_count,
                    &mut self.key_lookup,
                    &mut self.cross_ref_forward,
                    &mut self.cross_ref_reverse,
                );
                self.hash_scan_ids.push(id);
                if let Some(old) = self.entities.insert(id, entity) {
                    self.row_count.remove(&old);
                }
            }
        }

        self.max_observed_xid = max_xid;
        let next_seq = max_seq.saturating_add(1);
        if self.sequence.load(Ordering::Relaxed) < next_seq {
            self.sequence.store(next_seq, Ordering::Relaxed);
        }
        if !columnar_zones.is_empty() {
            let schema = columnar_schema.as_ref();
            for (ci, maybe_zone) in columnar_zones.into_iter().enumerate() {
                let Some(batch_zone) = maybe_zone else {
                    continue;
                };
                let Some(col_name) = schema.and_then(|s| s.get(ci)) else {
                    continue;
                };
                let previous = self
                    .col_zones
                    .get(col_name)
                    .map_or(0, ColZone::payload_bytes);
                let zone = self
                    .col_zones
                    .entry(col_name.clone())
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
        }
        for (col_name, batch_zone) in named_zones {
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
        let next = entity.sequence_id.saturating_add(1);
        if self.sequence.load(Ordering::Relaxed) < next {
            self.sequence.store(next, Ordering::Relaxed);
        }

        self.add_memory(Self::estimate_entity_size(&entity));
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
        let id = entity.id;
        self.mark_checkpoint_entity_dirty(id);
        self.adopt_entity(entity, metadata);
        self.last_write_at = current_unix_secs();
    }

    pub fn evict_entity(&mut self, id: EntityId) -> bool {
        self.mark_checkpoint_entity_dirty(id);
        self.invalidate_unique_key_lookup();
        let Some(entity) = self.entities.remove(&id) else {
            return false;
        };
        self.release_memory(Self::estimate_entity_size(&entity));
        self.unindex_entity(&entity);
        for cross_ref in entity.cross_refs() {
            if let Some(reverse) = self.cross_ref_reverse.get_mut(&cross_ref.target) {
                reverse.retain(|(source, _)| *source != id);
            }
        }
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
            let step = cap / 8;
            let target = needed.max(cap.saturating_add(step));
            self.flat_entities
                .reserve_exact(target - self.flat_entities.len());
            self.flat_headers
                .reserve_exact(target.saturating_sub(self.flat_headers.len()));
        } else {
            self.flat_entities.reserve(additional);
            self.flat_headers.reserve(additional);
        }
    }

    fn estimate_entity_size(entity: &UnifiedEntity) -> usize {
        super::memory_size::entity_bytes(entity)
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
        let mut values_by_col: HashMap<&str, Option<Vec<(CanonicalKey, &Value)>>> = HashMap::new();
        for entity in self.iter() {
            let EntityData::Row(row) = &entity.data else {
                continue;
            };
            for (col, value) in row.iter_fields() {
                if matches!(value, Value::Null) {
                    continue;
                }
                let column = values_by_col.entry(col).or_insert_with(|| Some(Vec::new()));
                let Some(entries) = column else { continue };
                let Some(key) = value_to_canonical_key(value) else {
                    *column = None;
                    continue;
                };
                if entries
                    .first()
                    .is_some_and(|(first, _)| first.family() != key.family())
                {
                    *column = None;
                } else {
                    entries.push((key, value));
                }
            }
        }

        let mut sealed_col_zones = HashMap::new();
        for (col, entries) in values_by_col {
            let Some(mut entries) = entries else { continue };
            entries.sort_unstable_by(|left, right| left.0.cmp(&right.0));
            entries.dedup_by(|left, right| left.0 == right.0);

            let intervals = build_minmax_multi_intervals(&entries, SEALED_MULTI_ZONE_MAX_INTERVALS);
            if intervals.len() > 1 {
                sealed_col_zones.insert(col.to_owned(), MultiColZone { intervals });
            }
        }

        let previous = self
            .sealed_col_zones
            .values()
            .flat_map(|zones| &zones.intervals)
            .map(ColZone::payload_bytes)
            .fold(0, usize::saturating_add);
        let current = sealed_col_zones
            .values()
            .flat_map(|zones| &zones.intervals)
            .map(ColZone::payload_bytes)
            .fold(0, usize::saturating_add);
        self.zone_payload_bytes = self
            .zone_payload_bytes
            .saturating_sub(previous)
            .saturating_add(current);
        self.sealed_col_zones = sealed_col_zones;
    }

    pub fn can_skip_zone_preds(&self, preds: &[(&str, ZoneColPred<'_>)]) -> bool {
        if preds.is_empty() {
            return false;
        }
        for (col, pred) in preds {
            if let Some(zone) = self.sealed_col_zones.get(*col) {
                if zone.can_skip(pred) {
                    return true;
                }
                continue;
            }
            if let Some(zone) = self.col_zones.get(*col) {
                if pred.can_skip(zone) {
                    return true;
                }
            }
        }
        false
    }

    fn record_kind_one(&mut self, kind: &'static str, id: EntityId) {
        match &mut self.kind_index {
            SegmentKindIndex::Empty => {
                self.kind_index = SegmentKindIndex::Homogeneous(kind);
            }
            SegmentKindIndex::Homogeneous(prev) if *prev == kind => {}
            SegmentKindIndex::Homogeneous(prev) => {
                let prev_kind = *prev;
                let mut map: HashMap<&'static str, HashSet<EntityId>> = HashMap::new();
                let mut prev_set = HashSet::with_capacity(self.live_entity_count());
                for existing in self.flat_entities.iter().chain(self.entities.values()) {
                    if !self.deleted.contains_key(&existing.id) {
                        prev_set.insert(existing.id);
                    }
                }
                map.insert(prev_kind, prev_set);
                map.entry(kind).or_default().insert(id);
                self.kind_index = SegmentKindIndex::Mixed(map);
            }
            SegmentKindIndex::Mixed(map) => {
                map.entry(kind).or_default().insert(id);
            }
        }
    }

    fn record_kind_batch(
        &mut self,
        kind: &'static str,
        run: &[UnifiedEntity],
        earlier: &[UnifiedEntity],
    ) {
        match &mut self.kind_index {
            SegmentKindIndex::Empty => {
                self.kind_index = SegmentKindIndex::Homogeneous(kind);
            }
            SegmentKindIndex::Homogeneous(prev) if *prev == kind => {}
            SegmentKindIndex::Homogeneous(prev) => {
                let prev_kind = *prev;
                let mut map: HashMap<&'static str, HashSet<EntityId>> = HashMap::new();
                let mut prev_set = HashSet::with_capacity(self.live_entity_count());
                for existing in self.flat_entities.iter().chain(self.entities.values()) {
                    if !self.deleted.contains_key(&existing.id) {
                        prev_set.insert(existing.id);
                    }
                }
                prev_set.extend(earlier.iter().map(|entity| entity.id));
                map.insert(prev_kind, prev_set);
                let kind_set = map.entry(kind).or_default();
                kind_set.reserve(run.len());
                kind_set.extend(run.iter().map(|entity| entity.id));
                self.kind_index = SegmentKindIndex::Mixed(map);
            }
            SegmentKindIndex::Mixed(map) => {
                let kind_set = map.entry(kind).or_default();
                kind_set.reserve(run.len());
                kind_set.extend(run.iter().map(|entity| entity.id));
            }
        }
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
        let indexes = self.unique_key_lookup.get_mut();
        for index in indexes.iter_mut() {
            index.insert(entity);
        }
        self.unique_key_lookup_bytes.store(
            indexes
                .iter()
                .map(|index| index.memory_bytes() as u64)
                .sum(),
            Ordering::Relaxed,
        );
        self.record_kind_one(entity.kind.storage_type(), entity.id);
        for cross_ref in entity.cross_refs() {
            self.cross_ref_forward
                .entry(cross_ref.source)
                .or_default()
                .push((cross_ref.target, cross_ref.ref_type));

            self.cross_ref_reverse
                .entry(cross_ref.target)
                .or_default()
                .push((cross_ref.source, cross_ref.ref_type));
        }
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
        let index = cached.as_ref().expect("complete graph index");
        for key in keys {
            if !before_work() {
                return false;
            }
            for id in index.candidates(kind, *key) {
                if !before_work() {
                    return false;
                }
                if let Some(entity) = self.get(id) {
                    if !visit(entity) {
                        return false;
                    }
                }
            }
        }
        true
    }

    fn graph_read_index_for_query(
        &self,
        before_work: &mut impl FnMut() -> bool,
    ) -> Option<parking_lot::RwLockReadGuard<'_, Option<SegmentGraphIndex>>> {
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
            cached = parking_lot::RwLockWriteGuard::downgrade(writer);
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
        let cached = self.unique_key_lookup.read();
        if cached.iter().map(|index| &index.columns).eq(columns.iter()) {
            return self.find_unique_key_candidate(
                &cached[key_index],
                signatures,
                exclude_id,
                reserves_key,
            );
        }
        drop(cached);
        let mut cached = self.unique_key_lookup.write();
        if !cached.iter().map(|index| &index.columns).eq(columns.iter()) {
            let mut indexes: Vec<_> = columns
                .iter()
                .map(|columns| SegmentUniqueKey::new(columns))
                .collect();
            self.for_each_fast(|entity| {
                for index in &mut indexes {
                    index.insert(entity);
                }
                true
            });
            self.unique_key_lookup_bytes.store(
                indexes
                    .iter()
                    .map(|index| index.memory_bytes() as u64)
                    .sum(),
                Ordering::Relaxed,
            );
            *cached = indexes;
        }
        self.find_unique_key_candidate(&cached[key_index], signatures, exclude_id, reserves_key)
    }

    fn find_unique_key_candidate(
        &self,
        index: &SegmentUniqueKey,
        signatures: &[String],
        exclude_id: Option<EntityId>,
        reserves_key: &impl Fn(&UnifiedEntity) -> bool,
    ) -> Option<EntityId> {
        index.candidates(signatures).iter().copied().find(|id| {
            if Some(*id) == exclude_id {
                return false;
            }
            let Some(
                entity @ UnifiedEntity {
                    data: EntityData::Row(row),
                    ..
                },
            ) = self.get(*id)
            else {
                return false;
            };
            index
                .columns
                .iter()
                .zip(signatures)
                .all(|(column, signature)| {
                    row.get_field(column)
                        .is_some_and(|value| format!("{value:?}") == *signature)
                })
                && reserves_key(entity)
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
        if let Some(position) = position.filter(|_| index.may_miss_positional_rows()) {
            self.for_each_fast(|entity| {
                if let Some(row) = entity.data.as_row().filter(|row| row.is_positional()) {
                    if matches!(row.columns.get(position), Some(Value::Text(stored)) if stored.as_ref() == key)
                    {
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
            if best.is_none_or(|current| entity.xmin >= current.xmin) {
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
        };
        if let Some(key) = key {
            for id in index.queue_candidates(queue, key) {
                if !inspect(*id) {
                    return false;
                }
            }
        } else {
            for id in index.queue_expired(queue, now) {
                if !inspect(id) {
                    return false;
                }
            }
        }
        for id in index.mutated_candidates() {
            if !inspect(*id) {
                return false;
            }
        }
        true
    }

    pub fn may_contain_exact_key(&self, key: &[u8]) -> bool {
        if let Some(id) = entity_id_from_probe_key(key) {
            return self.has_live_entity(id);
        }
        true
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

    fn reindex_for_update(
        &mut self,
        old: &UpdateIndexSnapshot,
        new: &UnifiedEntity,
        _modified_columns: Option<&[String]>,
    ) {
        let new_refs = new.cross_refs();
        if old.cross_refs.as_slice() != new_refs {
            self.cross_ref_forward.remove(&new.id);
            for cross_ref in &old.cross_refs {
                if let Some(rev) = self.cross_ref_reverse.get_mut(&cross_ref.target) {
                    rev.retain(|(src, _)| *src != new.id);
                }
            }
            for cross_ref in new_refs {
                self.cross_ref_forward
                    .entry(cross_ref.source)
                    .or_default()
                    .push((cross_ref.target, cross_ref.ref_type));
                self.cross_ref_reverse
                    .entry(cross_ref.target)
                    .or_default()
                    .push((cross_ref.source, cross_ref.ref_type));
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
        let now = current_unix_secs();
        now.saturating_sub(self.created_at)
    }

    pub fn idle_secs(&self) -> u64 {
        let now = current_unix_secs();
        now.saturating_sub(self.last_write_at)
    }

    pub fn flat_slice_for_contiguous_ids(&self, ids: &[EntityId]) -> Option<&[UnifiedEntity]> {
        if !self.use_flat || ids.is_empty() {
            return None;
        }
        let first = ids[0].raw();
        let start = self.flat_index(ids[0])?;
        let end = start.checked_add(ids.len())?;
        let slice = self.flat_entities.get(start..end)?;
        if slice[0].id.raw() != first
            || slice[ids.len() - 1].id.raw() != first + ids.len() as u64 - 1
        {
            return None;
        }
        if ids
            .iter()
            .zip(slice.iter())
            .all(|(expected, stored)| stored.id == *expected)
        {
            Some(slice)
        } else {
            None
        }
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
        if !self.state.is_writable() {
            return Err(SegmentError::NotWritable);
        }

        let previous_len = self.live_entity_count();
        let has_deleted = !self.deleted.is_empty();
        for entity in &entities {
            if has_deleted && self.deleted.contains_key(&entity.id) {
                self.row_count.unavailable = true;
            }
            self.row_count.add(entity);
            self.max_observed_xid = self.max_observed_xid.max(entity.xmin).max(entity.xmax);
        }
        if !self.track_checkpoint_mutations {
            self.checkpoint_revision = self
                .checkpoint_revision
                .checked_add(entities.len() as u64)
                .expect("segment mutation counter must not overflow");
            self.checkpoint_mutation_floor = self.checkpoint_revision;
        } else if entities.len() > CHECKPOINT_MUTATIONS_MAX {
            let n = entities.len();
            let new_rev = self
                .checkpoint_revision
                .checked_add(n as u64)
                .expect("segment mutation counter must not overflow");
            let keep_start = n - CHECKPOINT_MUTATIONS_MAX;
            let floor_rev = new_rev - CHECKPOINT_MUTATIONS_MAX as u64;
            self.checkpoint_revision = new_rev;
            self.checkpoint_mutation_floor = self.checkpoint_mutation_floor.max(floor_rev);
            self.checkpoint_mutations.clear();
            self.checkpoint_latest_mutations.clear();
            self.checkpoint_mutations.reserve(CHECKPOINT_MUTATIONS_MAX);
            self.checkpoint_latest_mutations
                .reserve(CHECKPOINT_MUTATIONS_MAX);
            for (offset, entity) in entities[keep_start..].iter().enumerate() {
                let rev = floor_rev + offset as u64 + 1;
                self.checkpoint_latest_mutations.insert(entity.id, rev);
                self.checkpoint_mutations.push_back((rev, entity.id));
            }
        } else {
            for entity in &entities {
                self.mark_checkpoint_entity_dirty(entity.id);
            }
        }

        if let Some(index) = self.key_lookup.as_mut() {
            for entity in &entities {
                index.insert(entity);
            }
        }

        let indexes = self.unique_key_lookup.get_mut();
        for index in indexes.iter_mut() {
            for entity in &entities {
                index.insert(entity);
            }
        }
        self.unique_key_lookup_bytes.store(
            indexes
                .iter()
                .map(|index| index.memory_bytes() as u64)
                .sum(),
            Ordering::Relaxed,
        );

        let n = entities.len();

        if entities.is_empty() {
            return Ok(Vec::new());
        }
        let mut indexed = 0;
        for run in
            entities.chunk_by(|left, right| left.kind.storage_type() == right.kind.storage_type())
        {
            let kind = run[0].kind.storage_type();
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
            self.record_kind_batch(kind, run, &entities[..indexed]);
            indexed += run.len();
        }

        let now = current_unix_secs();

        let base_seq = if preserve_sequence {
            if let Some(max_seq) = entities.iter().map(|e| e.sequence_id).max() {
                self.sequence
                    .fetch_max(max_seq.saturating_add(1), Ordering::Relaxed);
            }
            0
        } else {
            self.sequence.fetch_add(n as u64, Ordering::Relaxed)
        };

        let mut ids = Vec::with_capacity(n);
        if self.flat_entities.is_empty() && self.entities.is_empty() {
            self.base_entity_id = entities.first().map(|e| e.id.raw()).unwrap_or(0);
            self.flat_main_len = 0;
            self.flat_runs.clear();
            self.flat_tail_run_idx = None;
            self.use_flat = true;
        }
        let mut columnar_zones: Vec<Option<ColZone>> = Vec::new();
        let mut columnar_schema: Option<std::sync::Arc<Vec<String>>> = None;
        let mut named_zones: HashMap<String, ColZone> = HashMap::new();
        let mut batch_bytes: usize = 0;

        if self.use_flat {
            let batch_first = entities[0].id.raw();
            let batch_end = batch_first.checked_add(n as u64);
            let batch_contiguous = batch_end.is_some()
                && entities
                    .windows(2)
                    .all(|w| w[1].id.raw() == w[0].id.raw().wrapping_add(1));
            enum FlatBatchPlan {
                PrimaryAppend,
                ExtendTailRun(usize),
                InsertNewRun(usize),
                PerEntityFallback,
            }
            let flat_plan = if batch_contiguous {
                let end_id = batch_end.expect("checked above");
                if self.flat_runs.is_empty()
                    && batch_first == self.base_entity_id + self.flat_entities.len() as u64
                {
                    FlatBatchPlan::PrimaryAppend
                } else {
                    let main_end = self
                        .base_entity_id
                        .saturating_add(self.flat_main_len as u64);
                    let overlaps_main = self.flat_main_len > 0
                        && batch_first < main_end
                        && end_id > self.base_entity_id;
                    if overlaps_main {
                        FlatBatchPlan::PerEntityFallback
                    } else if let Some(tail_idx) = self.flat_tail_run_idx {
                        let tail = self.flat_runs[tail_idx];
                        let tail_contiguous = tail.flat_offset + tail.len
                            == self.flat_entities.len()
                            && tail.base_entity_id.saturating_add(tail.len as u64) == batch_first;
                        let clear_of_next = tail_idx + 1 == self.flat_runs.len()
                            || end_id <= self.flat_runs[tail_idx + 1].base_entity_id;
                        if tail_contiguous && clear_of_next {
                            FlatBatchPlan::ExtendTailRun(tail_idx)
                        } else if self.flat_runs.len() < FLAT_ID_RUNS_MAX {
                            let pos = self
                                .flat_runs
                                .partition_point(|r| r.base_entity_id < batch_first);
                            let clear_prev = pos == 0
                                || self.flat_runs[pos - 1]
                                    .base_entity_id
                                    .saturating_add(self.flat_runs[pos - 1].len as u64)
                                    <= batch_first;
                            let clear_next = pos == self.flat_runs.len()
                                || end_id <= self.flat_runs[pos].base_entity_id;
                            if clear_prev && clear_next {
                                FlatBatchPlan::InsertNewRun(pos)
                            } else {
                                FlatBatchPlan::PerEntityFallback
                            }
                        } else {
                            FlatBatchPlan::PerEntityFallback
                        }
                    } else if self.flat_runs.len() < FLAT_ID_RUNS_MAX {
                        let pos = self
                            .flat_runs
                            .partition_point(|r| r.base_entity_id < batch_first);
                        let clear_prev = pos == 0
                            || self.flat_runs[pos - 1]
                                .base_entity_id
                                .saturating_add(self.flat_runs[pos - 1].len as u64)
                                <= batch_first;
                        let clear_next = pos == self.flat_runs.len()
                            || end_id <= self.flat_runs[pos].base_entity_id;
                        if clear_prev && clear_next {
                            FlatBatchPlan::InsertNewRun(pos)
                        } else {
                            FlatBatchPlan::PerEntityFallback
                        }
                    } else {
                        FlatBatchPlan::PerEntityFallback
                    }
                }
            } else {
                FlatBatchPlan::PerEntityFallback
            };
            let direct_flat_append = !matches!(flat_plan, FlatBatchPlan::PerEntityFallback);
            let run_flat_offset = self.flat_entities.len();
            if direct_flat_append {
                self.reserve_flat_entities(n);
            }
            for (i, mut entity) in entities.into_iter().enumerate() {
                if !preserve_sequence {
                    entity.sequence_id = base_seq + i as u64;
                }
                let id = entity.id;
                ids.push(id);
                batch_bytes += Self::estimate_entity_size(&entity);
                if let EntityData::Row(row) = &entity.data {
                    if row.schema.is_some() && !row.columns.is_empty() {
                        if columnar_zones.is_empty() {
                            columnar_zones = vec![None; row.columns.len()];
                            columnar_schema = row.schema.clone();
                        }
                        for (ci, val) in row.columns.iter().enumerate() {
                            if !matches!(val, Value::Null) {
                                if let Some(slot) = columnar_zones.get_mut(ci) {
                                    match slot {
                                        Some(zone) => zone.update(val),
                                        None => *slot = Some(ColZone::new(val.clone())),
                                    }
                                }
                            }
                        }
                    } else {
                        for (col, val) in row.iter_fields() {
                            if !matches!(val, Value::Null) {
                                if let Some(zone) = named_zones.get_mut(col) {
                                    zone.update(val);
                                } else {
                                    named_zones.insert(col.to_string(), ColZone::new(val.clone()));
                                }
                            }
                        }
                    }
                }
                if direct_flat_append {
                    if !self.entities.is_empty() && self.entities.contains_key(&id) {
                        self.row_count.unavailable = true;
                    }
                    self.flat_headers.push(FlatRowHeader::from_entity(&entity));
                    self.flat_entities.push(entity);
                } else {
                    let expected = self.base_entity_id + self.flat_entities.len() as u64;
                    if self.flat_runs.is_empty() && id.raw() == expected {
                        if self.entities.contains_key(&id) {
                            self.row_count.unavailable = true;
                        }
                        self.flat_headers.push(FlatRowHeader::from_entity(&entity));
                        self.flat_entities.push(entity);
                        self.flat_main_len = self.flat_entities.len();
                    } else {
                        if self.flat_index(id).is_some() {
                            self.row_count.unavailable = true;
                        }
                        self.hash_scan_ids.push(id);
                        self.entities.insert(id, entity);
                    }
                }
            }
            match flat_plan {
                FlatBatchPlan::PrimaryAppend => {
                    self.flat_main_len = self.flat_entities.len();
                }
                FlatBatchPlan::ExtendTailRun(tail_idx) => {
                    self.flat_runs[tail_idx].len += n;
                }
                FlatBatchPlan::InsertNewRun(pos) => {
                    if self.flat_runs.is_empty() {
                        self.flat_main_len = run_flat_offset;
                    }
                    self.flat_runs.insert(
                        pos,
                        FlatIdRun {
                            base_entity_id: batch_first,
                            flat_offset: run_flat_offset,
                            len: n,
                        },
                    );
                    self.flat_tail_run_idx = Some(pos);
                }
                FlatBatchPlan::PerEntityFallback => {}
            }
        } else {
            self.entities.reserve(n);
            self.hash_scan_ids.reserve(n);
            let mut pairs = Vec::with_capacity(n);
            for (i, mut entity) in entities.into_iter().enumerate() {
                if !preserve_sequence {
                    entity.sequence_id = base_seq + i as u64;
                }
                let id = entity.id;
                ids.push(id);
                batch_bytes += Self::estimate_entity_size(&entity);
                if let EntityData::Row(row) = &entity.data {
                    for (col, val) in row.iter_fields() {
                        if !matches!(val, Value::Null) {
                            if let Some(zone) = named_zones.get_mut(col) {
                                zone.update(val);
                            } else {
                                named_zones.insert(col.to_string(), ColZone::new(val.clone()));
                            }
                        }
                    }
                }
                self.hash_scan_ids.push(id);
                pairs.push((id, entity));
            }
            self.entities.extend(pairs);
        }
        if !columnar_zones.is_empty() {
            let schema = columnar_schema.as_ref();
            for (ci, maybe_zone) in columnar_zones.into_iter().enumerate() {
                let Some(batch_zone) = maybe_zone else {
                    continue;
                };
                let Some(col_name) = schema.and_then(|s| s.get(ci)) else {
                    continue;
                };
                let previous = self
                    .col_zones
                    .get(col_name)
                    .map_or(0, ColZone::payload_bytes);
                let zone = self
                    .col_zones
                    .entry(col_name.clone())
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
        }
        for (col_name, batch_zone) in named_zones {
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

        self.add_memory(batch_bytes);
        self.last_write_at = now;
        if self.use_flat {
            self.published_flat_len
                .store(self.flat_entities.len(), Ordering::Release);
        }

        if self.live_entity_count() != previous_len + ids.len() {
            self.row_count.unavailable = true;
        }
        self.publish_count();
        Ok(ids)
    }

    pub fn force_delete(&mut self, id: EntityId) -> bool {
        if let Some(idx) = self.flat_index(id) {
            self.tombstone_flat_entity(idx, id);
            return true;
        }

        self.remove_hashmap_entity(id)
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
        let mut ids: Vec<EntityId> = self
            .flat_entities
            .iter()
            .map(|entity| entity.id)
            .chain(self.entities.keys().copied())
            .collect();
        ids.sort_unstable_by_key(|id| id.raw());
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
        if self.has_deleted_rows() {
            self.layout += 1;
            let deleted = std::mem::take(&mut self.deleted);
            let mut live = std::mem::take(&mut self.flat_entities);
            live.retain(|entity| !deleted.contains_key(&entity.id));
            self.entities.retain(|id, _| !deleted.contains_key(id));
            drop(deleted);
            self.flat_headers = Vec::new();
            self.dead_entity_bytes = 0;
            self.dead_resident_count = 0;

            let mut ids: Vec<EntityId> = live
                .iter()
                .map(|entity| entity.id)
                .chain(self.entities.keys().copied())
                .collect();
            ids.sort_unstable_by_key(|id| id.raw());
            let total_bytes: usize = live
                .iter()
                .chain(self.entities.values())
                .map(Self::estimate_entity_size)
                .sum();
            self.memory_bytes
                .store(total_bytes as u64, Ordering::Relaxed);

            self.hash_scan_ids = Vec::new();
            if let Some(layout) = self.flat_layout(&ids) {
                live.extend(std::mem::take(&mut self.entities).into_values());
                self.store_flat(live, layout);
            } else {
                self.base_entity_id = 0;
                self.flat_main_len = 0;
                self.flat_runs.clear();
                self.flat_tail_run_idx = None;
                self.use_flat = false;
                self.published_flat_len.store(0, Ordering::Release);
                self.entities.reserve(live.len());
                for entity in live {
                    self.entities.insert(entity.id, entity);
                }
                self.entities.shrink_to_fit();
                ids.dedup();
                self.hash_scan_ids = ids;
            }

            self.invalidate_unique_key_lookup();
            self.invalidate_graph_read_index();
            if self.key_lookup.is_some() {
                let mut rebuilt = SegmentKeyLookup::default();
                self.for_each_fast(|entity| {
                    rebuilt.insert(entity);
                    true
                });
                self.key_lookup = Some(rebuilt);
            }
            let mut next_kind = SegmentKindIndex::Empty;
            for entity in self.flat_entities.iter().chain(self.entities.values()) {
                let kind = entity.kind.storage_type();
                match &mut next_kind {
                    SegmentKindIndex::Empty => next_kind = SegmentKindIndex::Homogeneous(kind),
                    SegmentKindIndex::Homogeneous(prev) if *prev == kind => {}
                    SegmentKindIndex::Homogeneous(prev) => {
                        let prev_kind = *prev;
                        let mut map: HashMap<&'static str, HashSet<EntityId>> = HashMap::new();
                        let prev_set = map.entry(prev_kind).or_default();
                        for prior in self.flat_entities.iter().chain(self.entities.values()) {
                            if prior.id == entity.id {
                                break;
                            }
                            if prior.kind.storage_type() == prev_kind {
                                prev_set.insert(prior.id);
                            }
                        }
                        map.entry(kind).or_default().insert(entity.id);
                        next_kind = SegmentKindIndex::Mixed(map);
                    }
                    SegmentKindIndex::Mixed(map) => {
                        map.entry(kind).or_default().insert(entity.id);
                    }
                }
            }
            self.kind_index = next_kind;
            self.publish_count();
        } else {
            self.flat_entities.shrink_to_fit();
            self.flat_headers.shrink_to_fit();
            self.entities.shrink_to_fit();
            self.hash_scan_ids.shrink_to_fit();
            self.deleted.shrink_to_fit();
        }
        if clear_checkpoint_mutations || !self.track_checkpoint_mutations {
            self.forget_checkpoint_mutations();
        }
    }

    pub(crate) fn forget_checkpoint_mutations(&mut self) {
        self.checkpoint_mutations = std::collections::VecDeque::new();
        self.checkpoint_latest_mutations = HashMap::new();
        self.checkpoint_mutation_floor = self.checkpoint_revision;
    }

    pub fn force_update_with_metadata(
        &mut self,
        entity: &UnifiedEntity,
        modified_columns: &[String],
        metadata: Option<&Metadata>,
    ) -> Result<(), SegmentError> {
        if !self.has_live_entity(entity.id) {
            return Err(SegmentError::NotFound(entity.id));
        }
        self.drop_sealed_zones_of_new_values(entity);
        self.apply_hot_update_with_metadata(entity, modified_columns, metadata)?;
        self.last_write_at = current_unix_secs();
        Ok(())
    }

    fn drop_sealed_zones_of_new_values(&mut self, entity: &UnifiedEntity) {
        if self.sealed_col_zones.is_empty() {
            return;
        }
        let EntityData::Row(new) = &entity.data else {
            return;
        };
        let old = self.get(entity.id).and_then(|old| old.data.as_row());
        let changed: Vec<&str> = new
            .iter_fields()
            .filter(|(column, value)| {
                self.sealed_col_zones.contains_key(*column)
                    && old.and_then(|old| old.get_field(column)) != Some(*value)
            })
            .map(|(column, _)| column)
            .collect();
        for column in changed {
            if let Some(zone) = self.sealed_col_zones.remove(column) {
                let bytes: usize = zone.intervals.iter().map(ColZone::payload_bytes).sum();
                self.zone_payload_bytes = self.zone_payload_bytes.saturating_sub(bytes);
            }
        }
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

        let live_entities = self
            .flat_entities
            .iter()
            .chain(self.entities.values())
            .filter(|e| !self.deleted.contains_key(&e.id));
        for entity in live_entities {
            match &entity.kind {
                EntityKind::TableRow { .. } => stats.row_count += 1,
                EntityKind::GraphNode(_) => stats.node_count += 1,
                EntityKind::GraphEdge(_) => stats.edge_count += 1,
                EntityKind::Vector { .. } => stats.vector_count += 1,
                EntityKind::TimeSeriesPoint(_) => stats.row_count += 1,
                EntityKind::QueueMessage { .. } => stats.row_count += 1,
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
        if !self.state.is_writable() {
            return Err(SegmentError::NotWritable);
        }

        let id = entity.id;
        let was_deleted = self.deleted.contains_key(&id);
        if !was_deleted && self.entities.contains_key(&id) {
            return Err(SegmentError::AlreadyExists(id));
        }
        if let Some(idx) = self.flat_index(id) {
            if !was_deleted {
                return Err(SegmentError::AlreadyExists(id));
            }
            self.deleted.remove(&id);
            self.invalidate_unique_key_lookup();
            self.mark_checkpoint_entity_dirty(id);
            entity.sequence_id = self.next_sequence();
            let old_size = Self::estimate_entity_size(&self.flat_entities[idx]);
            let new_size = Self::estimate_entity_size(&entity);
            self.dead_entity_bytes = self.dead_entity_bytes.saturating_sub(old_size as u64);
            self.dead_resident_count = self.dead_resident_count.saturating_sub(1);
            self.replace_entity_memory(old_size, new_size);
            self.index_entity(&entity, false);
            self.update_col_zones_from_entity(&entity);
            self.flat_headers[idx] = FlatRowHeader::from_entity(&entity);
            self.flat_entities[idx] = entity;
            self.publish_count();
            self.last_write_at = current_unix_secs();
            return Ok(id);
        }

        if was_deleted {
            self.deleted.remove(&id);
            self.invalidate_unique_key_lookup();
            self.mark_checkpoint_entity_dirty(id);
        }
        entity.sequence_id = self.next_sequence();
        let size = Self::estimate_entity_size(&entity);
        self.add_memory(size);
        let append_primary = self.use_flat
            && self.flat_runs.is_empty()
            && entity.id.raw() == self.base_entity_id + self.flat_entities.len() as u64
            && !self.deleted.contains_key(&entity.id);
        let append_tail_run =
            if !append_primary && self.use_flat && !self.deleted.contains_key(&entity.id) {
                self.flat_tail_run_idx.filter(|&tail_idx| {
                    let tail = self.flat_runs[tail_idx];
                    let raw = entity.id.raw();
                    let tail_end = tail.base_entity_id.saturating_add(tail.len as u64);
                    let main_end = self
                        .base_entity_id
                        .saturating_add(self.flat_main_len as u64);
                    let clear_main =
                        self.flat_main_len == 0 || raw < self.base_entity_id || raw >= main_end;
                    let clear_next = tail_idx + 1 == self.flat_runs.len()
                        || raw < self.flat_runs[tail_idx + 1].base_entity_id;
                    tail.flat_offset + tail.len == self.flat_entities.len()
                        && raw == tail_end
                        && clear_main
                        && clear_next
                })
            } else {
                None
            };
        let append_flat = append_primary || append_tail_run.is_some();
        self.index_entity(&entity, !append_flat);
        self.update_col_zones_from_entity(&entity);
        if append_flat {
            self.reserve_flat_entities(1);
            self.flat_headers.push(FlatRowHeader::from_entity(&entity));
            self.flat_entities.push(entity);
            if append_primary {
                self.flat_main_len = self.flat_entities.len();
            } else if let Some(tail_idx) = append_tail_run {
                self.flat_runs[tail_idx].len += 1;
            }
            self.published_flat_len
                .store(self.flat_entities.len(), Ordering::Release);
        } else {
            self.entities.insert(id, entity);
        }
        self.publish_count();
        self.last_write_at = current_unix_secs();

        Ok(id)
    }

    fn update(&mut self, entity: UnifiedEntity) -> Result<(), SegmentError> {
        if !self.state.is_writable() {
            return Err(SegmentError::NotWritable);
        }

        self.apply_update_with_metadata(&entity, None)?;
        self.last_write_at = current_unix_secs();

        Ok(())
    }

    fn update_hot(
        &mut self,
        entity: UnifiedEntity,
        modified_columns: &[String],
    ) -> Result<(), SegmentError> {
        if !self.state.is_writable() {
            return Err(SegmentError::NotWritable);
        }

        self.apply_hot_update_with_metadata(&entity, modified_columns, None)?;
        self.last_write_at = current_unix_secs();
        Ok(())
    }

    fn delete(&mut self, id: EntityId) -> Result<bool, SegmentError> {
        if !self.state.is_writable() {
            return Err(SegmentError::NotWritable);
        }
        if let Some(idx) = self.flat_index(id) {
            self.tombstone_flat_entity(idx, id);
            return Ok(true);
        }

        Ok(self.remove_hashmap_entity(id))
    }

    fn get_metadata(&self, id: EntityId) -> Option<Metadata> {
        if !self.has_live_entity(id) {
            return None;
        }
        Some(self.metadata.get_all(id))
    }

    fn set_metadata(&mut self, id: EntityId, metadata: Metadata) -> Result<(), SegmentError> {
        self.mark_checkpoint_entity_dirty(id);
        if !self.state.is_writable() {
            return Err(SegmentError::NotWritable);
        }

        if !self.has_live_entity(id) {
            return Err(SegmentError::NotFound(id));
        }

        self.metadata.set_all(id, &metadata);
        self.publish_count();
        Ok(())
    }

    fn seal(&mut self) -> Result<(), SegmentError> {
        if self.state != SegmentState::Growing {
            return Err(SegmentError::InvalidState(self.state));
        }

        self.state = SegmentState::Sealing;
        self.rebuild_sealed_col_zones();

        self.state = SegmentState::Sealed;
        Ok(())
    }

    fn should_seal(&self, config: &SegmentConfig) -> bool {
        let live_entities = self.entities.len()
            + self
                .flat_entities
                .len()
                .saturating_sub(self.dead_resident_count);
        if live_entities >= config.max_entities {
            return true;
        }
        if self.memory_bytes.load(Ordering::Relaxed) as usize >= config.max_bytes {
            return true;
        }
        if self.age_secs() >= config.max_age_secs {
            return true;
        }

        false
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
        self.note_full_walk();
        let flat: Box<dyn Iterator<Item = &UnifiedEntity>> = if self.use_flat {
            Box::new(self.flat_entities.iter())
        } else {
            Box::new(std::iter::empty())
        };
        match &self.kind_index {
            SegmentKindIndex::Empty => Box::new(std::iter::empty()),
            SegmentKindIndex::Homogeneous(kind) => {
                if *kind != kind_filter {
                    return Box::new(std::iter::empty());
                }
                if self.deleted.is_empty() {
                    Box::new(flat.chain(self.entities.values()))
                } else {
                    Box::new(
                        flat.chain(self.entities.values())
                            .filter(move |e| !self.deleted.contains_key(&e.id)),
                    )
                }
            }
            SegmentKindIndex::Mixed(map) => {
                let ids = map.get(kind_filter);
                Box::new(flat.chain(self.entities.values()).filter(move |e| {
                    if self.deleted.contains_key(&e.id) {
                        return false;
                    }
                    ids.is_some_and(|ids| ids.contains(&e.id))
                }))
            }
        }
    }

    fn filter_metadata(
        &self,
        filters: &[(String, super::metadata::MetadataFilter)],
    ) -> Vec<EntityId> {
        self.note_full_walk();
        let flat_ids: Box<dyn Iterator<Item = EntityId> + '_> = if self.use_flat {
            Box::new(self.flat_entities.iter().map(|e| e.id))
        } else {
            Box::new(std::iter::empty())
        };
        flat_ids
            .chain(self.entities.keys().copied())
            .filter(|id| {
                if self.deleted.contains_key(id) {
                    return false;
                }
                let metadata = self.metadata.get_all(*id);
                metadata.matches_all(filters)
            })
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
    if entries.len() == 1 || max_intervals <= 1 {
        return vec![ColZone::with_bounds(
            entries[0].1.clone(),
            entries[entries.len() - 1].1.clone(),
        )];
    }

    let mut split_points = if entries.len() <= max_intervals {
        (1..entries.len()).collect::<Vec<_>>()
    } else {
        let target_splits = max_intervals - 1;
        let mut selected = select_gap_split_points(entries, target_splits);
        if selected.len() < target_splits {
            for bucket in 1..max_intervals {
                let idx = bucket * entries.len() / max_intervals;
                if idx == 0 || idx >= entries.len() || selected.contains(&idx) {
                    continue;
                }
                selected.push(idx);
                if selected.len() >= target_splits {
                    break;
                }
            }
        }
        selected.sort_unstable();
        selected.dedup();
        selected
    };

    split_points.push(entries.len());

    let mut out = Vec::with_capacity(split_points.len());
    let mut start = 0usize;
    for end in split_points {
        if end <= start {
            continue;
        }
        out.push(ColZone::with_bounds(
            entries[start].1.clone(),
            entries[end - 1].1.clone(),
        ));
        start = end;
    }

    if out.is_empty() {
        out.push(ColZone::with_bounds(
            entries[0].1.clone(),
            entries[entries.len() - 1].1.clone(),
        ));
    }

    out
}

fn select_gap_split_points(entries: &[(CanonicalKey, &Value)], max_splits: usize) -> Vec<usize> {
    let mut gaps = Vec::new();
    for idx in 1..entries.len() {
        if let Some(score) = canonical_gap_score(&entries[idx - 1].0, &entries[idx].0) {
            if score > 0.0 {
                gaps.push((score, idx));
            }
        }
    }
    gaps.sort_by(|left, right| {
        right
            .0
            .partial_cmp(&left.0)
            .unwrap_or(std::cmp::Ordering::Equal)
            .then_with(|| left.1.cmp(&right.1))
    });
    gaps.into_iter()
        .take(max_splits)
        .map(|(_, idx)| idx)
        .collect()
}

fn canonical_gap_score(left: &CanonicalKey, right: &CanonicalKey) -> Option<f64> {
    if left.family() != right.family() {
        return None;
    }
    match (left, right) {
        (CanonicalKey::Signed(_, l), CanonicalKey::Signed(_, r)) => {
            Some(r.saturating_sub(*l) as f64)
        }
        (CanonicalKey::Unsigned(_, l), CanonicalKey::Unsigned(_, r)) => {
            Some(r.saturating_sub(*l) as f64)
        }
        (CanonicalKey::Float(l), CanonicalKey::Float(r)) => {
            Some((f64::from_bits(*r) - f64::from_bits(*l)).abs())
        }
        _ => None,
    }
}

impl UnifiedSegment for std::sync::Arc<parking_lot::RwLock<GrowingSegment>> {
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
    use reddb_types::Value;

    fn keyed_row(id: u64, key: &str, xmin: u64, xmax: u64) -> UnifiedEntity {
        let mut entity = UnifiedEntity::table_row(EntityId::new(id), "keys", id, vec![]);
        entity.data = EntityData::Row(RowData::with_names(
            vec![Value::text(key), Value::Integer(id as i64)],
            vec!["key".into(), "value".into()],
        ));
        entity.set_xmin(xmin);
        entity.set_xmax(xmax);
        entity
    }

    fn keyed_probe(segment: &GrowingSegment, key: &str) -> Option<EntityId> {
        segment
            .find_key_entity(key, true, &mut |_| true)
            .map(|entity| entity.id)
    }

    #[test]
    fn bulk_checkpoint_journal_preserves_prior_changes_and_ignores_rejected_batches() {
        let mut segment = GrowingSegment::new(1, "keys");
        segment.insert(keyed_row(1, "one", 1, 0)).expect("row");
        segment
            .bulk_insert(vec![keyed_row(2, "two", 1, 0), keyed_row(3, "three", 1, 0)])
            .expect("batch");
        assert_eq!(
            segment.checkpoint_mutations_since(0),
            Some(vec![EntityId::new(1), EntityId::new(2), EntityId::new(3)])
        );
        let revision = segment.checkpoint_revision();
        segment.bulk_insert(Vec::new()).expect("empty batch");
        assert_eq!(segment.checkpoint_revision(), revision);
        segment.seal().expect("seal segment");
        assert!(matches!(
            segment.bulk_insert(vec![keyed_row(4, "four", 1, 0)]),
            Err(SegmentError::NotWritable)
        ));
        assert_eq!(segment.checkpoint_revision(), revision);
        assert_eq!(segment.checkpoint_mutations_since(revision), Some(vec![]));
    }

    #[test]
    fn checkpoint_journal_retains_bounded_row_versions_through_repeated_updates_and_gc() {
        const ROWS: u64 = 1700;
        let mut segment = GrowingSegment::new(1, "keys");
        for id in 1..=ROWS {
            segment
                .insert(keyed_row(id, "export", 1, 0))
                .expect("seed export");
        }
        let baseline = segment.checkpoint_revision();
        for id in 1..=ROWS {
            segment
                .update(keyed_row(id, "export", 1, 2))
                .expect("supersede");
            let delivered = ROWS + id;
            segment
                .insert(keyed_row(delivered, "export", 2, 0))
                .expect("delivered");
            segment
                .update(keyed_row(delivered, "export", 2, 3))
                .expect("acknowledge");
            segment
                .insert(keyed_row(2 * ROWS + id, "export", 3, 0))
                .expect("final version");
            assert_eq!(
                segment
                    .delete_batch(&[EntityId::new(id), EntityId::new(delivered)])
                    .expect("GC")
                    .len(),
                2
            );
        }
        let changed = segment
            .checkpoint_mutations_since(baseline)
            .expect("all changed IDs still fit the bounded checkpoint journal");
        let actual: std::collections::BTreeSet<_> = changed.into_iter().collect();
        let expected: std::collections::BTreeSet<_> = (1..=3 * ROWS).map(EntityId::new).collect();
        assert_eq!(actual, expected, "deleted versions must remain tracked too");
    }

    #[test]
    fn b129_checkpoint_bound_rejects_incomplete_history() {
        let mut segment = GrowingSegment::new(1, "rows");
        let id = EntityId::new(1);
        for _ in 0..(2 * CHECKPOINT_MUTATIONS_MAX) {
            segment.mark_checkpoint_entity_dirty(id);
        }
        assert_eq!(segment.checkpoint_row_bound(0), Some(1));
        let previous = segment.checkpoint_revision();
        assert_eq!(segment.checkpoint_row_bound(previous), Some(0));
        assert_eq!(segment.checkpoint_row_bound(previous + 1), None);
        for id in 2..=CHECKPOINT_MUTATIONS_MAX as u64 {
            segment.mark_checkpoint_entity_dirty(EntityId::new(id));
        }
        assert_eq!(
            segment.checkpoint_row_bound(0),
            Some(CHECKPOINT_MUTATIONS_MAX)
        );
        segment.mark_checkpoint_entity_dirty(EntityId::new(CHECKPOINT_MUTATIONS_MAX as u64 + 1));
        assert_eq!(segment.checkpoint_row_bound(0), None);
        assert_eq!(
            segment.checkpoint_row_bound(previous),
            Some(CHECKPOINT_MUTATIONS_MAX)
        );
        segment.set_track_checkpoint_mutations(false);
        assert_eq!(segment.checkpoint_row_bound(previous), None);
    }

    #[test]
    fn checkpoint_journal_preserves_cold_changes_during_hot_row_churn() {
        let mut segment = GrowingSegment::new(1, "keys");
        segment
            .insert(keyed_row(1, "cold", 1, 0))
            .expect("cold row");
        segment.insert(keyed_row(2, "hot", 1, 0)).expect("hot row");
        for xid in 2..=(5 * CHECKPOINT_MUTATIONS_MAX) as u64 {
            segment
                .update(keyed_row(2, "hot", xid, 0))
                .expect("hot edit");
        }
        let changed: std::collections::BTreeSet<_> = segment
            .checkpoint_mutations_since(0)
            .expect("two physical IDs never exhaust the distinct-ID bound")
            .into_iter()
            .collect();
        assert_eq!(
            changed,
            [EntityId::new(1), EntityId::new(2)].into_iter().collect()
        );
        assert!(
            segment.checkpoint_tracking_bytes() <= 1024 * 1024,
            "retained proof memory must stay bounded under unlimited repeated edits"
        );
    }

    #[test]
    fn checkpoint_journal_complete_suffix_matches_uncompressed_mutation_history() {
        let mut segment = GrowingSegment::new(1, "keys");
        let mut history = Vec::new();
        let mut seed = 0x7b3d_5961_a902_4c85_u64;
        for n in 0..3 * CHECKPOINT_MUTATIONS_MAX {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            let raw = if n < CHECKPOINT_MUTATIONS_MAX + 17 {
                n as u64 + 1
            } else {
                seed % (CHECKPOINT_MUTATIONS_MAX as u64 + 17) + 1
            };
            let id = EntityId::new(raw);
            segment.mark_checkpoint_entity_dirty(id);
            history.push(id);
        }
        let now = segment.checkpoint_revision();
        assert!(
            segment.checkpoint_mutations_since(0).is_none(),
            "an evicted ID must still invalidate an older baseline"
        );
        let mut complete = 0;
        for baseline in [0, 1, now / 3, now / 2, now - 2048, now - 128, now] {
            if let Some(ids) = segment.checkpoint_mutations_since(baseline) {
                let actual: std::collections::BTreeSet<_> = ids.into_iter().collect();
                let expected: std::collections::BTreeSet<_> =
                    history[baseline as usize..].iter().copied().collect();
                assert_eq!(actual, expected, "baseline {baseline}");
                assert!(segment.checkpoint_row_bound(baseline).unwrap() >= actual.len());
                complete += 1;
            }
        }
        assert!(
            complete >= 3,
            "recent baselines must retain a complete proof"
        );
        assert!(segment.checkpoint_mutations_since(now + 1).is_none());
        let bound_bytes = CHECKPOINT_MUTATIONS_MAX * 96;
        assert!(
            segment.checkpoint_tracking_bytes() <= bound_bytes,
            "checkpoint_tracking_bytes {} exceeded bound {bound_bytes}",
            segment.checkpoint_tracking_bytes()
        );
    }

    #[test]
    fn bulk_checkpoint_journal_exhaustion_keeps_a_bounded_complete_suffix() {
        let mut segment = GrowingSegment::new(1, "keys");
        segment
            .bulk_insert(
                (1..=CHECKPOINT_MUTATIONS_MAX as u64 + 1)
                    .map(|id| keyed_row(id, "key", 1, 0))
                    .collect(),
            )
            .expect("large batch");
        assert!(segment.checkpoint_mutations_since(0).is_none());
        assert_eq!(
            segment
                .checkpoint_mutations_since(1)
                .expect("complete suffix")
                .len(),
            CHECKPOINT_MUTATIONS_MAX
        );
        let revision = segment.checkpoint_revision();
        let id = EntityId::new(CHECKPOINT_MUTATIONS_MAX as u64 + 2);
        segment
            .bulk_insert(vec![keyed_row(id.raw(), "next", 1, 0)])
            .expect("later batch");
        assert_eq!(segment.checkpoint_mutations_since(revision), Some(vec![id]));
        assert_eq!(segment.checkpoint_mutations.len(), CHECKPOINT_MUTATIONS_MAX);
    }

    fn dedup_row(id: u64, queue: &str, key: &str, expires: u64) -> UnifiedEntity {
        let mut entity = keyed_row(id, "unused", 1, 0);
        entity.data = EntityData::Row(RowData::with_names(
            vec![
                Value::text("queue_push_dedup"),
                Value::text(queue),
                Value::text(key),
                Value::UnsignedInteger(expires),
            ],
            vec![
                "kind".into(),
                "queue".into(),
                "dedup_key".into(),
                "expires_at_ns".into(),
            ],
        ));
        entity
    }

    #[test]
    fn queue_dedup_candidates_exclude_unrelated_history_and_track_mutations() {
        let mut segment = GrowingSegment::new(1, "meta");
        segment
            .bulk_insert(
                (1..=4096)
                    .map(|id| dedup_row(id, "other", "same", 1))
                    .collect(),
            )
            .expect("unrelated history");
        segment
            .insert(dedup_row(5000, "wanted", "same", 100))
            .expect("live key");
        segment
            .insert(dedup_row(5001, "wanted", "old", 50))
            .expect("expired key");
        let candidates = |segment: &GrowingSegment, key, now| {
            let mut ids = Vec::new();
            segment.visit_queue_dedup("wanted", key, now, &mut |entity| {
                ids.push(entity.id.raw());
                true
            });
            ids
        };
        assert_eq!(candidates(&segment, Some("same"), 50), vec![5000]);
        assert!(candidates(&segment, Some("absent"), 50).is_empty());
        assert_eq!(candidates(&segment, None, 50), vec![5001]);
        segment
            .update(dedup_row(5000, "wanted", "changed", 40))
            .expect("replace indexed fields");
        assert!(candidates(&segment, Some("same"), 50).is_empty());
        let mut expired = candidates(&segment, None, 50);
        expired.sort_unstable();
        assert_eq!(expired, vec![5000, 5001]);
        *segment.get_mut(EntityId::new(5000)).expect("raw access") =
            dedup_row(5000, "wanted", "raw", 200);
        assert_eq!(candidates(&segment, Some("raw"), 100), vec![5000]);
        assert_eq!(candidates(&segment, None, 100), vec![5001]);
        segment.force_delete(EntityId::new(5001));
        assert!(candidates(&segment, None, 100).is_empty());
    }

    #[test]
    fn key_lookup_visits_only_requested_key_versions() {
        let mut segment = GrowingSegment::new(1, "keys");
        segment
            .bulk_insert(
                (1..=4096)
                    .map(|id| keyed_row(id, &format!("other-{id}"), 1, 0))
                    .collect(),
            )
            .expect("unrelated rows");
        segment
            .insert(keyed_row(5000, "wanted", 2, 8))
            .expect("old version");
        segment
            .insert(keyed_row(5001, "wanted", 8, 0))
            .expect("new version");
        let mut visits = 0;
        let result = segment.find_key_entity("wanted", true, &mut |entity| {
            visits += 1;
            entity.xmin < 8
        });
        assert_eq!(result.map(|entity| entity.id), Some(EntityId::new(5000)));
        assert_eq!(
            visits, 2,
            "unrelated rows must never reach visibility evaluation"
        );
        assert_eq!(keyed_probe(&segment, "wanted"), Some(EntityId::new(5001)));
        let mut misses = 0;
        assert!(segment
            .find_key_entity("absent", true, &mut |_| {
                misses += 1;
                true
            })
            .is_none());
        assert_eq!(misses, 0);
        let mut collision = SegmentKeyLookup::default();
        collision.insert(&keyed_row(1, "wanted", 1, 0));
        assert!(segment
            .find_key_candidate(&collision, "wanted", true, &mut |_| true)
            .is_none());
    }

    #[test]
    fn raw_mutation_does_not_disable_unrelated_key_candidates() {
        let mut segment = GrowingSegment::new(1, "keys");
        segment
            .bulk_insert(
                (1..=4096)
                    .map(|id| keyed_row(id, &format!("key-{id}"), 1, 0))
                    .collect(),
            )
            .expect("rows");
        for _ in 0..3 {
            *segment.get_mut(EntityId::new(1)).expect("mutable") = keyed_row(1, "renamed", 2, 0);
        }
        let index = segment.key_lookup.as_ref().expect("index retained");
        assert_eq!(index.candidates("key-4096"), &[EntityId::new(4096)]);
        assert_eq!(index.mutated_candidates().count(), 1);
        assert!(index.candidates("key-1").is_empty());
        assert_eq!(keyed_probe(&segment, "renamed"), Some(EntityId::new(1)));
        assert_eq!(keyed_probe(&segment, "key-4096"), Some(EntityId::new(4096)));
        segment.delete(EntityId::new(1)).expect("delete raw row");
        assert_eq!(
            segment
                .key_lookup
                .as_ref()
                .unwrap()
                .mutated_candidates()
                .count(),
            0
        );
        assert_eq!(keyed_probe(&segment, "renamed"), None);
    }

    #[test]
    fn key_lookup_tracks_mutations_sealing_and_adoption() {
        let mut segment = GrowingSegment::new(1, "keys");
        segment
            .bulk_insert(vec![keyed_row(1, "flat", 1, 0)])
            .expect("flat row");
        segment
            .insert(keyed_row(3, "hash", 1, 0))
            .expect("hash fallback");
        segment
            .bulk_insert(vec![keyed_row(5, "gap", 1, 0)])
            .expect("bulk gap");
        assert!(segment.key_lookup.as_ref().expect("index").memory_bytes() > 0);
        assert_eq!(keyed_probe(&segment, "gap"), Some(EntityId::new(5)));
        segment
            .update(keyed_row(3, "renamed", 2, 0))
            .expect("rename key");
        assert!(
            segment.key_lookup.is_some(),
            "key replacements maintain the index"
        );
        assert_eq!(keyed_probe(&segment, "hash"), None);
        assert_eq!(keyed_probe(&segment, "renamed"), Some(EntityId::new(3)));

        *segment.get_mut(EntityId::new(3)).expect("mutable row") = keyed_row(3, "raw", 3, 0);
        assert!(
            segment.key_lookup.is_some(),
            "raw mutation preserves unaffected key candidates"
        );
        assert_eq!(keyed_probe(&segment, "renamed"), None);
        assert_eq!(keyed_probe(&segment, "raw"), Some(EntityId::new(3)));
        segment.seal().expect("seal");
        segment
            .force_update_with_metadata(&keyed_row(5, "sealed", 4, 0), &["key".into()], None)
            .expect("sealed rename");
        assert_eq!(keyed_probe(&segment, "gap"), None);
        assert_eq!(keyed_probe(&segment, "sealed"), Some(EntityId::new(5)));
        assert!(segment.force_delete(EntityId::new(1)));
        assert!(segment.force_delete(EntityId::new(3)));
        assert_eq!(keyed_probe(&segment, "flat"), None);
        assert_eq!(keyed_probe(&segment, "raw"), None);

        let mut adopted = GrowingSegment::new(2, "keys");
        segment.for_each_fast(|entity| {
            adopted.adopt_entity(entity.clone(), None);
            true
        });
        assert_eq!(keyed_probe(&adopted, "sealed"), Some(EntityId::new(5)));
        assert!(adopted.evict_entity(EntityId::new(5)));
        assert_eq!(keyed_probe(&adopted, "sealed"), None);
    }

    fn pruning_node(id: u64) -> UnifiedEntity {
        UnifiedEntity::graph_node(EntityId::new(id), "mixed", "person", Default::default())
    }

    fn pruning_edge(id: u64) -> UnifiedEntity {
        UnifiedEntity::graph_edge(
            EntityId::new(id),
            "mixed",
            "a",
            "b",
            1.0,
            Default::default(),
        )
    }

    #[test]
    fn graph_presence_covers_bulk_gaps_inserts_and_adoption() {
        let mut segment = GrowingSegment::new(1, "mixed");
        assert!(!segment.may_contain_graph_kind(GraphEntityKind::Node));
        assert!(!segment.may_contain_graph_kind(GraphEntityKind::Edge));
        segment
            .bulk_insert(vec![
                UnifiedEntity::vector(EntityId::new(1), "mixed", vec![]),
                pruning_node(2),
                pruning_edge(4),
            ])
            .expect("mixed bulk with gap");
        assert!(segment.may_contain_graph_kind(GraphEntityKind::Node));
        assert!(segment.may_contain_graph_kind(GraphEntityKind::Edge));
        segment.seal().expect("seal");
        assert!(segment.force_delete(EntityId::new(2)));
        assert!(segment.force_delete(EntityId::new(4)));
        assert!(segment.may_contain_graph_kind(GraphEntityKind::Node));
        let mut rebuilt = GrowingSegment::new(2, "mixed");
        for item in segment.iter() {
            rebuilt.adopt_entity(item.clone(), None);
        }
        assert!(!rebuilt.may_contain_graph_kind(GraphEntityKind::Node));
        assert!(!rebuilt.may_contain_graph_kind(GraphEntityKind::Edge));
        rebuilt.adopt_entity(pruning_node(5), None);
        assert!(rebuilt.may_contain_graph_kind(GraphEntityKind::Node));
        rebuilt.insert(pruning_edge(6)).expect("single edge");
        assert!(rebuilt.may_contain_graph_kind(GraphEntityKind::Edge));
    }

    #[test]
    fn graph_presence_covers_replacement_and_unrestricted_mutation() {
        for flat in [false, true] {
            for operation in 0..4 {
                let mut segment = GrowingSegment::new(1, "mixed");
                let vector = UnifiedEntity::vector(EntityId::new(1), "mixed", vec![]);
                if flat {
                    segment.bulk_insert(vec![vector]).expect("flat vector");
                } else {
                    segment.insert(vector).expect("hashmap vector");
                }
                match operation {
                    0 => segment.update(pruning_node(1)).expect("replace with node"),
                    1 => segment
                        .update_hot(pruning_node(1), &[])
                        .expect("hot replacement"),
                    2 => {
                        segment.seal().expect("seal vector");
                        segment
                            .force_update_with_metadata(&pruning_node(1), &[], None)
                            .expect("sealed replacement");
                    }
                    _ => {
                        *segment.get_mut(EntityId::new(1)).expect("mutable vector") =
                            pruning_node(1)
                    }
                }
                assert!(segment.may_contain_graph_kind(GraphEntityKind::Node));
                assert!(matches!(
                    segment.get(EntityId::new(1)).expect("node").kind,
                    EntityKind::GraphNode(_)
                ));
                if operation == 3 {
                    assert!(segment.may_contain_graph_kind(GraphEntityKind::Edge));
                }
                segment
                    .force_update_with_metadata(&pruning_edge(1), &[], None)
                    .expect("replace with edge");
                assert!(segment.may_contain_graph_kind(GraphEntityKind::Edge));
                assert!(segment.may_contain_graph_kind(GraphEntityKind::Node));
            }
        }
    }

    fn primary_key_row(id: u64, key: Value) -> UnifiedEntity {
        UnifiedEntity::new(
            EntityId::new(id),
            EntityKind::TableRow {
                table: "keys".into(),
                row_id: id,
            },
            EntityData::Row(RowData::with_names(
                vec![Value::text("payload"), key],
                vec!["payload".into(), "primary".into()],
            )),
        )
    }

    fn primary_key_probe(
        segment: &GrowingSegment,
        key: Value,
        exclude: Option<EntityId>,
    ) -> Option<EntityId> {
        segment.find_unique_key_conflict(
            &[vec!["primary".into()]],
            0,
            &[format!("{key:?}")],
            exclude,
            &|_| true,
        )
    }

    #[test]
    fn unique_key_lookup_follows_segment_mutations_and_sealing() {
        let mut segment = GrowingSegment::new(1, "keys");
        segment
            .bulk_insert(vec![primary_key_row(1, Value::Integer(10))])
            .expect("bulk row");
        let payload_bytes = segment.memory_bytes();
        assert_eq!(
            primary_key_probe(&segment, Value::Integer(10), None),
            Some(EntityId::new(1))
        );
        assert!(segment.memory_bytes() > payload_bytes);
        segment
            .insert(primary_key_row(3, Value::Integer(30)))
            .expect("hashmap fallback row");
        segment
            .bulk_insert(vec![primary_key_row(4, Value::Integer(40))])
            .expect("bulk gap row");
        assert_eq!(
            primary_key_probe(&segment, Value::Integer(40), None),
            Some(EntityId::new(4))
        );
        assert_eq!(
            primary_key_probe(&segment, Value::Integer(30), None),
            Some(EntityId::new(3))
        );
        segment
            .update_hot(primary_key_row(1, Value::Integer(11)), &["primary".into()])
            .expect("replace flat key");
        assert_eq!(segment.unique_key_lookup_bytes.load(Ordering::Relaxed), 0);
        assert_eq!(primary_key_probe(&segment, Value::Integer(10), None), None);
        assert_eq!(
            primary_key_probe(&segment, Value::Integer(11), None),
            Some(EntityId::new(1))
        );
        segment
            .delete_batch(&[EntityId::new(1), EntityId::new(3)])
            .expect("delete flat and map");
        assert_eq!(primary_key_probe(&segment, Value::Integer(11), None), None);
        assert_eq!(primary_key_probe(&segment, Value::Integer(30), None), None);
        segment.seal().expect("seal");
        assert_eq!(
            primary_key_probe(&segment, Value::Integer(40), None),
            Some(EntityId::new(4))
        );
        segment
            .force_update_with_metadata(
                &primary_key_row(4, Value::Integer(41)),
                &["primary".into()],
                None,
            )
            .expect("sealed update");
        assert_eq!(primary_key_probe(&segment, Value::Integer(40), None), None);
        assert_eq!(
            primary_key_probe(&segment, Value::Integer(41), None),
            Some(EntityId::new(4))
        );
        assert!(segment.force_delete(EntityId::new(4)));
        assert_eq!(primary_key_probe(&segment, Value::Integer(41), None), None);
    }

    #[test]
    fn unique_key_lookup_survives_mvcc_xmax_update() {
        let mut segment = GrowingSegment::new(1, "keys");
        segment
            .bulk_insert(vec![
                primary_key_row(1, Value::Integer(10)),
                primary_key_row(2, Value::Integer(20)),
            ])
            .expect("bulk rows");
        assert_eq!(
            primary_key_probe(&segment, Value::Integer(10), None),
            Some(EntityId::new(1))
        );
        let bytes_before = segment.unique_key_lookup_bytes.load(Ordering::Relaxed);
        assert!(bytes_before > 0);
        let mut retired = primary_key_row(1, Value::Integer(10));
        retired.xmax = 42;
        segment.update_hot(retired, &[]).expect("mvcc xmax update");
        assert_eq!(
            segment.unique_key_lookup_bytes.load(Ordering::Relaxed),
            bytes_before
        );
        assert_eq!(
            segment.find_unique_key_conflict(
                &[vec!["primary".into()]],
                0,
                &[format!("{:?}", Value::Integer(10))],
                None,
                &|entity| entity.xmax == 0,
            ),
            None
        );
    }

    #[test]
    fn unique_lookup_retains_all_current_definitions_and_rechecks_candidates() {
        let mut segment = GrowingSegment::new(1, "keys");
        segment
            .bulk_insert(vec![
                primary_key_row(1, Value::Integer(10)),
                primary_key_row(2, Value::Integer(20)),
            ])
            .expect("initial rows");
        let definitions = vec![
            vec!["primary".into()],
            vec!["payload".into()],
            vec!["primary".into(), "payload".into()],
        ];
        let payload = format!("{:?}", Value::text("payload"));
        assert_eq!(
            segment.find_unique_key_conflict(
                &definitions,
                1,
                std::slice::from_ref(&payload),
                None,
                &|entity| entity.id != EntityId::new(1)
            ),
            Some(EntityId::new(2))
        );
        assert_eq!(segment.unique_key_lookup.read().len(), 3);
        segment
            .insert(primary_key_row(3, Value::Integer(30)))
            .expect("append");
        assert_eq!(
            segment.find_unique_key_conflict(
                &definitions,
                2,
                &[format!("{:?}", Value::Integer(30)), payload.clone()],
                None,
                &|_| true
            ),
            Some(EntityId::new(3))
        );
        let bytes = segment.unique_key_lookup_bytes.load(Ordering::Relaxed);
        assert_eq!(
            segment.find_unique_key_conflict(
                &definitions,
                0,
                &[format!("{:?}", Value::Integer(20))],
                None,
                &|_| true
            ),
            Some(EntityId::new(2))
        );
        assert_eq!(segment.unique_key_lookup.read().len(), 3);
        assert_eq!(
            segment.unique_key_lookup_bytes.load(Ordering::Relaxed),
            bytes
        );
        let reduced = vec![vec!["payload".into()]];
        assert_eq!(
            segment.find_unique_key_conflict(&reduced, 0, &[payload], None, &|_| true),
            Some(EntityId::new(1))
        );
        assert_eq!(segment.unique_key_lookup.read().len(), 1);
        assert!(segment.unique_key_lookup_bytes.load(Ordering::Relaxed) < bytes);
    }

    #[test]
    fn unique_key_lookup_preserves_signature_semantics_and_exclusion() {
        let mut segment = GrowingSegment::new(1, "keys");
        let values = [
            Value::Float(f64::NAN),
            Value::Float(-0.0),
            Value::Float(0.0),
            Value::Integer(1),
            Value::UnsignedInteger(1),
            Value::text("1"),
        ];
        for (offset, value) in values.iter().enumerate() {
            let id = offset as u64 + 1;
            segment
                .insert(primary_key_row(id, value.clone()))
                .expect("distinct physical row");
            assert_eq!(
                primary_key_probe(&segment, value.clone(), None),
                Some(EntityId::new(id))
            );
            assert_eq!(
                primary_key_probe(&segment, value.clone(), Some(EntityId::new(id))),
                None
            );
        }
        segment
            .insert(primary_key_row(20, Value::Integer(1)))
            .expect("duplicate physical key");
        assert_eq!(
            primary_key_probe(&segment, Value::Integer(1), Some(EntityId::new(4))),
            Some(EntityId::new(20))
        );
        segment
            .entities
            .insert(EntityId::new(4), primary_key_row(4, Value::Integer(99)));
        assert_eq!(
            primary_key_probe(&segment, Value::Integer(1), Some(EntityId::new(20))),
            None
        );
        let entity = segment.get_mut(EntityId::new(4)).expect("mutable row");
        *entity = primary_key_row(4, Value::Integer(100));
        assert_eq!(
            primary_key_probe(&segment, Value::Integer(100), None),
            Some(EntityId::new(4))
        );
    }

    #[test]
    fn test_growing_segment_basic() {
        let mut segment = GrowingSegment::new(1, "test");

        let entity = UnifiedEntity::table_row(
            EntityId::new(1),
            "users",
            1,
            vec![Value::text("Alice".to_string())],
        );

        let id = segment.insert(entity).unwrap();
        assert_eq!(id, EntityId::new(1));
        assert!(segment.contains(id));

        let stats = segment.stats();
        assert_eq!(stats.entity_count, 1);
        assert_eq!(stats.row_count, 1);
    }

    #[test]
    fn test_segment_metadata() {
        let mut segment = GrowingSegment::new(1, "test");

        let entity = UnifiedEntity::table_row(
            EntityId::new(1),
            "users",
            1,
            vec![Value::text("Alice".to_string())],
        );
        segment.insert(entity).unwrap();

        let mut meta = Metadata::new();
        meta.set("role", MetadataValue::String("admin".to_string()));
        meta.set("level", MetadataValue::Int(5));

        segment.set_metadata(EntityId::new(1), meta).unwrap();

        let retrieved = segment.get_metadata(EntityId::new(1)).unwrap();
        assert_eq!(
            retrieved.get("role"),
            Some(&MetadataValue::String("admin".to_string()))
        );
    }

    #[test]
    fn test_segment_seal() {
        let mut segment = GrowingSegment::new(1, "test");

        let entity = UnifiedEntity::vector(EntityId::new(1), "embeddings", vec![0.1, 0.2, 0.3]);
        segment.insert(entity).unwrap();
        assert!(segment.state().is_writable());
        segment.seal().unwrap();
        assert_eq!(segment.state(), SegmentState::Sealed);
        let entity2 = UnifiedEntity::vector(EntityId::new(2), "embeddings", vec![0.4, 0.5, 0.6]);
        assert!(segment.insert(entity2).is_err());
    }

    #[test]
    fn test_should_seal() {
        let mut segment = GrowingSegment::new(1, "test");

        let config = SegmentConfig {
            max_entities: 2,
            ..Default::default()
        };

        assert!(!segment.should_seal(&config));

        segment
            .insert(UnifiedEntity::vector(EntityId::new(1), "v", vec![0.1]))
            .unwrap();
        assert!(!segment.should_seal(&config));

        segment
            .insert(UnifiedEntity::vector(EntityId::new(2), "v", vec![0.2]))
            .unwrap();
        assert!(segment.should_seal(&config));
    }

    #[test]
    fn test_cross_references() {
        let mut segment = GrowingSegment::new(1, "test");

        let mut entity1 = UnifiedEntity::table_row(
            EntityId::new(1),
            "hosts",
            1,
            vec![Value::text("192.168.1.1".to_string())],
        );
        entity1.add_cross_ref(CrossRef::new(
            EntityId::new(1),
            EntityId::new(2),
            "nodes",
            RefType::RowToNode,
        ));
        segment.insert(entity1).unwrap();

        let refs_from = segment.get_references_from(EntityId::new(1));
        assert_eq!(refs_from.len(), 1);
        assert_eq!(refs_from[0], (EntityId::new(2), RefType::RowToNode));

        let refs_to = segment.get_references_to(EntityId::new(2));
        assert_eq!(refs_to.len(), 1);
        assert_eq!(refs_to[0], (EntityId::new(1), RefType::RowToNode));
    }

    #[test]
    fn test_zone_predicate_uses_canonical_fallback_for_email_values() {
        let mut zone = ColZone::new(Value::Email("bravo@example.com".to_string()));
        zone.update(&Value::Email("delta@example.com".to_string()));

        let probe = Value::Email("alpha@example.com".to_string());
        assert!(ZoneColPred::Eq(&probe).can_skip(&zone));

        let in_range = Value::Email("charlie@example.com".to_string());
        assert!(!ZoneColPred::Eq(&in_range).can_skip(&zone));
    }

    #[test]
    fn sealed_zone_includes_individual_inserts_after_bulk_load() {
        let mut segment = GrowingSegment::new(1, "keys");
        segment
            .bulk_insert(vec![keyed_row(1, "one", 1, 0), keyed_row(2, "two", 1, 0)])
            .unwrap();
        segment.insert(keyed_row(9, "nine", 1, 0)).unwrap();
        segment.seal().unwrap();
        assert!(!segment.can_skip_zone_preds(&[("value", ZoneColPred::Eq(&Value::Integer(9)))]));
    }

    #[test]
    fn test_sealed_multi_zone_prunes_numeric_gap_outlier() {
        let mut segment = GrowingSegment::new(1, "test");

        for (row_id, age) in [(1_u64, 1_i64), (2, 2), (3, 3), (4, 1000)] {
            let entity = UnifiedEntity::new(
                EntityId::new(row_id),
                EntityKind::TableRow {
                    table: "users".into(),
                    row_id,
                },
                EntityData::Row(RowData::with_names(
                    vec![Value::Integer(age)],
                    vec!["age".to_string()],
                )),
            );
            segment.insert(entity).unwrap();
        }

        segment.seal().unwrap();

        let miss = Value::Integer(500);
        assert!(segment.can_skip_zone_preds(&[("age", ZoneColPred::Eq(&miss))]));

        let hit = Value::Integer(1000);
        assert!(!segment.can_skip_zone_preds(&[("age", ZoneColPred::Eq(&hit))]));

        let bytes = segment.zone_payload_bytes;
        let mut row = segment.get(EntityId::new(2)).unwrap().clone();
        row.set_xmax(7);
        segment.force_update_with_metadata(&row, &[], None).unwrap();
        assert!(
            segment.can_skip_zone_preds(&[("age", ZoneColPred::Eq(&miss))]),
            "no value has changed"
        );
        assert_eq!(segment.zone_payload_bytes, bytes);
        row.data = EntityData::Row(RowData::with_names(
            vec![miss.clone()],
            vec!["age".to_string()],
        ));
        segment.force_update_with_metadata(&row, &[], None).unwrap();
        assert!(!segment.can_skip_zone_preds(&[("age", ZoneColPred::Eq(&miss))]));
        let above = Value::Integer(1001);
        assert!(segment.can_skip_zone_preds(&[("age", ZoneColPred::Eq(&above))]));
        assert!(segment.force_delete(EntityId::new(2)));
        assert!(segment.force_update_with_metadata(&row, &[], None).is_err());
    }

    #[test]
    fn reinsert_same_entity_id_after_delete_clears_tombstone_in_hashmap_and_flat_modes() {
        let mut hm = GrowingSegment::new(1, "events");
        hm.insert(keyed_row(100, "v1", 1, 0)).unwrap();
        assert_eq!(hm.entity_count(), 1);
        assert!(hm.delete(EntityId::new(100)).unwrap());
        assert_eq!(hm.entity_count(), 0);
        assert!(hm.get(EntityId::new(100)).is_none());

        hm.insert(keyed_row(100, "v2", 2, 0)).unwrap();
        assert_eq!(hm.entity_count(), 1);
        assert!(hm.get(EntityId::new(100)).is_some());
        assert!(matches!(
            hm.insert(keyed_row(100, "dup", 3, 0)),
            Err(SegmentError::AlreadyExists(id)) if id == EntityId::new(100)
        ));
        assert!(hm.delete(EntityId::new(100)).unwrap());
        hm.insert(keyed_row(100, "v3", 4, 0)).unwrap();
        assert_eq!(hm.entity_count(), 1);
        assert!(hm.get(EntityId::new(100)).is_some());
        let mut flat = GrowingSegment::new(2, "events");
        flat.bulk_insert(vec![
            keyed_row(50, "a", 1, 0),
            keyed_row(51, "b", 2, 0),
            keyed_row(52, "c", 3, 0),
        ])
        .unwrap();
        assert_eq!(flat.entity_count(), 3);
        let deleted = flat.delete_batch(&[EntityId::new(51)]).unwrap();
        assert_eq!(deleted, vec![EntityId::new(51)]);
        assert_eq!(flat.entity_count(), 2);
        assert!(flat.get(EntityId::new(51)).is_none());

        flat.insert(keyed_row(51, "b_restored", 2, 0)).unwrap();
        assert_eq!(flat.entity_count(), 3);
        assert!(flat.get(EntityId::new(51)).is_some());
        let mut scanned = 0usize;
        flat.for_each_fast(|_| {
            scanned += 1;
            true
        });
        assert_eq!(scanned, 3);
        assert!(matches!(
            flat.insert(keyed_row(51, "dup", 2, 0)),
            Err(SegmentError::AlreadyExists(id)) if id == EntityId::new(51)
        ));
    }

    #[test]
    fn flat_soa_headers_stay_in_lockstep_and_filter_in_l2_chunks() {
        assert_eq!(std::mem::size_of::<FlatRowHeader>(), 32);
        assert_eq!(
            SOA_L2_CHUNK_ROWS * std::mem::size_of::<FlatRowHeader>(),
            64 * 1024
        );

        let mut seg = GrowingSegment::new(7, "orders");
        let rows: Vec<UnifiedEntity> = (1..=64u64)
            .map(|id| {
                let mut e = UnifiedEntity::table_row(
                    EntityId::new(id),
                    "orders",
                    id,
                    vec![Value::Integer(id as i64)],
                );
                e.xmin = id;
                e
            })
            .collect();
        seg.bulk_insert(rows).unwrap();
        assert_eq!(seg.flat_headers().len(), 64);
        for id in (2..=64u64).step_by(2) {
            assert!(seg.set_xmax_in_place_no_clone(EntityId::new(id), 100, None, false));
        }
        let mut live_ids = Vec::new();
        seg.for_each_fast_filtered(
            |hdr| hdr.xmin <= 50 && hdr.xmax == 0,
            |entity| {
                live_ids.push(entity.id.raw());
                true
            },
        );
        let expected: Vec<u64> = (1..=50u64).step_by(2).collect();
        assert_eq!(live_ids, expected);
        seg.delete_batch(&[EntityId::new(1), EntityId::new(2)])
            .unwrap();
        seg.compact_dead_tombstones(false);
        assert_eq!(seg.flat_headers().len(), 62);
        assert_eq!(seg.flat_headers()[0].id, 3);
        assert_eq!(seg.flat_headers()[0].xmax, 0);
        assert_eq!(seg.flat_headers()[1].id, 4);
        assert_eq!(seg.flat_headers()[1].xmax, 100);
    }
}
