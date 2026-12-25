//! Unified Segment System
//!
//! Implements the Growing → Sealed segment lifecycle pattern. Segments are the
//! fundamental unit of storage that handle entities of all types.
//!
//! # Write Path
//!
//! 1. WAL write (durability)
//! 2. Growing-segment entity storage in RAM (HashMap mode or flat-vector mode
//!    with epoch-published lock-free reads)
//! 3. `seal()` freezes the growing segment into a Sealed segment and builds
//!    pruning summaries over the immutable data
//!
//! # Read Path
//!
//! 1. Growing segment entity storage (most recent writes)
//! 2. Sealed segments (older, immutable, zone-map guarded)
//!
//! # Lifecycle
//!
//! ```text
//! Growing (in-memory, accepts writes)
//!    ↓ seal() when full or manually triggered
//! Sealed (immutable, zone maps built)
//!    ↓ flush() for persistence
//! Flushed (on disk, can be mmap'd)
//!    ↓ archive() for cold storage
//! Archived (compressed, infrequently accessed)
//! ```

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use super::entity::{
    CrossRef, EntityData, EntityId, EntityKind, EntityKinds, RefType, UnifiedEntity,
};
use super::metadata::{Metadata, MetadataFields, MetadataFilter, MetadataStorage};
use super::segment_graph_index::SegmentGraphIndex;
use super::segment_key_lookup::{QueueStateKey, SegmentKeyLookup};
use super::segment_unique_key::SegmentUniqueKey;
use reddb_types::value_compare::partial_compare_values;
use reddb_types::{value_to_canonical_key, CanonicalKey, Value};

/// Unique identifier for a segment
pub type SegmentId = u64;

/// Segment state in its lifecycle
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SegmentState {
    /// Accepts writes, partial/no index
    Growing,
    /// Transitioning, building indices
    Sealing,
    /// Immutable, fully indexed
    Sealed,
    /// Persisted to disk
    Flushed,
    /// Compressed, cold storage
    Archived,
}

impl SegmentState {
    /// Check if segment accepts writes
    pub fn is_writable(&self) -> bool {
        matches!(self, Self::Growing)
    }

    /// Check if segment is queryable
    pub fn is_queryable(&self) -> bool {
        !matches!(self, Self::Sealing)
    }

    /// Check if segment is immutable
    pub fn is_immutable(&self) -> bool {
        matches!(self, Self::Sealed | Self::Flushed | Self::Archived)
    }
}

/// Configuration for segments
#[derive(Debug, Clone)]
pub struct SegmentConfig {
    /// Maximum entities before auto-sealing
    pub max_entities: usize,
    /// Maximum memory bytes before auto-sealing
    pub max_bytes: usize,
    /// Maximum age in seconds before auto-sealing
    pub max_age_secs: u64,
    /// Enable vector indexing when sealed
    pub build_vector_index: bool,
    /// Enable graph indexing when sealed
    pub build_graph_index: bool,
    /// Compression level for archived segments (0-9)
    pub compression_level: u8,
}

impl Default for SegmentConfig {
    fn default() -> Self {
        Self {
            max_entities: 100_000,
            max_bytes: 256 * 1024 * 1024, // 256 MB
            max_age_secs: 3600,           // 1 hour
            build_vector_index: true,
            build_graph_index: true,
            compression_level: 6,
        }
    }
}

/// Segment statistics
#[derive(Debug, Clone, Default)]
pub struct SegmentStats {
    /// Number of entities
    pub entity_count: usize,
    /// Number of deleted entities
    pub deleted_count: usize,
    /// Approximate memory usage in bytes
    pub memory_bytes: usize,
    /// Number of vectors
    pub vector_count: usize,
    /// Number of graph nodes
    pub node_count: usize,
    /// Number of graph edges
    pub edge_count: usize,
    /// Number of table rows
    pub row_count: usize,
    /// Number of cross-references
    pub cross_ref_count: usize,
}

/// Segment error types
#[derive(Debug, Clone)]
pub enum SegmentError {
    /// Segment is not writable
    NotWritable,
    /// Entity not found
    NotFound(EntityId),
    /// Entity already exists
    AlreadyExists(EntityId),
    /// Segment is full
    Full,
    /// Invalid operation for current state
    InvalidState(SegmentState),
    /// Internal error
    Internal(String),
    /// A persisted row could not be read before its mutation was admitted.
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

/// Approximate cost of one entry in the `deleted` tombstone map: the entity
/// id and deletion ordinal plus hashbrown's control byte and load-factor slack.
///
/// Tombstones outlive the entity they bury — a sealed segment holds its
/// `deleted` map for as long as the segment lives. That map is the memory
/// consolidation reclaims even in HashMap mode, where the entity body itself
/// was already freed by `force_delete`.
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

/// Compact per-segment storage-kind index.
///
/// Most segments contain a single storage kind (e.g. `"table"`). Keeping a
/// `Homogeneous(&'static str)` tag avoids allocating a per-entity
/// `HashSet<EntityId>` (~300 KB per 25k-row segment) and removes every hash
/// lookup from `iter_kind`. Materializes `Mixed` lazily only if a second
/// distinct storage kind enters the segment.
enum SegmentKindIndex {
    Empty,
    Homogeneous(&'static str),
    Mixed(HashMap<&'static str, HashSet<EntityId>>),
}

/// A unified segment that stores all entity types
pub trait UnifiedSegment: Send + Sync {
    /// Get segment ID
    fn id(&self) -> SegmentId;

    /// Get current state
    fn state(&self) -> SegmentState;

    /// Get collection/namespace name
    fn collection(&self) -> &str;

    /// Get statistics
    fn stats(&self) -> SegmentStats;

    /// O(1) live entity count (entities minus tombstones)
    fn entity_count(&self) -> usize;

    /// Check if entity exists
    fn contains(&self, id: EntityId) -> bool;

    /// Get an entity by ID
    fn get(&self, id: EntityId) -> Option<&UnifiedEntity>;

    /// Get mutable reference to entity
    fn get_mut(&mut self, id: EntityId) -> Option<&mut UnifiedEntity>;

    /// Insert a new entity
    fn insert(&mut self, entity: UnifiedEntity) -> Result<EntityId, SegmentError>;

    /// Update an existing entity
    fn update(&mut self, entity: UnifiedEntity) -> Result<(), SegmentError>;

    /// HOT-update: like update but receives the set of field names that actually
    /// changed. Allows skipping index work when indexed columns are unaffected.
    /// Default: falls back to full update.
    fn update_hot(
        &mut self,
        entity: UnifiedEntity,
        modified_columns: &[String],
    ) -> Result<(), SegmentError> {
        let _ = modified_columns;
        self.update(entity)
    }

    /// Delete an entity
    fn delete(&mut self, id: EntityId) -> Result<bool, SegmentError>;

    /// Get metadata for an entity
    fn get_metadata(&self, id: EntityId) -> Option<Metadata>;

    /// Set metadata for an entity
    fn set_metadata(&mut self, id: EntityId, metadata: Metadata) -> Result<(), SegmentError>;

    /// Seal the segment (make immutable)
    fn seal(&mut self) -> Result<(), SegmentError>;

    /// Check if should auto-seal based on config
    fn should_seal(&self, config: &SegmentConfig) -> bool;

    /// Iterate over all entities
    fn iter(&self) -> Box<dyn Iterator<Item = &UnifiedEntity> + '_>;

    /// Iterate over entities of a specific kind
    fn iter_kind(&self, kind_filter: &str) -> Box<dyn Iterator<Item = &UnifiedEntity> + '_>;

    /// Search entities by metadata filter
    fn filter_metadata(
        &self,
        filters: &[(String, super::metadata::MetadataFilter)],
    ) -> Vec<EntityId>;
}

// ─────────────────────────────────────────────────────────────────────────────
// Zone map: per-column min/max for segment pruning
// ─────────────────────────────────────────────────────────────────────────────

/// Tracks the min and max observed `Value` for one column in a segment.
/// Used to skip segments that cannot satisfy a range or equality predicate.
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

/// Tag-only variant of `ZoneColPred` — used where the Value is stored separately.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ZoneColPredKind {
    Eq,
    Gt,
    Gte,
    Lt,
    Lte,
}

/// A predicate on a single column that can be checked against a `ColZone`.
#[derive(Debug, Clone)]
pub enum ZoneColPred<'a> {
    Eq(&'a Value),
    Gt(&'a Value),
    Gte(&'a Value),
    Lt(&'a Value),
    Lte(&'a Value),
}

impl<'a> ZoneColPred<'a> {
    /// Returns `true` when the entire segment can be skipped (no row can match).
    pub fn can_skip(&self, zone: &ColZone) -> bool {
        match self {
            // Equality: skip if val < min OR val > max
            ZoneColPred::Eq(val) => {
                compare_zone_values(val, None, &zone.min, zone.min_key.as_ref())
                    .map(|o| o == std::cmp::Ordering::Less)
                    .unwrap_or(false)
                    || compare_zone_values(val, None, &zone.max, zone.max_key.as_ref())
                        .map(|o| o == std::cmp::Ordering::Greater)
                        .unwrap_or(false)
            }
            // col > val: skip if max <= val (all rows have col ≤ val, none > val)
            ZoneColPred::Gt(val) => {
                compare_zone_values(&zone.max, zone.max_key.as_ref(), val, None)
                    .map(|o| o != std::cmp::Ordering::Greater)
                    .unwrap_or(false)
            }
            // col >= val: skip if max < val
            ZoneColPred::Gte(val) => {
                compare_zone_values(&zone.max, zone.max_key.as_ref(), val, None)
                    .map(|o| o == std::cmp::Ordering::Less)
                    .unwrap_or(false)
            }
            // col < val: skip if min >= val
            ZoneColPred::Lt(val) => {
                compare_zone_values(&zone.min, zone.min_key.as_ref(), val, None)
                    .map(|o| o != std::cmp::Ordering::Less)
                    .unwrap_or(false)
            }
            // col <= val: skip if min > val
            ZoneColPred::Lte(val) => {
                compare_zone_values(&zone.min, zone.min_key.as_ref(), val, None)
                    .map(|o| o == std::cmp::Ordering::Greater)
                    .unwrap_or(false)
            }
        }
    }
}

/// The two physical kinds used by graph materialization passes.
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

/// Maximum physical positions examined under one segment read guard.
pub const SCAN_BATCH_SIZE: usize = 256;

/// L1/L2-resident SoA visibility chunk width (`2048 × 32 B = 64 KiB`).
/// Streaming visibility and field-bloom pre-filters across `FlatRowHeader`
/// chunks fits cleanly inside L2 cache with 2 headers per 64-byte L1 line.
pub const SOA_L2_CHUNK_ROWS: usize = 2048;

/// Compact 32-byte Structure-of-Arrays (SoA) hot header mirrored alongside
/// `GrowingSegment::flat_entities` for L1/L2-friendly MVCC visibility and
/// field-bloom pre-filtering without striding across full `UnifiedEntity` rows.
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

/// Maximum distinct dirty physical IDs tracked per segment and checkpoint projection.
pub const CHECKPOINT_MUTATIONS_MAX: usize = 16_384;

#[cfg(test)]
thread_local! {
    /// Journals this thread read row by row.
    pub(crate) static CHECKPOINT_JOURNALS_READ: std::cell::Cell<usize> =
        const { std::cell::Cell::new(0) };
}

/// Stable append-only positions, bounded when a scan opens the segment. VACUUM
/// moves rows: `layout` tells whether the positions still mean the same rows.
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

/// One indexed key at a time, with an exclusive resume ID and a source-wide
/// upper bound captured before any batch. MVCC is checked during live hydration.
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

/// Contribution to the collection's current cardinality. The enclosing segment lock
/// publishes both payload and count. Bounds include removed versions conservatively.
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

/// What the entities in memory show of their collection.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ResidentSummary {
    pub kinds: EntityKinds,
    pub cross_refs: usize,
    /// How many entities had to be visited for it.
    pub visited: usize,
}

/// The sealed part of a collection's count. The writable segment maintains its
/// contribution under its existing writer lock. Sealing transfers it once.
#[derive(Default)]
pub(super) struct SealedRowCount {
    pub(super) rows: u64,
    pub(super) blocked_segments: usize,
    pub(super) xid_range: Option<(u64, u64)>,
}

/// Contiguous ID range appended into `GrowingSegment::flat_entities` when
/// parallel multi-row batch inserts arrive slightly out of ID-reservation order.
#[derive(Clone, Copy, Debug)]
struct FlatIdRun {
    base_entity_id: u64,
    flat_offset: usize,
    len: usize,
}

const FLAT_ID_RUNS_MAX: usize = 256;

/// Growing segment implementation (in-memory, writable)
pub struct GrowingSegment {
    /// Segment ID
    id: SegmentId,
    /// Collection/namespace name
    collection: String,
    /// Current state
    state: SegmentState,
    /// Creation timestamp
    created_at: u64,
    /// Last write timestamp
    last_write_at: u64,

    /// Entity storage (HashMap for random access)
    entities: HashMap<EntityId, UnifiedEntity>,
    /// Append-only positions for HashMap-resident IDs. Deleted entries stay
    /// until the segment is reclaimed; flat storage already has stable positions.
    hash_scan_ids: Vec<EntityId>,
    /// Flat entity storage for bulk inserts (no HashMap overhead, O(1) by offset)
    /// Used when entity IDs are sequential from base_entity_id
    flat_entities: Vec<UnifiedEntity>,
    /// Compact 32-byte SoA visibility/bloom headers mirroring `flat_entities`
    /// in strict lockstep (2 headers per 64 B L1 cache line, 2048 rows = 64 KiB L2).
    flat_headers: Vec<FlatRowHeader>,
    /// Base entity ID for the primary contiguous prefix of `flat_entities`.
    base_entity_id: u64,
    /// Length of the primary contiguous prefix starting at `base_entity_id`.
    flat_main_len: usize,
    /// Additional sorted contiguous ID runs appended to `flat_entities` when
    /// parallel multi-row batch writers commit out of ID-reservation order (M-14).
    flat_runs: Vec<FlatIdRun>,
    /// Index inside `flat_runs` of the run currently ending at `flat_entities.len()`.
    flat_tail_run_idx: Option<usize>,
    /// Whether flat storage is active (bulk insert mode)
    use_flat: bool,
    /// Changes when rows get other positions.
    layout: u64,
    /// Deleted entity IDs (tombstones)
    // Ordinals never change or disappear during the segment lifetime. Cursors
    // skip old tombstones but keep IDs relocated after their capture boundary.
    deleted: HashMap<EntityId, usize>,
    /// Metadata storage (type-aware)
    metadata: MetadataStorage,

    /// Lazy schema-aware unique-key lookups, independent of the legacy
    /// first-column index. Protected by the owning segment's entity lock.
    unique_key_lookup: parking_lot::RwLock<Vec<SegmentUniqueKey>>,
    unique_key_lookup_bytes: AtomicU64,
    key_lookup: Option<SegmentKeyLookup>,
    /// Shared by all segments of the collection, see `note_walk`.
    rows_walked: std::sync::Arc<AtomicU64>,
    /// Type index: homogeneous fast-path tag or lazy per-kind EntityId sets.
    kind_index: SegmentKindIndex,
    /// Conservative physical presence, independent of kind_index and MVCC.
    /// Bits only accumulate; unrestricted mutable access sets both bits.
    graph_kind_mask: u8,
    /// The kinds, and whether there was a cross reference, of all entities that
    /// have ever been here. A deletion takes nothing back.
    kinds_seen: EntityKinds,
    cross_ref_seen: bool,
    /// Retains every physical graph version until physical reclamation.
    graph_read_index: parking_lot::RwLock<Option<SegmentGraphIndex>>,
    graph_read_index_bytes: AtomicU64,
    /// Cross-reference index: source → Vec<(target, ref_type)>
    cross_ref_forward: HashMap<EntityId, Vec<(EntityId, RefType)>>,
    /// Reverse cross-reference index: target → Vec<(source, ref_type)>
    cross_ref_reverse: HashMap<EntityId, Vec<(EntityId, RefType)>>,

    /// Per-column zone maps: col_name → (min, max) for segment pruning
    col_zones: HashMap<String, ColZone>,
    zone_payload_bytes: usize,
    /// Sealed-only minmax-multi summaries built from canonical ordering.
    sealed_col_zones: HashMap<String, MultiColZone>,

    /// Sequence counter for ordering
    sequence: AtomicU64,
    /// Volatile checkpoint invalidation; never part of the storage format.
    row_count: RowCount,
    count_owner: Option<std::sync::Arc<parking_lot::Mutex<SealedRowCount>>>,
    published_count: (u64, bool),
    checkpoint_revision: u64,
    /// Disabled for non-paged (embedded/in-memory) stores that never run
    /// incremental paged delta checkpoints, saving ~0.5–0.8 MiB per collection.
    track_checkpoint_mutations: bool,
    checkpoint_mutations: std::collections::VecDeque<(u64, EntityId)>,
    // Latest revisions retain complete coverage across repeated edits of the
    // same bounded set of physical IDs, including versions removed by GC.
    checkpoint_latest_mutations: HashMap<EntityId, u64>,
    checkpoint_mutation_floor: u64,
    /// Approximate payload bytes of the entities physically resident in this
    /// segment. Resident means "still occupying memory", which includes
    /// tombstoned entities in flat mode (their slot must stay so positional
    /// lookup by `id - base_entity_id` keeps working).
    memory_bytes: AtomicU64,
    /// Payload bytes of the tombstoned entities that are still resident.
    /// `memory_bytes - dead_entity_bytes` is the live payload.
    dead_entity_bytes: u64,
    /// Count of tombstoned entities that are still resident.
    dead_resident_count: usize,

    /// Monotonic maximum `(xmin, xmax)` observed across all entities stored or
    /// stamped in this segment. Enables O(1) resident XID floor recovery (`B-72c`).
    max_observed_xid: u64,
    /// Epoch counter for lock-free reads of `flat_entities`.
    ///
    /// Updated with `Release` ordering after every flat-mode insert so that
    /// readers can safely access `flat_entities[0..published_flat_len]` by
    /// loading with `Acquire` ordering, without holding the segment RwLock.
    /// Only meaningful when `use_flat == true`; always 0 in HashMap mode.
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

    /// The entities are all of the same kind.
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

    /// Visits the live entities only if one of them may hold a cross reference,
    /// or if there have been several kinds.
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

    /// Append-only slots survive insertions, deletions and sealing. The caller
    /// owns the segment read guard and must not re-enter storage in `visit`.
    /// IDs must be hydrated through the manager: retired sources can be stale.
    pub fn scan_batch(
        &self,
        cursor: &mut SegmentScanCursor,
        before_work: &mut impl FnMut() -> bool,
        visit: &mut impl FnMut(EntityId),
    ) -> bool {
        // Only maintenance keeps a cursor while rows move, and it may see a row
        // twice. A query that holds the segment keeps its rows in place.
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
                // Unpublished consolidation eviction leaves an unused position
                // without a tombstone. It must not become a candidate later.
                None => self.get(id).is_some(),
            };
            if eligible {
                visit(id);
            }
        }
        true
    }

    /// Borrow the L1/L2-compact 32-byte SoA visibility/bloom header strip
    /// mirroring `flat_entities` (empty when flat storage is inactive).
    #[inline]
    pub fn flat_headers(&self) -> &[FlatRowHeader] {
        &self.flat_headers
    }

    /// L1/L2-resident SoA-filtered scan over the segment.
    ///
    /// Streams across `flat_headers` in `SOA_L2_CHUNK_ROWS` (`64 KiB`) L2-sized
    /// chunks so non-matching rows (e.g. invisible MVCC versions or field-bloom
    /// misses) are rejected from a 32-byte sequential strip without touching
    /// the full `UnifiedEntity` payload lines.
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

    /// Direct iteration without Box<dyn> trait dispatch. Returns false to stop early.
    /// Uses concrete iterator types to avoid heap allocation per call.
    #[inline]
    pub fn for_each_fast<F>(&self, mut f: F) -> bool
    where
        F: FnMut(&UnifiedEntity) -> bool,
    {
        self.note_full_walk();
        if self.use_flat {
            // Sequential Vec — best cache locality
            if self.deleted.is_empty() {
                for entity in &self.flat_entities {
                    if !f(entity) {
                        return false;
                    }
                }
                // Also walk the HashMap — entities added via per-row
                // `insert()` after flat mode was initialized land there.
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
            // HashMap values — random order, no boxing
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

    /// Create a new growing segment
    pub fn new(id: SegmentId, collection: impl Into<String>) -> Self {
        let now = current_unix_secs();
        let collection = collection.into();

        Self {
            id,
            key_lookup: Some(SegmentKeyLookup::for_collection(&collection)),
            collection,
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

    /// `rows` in memory are gone through one by one. Counted once for each walk,
    /// also when it stops early, so a walk pays nothing per row.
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

    /// Monotonic upper bound of `(xmin, xmax)` across all entities in this segment.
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

    /// Get next sequence number
    fn next_sequence(&self) -> u64 {
        self.sequence.fetch_add(1, Ordering::SeqCst)
    }

    /// Atomically reserve a contiguous range of `n` sequence numbers so
    /// parallel multi-row batch writers can pre-assign `sequence_id` and
    /// pre-serialize WAL records outside segment and publication locks (M-14).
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
            // Evict the least recently changed ID. A baseline before its last
            // change no longer has complete coverage and must fail closed.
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
            // Stale duplicate entries do not spend the distinct-ID budget.
            // Compact before reaching `2 * CHECKPOINT_MUTATIONS_MAX` so the
            // ring buffer never doubles past `2 * CHECKPOINT_MUTATIONS_MAX`.
            self.checkpoint_mutations.retain(|(revision, previous)| {
                self.checkpoint_latest_mutations.get(previous) == Some(revision)
            });
        }
        self.checkpoint_mutations
            .push_back((self.checkpoint_revision, id));
    }

    /// Constant-time bound for pacing. Only a fully covered suffix can use
    /// the journal cardinality. Entries predating the cut can overcount it.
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
        // The journal is in revision order, so skip what is already known.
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
            // Include conservative hash-table allocation/accounting overhead.
            + self.checkpoint_latest_mutations.capacity()
                * (std::mem::size_of::<(EntityId, u64)>() + 16)
    }

    /// Resolve `id` to its index in `flat_entities`, covering both the primary
    /// sequential run (`base_entity_id..base_entity_id + flat_main_len`) and
    /// any out-of-order contiguous batch runs in `flat_runs`.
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
                || !self
                    .key_lookup
                    .as_ref()
                    .is_none_or(|index| index.same_queue_state(old, entity))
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
        // Record before replacement, including forced sealed updates. Failed
        // updates may leave a false positive, never a false negative.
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

    /// Stamp `xmax` (or `branch_xmax`) on an existing growing-segment entity in
    /// place without cloning columns, recomputing column zones, or rebuilding
    /// value/unique/graph indexes (none of which depend on `xmax`).
    /// Caller MUST call `finish_xmax_batch()` after stamping a batch.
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

    /// Zero-clone variant of [`Self::set_xmax_in_place`] for compact bulk
    /// `DELETE` paths that log `BulkStampXmax` instead of cloning postimages.
    /// Returns `true` if `id` was present in this growing segment and stamped.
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

    /// Mark checkpoint delta tracking as overflowed in one O(1) update when a
    /// bulk mutation exceeds `CHECKPOINT_MUTATIONS_MAX`.
    pub fn mark_checkpoint_mutations_overflow(&mut self) {
        self.checkpoint_revision = self
            .checkpoint_revision
            .checked_add(1)
            .expect("segment mutation counter must not overflow");
        self.checkpoint_mutation_floor = self.checkpoint_revision;
        self.checkpoint_latest_mutations.clear();
        self.checkpoint_mutations.clear();
    }

    /// Inherent borrowed lookup on a growing segment (avoids importing `UnifiedSegment`).
    #[inline]
    pub fn get_ref(&self, id: EntityId) -> Option<&UnifiedEntity> {
        <Self as UnifiedSegment>::get(self, id)
    }

    pub fn finish_xmax_batch(&mut self) {
        self.publish_count();
        self.last_write_at = current_unix_secs();
    }

    /// Preserve the first removal order, including repeated flat deletes.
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

    /// Tombstone a flat-mode entity in place. Its slot stays so that positional
    /// lookup by `id - base_entity_id` keeps working, so its payload keeps
    /// costing memory until consolidation merges the segment away.
    ///
    /// Returns `false` when the entity was already tombstoned.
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

    /// Remove a HashMap-resident entity. The payload is freed immediately; only
    /// the tombstone survives, and consolidation reclaims that.
    ///
    /// Returns `false` when the entity is not present.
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

    /// Batch-delete entities regardless of seal state (used by MVCC VACUUM
    /// reclamation on sealed segments). Calls `invalidate_unique_key_lookup()`
    /// and `publish_count()` once per batch instead of per entity.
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

    /// Update memory estimate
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

    /// Boot-time representation compaction. The manager proves exclusive
    /// ownership before calling this; published segments are never rewritten.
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

    /// Rows stored by position only, and the most values one of them holds.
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

    /// Give every positional row the names in `schema`. The summaries were
    /// built without these columns, so add the rows to them.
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

    /// This segment's approximate resident bytes. One relaxed load — the
    /// arena's contribution to the shared accounting pool (ADR 0073 §2).
    /// Unlike `stats()` this never walks the entity map, so a stats reader
    /// does not pay `O(entities)` to observe memory.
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

    /// Release a resident entity's payload from the memory estimate. Only for
    /// paths that physically drop the entity (HashMap removal, eviction).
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

    /// Entities physically present, live or tombstoned-but-resident.
    pub fn resident_entity_count(&self) -> usize {
        self.flat_entities.len() + self.entities.len()
    }

    /// Entities visible to readers.
    pub fn live_entity_count(&self) -> usize {
        self.resident_entity_count()
            .saturating_sub(self.dead_resident_count)
    }

    pub(crate) fn is_tombstoned(&self, id: EntityId) -> bool {
        self.deleted.contains_key(&id)
    }

    /// Tombstones this segment carries — including the ones whose entity body
    /// was already freed. The set itself is what leaks without consolidation.
    pub fn tombstone_count(&self) -> usize {
        self.deleted.len()
    }

    /// Approximate bytes this segment holds: resident entity payloads plus the
    /// tombstone set.
    pub fn resident_bytes(&self) -> u64 {
        self.memory_bytes() + self.deleted.len() as u64 * TOMBSTONE_ENTRY_BYTES
    }

    /// Bytes a consolidation of this segment would return to the budget: the
    /// payloads of resident tombstones plus the tombstone set that buries them.
    pub fn reclaimable_bytes(&self) -> u64 {
        self.dead_entity_bytes + self.deleted.len() as u64 * TOMBSTONE_ENTRY_BYTES
    }

    /// Snapshot the ids of every live entity, in iteration order.
    ///
    /// Consolidation copies a segment across several maintenance ticks, so it
    /// needs a stable cursor into the segment that survives concurrent
    /// tombstoning. Ids are stable; iteration position is not.
    pub fn live_entity_ids(&self) -> Vec<EntityId> {
        let mut ids = Vec::with_capacity(self.live_entity_count());
        self.for_each_fast(|entity| {
            ids.push(entity.id);
            true
        });
        ids
    }

    /// Move an existing entity into a writable segment without assigning a
    /// new sequence identity. A pending update's preimage must still match
    /// its durable checkpoint after the MVCC delete stamp is normalized.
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

    /// Bulk private snapshot adoption (`B-72c`): adopts a collection chunk under
    /// one exclusive lock, populating contiguous ascending ID runs directly into
    /// `flat_entities` + `flat_headers` (and falling back to pre-reserved
    /// `HashMap` storage for arbitrary/fragmented ID orders) while accumulating
    /// columnar zone summaries with zero per-cell `String` allocations.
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

        // Detect homogeneous primary schema from the first positional row so we
        // can skip linear schema scans (`"key"`, `"kind"`, `"__moderation_status"`)
        // on every row that shares that schema via `Arc::ptr_eq`.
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

        // Check whether a fresh segment can adopt the batch straight into flat
        // SoA storage (single contiguous run or <= FLAT_ID_RUNS_MAX sorted runs).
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

    /// Take an entity from another segment, preserving its identity.
    ///
    /// Unlike `insert`, this keeps `sequence_id` — the merged segment is the
    /// same rows, not new ones, and callers (`physical_collection_roots`, MVCC
    /// ordering) read that field. All derived structures are rebuilt: kind
    /// index, primary-key index, cross-reference forward/reverse indexes, and
    /// per-column zone maps.
    pub fn adopt_entity(&mut self, entity: UnifiedEntity, metadata: Option<Metadata>) {
        let id = entity.id;

        // Keep the sequence counter ahead of every adopted entity, so a later
        // insert into this segment cannot re-issue a live sequence number.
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

    /// Adopt a freshly materialized-and-updated backed entity directly into
    /// this writable segment while marking it dirty for sparse checkpoints
    /// (`B-35c`), avoiding a throwaway cold decode + insert + overwrite cycle.
    pub fn adopt_dirty_entity(&mut self, entity: UnifiedEntity, metadata: Option<Metadata>) {
        let id = entity.id;
        self.mark_checkpoint_entity_dirty(id);
        self.adopt_entity(entity, metadata);
        self.last_write_at = current_unix_secs();
    }

    /// Physically remove an entity without leaving a tombstone.
    ///
    /// Only legal on a segment nobody can see yet — the half-built merged
    /// segment, when the swap discovers a copied row was deleted from its
    /// source mid-consolidation. A tombstone here would defeat the whole point.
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

    /// Reserve capacity for `additional` flat entities without full 2× doubling
    /// slack on large segments (once capacity >= 4,096, grows by max(additional,
    /// capacity / 8)), keeping O(N) amortized copies while cutting unused slot
    /// waste on 25k+ bulk loads by ~0.8–1.1 MiB.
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

    /// Estimate memory for an entity
    fn estimate_entity_size(entity: &UnifiedEntity) -> usize {
        super::memory_size::entity_bytes(entity)
    }

    /// Update per-column zone maps from a newly inserted entity's fields.
    ///
    /// Handles both insert paths:
    /// - **Named** (`row.named`): individual inserts where fields are a `HashMap<String, Value>`
    /// - **Positional** (`row.columns` + `row.schema`): bulk-inserted entities stored as `Vec<Value>`
    ///   keyed by the shared schema. Previously this path was silently skipped, meaning zone maps
    ///   were always empty for bulk-loaded tables and segment pruning never fired.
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
        // Borrow values from the segment while building its summaries. Only the
        // bounds retained by a sealed interval need an owned copy.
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

    /// Returns `true` when this segment can be entirely skipped for the given predicates.
    /// A segment is skipped only if ALL predicates say so (conservative: any non-skippable
    /// predicate forces the scan to proceed).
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
                    return true; // ONE predicate suffices to skip
                }
            }
        }
        false
    }

    /// Record one entity's storage kind into `self.kind_index`, promoting from
    /// `Homogeneous` to `Mixed` lazily only if a second distinct kind appears.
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
                // The batch is indexed before being appended to either backing
                // store. At the first change of kind its prefix is homogeneous.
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

    /// Index an entity
    fn index_entity(&mut self, entity: &UnifiedEntity, in_hash_map: bool) {
        self.observe_entity_xid(entity);
        // Low-level callers can reuse a flat slot or a tombstone. Their ID
        // then hides multiple physical bodies from the ordinary iterator.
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
        // Kind index (zero-allocation homogeneous fast path)
        self.record_kind_one(entity.kind.storage_type(), entity.id);

        // Cross-reference indices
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

    /// The owning segment read lock keeps candidates stable. Callers must not
    /// re-enter storage in `visit`; collect IDs and evaluate RLS after unlocking.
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
                // Only unrestricted structural mutation invalidates the index.
                // A stopped rebuild is discarded, never published partially.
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

    /// Collect at most SCAN_BATCH_SIZE physical index entries without payload
    /// copies. Resume by key seek, never by rescanning an already consumed prefix.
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

    /// Probe one declared UNIQUE/PRIMARY KEY against physical rows. Cache all
    /// current definitions together so alternating constraints never rebuilds
    /// the same segment. Schema changes replace the set; mutations invalidate it.
    /// The caller owns MVCC conflict policy and null-key admission.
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

    /// Only matching-key candidates reach `visible`; no result vector or row clones.
    /// Raw mutable rows are rechecked alongside indexed candidates.
    pub fn find_key_entity(
        &self,
        key: &str,
        newest: bool,
        visible: &mut impl FnMut(&UnifiedEntity) -> bool,
    ) -> Option<&UnifiedEntity> {
        // Writers may temporarily take the index while updating its candidates,
        // but publish it again before releasing their exclusive segment guard.
        let index = self
            .key_lookup
            .as_ref()
            .expect("segment owns its key index");
        self.find_key_candidate(index, key, newest, visible)
    }

    /// Visit every row of `key`. Rows without column names have it in the
    /// column `position`; only a segment that may hold such rows is read whole.
    pub(crate) fn for_each_key_entity(
        &self,
        key: &str,
        position: Option<usize>,
        visit: &mut impl FnMut(&UnifiedEntity),
    ) {
        let index = self
            .key_lookup
            .as_ref()
            .expect("segment owns its key index");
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
            // Fingerprint collisions must never become logical-key matches.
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

    /// Visit the rows that `find` can mean, and rows changed through raw access.
    /// The caller checks each of them.
    pub(crate) fn visit_queue_state(
        &self,
        find: QueueStateKey<'_>,
        visit: &mut impl FnMut(&UnifiedEntity),
    ) {
        let index = self
            .key_lookup
            .as_ref()
            .expect("segment owns its key index");
        self.note_walk(index.mutated_candidates().len());
        for id in index
            .queue_state_candidates(find)
            .iter()
            .chain(index.mutated_candidates())
        {
            if let Some(entity) = self.get(*id) {
                visit(entity);
            }
        }
    }

    /// Visit only the requested producer key or expired dedup rows. Recheck
    /// original strings after hashing, including rows changed through raw access.
    pub fn visit_queue_dedup(
        &self,
        queue: &str,
        key: Option<&str>,
        now: u64,
        visit: &mut impl FnMut(&UnifiedEntity) -> bool,
    ) -> bool {
        let index = self
            .key_lookup
            .as_ref()
            .expect("segment owns its key index");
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
        self.note_walk(index.mutated_candidates().len());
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

    /// Check whether an early-exit probe key exists in this segment.
    pub fn may_contain_exact_key(&self, key: &[u8]) -> bool {
        if let Some(id) = entity_id_from_probe_key(key) {
            return self.has_live_entity(id);
        }
        // Conservative for non-rid probe keys (never produce false negatives).
        true
    }

    /// Remove entity from indices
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
        // Kind index
        if let SegmentKindIndex::Mixed(map) = &mut self.kind_index {
            if let Some(set) = map.get_mut(entity.kind.storage_type()) {
                set.remove(&entity.id);
            }
        }

        // Cross-reference indices
        self.cross_ref_forward.remove(&entity.id);
        // Note: reverse refs from this entity still need cleanup
    }

    /// Selective re-index for updates.
    ///
    /// Skips index work that is not needed:
    /// - `kind_index`: entity kind is immutable, so remove+reinsert is always
    ///   a no-op; we skip it entirely and keep the existing entry.
    /// - `cross_ref`: only rebuilt when the refs actually differ.
    fn reindex_for_update(
        &mut self,
        old: &UpdateIndexSnapshot,
        new: &UnifiedEntity,
        _modified_columns: Option<&[String]>,
    ) {
        // cross_ref: only rebuild when refs actually changed
        let new_refs = new.cross_refs();
        if old.cross_refs.as_slice() != new_refs {
            // Remove stale forward refs
            self.cross_ref_forward.remove(&new.id);
            // Prune stale entries from reverse index
            for cross_ref in &old.cross_refs {
                if let Some(rev) = self.cross_ref_reverse.get_mut(&cross_ref.target) {
                    rev.retain(|(src, _)| *src != new.id);
                }
            }
            // Add new refs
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

    /// Get entities referencing the given entity
    pub fn get_references_to(&self, id: EntityId) -> Vec<(EntityId, RefType)> {
        self.cross_ref_reverse.get(&id).cloned().unwrap_or_default()
    }

    /// Get entities referenced by the given entity
    pub fn get_references_from(&self, id: EntityId) -> Vec<(EntityId, RefType)> {
        self.cross_ref_forward.get(&id).cloned().unwrap_or_default()
    }

    /// Get age in seconds
    pub fn age_secs(&self) -> u64 {
        let now = current_unix_secs();
        now.saturating_sub(self.created_at)
    }

    /// Get time since last write
    pub fn idle_secs(&self) -> u64 {
        let now = current_unix_secs();
        now.saturating_sub(self.last_write_at)
    }

    /// If `ids` matches a contiguous slice inside `flat_entities` (the 99.99%
    /// bulk-insert case), return that slice directly for lock-free parallel WAL
    /// serialization without per-row segment lookups.
    pub fn flat_slice_for_contiguous_ids(&self, ids: &[EntityId]) -> Option<&[UnifiedEntity]> {
        if !self.use_flat || ids.is_empty() {
            return None;
        }
        let first = ids[0].raw();
        let start = self.flat_index(ids[0])?;
        let end = start.checked_add(ids.len())?;
        let slice = self.flat_entities.get(start..end)?;
        // Spot-check first/last and verify monotonicity of ids + stored slice.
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

    /// Turbo bulk insert — minimal allocations per entity.
    ///
    /// Optimizations vs normal insert:
    /// - Skips cross-refs
    /// - Resolves kind_index once per consecutive run of the same storage type
    /// - Pre-allocates kind_index HashSet
    /// - Skips contains_key check (caller guarantees unique IDs)
    /// - Uses Relaxed ordering for sequence counter
    pub fn bulk_insert(
        &mut self,
        entities: Vec<UnifiedEntity>,
    ) -> Result<Vec<EntityId>, SegmentError> {
        self.bulk_insert_inner(entities, false)
    }

    /// Variant of [`Self::bulk_insert`] that preserves caller-reserved
    /// `sequence_id` values (pre-assigned via `reserve_sequence_range` so WAL
    /// records can be serialized in parallel outside locks) and advances the
    /// segment's sequence watermark past them (M-14).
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
        // Batch checkpoint dirty-ID tracking: when a bulk batch exceeds
        // `CHECKPOINT_MUTATIONS_MAX`, evicting the excess entries one-by-one
        // wastes HashMap operations on IDs the journal cannot retain.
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

        // A collection may receive a mixed-model batch. Index each item's actual
        // type while retaining batched lookup/reservation for homogeneous input.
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

        // Use flat storage (Vec) instead of HashMap — saves ~80 bytes/entity overhead
        if self.flat_entities.is_empty() && self.entities.is_empty() {
            // First bulk insert: initialize flat storage
            self.base_entity_id = entities.first().map(|e| e.id.raw()).unwrap_or(0);
            self.flat_main_len = 0;
            self.flat_runs.clear();
            self.flat_tail_run_idx = None;
            self.use_flat = true;
        }

        // Track streaming (min, max) ColZone per column position instead of
        // cloning every cell into `Vec<Vec<Value>>`. A 25k × 15-col batch now
        // clones only O(log N) boundary updates instead of 375k values.
        let mut columnar_zones: Vec<Option<ColZone>> = Vec::new();
        let mut columnar_schema: Option<std::sync::Arc<Vec<String>>> = None;
        // Named-row fallback (non-prevalidated path) keeps streaming per-column
        // zones keyed by column name when rows do not share a schema.
        let mut named_zones: HashMap<String, ColZone> = HashMap::new();

        // Payload bytes for the whole batch, applied with one atomic add.
        // `bulk_insert` used to skip memory tracking entirely, which left the
        // budget blind to the rows that dominate a bulk-loaded store — and
        // blind to what consolidation reclaims from them.
        let mut batch_bytes: usize = 0;

        if self.use_flat {
            // Check whether the entire batch forms a contiguous ID range that can
            // append directly into `flat_entities` either on the primary run, by
            // extending the tail run, or as a new sorted `FlatIdRun` (keeps parallel
            // multi-row batch inserts 100% in flat SoA storage without wedging).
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
            // Fallback to HashMap for non-sequential inserts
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

        // Apply the accumulated streaming zone summaries.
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

        // Publish the new flat length so lock-free readers can see the new entities.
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

    /// Delete from this segment regardless of its seal state.
    /// Used to mutate sealed segments when DELETE touches bulk-inserted entities.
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

    /// Whether the memory of the deleted rows is worth moving the others.
    pub(crate) fn many_rows_deleted(&self) -> bool {
        self.dead_resident_count >= 1_000
            && self.dead_resident_count >= self.resident_entity_count() / 4
    }

    /// The main run and the further runs of rows with these ascending IDs, or
    /// `None` if the rows must be in the hash map. A run for every row still
    /// needs less memory than a hash map, which would exist next to the rows
    /// until all are moved.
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

    /// Store all rows of the segment in flat storage, with a layout of
    /// [`flat_layout`](Self::flat_layout) for their IDs.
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

    /// Move the rows out of the hash map, which needs a fifth more memory for
    /// each. The start of a server puts them there one by one.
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

    /// Physically reclaim tombstoned flat slots and shrink container excess
    /// capacity (invoked by `VACUUM FULL`). Preserves all live entities,
    /// derived indexes, and memory accounting.
    pub fn compact_dead_tombstones(&mut self, clear_checkpoint_mutations: bool) {
        if self.has_deleted_rows() {
            self.layout += 1;
            // In place where possible: VACUUM must work on a server that has
            // little memory left.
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
                let mut rebuilt = SegmentKeyLookup::for_collection(&self.collection);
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

    /// Update an entity in this segment regardless of its seal state.
    /// Used to mutate sealed segments when UPDATE touches bulk-inserted entities.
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

    /// The intervals of a sealed segment cover the values it was sealed with.
    /// A column that gets another value goes back to its plain lower and upper
    /// bound, which every change widens.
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
        // The caller can replace the kind through this reference. Conservatively
        // disable both graph pruning passes until a new segment is rebuilt.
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

        // If `id` occupies a flat-mode slot, distinguish a live duplicate from
        // a previously tombstoned slot being re-inserted (e.g. range snapshot
        // restore or replication catch-up after local eviction).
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

        // Assign sequence ID
        entity.sequence_id = self.next_sequence();

        // Estimate and track memory
        let size = Self::estimate_entity_size(&entity);
        self.add_memory(size);

        // Append sequential single-row inserts directly into `flat_entities`
        // once flat mode is active, avoiding `self.entities` HashMap overhead
        // for post-bulk OLTP inserts and MVCC update versions.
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

        // Index the entity
        self.index_entity(&entity, !append_flat);

        // Update column zone maps for range-based segment pruning
        self.update_col_zones_from_entity(&entity);

        // Store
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

        // Update write timestamp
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

        // For flat storage, use tombstone (don't remove from Vec to keep indices valid)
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

        // Build indices on the sealed data:
        // - HNSW/IVF for vectors (future)
        // - B-tree for sorted access (future)
        // - Inverted index for text search (future)
        self.rebuild_sealed_col_zones();

        self.state = SegmentState::Sealed;
        Ok(())
    }

    fn should_seal(&self, config: &SegmentConfig) -> bool {
        // Check entity count across both HashMap and flat-mode storage.
        let live_entities = self.entities.len()
            + self
                .flat_entities
                .len()
                .saturating_sub(self.dead_resident_count);
        if live_entities >= config.max_entities {
            return true;
        }

        // Check memory usage
        if self.memory_bytes.load(Ordering::Relaxed) as usize >= config.max_bytes {
            return true;
        }

        // Check age
        if self.age_secs() >= config.max_age_secs {
            return true;
        }

        false
    }

    fn iter(&self) -> Box<dyn Iterator<Item = &UnifiedEntity> + '_> {
        self.note_full_walk();
        let base: Box<dyn Iterator<Item = &UnifiedEntity>> = if self.use_flat {
            // Chain flat entities (from bulk_insert) with any entities
            // that landed in the HashMap via per-row `insert()` after
            // flat mode was activated.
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
        // For growing segments, we iterate and filter. In flat mode the
        // IDs live in `flat_entities`, not `entities`, so chain both.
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

// Implement the std::sync::Arc<parking_lot::RwLock<GrowingSegment>> as UnifiedSegment
// This is needed because we store growing segments in the sealed list after sealing
impl UnifiedSegment for std::sync::Arc<parking_lot::RwLock<GrowingSegment>> {
    fn id(&self) -> SegmentId {
        self.read().id()
    }

    fn state(&self) -> SegmentState {
        self.read().state()
    }

    fn collection(&self) -> &str {
        // This is a limitation - we'd need to store collection in the Arc wrapper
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
        // This is tricky with RwLock - we can't return a reference
        // In production, we'd use a different approach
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
        // Cannot return iterator with RwLock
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
        // An export is inserted, updated after delivery, then acknowledged.
        // GC removes its superseded physical versions. These are 5,100
        // distinct IDs, even though their mutation count exceeds the bound.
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
        // Worst-case memory scales linearly with `CHECKPOINT_MUTATIONS_MAX`:
        // `<= 2 * MAX` VecDeque entries (16 B) plus a power-of-two HashMap
        // table (`< 2 * MAX` slots * 32 B) = `<= 96 B` per distinct dirty ID
        // (`1.5 MiB` at `CHECKPOINT_MUTATIONS_MAX = 16_384`).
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

        // A bucket collision narrows candidates, but cannot change key equality.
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
        // Deletion must not erase presence; reconstruction may safely tighten it.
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

        // MVCC UPDATE marks `xmax` on the old version without changing its
        // unique columns: the cached lookup must remain intact.
        let mut retired = primary_key_row(1, Value::Integer(10));
        retired.xmax = 42;
        segment.update_hot(retired, &[]).expect("mvcc xmax update");
        assert_eq!(
            segment.unique_key_lookup_bytes.load(Ordering::Relaxed),
            bytes_before
        );
        // Live probe filters out the retired version via `reserves_key`.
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
        // Candidate fingerprints are not equality proof: simulate a stale or
        // colliding entry by changing its row without the normal invalidation.
        segment
            .entities
            .insert(EntityId::new(4), primary_key_row(4, Value::Integer(99)));
        assert_eq!(
            primary_key_probe(&segment, Value::Integer(1), Some(EntityId::new(20))),
            None
        );
        // Public mutable access must invalidate before handing out the row.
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

        // Can write before sealing
        assert!(segment.state().is_writable());

        // Seal the segment
        segment.seal().unwrap();
        assert_eq!(segment.state(), SegmentState::Sealed);

        // Cannot write after sealing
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
        // 1. HashMap mode: delete -> re-insert -> delete -> re-insert must stay visible & countable.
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

        // 2. Flat mode (activated by bulk_insert): tombstoned flat slot must
        //    re-accept the same EntityId cleanly in place with exact count & scan!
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
        // Live duplicate in flat mode must still reject with AlreadyExists.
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

        // Stamp xmax on even rows and verify SoA header updates in lockstep.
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

        // Compact dead tombstones preserves SoA header lockstep.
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
