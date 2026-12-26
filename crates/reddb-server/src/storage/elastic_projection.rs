//! Journal-repaired narrow SQL projection accelerator (`M-14` Stage 2).
//!
//! Stores disposable, fixed-width `64 B` projected rows (`1,024` rows per
//! `64 KiB` [`ElasticTile`], zero tail slack) for repeated unfiltered backed
//! single-column `GROUP BY` numeric aggregations, backed by [`ElasticSlabPool`].
//!
//! # Production Invariants
//! 1. **Zero references to `backing.source`**: certified cuts store only copied
//!    value-type metadata (`sealed_primary_image: (u32, [u8; 32])`,
//!    `backing_revision`, `format_version`, `total_base_entities`, `ddl_epoch`,
//!    `schema_fingerprint`, and sorted `removed_ids`). Never holds an `Arc` or
//!    `Weak` reference to `backing.source`, so `SegmentManager::backing_is_free`
//!    and incremental delta checkpoints remain completely unimpeded.
//! 2. **Bitmap-free hot scan + single-pass journal repair**: dirty bitmaps
//!    (`[u64; 16]` per dirty tile) are constructed ONLY during a repair pass
//!    from `SegmentManager::checkpoint_mutations_since`, enumerated with
//!    `trailing_zeros()` and `word &= word - 1`, applied exclusively to freshly
//!    pre-charged replacement [`ElasticTileMut`] slabs, and discarded before
//!    publication. Hot scans run linearly over clean `64 B` rows with zero
//!    dirty-mask checks and zero B-tree / `RER2` decoding.
//! 3. **Exact MVCC & fail-closed safety**: every projected row carries its
//!    exact `(entity_id, xmin, xmax)` and evaluates full MVCC visibility
//!    (`visibility_check`, `is_aborted`, `hides_contested_predecessor`) on
//!    every scan. RLS, dynamic PII masking, timed visibility/TTL, branches,
//!    transaction-local writes, SSI readers, unsupported types, or tight memory
//!    headroom bypass immediately to the exact reader.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Instant;

use parking_lot::Mutex;
use reddb_engine::storage::collection_read::BorrowedRecordPayload;
use reddb_engine::storage::entity::{EntityId, UnifiedEntity};
use reddb_engine::storage::entity_codec::{
    GroupAggProjectionSpec, LeafVocabCache, ProjectedRowOutcome, MAX_PROJECTED_AGG_SLOTS,
};
use reddb_engine::storage::error::StoreError;
use reddb_engine::storage::manager::{PinnedBackingView, SegmentManager};
use reddb_engine::transaction::read::SnapshotContext;
use reddb_file::native_value::BorrowedGroupValue;
use reddb_types::Value;

use crate::api::RedDBError;
use crate::storage::elastic_slab::{
    ElasticBoundaryTag, ElasticBytesGuard, ElasticModelKind, ElasticSlabPool, ElasticTile,
    ElasticTileMut, ELASTIC_TILE_BYTES,
};

/// Maximum numeric value columns materialized inside one `64 B` [`CompactProjRow`].
pub const MAX_ELASTIC_AGG_SLOTS: usize = 3;

/// Fixed byte width of one projected row (`64 B` = one CPU cache line).
pub const COMPACT_PROJ_ROW_BYTES: usize = 64;

/// Exact number of [`CompactProjRow`] entries per `64 KiB` [`ElasticTile`]
/// (`65,536 / 64 = 1,024`, zero tail slack).
pub const ROWS_PER_ELASTIC_TILE: usize = ELASTIC_TILE_BYTES / COMPACT_PROJ_ROW_BYTES;

const _: () = assert!(std::mem::size_of::<CompactProjRow>() == COMPACT_PROJ_ROW_BYTES);
const _: () = assert!(ELASTIC_TILE_BYTES.is_multiple_of(COMPACT_PROJ_ROW_BYTES));
const _: () = assert!(ROWS_PER_ELASTIC_TILE == 1024);

/// Default minimum repeat observations on the same `(collection, spec, cut)`
/// before building a projection (keeps one-off ad-hoc scans at zero build cost).
const DEFAULT_MIN_OBSERVATIONS_TO_BUILD: u32 = 2;

/// Minimum backed rows required before caching a projection in production.
const DEFAULT_MIN_BACKED_ROWS: u64 = 1_024;

/// Maximum distinct changed physical IDs eligible for sparse bitmap repair
/// before preferring full refill or exact fallback.
const REPAIR_MAX_DIRTY_ROWS: usize = 16_384;

/// Maximum bounded micro-catch-up passes executed at the end of a full
/// projection build when concurrent background MVCC reclamation or sparse
/// writes advance `checkpoint_revisions` / `backing_removed_rows` mid-scan.
const MAX_BUILD_CATCHUP_PASSES: usize = 3;

/// Locks shared by all projections for repairing one after another.
const REPAIR_TURNS: usize = 16;

/// Dirty-row percentage threshold (`>= 35%`) at which full refill beats sparse
/// tile-by-tile repair.
const REPAIR_DENSE_THRESHOLD_PCT: usize = 35;

/// Cap on interned distinct text group keys per projection generation so high-
/// cardinality string groupings fail closed cleanly without bloating metadata.
const MAX_INTERNED_TEXT_GROUPS: usize = 65_536;

/// Cap on total cached projection artifacts retained simultaneously.
const MAX_CACHED_PROJECTIONS: usize = 32;

/// Minimum projected rows before fanning out clean integer tile scans across
/// multiple HTAP workers.
const PARALLEL_TILE_SCAN_MIN_ROWS: usize = 16_384;

const FLAG_PRESENT: u64 = 1 << 0;
const GROUP_KIND_SHIFT: u32 = 1;
const GROUP_KIND_MASK: u64 = 0b111;
const GROUP_KIND_NULL: u64 = 0;
const GROUP_KIND_BOOL: u64 = 1;
const GROUP_KIND_INT: u64 = 2;
const GROUP_KIND_BIGINT: u64 = 3;
const GROUP_KIND_UINT: u64 = 4;
const GROUP_KIND_TEXT: u64 = 5;

const AGG_VALID_SHIFT: u32 = 4; // bits 4, 5, 6
const AGG_IS_INT_SHIFT: u32 = 7; // bits 7, 8, 9
const AGG_IS_BIGINT_SHIFT: u32 = 10; // bits 10, 11, 12
const AGG_IS_UINT_SHIFT: u32 = 13; // bits 13, 14, 15

/// Fixed-width `64 B` cache-line-aligned projected row packed inside `64 KiB`
/// [`ElasticTile`] slabs (`1,024` rows/tile).
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CompactProjRow {
    pub entity_id: u64,
    pub xmin: u64,
    pub xmax: u64,
    /// `i64` for `Int`/`BigInt`, `0/1` for `Bool`, `u64 as i64` for `UInt`,
    /// `u32` dictionary index for `Text`, `0` for `Null`.
    pub group_raw: i64,
    /// Up to 3 projected numeric columns: exact `i64 as u64` when the
    /// corresponding `AGG_IS_INT` bit is set, or `f64::to_bits()` otherwise.
    pub val_bits: [u64; MAX_ELASTIC_AGG_SLOTS],
    /// Bit 0: present (`false` for removed / moderation-hidden slots).
    /// Bits 1..4: `GROUP_KIND_*`.
    /// Bits 4..7: `agg_valid` mask for slots `0..3`.
    /// Bits 7..10: `agg_is_int` mask for slots `0..3`.
    /// Bits 10..13 and 13..16: which of those integers are stored as `BIGINT`
    /// and as unsigned, for answers that return a stored value.
    pub flags: u64,
}

impl CompactProjRow {
    #[inline]
    pub const fn absent(entity_id: u64) -> Self {
        Self {
            entity_id,
            xmin: 0,
            xmax: 0,
            group_raw: 0,
            val_bits: [0; MAX_ELASTIC_AGG_SLOTS],
            flags: 0,
        }
    }

    #[inline]
    pub const fn is_present(self) -> bool {
        (self.flags & FLAG_PRESENT) != 0
    }

    #[inline]
    pub const fn group_kind(self) -> u64 {
        (self.flags >> GROUP_KIND_SHIFT) & GROUP_KIND_MASK
    }

    #[inline]
    pub const fn agg_is_valid(self, slot: usize) -> bool {
        ((self.flags >> (AGG_VALID_SHIFT + slot as u32)) & 1) != 0
    }

    #[inline]
    pub const fn agg_is_int(self, slot: usize) -> bool {
        ((self.flags >> (AGG_IS_INT_SHIFT + slot as u32)) & 1) != 0
    }

    #[inline]
    pub fn agg_as_f64(self, slot: usize) -> Option<f64> {
        if !self.agg_is_valid(slot) {
            return None;
        }
        if self.agg_is_int(slot) {
            Some((self.val_bits[slot] as i64) as f64)
        } else {
            Some(f64::from_bits(self.val_bits[slot]))
        }
    }

    #[inline]
    pub fn agg_as_value(self, slot: usize) -> Value {
        if !self.agg_is_valid(slot) {
            return Value::Null;
        }
        let has = |shift: u32| (self.flags >> (shift + slot as u32)) & 1 != 0;
        if has(AGG_IS_BIGINT_SHIFT) {
            Value::BigInt(self.val_bits[slot] as i64)
        } else if has(AGG_IS_UINT_SHIFT) {
            Value::UnsignedInteger(self.val_bits[slot])
        } else if self.agg_is_int(slot) {
            Value::Integer(self.val_bits[slot] as i64)
        } else {
            Value::Float(f64::from_bits(self.val_bits[slot]))
        }
    }

    #[inline]
    pub fn encode_into(&self, dst: &mut [u8]) {
        debug_assert_eq!(dst.len(), COMPACT_PROJ_ROW_BYTES);
        dst[0..8].copy_from_slice(&self.entity_id.to_ne_bytes());
        dst[8..16].copy_from_slice(&self.xmin.to_ne_bytes());
        dst[16..24].copy_from_slice(&self.xmax.to_ne_bytes());
        dst[24..32].copy_from_slice(&self.group_raw.to_ne_bytes());
        dst[32..40].copy_from_slice(&self.val_bits[0].to_ne_bytes());
        dst[40..48].copy_from_slice(&self.val_bits[1].to_ne_bytes());
        dst[48..56].copy_from_slice(&self.val_bits[2].to_ne_bytes());
        dst[56..64].copy_from_slice(&self.flags.to_ne_bytes());
    }

    #[inline]
    pub fn decode_from(src: &[u8]) -> Self {
        debug_assert_eq!(src.len(), COMPACT_PROJ_ROW_BYTES);
        Self {
            entity_id: u64::from_ne_bytes(src[0..8].try_into().unwrap()),
            xmin: u64::from_ne_bytes(src[8..16].try_into().unwrap()),
            xmax: u64::from_ne_bytes(src[16..24].try_into().unwrap()),
            group_raw: i64::from_ne_bytes(src[24..32].try_into().unwrap()),
            val_bits: [
                u64::from_ne_bytes(src[32..40].try_into().unwrap()),
                u64::from_ne_bytes(src[40..48].try_into().unwrap()),
                u64::from_ne_bytes(src[48..56].try_into().unwrap()),
            ],
            flags: u64::from_ne_bytes(src[56..64].try_into().unwrap()),
        }
    }
}

/// One integer condition on a projected slot: `low <= value <= high`.
///
/// `low` and `high` are below 2^53, or the end of `i64` for an open side, so
/// comparing an integer that was read as `f64` gives the exact answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProjectedRange {
    pub slot: usize,
    pub low: i64,
    pub high: i64,
}

impl ProjectedRange {
    /// NULL never matches.
    #[inline]
    pub fn admits_projected(&self, value: Option<f64>) -> bool {
        value.is_some_and(|value| value >= self.low as f64 && value <= self.high as f64)
    }

    /// `None` when the value is no integer: only the full reader compares those.
    #[inline]
    pub fn admits_value(&self, value: Option<&Value>) -> Option<bool> {
        match value {
            None | Some(Value::Null) => Some(false),
            Some(Value::Integer(n) | Value::BigInt(n)) => Some(self.low <= *n && *n <= self.high),
            Some(_) => None,
        }
    }

    /// `None` when the stored value is no exact integer.
    #[inline]
    pub fn admits_row(&self, row: &CompactProjRow) -> Option<bool> {
        if !row.agg_is_valid(self.slot) {
            return Some(false);
        }
        if !row.agg_is_int(self.slot) {
            return None;
        }
        let value = row.val_bits[self.slot] as i64;
        Some(self.low <= value && value <= self.high)
    }
}

/// Whether a row meets every condition. `None` asks for the full reader.
#[inline]
pub fn row_in_ranges(row: &CompactProjRow, ranges: &[ProjectedRange]) -> Option<bool> {
    for range in ranges {
        if !range.admits_row(row)? {
            return Some(false);
        }
    }
    Some(true)
}

#[inline]
fn tile_row_at(tile: &ElasticTile, slot: usize) -> CompactProjRow {
    let offset = slot * COMPACT_PROJ_ROW_BYTES;
    CompactProjRow::decode_from(&tile.as_slice()[offset..offset + COMPACT_PROJ_ROW_BYTES])
}

#[inline]
fn write_tile_row_at(tile: &mut ElasticTileMut, slot: usize, row: &CompactProjRow) {
    let offset = slot * COMPACT_PROJ_ROW_BYTES;
    row.encode_into(&mut tile.as_mut_slice()[offset..offset + COMPACT_PROJ_ROW_BYTES]);
}

#[inline]
fn tile_entity_id_at(tile: &ElasticTile, slot: usize) -> u64 {
    let offset = slot * COMPACT_PROJ_ROW_BYTES;
    u64::from_ne_bytes(tile.as_slice()[offset..offset + 8].try_into().unwrap())
}

/// Canonical cache lookup key for one narrow SQL projection specification.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct SqlProjectionKey {
    pub manager_addr: usize,
    pub collection: String,
    pub group_col: String,
    pub agg_cols: Vec<String>,
    pub schema_fingerprint: u64,
    pub ddl_epoch: u64,
}

impl SqlProjectionKey {
    fn boundary_tag(&self) -> ElasticBoundaryTag {
        let mut h: u64 = 0xcbf2_9ce4_8422_2325;
        let mix = |h: &mut u64, v: u64| {
            *h ^= v;
            *h = h.wrapping_mul(0x0000_0100_0000_01b3);
        };
        mix(&mut h, self.manager_addr as u64);
        mix(&mut h, self.schema_fingerprint);
        mix(&mut h, self.ddl_epoch);
        for b in self.collection.as_bytes() {
            mix(&mut h, *b as u64);
        }
        mix(&mut h, 0xFF);
        for b in self.group_col.as_bytes() {
            mix(&mut h, *b as u64);
        }
        for col in &self.agg_cols {
            mix(&mut h, 0xFE);
            for b in col.as_bytes() {
                mix(&mut h, *b as u64);
            }
        }
        ElasticBoundaryTag::new(ElasticModelKind::Sql, h)
    }
}

/// Copied value-type certified backing cut identity (ZERO `Arc`/`Weak` refs to
/// `backing.source`).
#[derive(Debug, Clone, PartialEq, Eq)]
struct CertifiedBaseCut {
    sealed_image: (u32, [u8; 32]),
    root_page: u32,
    backing_revision: u64,
    format_version: u32,
    total_base_entities: u64,
}

/// Per-generation interned string dictionary for `TEXT` group keys.
#[derive(Debug, Clone, Default)]
struct TextGroupDict {
    strings: Vec<Arc<str>>,
    lookup: HashMap<Arc<str>, u32>,
    bytes_estimated: u64,
}

impl TextGroupDict {
    fn intern(&mut self, s: &str) -> Option<u32> {
        if let Some(&idx) = self.lookup.get(s) {
            return Some(idx);
        }
        if self.strings.len() >= MAX_INTERNED_TEXT_GROUPS {
            return None;
        }
        let idx = self.strings.len() as u32;
        let arc: Arc<str> = Arc::from(s);
        let added = (s.len() as u64).saturating_add(64);
        self.strings.push(Arc::clone(&arc));
        self.lookup.insert(arc, idx);
        self.bytes_estimated = self.bytes_estimated.saturating_add(added);
        Some(idx)
    }

    #[inline]
    fn get(&self, idx: u32) -> Option<&Arc<str>> {
        self.strings.get(idx as usize)
    }
}

/// Immutable published projection generation pinned by readers via `Arc`.
struct SqlProjectionGeneration {
    cut: CertifiedBaseCut,
    /// Position on [`ElasticSqlProjectionCache::clock`] from before
    /// `overlay_revisions` was read. A reader that took its snapshot earlier
    /// finds every row version it may see in this generation, and a repair for
    /// a reader with a snapshot may keep rows that changed while it ran.
    ///
    /// Two facts make this right.
    ///
    /// **A change is in the change list before a new snapshot shows it.** Each
    /// change of a row in memory enters the list of its segment in the same hold
    /// of the segment's write lock (`mark_checkpoint_entity_dirty`, or
    /// `mark_checkpoint_mutations_overflow`, which makes the next query build
    /// again), and `SegmentManager::checkpoint_revisions` reads the list under
    /// that lock. Only later does `SnapshotManager` show the change:
    /// - `UPDATE` outside a transaction: `AutocommitUpdate`, together or alone, or the
    ///   commit of the fast path, after `install_versioned_table_row_update…`;
    /// - `DELETE` outside a transaction: `delete_entities_batch` and
    ///   `DeletePublication::commit`, after the last row is marked;
    /// - `COMMIT`, for all tables of the transaction, here or replayed from a
    ///   primary: `TransactionState::commit` and `LogicalChangeApplier`. The
    ///   statements before it made the changes;
    /// - `INSERT`, `COPY` and batches: `allocate_committed_xid` gives an id that
    ///   counts as committed before the rows exist. A snapshot that shows the id
    ///   but misses the rows is from before the end of the statement, so an
    ///   answer without them is right. An insert has no second half;
    /// - a change that a replica replays on its own also has such an id, and an
    ///   update has two halves. `SnapshotManager::replays_changes` tells, and
    ///   then a change during a repair discards it, as for a reader without a
    ///   snapshot.
    ///
    /// Rows that a checkpoint moves to disk change `cut`, not the list.
    ///
    /// **A version that a running reader may see stays, with its values.** An
    /// `UPDATE` adds a version and only sets `xmax` in the old one. A patch by
    /// id changes one row in place, at once for every reader. Reclamation and
    /// `VACUUM` remove versions with `xmax` below
    /// `RedDBRuntime::mvcc_vacuum_cutoff_xid_for`, which is never above
    /// `SnapshotManager::oldest_live_required_xid`. A `SELECT` outside a
    /// transaction is in there too: `SnapshotManager::fresh_retained_snapshot`
    /// takes and registers its snapshot under one lock, and the statement frame
    /// holds the registration to the end, also while the statement waits for its
    /// turn to repair. A changed version stays in its segment
    /// (`SegmentManager::update`), so a repair finds it at any moment.
    captured_at: u64,
    /// Segment journal cut `(segment_id, checkpoint_revision)` proven applied
    /// to `base_tiles` + `overlay_tiles`. Rows may be newer than this cut, never
    /// older.
    overlay_revisions: Vec<(u64, u64)>,
    /// Exact sorted set of `backing.removed` IDs proven applied at this cut.
    removed_ids: Vec<EntityId>,
    /// Immutable `64 KiB` slabs storing base rows in ascending `entity_id` order.
    base_tiles: Vec<ElasticTile>,
    base_row_count: usize,
    /// Highest `entity_id` in each base tile for O(log T) binary slot location.
    base_tile_max_ids: Vec<u64>,
    /// Immutable `64 KiB` slabs storing overlay-only rows (IDs not present in
    /// `base_tiles`) in ascending `entity_id` order.
    overlay_tiles: Vec<ElasticTile>,
    overlay_row_count: usize,
    /// Interned `TEXT` group dictionary (empty for integer/bool/null groups).
    text_dict: TextGroupDict,
    /// Minimum nonzero transaction ID across all present rows (`xmin` and
    /// `xmax`), or `0` when all rows carry `xid == 0`.
    min_xid: u64,
    /// Maximum transaction ID across all present rows (`xmin` and `xmax`).
    max_xid: u64,
    /// True when every non-null projected numeric value across all slots is
    /// an exact `i64` (enabling zero-drift deterministic parallel `i128` folds).
    all_agg_values_int: bool,
    /// Auxiliary metadata reservation charged into [`ElasticSlabPool`].
    _aux_guard: ElasticBytesGuard,
}

impl SqlProjectionGeneration {
    #[inline]
    fn total_rows(&self) -> usize {
        self.base_row_count.saturating_add(self.overlay_row_count)
    }

    #[inline]
    fn base_tile_rows(&self, tile_idx: usize) -> usize {
        let start = tile_idx * ROWS_PER_ELASTIC_TILE;
        self.base_row_count
            .saturating_sub(start)
            .min(ROWS_PER_ELASTIC_TILE)
    }

    #[inline]
    fn overlay_tile_rows(&self, tile_idx: usize) -> usize {
        let start = tile_idx * ROWS_PER_ELASTIC_TILE;
        self.overlay_row_count
            .saturating_sub(start)
            .min(ROWS_PER_ELASTIC_TILE)
    }

    /// Locate `entity_id` inside `base_tiles` via O(log T + log 1024) binary
    /// search. Returns `Some((tile_idx, slot_in_tile))` if found.
    fn locate_base_slot(&self, entity_id: u64) -> Option<(usize, usize)> {
        if self.base_row_count == 0 {
            return None;
        }
        let tile_idx = self
            .base_tile_max_ids
            .partition_point(|&max_id| max_id < entity_id);
        if tile_idx >= self.base_tiles.len() {
            return None;
        }
        let tile = &self.base_tiles[tile_idx];
        let count = self.base_tile_rows(tile_idx);
        let mut lo = 0usize;
        let mut hi = count;
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            let mid_id = tile_entity_id_at(tile, mid);
            if mid_id < entity_id {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        if lo < count && tile_entity_id_at(tile, lo) == entity_id {
            Some((tile_idx, lo))
        } else {
            None
        }
    }
}

struct CachedProjectionEntry {
    generation: Arc<SqlProjectionGeneration>,
    last_access_tick: u64,
}

struct PendingObservation {
    cut: CertifiedBaseCut,
    count: u32,
    /// Builds that failed in a row. A table that changes too fast to build a
    /// projection, or holds a value that none can store, must not pay for a
    /// new attempt on every query.
    failures: u32,
}

impl PendingObservation {
    /// The first retry comes with the next query. Later ones wait for 2, 4, …
    /// and at most 64 more queries.
    fn is_due(&self, min_observations: u32) -> bool {
        let extra = match self.failures {
            0 | 1 => 0,
            n => 1u32 << (n - 1).min(6),
        };
        self.count >= min_observations.saturating_add(extra)
    }
}

struct CacheState {
    entries: HashMap<SqlProjectionKey, CachedProjectionEntry>,
    observations: HashMap<SqlProjectionKey, PendingObservation>,
    /// Projections that a query is building now. Other queries read the table
    /// meanwhile instead of building the same projection again.
    building: HashSet<SqlProjectionKey>,
    access_clock: u64,
}

struct BuildTurn<'a> {
    cache: &'a ElasticSqlProjectionCache,
    key: SqlProjectionKey,
}

impl Drop for BuildTurn<'_> {
    fn drop(&mut self) {
        self.cache.state.lock().building.remove(&self.key);
    }
}

/// Exact reason an accelerated SQL projection request fell back to the exact
/// reader (`M-14` `c5` observability). Every fallback increments both the
/// aggregate `fallbacks` counter and exactly one reason counter.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FallbackReason {
    UnsupportedShape,
    SnapshotIneligible,
    PoolDisabled,
    BackingUnpinned,
    NoSealedImage,
    BelowMinRows,
    AdmissionsPaused,
    WarmingObservations,
    BudgetDenied,
    RacedMutation,
    UnsupportedValue,
    RepairAborted,
}

/// Cumulative telemetry snapshot for [`ElasticSqlProjectionCache`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ElasticSqlProjectionStats {
    pub cached_entries: u64,
    pub builds: u64,
    pub hits: u64,
    pub parallel_hits: u64,
    pub serial_hits: u64,
    pub covered_snapshot_scans: u64,
    /// Scans that had to check the transactions of each row version.
    pub checked_snapshot_scans: u64,
    /// Those of them where only a rolled back transaction was in the way. It
    /// stays there until a checkpoint makes the next query build again.
    pub aborted_range_scans: u64,
    pub repairs: u64,
    pub repaired_base_slots: u64,
    pub repaired_overlay_rows: u64,
    pub build_catchup_passes: u64,
    pub build_catchup_rows: u64,
    pub refills: u64,
    pub invalidations: u64,
    pub fallbacks: u64,
    pub pressure_evictions: u64,
    pub last_effective_workers: u64,
    pub last_build_us: u64,
    pub last_scan_us: u64,
    pub fallback_unsupported_shape: u64,
    pub fallback_snapshot_ineligible: u64,
    pub fallback_pool_disabled: u64,
    pub fallback_backing_unpinned: u64,
    pub fallback_no_sealed_image: u64,
    pub fallback_below_min_rows: u64,
    pub fallback_admissions_paused: u64,
    pub fallback_warming_observations: u64,
    pub fallback_budget_denied: u64,
    pub fallback_raced_mutation: u64,
    pub fallback_unsupported_value: u64,
    pub fallback_repair_aborted: u64,
}

/// Outcome of attempting an accelerated projection scan.
pub enum ElasticProjectionScanOutcome<T> {
    /// Served directly from a validated clean (or freshly repaired) projection.
    Handled(T),
    /// Bypassed or failed closed — caller must execute the exact reader.
    Fallback,
}

/// Scan item yielded by [`ElasticSqlProjectionCache::try_scan_or_build`] for
/// integration with any single-column `GROUP BY` accumulator.
pub struct ElasticProjectedRow<'a> {
    pub entity_id: EntityId,
    pub group_value: BorrowedGroupValue<'a>,
    pub agg_f64: [Option<f64>; MAX_PROJECTED_AGG_SLOTS],
    pub raw: CompactProjRow,
}

/// Narrow projection execution request validated against the live collection.
pub struct ElasticProjectionRequest<'a> {
    pub collection: &'a str,
    pub group_col_name: &'a str,
    pub group_col_idx: Option<usize>,
    pub agg_col_names: &'a [&'a str],
    pub agg_col_indices: &'a [Option<usize>],
    pub schema_fingerprint: u64,
    pub ddl_epoch: u64,
}

/// Clean parallel-fold accumulator result for exact `i64` single-column
/// `COUNT(*) / SUM / AVG` aggregations (`M-14` Stage 2).
#[derive(Debug, Clone)]
pub struct ElasticParallelIntGroupState {
    pub rows: u64,
    pub sums: [i128; MAX_ELASTIC_AGG_SLOTS],
    pub counts: [u64; MAX_ELASTIC_AGG_SLOTS],
}

impl Default for ElasticParallelIntGroupState {
    fn default() -> Self {
        Self {
            rows: 0,
            sums: [0; MAX_ELASTIC_AGG_SLOTS],
            counts: [0; MAX_ELASTIC_AGG_SLOTS],
        }
    }
}

impl ElasticParallelIntGroupState {
    #[inline]
    fn add_row(&mut self, row: &CompactProjRow, agg_slot_count: usize) {
        self.rows += 1;
        for slot in 0..agg_slot_count {
            if row.agg_is_valid(slot) {
                debug_assert!(row.agg_is_int(slot));
                self.sums[slot] += i128::from(row.val_bits[slot] as i64);
                self.counts[slot] += 1;
            }
        }
    }

    #[inline]
    fn merge(&mut self, other: &Self, agg_slot_count: usize) {
        self.rows += other.rows;
        for slot in 0..agg_slot_count {
            self.sums[slot] += other.sums[slot];
            self.counts[slot] += other.counts[slot];
        }
    }
}

/// Group key produced by parallel integer tile folds.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum ElasticFoldGroupKey {
    Null,
    Bool(bool),
    Int(i64),
    BigInt(i64),
    UInt(u64),
    Text(Arc<str>),
}

#[cfg(test)]
type TestChange = Box<dyn FnOnce() + Send>;

#[cfg(test)]
#[derive(Default)]
pub(crate) struct TestHooks {
    during_build: Mutex<Option<TestChange>>,
    /// Runs once, after the next repair read the change list and before it
    /// reads the rows.
    change_after_cut: Mutex<Option<TestChange>>,
    /// Leaves out the wait for the change list, to show that a test sees it.
    pub(crate) ignore_changes: std::sync::atomic::AtomicBool,
}

#[cfg(test)]
impl TestHooks {
    pub(crate) fn set_change_after_cut(&self, change: impl FnOnce() + Send + 'static) {
        *self.change_after_cut.lock() = Some(Box::new(change));
    }

    fn take_change_after_cut(&self) -> Option<TestChange> {
        self.change_after_cut.lock().take()
    }
}

/// Unified disposable SQL projection cache owned by [`MemoryAccounting`] and
/// backed by [`ElasticSlabPool`].
pub struct ElasticSqlProjectionCache {
    pool: Arc<ElasticSlabPool>,
    state: Mutex<CacheState>,
    /// Orders the snapshots of readers and the cuts of generations.
    clock: AtomicU64,
    /// Queries that find the same outdated projection repair it one after
    /// another, so that each changed row is applied once and not once per query.
    repair_turns: [Mutex<()>; REPAIR_TURNS],
    #[cfg(test)]
    pub(crate) test_hooks: TestHooks,
    min_observations_to_build: AtomicU64,
    min_backed_rows: AtomicU64,
    builds: AtomicU64,
    hits: AtomicU64,
    parallel_hits: AtomicU64,
    serial_hits: AtomicU64,
    covered_snapshot_scans: AtomicU64,
    checked_snapshot_scans: AtomicU64,
    aborted_range_scans: AtomicU64,
    repairs: AtomicU64,
    repaired_base_slots: AtomicU64,
    repaired_overlay_rows: AtomicU64,
    build_catchup_passes: AtomicU64,
    build_catchup_rows: AtomicU64,
    refills: AtomicU64,
    invalidations: AtomicU64,
    fallbacks: AtomicU64,
    pressure_evictions: AtomicU64,
    last_effective_workers: AtomicU64,
    last_build_us: AtomicU64,
    last_scan_us: AtomicU64,
    fallback_unsupported_shape: AtomicU64,
    fallback_snapshot_ineligible: AtomicU64,
    fallback_pool_disabled: AtomicU64,
    fallback_backing_unpinned: AtomicU64,
    fallback_no_sealed_image: AtomicU64,
    fallback_below_min_rows: AtomicU64,
    fallback_admissions_paused: AtomicU64,
    fallback_warming_observations: AtomicU64,
    fallback_budget_denied: AtomicU64,
    fallback_raced_mutation: AtomicU64,
    fallback_unsupported_value: AtomicU64,
    fallback_repair_aborted: AtomicU64,
}

impl std::fmt::Debug for ElasticSqlProjectionCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ElasticSqlProjectionCache")
            .field("stats", &self.stats())
            .finish()
    }
}

impl ElasticSqlProjectionCache {
    pub fn new(pool: Arc<ElasticSlabPool>) -> Self {
        Self {
            pool,
            state: Mutex::new(CacheState {
                entries: HashMap::new(),
                observations: HashMap::new(),
                building: HashSet::new(),
                access_clock: 0,
            }),
            clock: AtomicU64::new(0),
            repair_turns: std::array::from_fn(|_| Mutex::new(())),
            #[cfg(test)]
            test_hooks: TestHooks::default(),
            min_observations_to_build: AtomicU64::new(DEFAULT_MIN_OBSERVATIONS_TO_BUILD as u64),
            min_backed_rows: AtomicU64::new(DEFAULT_MIN_BACKED_ROWS),
            builds: AtomicU64::new(0),
            hits: AtomicU64::new(0),
            parallel_hits: AtomicU64::new(0),
            serial_hits: AtomicU64::new(0),
            covered_snapshot_scans: AtomicU64::new(0),
            checked_snapshot_scans: AtomicU64::new(0),
            aborted_range_scans: AtomicU64::new(0),
            repairs: AtomicU64::new(0),
            repaired_base_slots: AtomicU64::new(0),
            repaired_overlay_rows: AtomicU64::new(0),
            build_catchup_passes: AtomicU64::new(0),
            build_catchup_rows: AtomicU64::new(0),
            refills: AtomicU64::new(0),
            invalidations: AtomicU64::new(0),
            fallbacks: AtomicU64::new(0),
            pressure_evictions: AtomicU64::new(0),
            last_effective_workers: AtomicU64::new(0),
            last_build_us: AtomicU64::new(0),
            last_scan_us: AtomicU64::new(0),
            fallback_unsupported_shape: AtomicU64::new(0),
            fallback_snapshot_ineligible: AtomicU64::new(0),
            fallback_pool_disabled: AtomicU64::new(0),
            fallback_backing_unpinned: AtomicU64::new(0),
            fallback_no_sealed_image: AtomicU64::new(0),
            fallback_below_min_rows: AtomicU64::new(0),
            fallback_admissions_paused: AtomicU64::new(0),
            fallback_warming_observations: AtomicU64::new(0),
            fallback_budget_denied: AtomicU64::new(0),
            fallback_raced_mutation: AtomicU64::new(0),
            fallback_unsupported_value: AtomicU64::new(0),
            fallback_repair_aborted: AtomicU64::new(0),
        }
    }

    #[inline]
    fn record_fallback(&self, reason: FallbackReason) {
        self.fallbacks.fetch_add(1, Ordering::Relaxed);
        let counter = match reason {
            FallbackReason::UnsupportedShape => &self.fallback_unsupported_shape,
            FallbackReason::SnapshotIneligible => &self.fallback_snapshot_ineligible,
            FallbackReason::PoolDisabled => &self.fallback_pool_disabled,
            FallbackReason::BackingUnpinned => &self.fallback_backing_unpinned,
            FallbackReason::NoSealedImage => &self.fallback_no_sealed_image,
            FallbackReason::BelowMinRows => &self.fallback_below_min_rows,
            FallbackReason::AdmissionsPaused => &self.fallback_admissions_paused,
            FallbackReason::WarmingObservations => &self.fallback_warming_observations,
            FallbackReason::BudgetDenied => &self.fallback_budget_denied,
            FallbackReason::RacedMutation => &self.fallback_raced_mutation,
            FallbackReason::UnsupportedValue => &self.fallback_unsupported_value,
            FallbackReason::RepairAborted => &self.fallback_repair_aborted,
        };
        counter.fetch_add(1, Ordering::Relaxed);
    }

    pub fn stats(&self) -> ElasticSqlProjectionStats {
        let cached_entries = self.state.lock().entries.len() as u64;
        ElasticSqlProjectionStats {
            cached_entries,
            builds: self.builds.load(Ordering::Relaxed),
            hits: self.hits.load(Ordering::Relaxed),
            parallel_hits: self.parallel_hits.load(Ordering::Relaxed),
            serial_hits: self.serial_hits.load(Ordering::Relaxed),
            covered_snapshot_scans: self.covered_snapshot_scans.load(Ordering::Relaxed),
            checked_snapshot_scans: self.checked_snapshot_scans.load(Ordering::Relaxed),
            aborted_range_scans: self.aborted_range_scans.load(Ordering::Relaxed),
            repairs: self.repairs.load(Ordering::Relaxed),
            repaired_base_slots: self.repaired_base_slots.load(Ordering::Relaxed),
            repaired_overlay_rows: self.repaired_overlay_rows.load(Ordering::Relaxed),
            build_catchup_passes: self.build_catchup_passes.load(Ordering::Relaxed),
            build_catchup_rows: self.build_catchup_rows.load(Ordering::Relaxed),
            refills: self.refills.load(Ordering::Relaxed),
            invalidations: self.invalidations.load(Ordering::Relaxed),
            fallbacks: self.fallbacks.load(Ordering::Relaxed),
            pressure_evictions: self.pressure_evictions.load(Ordering::Relaxed),
            last_effective_workers: self.last_effective_workers.load(Ordering::Relaxed),
            last_build_us: self.last_build_us.load(Ordering::Relaxed),
            last_scan_us: self.last_scan_us.load(Ordering::Relaxed),
            fallback_unsupported_shape: self.fallback_unsupported_shape.load(Ordering::Relaxed),
            fallback_snapshot_ineligible: self.fallback_snapshot_ineligible.load(Ordering::Relaxed),
            fallback_pool_disabled: self.fallback_pool_disabled.load(Ordering::Relaxed),
            fallback_backing_unpinned: self.fallback_backing_unpinned.load(Ordering::Relaxed),
            fallback_no_sealed_image: self.fallback_no_sealed_image.load(Ordering::Relaxed),
            fallback_below_min_rows: self.fallback_below_min_rows.load(Ordering::Relaxed),
            fallback_admissions_paused: self.fallback_admissions_paused.load(Ordering::Relaxed),
            fallback_warming_observations: self
                .fallback_warming_observations
                .load(Ordering::Relaxed),
            fallback_budget_denied: self.fallback_budget_denied.load(Ordering::Relaxed),
            fallback_raced_mutation: self.fallback_raced_mutation.load(Ordering::Relaxed),
            fallback_unsupported_value: self.fallback_unsupported_value.load(Ordering::Relaxed),
            fallback_repair_aborted: self.fallback_repair_aborted.load(Ordering::Relaxed),
        }
    }

    /// Evict coldest cached projections under memory or governor pressure and
    /// immediately retire their `64 KiB` slabs back to [`ElasticSlabPool`].
    pub fn shed_under_pressure(&self, quarters: u64, drop_all: bool) {
        let evicted_gens: Vec<Arc<SqlProjectionGeneration>> = {
            let mut state = self.state.lock();
            if drop_all || quarters <= 1 {
                state.observations.clear();
                state
                    .entries
                    .drain()
                    .map(|(_, entry)| entry.generation)
                    .collect()
            } else {
                let target = if quarters == 2 {
                    state.entries.len() / 4
                } else {
                    state.entries.len() / 2
                };
                if state.entries.len() <= target {
                    Vec::new()
                } else {
                    let drop_count = state.entries.len() - target;
                    let mut ranked: Vec<(u64, SqlProjectionKey)> = state
                        .entries
                        .iter()
                        .map(|(k, v)| (v.last_access_tick, k.clone()))
                        .collect();
                    ranked.sort_by_key(|(tick, _)| *tick);
                    let mut out = Vec::with_capacity(drop_count);
                    for (_, key) in ranked.into_iter().take(drop_count) {
                        if let Some(entry) = state.entries.remove(&key) {
                            out.push(entry.generation);
                        }
                    }
                    out
                }
            }
        };
        if !evicted_gens.is_empty() {
            self.pressure_evictions
                .fetch_add(evicted_gens.len() as u64, Ordering::Relaxed);
            for gen in evicted_gens {
                self.retire_generation(gen);
            }
        }
    }

    fn retire_generation(&self, gen: Arc<SqlProjectionGeneration>) {
        self.retire_replaced_generation(gen, None);
    }

    /// Retire ONLY tiles in `old_gen` that are NOT shared with `replacement`.
    /// Unchanged tiles shared with `replacement` simply drop their `old_gen`
    /// clone without entering the pool's retired queue.
    fn retire_replaced_generation(
        &self,
        old_gen: Arc<SqlProjectionGeneration>,
        replacement: Option<&SqlProjectionGeneration>,
    ) {
        let kept_ptrs: HashSet<*const u8> = replacement
            .map(|rep| {
                rep.base_tiles
                    .iter()
                    .chain(rep.overlay_tiles.iter())
                    .map(tile_arc_ptr)
                    .collect()
            })
            .unwrap_or_default();
        let tiles: Vec<ElasticTile> = old_gen
            .base_tiles
            .iter()
            .chain(old_gen.overlay_tiles.iter())
            .filter(|t| !kept_ptrs.contains(&tile_arc_ptr(t)))
            .cloned()
            .collect();
        drop(old_gen);
        if !tiles.is_empty() {
            self.pool.retire_tiles(tiles);
        }
    }

    /// Validate, repair if needed, or build a clean [`SqlProjectionGeneration`]
    /// for `request` against `manager`.
    ///
    /// Returns `Ok(None)` whenever the request is ineligible, fails passive
    /// repeat admission, hits tight memory headroom, or encounters an
    /// unsupported value/cut — caller must execute the exact reader.
    fn acquire_or_build_generation(
        &self,
        manager: &SegmentManager,
        snapshot: Option<&SnapshotContext>,
        request: &ElasticProjectionRequest<'_>,
    ) -> Result<Option<Arc<SqlProjectionGeneration>>, StoreError> {
        if request.agg_col_names.len() > MAX_ELASTIC_AGG_SLOTS
            || request.agg_col_names.len() != request.agg_col_indices.len()
        {
            self.record_fallback(FallbackReason::UnsupportedShape);
            return Ok(None);
        }
        // The reader took its snapshot before this call.
        let entered_at = self.clock.fetch_add(1, Ordering::SeqCst);
        // Strict bypass for branches, transaction-local writes, or SSI readers.
        if let Some(ctx) = snapshot {
            if ctx.branch.is_some() || !ctx.own_xids.is_empty() || ctx.serializable_reader.is_some()
            {
                self.record_fallback(FallbackReason::SnapshotIneligible);
                return Ok(None);
            }
        }
        // See `captured_at`.
        let hides_later_changes = snapshot.is_some_and(|ctx| !ctx.manager.replays_changes());
        if !self.pool.is_enabled() {
            self.record_fallback(FallbackReason::PoolDisabled);
            return Ok(None);
        }

        let key = SqlProjectionKey {
            manager_addr: (manager as *const SegmentManager) as usize,
            collection: request.collection.to_owned(),
            group_col: request.group_col_name.to_owned(),
            agg_cols: request
                .agg_col_names
                .iter()
                .map(|s| (*s).to_owned())
                .collect(),
            schema_fingerprint: request.schema_fingerprint,
            ddl_epoch: request.ddl_epoch,
        };

        let min_rows = self.min_backed_rows.load(Ordering::Relaxed);
        let min_obs = self.min_observations_to_build.load(Ordering::Relaxed) as u32;

        // Inspect current certified cut under a brief `backing.read()` guard.
        enum Action {
            Serve(Arc<SqlProjectionGeneration>),
            Repair {
                prev: Arc<SqlProjectionGeneration>,
                changed_ids: Vec<EntityId>,
                captured_at: u64,
                current_revisions: Vec<(u64, u64)>,
                current_removed: Vec<EntityId>,
            },
            Build {
                is_refill: bool,
                target_cut: CertifiedBaseCut,
                retired_prev: Option<Arc<SqlProjectionGeneration>>,
            },
            Bypass(FallbackReason),
        }

        let mut repair_turn = None;
        let action = loop {
            let outcome = manager.try_with_pinned_backing(|view| {
                let Some(sealed_image) = view.source().sealed_primary_image() else {
                    return Ok(Action::Bypass(FallbackReason::NoSealedImage));
                };
                if view.total_entities() < min_rows {
                    return Ok(Action::Bypass(FallbackReason::BelowMinRows));
                }
                let current_cut = CertifiedBaseCut {
                    sealed_image,
                    root_page: view.root_page(),
                    backing_revision: view.backing_revision(),
                    format_version: view.format_version(),
                    total_base_entities: view.total_entities(),
                };
                let captured_at = self.clock.fetch_add(1, Ordering::SeqCst);
                let current_revisions = manager.checkpoint_revisions();
                let current_removed = view.removed_identities();

                let existing = {
                    let mut state = self.state.lock();
                    if state.entries.contains_key(&key) {
                        state.access_clock = state.access_clock.wrapping_add(1);
                        let tick = state.access_clock;
                        let entry = state.entries.get_mut(&key).expect("checked present");
                        entry.last_access_tick = tick;
                        Some(Arc::clone(&entry.generation))
                    } else {
                        None
                    }
                };

                if let Some(prev) = existing {
                    if prev.cut == current_cut {
                        // A cut from after this reader took its snapshot holds
                        // every version it may see. Later changes are invisible to
                        // it, and its scan checks each version.
                        let holds_all_versions =
                            hides_later_changes && prev.captured_at > entered_at;
                        #[cfg(test)]
                        let holds_all_versions = holds_all_versions
                            || self.test_hooks.ignore_changes.load(Ordering::SeqCst);
                        if holds_all_versions
                            || (prev.overlay_revisions == current_revisions
                                && prev.removed_ids == current_removed)
                        {
                            self.hits.fetch_add(1, Ordering::Relaxed);
                            return Ok(Action::Serve(prev));
                        }
                        // Base cut matches, overlay or base removals advanced: try
                        // bounded single-pass journal bitmap repair!
                        if self.pool.is_accepting_admissions() {
                            if let Some(mut changed_ids) =
                                manager.checkpoint_mutations_since(&prev.overlay_revisions)
                            {
                                // Include any base physical removal differences.
                                extend_symmetric_diff(
                                    &prev.removed_ids,
                                    &current_removed,
                                    &mut changed_ids,
                                );
                                changed_ids.sort_unstable();
                                changed_ids.dedup();
                                let total_rows = prev.total_rows().max(1);
                                let dense = changed_ids.len().saturating_mul(100)
                                    >= total_rows.saturating_mul(REPAIR_DENSE_THRESHOLD_PCT);
                                if !changed_ids.is_empty()
                                    && changed_ids.len() <= REPAIR_MAX_DIRTY_ROWS
                                    && !dense
                                {
                                    return Ok(Action::Repair {
                                        prev,
                                        changed_ids,
                                        captured_at,
                                        current_revisions,
                                        current_removed,
                                    });
                                }
                            }
                            let removed_prev = {
                                let mut state = self.state.lock();
                                state.entries.remove(&key).map(|e| e.generation)
                            };
                            drop(prev);
                            return Ok(Action::Build {
                                is_refill: true,
                                target_cut: current_cut,
                                retired_prev: removed_prev,
                            });
                        }
                        // Tight headroom or frozen: bypass repair and fall back cleanly.
                        return Ok(Action::Bypass(FallbackReason::AdmissionsPaused));
                    }

                    // Base publication changed: default to invalidation on publication.
                    self.invalidations.fetch_add(1, Ordering::Relaxed);
                    let removed_prev = {
                        let mut state = self.state.lock();
                        state.entries.remove(&key).map(|e| e.generation)
                    };
                    drop(prev);
                    if !self.pool.is_accepting_admissions() {
                        if let Some(old) = removed_prev {
                            self.retire_generation(old);
                        }
                        return Ok(Action::Bypass(FallbackReason::AdmissionsPaused));
                    }
                    return Ok(Action::Build {
                        is_refill: true,
                        target_cut: current_cut,
                        retired_prev: removed_prev,
                    });
                }

                // No cached projection yet: enforce passive repeat admission gate
                // so one-off ad-hoc GROUP BY queries pay zero build overhead.
                if !self.pool.is_accepting_admissions() {
                    return Ok(Action::Bypass(FallbackReason::AdmissionsPaused));
                }
                let should_build = {
                    let mut state = self.state.lock();
                    let obs = state
                        .observations
                        .entry(key.clone())
                        .or_insert(PendingObservation {
                            cut: current_cut.clone(),
                            count: 0,
                            failures: 0,
                        });
                    if obs.cut != current_cut {
                        obs.cut = current_cut.clone();
                        // After failures the wait goes on across checkpoints.
                        obs.count = if obs.failures > 1 {
                            obs.count.saturating_add(1)
                        } else {
                            1
                        };
                    } else {
                        obs.count = obs.count.saturating_add(1);
                    }
                    obs.is_due(min_obs)
                };
                if should_build {
                    Ok(Action::Build {
                        is_refill: false,
                        target_cut: current_cut,
                        retired_prev: None,
                    })
                } else {
                    Ok(Action::Bypass(FallbackReason::WarmingObservations))
                }
            })?;

            let Some(action) = outcome else {
                self.record_fallback(FallbackReason::BackingUnpinned);
                return Ok(None);
            };
            if repair_turn.is_none() && matches!(action, Action::Repair { .. }) {
                // Look again after the wait: another query may have repaired it.
                repair_turn = Some(self.repair_turn(&key).lock());
                continue;
            }
            break action;
        };
        if !matches!(action, Action::Repair { .. }) {
            repair_turn = None;
        }

        match action {
            Action::Serve(gen) => Ok(Some(gen)),
            Action::Bypass(reason) => {
                self.record_fallback(reason);
                Ok(None)
            }
            Action::Repair {
                prev,
                changed_ids,
                captured_at,
                current_revisions,
                current_removed,
            } => {
                #[cfg(test)]
                if let Some(change) = self.test_hooks.take_change_after_cut() {
                    change();
                }
                let repaired = manager.try_with_pinned_backing(|view| {
                    self.repair_generation_pinned(
                        manager,
                        view,
                        &key,
                        request,
                        &prev,
                        &changed_ids,
                        captured_at,
                        &current_revisions,
                        &current_removed,
                        hides_later_changes,
                    )
                })?;
                match repaired {
                    Some(Ok(new_gen)) => {
                        let replaced = self.install_generation(key, Arc::clone(&new_gen));
                        drop(repair_turn.take());
                        if let Some(old) = replaced {
                            self.retire_replaced_generation(old, Some(new_gen.as_ref()));
                        }
                        self.repairs.fetch_add(1, Ordering::Relaxed);
                        self.hits.fetch_add(1, Ordering::Relaxed);
                        Ok(Some(new_gen))
                    }
                    Some(Err(reason)) => {
                        self.record_fallback(reason);
                        Ok(None)
                    }
                    None => {
                        self.record_fallback(FallbackReason::BackingUnpinned);
                        Ok(None)
                    }
                }
            }
            Action::Build {
                is_refill,
                target_cut,
                retired_prev,
            } => {
                if let Some(old) = retired_prev {
                    self.retire_generation(old);
                }
                let Some(_turn) = self.take_build_turn(&key) else {
                    self.record_fallback(FallbackReason::WarmingObservations);
                    return Ok(None);
                };
                let build_started = Instant::now();
                let built = manager.try_walk_pinned_backing(
                    |view| {
                        if view.backing_revision() != target_cut.backing_revision {
                            return Ok(None);
                        }
                        Ok(Some((
                            self.clock.fetch_add(1, Ordering::SeqCst),
                            manager.checkpoint_revisions(),
                        )))
                    },
                    |view, start| {
                        let result = self.build_generation_pinned(
                            manager,
                            view,
                            &key,
                            request,
                            hides_later_changes,
                            start,
                        )?;
                        if !view.is_installed() {
                            if let Ok(generation) = result {
                                self.retire_generation(generation);
                            }
                            return Ok(Err(FallbackReason::RacedMutation));
                        }
                        Ok(result)
                    },
                )?;
                self.last_build_us.store(
                    build_started.elapsed().as_micros() as u64,
                    Ordering::Relaxed,
                );
                match built {
                    Some(Ok(new_gen)) => {
                        let replaced = self.install_generation(key, Arc::clone(&new_gen));
                        if let Some(old) = replaced {
                            self.retire_generation(old);
                        }
                        if is_refill {
                            self.refills.fetch_add(1, Ordering::Relaxed);
                        } else {
                            self.builds.fetch_add(1, Ordering::Relaxed);
                        }
                        self.hits.fetch_add(1, Ordering::Relaxed);
                        Ok(Some(new_gen))
                    }
                    Some(Err(reason)) => {
                        // Keep an already-hot query warm across a transient
                        // abort: the very next query retries building instead of
                        // wasting an extra `WarmingObservations` cold pass. Only
                        // repeated failures make it wait.
                        if self.pool.is_accepting_admissions() {
                            let mut state = self.state.lock();
                            let failures = state
                                .observations
                                .get(&key)
                                .map_or(0, |obs| obs.failures)
                                .saturating_add(1);
                            state.observations.insert(
                                key,
                                PendingObservation {
                                    cut: target_cut,
                                    count: min_obs.saturating_sub(1),
                                    failures,
                                },
                            );
                        }
                        self.record_fallback(reason);
                        Ok(None)
                    }
                    None => {
                        self.record_fallback(FallbackReason::BackingUnpinned);
                        Ok(None)
                    }
                }
            }
        }
    }

    fn repair_turn(&self, key: &SqlProjectionKey) -> &Mutex<()> {
        use std::hash::{Hash, Hasher};
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        key.hash(&mut hasher);
        &self.repair_turns[(hasher.finish() % REPAIR_TURNS as u64) as usize]
    }

    /// `None` when another query builds this projection or has just built it.
    fn take_build_turn(&self, key: &SqlProjectionKey) -> Option<BuildTurn<'_>> {
        let mut state = self.state.lock();
        if state.entries.contains_key(key) || !state.building.insert(key.clone()) {
            return None;
        }
        Some(BuildTurn {
            cache: self,
            key: key.clone(),
        })
    }

    fn install_generation(
        &self,
        key: SqlProjectionKey,
        generation: Arc<SqlProjectionGeneration>,
    ) -> Option<Arc<SqlProjectionGeneration>> {
        let mut evicted = Vec::new();
        let replaced = {
            let mut state = self.state.lock();
            // No query asks for an older schema of this table any more.
            state.entries.retain(|old, entry| {
                let stale = old.manager_addr == key.manager_addr && old.ddl_epoch < key.ddl_epoch;
                if stale {
                    evicted.push(Arc::clone(&entry.generation));
                }
                !stale
            });
            state.observations.remove(&key);
            state.access_clock = state.access_clock.wrapping_add(1);
            let tick = state.access_clock;
            if !state.entries.contains_key(&key) && state.entries.len() >= MAX_CACHED_PROJECTIONS {
                if let Some(coldest_key) = state
                    .entries
                    .iter()
                    .min_by_key(|(_, entry)| entry.last_access_tick)
                    .map(|(k, _)| k.clone())
                {
                    evicted.extend(state.entries.remove(&coldest_key).map(|e| e.generation));
                }
            }
            state
                .entries
                .insert(
                    key,
                    CachedProjectionEntry {
                        generation,
                        last_access_tick: tick,
                    },
                )
                .map(|old| old.generation)
        };
        for generation in evicted {
            self.retire_generation(generation);
        }
        replaced
    }

    /// Build a brand-new clean [`SqlProjectionGeneration`] from the pinned base
    /// plus current resident overlay, charging every tile and metadata byte
    /// strictly BEFORE allocation.
    ///
    /// If concurrent background MVCC reclamation or sparse foreground writes
    /// advance `checkpoint_revisions` / `backing_removed_rows` while scanning
    /// the pinned base, performs up to [`MAX_BUILD_CATCHUP_PASSES`] bounded
    /// linearizable delta catch-up micro-passes in place instead of discarding
    /// the entire build (`M-14` `c5`).
    fn build_generation_pinned(
        &self,
        manager: &SegmentManager,
        view: &PinnedBackingView<'_>,
        key: &SqlProjectionKey,
        request: &ElasticProjectionRequest<'_>,
        hides_later_changes: bool,
        start: (u64, Vec<(u64, u64)>),
    ) -> Result<Result<Arc<SqlProjectionGeneration>, FallbackReason>, StoreError> {
        let Some(sealed_image) = view.source().sealed_primary_image() else {
            return Ok(Err(FallbackReason::NoSealedImage));
        };
        let cut = CertifiedBaseCut {
            sealed_image,
            root_page: view.root_page(),
            backing_revision: view.backing_revision(),
            format_version: view.format_version(),
            total_base_entities: view.total_entities(),
        };
        let boundary = key.boundary_tag();
        let limit_bytes = view.read_bytes_max();

        let (mut captured_at, mut revisions_cur) = start;
        let mut removed_cur = view.removed_identities();
        #[cfg(test)]
        if let Some(check) = self.test_hooks.during_build.lock().take() {
            check();
        }

        // Pre-charge base tiles before scanning.
        let expected_base_rows = usize::try_from(view.total_entities()).unwrap_or(usize::MAX);
        if expected_base_rows == usize::MAX {
            return Ok(Err(FallbackReason::BudgetDenied));
        }
        let initial_tile_count = expected_base_rows.div_ceil(ROWS_PER_ELASTIC_TILE);
        let Some(mut base_tiles_mut) = self.pool.try_acquire_tiles(initial_tile_count, boundary)
        else {
            return Ok(Err(FallbackReason::BudgetDenied));
        };

        let mut base_row_count = 0usize;
        let mut base_tile_max_ids: Vec<u64> = Vec::with_capacity(initial_tile_count);
        let mut text_dict = TextGroupDict::default();
        let mut all_agg_values_int = true;
        let mut prev_entity_id: Option<u64> = None;

        // Walk authoritative immutable base rows in strict ascending `EntityId`
        // order using only public `PinnedBackingView` methods (zero `Arc`/`Weak`
        // reference to `backing.source`, exact 64-bit integer precision, exact
        // non-numeric bailout). Each row decodes only the projected columns,
        // unless one of them holds a value that needs the full row.
        let mut base_rows = BaseRowReader::new(request);
        let mut cursor = view.source().cursor()?;
        while let Some(rec_id) = cursor.peek_id()? {
            let raw_id = rec_id.raw();
            if prev_entity_id.is_some_and(|prev| raw_id <= prev) {
                for tile in base_tiles_mut {
                    self.pool.retire_mut(tile);
                }
                return Ok(Err(FallbackReason::UnsupportedValue));
            }
            prev_entity_id = Some(raw_id);

            let slot_global = base_row_count;
            let tile_idx = slot_global / ROWS_PER_ELASTIC_TILE;
            let slot_in_tile = slot_global % ROWS_PER_ELASTIC_TILE;
            if tile_idx >= base_tiles_mut.len() {
                match self.pool.try_acquire_tile(boundary) {
                    Some(t) => base_tiles_mut.push(t),
                    None => {
                        for tile in base_tiles_mut {
                            self.pool.retire_mut(tile);
                        }
                        return Ok(Err(FallbackReason::BudgetDenied));
                    }
                }
            }

            let row = if view.is_removed(rec_id) {
                cursor.skip_record()?;
                CompactProjRow::absent(raw_id)
            } else {
                let mut packed = None;
                cursor.visit_next_record_payload(limit_bytes, &mut |id, payload| {
                    packed = base_rows.pack(
                        view,
                        id,
                        &payload,
                        limit_bytes,
                        &mut text_dict,
                        &mut all_agg_values_int,
                    )?;
                    Ok(())
                })?;
                let Some(row) = packed else {
                    for tile in base_tiles_mut {
                        self.pool.retire_mut(tile);
                    }
                    return Ok(Err(FallbackReason::UnsupportedValue));
                };
                row
            };

            write_tile_row_at(&mut base_tiles_mut[tile_idx], slot_in_tile, &row);
            if base_tile_max_ids.len() == tile_idx {
                base_tile_max_ids.push(raw_id);
            } else {
                base_tile_max_ids[tile_idx] = raw_id;
            }
            base_row_count += 1;
        }

        // Trim any unused pre-allocated trailing tiles cleanly.
        let used_base_tiles = base_row_count.div_ceil(ROWS_PER_ELASTIC_TILE);
        while base_tiles_mut.len() > used_base_tiles {
            if let Some(extra) = base_tiles_mut.pop() {
                self.pool.retire_mut(extra);
            }
        }

        // Apply resident overlay rows: patch shadowed base slots in place and
        // collect new overlay-only rows in ascending EntityId order.
        let resident_ids = view.resident_identities();
        let mut overlay_rows: BTreeMap<u64, CompactProjRow> = BTreeMap::new();
        for id in resident_ids {
            let raw_id = id.raw();
            let mut row_opt: Option<CompactProjRow> = None;
            let mut row_unsupported = false;
            let _ = view.visit_resident(id, limit_bytes, |entity| {
                match compact_row_from_entity(
                    entity,
                    request,
                    &mut text_dict,
                    &mut all_agg_values_int,
                ) {
                    Some(row) => row_opt = Some(row),
                    None => row_unsupported = true,
                }
                true
            })?;
            if row_unsupported {
                for tile in base_tiles_mut {
                    self.pool.retire_mut(tile);
                }
                return Ok(Err(FallbackReason::UnsupportedValue));
            }
            if let Some(row) = row_opt {
                if let Some((tile_idx, slot)) = locate_slot_in_mut_tiles(
                    &base_tiles_mut,
                    &base_tile_max_ids,
                    base_row_count,
                    raw_id,
                ) {
                    write_tile_row_at(&mut base_tiles_mut[tile_idx], slot, &row);
                } else {
                    overlay_rows.insert(raw_id, row);
                }
            }
        }

        // Verify linearizability against BOTH overlay revisions AND physical
        // base removals. If background MVCC GC or sparse writers touched rows
        // during the scan, reconcile ONLY the changed IDs in up to
        // `MAX_BUILD_CATCHUP_PASSES` micro-passes instead of discarding the build.
        let mut revisions_after = manager.checkpoint_revisions();
        let mut removed_after = sorted_dedup_removed(manager);
        let mut catchup_pass = 0usize;
        let mut catchup_rows_total = 0u64;
        while revisions_after != revisions_cur || removed_after != removed_cur {
            if catchup_pass >= MAX_BUILD_CATCHUP_PASSES {
                // A reader with a snapshot can use the last cut: it holds every
                // version that the snapshot shows. The next query applies the
                // changes since then.
                if hides_later_changes {
                    break;
                }
                for tile in base_tiles_mut {
                    self.pool.retire_mut(tile);
                }
                return Ok(Err(FallbackReason::RacedMutation));
            }
            catchup_pass += 1;
            // Capture target watermark BEFORE collecting `checkpoint_mutations_since`
            // so `delta_ids` is guaranteed to be a superset of `(revisions_cur, target_revisions]`.
            let target_captured_at = self.clock.fetch_add(1, Ordering::SeqCst);
            let target_revisions = manager.checkpoint_revisions();
            let target_removed = sorted_dedup_removed(manager);
            let Some(mut delta_ids) = manager.checkpoint_mutations_since(&revisions_cur) else {
                for tile in base_tiles_mut {
                    self.pool.retire_mut(tile);
                }
                return Ok(Err(FallbackReason::RacedMutation));
            };
            extend_symmetric_diff(&removed_cur, &target_removed, &mut delta_ids);
            delta_ids.sort_unstable();
            delta_ids.dedup();
            if delta_ids.len() > REPAIR_MAX_DIRTY_ROWS {
                for tile in base_tiles_mut {
                    self.pool.retire_mut(tile);
                }
                return Ok(Err(FallbackReason::RacedMutation));
            }
            let repaired = manager.try_with_pinned_backing(|current| {
                if current.backing_revision() != view.backing_revision() {
                    return Ok(Err(FallbackReason::RacedMutation));
                }
                for id in delta_ids {
                    let raw_id = id.raw();
                    if let Some((tile_idx, slot)) = locate_slot_in_mut_tiles(
                        &base_tiles_mut,
                        &base_tile_max_ids,
                        base_row_count,
                        raw_id,
                    ) {
                        let Some(patched) = resolve_repaired_base_row(
                            current,
                            id,
                            limit_bytes,
                            request,
                            &mut text_dict,
                            &mut all_agg_values_int,
                        )?
                        else {
                            return Ok(Err(FallbackReason::UnsupportedValue));
                        };
                        write_tile_row_at(&mut base_tiles_mut[tile_idx], slot, &patched);
                    } else {
                        let mut row_opt: Option<CompactProjRow> = None;
                        let mut row_unsupported = false;
                        let _ = current.visit_resident(id, limit_bytes, |entity| {
                            match compact_row_from_entity(
                                entity,
                                request,
                                &mut text_dict,
                                &mut all_agg_values_int,
                            ) {
                                Some(row) => row_opt = Some(row),
                                None => row_unsupported = true,
                            }
                            true
                        })?;
                        if row_unsupported {
                            return Ok(Err(FallbackReason::UnsupportedValue));
                        }
                        if let Some(row) = row_opt {
                            overlay_rows.insert(raw_id, row);
                        } else {
                            overlay_rows.remove(&raw_id);
                        }
                    }
                    catchup_rows_total += 1;
                }
                Ok(Ok(()))
            })?;
            if let Err(reason) = repaired.unwrap_or(Err(FallbackReason::BackingUnpinned)) {
                for tile in base_tiles_mut {
                    self.pool.retire_mut(tile);
                }
                return Ok(Err(reason));
            }
            captured_at = target_captured_at;
            revisions_cur = target_revisions;
            removed_cur = target_removed;
            revisions_after = manager.checkpoint_revisions();
            removed_after = sorted_dedup_removed(manager);
        }
        if catchup_pass > 0 {
            self.build_catchup_passes
                .fetch_add(catchup_pass as u64, Ordering::Relaxed);
            self.build_catchup_rows
                .fetch_add(catchup_rows_total, Ordering::Relaxed);
        }

        // Pack sorted `overlay_rows` into `64 KiB` `ElasticTile`s.
        let overlay_row_count = overlay_rows.len();
        let overlay_tile_count = overlay_row_count.div_ceil(ROWS_PER_ELASTIC_TILE);
        let Some(mut overlay_tiles_mut) = self.pool.try_acquire_tiles(overlay_tile_count, boundary)
        else {
            for tile in base_tiles_mut {
                self.pool.retire_mut(tile);
            }
            return Ok(Err(FallbackReason::BudgetDenied));
        };
        for (i, row) in overlay_rows.values().enumerate() {
            write_tile_row_at(
                &mut overlay_tiles_mut[i / ROWS_PER_ELASTIC_TILE],
                i % ROWS_PER_ELASTIC_TILE,
                row,
            );
        }

        // Charge auxiliary metadata (tile_max_ids + removed_ids + overlay_revisions + text_dict).
        let aux_bytes = estimate_generation_aux_bytes(
            base_tile_max_ids.len(),
            removed_cur.len(),
            revisions_cur.len(),
            text_dict.bytes_estimated,
        );
        let Some(aux_guard) = self.pool.try_reserve_aux_bytes(aux_bytes) else {
            for tile in base_tiles_mut {
                self.pool.retire_mut(tile);
            }
            for tile in overlay_tiles_mut {
                self.pool.retire_mut(tile);
            }
            return Ok(Err(FallbackReason::BudgetDenied));
        };

        let base_tiles: Vec<ElasticTile> = base_tiles_mut
            .into_iter()
            .map(ElasticTileMut::freeze)
            .collect();
        let overlay_tiles: Vec<ElasticTile> = overlay_tiles_mut
            .into_iter()
            .map(ElasticTileMut::freeze)
            .collect();
        let (min_xid, max_xid) = compute_generation_xid_bounds(
            &base_tiles,
            base_row_count,
            &overlay_tiles,
            overlay_row_count,
        );

        Ok(Ok(Arc::new(SqlProjectionGeneration {
            cut,
            captured_at,
            overlay_revisions: revisions_cur,
            removed_ids: removed_cur,
            base_tiles,
            base_row_count,
            base_tile_max_ids,
            overlay_tiles,
            overlay_row_count,
            text_dict,
            min_xid,
            max_xid,
            all_agg_values_int,
            _aux_guard: aux_guard,
        })))
    }

    /// Single-pass journal-driven bitmap repair (`M-14` Stage 2 / Experiment 2).
    ///
    /// Maps `changed_ids` to exact `(tile_idx, slot)` positions, builds
    /// temporary `[u64; 16]` dirty bitmaps ONLY for dirty tiles, pre-charges
    /// replacement `ElasticTileMut` copies (never mutating published tiles in
    /// place while readers may pin them), enumerates dirty slots via
    /// `trailing_zeros()` and `word &= word - 1`, repairs `overlay_tiles` for
    /// overlay-only IDs, and publishes a brand-new bitmap-free generation.
    #[allow(clippy::too_many_arguments)]
    fn repair_generation_pinned(
        &self,
        manager: &SegmentManager,
        view: &PinnedBackingView<'_>,
        key: &SqlProjectionKey,
        request: &ElasticProjectionRequest<'_>,
        prev: &Arc<SqlProjectionGeneration>,
        changed_ids: &[EntityId],
        captured_at: u64,
        expected_revisions: &[(u64, u64)],
        expected_removed: &[EntityId],
        hides_later_changes: bool,
    ) -> Result<Result<Arc<SqlProjectionGeneration>, FallbackReason>, StoreError> {
        // Re-verify base cut identity before copying any tiles.
        let Some(sealed_image) = view.source().sealed_primary_image() else {
            return Ok(Err(FallbackReason::NoSealedImage));
        };
        if sealed_image != prev.cut.sealed_image
            || view.root_page() != prev.cut.root_page
            || view.backing_revision() != prev.cut.backing_revision
            || view.format_version() != prev.cut.format_version
            || view.total_entities() != prev.cut.total_base_entities
        {
            return Ok(Err(FallbackReason::RepairAborted));
        }

        let boundary = key.boundary_tag();
        let limit_bytes = view.read_bytes_max();

        // Phase 1: Locate dirty base slots and build per-dirty-tile 1024-bit
        // masks (`[u64; 16]`) + separate overlay-only dirty IDs.
        const WORDS_PER_TILE: usize = ROWS_PER_ELASTIC_TILE / 64; // 16
        let mut dirty_tile_masks: HashMap<usize, [u64; WORDS_PER_TILE]> = HashMap::new();
        let mut dirty_overlay_ids: Vec<EntityId> = Vec::new();
        for &id in changed_ids {
            if let Some((tile_idx, slot)) = prev.locate_base_slot(id.raw()) {
                let mask_words = dirty_tile_masks
                    .entry(tile_idx)
                    .or_insert([0u64; WORDS_PER_TILE]);
                mask_words[slot / 64] |= 1u64 << (slot % 64);
            } else {
                dirty_overlay_ids.push(id);
            }
        }

        // Pre-charge replacement tiles for all dirty base tiles strictly BEFORE
        // mutating or copying any bytes. Under tight headroom, bypass repair.
        let dirty_tile_count = dirty_tile_masks.len();
        let Some(mut replacement_base_muts) =
            self.pool.try_acquire_tiles(dirty_tile_count, boundary)
        else {
            return Ok(Err(FallbackReason::BudgetDenied));
        };

        let mut text_dict = prev.text_dict.clone();
        let mut all_agg_values_int = prev.all_agg_values_int;
        let mut xid_bounds = (prev.min_xid, prev.max_xid);
        let mut new_base_tiles = prev.base_tiles.clone();
        let mut repaired_slots_count = 0u64;

        // Sort dirty tile indices for deterministic cache-friendly traversal.
        let mut dirty_tiles_sorted: Vec<(usize, [u64; WORDS_PER_TILE])> =
            dirty_tile_masks.into_iter().collect();
        dirty_tiles_sorted.sort_unstable_by_key(|(tile_idx, _)| *tile_idx);

        // Phase 2: Copy-on-write each dirty base tile and patch ONLY dirty slots
        // via `trailing_zeros()` + `word &= word - 1`.
        for (tile_idx, words) in dirty_tiles_sorted {
            let mut tile_mut = replacement_base_muts
                .pop()
                .expect("pre-charged exact dirty tile count");
            tile_mut
                .as_mut_slice()
                .copy_from_slice(prev.base_tiles[tile_idx].as_slice());

            for (word_idx, mut mask) in words.into_iter().enumerate() {
                while mask != 0 {
                    let bit = mask.trailing_zeros() as usize;
                    mask &= mask - 1;
                    let slot = word_idx * 64 + bit;
                    let entity_id =
                        EntityId::new(tile_entity_id_at(&prev.base_tiles[tile_idx], slot));
                    let Some(patched_row) = resolve_repaired_base_row(
                        view,
                        entity_id,
                        limit_bytes,
                        request,
                        &mut text_dict,
                        &mut all_agg_values_int,
                    )?
                    else {
                        self.pool.retire_mut(tile_mut);
                        for unused in replacement_base_muts {
                            self.pool.retire_mut(unused);
                        }
                        // Retire any replacement tiles already placed into `new_base_tiles`.
                        retire_newly_allocated_base_tiles(
                            &self.pool,
                            &prev.base_tiles,
                            new_base_tiles,
                        );
                        return Ok(Err(FallbackReason::UnsupportedValue));
                    };
                    widen_xid_bounds(&mut xid_bounds, &patched_row);
                    write_tile_row_at(&mut tile_mut, slot, &patched_row);
                    repaired_slots_count += 1;
                }
            }
            new_base_tiles[tile_idx] = tile_mut.freeze();
        }

        // Phase 3: Repair `overlay_tiles` if any overlay-only IDs changed.
        let mut repaired_overlay_count = 0u64;
        let (new_overlay_tiles, new_overlay_row_count) = if dirty_overlay_ids.is_empty() {
            (prev.overlay_tiles.clone(), prev.overlay_row_count)
        } else {
            let dirty_set: HashSet<EntityId> = dirty_overlay_ids.iter().copied().collect();
            let mut merged_overlay: Vec<CompactProjRow> =
                Vec::with_capacity(prev.overlay_row_count + dirty_overlay_ids.len());

            // Keep unchanged overlay rows in ascending entity_id order.
            for (t_idx, tile) in prev.overlay_tiles.iter().enumerate() {
                let count = prev.overlay_tile_rows(t_idx);
                for slot in 0..count {
                    let row = tile_row_at(tile, slot);
                    if !dirty_set.contains(&EntityId::new(row.entity_id)) {
                        merged_overlay.push(row);
                    }
                }
            }

            // Re-read dirty overlay-only IDs from authoritative resident segments.
            for id in dirty_overlay_ids {
                let mut row_opt: Option<CompactProjRow> = None;
                let mut row_unsupported = false;
                let _ = view.visit_resident(id, limit_bytes, |entity| {
                    match compact_row_from_entity(
                        entity,
                        request,
                        &mut text_dict,
                        &mut all_agg_values_int,
                    ) {
                        Some(row) => row_opt = Some(row),
                        None => row_unsupported = true,
                    }
                    true
                })?;
                if row_unsupported {
                    retire_newly_allocated_base_tiles(&self.pool, &prev.base_tiles, new_base_tiles);
                    return Ok(Err(FallbackReason::UnsupportedValue));
                }
                if let Some(row) = row_opt {
                    widen_xid_bounds(&mut xid_bounds, &row);
                    merged_overlay.push(row);
                }
                repaired_overlay_count += 1;
            }
            merged_overlay.sort_unstable_by_key(|r| r.entity_id);
            let new_count = merged_overlay.len();
            let needed_tiles = new_count.div_ceil(ROWS_PER_ELASTIC_TILE);
            let Some(mut overlay_muts) = self.pool.try_acquire_tiles(needed_tiles, boundary) else {
                retire_newly_allocated_base_tiles(&self.pool, &prev.base_tiles, new_base_tiles);
                return Ok(Err(FallbackReason::BudgetDenied));
            };
            for (i, row) in merged_overlay.iter().enumerate() {
                write_tile_row_at(
                    &mut overlay_muts[i / ROWS_PER_ELASTIC_TILE],
                    i % ROWS_PER_ELASTIC_TILE,
                    row,
                );
            }
            (
                overlay_muts
                    .into_iter()
                    .map(ElasticTileMut::freeze)
                    .collect(),
                new_count,
            )
        };

        // Phase 4: Without a snapshot, a change during the repair could show one
        // half of an `UPDATE`. A snapshot hides such a change, and because the
        // new generation keeps the cut from before it, the next query applies it.
        if !hides_later_changes
            && (manager.checkpoint_revisions() != expected_revisions
                || view.removed_identities().as_slice() != expected_removed)
        {
            retire_newly_allocated_base_tiles(&self.pool, &prev.base_tiles, new_base_tiles);
            if !Arc::ptr_eq_tile_slices(&prev.overlay_tiles, &new_overlay_tiles) {
                self.pool.retire_tiles(new_overlay_tiles);
            }
            return Ok(Err(FallbackReason::RacedMutation));
        }

        let aux_bytes = estimate_generation_aux_bytes(
            prev.base_tile_max_ids.len(),
            expected_removed.len(),
            expected_revisions.len(),
            text_dict.bytes_estimated,
        );
        let Some(aux_guard) = self.pool.try_reserve_aux_bytes(aux_bytes) else {
            retire_newly_allocated_base_tiles(&self.pool, &prev.base_tiles, new_base_tiles);
            if !Arc::ptr_eq_tile_slices(&prev.overlay_tiles, &new_overlay_tiles) {
                self.pool.retire_tiles(new_overlay_tiles);
            }
            return Ok(Err(FallbackReason::BudgetDenied));
        };

        let (min_xid, max_xid) = xid_bounds;

        self.repaired_base_slots
            .fetch_add(repaired_slots_count, Ordering::Relaxed);
        self.repaired_overlay_rows
            .fetch_add(repaired_overlay_count, Ordering::Relaxed);

        Ok(Ok(Arc::new(SqlProjectionGeneration {
            cut: prev.cut.clone(),
            captured_at,
            overlay_revisions: expected_revisions.to_vec(),
            removed_ids: expected_removed.to_vec(),
            base_tiles: new_base_tiles,
            base_row_count: prev.base_row_count,
            base_tile_max_ids: prev.base_tile_max_ids.clone(),
            overlay_tiles: new_overlay_tiles,
            overlay_row_count: new_overlay_row_count,
            text_dict,
            min_xid,
            max_xid,
            all_agg_values_int,
            _aux_guard: aux_guard,
        })))
    }

    /// Execute a clean, bitmap-free serial streaming scan over the validated
    /// projection generation, evaluating full MVCC visibility on every row.
    ///
    /// Used for `aggregate_pushdown_dispatch` (`MIN`/`MAX`/`COUNT(col)`/`SUM`/
    /// `AVG`) and single-worker scans.
    pub fn try_scan_projected(
        &self,
        manager: &SegmentManager,
        snapshot: Option<&SnapshotContext>,
        request: &ElasticProjectionRequest<'_>,
        visit: impl FnMut(ElasticProjectedRow<'_>) -> Result<bool, RedDBError>,
    ) -> Result<ElasticProjectionScanOutcome<()>, RedDBError> {
        let Some(gen) = self
            .acquire_or_build_generation(manager, snapshot, request)
            .map_err(RedDBError::from)?
        else {
            return Ok(ElasticProjectionScanOutcome::Fallback);
        };
        let covered = self.note_coverage(&gen, snapshot);
        let scan_started = Instant::now();
        let outcome = Self::scan_generation_serial(
            &gen,
            snapshot,
            covered,
            request.agg_col_names.len(),
            visit,
        )?;
        self.last_scan_us
            .store(scan_started.elapsed().as_micros() as u64, Ordering::Relaxed);
        self.last_effective_workers.store(1, Ordering::Relaxed);
        if matches!(outcome, ElasticProjectionScanOutcome::Handled(())) {
            self.serial_hits.fetch_add(1, Ordering::Relaxed);
        } else {
            self.record_fallback(FallbackReason::UnsupportedValue);
        }
        Ok(outcome)
    }

    /// Unified single-lookup execution for backed single-column `GROUP BY`
    /// numeric aggregations (`aggregate.rs`).
    ///
    /// Acquires/builds/repairs the certified generation ONCE per query:
    /// - Evaluates `SnapshotManager::snapshot_covers_count(min_xid..=max_xid)`
    ///   ONCE per scan so clean committed scans skip per-row `state.read()`
    ///   locks entirely while preserving 100% exact MVCC semantics.
    /// - When `workers > 1`, `all_agg_values_int`, `total_rows >= 16,384`, and
    ///   `allow_parallel`, executes a lock-free parallel exact `i128` fold
    ///   directly across pinned `64 KiB` tiles (returning `Handled(Some(folded))`).
    /// - Otherwise executes the linear bitmap-free `64 B` tile scan via `visit`
    ///   (returning `Handled(None)`).
    /// - When ineligible, passive-gated, or under pressure, returns `Fallback`.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn try_execute_backed_agg(
        &self,
        manager: &SegmentManager,
        snapshot: Option<&SnapshotContext>,
        request: &ElasticProjectionRequest<'_>,
        sum_slots: usize,
        ranges: &[ProjectedRange],
        workers: usize,
        allow_parallel: bool,
        max_groups: usize,
        cancel: &crate::runtime::query_budget::QueryCancellationHandle,
        visit: impl FnMut(ElasticProjectedRow<'_>) -> Result<bool, RedDBError>,
    ) -> Result<
        ElasticProjectionScanOutcome<
            Option<HashMap<ElasticFoldGroupKey, ElasticParallelIntGroupState>>,
        >,
        RedDBError,
    > {
        let Some(gen) = self
            .acquire_or_build_generation(manager, snapshot, request)
            .map_err(RedDBError::from)?
        else {
            return Ok(ElasticProjectionScanOutcome::Fallback);
        };

        let covered = self.note_coverage(&gen, snapshot);

        let scan_started = Instant::now();
        let can_parallel = !cfg!(target_family = "wasm")
            && allow_parallel
            && workers > 1
            && gen.all_agg_values_int
            && gen.total_rows() >= PARALLEL_TILE_SCAN_MIN_ROWS;
        if can_parallel {
            let base_tile_count = gen.base_tiles.len();
            let effective_workers = workers.min(base_tile_count.div_ceil(4).max(1)).max(1);
            if effective_workers > 1 {
                if let Some(folded) = Self::fold_generation_parallel_exact_int(
                    &gen,
                    snapshot,
                    covered,
                    sum_slots,
                    ranges,
                    effective_workers,
                    max_groups,
                    cancel,
                )? {
                    self.last_scan_us
                        .store(scan_started.elapsed().as_micros() as u64, Ordering::Relaxed);
                    self.last_effective_workers
                        .store(effective_workers as u64, Ordering::Relaxed);
                    self.parallel_hits.fetch_add(1, Ordering::Relaxed);
                    return Ok(ElasticProjectionScanOutcome::Handled(Some(folded)));
                }
            }
        }

        let outcome = Self::scan_generation_serial(
            &gen,
            snapshot,
            covered,
            request.agg_col_names.len(),
            visit,
        )?;
        self.last_scan_us
            .store(scan_started.elapsed().as_micros() as u64, Ordering::Relaxed);
        self.last_effective_workers.store(1, Ordering::Relaxed);
        match outcome {
            ElasticProjectionScanOutcome::Handled(()) => {
                self.serial_hits.fetch_add(1, Ordering::Relaxed);
                Ok(ElasticProjectionScanOutcome::Handled(None))
            }
            ElasticProjectionScanOutcome::Fallback => {
                self.record_fallback(FallbackReason::UnsupportedValue);
                Ok(ElasticProjectionScanOutcome::Fallback)
            }
        }
    }

    /// Whether the scan can skip the check of each version, counted.
    fn note_coverage(
        &self,
        gen: &SqlProjectionGeneration,
        snapshot: Option<&SnapshotContext>,
    ) -> bool {
        let covered = generation_covered_by_snapshot(gen, snapshot);
        if covered {
            self.covered_snapshot_scans.fetch_add(1, Ordering::Relaxed);
            return true;
        }
        self.checked_snapshot_scans.fetch_add(1, Ordering::Relaxed);
        if snapshot.is_some_and(|ctx| {
            gen.max_xid <= ctx.snapshot.xid
                && !ctx
                    .snapshot
                    .in_progress
                    .iter()
                    .any(|xid| (gen.min_xid..=gen.max_xid).contains(xid))
        }) {
            self.aborted_range_scans.fetch_add(1, Ordering::Relaxed);
        }
        false
    }

    fn scan_generation_serial(
        gen: &SqlProjectionGeneration,
        snapshot: Option<&SnapshotContext>,
        covered_by_snapshot: bool,
        agg_slots: usize,
        mut visit: impl FnMut(ElasticProjectedRow<'_>) -> Result<bool, RedDBError>,
    ) -> Result<ElasticProjectionScanOutcome<()>, RedDBError> {
        for (tiles, total_rows) in [
            (&gen.base_tiles, gen.base_row_count),
            (&gen.overlay_tiles, gen.overlay_row_count),
        ] {
            for (tile_idx, tile) in tiles.iter().enumerate() {
                let start = tile_idx * ROWS_PER_ELASTIC_TILE;
                let count = total_rows.saturating_sub(start).min(ROWS_PER_ELASTIC_TILE);
                let slice = tile.as_slice();
                for slot in 0..count {
                    let offset = slot * COMPACT_PROJ_ROW_BYTES;
                    let row = CompactProjRow::decode_from(
                        &slice[offset..offset + COMPACT_PROJ_ROW_BYTES],
                    );
                    if !row.is_present() {
                        continue;
                    }
                    let visible = if covered_by_snapshot {
                        row.xmax == 0
                    } else {
                        row_visible_at_snapshot(snapshot, &row)
                    };
                    if !visible {
                        continue;
                    }
                    let Some(group_value) = decode_group_value(&row, &gen.text_dict) else {
                        return Ok(ElasticProjectionScanOutcome::Fallback);
                    };
                    let mut agg_f64 = [None; MAX_PROJECTED_AGG_SLOTS];
                    for (s, value) in agg_f64[..agg_slots].iter_mut().enumerate() {
                        *value = row.agg_as_f64(s);
                    }
                    if !visit(ElasticProjectedRow {
                        entity_id: EntityId::new(row.entity_id),
                        group_value,
                        agg_f64,
                        raw: row,
                    })? {
                        return Ok(ElasticProjectionScanOutcome::Handled(()));
                    }
                }
            }
        }
        Ok(ElasticProjectionScanOutcome::Handled(()))
    }

    /// Every value in `gen` is an exact integer or NULL, so each condition has
    /// an answer here.
    #[allow(clippy::too_many_arguments)]
    fn fold_generation_parallel_exact_int(
        gen: &SqlProjectionGeneration,
        snapshot: Option<&SnapshotContext>,
        covered_by_snapshot: bool,
        agg_slots: usize,
        ranges: &[ProjectedRange],
        effective_workers: usize,
        max_groups: usize,
        cancel: &crate::runtime::query_budget::QueryCancellationHandle,
    ) -> Result<Option<HashMap<ElasticFoldGroupKey, ElasticParallelIntGroupState>>, RedDBError>
    {
        let base_tile_count = gen.base_tiles.len();
        let mut merged = HashMap::<ElasticFoldGroupKey, ElasticParallelIntGroupState>::new();

        // Partition immutable `base_tiles` disjointly across `effective_workers`
        // scoped threads with zero locks during the hot 64 B tile loop.
        let part_results: Vec<
            Result<HashMap<ElasticFoldGroupKey, ElasticParallelIntGroupState>, RedDBError>,
        > = std::thread::scope(|scope| {
            let mut handles = Vec::with_capacity(effective_workers);
            for w in 0..effective_workers {
                let start_tile = base_tile_count * w / effective_workers;
                let end_tile = base_tile_count * (w + 1) / effective_workers;
                handles.push(scope.spawn(move || {
                    let mut local: HashMap<ElasticFoldGroupKey, ElasticParallelIntGroupState> =
                        HashMap::with_capacity(64);
                    let mut scanned = 0u32;
                    for tile_idx in start_tile..end_tile {
                        let tile = &gen.base_tiles[tile_idx];
                        let count = gen.base_tile_rows(tile_idx);
                        let slice = tile.as_slice();
                        for slot in 0..count {
                            if cancel.is_active() && (scanned & 255) == 0 {
                                cancel.check()?;
                            }
                            scanned = scanned.wrapping_add(1);
                            let offset = slot * COMPACT_PROJ_ROW_BYTES;
                            let row = CompactProjRow::decode_from(
                                &slice[offset..offset + COMPACT_PROJ_ROW_BYTES],
                            );
                            if !row.is_present() {
                                continue;
                            }
                            let visible = if covered_by_snapshot {
                                row.xmax == 0
                            } else {
                                row_visible_at_snapshot(snapshot, &row)
                            };
                            if !visible || row_in_ranges(&row, ranges) != Some(true) {
                                continue;
                            }
                            let Some(gkey) = decode_fold_group_key(&row, &gen.text_dict) else {
                                return Err(RedDBError::Internal(
                                    "elastic projection group key decode failed".into(),
                                ));
                            };
                            if let Some(st) = local.get_mut(&gkey) {
                                st.add_row(&row, agg_slots);
                            } else {
                                crate::runtime::materialization_limit::check(
                                    "aggregation",
                                    local.len() + 1,
                                    max_groups,
                                )?;
                                let mut st = ElasticParallelIntGroupState::default();
                                st.add_row(&row, agg_slots);
                                local.insert(gkey, st);
                            }
                        }
                    }
                    Ok(local)
                }));
            }
            handles
                .into_iter()
                .map(|h| {
                    h.join().unwrap_or_else(|_| {
                        Err(RedDBError::Internal(
                            "elastic projection worker panicked".into(),
                        ))
                    })
                })
                .collect()
        });

        for part in part_results {
            let local = part?;
            for (gkey, st) in local {
                if let Some(dst) = merged.get_mut(&gkey) {
                    dst.merge(&st, agg_slots);
                } else {
                    crate::runtime::materialization_limit::check(
                        "aggregation",
                        merged.len() + 1,
                        max_groups,
                    )?;
                    merged.insert(gkey, st);
                }
            }
        }

        // Fold any overlay-only tiles serially after base partition merge.
        for (tile_idx, tile) in gen.overlay_tiles.iter().enumerate() {
            let count = gen.overlay_tile_rows(tile_idx);
            let slice = tile.as_slice();
            for slot in 0..count {
                let offset = slot * COMPACT_PROJ_ROW_BYTES;
                let row =
                    CompactProjRow::decode_from(&slice[offset..offset + COMPACT_PROJ_ROW_BYTES]);
                if !row.is_present() {
                    continue;
                }
                let visible = if covered_by_snapshot {
                    row.xmax == 0
                } else {
                    row_visible_at_snapshot(snapshot, &row)
                };
                if !visible || row_in_ranges(&row, ranges) != Some(true) {
                    continue;
                }
                let Some(gkey) = decode_fold_group_key(&row, &gen.text_dict) else {
                    return Ok(None);
                };
                if let Some(st) = merged.get_mut(&gkey) {
                    st.add_row(&row, agg_slots);
                } else {
                    crate::runtime::materialization_limit::check(
                        "aggregation",
                        merged.len() + 1,
                        max_groups,
                    )?;
                    let mut st = ElasticParallelIntGroupState::default();
                    st.add_row(&row, agg_slots);
                    merged.insert(gkey, st);
                }
            }
        }

        Ok(Some(merged))
    }
}

/// Compute `(min_nonzero_xid, max_xid)` across every present row's `xmin` and
/// `xmax` in a clean generation so reads can validate snapshot coverage in O(1)
/// via `SnapshotManager::snapshot_covers_count` (eliminating per-row
/// `state.read()` `RwLock` acquisitions during hot tile scans).
fn compute_generation_xid_bounds(
    base_tiles: &[ElasticTile],
    base_row_count: usize,
    overlay_tiles: &[ElasticTile],
    overlay_row_count: usize,
) -> (u64, u64) {
    let mut min_xid = u64::MAX;
    let mut max_xid = 0u64;
    for (tiles, total_rows) in [
        (base_tiles, base_row_count),
        (overlay_tiles, overlay_row_count),
    ] {
        for (tile_idx, tile) in tiles.iter().enumerate() {
            let start = tile_idx * ROWS_PER_ELASTIC_TILE;
            let count = total_rows.saturating_sub(start).min(ROWS_PER_ELASTIC_TILE);
            let slice = tile.as_slice();
            for slot in 0..count {
                let offset = slot * COMPACT_PROJ_ROW_BYTES;
                let row =
                    CompactProjRow::decode_from(&slice[offset..offset + COMPACT_PROJ_ROW_BYTES]);
                if !row.is_present() {
                    continue;
                }
                if row.xmin != 0 {
                    min_xid = min_xid.min(row.xmin);
                    max_xid = max_xid.max(row.xmin);
                }
                if row.xmax != 0 {
                    min_xid = min_xid.min(row.xmax);
                    max_xid = max_xid.max(row.xmax);
                }
            }
        }
    }
    if max_xid == 0 {
        (0, 0)
    } else {
        (min_xid, max_xid)
    }
}

/// Bounds that also cover `row`. They only grow, so that a repair doesn't read
/// every row again. Wider bounds make a scan check versions one by one, which
/// gives the same answer.
fn widen_xid_bounds((min_xid, max_xid): &mut (u64, u64), row: &CompactProjRow) {
    if !row.is_present() {
        return;
    }
    for xid in [row.xmin, row.xmax] {
        if xid != 0 {
            *min_xid = if *max_xid == 0 {
                xid
            } else {
                xid.min(*min_xid)
            };
            *max_xid = xid.max(*max_xid);
        }
    }
}

/// True when `snapshot` is proven to cover every nonzero `xmin` and `xmax` in
/// `gen` with zero aborted or in-progress transactions in `[min_xid..=max_xid]`.
///
/// Under that proof (and with `own_xids.is_empty()` and `branch.is_none()`
/// already enforced at entry), `visibility_check(ctx, xmin, xmax)` reduces
/// identically to `row.xmax == 0` with zero per-row `SnapshotManager` locking.
#[inline]
fn generation_covered_by_snapshot(
    gen: &SqlProjectionGeneration,
    snapshot: Option<&SnapshotContext>,
) -> bool {
    match snapshot {
        None => true,
        Some(ctx) => {
            gen.max_xid == 0
                || ctx
                    .manager
                    .snapshot_covers_count(&ctx.snapshot, gen.min_xid, gen.max_xid)
        }
    }
}

/// Exact MVCC visibility check matching `SegmentManager::try_scan_projected_for_group_agg`
/// (`backing.rs:1386-1406`). A matching projection generation NEVER grants visibility.
#[inline]
fn row_visible_at_snapshot(snapshot: Option<&SnapshotContext>, row: &CompactProjRow) -> bool {
    match snapshot {
        Some(ctx) => {
            if row.xmax != 0 && ctx.hides_contested_predecessor(EntityId::new(row.entity_id)) {
                false
            } else {
                reddb_engine::transaction::read::visibility_check(ctx, row.xmin, row.xmax)
            }
        }
        None => row.xmax == 0,
    }
}

#[inline]
fn decode_group_value<'a>(
    row: &CompactProjRow,
    text_dict: &'a TextGroupDict,
) -> Option<BorrowedGroupValue<'a>> {
    match row.group_kind() {
        GROUP_KIND_NULL => Some(BorrowedGroupValue::Null),
        GROUP_KIND_BOOL => Some(BorrowedGroupValue::Bool(row.group_raw != 0)),
        GROUP_KIND_INT => Some(BorrowedGroupValue::Int(row.group_raw)),
        GROUP_KIND_BIGINT => Some(BorrowedGroupValue::BigInt(row.group_raw)),
        GROUP_KIND_UINT => Some(BorrowedGroupValue::UInt(row.group_raw as u64)),
        GROUP_KIND_TEXT => text_dict
            .get(row.group_raw as u32)
            .map(|arc| BorrowedGroupValue::Text(arc.as_ref())),
        _ => None,
    }
}

#[inline]
fn decode_fold_group_key(
    row: &CompactProjRow,
    text_dict: &TextGroupDict,
) -> Option<ElasticFoldGroupKey> {
    match row.group_kind() {
        GROUP_KIND_NULL => Some(ElasticFoldGroupKey::Null),
        GROUP_KIND_BOOL => Some(ElasticFoldGroupKey::Bool(row.group_raw != 0)),
        GROUP_KIND_INT => Some(ElasticFoldGroupKey::Int(row.group_raw)),
        GROUP_KIND_BIGINT => Some(ElasticFoldGroupKey::BigInt(row.group_raw)),
        GROUP_KIND_UINT => Some(ElasticFoldGroupKey::UInt(row.group_raw as u64)),
        GROUP_KIND_TEXT => text_dict
            .get(row.group_raw as u32)
            .map(|arc| ElasticFoldGroupKey::Text(Arc::clone(arc))),
        _ => None,
    }
}

/// Packs saved rows into projected rows for one build.
struct BaseRowReader<'a> {
    request: &'a ElasticProjectionRequest<'a>,
    spec: GroupAggProjectionSpec<'a>,
    vocab: LeafVocabCache,
}

impl<'a> BaseRowReader<'a> {
    fn new(request: &'a ElasticProjectionRequest<'a>) -> Self {
        let slots = request.agg_col_names.len();
        let mut agg_col_names = [""; MAX_PROJECTED_AGG_SLOTS];
        agg_col_names[..slots].copy_from_slice(request.agg_col_names);
        let mut agg_col_indices = [None; MAX_PROJECTED_AGG_SLOTS];
        agg_col_indices[..slots].copy_from_slice(request.agg_col_indices);
        Self {
            request,
            spec: GroupAggProjectionSpec {
                group_col_name: request.group_col_name,
                group_col_idx: request.group_col_idx,
                agg_col_names,
                agg_col_indices,
                agg_slot_count: slots,
                compared_slots: 0,
                exact_slots: (1u8 << slots) - 1,
            },
            vocab: LeafVocabCache::default(),
        }
    }

    /// `None` when a projection cannot store one of the values.
    fn pack(
        &mut self,
        view: &PinnedBackingView<'_>,
        id: EntityId,
        payload: &BorrowedRecordPayload<'_>,
        limit_bytes: usize,
        text_dict: &mut TextGroupDict,
        all_agg_values_int: &mut bool,
    ) -> Result<Option<CompactProjRow>, StoreError> {
        match view.project_base_record(id, payload, limit_bytes, &self.spec, &mut self.vocab)? {
            ProjectedRowOutcome::ModerationHidden => Ok(Some(CompactProjRow::absent(id.raw()))),
            ProjectedRowOutcome::Projected(row) => Ok(compact_row_from_projected(
                id.raw(),
                row.xmin,
                row.xmax,
                row.group_value,
                &row.agg_values,
                row.float_slots,
                row.bigint_slots,
                self.spec.agg_slot_count,
                text_dict,
                all_agg_values_int,
            )),
            ProjectedRowOutcome::NeedFullDecode => {
                let entity = view.decode_base_record(&payload.to_owned_record(id), limit_bytes)?;
                Ok(compact_row_from_entity(
                    &entity,
                    self.request,
                    text_dict,
                    all_agg_values_int,
                ))
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn compact_row_from_projected(
    entity_id: u64,
    xmin: u64,
    xmax: u64,
    group_value: BorrowedGroupValue<'_>,
    agg_values: &[Option<f64>; MAX_PROJECTED_AGG_SLOTS],
    float_slots: u8,
    bigint_slots: u8,
    agg_slot_count: usize,
    text_dict: &mut TextGroupDict,
    all_agg_values_int: &mut bool,
) -> Option<CompactProjRow> {
    let (group_kind, group_raw) = match group_value {
        BorrowedGroupValue::Null => (GROUP_KIND_NULL, 0i64),
        BorrowedGroupValue::Bool(b) => (GROUP_KIND_BOOL, i64::from(b)),
        BorrowedGroupValue::Int(n) => (GROUP_KIND_INT, n),
        BorrowedGroupValue::BigInt(n) => (GROUP_KIND_BIGINT, n),
        BorrowedGroupValue::UInt(u) => (GROUP_KIND_UINT, u as i64),
        BorrowedGroupValue::Text(s) => (GROUP_KIND_TEXT, i64::from(text_dict.intern(s)?)),
        BorrowedGroupValue::Uuid(_) | BorrowedGroupValue::Unsupported => return None,
    };

    let mut flags = FLAG_PRESENT | (group_kind << GROUP_KIND_SHIFT);
    let mut val_bits = [0u64; MAX_ELASTIC_AGG_SLOTS];
    for slot in 0..agg_slot_count {
        if let Some(f) = agg_values[slot] {
            flags |= 1u64 << (AGG_VALID_SHIFT + slot as u32);
            // Exact integer representation when lossless in `f64` (<= 2^53).
            // A stored float stays a float, also when it has no fraction.
            if float_slots & (1u8 << slot) == 0
                && f.is_finite()
                && f.fract() == 0.0
                && (-9_007_199_254_740_992.0..=9_007_199_254_740_992.0).contains(&f)
            {
                flags |= 1u64 << (AGG_IS_INT_SHIFT + slot as u32);
                if bigint_slots & (1u8 << slot) != 0 {
                    flags |= 1u64 << (AGG_IS_BIGINT_SHIFT + slot as u32);
                }
                val_bits[slot] = (f as i64) as u64;
            } else {
                *all_agg_values_int = false;
                val_bits[slot] = f.to_bits();
            }
        }
    }

    Some(CompactProjRow {
        entity_id,
        xmin,
        xmax,
        group_raw,
        val_bits,
        flags,
    })
}

fn compact_row_from_entity(
    entity: &UnifiedEntity,
    request: &ElasticProjectionRequest<'_>,
    text_dict: &mut TextGroupDict,
    all_agg_values_int: &mut bool,
) -> Option<CompactProjRow> {
    if reddb_engine::storage::visibility::entity_moderation_hidden(entity) {
        return Some(CompactProjRow::absent(entity.id.raw()));
    }
    let row = entity.data.as_row()?;

    let group_val = row
        .get_field_at(request.group_col_idx, request.group_col_name)
        .unwrap_or(&Value::Null);
    let (group_kind, group_raw) = match group_val {
        Value::Null => (GROUP_KIND_NULL, 0i64),
        Value::Boolean(b) => (GROUP_KIND_BOOL, i64::from(*b)),
        Value::Integer(n) => (GROUP_KIND_INT, *n),
        Value::BigInt(n) => (GROUP_KIND_BIGINT, *n),
        Value::UnsignedInteger(u) => (GROUP_KIND_UINT, *u as i64),
        Value::Text(s) => (GROUP_KIND_TEXT, i64::from(text_dict.intern(s.as_ref())?)),
        _ => return None,
    };

    let mut flags = FLAG_PRESENT | (group_kind << GROUP_KIND_SHIFT);
    let mut val_bits = [0u64; MAX_ELASTIC_AGG_SLOTS];
    for (slot, (&col_name, &col_idx)) in request
        .agg_col_names
        .iter()
        .zip(request.agg_col_indices.iter())
        .enumerate()
    {
        if let Some(val) = row.get_field_at(col_idx, col_name) {
            match val {
                Value::Null => {}
                Value::Integer(n) | Value::BigInt(n) => {
                    flags |= 1u64 << (AGG_VALID_SHIFT + slot as u32);
                    flags |= 1u64 << (AGG_IS_INT_SHIFT + slot as u32);
                    if matches!(val, Value::BigInt(_)) {
                        flags |= 1u64 << (AGG_IS_BIGINT_SHIFT + slot as u32);
                    }
                    val_bits[slot] = *n as u64;
                }
                Value::UnsignedInteger(u) => {
                    // A larger one has no exact form here.
                    let n = i64::try_from(*u).ok()?;
                    flags |= 1u64 << (AGG_VALID_SHIFT + slot as u32);
                    flags |= 1u64 << (AGG_IS_INT_SHIFT + slot as u32);
                    flags |= 1u64 << (AGG_IS_UINT_SHIFT + slot as u32);
                    val_bits[slot] = n as u64;
                }
                Value::Float(f) => {
                    flags |= 1u64 << (AGG_VALID_SHIFT + slot as u32);
                    *all_agg_values_int = false;
                    val_bits[slot] = f.to_bits();
                }
                _ => return None,
            }
        }
    }

    Some(CompactProjRow {
        entity_id: entity.id.raw(),
        xmin: entity.xmin,
        xmax: entity.xmax,
        group_raw,
        val_bits,
        flags,
    })
}

fn resolve_repaired_base_row(
    view: &PinnedBackingView<'_>,
    entity_id: EntityId,
    limit_bytes: usize,
    request: &ElasticProjectionRequest<'_>,
    text_dict: &mut TextGroupDict,
    all_agg_values_int: &mut bool,
) -> Result<Option<CompactProjRow>, StoreError> {
    // 1. Authoritative resident overlay shadows base.
    let mut overlay_row: Option<CompactProjRow> = None;
    let mut unsupported = false;
    let in_overlay = view
        .visit_resident(entity_id, limit_bytes, |entity| {
            match compact_row_from_entity(entity, request, text_dict, all_agg_values_int) {
                Some(row) => overlay_row = Some(row),
                None => unsupported = true,
            }
            true
        })?
        .is_some();
    if unsupported {
        return Ok(None);
    }
    if in_overlay {
        return Ok(overlay_row);
    }
    // 2. Removed physical base row -> mark slot absent.
    if view.is_removed(entity_id) {
        return Ok(Some(CompactProjRow::absent(entity_id.raw())));
    }
    // 3. Otherwise re-decode from authoritative immutable base.
    let Some(record) = view.source().get_record(entity_id, limit_bytes)? else {
        return Ok(Some(CompactProjRow::absent(entity_id.raw())));
    };
    let entity = view.decode_base_record(&record, limit_bytes)?;
    Ok(compact_row_from_entity(
        &entity,
        request,
        text_dict,
        all_agg_values_int,
    ))
}

fn locate_slot_in_mut_tiles(
    tiles: &[ElasticTileMut],
    tile_max_ids: &[u64],
    total_rows: usize,
    entity_id: u64,
) -> Option<(usize, usize)> {
    if total_rows == 0 {
        return None;
    }
    let tile_idx = tile_max_ids.partition_point(|&max_id| max_id < entity_id);
    if tile_idx >= tiles.len() {
        return None;
    }
    let slice = tiles[tile_idx].as_slice();
    let start = tile_idx * ROWS_PER_ELASTIC_TILE;
    let count = total_rows.saturating_sub(start).min(ROWS_PER_ELASTIC_TILE);
    let mut lo = 0usize;
    let mut hi = count;
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        let offset = mid * COMPACT_PROJ_ROW_BYTES;
        let mid_id = u64::from_ne_bytes(slice[offset..offset + 8].try_into().unwrap());
        if mid_id < entity_id {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    if lo < count {
        let offset = lo * COMPACT_PROJ_ROW_BYTES;
        let found_id = u64::from_ne_bytes(slice[offset..offset + 8].try_into().unwrap());
        if found_id == entity_id {
            return Some((tile_idx, lo));
        }
    }
    None
}

#[inline]
fn tile_arc_ptr(tile: &ElasticTile) -> *const u8 {
    tile.as_slice().as_ptr()
}

fn retire_newly_allocated_base_tiles(
    pool: &ElasticSlabPool,
    prev_tiles: &[ElasticTile],
    candidate_tiles: Vec<ElasticTile>,
) {
    let newly_created: Vec<ElasticTile> = candidate_tiles
        .into_iter()
        .enumerate()
        .filter_map(|(idx, tile)| {
            if prev_tiles
                .get(idx)
                .is_some_and(|old| tile_arc_ptr(old) == tile_arc_ptr(&tile))
            {
                None
            } else {
                Some(tile)
            }
        })
        .collect();
    if !newly_created.is_empty() {
        pool.retire_tiles(newly_created);
    }
}

trait TileSlicePtrEq {
    fn ptr_eq_tile_slices(a: &[ElasticTile], b: &[ElasticTile]) -> bool;
}

impl TileSlicePtrEq for Arc<SqlProjectionGeneration> {
    fn ptr_eq_tile_slices(a: &[ElasticTile], b: &[ElasticTile]) -> bool {
        a.len() == b.len()
            && a.iter()
                .zip(b.iter())
                .all(|(x, y)| tile_arc_ptr(x) == tile_arc_ptr(y))
    }
}

fn sorted_dedup_removed(manager: &SegmentManager) -> Vec<EntityId> {
    let mut removed = manager.backing_removed_rows();
    if removed.len() > 1 {
        removed.sort_unstable();
        removed.dedup();
    }
    removed
}

fn extend_symmetric_diff(prev: &[EntityId], next: &[EntityId], out: &mut Vec<EntityId>) {
    let (mut i, mut j) = (0usize, 0usize);
    while i < prev.len() && j < next.len() {
        match prev[i].cmp(&next[j]) {
            std::cmp::Ordering::Equal => {
                i += 1;
                j += 1;
            }
            std::cmp::Ordering::Less => {
                out.push(prev[i]);
                i += 1;
            }
            std::cmp::Ordering::Greater => {
                out.push(next[j]);
                j += 1;
            }
        }
    }
    if i < prev.len() {
        out.extend_from_slice(&prev[i..]);
    }
    if j < next.len() {
        out.extend_from_slice(&next[j..]);
    }
}

fn estimate_generation_aux_bytes(
    base_tile_count: usize,
    removed_count: usize,
    revisions_count: usize,
    text_dict_bytes: u64,
) -> u64 {
    let dir = (base_tile_count as u64)
        .saturating_mul(8)
        .saturating_add((removed_count as u64).saturating_mul(8))
        .saturating_add((revisions_count as u64).saturating_mul(16))
        .saturating_add(512);
    dir.saturating_add(text_dict_bytes)
}

/// Compute a stable 64-bit schema fingerprint from the collection's declared
/// column names.
pub fn schema_fingerprint(cols: Option<&[String]>) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    let Some(cols) = cols else {
        return h;
    };
    for col in cols {
        for &b in col.as_bytes() {
            h ^= u64::from(b);
            h = h.wrapping_mul(0x0000_0100_0000_01b3);
        }
        h ^= 0xFF;
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    h
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{RedDBOptions, RedDBRuntime};
    use std::collections::BTreeMap;

    fn open_persistent_runtime(
        dir: &tempfile::TempDir,
        name: &str,
        budget_bytes: u64,
    ) -> RedDBRuntime {
        let options =
            RedDBOptions::persistent(dir.path().join(name)).with_memory_budget(budget_bytes);
        let mut rt = RedDBRuntime::with_options(options).expect("open persistent runtime");
        rt.stop_background_tasks_for_test();
        rt
    }

    fn run_group_agg_map(rt: &RedDBRuntime, sql: &str) -> BTreeMap<String, (i64, i64)> {
        let res = rt.execute_query(sql).expect("group query");
        let cols = &res.result.columns;
        let mut out = BTreeMap::new();
        for rec in &res.result.records {
            let key = format!("{:?}", rec.get(&cols[0]).unwrap_or(&Value::Null));
            let cnt = match rec.get(&cols[1]).unwrap_or(&Value::Null) {
                Value::Integer(n) => *n,
                other => panic!("expected integer count, got {other:?}"),
            };
            let sum = match rec.get(&cols[2]).unwrap_or(&Value::Null) {
                Value::Integer(n) => *n,
                Value::Float(f) => *f as i64,
                Value::Null => 0,
                other => panic!("expected numeric sum, got {other:?}"),
            };
            out.insert(key, (cnt, sum));
        }
        out
    }

    #[test]
    fn compact_proj_row_round_trips_all_supported_kinds() {
        let mut dict = TextGroupDict::default();
        let mut all_int = true;
        let row = compact_row_from_projected(
            42,
            10,
            0,
            BorrowedGroupValue::Text("tenant-7"),
            &[Some(1234.0), Some(-55.5), None, None],
            0,
            0,
            3,
            &mut dict,
            &mut all_int,
        )
        .expect("compact row");
        assert!(!all_int);
        let mut buf = [0u8; COMPACT_PROJ_ROW_BYTES];
        row.encode_into(&mut buf);
        let decoded = CompactProjRow::decode_from(&buf);
        assert_eq!(decoded, row);
        assert!(decoded.is_present());
        assert_eq!(
            decode_group_value(&decoded, &dict),
            Some(BorrowedGroupValue::Text("tenant-7"))
        );
        assert_eq!(decoded.agg_as_f64(0), Some(1234.0));
        assert!(decoded.agg_is_int(0));
        assert_eq!(decoded.agg_as_f64(1), Some(-55.5));
        assert!(!decoded.agg_is_int(1));
        assert_eq!(decoded.agg_as_f64(2), None);
    }

    #[test]
    fn stage2_projection_builds_repairs_preserves_backing_free_and_matches_exact_oracle() {
        let dir = tempfile::tempdir().expect("stage2 fixture");
        let rt = open_persistent_runtime(&dir, "stage2.rdb", 512 * 1024 * 1024);

        rt.execute_query(
            "CREATE TABLE accounts (id INTEGER PRIMARY KEY, tenant TEXT, balance INTEGER, payload TEXT)",
        )
        .expect("create table");
        let mut batch = Vec::new();
        for i in 1..=2_500i64 {
            let tenant = if i % 50 == 0 {
                "NULL".to_string()
            } else {
                format!("'t{}'", i % 16)
            };
            let bal = if i % 37 == 0 {
                "NULL".to_string()
            } else {
                ((i * 17) % 1000 - 200).to_string()
            };
            batch.push(format!("({i}, {tenant}, {bal}, 'payload-{i}')"));
            if batch.len() == 250 {
                let sql = format!(
                    "INSERT INTO accounts (id, tenant, balance, payload) VALUES {}",
                    batch.join(", ")
                );
                rt.execute_query(&sql).expect("insert batch");
                batch.clear();
            }
        }
        rt.checkpoint().expect("initial checkpoint");

        let manager = rt
            .db()
            .store()
            .get_collection("accounts")
            .expect("accounts");
        assert!(
            manager.has_backing(),
            "table must be backed after checkpoint"
        );

        let sql =
            "SELECT tenant, COUNT(*), SUM(balance) FROM accounts GROUP BY tenant ORDER BY tenant";
        // Query 1: passive repeat gate (observation #1 -> exact reader).
        let oracle_initial = run_group_agg_map(&rt, sql);
        let stats1 = rt
            .memory_accounting()
            .elastic_sql_projection_stats()
            .expect("projection cache initialized");
        assert_eq!(stats1.builds, 0);

        // Query 2: builds clean projection from pinned base.
        let cache = rt
            .memory_accounting()
            .initialized_sql_projections()
            .unwrap();
        let building = Arc::clone(&manager);
        *cache.test_hooks.during_build.lock() = Some(Box::new(move || {
            assert!(!building.backing_is_free());
            assert!(building
                .reserve_backing(std::time::Duration::ZERO)
                .is_some());
        }));
        let run2 = run_group_agg_map(&rt, sql);
        assert!(cache.test_hooks.during_build.lock().is_none());
        assert_eq!(run2, oracle_initial);
        let stats2 = rt
            .memory_accounting()
            .elastic_sql_projection_stats()
            .unwrap();
        assert_eq!(stats2.builds, 1);
        assert_eq!(stats2.hits, 1);
        assert!(stats2.covered_snapshot_scans >= 1);

        // CRITICAL TRAP #2 CHECK: cached projection holds ZERO Arc/Weak ref to
        // `backing.source`, so `backing_is_free()` MUST remain true!
        assert!(
            manager.backing_is_free(),
            "elastic projection must never retain any Arc/Weak handle to backing.source"
        );
        assert!(rt.memory_accounting().elastic_accel_bytes() > 0);

        // Query 3: clean bitmap-free hit without rebuilding or repairing.
        let run3 = run_group_agg_map(&rt, sql);
        assert_eq!(run3, oracle_initial);
        let stats3 = rt
            .memory_accounting()
            .elastic_sql_projection_stats()
            .unwrap();
        assert_eq!(stats3.builds, 1);
        assert_eq!(stats3.repairs, 0);
        assert_eq!(stats3.hits, 2);

        // Apply sparse edits: UPDATE (changed group membership + balance), DELETE, and INSERT!
        for i in (1..=64i64).step_by(2) {
            rt.execute_query(&format!(
                "UPDATE accounts SET tenant = 't{}', balance = {} WHERE id = {}",
                (i + 5) % 16,
                i * 100,
                i
            ))
            .expect("sparse update");
        }
        rt.execute_query("DELETE FROM accounts WHERE id IN (2, 4, 6, 50)")
            .expect("sparse delete");
        rt.execute_query(
            "INSERT INTO accounts (id, tenant, balance, payload) VALUES (9001, 't_new', 5000, 'p'), (9002, NULL, 777, 'p')",
        )
        .expect("sparse insert");

        // Query 4: triggers single-pass journal bitmap repair (NOT full rebuild)!
        let after_repair = run_group_agg_map(&rt, sql);
        let stats_after_repair = rt
            .memory_accounting()
            .elastic_sql_projection_stats()
            .unwrap();
        assert_eq!(stats_after_repair.repairs, 1);
        assert!(stats_after_repair.repaired_base_slots > 0);
        assert!(stats_after_repair.repaired_overlay_rows > 0);
        assert!(manager.backing_is_free());

        // Compare against exact unaccelerated oracle (shed cache + freeze pool).
        rt.memory_accounting()
            .shed_elastic_accelerators_under_pressure(1, Some((95, 100)), true, 0);
        assert_eq!(rt.memory_accounting().elastic_accel_bytes(), 0);

        let exact_oracle_after = run_group_agg_map(&rt, sql);
        assert_eq!(
            after_repair, exact_oracle_after,
            "repaired projection must match exact reader 100% across UPDATE/DELETE/INSERT/NULLs"
        );
    }

    #[test]
    fn stage2_projection_bypasses_edge_256mib_and_tx_local_writes_and_preserves_mvcc_snapshots() {
        // 1. Edge 256 MiB profile strictly bypasses with 0 elastic bytes.
        let dir_edge = tempfile::tempdir().expect("edge fixture");
        let rt_edge = open_persistent_runtime(&dir_edge, "edge.rdb", 256 * 1024 * 1024);
        rt_edge
            .execute_query("CREATE TABLE t (id INTEGER PRIMARY KEY, g INTEGER, v INTEGER)")
            .unwrap();
        let mut batch = Vec::with_capacity(250);
        for i in 1..=1_200 {
            batch.push(format!("({i}, {}, {})", i % 5, i * 10));
            if batch.len() == 250 || i == 1_200 {
                rt_edge
                    .execute_query(&format!(
                        "INSERT INTO t (id, g, v) VALUES {}",
                        batch.join(", ")
                    ))
                    .unwrap();
                batch.clear();
            }
        }
        rt_edge.checkpoint().unwrap();
        for _ in 0..3 {
            let r = rt_edge
                .execute_query("SELECT g, COUNT(*), SUM(v) FROM t GROUP BY g")
                .unwrap();
            assert_eq!(r.result.records.len(), 5);
        }
        assert_eq!(
            rt_edge
                .memory_accounting()
                .elastic_sql_projection_stats()
                .map_or(0, |s| s.builds),
            0
        );
        assert_eq!(rt_edge.memory_accounting().elastic_accel_bytes(), 0);

        // 2. Transaction-local writes see own uncommitted changes without polluting cache,
        //    and aborted writes stay hidden after rollback.
        let dir_tx = tempfile::tempdir().expect("tx fixture");
        let rt_tx = open_persistent_runtime(&dir_tx, "tx.rdb", 512 * 1024 * 1024);
        rt_tx
            .execute_query("CREATE TABLE items (id INTEGER PRIMARY KEY, grp INTEGER, amt INTEGER)")
            .unwrap();
        for chunk in 0..5 {
            let start = chunk * 250 + 1;
            let end = start + 249;
            // 10 distinct groups (> 5-row ResultBlobCache ceiling) so repeated
            // SELECTs enter `aggregate.rs` directly instead of short-circuiting.
            let vals: Vec<String> = (start..=end)
                .map(|i| format!("({i}, {}, 10)", i % 10))
                .collect();
            rt_tx
                .execute_query(&format!(
                    "INSERT INTO items (id, grp, amt) VALUES {}",
                    vals.join(", ")
                ))
                .unwrap();
        }
        rt_tx.checkpoint().unwrap();

        let sql = "SELECT grp, COUNT(*), SUM(amt) FROM items GROUP BY grp ORDER BY grp";
        let _obs1 = run_group_agg_map(&rt_tx, sql);
        let before = run_group_agg_map(&rt_tx, sql);
        assert_eq!(
            rt_tx
                .memory_accounting()
                .elastic_sql_projection_stats()
                .unwrap()
                .builds,
            1
        );

        // Open explicit transaction with uncommitted write; query must bypass and see own write.
        rt_tx.execute_query("BEGIN").unwrap();
        rt_tx
            .execute_query("INSERT INTO items (id, grp, amt) VALUES (9000, 0, 9000)")
            .unwrap();
        let res_tx = run_group_agg_map(&rt_tx, sql);
        let before_g0 = before.get("Integer(0)").copied().unwrap();
        let tx_g0 = res_tx.get("Integer(0)").copied().unwrap();
        assert_eq!(tx_g0, (before_g0.0 + 1, before_g0.1 + 9000));
        rt_tx.execute_query("ROLLBACK").unwrap();

        // After rollback, committed readers still see exact original totals (aborted row hidden!).
        let after_rb = run_group_agg_map(&rt_tx, sql);
        assert_eq!(after_rb, before);

        // Dense-refill crossover check: updating >= 40% of rows triggers refill
        // (recycling freed `64 KiB` slabs) and matches exact oracle 100%.
        rt_tx
            .execute_query("UPDATE items SET amt = 25 WHERE id <= 600")
            .unwrap();
        let after_dense = run_group_agg_map(&rt_tx, sql);
        let st_dense = rt_tx
            .memory_accounting()
            .elastic_sql_projection_stats()
            .unwrap();
        assert!(
            st_dense.refills >= 1,
            "dense edit (>= 35% dirty) must refill instead of sparse-patching: {st_dense:?}"
        );
        let pool_dense = rt_tx.memory_accounting().elastic_slab_pool_stats().unwrap();
        assert!(
            pool_dense.tile_reuses >= 1,
            "refill must recycle existing 64 KiB slabs: {pool_dense:?}"
        );
        rt_tx
            .memory_accounting()
            .shed_elastic_accelerators_under_pressure(1, Some((95, 100)), true, 0);
        assert_eq!(rt_tx.memory_accounting().elastic_accel_bytes(), 0);
        let dense_oracle = run_group_agg_map(&rt_tx, sql);
        assert_eq!(after_dense, dense_oracle);
    }

    #[test]
    fn stage2_parallel_exact_int_pushdown_min_max_dense_refill_and_reopen_parity() {
        let dir = tempfile::tempdir().expect("stage2 parallel fixture");
        let rt = open_persistent_runtime(&dir, "stage2_par.rdb", 1024 * 1024 * 1024);

        rt.execute_query(
            "CREATE TABLE ledger (id INTEGER PRIMARY KEY, region TEXT, amount INTEGER, pad TEXT)",
        )
        .expect("create table");
        let pad = "x".repeat(96);
        let total_rows = 18_000i64;
        let mut batch = Vec::with_capacity(500);
        for i in 1..=total_rows {
            batch.push(format!(
                "({i}, 'r{:02}', {}, '{pad}')",
                i % 32,
                (i * 13) % 5000 - 1000
            ));
            if batch.len() == 500 {
                rt.execute_query(&format!(
                    "INSERT INTO ledger (id, region, amount, pad) VALUES {}",
                    batch.join(", ")
                ))
                .expect("bulk insert");
                batch.clear();
            }
        }
        rt.checkpoint().expect("checkpoint");

        // 1. Repeated `COUNT(*) + SUM` over >= 16,384 backed rows triggers
        //    build on query #2 and parallel/clean hits on subsequent runs,
        //    matching exact unaccelerated oracle bit-for-bit.
        let sum_sql =
            "SELECT region, COUNT(*), SUM(amount) FROM ledger GROUP BY region ORDER BY region";
        let t_oracle_start = std::time::Instant::now();
        let oracle = run_group_agg_map(&rt, sum_sql);
        let oracle_us = t_oracle_start.elapsed().as_micros();
        assert_eq!(
            rt.memory_accounting()
                .elastic_sql_projection_stats()
                .unwrap()
                .builds,
            0
        );

        let t_build_start = std::time::Instant::now();
        let build_res = run_group_agg_map(&rt, sum_sql);
        let build_us = t_build_start.elapsed().as_micros();
        assert_eq!(build_res, oracle);
        assert_eq!(
            rt.memory_accounting()
                .elastic_sql_projection_stats()
                .unwrap()
                .builds,
            1
        );

        let t_hit_start = std::time::Instant::now();
        let mut hit_res = BTreeMap::new();
        for _ in 0..4 {
            hit_res = run_group_agg_map(&rt, sum_sql);
        }
        let avg_hit_us = t_hit_start.elapsed().as_micros() / 4;
        assert_eq!(hit_res, oracle);

        // Also measure 1-worker serial clean-tile control via
        // `aggregate_pushdown_dispatch` (`COUNT(amount), SUM(amount)`) reusing
        // the EXACT same cached 18-tile generation (`builds` stays 1!).
        let serial_sql = "SELECT region, COUNT(amount), SUM(amount) FROM ledger GROUP BY region";
        let t_serial_start = std::time::Instant::now();
        let mut serial_res = BTreeMap::new();
        for _ in 0..4 {
            serial_res = run_group_agg_map(&rt, serial_sql);
        }
        let avg_serial_us = t_serial_start.elapsed().as_micros() / 4;
        assert_eq!(serial_res, oracle);
        assert_eq!(
            rt.memory_accounting()
                .elastic_sql_projection_stats()
                .unwrap()
                .builds,
            1,
            "aggregate_pushdown_dispatch must reuse the same cached projection generation"
        );

        let st = rt
            .memory_accounting()
            .elastic_sql_projection_stats()
            .unwrap();
        assert!(st.hits >= 9);
        assert!(st.covered_snapshot_scans >= 9);
        assert!(
            rt.db()
                .store()
                .get_collection("ledger")
                .expect("ledger")
                .backing_is_free(),
            "parallel cached projection must keep backing_is_free() == true"
        );
        eprintln!(
            "STAGE2_SHOWDOWN rows={total_rows} exact_backed_us={oracle_us} build_us={build_us} elastic_1w_us={avg_serial_us} ({:.2}x) elastic_par_us={avg_hit_us} ({:.2}x) parallel_hits={} covered_scans={} pool_stats={:?}",
            oracle_us as f64 / avg_serial_us.max(1) as f64,
            oracle_us as f64 / avg_hit_us.max(1) as f64,
            st.parallel_hits,
            st.covered_snapshot_scans,
            rt.memory_accounting().elastic_slab_pool_stats()
        );

        // 2. Pushdown `MIN` / `MAX` / `COUNT(amount)` shape through `aggregate_pushdown_dispatch`.
        let minmax_sql =
            "SELECT region, COUNT(amount), MIN(amount), MAX(amount) FROM ledger GROUP BY region";
        let mm1 = rt.execute_query(minmax_sql).expect("minmax 1");
        let mm2 = rt.execute_query(minmax_sql).expect("minmax 2");
        let mm3 = rt.execute_query(minmax_sql).expect("minmax 3");
        let to_map = |res: crate::runtime::RuntimeQueryResult| {
            let cols = &res.result.columns;
            let mut m = BTreeMap::new();
            for r in &res.result.records {
                m.insert(
                    format!("{:?}", r.get(&cols[0]).unwrap_or(&Value::Null)),
                    (
                        r.get(&cols[1]).cloned().unwrap_or(Value::Null),
                        r.get(&cols[2]).cloned().unwrap_or(Value::Null),
                        r.get(&cols[3]).cloned().unwrap_or(Value::Null),
                    ),
                );
            }
            m
        };
        let mm1_map = to_map(mm1);
        assert_eq!(mm1_map, to_map(mm2));
        assert_eq!(mm1_map, to_map(mm3));

        // 3. Re-checkpoint after updates invalidates previous base cut cleanly.
        rt.execute_query("UPDATE ledger SET amount = amount + 500 WHERE id <= 20")
            .expect("update 20");
        rt.checkpoint().expect("re-checkpoint");
        let after_ckpt = run_group_agg_map(&rt, sum_sql);
        assert!(
            rt.memory_accounting()
                .elastic_sql_projection_stats()
                .unwrap()
                .invalidations
                >= 1
        );

        // 4. Cold reopen parity check against freshly opened database.
        drop(rt);
        let rt2 = open_persistent_runtime(&dir, "stage2_par.rdb", 256 * 1024 * 1024);
        let reopen_oracle = run_group_agg_map(&rt2, sum_sql);
        assert_eq!(after_ckpt, reopen_oracle);
    }

    fn sum_fallback_reasons(st: &ElasticSqlProjectionStats) -> u64 {
        st.fallback_unsupported_shape
            + st.fallback_snapshot_ineligible
            + st.fallback_pool_disabled
            + st.fallback_backing_unpinned
            + st.fallback_no_sealed_image
            + st.fallback_below_min_rows
            + st.fallback_admissions_paused
            + st.fallback_warming_observations
            + st.fallback_budget_denied
            + st.fallback_raced_mutation
            + st.fallback_unsupported_value
            + st.fallback_repair_aborted
    }

    #[test]
    fn m14_c5_fallback_reasons_sum_to_fallbacks_and_mvcc_gc_recovery_avoids_cliff() {
        let dir = tempfile::tempdir().expect("tempdir");
        let rt = open_persistent_runtime(&dir, "c5_gc_recovery.rdb", 2 * 1024 * 1024 * 1024);

        rt.execute_query("CREATE TABLE orders (id INTEGER PRIMARY KEY, grp INTEGER, amt INTEGER)")
            .expect("create orders");
        for start in (0..2_400i64).step_by(300) {
            let values = (start..start + 300)
                .map(|id| format!("({id}, {}, {})", id % 12, (id * 11) % 1_000))
                .collect::<Vec<_>>()
                .join(",");
            rt.execute_query(&format!(
                "INSERT INTO orders (id, grp, amt) VALUES {values}"
            ))
            .expect("insert orders");
        }
        rt.checkpoint().expect("initial checkpoint");

        let sql = "SELECT grp, COUNT(*), SUM(amt) FROM orders GROUP BY grp";
        // Query 1: warming observation -> exact fallback reason recorded.
        let expected = run_group_agg_map(&rt, sql);
        let st1 = rt
            .memory_accounting()
            .elastic_sql_projection_stats()
            .expect("stats");
        assert_eq!(st1.fallbacks, 1);
        assert_eq!(st1.fallback_warming_observations, 1);
        assert_eq!(sum_fallback_reasons(&st1), st1.fallbacks);

        // Query 2 & 3: build + hit.
        assert_eq!(run_group_agg_map(&rt, sql), expected);
        assert_eq!(run_group_agg_map(&rt, sql), expected);
        let st2 = rt
            .memory_accounting()
            .elastic_sql_projection_stats()
            .expect("stats");
        assert_eq!(st2.builds, 1);
        assert_eq!(st2.hits, 2);
        assert_eq!(st2.serial_hits + st2.parallel_hits, st2.hits);
        assert!(st2.last_effective_workers >= 1);
        assert_eq!(sum_fallback_reasons(&st2), st2.fallbacks);

        // Simulate c4 updates leaving dead MVCC versions, then forced checkpoint
        // invalidating the prior base cut.
        rt.execute_query("UPDATE orders SET amt = amt + 5 WHERE id < 400")
            .expect("update 400");
        rt.checkpoint().expect("forced checkpoint after updates");

        // Race concurrent overlay writes (simulating background MVCC reclaim /
        // sparse writes advancing `checkpoint_revisions` mid-build) against the
        // post-checkpoint GROUP BY: bounded micro-catch-up must build cleanly
        // without falling into a 6-query fallback cliff!
        let rt_bg = rt.clone();
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let stop_bg = Arc::clone(&stop);
        let writer = std::thread::spawn(move || {
            let mut next_id = 10_000i64;
            while !stop_bg.load(Ordering::Relaxed) && next_id < 10_060 {
                let _ = rt_bg.execute_query(&format!(
                    "INSERT INTO orders (id, grp, amt) VALUES ({next_id}, {}, 7)",
                    next_id % 12
                ));
                next_id += 1;
                std::thread::sleep(std::time::Duration::from_millis(2));
            }
        });

        let mut post_hits = 0u64;
        for _ in 0..6 {
            let _ = run_group_agg_map(&rt, sql);
            let s = rt
                .memory_accounting()
                .elastic_sql_projection_stats()
                .expect("stats");
            if s.hits > st2.hits {
                post_hits = s.hits - st2.hits;
            }
        }
        stop.store(true, Ordering::Relaxed);
        writer.join().expect("join writer");

        // Verify post-settlement exact parity against fresh exact reader and
        // confirm projection recovered cleanly (zero prolonged fallback cliff).
        let final_agg = run_group_agg_map(&rt, sql);
        let st_final = rt
            .memory_accounting()
            .elastic_sql_projection_stats()
            .expect("stats");
        assert!(
            st_final.invalidations >= 1,
            "forced checkpoint must invalidate prior cut: {st_final:?}"
        );
        assert!(
            post_hits >= 3 && (st_final.builds + st_final.refills) >= 2 && st_final.refills >= 1,
            "post-checkpoint projection must rebuild cleanly via refill without 6-query fallback cliff: post_hits={post_hits} stats={st_final:?}"
        );
        assert!(
            st_final.fallbacks <= 2,
            "post-checkpoint recovery must not fall into a multi-query fallback cliff: {st_final:?}"
        );
        assert_eq!(
            sum_fallback_reasons(&st_final),
            st_final.fallbacks,
            "every fallback must be attributed to exactly one reason: {st_final:?}"
        );
        assert!(
            rt.db()
                .store()
                .get_collection("orders")
                .expect("orders")
                .backing_is_free(),
            "projection must keep backing_is_free() == true"
        );

        // Compare final result with exact cold-reopen oracle.
        drop(rt);
        let rt_oracle = open_persistent_runtime(&dir, "c5_gc_recovery.rdb", 256 * 1024 * 1024);
        assert_eq!(final_agg, run_group_agg_map(&rt_oracle, sql));
    }

    #[test]
    fn m14_c5_cpu_only_yielding_preserves_elastic_projection_while_memory_pressure_evicts() {
        use crate::utils::hardware_governor::{
            CgroupCpuTick, HardwareGreedMode, HostPressureSample, PsiMetric,
        };

        let dir = tempfile::tempdir().expect("tempdir");
        let rt = open_persistent_runtime(&dir, "c5_cpu_yield.rdb", 2 * 1024 * 1024 * 1024);

        rt.execute_query("CREATE TABLE sales (id INTEGER PRIMARY KEY, grp INTEGER, amt INTEGER)")
            .expect("create sales");
        for start in (0..1_500i64).step_by(300) {
            let values = (start..start + 300)
                .map(|id| format!("({id}, {}, {})", id % 10, (id * 3) % 500))
                .collect::<Vec<_>>()
                .join(",");
            rt.execute_query(&format!("INSERT INTO sales (id, grp, amt) VALUES {values}"))
                .expect("insert sales");
        }
        rt.checkpoint().expect("checkpoint");

        let sql = "SELECT grp, COUNT(*), SUM(amt) FROM sales GROUP BY grp";
        let expected = run_group_agg_map(&rt, sql);
        assert_eq!(run_group_agg_map(&rt, sql), expected);
        let before = rt
            .memory_accounting()
            .elastic_sql_projection_stats()
            .expect("stats");
        assert_eq!(before.cached_entries, 1);
        assert_eq!(before.hits, 1);

        // 1. Feed pure CPU CFS throttling with abundant free RAM (8% used, 0 mem PSI):
        //    governor enters Yielding for CPU background shedding, but MUST NOT
        //    freeze elastic borrowing or wipe warm projections!
        let gov = rt.hardware_governor();
        let vcpus = rt.hardware_envelope().effective_vcpus.max(1.0);
        let budget_usec = (2.0 * vcpus * 1_000_000.0) as u64;
        let _ = gov.evaluate_sample(
            HostPressureSample {
                cgroup_cpu: Some(CgroupCpuTick {
                    usage_usec: 1_000_000,
                    throttled_usec: 0,
                    nr_throttled: 0,
                }),
                ..Default::default()
            },
            0.08,
            2.0,
        );
        let cpu_posture = gov.evaluate_sample(
            HostPressureSample {
                cgroup_cpu: Some(CgroupCpuTick {
                    usage_usec: 1_000_000 + budget_usec,
                    throttled_usec: budget_usec / 2,
                    nr_throttled: 20,
                }),
                ..Default::default()
            },
            0.08,
            2.0,
        );
        assert_eq!(cpu_posture.mode, HardwareGreedMode::Yielding);
        assert!(
            !cpu_posture.pause_elastic_borrowing,
            "CPU-only CFS throttling with abundant free RAM must not pause elastic borrowing"
        );
        assert!(!cpu_posture.pressure_trim_requested);
        rt.memory_accounting().apply_governor_posture(
            cpu_posture.elastic_reserve_bp,
            cpu_posture.pause_elastic_borrowing,
        );
        let _ = rt
            .memory_accounting()
            .shed_elastic_accelerators_under_pressure(
                4,
                None,
                cpu_posture.pressure_trim_requested,
                0,
            );
        assert!(
            !rt.memory_accounting()
                .elastic_slab_pool_stats()
                .expect("slab stats")
                .frozen,
            "elastic slab pool must stay unfrozen under pure CPU throttling"
        );
        assert_eq!(run_group_agg_map(&rt, sql), expected);
        let after_cpu = rt
            .memory_accounting()
            .elastic_sql_projection_stats()
            .expect("stats");
        assert_eq!(after_cpu.cached_entries, 1);
        assert_eq!(after_cpu.hits, 2);
        assert_eq!(after_cpu.pressure_evictions, 0);

        // 2. Feed real memory pressure (88% utilization + mem PSI):
        //    governor MUST pause elastic borrowing and evict cached projections immediately!
        let mem_posture = gov.evaluate_sample(
            HostPressureSample {
                memory_psi: Some(PsiMetric {
                    some_avg10: 12.0,
                    full_avg10: 3.5,
                    ..Default::default()
                }),
                ..Default::default()
            },
            0.88,
            2.0,
        );
        assert_eq!(mem_posture.mode, HardwareGreedMode::Yielding);
        assert!(
            mem_posture.pause_elastic_borrowing,
            "real memory pressure must pause elastic borrowing"
        );
        assert!(mem_posture.pressure_trim_requested);
        rt.memory_accounting().apply_governor_posture(
            mem_posture.elastic_reserve_bp,
            mem_posture.pause_elastic_borrowing,
        );
        let _ = rt
            .memory_accounting()
            .shed_elastic_accelerators_under_pressure(
                1,
                None,
                mem_posture.pressure_trim_requested,
                0,
            );
        assert!(
            rt.memory_accounting()
                .elastic_slab_pool_stats()
                .expect("slab stats")
                .frozen,
            "real memory pressure must freeze elastic slab pool"
        );
        let after_mem = rt
            .memory_accounting()
            .elastic_sql_projection_stats()
            .expect("stats");
        assert_eq!(after_mem.cached_entries, 0);
        assert!(after_mem.pressure_evictions >= 1);

        // Subsequent query while frozen must fail closed cleanly with exact reason.
        assert_eq!(run_group_agg_map(&rt, sql), expected);
        let after_frozen = rt
            .memory_accounting()
            .elastic_sql_projection_stats()
            .expect("stats");
        assert!(after_frozen.fallback_admissions_paused >= 1);
        assert_eq!(sum_fallback_reasons(&after_frozen), after_frozen.fallbacks);
    }
}
