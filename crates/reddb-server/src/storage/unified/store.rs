//! Unified Store
//!
//! High-level API for the unified storage layer that combines tables, graphs,
//! and vectors into a single coherent interface.
//!
//! # Features
//!
//! - Multi-collection management
//! - Cross-collection queries
//! - Unified entity access
//! - Automatic ID generation
//! - Cross-reference management
//! - **Binary persistence** with pages, indices, and efficient encoding
//! - **Page-based storage** via Pager for ACID durability
//!
//! # Persistence Modes
//!
//! 1. **File Mode** (`save_to_file`/`load_from_file`): Simple binary dump
//! 2. **Paged Mode** (`open`/`persist`): Full page-based storage with B-tree indices

use std::collections::{BTreeMap, HashMap};
use std::fs::File;
use std::io::{BufReader, Read};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::Arc;

use parking_lot::RwLock;

use super::context_index::ContextIndex;
use super::entity::{
    CrossRef, EmbeddingSlot, EntityData, EntityId, EntityKind, RefType, RowData,
    TimeSeriesPointKind, UnifiedEntity,
};
use super::manager::{ManagerConfig, ManagerStats, SegmentManager};
use super::metadata::{Metadata, MetadataFilter, MetadataValue};
use crate::api::{DurabilityMode, GroupCommitOptions};
use crate::physical::{ManifestEvent, ManifestEventKind};
use crate::storage::engine::pager::PagerError;
use crate::storage::engine::{BTree, BTreeError, Pager, PagerConfig, PhysicalFileHeader};
use crate::storage::primitives::encoding::read_varu64;
use reddb_engine::storage::metadata_codec::serialize_paged_entity_record_with_compression;
pub(crate) use reddb_engine::storage::metadata_codec::DenseCheckpointRows;
use reddb_types::types::Value;

pub(crate) fn trace_startup_phase(path: &Path, phase: &'static str, started: std::time::Instant) {
    tracing::debug!(
        target: "reddb::storage::startup",
        path = %path.display(),
        phase,
        elapsed = ?started.elapsed(),
        "database startup phase completed"
    );
}

pub use reddb_file::{
    is_supported_store_version, NativeCatalogCollectionSummary, NativeCatalogSummary,
    NativeExportSummary, NativeManifestEntrySummary, NativeManifestSummary,
    NativeMetadataStateSummary, NativeRecoverySummary, NativeRegistryIndexSummary,
    NativeRegistryJobSummary, NativeRegistryProjectionSummary, NativeRegistrySummary,
    NativeSnapshotSummary, NativeVectorArtifactPageSummary, NativeVectorArtifactSummary,
    ENTITY_RECORD_MAGIC, METADATA_MAGIC, METADATA_OVERFLOW_MAGIC, NATIVE_BLOB_MAGIC,
    NATIVE_CATALOG_MAGIC, NATIVE_COLLECTION_ROOTS_MAGIC, NATIVE_MANIFEST_MAGIC,
    NATIVE_MANIFEST_SAMPLE_LIMIT, NATIVE_METADATA_STATE_MAGIC, NATIVE_RECOVERY_MAGIC,
    NATIVE_REGISTRY_MAGIC, NATIVE_VECTOR_ARTIFACT_MAGIC, STORE_MAGIC, STORE_VERSION_CURRENT,
    STORE_VERSION_V1, STORE_VERSION_V11, STORE_VERSION_V12, STORE_VERSION_V2, STORE_VERSION_V3,
    STORE_VERSION_V4, STORE_VERSION_V5, STORE_VERSION_V6, STORE_VERSION_V7, STORE_VERSION_V8,
    STORE_VERSION_V9,
};

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MvccVacuumStats {
    pub scanned_versions: u64,
    pub retained_versions: u64,
    pub reclaimed_versions: u64,
    pub retained_history_versions: u64,
    pub reclaimed_history_versions: u64,
    pub retained_tombstones: u64,
    pub reclaimed_tombstones: u64,
}

impl MvccVacuumStats {
    pub fn add(&mut self, other: &Self) {
        self.scanned_versions += other.scanned_versions;
        self.retained_versions += other.retained_versions;
        self.reclaimed_versions += other.reclaimed_versions;
        self.retained_history_versions += other.retained_history_versions;
        self.reclaimed_history_versions += other.reclaimed_history_versions;
        self.retained_tombstones += other.retained_tombstones;
        self.reclaimed_tombstones += other.reclaimed_tombstones;
    }
}

#[derive(Debug, Clone)]
pub struct NativePhysicalState {
    pub header: PhysicalFileHeader,
    pub collection_roots: BTreeMap<String, u64>,
    pub manifest: Option<NativeManifestSummary>,
    pub registry: Option<NativeRegistrySummary>,
    pub recovery: Option<NativeRecoverySummary>,
    pub catalog: Option<NativeCatalogSummary>,
    pub metadata_state: Option<NativeMetadataStateSummary>,
    pub vector_artifact_pages: Option<Vec<NativeVectorArtifactPageSummary>>,
}

// ============================================================================
// Configuration
// ============================================================================

/// Configuration for UnifiedStore
#[derive(Debug, Clone)]
pub struct UnifiedStoreConfig {
    /// Configuration for segment managers
    pub manager_config: ManagerConfig,
    /// Automatically index cross-references on insert
    pub auto_index_refs: bool,
    /// Automatically build a HASH index on a user `id` column the first
    /// time a row carrying that column is inserted into a collection.
    /// Mirrors PostgreSQL's implicit primary-key index and Mongo's `_id`
    /// default index — without it, `WHERE id = N` falls through to a
    /// full segment scan because RedDB has no concept of an automatic
    /// primary-key index on user-declared columns. See `docs/perf/
    /// delete-sequential-2026-05-06.md` for the perf rationale.
    /// Defaults to `true`; set to `false` to opt out per workload.
    pub auto_index_id: bool,
    /// Maximum cross-references per entity
    pub max_cross_refs: usize,
    /// Enable write-ahead logging
    pub enable_wal: bool,
    /// Durability profile for paged writes.
    pub durability_mode: DurabilityMode,
    /// Group-commit batching knobs when using grouped durability.
    pub group_commit: GroupCommitOptions,
    /// Data directory path
    pub data_dir: Option<std::path::PathBuf>,
    /// Embedded single-file artifact used for the internal WAL stream.
    pub embedded_wal_path: Option<std::path::PathBuf>,
    /// Preallocated page-cache slot count (ADR 0073 §2). `None` leaves the
    /// pager on its own structural default; the promoted boot path always
    /// supplies a count derived from the page-cache budget share, so the
    /// default is reached only by direct library callers.
    pub page_cache_slots: Option<usize>,
    /// Shared resident arena allowance for disk-backed collections. The host
    /// supplies the segment share of its process memory budget.
    pub resident_memory_bytes_max: Option<u64>,
    /// The process memory budget itself, not a share of it. It decides how
    /// many changed rows a checkpoint by volume is planned for.
    pub memory_budget_bytes: Option<u64>,
    /// Pending until the native pager has locked and validated the header.
    pub automatic_resident_bytes: Option<u64>,
    /// Number of striped parallel main-WAL lanes (`1..=4`). `None` defaults to 1.
    pub wal_lanes: Option<usize>,
    /// Target preallocated V4 WAL growth cap in bytes.
    pub wal_prealloc_bytes: Option<u64>,
}

impl Default for UnifiedStoreConfig {
    fn default() -> Self {
        Self {
            manager_config: ManagerConfig::default(),
            auto_index_refs: true,
            auto_index_id: true,
            max_cross_refs: 1000,
            enable_wal: false,
            // Mirrors `RedDBOptions::default().durability_mode` — see
            // `src/api.rs` for the rationale.
            durability_mode: DurabilityMode::WalDurableGrouped,
            group_commit: GroupCommitOptions::default(),
            data_dir: None,
            embedded_wal_path: None,
            page_cache_slots: None,
            resident_memory_bytes_max: None,
            memory_budget_bytes: None,
            automatic_resident_bytes: None,
            wal_lanes: None,
            wal_prealloc_bytes: None,
        }
    }
}

impl UnifiedStoreConfig {
    /// Create config with data directory
    pub fn with_data_dir(mut self, path: impl Into<std::path::PathBuf>) -> Self {
        self.data_dir = Some(path.into());
        self
    }

    /// Enable WAL
    pub fn with_wal(mut self) -> Self {
        self.enable_wal = true;
        self
    }

    pub fn with_durability_mode(mut self, mode: DurabilityMode) -> Self {
        self.durability_mode = mode;
        self
    }

    pub fn with_group_commit(mut self, options: GroupCommitOptions) -> Self {
        self.group_commit = options;
        self
    }

    pub fn with_embedded_wal_path(mut self, path: impl Into<std::path::PathBuf>) -> Self {
        self.embedded_wal_path = Some(path.into());
        self
    }

    /// Pre-size the page cache from its budget share (ADR 0073 §2).
    pub fn with_page_cache_slots(mut self, slots: usize) -> Self {
        self.page_cache_slots = Some(slots);
        self
    }

    /// Set max cross-references
    pub fn with_max_refs(mut self, max: usize) -> Self {
        self.max_cross_refs = max;
        self
    }

    /// Configure striped parallel main-WAL lane count (`1..=MAX_WAL_LANES`).
    pub fn with_wal_lanes(mut self, lanes: usize) -> Self {
        self.wal_lanes = Some(lanes.clamp(1, reddb_file::MAX_WAL_LANES));
        self
    }

    /// Configure hardware-tuned V4 WAL preallocation target cap in bytes.
    pub fn with_wal_prealloc_bytes(mut self, bytes: u64) -> Self {
        self.wal_prealloc_bytes = Some(bytes);
        self
    }
}

// ============================================================================
// Error Types
// ============================================================================

pub use reddb_engine::storage::error::StoreError;

// ============================================================================
// Statistics
// ============================================================================

/// Statistics for UnifiedStore
#[derive(Debug, Clone, Default)]
pub struct StoreStats {
    /// Number of collections
    pub collection_count: usize,
    /// Total entities across all collections
    pub total_entities: usize,
    /// Total memory usage in bytes
    pub total_memory_bytes: usize,
    /// Per-collection statistics
    pub collections: HashMap<String, ManagerStats>,
    /// Total cross-references
    pub cross_ref_count: usize,
}

impl StoreStats {
    /// Get average entities per collection
    pub fn avg_entities_per_collection(&self) -> f64 {
        if self.collection_count == 0 {
            0.0
        } else {
            self.total_entities as f64 / self.collection_count as f64
        }
    }

    /// Get memory in MB
    pub fn memory_mb(&self) -> f64 {
        self.total_memory_bytes as f64 / (1024.0 * 1024.0)
    }
}

// ============================================================================
// UnifiedStore - The Main API
// ============================================================================

/// Physical changes between two sealed primary images. Replacements keep
/// ordinals stable. The first insert or removal can shift the entire suffix.
#[derive(Clone)]
pub(crate) struct PrimaryChanges {
    pub before: (u32, [u8; 32]),
    pub after: Option<(u32, [u8; 32])>,
    shifted_from: Option<u64>,
    replacements: Vec<u64>,
}

impl PrimaryChanges {
    // Pressure checkpoints can publish several deltas before SQL asks for
    // frames. Only chain consecutive images within the existing journal cap.
    fn prepend(&mut self, prior: &Self) {
        if prior.after != Some(self.before)
            || prior.replacements.len() + self.replacements.len()
                > super::segment::CHECKPOINT_ROWS_PLANNED
        {
            return;
        }
        self.before = prior.before;
        self.shifted_from = self
            .shifted_from
            .into_iter()
            .chain(prior.shifted_from)
            .min();
        self.replacements.extend_from_slice(&prior.replacements);
        self.replacements.sort_unstable();
        self.replacements.dedup();
    }

    /// The interval is (previous_end, end]. Replacements follow the sparse
    /// checkpoint's sorted and deduplicated physical keys.
    pub fn unchanged(&self, previous_end: Option<u64>, end: u64) -> bool {
        let first = self
            .replacements
            .partition_point(|id| Some(*id) <= previous_end);
        self.shifted_from.is_none_or(|id| id > end)
            && self.replacements.get(first).is_none_or(|id| *id > end)
    }
}

struct CheckpointVersion {
    primary_changes: Option<PrimaryChanges>,
    manager: std::sync::Weak<SegmentManager>,
    segments: Vec<(u64, u64)>,
    visibility_revision: u64,
    untracked_visibility_revision: u64,
    excluded_xids: Arc<std::collections::HashSet<u64>>,
    pending_vault: Arc<std::collections::HashSet<EntityId>>,
    format_version: u32,
    /// Raw rows omitted or normalized in the durable image. None retains the
    /// full validation path when more than 1,024 such rows are outstanding.
    /// Also carries bounded unprojected IDs across completed inline GC batches.
    deferred_rows: Option<Arc<Vec<EntityId>>>,
    /// The resident image includes rows omitted or normalized in the checkpoint.
    has_unprojected_rows: bool,
    /// Set when a checkpoint left this collection where the previous one
    /// published it because a reader held it: this version is that previous
    /// one, and the next delta covers every change since.
    publication_deferral: Option<checkpoint_delta::PublicationDeferral>,
}

impl CheckpointVersion {
    /// This version, kept by a checkpoint that defers the collection again.
    fn deferred_again(&self) -> Self {
        Self {
            primary_changes: self.primary_changes.clone(),
            manager: self.manager.clone(),
            segments: self.segments.clone(),
            visibility_revision: self.visibility_revision,
            untracked_visibility_revision: self.untracked_visibility_revision,
            excluded_xids: Arc::clone(&self.excluded_xids),
            pending_vault: Arc::clone(&self.pending_vault),
            format_version: self.format_version,
            deferred_rows: self.deferred_rows.clone(),
            has_unprojected_rows: self.has_unprojected_rows,
            publication_deferral: Some(
                self.publication_deferral
                    .as_ref()
                    .map_or_else(checkpoint_delta::PublicationDeferral::first, |deferral| {
                        deferral.again()
                    }),
            ),
        }
    }

    fn remember_deferred_row(&mut self, id: EntityId) {
        self.has_unprojected_rows = true;
        let Some(rows) = self.deferred_rows.as_mut() else {
            return;
        };
        if rows.len() == 1024 {
            self.deferred_rows = None;
        } else {
            Arc::make_mut(rows).push(id);
        }
    }
}

type CheckpointCompression = Box<dyn Fn(&str) -> Option<DenseCheckpointRows> + Send + Sync>;

/// Unified storage for tables, graphs, and vectors
///
/// UnifiedStore provides a single coherent interface for all data types:
/// - **Tables**: Row-based data with columns
/// - **Graphs**: Nodes and edges with labels
/// - **Vectors**: Embeddings for similarity search
///
/// # Features
///
/// - Multi-collection management
/// - Cross-collection queries
/// - Cross-reference tracking between entities
/// - Automatic ID generation
/// - Segment-based storage with growing/sealed lifecycle
///
/// # Example
///
/// ```rust
/// use reddb_server::storage::{EntityId, UnifiedEntity, Store};
///
/// let store = Store::new();
///
/// // Create a collection
/// store.create_collection("hosts")?;
///
/// // Insert an entity
/// let entity = UnifiedEntity::table_row(EntityId::new(1), "hosts", 1, vec![]);
/// let id = store.insert("hosts", entity)?;
///
/// // Query
/// assert!(store.get("hosts", id).is_some());
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
pub struct UnifiedStore {
    /// Canonical resident state; native fields below retain durability policy.
    resident: reddb_engine::storage::resident_store::ResidentStore,
    /// Store configuration
    config: UnifiedStoreConfig,
    /// File format version for serialization
    format_version: AtomicU32,
    /// Optional page-based storage via Pager
    pager: Option<Arc<Pager>>,
    /// Database file path (for paged mode)
    db_path: Option<PathBuf>,
    operational_manifest: parking_lot::Mutex<Option<(PathBuf, reddb_file::OperationalManifest)>>,
    /// B-tree indices for O(log n) entity lookups by ID (per collection).
    /// Stored as `Arc<BTree>` so hot-path callers can clone the handle out
    /// under a read lock and release the map-level lock before doing the
    /// actual insert — previously the outer RwLock was held for the whole
    /// btree mutation, serialising every concurrent insert across every
    /// collection into one global write lock.
    btree_indices: RwLock<HashMap<String, Arc<BTree>>>,
    key_indices: RwLock<HashMap<String, PublishedKeyIndex>>,
    secondary_index_specs: RwLock<secondary_index::SecondaryIndexSpecs>,
    /// Ephemeral guards for COUNT projections being built by this process.
    /// Queries use them only to avoid waiting on that build's publication.
    count_builds: RwLock<HashMap<String, std::sync::Weak<()>>>,
    /// Collections known to have one open version per row at most: see
    /// `try_superseded_open_versions`.
    single_versions: parking_lot::Mutex<std::collections::HashSet<String>>,
    /// Bounded visibility postings recovered while a legacy catalog already
    /// requires a complete identity scan. The next checkpoint consumes them.
    count_projection_seeds: parking_lot::Mutex<HashMap<String, count_index::CountProjectionSeed>>,
    /// Disposable, bounded expiration cursors; never authoritative metadata.
    pub(crate) queue_dedup_cursors: parking_lot::Mutex<HashMap<[u8; 32], (u32, [u8; 49])>>,
    recovery_xid_summary: RwLock<Option<recovery_xid::RecoveryXidSummary>>,
    /// Reuse only a successfully published generation with the same live rows.
    checkpoint_versions: RwLock<HashMap<String, CheckpointVersion>>,
    /// Rows background maintenance changed in each collection since the last
    /// checkpoint, which it must not outrun: see `maintenance_allowance`.
    maintenance_spent: parking_lot::Mutex<HashMap<String, checkpoint_delta::MaintenanceSpend>>,
    /// When `collection_outgrowing_its_delta` last looked, and when a
    /// checkpoint was last taken, and warned about, for that reason (unix ms).
    delta_sampled_ms: std::sync::atomic::AtomicU64,
    volume_checkpoint_ms: std::sync::atomic::AtomicU64,
    volume_warned_ms: std::sync::atomic::AtomicU64,
    /// The size of the WAL when a checkpoint was last asked for because of it;
    /// zero once it was cut.
    log_checkpoint_wal_bytes: std::sync::atomic::AtomicU64,
    /// Large collections with no rows on disk whose first publication was
    /// asked for by volume: attempt counts, busy-lock retry hysteresis, and
    /// `asked`/`busy`/`installed`/handoff/lock-hold counters.
    first_publications: Arc<parking_lot::Mutex<checkpoint_delta::FirstPublicationTracker>>,
    /// Coalesced off-lock volume delta handoff state and telemetry (`M-14` `c3`).
    volume_deltas: Arc<checkpoint_delta::VolumeDeltaCoordinator>,
    /// Stage 1 (`M-14`) off-lock staging and multi-pass catch-up telemetry.
    paced_primary_telemetry: parking_lot::Mutex<impl_pages::paced_primary::PacedPrimaryTelemetry>,
    checkpoint_durable_rows: RwLock<checkpoint_delta::DurableRows>,
    /// What a checkpoint replaced and has not freed yet, because its caller
    /// still holds the writers: see `free_replaced_memory`.
    replaced_memory: parking_lot::Mutex<Vec<Box<dyn std::any::Any + Send + Sync>>>,
    /// Collections checkpoints left unpublished because a reader held them,
    /// and the WAL kept for them: see `checkpoint_delta::ReaderDeferrals`.
    reader_deferrals: checkpoint_delta::ReaderDeferrals,
    /// `red.config` values already read, valid for one state of that
    /// collection. Statements consult configuration on every execution and
    /// must not queue behind the publication fence to do it.
    config_reads: parking_lot::RwLock<ConfigReads>,
    /// O(1) EntityId index for `red.cluster.range_cursor` keys so hot-mirror
    /// cursor updates overwrite in place without scanning the cursor collection.
    range_cursor_ids: parking_lot::RwLock<HashMap<String, EntityId>>,
    /// The collections under version control, valid for one state of the VCS
    /// settings collection. Every statement asks; see `config_reads`.
    versioned_reads: parking_lot::RwLock<Option<(ConfigStamp, Arc<Vec<String>>)>>,
    /// Live in-memory `red.timeseries.series` dictionary cache (B-23),
    /// self-validated via `ConfigStamp` so any delete/drop/replay/checkpoint
    /// automatically invalidates stale entries without holding `vault_publication_lock`
    /// on the existing-series fast path.
    pub(crate) timeseries_series_cache:
        parking_lot::RwLock<Option<crate::runtime::TimeseriesSeriesCache>>,
    /// The immediately previous published trees and any older reader-pinned
    /// trees. Root identities are persisted with the paged catalog.
    retired_btrees: parking_lot::Mutex<Vec<RetiredBTree>>,
    /// Epoch in the durable catalog and the epoch being published, if any.
    ownership_catalog_epoch: AtomicU64,
    ownership_active_epoch: AtomicU64,
    /// A checkpoint writes its pages while writers run, see
    /// `persist_checkpoint_releasing`.
    late_pages: std::sync::atomic::AtomicBool,
    /// Bytes at the start of the WAL that the checkpoint which writes its
    /// pages while writers run will cut when it ends. Zero without one.
    wal_cut_ahead: AtomicU64,
    /// True after a whole-database `VACUUM FULL` finishes with zero free pages
    /// and zero retired/deferred pages; cleared by any subsequent non-compact
    /// checkpoint or reopen so repeat no-op `VACUUM FULL` calls return early.
    full_compact_clean: std::sync::atomic::AtomicBool,
    /// Detached artifact pages stay unavailable until native metadata is durable.
    detached_native_blob_pages: parking_lot::Mutex<std::collections::BTreeSet<u32>>,
    /// Logical store WAL / grouped durability coordinator for paged mode.
    commit: Option<Arc<StoreCommitCoordinator>>,
    /// WAL-replayed `VectorInsert` records, captured at open time and
    /// drained per-collection on first `vector.turbo` access (issue
    /// #694). Boot-time recovery: the in-memory TurboQuant index is
    /// rebuilt by replaying these FP32 vectors in WAL order, so the
    /// rebuilt state is byte-deterministic against the pre-restart
    /// state under a fixed codec seed.
    pub(crate) replayed_turbo_inserts: parking_lot::Mutex<HashMap<String, Vec<(u64, Vec<f32>)>>>,
    /// WAL-replayed probabilistic mutation deltas captured at open time.
    /// Runtime recovery drains these after loading the latest full
    /// probabilistic snapshot from store state.
    pub(crate) replayed_probabilistic_deltas:
        parking_lot::Mutex<Vec<(u8, u8, String, Vec<Vec<u8>>)>>,
    // Zero means result-cache epochs are not active. Once active, user
    // commits advance the epoch in the same durable batch as their data.
    result_cache_epoch: Arc<result_cache_epoch::ResultCacheEpochState>,
    // A first implicit schema can publish physical metadata before inserting
    // its row. Use a reserved internal ID rather than the first user ID.
    boot_metadata_id: AtomicU64,
    /// Serialize vault publication with snapshot capture and WAL truncation.
    /// Physical metadata and native header publication take it too (#2376).
    /// Reentrant because embedded checkpoint calls the snapshot encoder while
    /// holding the barrier, and storage maintenance may nest those calls.
    pub(crate) vault_publication_lock: publication_fence::PublicationFence,
    /// The open connections with a branch position of their own. A stored
    /// position counts only while its connection is in here: numbers are given
    /// out again, and the row can outlive its connection.
    pub(crate) open_positions: parking_lot::Mutex<std::collections::HashSet<u64>>,
    /// Latched `true` once persistent L2 result-cache epoch tracking has been
    /// activated (`epoch != 0`), keeping epoch-marker WAL writes globally
    /// ordered under the exclusive barrier.
    pub(super) result_cache_epoch_active: std::sync::atomic::AtomicBool,
    row_publications: row_publication::RowPublicationQueue,
    /// Largest serialized entity a primary may accept, because its record must
    /// fit in one gRPC message. Zero when this server is not a primary.
    replicated_entity_limit: std::sync::atomic::AtomicUsize,
    /// Live-only vault rows excluded from a reentrant WAL-full compaction.
    pub(crate) pending_vault_versions: RwLock<std::collections::HashSet<EntityId>>,
    /// Retain transaction outcomes through embedded snapshot-on-drop. Without
    /// this, aborted physical versions are reopened as committed rows.
    pub(crate) snapshot_manager:
        std::sync::OnceLock<Arc<crate::storage::transaction::snapshot::SnapshotManager>>,
    pub(crate) checkpoint_compression: std::sync::OnceLock<CheckpointCompression>,
    embedded_commit_session: std::sync::OnceLock<crate::storage::embedded::EmbeddedCommitSession>,
    #[cfg(test)]
    pub(crate) test_fail_deferred_wal_append: std::sync::atomic::AtomicBool,
    #[cfg(test)]
    pub(crate) test_versioned_update_after_old:
        parking_lot::Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
    #[cfg(test)]
    pub(crate) test_fail_versioned_update_phase: std::sync::atomic::AtomicU8,
    #[cfg(test)]
    pub(crate) test_require_deferred_publication_fence: std::sync::atomic::AtomicBool,
}

#[derive(Clone)]
struct PublishedKeyIndex {
    indexed: bool,
    source: std::sync::Weak<BTree>,
    tree: Arc<BTree>,
    secondary: BTreeMap<String, secondary_index::PublishedSecondaryIndex>,
}

struct RetiredBTree {
    tree: Arc<BTree>,
    published: bool,
}

/// Key of the record with every collection declaration.
pub(crate) const PHYSICAL_METADATA_KEY: &str = "physical";

mod builder;
mod checkpoint_cold_append;
mod checkpoint_delta;
mod checkpoint_exchange;
mod checkpoint_slices;
#[cfg(test)]
mod checkpoint_slices_test;
mod checkpoint_wal;
pub(crate) use checkpoint_wal::PreparedBulkWalAction;
mod commit;
#[cfg(test)]
mod commit_bench;
mod config_keys;
mod impl_entities;
#[cfg(test)]
pub(crate) use impl_entities::ROW_VERSION_WALKS;
mod impl_file;
mod impl_native_a;
mod impl_native_b;
mod impl_native_c;
mod impl_pages;
#[cfg(test)]
pub(crate) use checkpoint_delta::set_reader_deferral_wal_bytes_max_for_test;
#[cfg(test)]
pub(crate) use checkpoint_delta::volume_deferral_setting;
pub(crate) use checkpoint_delta::{
    copy_wait_for_rows, volume_checkpoint_deferral_enabled, AnnouncedRowsScope,
    CheckpointDeferralStats, FirstPublicationHandoff, ReaderDeferral, SavedPoint,
    VolumeDeltaHandoff, VolumeDeltaTelemetry, COPY_WAIT_MAX, DEFERRING_READER_PATIENCE,
    ROWS_NOT_ANNOUNCED,
};
#[cfg(test)]
pub(crate) use checkpoint_delta::{
    DELTA_CHECKPOINT_ROWS, MAINTENANCE_PACED_FROM_ROWS, MAINTENANCE_ROWS_PER_CHECKPOINT,
};
pub use commit::DurableWalCommitBatch;
pub(crate) use commit::{PendingResultCacheAppend, StoreWalAction};
pub(crate) use impl_pages::paced_primary::{PacedPrimaryTelemetry, PreparedPrimary};
#[cfg(test)]
pub(crate) use impl_pages::{
    arm_checkpoint_kill, set_checkpoint_hook, take_deferred_collections,
    take_republished_collections,
};

/// Identity of a system collection's contents a cached read was taken from: the
/// collection itself, its published base and that base's read allowance, its
/// physical row count and every resident segment's mutation counter. Any
/// write, and any change to what a read of the base may return, moves one.
pub(crate) type ConfigStamp = (usize, Option<u32>, Option<usize>, usize, Vec<(u64, u64)>);

impl UnifiedStore {
    pub(crate) fn collection_stamp(manager: &Arc<SegmentManager>) -> ConfigStamp {
        (
            Arc::as_ptr(manager) as usize,
            manager.backing_root_page(),
            manager.backing_read_bytes_max(),
            manager.count(),
            manager.checkpoint_revisions(),
        )
    }

    fn dense_checkpoint_rows(&self, name: &str) -> Option<DenseCheckpointRows> {
        self.checkpoint_compression
            .get()
            .and_then(|select| select(name))
    }

    /// The collections under version control, read once per state of the VCS
    /// settings collection `settings`.
    pub(crate) fn versioned_collections_cached<E>(
        &self,
        settings: &Arc<SegmentManager>,
        load: impl FnOnce() -> Result<Vec<String>, E>,
    ) -> Result<Arc<Vec<String>>, E> {
        // Sampled before the read, like `try_get_config`.
        let stamp = (
            Arc::as_ptr(settings) as usize,
            settings.backing_root_page(),
            settings.backing_read_bytes_max(),
            settings.count(),
            settings.checkpoint_revisions(),
        );
        if let Some((cached, collections)) = self.versioned_reads.read().as_ref() {
            if *cached == stamp {
                return Ok(Arc::clone(collections));
            }
        }
        let collections = Arc::new(load()?);
        *self.versioned_reads.write() = Some((stamp, Arc::clone(&collections)));
        Ok(collections)
    }
}

#[derive(Default)]
struct ConfigReads {
    stamp: Option<ConfigStamp>,
    values: HashMap<String, Option<reddb_types::Value>>,
}
mod impl_vault_import;
mod key_index;
mod keyed_write;
mod log_batch;
pub(crate) mod publication_fence;
mod range_cursor;
pub(crate) use range_cursor::RangeCursor;
mod result_cache_epoch;
pub(crate) use result_cache_epoch::ResultCacheRange;
mod row_publication;
pub(crate) mod secret_guard;
mod wal_archive_tap;
pub(crate) use row_publication::{
    PublishedRow, RecordedRows, RowPublication, RowRecords, VersionedRowPublication,
};
pub(crate) use wal_archive_tap::{
    SealedWalSegment, WalArchiveCut, WalArchiveTap, WalArchiveTapStatus,
};
mod mvcc_reclaim;
pub(crate) use mvcc_reclaim::MvccReclaimCursor;
pub(crate) mod count_index;
mod native_helpers;
mod recovery_xid;
pub mod secondary_index;

use self::commit::StoreCommitCoordinator;
pub(crate) use self::commit::{DeferredStoreWalActions, StoreWalCaptureGuard};
use self::native_helpers::*;

#[cfg(test)]
mod shared_state_tests {
    use super::*;

    #[test]
    fn native_mutations_and_shared_reads_use_one_resident_state() {
        let store = UnifiedStore::new();
        let resident: &reddb_engine::storage::resident_store::ResidentStore = &store.resident;
        store.create_collection("nodes").expect("collection");
        let native = store.get_collection("nodes").expect("native manager");
        let shared = resident.get_collection("nodes").expect("shared manager");
        assert!(
            Arc::ptr_eq(&native, &shared),
            "one canonical collection owner"
        );
        let id = store
            .insert_auto(
                "nodes",
                UnifiedEntity::graph_node(EntityId::new(0), "Person", "person", HashMap::new()),
            )
            .expect("native mutation");
        assert_eq!(id.raw(), 1);
        assert_eq!(
            resident.get_any(id).expect("shared read").1.kind,
            store.get("nodes", id).expect("native read").kind
        );
        assert_eq!(
            resident.lookup_graph_nodes_by_label_in("nodes", "Person"),
            [id]
        );
        assert_eq!(resident.entity_cache_stats().entries, 1);
        assert!(store.delete("nodes", id).expect("native delete"));
        assert!(resident.get_any(id).is_none());
        assert!(resident.lookup_graph_nodes_by_label("Person").is_empty());
        assert_eq!(resident.entity_cache_stats().entries, 0);
        store.set_aux_metadata(b"catalog".to_vec());
        assert_eq!(resident.aux_metadata(), b"catalog");
        assert_eq!(
            store.next_entity_id().raw(),
            2,
            "native allocator is the shared allocator"
        );
    }
}
