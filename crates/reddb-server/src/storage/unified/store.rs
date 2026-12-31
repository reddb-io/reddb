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
use crate::physical::ManifestEvent;
use crate::storage::engine::pager::PagerError;
use crate::storage::engine::{BTree, BTreeError, Pager, PagerConfig, PhysicalFileHeader};
use crate::storage::primitives::encoding::read_varu64;
use reddb_engine::storage::metadata_codec::serialize_paged_entity_record_with_compression;
pub(crate) use reddb_engine::storage::metadata_codec::DenseCheckpointRows;
use reddb_types::types::Value;

#[derive(Default)]
pub(crate) struct RecoveryTimings {
    pub(crate) restore_ms: Option<std::ops::Range<u64>>,
    pub(crate) wal_replay_ms: Option<std::ops::Range<u64>>,
}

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

#[derive(Debug, Clone)]
pub struct UnifiedStoreConfig {
    pub manager_config: ManagerConfig,
    pub auto_index_refs: bool,
    pub auto_index_id: bool,
    pub max_cross_refs: usize,
    pub enable_wal: bool,
    pub durability_mode: DurabilityMode,
    pub group_commit: GroupCommitOptions,
    pub data_dir: Option<std::path::PathBuf>,
    pub embedded_wal_path: Option<std::path::PathBuf>,
    pub page_cache_slots: Option<usize>,
    pub resident_memory_bytes_max: Option<u64>,
    pub automatic_resident_bytes: Option<u64>,
    pub wal_lanes: Option<usize>,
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
            durability_mode: DurabilityMode::WalDurableGrouped,
            group_commit: GroupCommitOptions::default(),
            data_dir: None,
            embedded_wal_path: None,
            page_cache_slots: None,
            resident_memory_bytes_max: None,
            automatic_resident_bytes: None,
            wal_lanes: None,
            wal_prealloc_bytes: None,
        }
    }
}

impl UnifiedStoreConfig {
    pub fn with_data_dir(mut self, path: impl Into<std::path::PathBuf>) -> Self {
        self.data_dir = Some(path.into());
        self
    }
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
    pub fn with_page_cache_slots(mut self, slots: usize) -> Self {
        self.page_cache_slots = Some(slots);
        self
    }
    pub fn with_max_refs(mut self, max: usize) -> Self {
        self.max_cross_refs = max;
        self
    }
    pub fn with_wal_lanes(mut self, lanes: usize) -> Self {
        self.wal_lanes = Some(lanes.clamp(1, reddb_file::MAX_WAL_LANES));
        self
    }
    pub fn with_wal_prealloc_bytes(mut self, bytes: u64) -> Self {
        self.wal_prealloc_bytes = Some(bytes);
        self
    }
}

pub use reddb_engine::storage::error::StoreError;

#[derive(Debug, Clone, Default)]
pub struct StoreStats {
    pub collection_count: usize,
    pub total_entities: usize,
    pub total_memory_bytes: usize,
    pub collections: HashMap<String, ManagerStats>,
    pub cross_ref_count: usize,
}

impl StoreStats {
    pub fn avg_entities_per_collection(&self) -> f64 {
        if self.collection_count == 0 {
            0.0
        } else {
            self.total_entities as f64 / self.collection_count as f64
        }
    }
    pub fn memory_mb(&self) -> f64 {
        self.total_memory_bytes as f64 / (1024.0 * 1024.0)
    }
}

#[derive(Clone)]
pub(crate) struct PrimaryChanges {
    pub before: (u32, [u8; 32]),
    pub after: Option<(u32, [u8; 32])>,
    shifted_from: Option<u64>,
    replacements: Vec<u64>,
}

impl PrimaryChanges {
    fn prepend(&mut self, prior: &Self) {
        if prior.after != Some(self.before)
            || prior.replacements.len() + self.replacements.len()
                > super::segment::CHECKPOINT_MUTATIONS_MAX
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
    deferred_rows: Option<Arc<Vec<EntityId>>>,
    has_unprojected_rows: bool,
    publication_deferral: Option<checkpoint_delta::PublicationDeferral>,
}

impl CheckpointVersion {
    fn has_deferred_rows(&self) -> bool {
        self.deferred_rows
            .as_ref()
            .is_none_or(|rows| !rows.is_empty())
    }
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

pub struct UnifiedStore {
    resident: reddb_engine::storage::resident_store::ResidentStore,
    config: UnifiedStoreConfig,
    format_version: AtomicU32,
    pager: Option<Arc<Pager>>,
    db_path: Option<PathBuf>,
    operational_manifest: parking_lot::Mutex<Option<(PathBuf, reddb_file::OperationalManifest)>>,
    btree_indices: RwLock<HashMap<String, Arc<BTree>>>,
    key_indices: RwLock<HashMap<String, PublishedKeyIndex>>,
    secondary_index_specs: RwLock<secondary_index::SecondaryIndexSpecs>,
    count_builds: RwLock<HashMap<String, std::sync::Weak<()>>>,
    single_versions: parking_lot::Mutex<std::collections::HashSet<String>>,
    count_projection_seeds: parking_lot::Mutex<HashMap<String, count_index::CountProjectionSeed>>,
    pub(crate) queue_dedup_cursors: parking_lot::Mutex<HashMap<[u8; 32], (u32, [u8; 49])>>,
    recovery_xid_summary: RwLock<Option<recovery_xid::RecoveryXidSummary>>,
    checkpoint_versions: RwLock<HashMap<String, CheckpointVersion>>,
    maintenance_spent: parking_lot::Mutex<HashMap<String, checkpoint_delta::MaintenanceSpend>>,
    delta_sampled_ms: std::sync::atomic::AtomicU64,
    volume_checkpoint_ms: std::sync::atomic::AtomicU64,
    volume_warned_ms: std::sync::atomic::AtomicU64,
    first_publications: Arc<parking_lot::Mutex<checkpoint_delta::FirstPublicationTracker>>,
    volume_deltas: Arc<checkpoint_delta::VolumeDeltaCoordinator>,
    paced_primary_telemetry: parking_lot::Mutex<impl_pages::paced_primary::PacedPrimaryTelemetry>,
    checkpoint_durable_rows: RwLock<checkpoint_delta::DurableRows>,
    save_holds_writers: std::sync::atomic::AtomicBool,
    reader_deferrals: checkpoint_delta::ReaderDeferrals,
    config_reads: parking_lot::RwLock<ConfigReads>,
    range_cursor_ids: parking_lot::RwLock<HashMap<String, EntityId>>,
    versioned_reads: parking_lot::RwLock<Option<(ConfigStamp, Arc<Vec<String>>)>>,
    pub(crate) timeseries_series_cache:
        parking_lot::RwLock<Option<crate::runtime::TimeseriesSeriesCache>>,
    pub(crate) timeseries_tag_cache:
        parking_lot::RwLock<Option<crate::runtime::TimeseriesTagCache>>,
    retired_btrees: parking_lot::Mutex<Vec<RetiredBTree>>,
    ownership_catalog_epoch: AtomicU64,
    ownership_active_epoch: AtomicU64,
    full_compact_clean: std::sync::atomic::AtomicBool,
    detached_native_blob_pages: parking_lot::Mutex<std::collections::BTreeSet<u32>>,
    commit: Option<Arc<StoreCommitCoordinator>>,
    pub(crate) replayed_turbo_inserts: parking_lot::Mutex<HashMap<String, Vec<(u64, Vec<f32>)>>>,
    pub(crate) replayed_probabilistic_deltas:
        parking_lot::Mutex<Vec<(u8, u8, String, Vec<Vec<u8>>)>>,
    result_cache_epoch: Arc<result_cache_epoch::ResultCacheEpochState>,
    boot_metadata_id: AtomicU64,
    pub(crate) vault_publication_lock: publication_fence::PublicationFence,
    pub(crate) open_positions: parking_lot::Mutex<std::collections::HashSet<u64>>,
    pub(super) result_cache_epoch_active: std::sync::atomic::AtomicBool,
    row_publications: row_publication::RowPublicationQueue,
    replicated_entity_limit: std::sync::atomic::AtomicUsize,
    pub(crate) pending_vault_versions: RwLock<std::collections::HashSet<EntityId>>,
    pub(crate) snapshot_manager:
        std::sync::OnceLock<Arc<crate::storage::transaction::snapshot::SnapshotManager>>,
    pub(crate) checkpoint_compression: std::sync::OnceLock<CheckpointCompression>,
    embedded_commit_session: std::sync::OnceLock<crate::storage::embedded::EmbeddedCommitSession>,
    disk_room: disk_room::DiskRoom,
    write_hlc: reddb_engine::hlc::HybridLogicalClock,
    hlc_stamping_enabled: std::sync::atomic::AtomicBool,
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

pub(crate) const PHYSICAL_METADATA_KEY: &str = "physical";

mod block_pages;
pub(crate) use block_pages::{block_page_range, BlockPages};
mod builder;
mod checkpoint_cold_append;
mod checkpoint_delta;
mod checkpoint_wal;
pub(crate) use checkpoint_wal::PreparedBulkWalAction;
mod commit;
#[cfg(test)]
mod commit_bench;
mod config_keys;
pub(crate) mod disk_room;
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
pub(crate) use checkpoint_delta::{set_volume_deferral_for_test, volume_deferral_setting};
pub(crate) use checkpoint_delta::{
    volume_checkpoint_deferral_enabled, AnnouncedRowsScope, CheckpointDeferralStats,
    FirstPublicationHandoff, ReaderDeferral, SavedPoint, VolumeDeltaHandoff, VolumeDeltaTelemetry,
    DEFERRING_READER_PATIENCE, ROWS_NOT_ANNOUNCED,
};
#[cfg(test)]
pub(crate) use checkpoint_delta::{
    DELTA_CHECKPOINT_ROWS, MAINTENANCE_PACED_FROM_ROWS, MAINTENANCE_ROWS_PER_CHECKPOINT,
};
pub(crate) use commit::{PendingResultCacheAppend, StoreWalAction};
pub(crate) use impl_pages::paced_primary::{PacedPrimaryTelemetry, PreparedPrimary};
#[cfg(test)]
pub(crate) use impl_pages::{
    arm_checkpoint_kill, set_checkpoint_hook, take_deferred_collections,
    take_republished_collections,
};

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
    pub(crate) fn versioned_collections_cached<E>(
        &self,
        settings: &Arc<SegmentManager>,
        load: impl FnOnce() -> Result<Vec<String>, E>,
    ) -> Result<Arc<Vec<String>>, E> {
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
    complete: bool,
    values: HashMap<String, Option<reddb_types::Value>>,
}

impl ConfigReads {
    fn clear(&mut self) {
        self.complete = false;
        self.values.clear();
    }
}

#[derive(Default)]
pub(crate) struct BootConfigSnapshot {
    entries: HashMap<String, (u64, Option<reddb_types::Value>)>,
}

impl BootConfigSnapshot {
    pub(crate) fn entries(&self) -> &HashMap<String, (u64, Option<reddb_types::Value>)> {
        &self.entries
    }
    pub(crate) fn get(&self, key: &str) -> Option<&reddb_types::Value> {
        self.entries.get(key).and_then(|(_, value)| value.as_ref())
    }
}
mod impl_vault_import;
mod key_index;
mod keyed_write;
mod op_dedup_store;
pub(crate) use op_dedup_store::OP_DEDUP_COLLECTION;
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
pub(crate) mod fts_index;
mod native_helpers;
mod recovery_xid;
pub mod secondary_index;

use self::commit::StoreCommitCoordinator;
pub(crate) use self::commit::{DeferredStoreWalActions, StoreWalCaptureGuard, TheseRows};

#[cfg(test)]
mod shared_state_tests {
    use super::*;
    #[test]
    fn native_mutations_and_shared_reads_use_one_resident_state() {
        let store = UnifiedStore::new();
        let resident: &reddb_engine::storage::resident_store::ResidentStore = &store.resident;
        store.create_collection("nodes").expect("");
        let native = store.get_collection("nodes").expect("");
        let shared = resident.get_collection("nodes").expect("");
        assert!(Arc::ptr_eq(&native, &shared));
        let id = store
            .insert_auto(
                "nodes",
                UnifiedEntity::graph_node(EntityId::new(0), "Person", "person", HashMap::new()),
            )
            .expect("");
        assert_eq!(id.raw(), 1);
        assert_eq!(
            resident.get_any(id).expect("").1.kind,
            store.get("nodes", id).expect("").kind
        );
        assert_eq!(
            resident.lookup_graph_nodes_by_label_in("nodes", "Person"),
            [id]
        );
        assert_eq!(resident.entity_cache_stats().entries, 1);
        assert!(store.delete("nodes", id).expect(""));
        assert!(resident.get_any(id).is_none());
        assert!(resident.lookup_graph_nodes_by_label("Person").is_empty());
        assert_eq!(resident.entity_cache_stats().entries, 0);
        store.set_aux_metadata(b"catalog".to_vec());
        assert_eq!(resident.aux_metadata(), b"catalog");
        assert_eq!(store.next_entity_id().raw(), 2);
    }
}
