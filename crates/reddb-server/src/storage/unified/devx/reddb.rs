use crate::replication::quorum::QuorumCoordinator;
use crate::runtime::vector_turbo_kind::TurboCollectionState;
use crate::storage::backend::{AtomicRemoteBackend, RemoteBackend};
use crate::storage::doc_bitmap_cache::DocBitmapCache;
use crate::storage::engine::vector_sq8::VectorSq8Cache;
use crate::storage::timeseries::continuous_aggregate::ContinuousAggregateEngine;
use crate::storage::timeseries::HypertableRegistry;
use std::collections::HashMap;
use std::fs;
use std::fs::File;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::sync::{Arc, RwLock};
use std::time::{SystemTime, UNIX_EPOCH};
use std::{
    collections::{BTreeMap, BTreeSet},
    fmt::Debug,
};

use super::super::{
    EntityData, EntityId, EntityKind, StoreStats, UnifiedEntity, UnifiedStore, UnifiedStoreConfig,
};
use super::batch::BatchBuilder;
use super::builders::{
    DocumentBuilder, EdgeBuilder, KvBuilder, NodeBuilder, RowBuilder, VectorBuilder,
};
use super::helpers::cosine_similarity;
use super::query::QueryBuilder;
use super::refs::{NodeRef, TableRef, VectorRef};
use super::types::{LinkedEntity, SimilarResult};
use super::{IndexConfig, Preprocessor, SharedPreprocessors};
use crate::api::{Capability, CatalogSnapshot, CollectionStats, RedDBOptions, StorageMode};
use crate::catalog::{
    consistency_report, CatalogConsistencyReport, CatalogDeclarations, CatalogIndexStatus,
    CatalogModelSnapshot, CollectionDescriptor, CollectionModel,
};
use crate::health::{storage_file_health, HealthReport, HealthState};
use crate::index::{IndexCatalog, IndexConfig as RuntimeIndexConfig, IndexKind};
use crate::physical::{
    ExportDescriptor, PhysicalAnalyticsJob, PhysicalGraphProjection, PhysicalIndexState,
    PhysicalMetadataFile,
};
use crate::replication::{primary::PrimaryReplication, ReplicationRole};
use crate::serde_json::Value as JsonValue;
use crate::storage::engine::{HnswIndex, IvfConfig, IvfIndex, IvfStats, PhysicalFileHeader};
use crate::storage::unified::store::{
    NativeCatalogCollectionSummary, NativeCatalogSummary, NativeExportSummary,
    NativeManifestSummary, NativeMetadataStateSummary, NativePhysicalState, NativeRecoverySummary,
    NativeRegistryIndexSummary, NativeRegistryJobSummary, NativeRegistryProjectionSummary,
    NativeRegistrySummary, NativeSnapshotSummary, NativeVectorArtifactPageSummary,
    NativeVectorArtifactSummary,
};
use reddb_types::Value;

pub struct RedDB {
    store: Arc<UnifiedStore>,
    pub(crate) runtime: std::sync::OnceLock<crate::runtime::WeakRuntime>,
    preprocessors: SharedPreprocessors,
    index_config: IndexConfig,
    path: Option<PathBuf>,
    options: RedDBOptions,
    paged_mode: bool,
    unwritten_header: std::sync::OnceLock<String>,
    vector_indexes: RwLock<HashMap<String, CachedVectorIndex>>,
    collection_ttl_defaults_ms: RwLock<HashMap<String, u64>>,
    collection_contract_cache: contract_cache::CollectionContractCache,
    index_view_cache: index_view::IndexViewCache,
    pub(crate) catalog_copy: crate::physical::CatalogCopy,
    pub(crate) remote_backend: Option<Arc<dyn RemoteBackend>>,
    pub(crate) remote_backend_atomic: Option<Arc<dyn AtomicRemoteBackend>>,
    pub(crate) remote_key: Option<String>,
    pub(crate) replication: Option<Arc<PrimaryReplication>>,
    pub(crate) quorum: Option<Arc<QuorumCoordinator>>,
    #[cfg(all(feature = "server", not(target_family = "wasm")))]
    pub(crate) ec_registry: Arc<crate::ec::config::EcRegistry>,
    pub(crate) ml_runtime: std::sync::OnceLock<crate::storage::ml::MlRuntime>,
    pub(crate) semantic_cache: std::sync::OnceLock<Arc<crate::storage::ml::SemanticCache>>,
    pub(crate) hypertables: std::sync::OnceLock<Arc<HypertableRegistry>>,
    pub(crate) doc_bitmap_cache: std::sync::OnceLock<Arc<DocBitmapCache>>,
    pub(crate) vector_sq8_cache: std::sync::OnceLock<Arc<VectorSq8Cache>>,
    pub(crate) continuous_aggregates: std::sync::OnceLock<Arc<ContinuousAggregateEngine>>,
    pub(crate) turbo_collections: std::sync::OnceLock<
        Arc<parking_lot::Mutex<std::collections::HashMap<String, Arc<TurboCollectionState>>>>,
    >,
    pub(crate) turbo_rebuild_workers: parking_lot::Mutex<Vec<std::thread::JoinHandle<()>>>,
    _embedded_writer_lock: Option<reddb_file::EmbeddedRdbWriterLock>,
    skip_embedded_drop_snapshot: std::sync::atomic::AtomicBool,
    _ephemeral_cleanup: Option<EphemeralDataPathCleanup>,
}

pub(super) struct EphemeralDataPathCleanup {
    path: PathBuf,
}

impl EphemeralDataPathCleanup {
    pub(super) fn new(path: PathBuf) -> Self {
        Self { path }
    }
}

impl Drop for EphemeralDataPathCleanup {
    fn drop(&mut self) {
        for path in ephemeral_data_artifacts(&self.path) {
            if path.is_dir() {
                let _ = fs::remove_dir_all(path);
            } else {
                let _ = fs::remove_file(path);
            }
        }
        if let Some(parent) = self.path.parent() {
            if is_ephemeral_owner_dir(parent) {
                let _ = fs::remove_dir_all(parent);
            }
        }
    }
}

fn is_ephemeral_owner_dir(dir: &Path) -> bool {
    let Some(dir_name) = dir.file_name().and_then(|name| name.to_str()) else {
        return false;
    };
    if !dir_name.starts_with("reddb-ephemeral-") {
        return false;
    }
    dir.parent()
        .map(|grandparent| grandparent == reddb_file::host::temp_dir())
        .unwrap_or(false)
}

pub(super) fn is_ephemeral_data_path(path: &Path) -> bool {
    path.parent().map(is_ephemeral_owner_dir).unwrap_or(false)
}

fn ephemeral_data_artifacts(data_path: &Path) -> Vec<PathBuf> {
    let logical_wal_path = reddb_file::layout::logical_wal_path(data_path);
    let result_cache_l2_path = reddb_file::layout::result_cache_l2_path(data_path);
    let legacy_logical_slots_path = reddb_file::layout::legacy_logical_slots_path(data_path);
    let mut operational_manifest_root = data_path.as_os_str().to_os_string();
    operational_manifest_root.push(".ops");
    let unified_wal_path = reddb_file::layout::unified_wal_path(data_path);
    let mut paths = vec![
        data_path.to_path_buf(),
        PathBuf::from(operational_manifest_root),
        unified_wal_path.clone(),
        logical_wal_path.clone(),
        reddb_file::layout::logical_wal_temp_path(&logical_wal_path),
        reddb_file::layout::temp_path(data_path),
        reddb_file::layout::atomic_temp_path(data_path),
        result_cache_l2_path.clone(),
        reddb_file::layout::pager_legacy_wal_path(data_path),
        reddb_file::layout::engine_wal_path(data_path),
        reddb_file::layout::pager_dwb_path(data_path),
        legacy_logical_slots_path.clone(),
        reddb_file::layout::legacy_logical_slots_temp_path(&legacy_logical_slots_path),
        reddb_file::layout::legacy_audit_log_path(data_path),
        reddb_file::layout::shm_path(data_path),
        reddb_file::layout::physical_metadata_json_path(data_path),
        reddb_file::layout::physical_metadata_binary_path(data_path),
        reddb_file::layout::rebootstrap_staging_root(data_path),
        reddb_file::layout::rebootstrap_pending_path(data_path),
        reddb_file::layout::rebootstrap_ready_marker_path(data_path),
        reddb_file::layout::rebootstrap_intent_log_path(data_path),
        reddb_file::layout::rebootstrap_previous_path(data_path),
        reddb_file::layout::primary_replica_root(data_path),
        reddb_file::layout::serverless_root(data_path),
    ];
    for lane in 1..reddb_file::MAX_WAL_LANES {
        paths.push(reddb_file::layout::unified_wal_lane_path(
            &unified_wal_path,
            lane,
        ));
    }
    paths.extend(reddb_file::layout::pager_shadow_sidecar_paths(data_path));
    paths.extend(reddb_file::layout::pager_shadow_sidecar_paths(
        &result_cache_l2_path,
    ));
    if let Some(parent) = data_path.parent() {
        paths.push(reddb_file::layout::legacy_slow_query_log_path(parent));
    }
    paths.push(reddb_file::layout::support_dir_for(data_path));
    paths
}

impl RedDB {
    pub fn mark_embedded_snapshot_clean_for_close(&self) {
        self.skip_embedded_drop_snapshot
            .store(true, Ordering::Release);
    }
}

impl Drop for RedDB {
    fn drop(&mut self) {
        if self.options.storage_profile.deploy_profile == crate::storage::DeployProfile::Embedded
            && self.options.storage_profile.packaging
                == crate::storage::StoragePackaging::SingleFile
            && !self.paged_mode
            && !self.options.read_only
            && !self.skip_embedded_drop_snapshot.load(Ordering::Acquire)
        {
            if let Some(path) = &self.path {
                let _vault_guard = self.store.vault_publication_lock.lock();
                let _ = self.write_embedded_snapshot(path, "drop");
            }
        }
        let handles: Vec<_> = self.turbo_rebuild_workers.lock().drain(..).collect();
        for h in handles {
            let _ = h.join();
        }
        if let Some(map) = self.turbo_collections.get() {
            let states: Vec<_> = map.lock().values().cloned().collect();
            for state in states {
                state.wait_snapshot();
            }
        }
    }
}

pub(crate) struct CachedVectorIndex {
    pub index: Arc<RwLock<HnswIndex>>,
    pub entity_count: usize,
}

#[derive(Debug, Clone)]
pub struct NativeHeaderMismatch {
    pub field: &'static str,
    pub native: String,
    pub expected: String,
}

#[derive(Debug, Clone)]
pub struct NativeHeaderInspection {
    pub native: PhysicalFileHeader,
    pub expected: PhysicalFileHeader,
    pub consistent: bool,
    pub mismatches: Vec<NativeHeaderMismatch>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NativeHeaderRepairPolicy {
    InSync,
    RepairNativeFromMetadata,
    NativeAheadOfMetadata,
}

#[derive(Debug, Clone)]
pub struct PhysicalAuthorityStatus {
    pub preference: String,
    pub sidecar_available: bool,
    pub native_state_available: bool,
    pub native_bootstrap_ready: bool,
    pub native_registry_complete: Option<bool>,
    pub native_recovery_complete: Option<bool>,
    pub native_catalog_complete: Option<bool>,
    pub sidecar_loaded_from: Option<String>,
    pub native_header_repair_policy: Option<String>,
    pub metadata_sequence: Option<u64>,
    pub native_sequence: Option<u64>,
    pub native_metadata_last_loaded_from: Option<String>,
    pub native_metadata_generated_at_unix_ms: Option<u128>,
}

#[derive(Debug, Clone, Default)]
pub struct NativeVectorArtifactInspection {
    pub collection: String,
    pub artifact_kind: String,
    pub root_page: u32,
    pub page_count: u32,
    pub byte_len: u64,
    pub checksum: u64,
    pub node_count: u64,
    pub dimension: u32,
    pub max_layer: u32,
    pub total_connections: u64,
    pub avg_connections: f64,
    pub entry_point: Option<u64>,
    pub ivf_n_lists: Option<u32>,
    pub ivf_non_empty_lists: Option<u32>,
    pub ivf_trained: Option<bool>,
    pub graph_edge_count: Option<u64>,
    pub graph_node_count: Option<u64>,
    pub graph_label_count: Option<u32>,
    pub text_doc_count: Option<u64>,
    pub text_term_count: Option<u64>,
    pub text_posting_count: Option<u64>,
    pub document_doc_count: Option<u64>,
    pub document_path_count: Option<u64>,
    pub document_value_count: Option<u64>,
    pub document_unique_value_count: Option<u64>,
}

#[derive(Debug, Clone)]
pub struct NativeVectorArtifactBatchInspection {
    pub inspected_count: usize,
    pub valid_count: usize,
    pub artifacts: Vec<NativeVectorArtifactInspection>,
    pub failures: Vec<(String, String, String)>,
}

mod contract_cache;
mod impl_access;
mod impl_core_a;
mod impl_core_b;
#[cfg(all(feature = "server", not(target_family = "wasm")))]
mod impl_ec;
mod impl_metadata;
mod impl_registry;
mod index_view;
mod registrations;

impl Default for RedDB {
    fn default() -> Self {
        Self::new()
    }
}

fn infer_collection_index_kind(model: CollectionModel, index_name: &str) -> IndexKind {
    match index_name {
        "graph-adjacency" => IndexKind::GraphAdjacency,
        "vector-hnsw" => IndexKind::VectorHnsw,
        "vector-inverted" => IndexKind::VectorInverted,
        "vector-turbo" => IndexKind::VectorTurbo,
        "text-fulltext" => IndexKind::FullText,
        "document-pathvalue" => IndexKind::DocumentPathValue,
        "search-hybrid" => IndexKind::HybridSearch,
        _ => match model {
            CollectionModel::GRAPH => IndexKind::GraphAdjacency,
            CollectionModel::Vector => IndexKind::VectorHnsw,
            CollectionModel::Document => IndexKind::DocumentPathValue,
            CollectionModel::KV | CollectionModel::CONFIG | CollectionModel::VAULT => {
                IndexKind::Hash
            }
            _ => IndexKind::BTree,
        },
    }
}

fn estimate_index_entries(collection: &CollectionDescriptor, kind: IndexKind) -> usize {
    match kind {
        IndexKind::BTree | IndexKind::Hash | IndexKind::Bitmap => collection.entities,
        IndexKind::GraphAdjacency => collection.cross_refs.max(collection.entities),
        IndexKind::VectorHnsw | IndexKind::VectorInverted | IndexKind::VectorTurbo => {
            collection.entities
        }
        IndexKind::FullText => collection.entities.saturating_mul(4),
        IndexKind::DocumentPathValue => collection.entities.saturating_mul(6),
        IndexKind::HybridSearch => collection.entities,
    }
}

fn estimate_index_memory(entries: usize, kind: IndexKind) -> u64 {
    let per_entry = match kind {
        IndexKind::BTree => 64,
        IndexKind::Hash => 48,
        IndexKind::Bitmap => 2,
        IndexKind::GraphAdjacency => 96,
        IndexKind::VectorHnsw => 256,
        IndexKind::VectorInverted => 128,
        IndexKind::VectorTurbo => 64,
        IndexKind::FullText => 80,
        IndexKind::DocumentPathValue => 104,
        IndexKind::HybridSearch => 144,
    };
    (entries as u64).saturating_mul(per_entry)
}

fn index_backend_name(kind: IndexKind) -> &'static str {
    match kind {
        IndexKind::BTree => "page-btree",
        IndexKind::Hash => "hash-map",
        IndexKind::Bitmap => "roaring-bitmap",
        IndexKind::GraphAdjacency => "adjacency-map",
        IndexKind::VectorHnsw => "vector-hnsw",
        IndexKind::VectorInverted => "vector-ivf",
        IndexKind::VectorTurbo => "vector-turbo",
        IndexKind::FullText => "inverted-text",
        IndexKind::DocumentPathValue => "document-pathvalue",
        IndexKind::HybridSearch => "hybrid-score",
    }
}

fn fnv1a_seed() -> u64 {
    0xcbf29ce484222325
}

fn fnv1a_hash_bytes(hash: &mut u64, bytes: &[u8]) {
    for byte in bytes {
        *hash ^= *byte as u64;
        *hash = hash.wrapping_mul(0x100000001b3);
    }
}

fn fnv1a_hash_value<T: Debug>(hash: &mut u64, value: &T) {
    use std::fmt::Write;
    struct HashWriter<'a>(&'a mut u64);
    impl std::fmt::Write for HashWriter<'_> {
        fn write_str(&mut self, text: &str) -> std::fmt::Result {
            fnv1a_hash_bytes(self.0, text.as_bytes());
            Ok(())
        }
    }
    write!(HashWriter(hash), "{value:?}")
        .expect("Debug must format into an infallible hash writer");
}
