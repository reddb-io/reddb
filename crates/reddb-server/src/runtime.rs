//! Embedded runtime with connection pooling, scans and health.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet, BinaryHeap, HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use crate::api::{RedDBError, RedDBOptions, RedDBResult};
use crate::catalog::{
    CatalogAnalyticsJobStatus, CatalogAttentionSummary, CatalogGraphProjectionStatus,
    CatalogIndexStatus, CatalogModelSnapshot, CollectionDescriptor,
};
use crate::health::{HealthProvider, HealthReport};
use crate::index::IndexCatalog;
use crate::physical::{
    ExportDescriptor, ManifestEvent, PhysicalAnalyticsJob, PhysicalGraphProjection, PhysicalLayout,
    SnapshotDescriptor,
};
use crate::serde_json::Value as JsonValue;
use crate::storage::engine::pathfinding::{BellmanFord, DFS};
use crate::storage::engine::{
    BetweennessCentrality, ClosenessCentrality, ClusteringCoefficient, ConnectedComponents,
    CycleDetector, DegreeCentrality, EigenvectorCentrality, GraphStore, IvfConfig, IvfIndex,
    IvfStats, LabelPropagation, Louvain, MetadataEntry, MetadataFilter as VectorMetadataFilter,
    MetadataValue as VectorMetadataValue, PageRank, PersonalizedPageRank, PhysicalFileHeader,
    StoredNode, StronglyConnectedComponents, WeaklyConnectedComponents, HITS,
};
use crate::storage::query::is_universal_entity_source as is_universal_query_source;
use crate::storage::query::planner::{
    CanonicalLogicalPlan, CanonicalPlanner, CostEstimator, QueryPlanner,
};
use crate::storage::query::unified::{UnifiedRecord, UnifiedResult};
use crate::storage::unified::dsl::{
    cosine_similarity, Filter as DslFilter, FilterOp as DslFilterOp, FilterValue as DslFilterValue,
    MatchComponents, QueryResult as DslQueryResult, ScoredMatch, TextSearchBuilder,
};
use crate::storage::unified::store::{
    NativeCatalogSummary, NativeManifestSummary, NativePhysicalState, NativeRecoverySummary,
    NativeRegistrySummary,
};
use crate::storage::unified::{
    Metadata, MetadataValue as UnifiedMetadataValue, RefTarget, UnifiedMetadataFilter,
};
use crate::storage::{
    EntityData, EntityId, EntityKind, RedDB, RefType, SimilarResult, StoreStats, UnifiedEntity,
    UnifiedStore,
};
use reddb_rql::ast::{
    AlterOperation, AlterQueueQuery, AlterStreamQuery, AlterTableQuery, CompareOp,
    CreateCollectionQuery, CreateIndexQuery, CreateQueueQuery, CreateStreamQuery, CreateTableQuery,
    CreateTimeSeriesQuery, CreateTreeQuery, CreateVectorQuery, DeleteQuery, DropCollectionQuery,
    DropDocumentQuery, DropForkQuery, DropGraphQuery, DropIndexQuery, DropKvQuery, DropQueueQuery,
    DropStreamQuery, DropTableQuery, DropTimeSeriesQuery, DropTreeQuery, DropVectorQuery,
    EventsBackfillQuery, ExplainAlterQuery, ExplainFormat, FieldRef, Filter, ForkStoreQuery,
    FusionStrategy, GraphCommand, HybridQuery, IndexMethod, InsertEntityType, InsertQuery,
    JoinQuery, JoinType, OrderByClause, ProbabilisticCommand, Projection, PromoteForkQuery,
    QueryExpr, QueueCommand, QueueSelectQuery, QueueSide, SearchCommand, StreamCommand, TableQuery,
    TreeCommand, TruncateQuery, UpdateQuery, VectorQuery, VectorSource,
};
use reddb_rql::modes::{detect_mode, parse_multi, QueryMode};
use reddb_types::Value;

static TIMESERIES_TAG_INDEX_OBSERVED_POINTS: AtomicU64 = AtomicU64::new(0);

pub fn reset_timeseries_tag_index_observability() {
    TIMESERIES_TAG_INDEX_OBSERVED_POINTS.store(0, AtomicOrdering::Relaxed);
}

pub fn timeseries_tag_index_observed_points() -> u64 {
    TIMESERIES_TAG_INDEX_OBSERVED_POINTS.load(AtomicOrdering::Relaxed)
}

pub(crate) fn observe_timeseries_tag_index_point() {
    TIMESERIES_TAG_INDEX_OBSERVED_POINTS.fetch_add(1, AtomicOrdering::Relaxed);
}

#[derive(Debug, Clone)]
pub struct ConnectionPoolConfig {
    pub max_connections: usize,
    pub max_idle: usize,
}

impl Default for ConnectionPoolConfig {
    fn default() -> Self {
        Self {
            max_connections: 64,
            max_idle: 16,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ScanCursor {
    pub offset: usize,
}

#[derive(Debug, Clone)]
pub struct ScanPage {
    pub collection: String,
    pub items: Vec<UnifiedEntity>,
    pub next: Option<ScanCursor>,
    pub total: usize,
}

#[derive(Debug, Clone)]
pub struct SystemInfo {
    pub pid: u32,
    pub cpu_cores: usize,
    pub total_memory_bytes: u64,
    pub available_memory_bytes: u64,
    pub os: String,
    pub arch: String,
    pub hostname: String,
}

impl SystemInfo {
    /// Whether the system has enough cores to benefit from parallelism.
    /// Returns false on single-core machines where thread overhead > gains.
    pub fn should_parallelize() -> bool {
        reddb_engine::execution::should_parallelize()
    }

    pub fn collect() -> Self {
        Self {
            #[cfg(not(target_os = "wasi"))]
            pid: std::process::id(),
            #[cfg(target_os = "wasi")]
            pid: 0, // WASI preview 1 has no process ID.
            cpu_cores: std::thread::available_parallelism()
                .map(|p| p.get())
                .unwrap_or(1),
            total_memory_bytes: Self::read_total_memory(),
            available_memory_bytes: Self::read_available_memory(),
            os: std::env::consts::OS.to_string(),
            arch: std::env::consts::ARCH.to_string(),
            hostname: std::env::var("HOSTNAME")
                .or_else(|_| std::env::var("COMPUTERNAME"))
                .unwrap_or_else(|_| "unknown".to_string()),
        }
    }

    #[cfg(target_os = "linux")]
    fn read_total_memory() -> u64 {
        std::fs::read_to_string("/proc/meminfo")
            .ok()
            .and_then(|s| {
                s.lines()
                    .find(|l| l.starts_with("MemTotal:"))
                    .and_then(|l| {
                        l.split_whitespace()
                            .nth(1)
                            .and_then(|v| v.parse::<u64>().ok())
                    })
                    .map(|kb| kb * 1024)
            })
            .unwrap_or(0)
    }

    #[cfg(target_os = "linux")]
    fn read_available_memory() -> u64 {
        std::fs::read_to_string("/proc/meminfo")
            .ok()
            .and_then(|s| {
                s.lines()
                    .find(|l| l.starts_with("MemAvailable:"))
                    .and_then(|l| {
                        l.split_whitespace()
                            .nth(1)
                            .and_then(|v| v.parse::<u64>().ok())
                    })
                    .map(|kb| kb * 1024)
            })
            .unwrap_or(0)
    }

    #[cfg(not(target_os = "linux"))]
    fn read_total_memory() -> u64 {
        0
    }

    #[cfg(not(target_os = "linux"))]
    fn read_available_memory() -> u64 {
        0
    }
}

#[derive(Debug, Clone)]
pub struct RuntimeStats {
    pub active_connections: usize,
    pub idle_connections: usize,
    pub total_checkouts: u64,
    pub paged_mode: bool,
    pub started_at_unix_ms: u128,
    pub store: StoreStats,
    pub system: SystemInfo,
    pub result_blob_cache: crate::storage::cache::BlobCacheStats,
    pub kv: KvStats,
    pub metrics_ingest: MetricsIngestStats,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MetricsTenantActivityStats {
    pub tenant: String,
    pub namespace: String,
    pub operation: String,
    pub count: u64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MetricsIngestStats {
    pub samples_accepted: u64,
    pub series_accepted: u64,
    pub samples_rejected: u64,
    pub series_rejected: u64,
    pub series_rejected_cardinality_budget: u64,
}

#[derive(Debug, Default)]
pub(crate) struct MetricsIngestCounters {
    samples_accepted: AtomicU64,
    series_accepted: AtomicU64,
    samples_rejected: AtomicU64,
    series_rejected: AtomicU64,
    series_rejected_cardinality_budget: AtomicU64,
}

impl MetricsIngestCounters {
    pub(crate) fn record(
        &self,
        accepted_samples: u64,
        accepted_series: u64,
        rejected_samples: u64,
        rejected_series: u64,
    ) {
        self.samples_accepted
            .fetch_add(accepted_samples, AtomicOrdering::Relaxed);
        self.series_accepted
            .fetch_add(accepted_series, AtomicOrdering::Relaxed);
        self.samples_rejected
            .fetch_add(rejected_samples, AtomicOrdering::Relaxed);
        self.series_rejected
            .fetch_add(rejected_series, AtomicOrdering::Relaxed);
    }

    pub(crate) fn record_cardinality_budget_rejections(&self, rejected_series: u64) {
        self.series_rejected_cardinality_budget
            .fetch_add(rejected_series, AtomicOrdering::Relaxed);
    }

    pub(crate) fn snapshot(&self) -> MetricsIngestStats {
        MetricsIngestStats {
            samples_accepted: self.samples_accepted.load(AtomicOrdering::Relaxed),
            series_accepted: self.series_accepted.load(AtomicOrdering::Relaxed),
            samples_rejected: self.samples_rejected.load(AtomicOrdering::Relaxed),
            series_rejected: self.series_rejected.load(AtomicOrdering::Relaxed),
            series_rejected_cardinality_budget: self
                .series_rejected_cardinality_budget
                .load(AtomicOrdering::Relaxed),
        }
    }
}

#[derive(Debug, Default)]
pub(crate) struct MetricsTenantActivityCounters {
    inner: Mutex<BTreeMap<(String, String, String), u64>>,
}

impl MetricsTenantActivityCounters {
    pub(crate) fn record(&self, tenant: &str, namespace: &str, operation: &str) {
        let mut inner = self
            .inner
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        let key = (
            tenant.to_string(),
            namespace.to_string(),
            operation.to_string(),
        );
        *inner.entry(key).or_insert(0) += 1;
    }

    pub(crate) fn snapshot(&self) -> Vec<MetricsTenantActivityStats> {
        let inner = self
            .inner
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        inner
            .iter()
            .map(
                |((tenant, namespace, operation), count)| MetricsTenantActivityStats {
                    tenant: tenant.clone(),
                    namespace: namespace.clone(),
                    operation: operation.clone(),
                    count: *count,
                },
            )
            .collect()
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct KvStats {
    pub puts: u64,
    pub gets: u64,
    pub deletes: u64,
    pub incrs: u64,
    pub cas_success: u64,
    pub cas_conflict: u64,
    pub watch_streams_active: u64,
    pub watch_events_emitted: u64,
    pub watch_drops: u64,
}

#[derive(Debug, Default)]
pub(crate) struct KvStatsCounters {
    puts: AtomicU64,
    gets: AtomicU64,
    deletes: AtomicU64,
    incrs: AtomicU64,
    cas_success: AtomicU64,
    cas_conflict: AtomicU64,
    watch_streams_active: AtomicU64,
    watch_events_emitted: AtomicU64,
    watch_drops: AtomicU64,
}

#[derive(Debug, Default)]
pub(crate) struct KvTagIndex {
    tag_to_entries: parking_lot::RwLock<HashMap<(String, String), HashMap<String, EntityId>>>,
    key_to_tags: parking_lot::RwLock<HashMap<(String, String), BTreeSet<String>>>,
}

impl KvTagIndex {
    pub(crate) fn clear(&self) {
        self.tag_to_entries.write().clear();
        self.key_to_tags.write().clear();
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.key_to_tags.read().is_empty() && self.tag_to_entries.read().is_empty()
    }

    /// Evict all resident tag entries for `collection` once the collection is
    /// backed on disk under bounded disk residency (`B-46`). Backed lookups
    /// (`try_tags_for_key`, `invalidate_tags`) consult persisted entity metadata
    /// directly so this resident cache must not retain unbounded keys.
    pub(crate) fn clear_collection(&self, collection: &str) {
        if self.is_empty() {
            return;
        }
        self.key_to_tags
            .write()
            .retain(|(col, _), _| col != collection);
        self.tag_to_entries
            .write()
            .retain(|(col, _), _| col != collection);
    }

    pub(crate) fn replace(&self, collection: &str, key: &str, id: EntityId, tags: &[String]) {
        let has_non_empty_tag = tags.iter().any(|tag| !tag.trim().is_empty());
        if !has_non_empty_tag && self.key_to_tags.read().is_empty() {
            return;
        }
        let entry_key = (collection.to_string(), key.to_string());
        let new_tags: BTreeSet<String> = if has_non_empty_tag {
            tags.iter()
                .map(|tag| tag.trim())
                .filter(|tag| !tag.is_empty())
                .map(ToOwned::to_owned)
                .collect()
        } else {
            BTreeSet::new()
        };

        let old_tags = {
            let mut key_to_tags = self.key_to_tags.write();
            if new_tags.is_empty() {
                key_to_tags.remove(&entry_key)
            } else {
                key_to_tags.insert(entry_key.clone(), new_tags.clone())
            }
        };

        if old_tags.is_none() && new_tags.is_empty() {
            return;
        }

        let mut tag_to_entries = self.tag_to_entries.write();
        if let Some(old_tags) = old_tags {
            for tag in old_tags {
                let scoped = (collection.to_string(), tag);
                let remove_scoped = if let Some(entries) = tag_to_entries.get_mut(&scoped) {
                    entries.remove(key);
                    entries.is_empty()
                } else {
                    false
                };
                if remove_scoped {
                    tag_to_entries.remove(&scoped);
                }
            }
        }

        for tag in new_tags {
            tag_to_entries
                .entry((collection.to_string(), tag))
                .or_default()
                .insert(key.to_string(), id);
        }
    }

    pub(crate) fn remove(&self, collection: &str, key: &str) {
        if self.key_to_tags.read().is_empty() {
            return;
        }
        let entry_key = (collection.to_string(), key.to_string());
        let old_tags = self.key_to_tags.write().remove(&entry_key);
        let Some(old_tags) = old_tags else {
            return;
        };

        let mut tag_to_entries = self.tag_to_entries.write();
        for tag in old_tags {
            let scoped = (collection.to_string(), tag);
            let remove_scoped = if let Some(entries) = tag_to_entries.get_mut(&scoped) {
                entries.remove(key);
                entries.is_empty()
            } else {
                false
            };
            if remove_scoped {
                tag_to_entries.remove(&scoped);
            }
        }
    }

    pub(crate) fn entries_for_tags(
        &self,
        collection: &str,
        tags: &[String],
    ) -> Vec<(String, EntityId)> {
        if tags.is_empty() {
            return Vec::new();
        }

        let tag_to_entries = self.tag_to_entries.read();
        let mut out: HashMap<String, EntityId> = HashMap::new();
        for tag in tags {
            let scoped = (collection.to_string(), tag.trim().to_string());
            if let Some(entries) = tag_to_entries.get(&scoped) {
                for (key, id) in entries {
                    out.entry(key.clone()).or_insert(*id);
                }
            }
        }
        out.into_iter().collect()
    }

    pub(crate) fn tags_for_key(&self, collection: &str, key: &str) -> Vec<String> {
        self.key_to_tags
            .read()
            .get(&(collection.to_string(), key.to_string()))
            .map(|tags| tags.iter().cloned().collect())
            .unwrap_or_default()
    }
}

impl KvStatsCounters {
    pub(crate) fn snapshot(&self) -> KvStats {
        KvStats {
            puts: self.puts.load(AtomicOrdering::Relaxed),
            gets: self.gets.load(AtomicOrdering::Relaxed),
            deletes: self.deletes.load(AtomicOrdering::Relaxed),
            incrs: self.incrs.load(AtomicOrdering::Relaxed),
            cas_success: self.cas_success.load(AtomicOrdering::Relaxed),
            cas_conflict: self.cas_conflict.load(AtomicOrdering::Relaxed),
            watch_streams_active: self.watch_streams_active.load(AtomicOrdering::Relaxed),
            watch_events_emitted: self.watch_events_emitted.load(AtomicOrdering::Relaxed),
            watch_drops: self.watch_drops.load(AtomicOrdering::Relaxed),
        }
    }

    pub(crate) fn incr_puts(&self) {
        self.puts.fetch_add(1, AtomicOrdering::Relaxed);
    }

    pub(crate) fn incr_gets(&self) {
        self.gets.fetch_add(1, AtomicOrdering::Relaxed);
    }

    pub(crate) fn incr_deletes(&self) {
        self.deletes.fetch_add(1, AtomicOrdering::Relaxed);
    }

    pub(crate) fn incr_incrs(&self) {
        self.incrs.fetch_add(1, AtomicOrdering::Relaxed);
    }

    pub(crate) fn incr_cas_success(&self) {
        self.cas_success.fetch_add(1, AtomicOrdering::Relaxed);
    }

    pub(crate) fn incr_cas_conflict(&self) {
        self.cas_conflict.fetch_add(1, AtomicOrdering::Relaxed);
    }

    pub(crate) fn incr_watch_streams_active(&self) {
        self.watch_streams_active
            .fetch_add(1, AtomicOrdering::Relaxed);
    }

    pub(crate) fn decr_watch_streams_active(&self) {
        self.watch_streams_active
            .fetch_sub(1, AtomicOrdering::Relaxed);
    }

    pub(crate) fn watch_streams_active(&self) -> u64 {
        self.watch_streams_active.load(AtomicOrdering::Relaxed)
    }

    pub(crate) fn incr_watch_events_emitted(&self) {
        self.watch_events_emitted
            .fetch_add(1, AtomicOrdering::Relaxed);
    }

    pub(crate) fn add_watch_drops(&self, count: u64) {
        self.watch_drops.fetch_add(count, AtomicOrdering::Relaxed);
    }
}

#[derive(Debug, Clone)]
pub struct RuntimeQueryResult {
    pub query: String,
    pub mode: QueryMode,
    pub statement: &'static str,
    pub engine: &'static str,
    pub result: UnifiedResult,
    pub affected_rows: u64,
    /// High-level statement type: "select", "insert", "update", "delete", "create", "drop", "alter"
    pub statement_type: &'static str,
    pub bookmark: Option<String>,
    pub notice: Option<String>,
}

impl RuntimeQueryResult {
    /// Pure materialized results can receive late read-budget admission.
    /// Command acknowledgements must preserve already committed side effects.
    pub(crate) fn is_materialized_read(&self) -> bool {
        self.statement_type == "select"
            && matches!(
                self.statement,
                "table" | "graph" | "join" | "path" | "vector" | "hybrid" | "select"
            )
    }

    /// Construct a result representing a DML operation (insert/update/delete).
    pub fn dml_result(
        query: String,
        affected: u64,
        statement_type: &'static str,
        engine: &'static str,
    ) -> Self {
        Self {
            query,
            mode: QueryMode::Sql,
            statement: statement_type,
            engine,
            result: UnifiedResult::empty(),
            affected_rows: affected,
            statement_type,
            bookmark: None,
            notice: None,
        }
    }

    /// Construct a result representing a DDL message (create/drop/alter).
    pub fn ok_message(query: String, message: &str, statement_type: &'static str) -> Self {
        let mut result = UnifiedResult::empty();
        let mut record = UnifiedRecord::new();
        record.set("message", Value::text(message.to_string()));
        result.push(record);
        result.columns = vec!["message".to_string()];

        Self {
            query,
            mode: QueryMode::Sql,
            statement: statement_type,
            engine: "runtime-ddl",
            result,
            affected_rows: 0,
            statement_type,
            bookmark: None,
            notice: None,
        }
    }

    /// Construct a multi-column record result for read-only meta commands
    /// (EXPLAIN ALTER, schema introspection, etc.). Each row is a Vec of
    /// (column_name, value) pairs in column order.
    pub fn ok_records(
        query: String,
        columns: Vec<String>,
        rows: Vec<Vec<(String, Value)>>,
        statement_type: &'static str,
    ) -> Self {
        let mut result = UnifiedResult::empty();
        for row in rows {
            let mut record = UnifiedRecord::new();
            for (k, v) in row {
                record.set(&k, v);
            }
            result.push(record);
        }
        result.columns = columns;

        Self {
            query,
            mode: QueryMode::Sql,
            statement: statement_type,
            engine: "runtime-meta",
            result,
            affected_rows: 0,
            statement_type,
            bookmark: None,
            notice: None,
        }
    }

    pub fn bookmark_token(&self) -> Option<&str> {
        self.bookmark.as_deref()
    }
}

/// Maximum allowed causal bookmark wait timeout in milliseconds (ADR 0089 Step 6).
pub const MAX_BOOKMARK_WAIT_TIMEOUT_MS: u64 = 30_000;

/// Maximum accepted byte length for `operation_id` request metadata.
pub const MAX_QUERY_OPERATION_ID_BYTES: usize = 256;

/// Maximum accepted byte length for `min_bookmark` request metadata.
pub const MAX_QUERY_MIN_BOOKMARK_BYTES: usize = 4_096;

/// Optional additive HTTP query response envelope metadata collected during
/// execution without altering [`RuntimeQueryResult`] struct literals across the
/// workspace (ADR 0089 Steps 3 & 6).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct QueryEnvelopeMetadata {
    pub range_trace: Option<crate::cluster::range_trace::QueryRangeTrace>,
    pub freshness: Option<crate::cluster::scatter_partial::PartialReadReport>,
}

impl QueryEnvelopeMetadata {
    pub fn is_empty(&self) -> bool {
        self.range_trace.is_none() && self.freshness.is_none()
    }
}

/// Optional additive per-request execution options propagated from HTTP
/// `/query` JSON bodies, headers, and query parameters (ADR 0089 Steps 3/4/6).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct QueryRequestOptions {
    pub operation_id: Option<String>,
    pub operation_created_at_ms: Option<u64>,
    pub allow_partial_regions: bool,
    pub range_trace: bool,
    pub min_bookmark: Option<String>,
    pub bookmark_wait_timeout_ms: Option<u64>,
    pub causal_fallback: Option<String>,
}

thread_local! {
    static CURRENT_QUERY_REQUEST_OPTIONS: std::cell::RefCell<Option<QueryRequestOptions>> =
        const { std::cell::RefCell::new(None) };
    static CURRENT_QUERY_ENVELOPE_METADATA: std::cell::RefCell<Option<QueryEnvelopeMetadata>> =
        const { std::cell::RefCell::new(None) };
}

/// Snapshot the active per-request [`QueryRequestOptions`] installed on the
/// current thread, if any.
pub fn current_query_request_options() -> Option<QueryRequestOptions> {
    CURRENT_QUERY_REQUEST_OPTIONS.with(|cell| cell.borrow().clone())
}

/// Record a physical [`QueryRangeTrace`] into the active query envelope scope.
/// Merges into any trace already recorded for the current request. No-op when
/// no [`QueryExecutionMetadataScope`] is installed on the current thread.
pub fn record_query_range_trace(trace: crate::cluster::range_trace::QueryRangeTrace) {
    CURRENT_QUERY_ENVELOPE_METADATA.with(|cell| {
        if let Some(metadata) = cell.borrow_mut().as_mut() {
            match &mut metadata.range_trace {
                Some(existing) => existing.merge(&trace),
                None => metadata.range_trace = Some(trace),
            }
        }
    });
}

/// Record a scatter [`PartialReadReport`] freshness report into the active
/// query envelope scope. No-op when no [`QueryExecutionMetadataScope`] is
/// installed on the current thread.
pub fn record_query_freshness(freshness: crate::cluster::scatter_partial::PartialReadReport) {
    CURRENT_QUERY_ENVELOPE_METADATA.with(|cell| {
        if let Some(metadata) = cell.borrow_mut().as_mut() {
            metadata.freshness = Some(freshness);
        }
    });
}

/// Panic-safe RAII scope that installs per-request [`QueryRequestOptions`] and
/// collects additive [`QueryEnvelopeMetadata`] on the current thread, restoring
/// any enclosing scope on drop (matching `SessionReadOnlyGuard`).
pub struct QueryExecutionMetadataScope {
    previous_options: Option<QueryRequestOptions>,
    previous_metadata: Option<QueryEnvelopeMetadata>,
    finished: bool,
}

impl QueryExecutionMetadataScope {
    /// Enter a scoped query execution context with `options` and an empty
    /// [`QueryEnvelopeMetadata`] collector.
    pub fn enter(options: QueryRequestOptions) -> Self {
        let previous_options =
            CURRENT_QUERY_REQUEST_OPTIONS.with(|cell| cell.borrow_mut().replace(options));
        let previous_metadata = CURRENT_QUERY_ENVELOPE_METADATA
            .with(|cell| cell.borrow_mut().replace(QueryEnvelopeMetadata::default()));
        Self {
            previous_options,
            previous_metadata,
            finished: false,
        }
    }

    /// Finish the scope cleanly, restoring the previous thread-local state and
    /// returning the collected [`QueryEnvelopeMetadata`].
    pub fn finish(mut self) -> QueryEnvelopeMetadata {
        self.finished = true;
        CURRENT_QUERY_REQUEST_OPTIONS
            .with(|cell| *cell.borrow_mut() = self.previous_options.take());
        let collected = CURRENT_QUERY_ENVELOPE_METADATA
            .with(|cell| std::mem::replace(&mut *cell.borrow_mut(), self.previous_metadata.take()));
        collected.unwrap_or_default()
    }
}

impl Drop for QueryExecutionMetadataScope {
    fn drop(&mut self) {
        if !self.finished {
            CURRENT_QUERY_REQUEST_OPTIONS
                .with(|cell| *cell.borrow_mut() = self.previous_options.take());
            CURRENT_QUERY_ENVELOPE_METADATA
                .with(|cell| *cell.borrow_mut() = self.previous_metadata.take());
        }
    }
}

#[derive(Debug, Clone)]
pub struct RuntimeQueryExplain {
    pub query: String,
    pub mode: QueryMode,
    pub statement: &'static str,
    pub is_universal: bool,
    pub plan_cost: crate::storage::query::planner::PlanCost,
    pub estimated_rows: f64,
    pub estimated_selectivity: f64,
    pub estimated_confidence: f64,
    pub passes_applied: Vec<String>,
    pub logical_plan: CanonicalLogicalPlan,
    /// Names of any CTEs declared by a leading `WITH` clause. Empty
    /// for non-CTE queries. The plan tree is built against the
    /// post-inlining body, so each CTE's body is reachable inside
    /// `logical_plan` as a regular `Subquery` (or, for bare refs, the
    /// inlined Table node verbatim). This list lets renderers prepend
    /// `CteScan` markers so operators see which CTEs were resolved.
    pub cte_materializations: Vec<String>,
}

impl RuntimeQueryExplain {
    /// Drop the estimates: they come from the number of stored rows. Answers
    /// show them as `null`.
    fn leave_out_estimates(&mut self) {
        fn of_node(node: &mut crate::storage::query::planner::CanonicalLogicalNode) {
            node.estimated_rows = f64::NAN;
            node.estimated_selectivity = f64::NAN;
            node.operator_cost = f64::NAN;
            node.details.retain(|name, _| !name.starts_with("chunks_"));
            node.children.iter_mut().for_each(of_node);
        }
        let cost = &mut self.plan_cost;
        for number in [
            &mut cost.cpu,
            &mut cost.io,
            &mut cost.network,
            &mut cost.memory,
            &mut cost.startup_cost,
            &mut cost.total,
            &mut self.estimated_rows,
            &mut self.estimated_selectivity,
        ] {
            *number = f64::NAN;
        }
        of_node(&mut self.logical_plan.root);
    }
}

#[derive(Debug, Clone)]
pub struct RuntimeIvfMatch {
    pub entity_id: u64,
    pub distance: f32,
    pub entity: Option<UnifiedEntity>,
}

#[derive(Debug, Clone)]
pub struct RuntimeIvfSearchResult {
    pub collection: String,
    pub k: usize,
    pub n_lists: usize,
    pub n_probes: usize,
    pub stats: IvfStats,
    pub matches: Vec<RuntimeIvfMatch>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RuntimeGraphDirection {
    Outgoing,
    Incoming,
    Both,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RuntimeGraphTraversalStrategy {
    Bfs,
    Dfs,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RuntimeGraphPathAlgorithm {
    Bfs,
    Dijkstra,
    AStar,
    BellmanFord,
}

#[derive(Debug, Clone)]
pub struct RuntimeGraphNode {
    pub id: String,
    pub label: String,
    pub node_type: String,
    pub out_edge_count: u32,
    pub in_edge_count: u32,
}

#[derive(Debug, Clone)]
pub struct RuntimeGraphEdge {
    pub source: String,
    pub target: String,
    pub edge_type: String,
    pub weight: f32,
}

#[derive(Debug, Clone)]
pub struct RuntimeGraphVisit {
    pub depth: usize,
    pub node: RuntimeGraphNode,
}

#[derive(Debug, Clone)]
pub struct RuntimeGraphNeighborhoodResult {
    pub source: String,
    pub direction: RuntimeGraphDirection,
    pub max_depth: usize,
    pub nodes: Vec<RuntimeGraphVisit>,
    pub edges: Vec<RuntimeGraphEdge>,
}

#[derive(Debug, Clone)]
pub struct RuntimeGraphTraversalResult {
    pub source: String,
    pub direction: RuntimeGraphDirection,
    pub strategy: RuntimeGraphTraversalStrategy,
    pub max_depth: usize,
    pub visits: Vec<RuntimeGraphVisit>,
    pub edges: Vec<RuntimeGraphEdge>,
}

#[derive(Debug, Clone)]
pub struct RuntimeGraphPath {
    pub hop_count: usize,
    pub total_weight: f64,
    pub nodes: Vec<RuntimeGraphNode>,
    pub edges: Vec<RuntimeGraphEdge>,
}

#[derive(Debug, Clone)]
pub struct RuntimeGraphPathResult {
    pub source: String,
    pub target: String,
    pub direction: RuntimeGraphDirection,
    pub algorithm: RuntimeGraphPathAlgorithm,
    pub nodes_visited: usize,
    pub negative_cycle_detected: Option<bool>,
    pub path: Option<RuntimeGraphPath>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RuntimeGraphComponentsMode {
    Connected,
    Weak,
    Strong,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RuntimeGraphCentralityAlgorithm {
    Degree,
    Closeness,
    Betweenness,
    Eigenvector,
    PageRank,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RuntimeGraphCommunityAlgorithm {
    LabelPropagation,
    Louvain,
}

#[derive(Debug, Clone)]
pub struct RuntimeGraphComponent {
    pub id: String,
    pub size: usize,
    pub nodes: Vec<String>,
}

#[derive(Debug, Clone)]
pub struct RuntimeGraphComponentsResult {
    pub mode: RuntimeGraphComponentsMode,
    pub count: usize,
    pub components: Vec<RuntimeGraphComponent>,
}

#[derive(Debug, Clone)]
pub struct RuntimeGraphCentralityScore {
    pub node: RuntimeGraphNode,
    pub score: f64,
}

#[derive(Debug, Clone)]
pub struct RuntimeGraphDegreeScore {
    pub node: RuntimeGraphNode,
    pub in_degree: usize,
    pub out_degree: usize,
    pub total_degree: usize,
}

#[derive(Debug, Clone)]
pub struct RuntimeGraphCentralityResult {
    pub algorithm: RuntimeGraphCentralityAlgorithm,
    pub normalized: Option<bool>,
    pub iterations: Option<usize>,
    pub converged: Option<bool>,
    pub scores: Vec<RuntimeGraphCentralityScore>,
    pub degree_scores: Vec<RuntimeGraphDegreeScore>,
}

#[derive(Debug, Clone)]
pub struct RuntimeGraphCommunity {
    pub id: String,
    pub size: usize,
    pub nodes: Vec<String>,
}

#[derive(Debug, Clone)]
pub struct RuntimeGraphCommunityResult {
    pub algorithm: RuntimeGraphCommunityAlgorithm,
    pub count: usize,
    pub iterations: Option<usize>,
    pub converged: Option<bool>,
    pub modularity: Option<f64>,
    pub passes: Option<usize>,
    pub communities: Vec<RuntimeGraphCommunity>,
}

#[derive(Debug, Clone)]
pub struct RuntimeGraphClusteringResult {
    pub global: f64,
    pub local: Vec<RuntimeGraphCentralityScore>,
    pub triangle_count: Option<usize>,
}

#[derive(Debug, Clone)]
pub struct RuntimeGraphHitsResult {
    pub iterations: usize,
    pub converged: bool,
    pub hubs: Vec<RuntimeGraphCentralityScore>,
    pub authorities: Vec<RuntimeGraphCentralityScore>,
}

#[derive(Debug, Clone)]
pub struct RuntimeGraphCyclesResult {
    pub limit_reached: bool,
    pub cycles: Vec<RuntimeGraphPath>,
}

#[derive(Debug, Clone)]
pub struct RuntimeGraphTopologicalSortResult {
    pub acyclic: bool,
    pub ordered_nodes: Vec<RuntimeGraphNode>,
}

#[derive(Debug, Clone)]
pub struct RuntimeGraphPropertiesResult {
    pub node_count: usize,
    pub edge_count: usize,
    pub self_loop_count: usize,
    pub negative_edge_count: usize,
    pub connected_component_count: usize,
    pub weak_component_count: usize,
    pub strong_component_count: usize,
    pub is_empty: bool,
    pub is_connected: bool,
    pub is_weakly_connected: bool,
    pub is_strongly_connected: bool,
    pub is_complete: bool,
    pub is_complete_directed: bool,
    pub is_cyclic: bool,
    pub is_circular: bool,
    pub is_acyclic: bool,
    pub is_tree: bool,
    pub density: f64,
    pub density_directed: f64,
}

// ============================================================================
// Context Search types
// ============================================================================

#[derive(Debug, Clone, Default)]
pub struct ContextSearchResult {
    pub query: String,
    pub tables: Vec<ContextEntity>,
    pub graph: ContextGraphResult,
    pub vectors: Vec<ContextEntity>,
    pub documents: Vec<ContextEntity>,
    pub key_values: Vec<ContextEntity>,
    pub connections: Vec<ContextConnection>,
    pub summary: ContextSummary,
}

#[derive(Debug, Clone)]
pub struct ContextEntity {
    pub entity: UnifiedEntity,
    pub score: f32,
    pub discovery: DiscoveryMethod,
    pub collection: String,
}

#[derive(Debug, Clone)]
pub enum DiscoveryMethod {
    Indexed {
        field: String,
    },
    GlobalScan,
    CrossReference {
        source_id: u64,
        ref_type: String,
    },
    GraphTraversal {
        source_id: u64,
        edge_type: String,
        depth: usize,
    },
    VectorQuery {
        similarity: f32,
    },
}

#[derive(Debug, Clone, Default)]
pub struct ContextGraphResult {
    pub nodes: Vec<ContextEntity>,
    pub edges: Vec<ContextEntity>,
}

#[derive(Debug, Clone)]
pub struct ContextConnection {
    pub from_id: u64,
    pub to_id: u64,
    pub connection_type: ContextConnectionType,
    pub weight: f32,
}

#[derive(Debug, Clone)]
pub enum ContextConnectionType {
    CrossRef(String),
    GraphEdge(String),
    VectorSimilarity(f32),
}

#[derive(Debug, Clone, Default)]
pub struct ContextSummary {
    pub total_entities: usize,
    pub direct_matches: usize,
    pub expanded_via_graph: usize,
    pub expanded_via_cross_refs: usize,
    pub expanded_via_vector_query: usize,
    pub collections_searched: usize,
    pub execution_time_us: u64,
    pub tiers_used: Vec<String>,
    pub entities_reindexed: usize,
}

struct PoolState {
    next_id: u64,
    active: usize,
    pooled_active: usize,
    idle: Vec<u64>,
    total_checkouts: u64,
}

impl Default for PoolState {
    fn default() -> Self {
        Self {
            next_id: 1,
            active: 0,
            pooled_active: 0,
            idle: Vec::new(),
            total_checkouts: 0,
        }
    }
}

#[derive(Debug, Clone)]
struct RuntimeResultCacheEntry {
    result: RuntimeQueryResult,
    cached_at: std::time::Instant,
    scopes: HashSet<String>,
    range: Option<crate::storage::unified::store::ResultCacheRange>,
    data_epoch: u64,
    // Large results need a valid memory hit before background persistence.
    // Keep the marker on the entry so replacement or eviction resets it.
    l2_ready: std::sync::OnceLock<()>,
}

/// Stable metric names for the query/graph-analytics result cache
/// (issue #802). Exposed under the `red.metrics` surface as
/// `reddb_result_cache_{hit,miss,evict}_total` and readable in-process
/// via `RedDBRuntime::result_cache_metrics`.
pub const METRIC_RESULT_CACHE_HIT_TOTAL: &str = "result_cache_hit_total";
pub const METRIC_RESULT_CACHE_MISS_TOTAL: &str = "result_cache_miss_total";
pub const METRIC_RESULT_CACHE_EVICT_TOTAL: &str = "result_cache_evict_total";
pub(crate) const ASK_ANSWER_CACHE_NAMESPACE: &str = "runtime.ask_answer_cache";
const RMW_LOCK_SHARDS: usize = 64;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum RmwKey {
    Row { collection: Arc<str>, id: u64 },
    Named { collection: Arc<str>, key: String },
}

type RmwLockShard = parking_lot::Mutex<HashMap<RmwKey, std::sync::Weak<RmwRowLock>>>;

struct RmwLockTable {
    shards: Vec<Arc<RmwLockShard>>,
    /// Per-collection shared/exclusive lock: row-level locks acquire
    /// `read_recursive` (never blocking each other), while uncaptured bulk
    /// table deletes (`> 256` rows) acquire `write` in O(1) without allocating
    /// tens of thousands of per-row lock entries.
    table_locks: parking_lot::RwLock<HashMap<Arc<str>, Arc<parking_lot::RwLock<()>>>>,
    /// Per-collection update gate ordered strictly BEFORE `table_locks`/`lock_row`:
    /// single-PK autocommit `UPDATE`s acquire `read_arc` (running in parallel and
    /// coalescing `fdatasync` across distinct PKs while per-row `lock_row` serializes
    /// same-row RMW), whereas multi-row / scan / unique-column / `CLAIM` updates
    /// acquire `write_arc` exclusively.
    update_table_locks: parking_lot::RwLock<HashMap<Arc<str>, Arc<parking_lot::RwLock<()>>>>,
}

struct RmwRowLock {
    table_lock: Arc<parking_lot::RwLock<()>>,
    mutex: Arc<parking_lot::Mutex<()>>,
    counter_waiters: std::sync::OnceLock<Box<kv_counter_queue::Waiters>>,
    shard: std::sync::Weak<RmwLockShard>,
    key: RmwKey,
}

struct RmwRowLockGuard<'a> {
    // Drop row mutex before releasing the shared table read guard.
    _guard: parking_lot::MutexGuard<'a, ()>,
    _table_guard: parking_lot::RwLockReadGuard<'a, ()>,
}

struct OwnedRmwRowLockGuard {
    // Unlock row mutex before releasing the table read guard and weak shard entry.
    _guard: parking_lot::ArcMutexGuard<parking_lot::RawMutex, ()>,
    _table_guard: parking_lot::ArcRwLockReadGuard<parking_lot::RawRwLock, ()>,
    _owner: Arc<RmwRowLock>,
}

pub(super) struct OwnedRmwTableWriteGuard {
    _guard: parking_lot::ArcRwLockWriteGuard<parking_lot::RawRwLock, ()>,
}

pub(super) enum OwnedRmwUpdateTableGuard {
    Shared(parking_lot::ArcRwLockReadGuard<parking_lot::RawRwLock, ()>),
    Exclusive(parking_lot::ArcRwLockWriteGuard<parking_lot::RawRwLock, ()>),
}

impl RmwRowLock {
    fn lock(&self) -> RmwRowLockGuard<'_> {
        let table_guard = self.table_lock.read_recursive();
        let guard = self.mutex.lock();
        RmwRowLockGuard {
            _guard: guard,
            _table_guard: table_guard,
        }
    }

    fn try_lock(&self) -> Option<RmwRowLockGuard<'_>> {
        let table_guard = self.table_lock.try_read_recursive()?;
        let guard = self.mutex.try_lock()?;
        Some(RmwRowLockGuard {
            _guard: guard,
            _table_guard: table_guard,
        })
    }

    fn lock_owned(self: Arc<Self>) -> OwnedRmwRowLockGuard {
        let table_guard = self.table_lock.read_arc_recursive();
        let guard = self.mutex.lock_arc();
        OwnedRmwRowLockGuard {
            _guard: guard,
            _table_guard: table_guard,
            _owner: self,
        }
    }
}

impl Drop for RmwRowLock {
    fn drop(&mut self) {
        let Some(shard) = self.shard.upgrade() else {
            return;
        };
        let mut shard = shard.lock();
        // A new owner may already have replaced an expired weak entry while
        // this destructor was waiting for the shard. Preserve that new lock.
        if shard
            .get(&self.key)
            .is_some_and(|entry| std::ptr::eq(entry.as_ptr(), self))
        {
            shard.remove(&self.key);
        }
    }
}

impl RmwLockTable {
    fn row_key(logical_id: crate::storage::EntityId) -> String {
        format!("row:{}", logical_id.raw())
    }

    fn new() -> Self {
        let shards = (0..RMW_LOCK_SHARDS)
            .map(|_| Arc::new(parking_lot::Mutex::new(HashMap::new())))
            .collect();
        Self {
            shards,
            table_locks: parking_lot::RwLock::new(HashMap::new()),
            update_table_locks: parking_lot::RwLock::new(HashMap::new()),
        }
    }

    fn table_entry(&self, collection: &str) -> (Arc<str>, Arc<parking_lot::RwLock<()>>) {
        if let Some((col, lock)) = self.table_locks.read().get_key_value(collection) {
            return (Arc::clone(col), Arc::clone(lock));
        }
        let mut tables = self.table_locks.write();
        if let Some((col, lock)) = tables.get_key_value(collection) {
            return (Arc::clone(col), Arc::clone(lock));
        }
        let col: Arc<str> = Arc::from(collection);
        let lock = Arc::new(parking_lot::RwLock::new(()));
        tables.insert(Arc::clone(&col), Arc::clone(&lock));
        (col, lock)
    }

    fn lock_table_exclusive(&self, collection: &str) -> OwnedRmwTableWriteGuard {
        let (_, lock) = self.table_entry(collection);
        OwnedRmwTableWriteGuard {
            _guard: lock.write_arc(),
        }
    }

    fn update_table_lock(&self, collection: &str) -> Arc<parking_lot::RwLock<()>> {
        if let Some(lock) = self.update_table_locks.read().get(collection) {
            return Arc::clone(lock);
        }
        let mut tables = self.update_table_locks.write();
        if let Some(lock) = tables.get(collection) {
            return Arc::clone(lock);
        }
        let lock = Arc::new(parking_lot::RwLock::new(()));
        tables.insert(Arc::from(collection), Arc::clone(&lock));
        lock
    }

    fn lock_update_table_shared(&self, collection: &str) -> OwnedRmwUpdateTableGuard {
        OwnedRmwUpdateTableGuard::Shared(self.update_table_lock(collection).read_arc())
    }

    fn lock_update_table_exclusive(&self, collection: &str) -> OwnedRmwUpdateTableGuard {
        OwnedRmwUpdateTableGuard::Exclusive(self.update_table_lock(collection).write_arc())
    }

    fn lock_with_key(
        &self,
        map_key: RmwKey,
        table_lock: Arc<parking_lot::RwLock<()>>,
    ) -> Arc<RmwRowLock> {
        use std::hash::{Hash, Hasher};
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        map_key.hash(&mut hasher);
        let shard_idx = (hasher.finish() as usize) % self.shards.len();
        let mut shard = self.shards[shard_idx].lock();
        if let Some(lock) = shard.get(&map_key).and_then(std::sync::Weak::upgrade) {
            return lock;
        }
        let lock = Arc::new(RmwRowLock {
            table_lock,
            mutex: Arc::new(parking_lot::Mutex::new(())),
            counter_waiters: Default::default(),
            shard: Arc::downgrade(&self.shards[shard_idx]),
            key: map_key.clone(),
        });
        shard.insert(map_key, Arc::downgrade(&lock));
        lock
    }

    fn lock_row(&self, collection: &str, logical_id: crate::storage::EntityId) -> Arc<RmwRowLock> {
        let (col, table_lock) = self.table_entry(collection);
        self.lock_with_key(
            RmwKey::Row {
                collection: col,
                id: logical_id.raw(),
            },
            table_lock,
        )
    }

    /// Take the locks of several keys. All writers of more than one key or row
    /// take them in the order of these names, so none waits for the other.
    fn lock_all<'k>(
        &self,
        collection: &str,
        keys: impl Iterator<Item = &'k str>,
    ) -> Vec<OwnedRmwRowLockGuard> {
        // `lock_for` gives "row:7" and "row:07" the same lock.
        let mut names: Vec<std::borrow::Cow<'k, str>> = keys
            .map(|key| match key.strip_prefix("row:").map(str::parse) {
                Some(Ok(id)) => Self::row_key(crate::storage::EntityId::new(id)).into(),
                _ => key.into(),
            })
            .collect();
        names.sort_unstable();
        names.dedup();
        names
            .iter()
            .map(|name| self.lock_for(collection, name).lock_owned())
            .collect()
    }

    fn lock_for(&self, collection: &str, key: &str) -> Arc<RmwRowLock> {
        if let Some(rest) = key.strip_prefix("row:") {
            if let Ok(id) = rest.parse::<u64>() {
                return self.lock_row(collection, crate::storage::EntityId::new(id));
            }
        }
        let (col, table_lock) = self.table_entry(collection);
        self.lock_with_key(
            RmwKey::Named {
                collection: col,
                key: key.to_string(),
            },
            table_lock,
        )
    }
}

#[derive(Debug, Default)]
pub(crate) struct CheckpointProjectionStats {
    last_materialized_lsn: std::sync::atomic::AtomicU64,
    checkpoints_completed: std::sync::atomic::AtomicU64,
    last_checkpoint_duration_ms: std::sync::atomic::AtomicU64,
}

impl CheckpointProjectionStats {
    pub(crate) fn record_checkpoint(&self, lsn: u64, duration_ms: u64) {
        use std::sync::atomic::Ordering;

        self.last_materialized_lsn.store(lsn, Ordering::Relaxed);
        self.last_checkpoint_duration_ms
            .store(duration_ms, Ordering::Relaxed);
        self.checkpoints_completed.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn snapshot(&self, current_lsn: u64) -> CheckpointProjectionStatsSnapshot {
        use std::sync::atomic::Ordering;

        let last_materialized_lsn = self.last_materialized_lsn.load(Ordering::Relaxed);
        CheckpointProjectionStatsSnapshot {
            current_lsn,
            last_materialized_lsn,
            projection_lag: current_lsn.saturating_sub(last_materialized_lsn),
            checkpoints_completed: self.checkpoints_completed.load(Ordering::Relaxed),
            last_checkpoint_duration_ms: self.last_checkpoint_duration_ms.load(Ordering::Relaxed),
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct CheckpointProjectionStatsSnapshot {
    pub(crate) current_lsn: u64,
    pub(crate) last_materialized_lsn: u64,
    pub(crate) projection_lag: u64,
    pub(crate) checkpoints_completed: u64,
    pub(crate) last_checkpoint_duration_ms: u64,
}

#[derive(Debug, Clone)]
pub(crate) struct ScrubStatsSnapshot {
    pub(crate) last_run_unix_ms: u64,
    pub(crate) last_findings_count: u64,
    pub(crate) background_status: String,
    pub(crate) background_verified_objects: u64,
    pub(crate) background_total_objects: u64,
    pub(crate) verified: reddb_file::StorageScrubVerifiedCounters,
}

#[derive(Debug, Clone)]
pub(crate) struct ScrubRuntimeState {
    pub(crate) last_run_unix_ms: u64,
    pub(crate) last_findings_count: u64,
    pub(crate) background_cursor: usize,
    pub(crate) background_status: String,
    pub(crate) background_verified_objects: u64,
    pub(crate) background_total_objects: u64,
    pub(crate) verified: reddb_file::StorageScrubVerifiedCounters,
}

impl Default for ScrubRuntimeState {
    fn default() -> Self {
        Self {
            last_run_unix_ms: 0,
            last_findings_count: 0,
            background_cursor: 0,
            background_status: "idle".to_string(),
            background_verified_objects: 0,
            background_total_objects: 0,
            verified: reddb_file::StorageScrubVerifiedCounters::default(),
        }
    }
}

impl ScrubRuntimeState {
    pub(crate) fn snapshot(&self) -> ScrubStatsSnapshot {
        ScrubStatsSnapshot {
            last_run_unix_ms: self.last_run_unix_ms,
            last_findings_count: self.last_findings_count,
            background_status: self.background_status.clone(),
            background_verified_objects: self.background_verified_objects,
            background_total_objects: self.background_total_objects,
            verified: self.verified.clone(),
        }
    }
}

struct RuntimeInner {
    #[cfg(test)]
    short_ways: impl_fast_path::ShortWays,
    legacy_uuid_conflicts: std::sync::OnceLock<std::collections::BTreeMap<String, String>>,
    functions: parking_lot::RwLock<function_catalog::FunctionCatalog>,
    db: crate::replication::swap_db::SwapDb<RedDB>,
    layout: PhysicalLayout,
    embedded_single_file: bool,
    /// The one memory budget this process runs under (ADR 0073 §1),
    /// resolved once at boot and immutable for the process lifetime.
    pub(crate) memory_budget: crate::storage::memory_budget::MemoryBudget,
    /// Boot-resolved host/container CPU, RAM, and storage envelope.
    pub(crate) hardware_envelope: crate::utils::HardwareEnvelope,
    /// Hardware-derived concurrency, WAL, replication, and maintenance plan.
    pub(crate) auto_tuning_plan: crate::utils::AutoTuningPlan,
    /// Live neighbor-aware runtime hardware governor (`HardwareEnvelope` v2).
    pub(crate) hardware_governor: Arc<crate::utils::HardwareGovernor>,
    /// The one shared accounting pool (ADR 0073 §2): each big consumer's share
    /// of the budget above, and the live usage they report into it.
    pub(crate) memory_accounting: Arc<crate::storage::memory_pools::MemoryAccounting>,
    memory_reservations: parking_lot::Mutex<memory_admission::MemoryReservations>,
    pub(crate) memory_line: memory_line::MemoryLine,
    memory_count: memory_accounting::LastCount,
    probe_answers: probe_answers::ProbeAnswers,
    room_on_disk: room_on_disk::RoomOnDisk,
    last_accounting_fingerprint: AtomicU64,
    accounting_has_pending_reservations: std::sync::atomic::AtomicBool,
    mvcc_maintenance: parking_lot::Mutex<mvcc_maintenance::MvccMaintenance>,
    indices: IndexCatalog,
    pool_config: ConnectionPoolConfig,
    pool: Mutex<PoolState>,
    /// One execution budget for every network transport attached to this
    /// runtime. HTTP, gRPC, RedWire and PG-wire must acquire from the same
    /// object before entering synchronous engine work; embedded calls remain
    /// direct and synchronous.
    execution_admission:
        parking_lot::RwLock<crate::transport::execution_admission::ExecutionAdmission>,
    /// Shared execution watchdog (staging incident 2026-11-17): an execution
    /// that outlives its handler deadline degrades readiness on every
    /// transport, not only HTTP. RedWire arms tickets against the same
    /// aggregate so Kubernetes probes observe a wedged wire worker too.
    pub(crate) execution_watchdog: crate::runtime::execution_watchdog::ExecutionWatchdog,
    execution_queue_timeout_ms: AtomicU64,
    started_at_unix_ms: u128,
    probabilistic: probabilistic_store::ProbabilisticStore,
    index_store: index_store::IndexStore,
    cdc: crate::replication::cdc::CdcBuffer,
    pub(crate) checkpoint_projection_stats: CheckpointProjectionStats,
    pub(crate) scrub_state: parking_lot::Mutex<ScrubRuntimeState>,
    pub(crate) checkpoint_columnar_emission_budget_chunks: usize,
    pub(crate) columnar_projection_size_floor_rows: usize,
    sealed_series: parking_lot::RwLock<HashMap<String, sealed_timeseries::CachedSealedSeries>>,
    backup_scheduler: crate::replication::scheduler::BackupScheduler,
    query_cache: parking_lot::RwLock<crate::storage::query::planner::cache::PlanCache>,
    fast_point_lookup_cache:
        parking_lot::RwLock<HashMap<String, impl_fast_path::FastPointLookupCacheEntry>>,
    fast_range_limit_cache:
        parking_lot::RwLock<HashMap<String, impl_fast_path::FastRangeLimitCacheEntry>>,
    fast_param_insert_cache:
        parking_lot::RwLock<HashMap<String, impl_fast_path::FastParamInsertCacheEntry>>,
    fast_param_update_cache:
        parking_lot::RwLock<HashMap<String, impl_fast_path::FastParamUpdateCacheEntry>>,
    /// Monotonic runtime instance ID for ABA-free thread-local fast-path plan caches (`M-14`).
    runtime_cache_id: u64,
    result_blob_cache: crate::storage::cache::BlobCache,
    result_cache_format_lock: parking_lot::Mutex<()>,
    // Serializes L2 promotion with result publication and invalidation,
    // without blocking readers of the in-memory result.
    result_blob_promotion: parking_lot::Mutex<()>,
    result_blob_entries: parking_lot::RwLock<(
        HashMap<String, RuntimeResultCacheEntry>,
        std::collections::VecDeque<String>,
        // L2 may contain entries whose dependencies are not in the map.
        bool,
        // Detect writes or invalidations while decoding an L2 hit.
        u64,
        // Results kept in memory while their tables are changing.
        HashSet<String>,
        Option<std::time::Instant>,
        // Last data epoch whose table invalidation has been processed.
        u64,
    )>,
    ask_threads: ask_threads::AskThreads,
    ask_answer_cache_entries:
        parking_lot::RwLock<(HashSet<String>, std::collections::VecDeque<String>)>,
    /// Result-cache observability counters (issue #802). Process-cumulative
    /// hit/miss/eviction tallies surfaced under `red.metrics`.
    result_cache_hits: std::sync::atomic::AtomicU64,
    result_cache_misses: std::sync::atomic::AtomicU64,
    result_cache_evictions: std::sync::atomic::AtomicU64,
    /// Lock-free monotonic invalidation revision (incremented on every table
    /// write/invalidation even when the cache is empty so concurrent readers
    /// never publish stale entries without writers taking cache/store locks).
    result_cache_revision: std::sync::atomic::AtomicU64,
    /// Lock-free fast-path flag indicating whether any L1/L2 result-cache or
    /// ask-cache entry (or untracked L2 namespace) may exist. When `false`,
    /// write invalidations return in one atomic operation with zero locks.
    result_cache_populated: std::sync::atomic::AtomicBool,
    ask_daily_spend:
        parking_lot::RwLock<HashMap<String, crate::runtime::ai::cost_guard::DailyState>>,
    /// Process-local queue message locks used to emulate `SKIP LOCKED`-style
    /// claim semantics for concurrent queue consumers inside this runtime.
    queue_message_locks: parking_lot::RwLock<HashMap<String, Arc<parking_lot::Mutex<()>>>>,
    /// Process-local read-modify-write locks. The table is sharded by
    /// `(collection, key)` and each entry has its own mutex, so unrelated keys
    /// in the same collection do not serialize behind one global lock.
    rmw_locks: RmwLockTable,
    row_reservations: row_reservation::RowReservations,
    planner_dirty_tables: parking_lot::RwLock<HashSet<String>>,
    ec_registry: Arc<crate::ec::config::EcRegistry>,
    ec_pending_sizes: parking_lot::Mutex<HashMap<String, impl_ec::PendingSizes>>,
    config_registry: Arc<crate::auth::registry::ConfigRegistry>,
    ec_worker: crate::ec::worker::EcWorker,
    /// Optional AuthStore — injected by server boot when auth is
    /// enabled. Required for `Value::Secret` auto-encrypt/decrypt
    /// because the AES key lives in the vault KV under the
    /// `red.secret.aes_key` entry.
    auth_store: parking_lot::RwLock<Option<Arc<crate::auth::store::AuthStore>>>,
    /// Lock-free flag indicating whether `auth_store` is `Some(...)` so
    /// `--no-auth` hot paths skip `auth_store.read()` completely (`M-14`).
    auth_store_present: std::sync::atomic::AtomicBool,
    /// Optional OAuth/OIDC JWT validator. Wired by server boot when
    /// the operator configures issuer + JWKS via env / CLI. HTTP and
    /// wire transports read this on every bearer-token request and,
    /// when the token decodes as a JWT, validate it against the
    /// configured issuer + audience + signature before falling back to
    /// the local AuthStore lookup.
    oauth_validator: parking_lot::RwLock<Option<Arc<crate::auth::oauth::OAuthValidator>>>,
    /// Browser credential layer — the hybrid-token authority (issue
    /// #936, PRD #930). When wired (an operator opts the browser
    /// endpoint in), the RedWire WS handshake accepts the short-lived
    /// access JWT it mints, and the `/auth/browser/*` HTTP endpoints
    /// issue/rotate the access+refresh pair. `None` leaves the browser
    /// flow inert — default-deny, matching the WS endpoint itself.
    #[cfg(not(target_family = "wasm"))]
    browser_token_authority:
        parking_lot::RwLock<Option<Arc<crate::auth::browser_token::BrowserTokenAuthority>>>,
    /// View registry (Phase 2.1 PG parity).
    ///
    /// Holds the parsed `SELECT` body for every view created via
    /// `CREATE [MATERIALIZED] VIEW`. Queries that reference a view name
    /// substitute the stored `QueryExpr` at execution time. Materialized
    /// views additionally back onto the shared `MaterializedViewCache`
    /// (see `RuntimeInner::materialized_views`).
    ///
    /// This is in-memory only in Phase 2.1 — view definitions do not
    /// survive a restart. Persistence is a Phase 3 follow-up.
    views: lock_order::SharedViews,
    materialized_views: parking_lot::RwLock<crate::storage::cache::result::MaterializedViewCache>,
    /// Views whose collection may have the contract of a table by mistake, and
    /// whose rows nobody has looked at yet.
    altered_views: parking_lot::Mutex<HashSet<String>>,
    /// Per-collection retention sweeper state (issue #584 slice 12).
    /// Tracks `last_sweep_at_ms`, row/segment retirement totals, and
    /// the latest pending-rows estimate that feeds `red.retention`.
    /// In-memory only; resets across restart.
    pub(crate) retention_sweeper:
        parking_lot::RwLock<crate::runtime::retention_sweeper::RetentionSweeperState>,
    /// Per-connection transaction contexts, local tenant overrides, and the
    /// shared MVCC snapshot manager behind the Transaction State interface.
    transaction_state: crate::runtime::transaction_state::TransactionState,
    /// Intent-lock hierarchy (IS/IX/S/X) used to break the implicit
    /// global-write serialisation in write paths. Populated at boot
    /// with `concurrency.locking.deadlock_timeout_ms` from the matrix
    /// and wired through DML/DDL dispatch in later P1 tasks.
    /// Dormant until P1.T3 flips the read path to `(Global,IS) →
    /// (Collection,IS)` and P1.T4/T5 pick up writes/DDL.
    lock_manager: Arc<crate::runtime::lock_manager::LockManager>,
    /// Perf-parity env-var overrides (`REDDB_<UP_DOTTED_KEY>`).
    /// Populated once at boot, read by every config getter; takes
    /// precedence over the persisted red.config value so operators
    /// can hot-fix a bad config by restarting with a different env
    /// var set. Keys are restricted to those declared in the matrix.
    env_config_overrides: HashMap<String, String>,
    /// Row-level security policies (Phase 2.5 PG parity).
    ///
    /// Keyed by `(table_name, policy_name)`; the set of tables with RLS
    /// enforcement toggled on lives in `rls_enabled_tables`. Filter
    /// enforcement hooks into the read path via `collect_rls_filters()`
    /// — see `runtime::impl_core`.
    rls_policies:
        parking_lot::RwLock<HashMap<(String, String), Arc<reddb_rql::ast::CreatePolicyQuery>>>,
    rls_enabled_tables: parking_lot::RwLock<HashSet<String>>,
    /// Lock-free count of `rls_enabled_tables` so hot read/write paths skip
    /// `rls_enabled_tables.read()` completely when no table uses RLS (`M-14`).
    rls_enabled_count: std::sync::atomic::AtomicUsize,
    /// Set when a policy with a subquery is loaded, and never cleared. While it
    /// is unset, no path looks for subqueries in policies.
    rls_subquery_policies: std::sync::atomic::AtomicBool,
    // A dropped or not-yet-restored application policy must not grant tenant-wide access.
    rls_requires_policy: parking_lot::RwLock<HashSet<String>>,
    /// Dynamic PII column masking registry (`MASKED WITH`), keyed by canonical table name.
    masked_tables:
        parking_lot::RwLock<HashMap<String, Arc<crate::runtime::masking::TableMaskingPlan>>>,
    /// Lock-free count of `masked_tables` so unmasked runtimes pay 1 relaxed atomic load (~0.5ns).
    masked_tables_count: std::sync::atomic::AtomicUsize,
    /// Foreign Data Wrapper registry (Phase 3.2 PG parity).
    ///
    /// Maps server names → wrapper instances and foreign-table names →
    /// definitions. Queries referencing a registered foreign table are
    /// re-routed to `ForeignTableRegistry::scan` by the read-path
    /// rewriter; reads against unknown names fall through to the native
    /// collection lookup.
    foreign_tables: Arc<crate::storage::fdw::ForeignTableRegistry>,
    /// Per-connection list of tuples marked for deletion by the current
    /// transaction (Phase 2.3.2b MVCC tombstones + 2.3.2e savepoints).
    /// Each entry is `(collection, entity_id, stamper_xid, previous_xmax,
    /// branch_epoch, replaced)` — the xid that stamped xmax on the tuple plus
    /// the value it replaced. For a plain transaction the
    /// stamper equals `ctx.xid`; with savepoints the stamper equals
    /// the innermost open sub-xid so ROLLBACK TO SAVEPOINT can revive
    /// only the matching subset. COMMIT drains the whole conn list
    /// and keeps the committed tombstones; ROLLBACK (whole-tx) revives them all;
    /// ROLLBACK TO SAVEPOINT revives those with `stamper_xid >=
    /// savepoint_xid`. Autocommit DELETE bypasses this map.
    pending_tombstones: parking_lot::RwLock<
        HashMap<
            u64,
            Vec<(
                String,
                crate::storage::unified::entity::EntityId,
                crate::storage::transaction::snapshot::Xid,
                crate::storage::transaction::snapshot::Xid,
                Option<u64>,
                mvcc_lifecycle::ReplacedVersion,
            )>,
        >,
    >,
    /// Per-connection table-row UPDATE versions created by an open
    /// transaction. Each entry is `(collection, old_entity_id,
    /// new_entity_id, stamper_xid, previous_xmax, replaced)`. COMMIT keeps both physical
    /// versions and drops the pending marker; ROLLBACK revives the old
    /// version and removes the new uncommitted version.
    pending_versioned_updates: parking_lot::RwLock<
        HashMap<
            u64,
            Vec<(
                String,
                crate::storage::unified::entity::EntityId,
                crate::storage::unified::entity::EntityId,
                crate::storage::transaction::snapshot::Xid,
                crate::storage::transaction::snapshot::Xid,
                mvcc_lifecycle::ReplacedVersion,
            )>,
        >,
    >,
    /// Per-connection push idempotency keys written by an open transaction.
    /// COMMIT checks each of them for first-committer-wins conflicts; ROLLBACK
    /// removes the uncommitted metadata row so later producer retries enqueue
    /// normally.
    pending_queue_dedup: parking_lot::RwLock<HashMap<u64, Vec<mvcc_lifecycle::PushedKey>>>,
    /// Per-connection changes to queue deliveries, each with its transaction
    /// or savepoint. ROLLBACK undoes them, the newest first.
    pending_queue_changes:
        parking_lot::RwLock<HashMap<u64, Vec<(u64, queue_transactions::QueueChange)>>>,
    pending_kv_watch_events:
        parking_lot::RwLock<HashMap<u64, Vec<(u64, crate::replication::cdc::KvWatchEvent)>>>,
    /// Per-connection keys written by an open transaction, as `(xid,
    /// collection, key)`. COMMIT looks for rows that others stored for them.
    pending_kv_keys: parking_lot::RwLock<HashMap<u64, Vec<(u64, String, String)>>>,
    pending_vault_writes: parking_lot::RwLock<HashMap<u64, Vec<impl_kv::PendingVaultWrite>>>,
    pending_store_wal_actions: parking_lot::RwLock<
        HashMap<u64, Vec<(u64, crate::storage::unified::DeferredStoreWalActions)>>,
    >,
    pending_logical_records:
        parking_lot::Mutex<HashMap<u64, transactional_replication::PendingLogicalChanges>>,
    pending_changes: parking_lot::Mutex<HashMap<u64, transaction_changes::PendingChanges>>,
    pending_commit_policies: parking_lot::Mutex<HashMap<u64, crate::replication::CommitPolicy>>,
    /// Gives out the positions of records and logs them in that order.
    logical_publication: parking_lot::ReentrantMutex<()>,
    /// Held while logged records go into the log for the replicas, after the
    /// two locks above if a thread needs them too. A writer that only logs its
    /// rows holds `vault_publication_lock` and must not wait for this one.
    logical_sending: parking_lot::ReentrantMutex<()>,
    logical_allocated_lsn: std::sync::atomic::AtomicU64,
    pending_outbox_lsns: parking_lot::Mutex<std::collections::BTreeSet<u64>>,
    /// Rows of running statements that are logged and get their change event
    /// afterwards. See `cdc_lsn_to_keep`.
    changes_to_announce: std::sync::atomic::AtomicU64,
    pending_outbox_cv: parking_lot::Condvar,
    outbox_tracker: parking_lot::Mutex<transactional_replication::PrimaryOutboxTracker>,
    /// Transaction-scoped table UPDATE CLAIM ownership.
    ///
    /// Keyed by `(collection, logical_row_id)` and valued by connection id.
    /// Only claim selection consults this map: ordinary DML still follows
    /// MVCC first-committer-wins instead of waiting on claim locks.
    pending_claim_locks: parking_lot::RwLock<HashMap<(String, EntityId), u64>>,
    /// Table-scoped tenancy registry (Phase 2.5.4).
    ///
    /// Maps `table_name → tenant_column`. DML auto-fill looks here to
    /// inject `CURRENT_TENANT()` on INSERTs that omit the column, and
    /// DDL keeps the in-memory registry in sync with the
    /// `tenant_tables.*` keys in red.config. Read-side enforcement
    /// piggy-backs on the existing RLS infrastructure: every entry
    /// installs an implicit `col = CURRENT_TENANT()` policy.
    tenant_tables: parking_lot::RwLock<HashMap<String, String>>,
    /// Monotonic epoch bumped on every DDL / schema-mutating operation
    /// that calls `invalidate_plan_cache`. Prepared statements capture
    /// this at PREPARE and re-check at EXECUTE — a mismatch means the
    /// cached shape may reference dropped or renamed columns and the
    /// client must re-PREPARE.
    ddl_epoch: std::sync::atomic::AtomicU64,
    /// Public-mutation gate (PLAN.md W1).
    ///
    /// Built once at construction from the immutable subset of
    /// `RedDBOptions` (read_only flag + replication role). Every public
    /// mutation surface — SQL DML/DDL, gRPC mutating RPCs, HTTP/native
    /// wire mutations, admin maintenance endpoints, serverless
    /// lifecycle — consults `write_gate.check(WriteKind::*)` before
    /// dispatching to storage. The replica internal apply path
    /// (`LogicalChangeApplier`) reaches into the store directly and
    /// bypasses the gate by construction.
    write_gate: Arc<crate::runtime::write_gate::WriteGate>,
    commit_settings: crate::replication::commit_policy::CommitSettings,
    /// Process lifecycle state machine (PLAN.md Phase 1 — Lifecycle
    /// Contract). Drives `/health/live`, `/health/ready`,
    /// `/health/startup`, and `POST /admin/shutdown` so any
    /// orchestrator (K8s preStop, Fly autostop, ECS task drain,
    /// systemd) can coordinate without losing data.
    lifecycle: crate::runtime::lifecycle::Lifecycle,
    /// Operator-imposed resource limits (PLAN.md Phase 4.1).
    /// Read once at boot from `RED_MAX_*` env vars; consulted by
    /// observability and (in follow-up commits) the per-write
    /// enforcement points.
    resource_limits: crate::runtime::resource_limits::ResourceLimits,
    query_budget_slots: AtomicU64,
    /// Append-only audit log for admin mutations (PLAN.md Phase
    /// 6.5). Lives next to the primary `.rdb` file so backup +
    /// restore flows ship it alongside the data.
    audit_log: Arc<crate::runtime::audit_log::AuditLogger>,
    /// Durable control-plane evidence ledger. Producer slices emit
    /// through this sink and decide fail-open/fail-closed using
    /// `control_event_config`.
    control_event_ledger:
        parking_lot::RwLock<Arc<dyn crate::runtime::control_events::ControlEventLedger>>,
    runtime_ledger: Arc<crate::runtime::control_events::RuntimeLedger>,
    control_event_config: crate::runtime::control_events::ControlEventConfig,
    /// Data-plane query audit stream. Kept separate from the Control
    /// Event Ledger so scoped query metadata cannot be confused with
    /// governance evidence.
    query_audit: Arc<crate::runtime::query_audit::QueryAuditStream>,
    /// Serverless writer-lease state machine. `None` when the operator
    /// did not opt into lease fencing (`RED_LEASE_REQUIRED` unset/false).
    /// When set, owns the {acquire/refresh/release/lost} transitions and
    /// is the single place that mutates `write_gate.set_lease_state` and
    /// records lease/* audit entries — keeping those two side-effects
    /// from drifting.
    lease_lifecycle: std::sync::OnceLock<Arc<crate::runtime::lease_lifecycle::LeaseLifecycle>>,
    /// Serverless generation + WAL archive. Set only for lease-fenced paged
    /// stores that publish physical generations.
    serverless_wal_archive:
        std::sync::OnceLock<Arc<crate::runtime::serverless_wal_archive::ServerlessWalArchive>>,
    /// PLAN.md Phase 11.5 — counters bumped by the replica apply
    /// loop on `Gap` / `Divergence` / `Apply` errors so /metrics
    /// surfaces them as `reddb_replica_apply_errors_total{kind}`.
    replica_apply_metrics: Arc<crate::replication::logical::ReplicaApplyMetrics>,
    replica_relay_materialization: parking_lot::ReentrantMutex<()>,
    routing_primary_endpoints: parking_lot::RwLock<reddb_wire::routing::RoutingEndpoints>,
    #[cfg(not(target_family = "wasm"))]
    volume_observations: parking_lot::Mutex<impl_volume_topology::Observations>,
    /// Issue #1243 (PRD #1237 Phase B) — primary↔replica reconnect counter
    /// bumped by the replica loop's health-persist chokepoint when the link
    /// drops and restores. Surfaced as `reddb_replication_reconnects_total`
    /// and in the red-ui replica status read model.
    replica_link_metrics: Arc<crate::replication::reconnect::ReplicaLinkMetrics>,
    /// Targeted event-driven causal replay watermark & LSN waiter registry
    /// (PostgreSQL 19 `WAIT FOR LSN` design): uses a lock-free `min_waited_lsn`
    /// fast path on publish and a binary min-heap for O(log W) targeted wakeups
    /// without thundering-herd `notify_all` or 5ms polling.
    replica_watermark_signal: Arc<crate::replication::lsn_wait::LsnWaitRegistry>,
    replication_state: impl_failover::RuntimeReplicationState,
    /// PLAN.md Phase 4.4 — per-caller QPS quotas. Disabled (no-op)
    /// when `RED_MAX_QPS_PER_CALLER` is unset.
    quota_bucket: crate::runtime::quota_bucket::QuotaBucket,
    /// Issue #120 — token → schema entity reverse index, kept current
    /// incrementally on DDL events. Consumed by AskPipeline (issue
    /// #121) Stage 2 to narrow vector-search candidates before any
    /// embedding compute. Mutated only from DDL execution paths.
    schema_vocabulary: parking_lot::RwLock<crate::runtime::schema_vocabulary::SchemaVocabulary>,
    description_enrichment: parking_lot::Mutex<collection_description_enrichment::QueueState>,
    /// Issue #205 — dedicated slow-query sink (`red-slow.log`).
    /// Built once at runtime startup; below-threshold calls pay only a
    /// single relaxed atomic load. Threshold + sample-pct come from
    /// `runtime.slow_query.threshold_ms` / `.sample_pct` (config matrix)
    /// at construction; live tuning via the config tree is a follow-up.
    slow_query_logger: Arc<crate::telemetry::slow_query_logger::SlowQueryLogger>,
    /// Issue #1238 — operational telemetry substrate for slow-query events
    /// (ADR 0060, §2). Bounded ring buffer that the slow-query logger dual-
    /// writes into alongside `red-slow.log`. Exposed to read-model consumers
    /// via `slow_query_store()`.
    slow_query_store: Arc<crate::telemetry::slow_query_store::SlowQueryStore>,
    /// Process-local normal-KV operation counters. These are intentionally
    /// runtime-local; persistent accounting belongs in catalog stats.
    kv_stats: KvStatsCounters,
    metrics_ingest_stats: MetricsIngestCounters,
    last_rollups: parking_lot::Mutex<Option<metrics_sums::LastRollups>>,
    reconciled_rollups:
        parking_lot::Mutex<std::collections::HashMap<String, metrics_sums::Reconciled>>,
    metrics_tenant_activity_stats: MetricsTenantActivityCounters,
    /// Issue #1457 — Concurrent claim counters rendered onto `/metrics`.
    /// Process-local; counters reset on restart by design.
    claim_telemetry: std::sync::Arc<claim_telemetry::ClaimTelemetryCounters>,
    /// Slice 10 of issue #527 — Prometheus counters for the queue
    /// lifecycle (delivered/acked/nacked) rendered onto `/metrics`.
    /// Process-local; counters reset on restart by design.
    queue_telemetry: std::sync::Arc<queue_telemetry::QueueTelemetryCounters>,
    /// Issue #1241 — query latency histogram substrate (per-`kind`
    /// `reddb_query_duration_seconds`). Process-local measurement + read
    /// model that `/metrics`, `/cluster/status`, and the red-ui percentile
    /// panels all consume; counters reset on restart by design.
    query_latency_telemetry: std::sync::Arc<query_latency_telemetry::QueryLatencyTelemetry>,
    /// Issue #1244 — node CPU/RAM occupancy sampler (ADR 0060 §2 "node
    /// samples"). Process-local measurement + current-snapshot read model
    /// `/cluster/status` consumes; sampled on-demand from the status
    /// handler. See `occupancy_sampler` for the overhead/interval contract.
    occupancy_sampler: std::sync::Arc<occupancy_sampler::OccupancySampler>,
    /// Issue #1245 — per-node load telemetry (active query gauge +
    /// connect/disconnect churn counters). Three atomics; no per-client
    /// labels; feeds `/metrics`, `/cluster/status`, and the red-ui load
    /// panels (ADR 0060 §2 "node samples" data class).
    node_load_telemetry: std::sync::Arc<node_load_telemetry::NodeLoadTelemetry>,
    /// Issue #742 — consumer presence (heartbeat / lease / lifecycle
    /// state per (queue, group, consumer)). Process-local in this
    /// slice; durability across restart lands in the follow-up that
    /// mirrors the registry into `red.queue.meta` rows. Independent
    /// of pending-delivery state by design — see
    /// `storage::queue::presence` for the contract.
    queue_presence: std::sync::Arc<crate::storage::queue::presence::ConsumerPresenceRegistry>,
    /// Issue #743 — vector + TurboQuant introspection registry. Red UI
    /// vector toolbars (and `red.*` vector virtual tables) read
    /// per-collection metadata + artifact state from here so they
    /// never have to reach into `engine::vector_store` or
    /// `engine::turboquant::*` internals. Engine publish points (build
    /// start / finish, fallback toggle, drop) call into this in
    /// follow-up slices of PRD #735; the public Rust surface lives on
    /// the runtime and does not change when those land.
    vector_introspection:
        std::sync::Arc<crate::storage::vector::introspection::VectorIntrospectionRegistry>,
    /// Slice C of PRD #718 — local wait registry for `QUEUE READ … WAIT`.
    /// Producer commits notify; readers park here until wake-or-timeout
    /// or until `cancel_all` is invoked at shutdown.
    queue_wait_registry: std::sync::Arc<queue_wait_registry::QueueWaitRegistry>,
    /// ADR 0090 — durable stream coordinator (per-partition offset allocators,
    /// `read_committed` LSO visibility fences, consumer group partition leases,
    /// live tailing wait registry, and Prometheus telemetry).
    stream_coordinator: std::sync::Arc<stream_coordinator::StreamCoordinator>,
    /// Per-queue lock-striped hot in-memory index (positions, config, groups,
    /// ready FIFO order, and pending lease metadata).
    queue_hot_index: std::sync::Arc<queue_hot_index::QueueHotIndex>,
    /// Per-connection list of `(scope, queue)` pairs that should be
    /// notified through `queue_wait_registry` on COMMIT (slice C of
    /// PRD #718). Push paths buffer here while inside a txn; the
    /// COMMIT path drains and notifies. ROLLBACK discards — by design
    /// rolled-back enqueues do not deliver and do not wake waiters.
    pending_queue_wakes: parking_lot::RwLock<HashMap<u64, Vec<(String, String)>>>,
    /// Process-local normal-KV tag index used by `INVALIDATE TAGS`.
    kv_tag_index: KvTagIndex,
    /// Issue #524 — in-memory chain-tip cache per collection. Populated lazily
    /// by the first INSERT or `GET /chain-tip` call after restart and updated
    /// atomically with each chain INSERT. Backed by a single mutex so a chain
    /// INSERT serialises against concurrent submitters — the loser observes
    /// the advanced tip and surfaces `BlockchainConflict` to its caller.
    chain_tip_cache:
        parking_lot::Mutex<HashMap<String, crate::runtime::blockchain_kind::ChainTipFull>>,
    /// Issue #525 — in-memory mirror of the persisted `integrity` flag per
    /// chain collection.  `true` means INSERTs must be rejected with
    /// `ChainIntegrityBroken`.  Loaded lazily from `red.config` on first
    /// access so the flag survives restart.
    chain_integrity_broken: parking_lot::Mutex<HashMap<String, bool>>,
    /// Issue #765 / S6 — in-memory cache of input-stream integrity tombstone
    /// RID ranges. Loaded lazily from `red.config` on first read so the set
    /// survives restart (the durable list lives under
    /// `stream.integrity.tombstones`). `integrity_tombstones_state` is the
    /// hot-path gate: `0` = unloaded, `1` = loaded-empty (reads skip
    /// filtering after a single relaxed load), `2` = loaded-with-tombstones.
    integrity_tombstones:
        parking_lot::Mutex<Vec<crate::runtime::integrity_tombstone::TombstoneRange>>,
    integrity_tombstones_state: std::sync::atomic::AtomicU8,
    /// Fast-path atomic gate (`false` in standalone / primary-replica) so
    /// non-clustered queries skip the cluster-coordinator read lock entirely.
    #[cfg(not(target_family = "wasm"))]
    has_cluster_coordinator: std::sync::atomic::AtomicBool,
    /// Optional live multi-writer sharded cluster coordinator (Phase C).
    #[cfg(not(target_family = "wasm"))]
    cluster_coordinator:
        parking_lot::RwLock<Option<Arc<crate::cluster::live_coordinator::LiveClusterCoordinator>>>,
    /// Per-instance deterministic simulation hook for fast point lookups
    /// (`M-18` Slice 2, `#[cfg(test)]` only — zero production overhead, zero
    /// process-global state).
    #[cfg(all(test, not(target_family = "wasm")))]
    fast_lookup_sim_hook: parking_lot::Mutex<
        Option<crate::cluster::live_coordinator::deterministic_sim::ActorHandle>,
    >,
    /// Exclusive claim on `RedDBOptions::scratch_dir`; released last.
    _scratch_dir: Option<reddb_file::host::ScratchDir>,
}

#[derive(Clone)]
pub struct RedDBRuntime {
    // Field order matters: drain workers before dropping the foreground inner.
    // Temporary handles used by workers do not own their own shutdown guard.
    background_tasks: Option<Arc<background_tasks::RuntimeBackgroundTasks>>,
    inner: Arc<RuntimeInner>,
}

/// Storage replay can reach the owning runtime without keeping it alive.
#[derive(Clone)]
pub(crate) struct WeakRuntime(std::sync::Weak<RuntimeInner>);

impl WeakRuntime {
    pub(crate) fn is(&self, other: &Self) -> bool {
        self.0.ptr_eq(&other.0)
    }

    pub(crate) fn upgrade(&self) -> Option<RedDBRuntime> {
        self.0.upgrade().map(|inner| RedDBRuntime {
            background_tasks: None,
            inner,
        })
    }
}

impl RedDBRuntime {
    /// Returns `true` when row-level security is currently active for `table`.
    pub(crate) fn has_rls_enabled(&self, table: &str) -> bool {
        let enabled = self.inner.rls_enabled_tables.read();
        !enabled.is_empty() && enabled.contains(table)
    }

    /// Stop the periodic workers, for a test outside this module that takes
    /// its checkpoints itself.
    #[cfg(test)]
    pub(crate) fn stop_background_tasks_for_test(&mut self) {
        drop(self.background_tasks.take());
    }

    /// Run one MVCC history-reclaim burst, for a test outside `runtime`.
    #[cfg(test)]
    pub(crate) fn try_reclaim_history_burst_for_test(&self) -> usize {
        self.try_reclaim_history_burst()
    }

    /// Install or clear a per-instance deterministic simulation hook for
    /// `execute_fast_point_lookup_plan` (`M-18` Slice 2).
    #[cfg(all(test, not(target_family = "wasm")))]
    pub(crate) fn install_fast_lookup_sim_hook(
        &self,
        hook: Option<crate::cluster::live_coordinator::deterministic_sim::ActorHandle>,
    ) {
        *self.inner.fast_lookup_sim_hook.lock() = hook;
    }

    /// Arrive at a lock-free fast-lookup cut-point if a per-instance hook is
    /// installed. Drops the hook mutex BEFORE waiting on the controller channel.
    #[cfg(all(test, not(target_family = "wasm")))]
    pub(crate) fn fast_lookup_sim_arrive(
        &self,
        point: crate::cluster::live_coordinator::deterministic_sim::Point,
    ) -> crate::cluster::live_coordinator::deterministic_sim::Decision {
        let handle = self.inner.fast_lookup_sim_hook.lock().clone();
        match handle {
            Some(actor) => actor.arrive(point).unwrap_or(
                crate::cluster::live_coordinator::deterministic_sim::Decision::StopBeforeNextStage,
            ),
            None => crate::cluster::live_coordinator::deterministic_sim::Decision::Continue,
        }
    }

    /// Checkpoints this runtime completed, for a test outside this module.
    #[cfg(test)]
    pub(crate) fn checkpoints_completed_for_test(&self) -> u64 {
        self.inner
            .checkpoint_projection_stats
            .snapshot(0)
            .checkpoints_completed
    }

    pub(crate) fn execution_admission(
        &self,
    ) -> crate::transport::execution_admission::ExecutionAdmission {
        self.inner.execution_admission.read().clone()
    }

    /// Shared execution watchdog: HTTP and RedWire tickets land on the same
    /// aggregate so one transport's wedged workers count for all.
    pub(crate) fn execution_watchdog(
        &self,
    ) -> &crate::runtime::execution_watchdog::ExecutionWatchdog {
        &self.inner.execution_watchdog
    }

    pub(crate) fn configure_execution_admission(
        &self,
        active_max: usize,
        queued_max: usize,
        queue_timeout_ms: u64,
    ) -> crate::transport::execution_admission::ExecutionAdmission {
        let admission =
            crate::transport::execution_admission::ExecutionAdmission::new(active_max, queued_max);
        {
            let mut slot = self.inner.execution_admission.write();
            let prev_policy = slot.analytics_reserve_policy();
            if prev_policy.is_enabled() {
                let preserved = if prev_policy.validate_for_active_max(active_max).is_ok() {
                    prev_policy
                } else {
                    let clamped = prev_policy.clamped_for_active_max(active_max);
                    tracing::warn!(
                        target: "reddb::admission",
                        "clamping active execution admission reserve policy {:?} to {:?} for active_max={active_max}",
                        prev_policy,
                        clamped
                    );
                    clamped
                };
                if preserved.is_enabled() {
                    let _ = admission.set_analytics_reserve_policy(preserved);
                }
            }
            let dedupe_coord = slot.dashboard_dedupe().unwrap_or_else(|| {
                let store = self.inner.db.snapshot().store();
                crate::runtime::query_exec::dashboard_dedupe::coordinator_for_store(&store)
            });
            admission.attach_dashboard_dedupe(dedupe_coord);
            *slot = admission.clone();
        }
        // If no live reserve policy was active on the previous gate (e.g., runtime boot
        // had a narrower auto-tuned active_max before server limits widened it), re-apply
        // any persisted `red.config` reserve policy against the new active_max.
        if !admission.analytics_reserve_policy().is_enabled() {
            self.apply_execution_admission_reserve_config();
        }
        self.inner
            .execution_queue_timeout_ms
            .store(queue_timeout_ms, AtomicOrdering::Release);
        admission
    }

    pub(crate) fn execution_queue_timeout(&self) -> std::time::Duration {
        std::time::Duration::from_millis(
            self.inner
                .execution_queue_timeout_ms
                .load(AtomicOrdering::Acquire),
        )
    }

    #[cfg(test)]
    pub(crate) fn configure_transaction_admission(
        &self,
        active_max: usize,
        queued_max: usize,
        admin_reserve: usize,
    ) {
        self.execution_admission().transaction_gate().reconfigure(
            active_max,
            queued_max,
            admin_reserve,
        );
    }

    #[cfg(test)]
    pub(crate) fn configure_pre_auth_admission(&self, active_max: usize, queued_max: usize) {
        self.execution_admission()
            .pre_auth()
            .reconfigure(active_max, queued_max);
    }

    #[cfg(test)]
    pub(crate) fn set_execution_admission_gate_disabled(&self, disabled: bool) {
        self.execution_admission().set_gate_disabled(disabled);
    }

    /// Attach a live sharded cluster coordinator to this runtime (Phase C).
    #[cfg(not(target_family = "wasm"))]
    pub fn attach_cluster_coordinator(
        &self,
        coordinator: Arc<crate::cluster::live_coordinator::LiveClusterCoordinator>,
    ) {
        // Resolve the current coordinator after any detach/reattach. The store
        // must not keep the runtime alive through its checkpoint hook.
        let weak = Arc::downgrade(&self.inner);
        let _ = self
            .db()
            .store()
            .checkpoint_compression
            .set(Box::new(move |name| {
                let coordinator = weak.upgrade()?.cluster_coordinator.read().clone()?;
                coordinator.third_replica_rows(name)
            }));
        *self.inner.cluster_coordinator.write() = Some(coordinator);
        self.inner
            .has_cluster_coordinator
            .store(true, AtomicOrdering::Release);
    }

    /// Detach the live sharded cluster coordinator on shutdown, breaking the
    /// `RedDBRuntime <-> LiveClusterCoordinator` reference cycle so file locks
    /// and storage handles release cleanly.
    #[cfg(not(target_family = "wasm"))]
    pub fn detach_cluster_coordinator(&self) {
        self.inner
            .has_cluster_coordinator
            .store(false, AtomicOrdering::Release);
        *self.inner.cluster_coordinator.write() = None;
    }

    /// Return the attached live sharded cluster coordinator, if running in
    /// multi-writer cluster mode.
    #[cfg(not(target_family = "wasm"))]
    #[inline]
    pub fn cluster_coordinator(
        &self,
    ) -> Option<Arc<crate::cluster::live_coordinator::LiveClusterCoordinator>> {
        if !self
            .inner
            .has_cluster_coordinator
            .load(AtomicOrdering::Acquire)
        {
            return None;
        }
        self.inner.cluster_coordinator.read().clone()
    }

    /// Return whether a live sharded cluster coordinator is attached without
    /// pulling in cluster transport types on WASM targets.
    #[inline]
    pub(crate) fn has_cluster_coordinator(&self) -> bool {
        #[cfg(not(target_family = "wasm"))]
        {
            self.inner
                .has_cluster_coordinator
                .load(AtomicOrdering::Acquire)
        }
        #[cfg(target_family = "wasm")]
        {
            false
        }
    }
}

pub struct RuntimeConnection {
    id: u64,
    uses_pool_slot: bool,
    background_tasks: Option<Arc<background_tasks::RuntimeBackgroundTasks>>,
    inner: Arc<RuntimeInner>,
}

pub struct CausalSession {
    runtime: RedDBRuntime,
    bookmark: Option<crate::replication::CausalBookmark>,
    wait_timeout: std::time::Duration,
}

impl CausalSession {
    pub fn bookmark_token(&self) -> Option<String> {
        self.bookmark.map(|bookmark| bookmark.encode())
    }

    pub fn inject_bookmark(&mut self, token: &str) -> RedDBResult<()> {
        let bookmark = crate::replication::CausalBookmark::decode(token)
            .map_err(|err| RedDBError::InvalidOperation(err.to_string()))?;
        self.bookmark = Some(bookmark);
        Ok(())
    }

    pub fn execute_query(&mut self, query: &str) -> RedDBResult<RuntimeQueryResult> {
        if let Some(bookmark) = self.bookmark {
            if let Some(read) = causal_select_text(query)? {
                self.runtime.require_fresh_causal_snapshot(read)?;
                self.runtime
                    .wait_for_bookmark(&bookmark, self.wait_timeout)?;
            }
        }
        let result = self.runtime.execute_query(query)?;
        if let Some(token) = result.bookmark.as_deref() {
            self.inject_bookmark(token)?;
        }
        Ok(result)
    }
}

impl RedDBRuntime {
    pub(crate) fn require_fresh_causal_snapshot(&self, read: &str) -> RedDBResult<()> {
        let connection = execution_context::current_connection_id();
        if self
            .inner
            .transaction_state
            .context(connection)
            .is_some_and(|context| {
                context.isolation != crate::storage::transaction::IsolationLevel::ReadCommitted
            })
            || has_causal_historical_source(read)
        {
            return Err(RedDBError::InvalidOperation(
                "causal reads require a fresh snapshot".to_string(),
            ));
        }
        Ok(())
    }
}

fn has_causal_historical_source(query: &str) -> bool {
    use reddb_rql::lexer::{Lexer, Spanned, Token};

    // Skip tokenizing simple SELECTs twice. Check the tokens for nested AS OF
    // clauses and for clauses split with whitespace or SQL comments.
    if !query
        .as_bytes()
        .windows(2)
        .any(|word| word.eq_ignore_ascii_case(b"as"))
    {
        return false;
    }
    let mut lexer = Lexer::new(query);
    let mut previous_as = false;
    while let Ok(Spanned { token, .. }) = lexer.next_token() {
        match token {
            Token::Of if previous_as => return true,
            Token::Eof => break,
            _ => previous_as = token == Token::As,
        }
    }
    false
}

pub(crate) fn causal_select_text(mut query: &str) -> RedDBResult<Option<&str>> {
    use reddb_rql::lexer::{Lexer, Spanned, Token};

    while let Some((_, inner)) =
        within_clause::try_strip_within_prefix(query).map_err(RedDBError::Query)?
    {
        query = inner;
    }
    let read = matches!(
        Lexer::new(query).next_token(),
        Ok(Spanned {
            token: Token::Select | Token::With,
            ..
        })
    );
    Ok(read.then_some(query))
}

pub(crate) mod access_rules;
pub(crate) mod agent_tools;
pub mod ai;
mod allocator_pressure;
pub mod analytics_schema_registry;
pub(crate) mod analytics_source_catalog;
pub mod ask_pipeline;
pub(crate) mod ask_progress;
mod ask_threads;
pub mod audit_log;
pub mod audit_query;
pub mod authorized_search;
pub(crate) mod authz;
pub(crate) use authz::denied_columns::DENIED_COLUMN;
pub(crate) use authz::privilege::ASK_ADMINISTRATOR;
mod background_tasks;
mod backup_schedule;
pub mod batch_insert;
pub mod blockchain_kind;
mod body_fields;
mod change_by_id;
pub(crate) mod chunk_list;
pub(crate) mod closed_rows;
mod collection_contract;
mod collection_description_enrichment;
mod concurrent_index;
pub mod config_matrix;
pub mod config_overlay;
pub mod config_watcher;
pub mod continuous_materialized_view;
mod control_event_index;
pub mod control_events;
pub(crate) mod control_events_retention;
mod copy_from;
mod correlated_scalar;
pub(crate) mod ddl;
mod delete_publication;
mod directed_path;
pub mod disk_space_monitor;
mod dml_target_scan;
mod dump;
mod durability_setting;
pub(crate) mod engine_config_keys;
mod enum_lists;
pub use dump::{RestoredOwners, RowExpiry};
mod event_filter;
pub mod evidence_export;
pub(crate) mod execution_context;
pub(crate) mod execution_watchdog;
mod expr_eval;
pub(crate) mod fast_hash;
#[cfg(test)]
mod geo_index_tests;
mod graph_dsl;
mod graph_tvf;
mod having_exists;
mod health_connection;
mod identity_columns;
#[cfg(test)]
mod identity_tests;
pub(crate) use identity_columns::note_restore;
mod impl_audit_control;
mod impl_backup;
mod impl_catalog_accessors;
mod impl_cdc;
mod impl_config;
mod impl_config_secret;
pub(crate) mod impl_core;
mod impl_core_outer_scope;
mod impl_core_result_cache_scopes;
mod impl_ddl;
pub(crate) mod impl_login_protection;
mod impl_sql_set_operations;
mod insert_select;
pub(crate) mod insert_table_lock;
#[cfg(test)]
mod locked_rows_tests;
mod row_reservation;
#[cfg(test)]
mod rows_after_begin_tests;
#[cfg(not(target_family = "wasm"))]
pub(crate) mod statement_tables;
#[cfg(not(target_family = "wasm"))]
mod subquery_tables;
mod view_select;
pub(crate) mod virtual_columns;
pub(crate) use impl_ddl::is_system_schema_name;
#[cfg(test)]
mod entity_events_tests;
mod impl_dml;
mod impl_dml_batch;
mod impl_dml_chain;
mod impl_dml_claim;
mod impl_dml_crypto;
mod impl_dml_returning;
pub(crate) mod impl_dml_support;
mod impl_dml_tenant;
mod impl_dml_ttl;
mod impl_dml_update_analysis;
mod impl_dml_update_target;
mod impl_ec;
pub mod impl_ephemeral;
mod impl_events;
mod impl_failover;
mod insert_wait;
#[cfg(test)]
mod row_by_id_tests;
pub use impl_failover::{HotDemotionOutcome, HotPromotionOutcome, OnlineRebootstrapOutcome};
mod impl_fast_path;
pub(crate) use impl_fast_path::{ClusterFastKey, FastParamInsertPlan};
mod impl_graph;
mod impl_graph_commands;
pub mod impl_kv;
mod impl_lifecycle;
mod impl_materialized_view;
mod impl_migrations;
mod impl_native;
mod impl_physical;
mod impl_primary_replica_file;
mod impl_probabilistic;
pub(crate) use impl_probabilistic::{sketch_of_state_row, SKETCHES_STATE_COLLECTION};
#[cfg(test)]
mod definitions_order_tests;
pub mod impl_queue;
mod impl_ranking;
mod impl_replica_loop;
mod impl_replication_commit;
mod impl_routing_topology;
mod impl_runtime_index_registry;
mod impl_sql_joined_dml;
pub mod impl_stream;
mod impl_telemetry_accessors;
mod impl_tenant_registry;
#[cfg(not(target_family = "wasm"))]
mod impl_volume_topology;
mod store_forks;
pub(crate) mod stream_coordinator;
pub(crate) mod stream_storage_index;
pub(crate) mod temporary_tables;
mod transaction_changes;
#[cfg(test)]
mod transaction_events_tests;
mod transaction_text;
pub(crate) mod transactional_replication;
pub(crate) use impl_queue::{QueueCaller, RedwireWaitOutcome};
pub(crate) mod claim_telemetry;
#[cfg(test)]
mod evaluator_differential;
#[cfg(test)]
mod failed_read_tests;
#[cfg(test)]
mod full_read_tests;
mod function_budget;
pub(crate) mod function_catalog;
mod function_execution;
mod function_validation;
pub(crate) use function_validation::validate_statement as validate_statement_effect;
mod foreign_key;
mod function_access;
mod graph_contract;
#[cfg(test)]
mod graph_update_tests;
mod hybrid_search;
pub(crate) use hybrid_search::search_field_value;
pub(crate) use record_search::StoredRows;
mod impl_index_integrity;
mod impl_scrub;
pub use impl_index_integrity::IndexIntegrityFinding;
mod impl_search;
mod impl_serverless;
mod impl_timeseries;
mod table_projection;
pub(crate) use impl_timeseries::{
    intern_timeseries_series, load_timeseries_series_tags_map, resolve_timeseries_series_tags,
    TimeseriesBatchInterner, TimeseriesSeriesCache, TimeseriesTagCache,
};
#[cfg(test)]
mod failed_write_tests;
pub(crate) use table_projection::{
    key as table_projection_key, pages as table_projection_pages, verify_table_projection,
    KEY_PREFIX as TABLE_PROJECTION_PREFIX,
};
mod impl_tree;
mod impl_vcs;
mod index_columns;
mod index_rights;
mod index_store;
#[cfg(test)]
mod insert_admission_tests;
pub(crate) mod lock_order;
#[cfg(test)]
mod repair_secrets_tests;
#[cfg(test)]
mod secret_storage_tests;
#[cfg(all(test, not(target_family = "wasm")))]
mod short_way_tests;
#[cfg(test)]
mod short_write_tests;
mod side_values;
mod single_table_fields;
mod spatial_read;
#[cfg(test)]
mod spatial_read_tests;
#[cfg(test)]
mod unique_update_tests;
pub(crate) use index_store::{index_fields_snapshot, value_to_bytes_cow, IndexMethodKind};
mod not_null_rows;
mod old_index_entries;
mod paged_btree_index;
mod paged_count;
mod paged_hash_index;
mod sealed_timeseries;
pub(crate) use sealed_timeseries::{
    pages as sealed_timeseries_pages, ARCHIVE_KEY_PREFIX as SEALED_TIMESERIES_PREFIX,
};
#[cfg(test)]
mod startup_io_budget;
#[cfg(test)]
pub(crate) use impl_fast_path::{FAST_UPDATE_LOGGED, FAST_UPDATE_READ};
#[cfg(test)]
pub(crate) use index_store::{IndexMethodKind as QualificationIndexMethodKind, MutationTestPhase};
#[cfg(test)]
mod closed_rows_tests;
#[cfg(test)]
mod cold_keyed_models;
#[cfg(test)]
mod concurrent_end_tests;
mod definition_list;
mod hash_candidate_memory;
#[cfg(test)]
mod index_columns_tests;
#[cfg(test)]
mod index_intersection_memory;
#[cfg(test)]
mod index_limit_tests;
#[cfg(test)]
mod index_order_tests;
pub mod integrity_tombstone;
mod join_filter;
mod join_own_columns;
mod keyed_spine;
pub(crate) mod keyword_columns;
mod kv_counter_queue;
pub(crate) mod kv_read;
pub mod kv_watch;
pub(crate) mod kv_write;
pub(crate) mod lease_files;
pub mod lease_lifecycle;
pub mod lease_loop;
pub mod lease_timer_wheel;
mod legacy_uuid_unique;
pub mod lifecycle;
pub mod lock_manager;
pub mod locking;
pub(crate) mod masking;
mod masking_writes;
pub(crate) mod materialization_limit;
/// Samples every governed pool's live usage into the shared accounting
/// (ADR 0073 §2).
pub mod memory_accounting;
pub(crate) mod memory_admission;
pub(crate) mod memory_buffers;
#[cfg(test)]
mod memory_count_tests;
pub(crate) mod memory_line;
pub(crate) mod metric_descriptor_catalog;
mod metrics_reset;
pub(crate) mod metrics_sums;
pub(crate) mod mutation;
#[cfg(test)]
mod mutation_index_topology_tests;
#[cfg(test)]
mod mutation_memory_tests;
pub(crate) mod mvcc_lifecycle;
#[cfg(test)]
mod transaction_index_tests;
#[cfg(test)]
mod transaction_writers_tests;
pub use mvcc_lifecycle::OpenXid;
pub(crate) mod mvcc_maintenance;
#[cfg(test)]
mod nested_document_field_tests;
mod nested_from;
mod new_rows;
pub(crate) mod node_load_telemetry;
mod null_comparison;
pub(crate) mod occupancy_sampler;
pub(crate) mod owned_query_result;
#[cfg(test)]
mod page_integrity_faults;
mod policy_objects;
#[cfg(test)]
mod recovery_io_faults;
#[cfg(test)]
mod saved_views_tests;
pub mod serverless_snapshot_publication;
pub mod serverless_wal_archive;
#[cfg(test)]
mod session_policy_index_tests;
#[cfg(test)]
mod view_name_tests;
pub use owned_query_result::OwnedQueryResult;
pub(crate) mod primary_queue_store;
mod probabilistic_store;
pub(crate) mod probe_answers;
pub mod query_audit;
pub(crate) mod query_budget;
pub(crate) mod query_exec;
pub(crate) mod query_latency_telemetry;
pub mod query_request;
pub(crate) mod queue_hot_index;
pub(crate) mod queue_lifecycle;
mod queue_policies;
#[cfg(test)]
mod queue_pop_tests;
#[cfg(test)]
mod queue_progress_tests;
mod queue_records;
mod queue_storage_index;
pub(crate) mod queue_striped_volatile;
pub(crate) mod queue_telemetry;
mod queue_transactions;
pub(crate) mod queue_wait_registry;
#[cfg(all(test, unix))]
mod queue_wait_tests;
pub mod quota_bucket;
pub(crate) mod ranking_descriptor_catalog;
mod record_search;
mod red_schema;
pub mod repair_secrets;
#[cfg(not(target_family = "wasm"))]
mod replica_saves;
pub(crate) mod request_connection;
mod room_on_disk;
mod tree_writer;
pub(crate) use red_schema::{
    render_filter_for_catalog, set_collection_tenant, tenant_of_new_collection, view_names,
};
pub mod resource_limits;
pub(crate) mod rest_read_cache;
mod result_cache_runtime;
pub(crate) mod retention_filter;
#[cfg(test)]
mod retention_sweep_recovery;
pub(crate) mod retention_sweeper;
mod rls_catalog;
pub(crate) mod rls_injection;
mod rule_columns;
mod saved_views;
pub mod schema_diff;
pub mod schema_vocabulary;
pub(crate) mod score_sketch;
mod search_graph;
pub(crate) mod sessionize;
pub mod signed_chain;
pub mod signed_writes_kind;
pub(crate) mod slo_descriptor_catalog;
pub mod snapshot_reuse;
mod statement_frame;
mod statement_values;
#[cfg(test)]
mod statement_values_tests;
pub(crate) use statement_frame::sql_transaction_timestamp_ms;
mod table_definition;
mod table_row_mvcc_resolver;
mod text_comparison;
pub(crate) mod transaction_state;
pub mod turbo_crash_inject;
#[cfg(test)]
mod undone_writers_tests;
mod unique_index_admission;
#[cfg(test)]
pub(crate) use unique_index_admission::{KEY_IS_FREE, ROWS_UNLOCKED, SAVED_KEYS_READ};
mod vcs_command;
mod vcs_queue;
mod vector_index;
pub mod vector_turbo_kind;
pub(crate) mod where_subquery;
mod whole_list;
pub(crate) mod window_phase;
pub mod within_clause;
pub mod write_gate;

pub use self::allocator_pressure::register_allocator_trim_hook;
pub(crate) use self::allocator_pressure::release_unused_pages_now;
pub use self::claim_telemetry::ClaimTelemetrySnapshot;
pub use self::graph_dsl::*;
use self::join_filter::*;
use self::query_exec::*;
use self::record_search::*;
pub use self::statement_frame::EffectiveScope;

/// Page hit counters include all threads and all databases in the process.
/// Run the named test alone so its workers still share the same counters.
#[cfg(test)]
fn ran_page_counter_test_in_child() -> bool {
    const CHILD: &str = "REDDB_PAGE_COUNTER_TEST";
    let thread = std::thread::current();
    let name = thread.name().expect("test name");
    if let Some(requested) = std::env::var_os(CHILD) {
        assert_eq!(requested, name);
        return false;
    }

    let child = std::process::Command::new(std::env::current_exe().expect("test binary"))
        .args(["--exact", name, "--nocapture", "--color=never"])
        .env(CHILD, name)
        .output()
        .expect("run page counter test");
    let stdout = String::from_utf8_lossy(&child.stdout);
    let stderr = String::from_utf8_lossy(&child.stderr);
    // An unmatched libtest filter also exits successfully.
    assert!(
        child.status.success() && stdout.contains("test result: ok. 1 passed;"),
        "{name} exited with {}\n{stdout}{stderr}",
        child.status
    );
    eprint!("{stderr}");
    true
}

/// Re-exports for transports + tests that need per-connection
/// isolation, tenant / auth thread-locals, and MVCC snapshot
/// utilities. Mirrors what PG-wire / gRPC / HTTP middleware already
/// call, and is enough to emulate independent connections in
/// integration tests.
pub mod mvcc {
    pub use super::impl_core::{
        capture_current_snapshot, clear_current_auth_identity, clear_current_connection_id,
        clear_current_snapshot, clear_current_tenant, current_connection_id, current_tenant,
        entity_visible_under_current_snapshot, entity_visible_with_context,
        set_current_auth_identity, set_current_auth_principal, set_current_connection_id,
        set_current_snapshot, set_current_tenant, snapshot_bundle, with_snapshot_bundle,
        SnapshotBundle, SnapshotContext,
    };
}

/// Public helpers re-exported for use by the presentation layer.
pub mod record_search_helpers {
    use crate::storage::query::UnifiedRecord;
    use crate::storage::UnifiedEntity;
    use std::collections::BTreeSet;

    pub fn entity_type_and_capabilities(
        entity: &UnifiedEntity,
    ) -> (&'static str, BTreeSet<String>) {
        super::record_search::runtime_entity_type_and_capabilities(entity)
    }

    /// Materialise any entity kind (TableRow, Node, Edge, Vector,
    /// TimeSeriesPoint, QueueMessage) into a `UnifiedRecord` whose
    /// `values` carry the native fields. Used by the RLS evaluator
    /// when a non-table collection matches a `CompareExpr` policy.
    pub fn any_record_from_entity(entity: UnifiedEntity) -> Option<UnifiedRecord> {
        super::record_search::runtime_any_record_from_entity(entity)
    }
}

#[cfg(test)]
mod query_envelope_metadata_tests {
    use super::*;
    use crate::cluster::range_trace::{QueryRangeTrace, RangeTouch, RangeTouchKind};
    use crate::cluster::scatter_partial::{build_scatter_report, RegionFreshnessStatus};
    use std::collections::BTreeMap;

    fn sample_touch(range_id: u64, owner: &str) -> RangeTouch {
        RangeTouch {
            collection: "orders".to_string(),
            logical_partition_id: Some("eu:0".to_string()),
            range_id,
            owner_id: owner.to_string(),
            ownership_epoch: 3,
            kind: RangeTouchKind::PrunedScan,
        }
    }

    #[test]
    fn scope_propagates_options_merges_traces_and_restores_nested_and_unwind_state() {
        assert!(current_query_request_options().is_none());

        // Recording outside any active scope is a safe no-op.
        let mut stray = QueryRangeTrace::new();
        stray.record(sample_touch(99, "eu-9"));
        record_query_range_trace(stray);

        let outer_opts = QueryRequestOptions {
            operation_id: Some("op-outer".to_string()),
            operation_created_at_ms: Some(1_700_000_000_000),
            allow_partial_regions: true,
            range_trace: true,
            min_bookmark: Some("rbm2:outer".to_string()),
            bookmark_wait_timeout_ms: Some(5_000),
            causal_fallback: Some("wait_then_forward".to_string()),
        };
        let outer_scope = QueryExecutionMetadataScope::enter(outer_opts.clone());
        assert_eq!(current_query_request_options(), Some(outer_opts.clone()));

        let mut trace_a = QueryRangeTrace::new();
        trace_a.record(sample_touch(10, "eu-1"));
        record_query_range_trace(trace_a);

        // Nested scope isolates its own options/metadata and restores outer on finish.
        let inner_opts = QueryRequestOptions {
            operation_id: Some("op-inner".to_string()),
            ..QueryRequestOptions::default()
        };
        let inner_scope = QueryExecutionMetadataScope::enter(inner_opts.clone());
        assert_eq!(current_query_request_options(), Some(inner_opts));
        let mut inner_trace = QueryRangeTrace::new();
        inner_trace.record(sample_touch(20, "us-1"));
        record_query_range_trace(inner_trace);
        let inner_meta = inner_scope.finish();
        assert_eq!(
            inner_meta
                .range_trace
                .as_ref()
                .map(QueryRangeTrace::touched_range_ids),
            Some(vec![20])
        );
        assert_eq!(current_query_request_options(), Some(outer_opts.clone()));

        // Panic unwind inside a nested scope restores outer state cleanly.
        let unwind_result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _panic_scope = QueryExecutionMetadataScope::enter(QueryRequestOptions {
                operation_id: Some("op-panic".to_string()),
                ..QueryRequestOptions::default()
            });
            assert_eq!(
                current_query_request_options().and_then(|o| o.operation_id),
                Some("op-panic".to_string())
            );
            panic!("simulated panic during query execution");
        }));
        assert!(unwind_result.is_err());
        assert_eq!(current_query_request_options(), Some(outer_opts));

        // Second trace on outer scope merges into the first, and freshness attaches cleanly.
        let mut trace_b = QueryRangeTrace::new();
        trace_b.record(sample_touch(12, "eu-2"));
        record_query_range_trace(trace_b);

        let mut regions = BTreeMap::new();
        regions.insert(
            "eu-west".to_string(),
            RegionFreshnessStatus::Present {
                applied_lsn: 42,
                lag_ms: 3,
                max_event_ts_ns: Some(1_700_000_000_000_000_000),
            },
        );
        let report =
            build_scatter_report(false, 7, regions, Vec::new()).expect("complete scatter report");
        record_query_freshness(report.clone());

        let outer_meta = outer_scope.finish();
        assert!(current_query_request_options().is_none());
        assert!(!outer_meta.is_empty());
        assert_eq!(
            outer_meta
                .range_trace
                .as_ref()
                .map(QueryRangeTrace::touched_range_ids),
            Some(vec![10, 12])
        );
        assert_eq!(outer_meta.freshness, Some(report));
    }
}
