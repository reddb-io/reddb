use super::impl_config_secret::seed_storage_deploy_config;
use super::*;
#[cfg(all(feature = "server", not(target_family = "wasm")))]
use crate::auth::browser_token::BrowserTokenAuthority;
use crate::auth::credential_registry::CredentialRegistry;
use crate::auth::oauth::OAuthValidator;
use crate::auth::registry::ConfigRegistry;
use crate::auth::store::AuthStore;
use crate::catalog::CollectionModel;
use crate::physical::CollectionContract;
use crate::replication::ReplicationRole;
use crate::runtime::audit_log::AuditLogger;
use crate::runtime::claim_telemetry::ClaimTelemetryCounters;
use crate::runtime::control_events::{ControlEventConfig, ControlEventLedger, RuntimeLedger};
use crate::runtime::lock_manager::{LockConfig, LockManager};
use crate::runtime::node_load_telemetry::NodeLoadTelemetry;
use crate::runtime::occupancy_sampler::OccupancySampler;
use crate::runtime::query_audit::QueryAuditStream;
use crate::runtime::query_latency_telemetry::QueryLatencyTelemetry;
use crate::runtime::queue_hot_index::QueueHotIndex;
use crate::runtime::queue_telemetry::QueueTelemetryCounters;
use crate::runtime::queue_wait_registry::QueueWaitRegistry;
use crate::runtime::retention_sweeper::RetentionSweeperState;
use crate::runtime::schema_vocabulary::{SchemaVocabulary, VocabHit};
use crate::runtime::stream_coordinator::StreamCoordinator;
use crate::storage::cache::result::MaterializedViewCache;
use crate::storage::cache::sweeper::{BlobCacheSweeper, SweepLimit};
use crate::storage::cache::BlobCacheConfig;
use crate::storage::fdw::ForeignTableRegistry;
use crate::storage::layout::LogDestination;
use crate::storage::memory_budget::MemoryBudget;
use crate::storage::memory_pools::MemoryAccounting;
use crate::storage::query::planner::cache::PlanCache;
use crate::storage::query::unified::UnifiedRecord;
use crate::storage::queue::presence::ConsumerPresenceRegistry;
use crate::storage::unified::store::RecoveryTimings;
use crate::storage::{DeployProfile, EntityData};
use crate::telemetry::slow_query_logger::SlowQueryLogger;
use crate::utils::{HardwareEnvelope, HardwareGovernor};
use std::collections::VecDeque;
use std::sync::atomic::Ordering;

fn scratch_limit_bytes(dir: &std::path::Path) -> Option<u64> {
    if let Some(bytes) = std::env::var("REDDB_TEMP_MAX_BYTES")
        .ok()
        .and_then(|raw| raw.parse::<u64>().ok())
    {
        return (bytes > 0).then_some(bytes);
    }
    #[cfg(not(target_family = "wasm"))]
    {
        let probe = dir.ancestors().find(|path| path.exists())?;
        fs2::available_space(probe).ok().map(|free| free / 4)
    }
    #[cfg(target_family = "wasm")]
    {
        let _ = dir;
        None
    }
}

fn boot_cache_u64(
    store: &crate::storage::UnifiedStore,
    env: &HashMap<String, String>,
    key: &str,
    default: u64,
) -> u64 {
    if let Some(value) = env.get(key).and_then(|value| value.parse::<u64>().ok()) {
        return value;
    }
    match store.get_config(key) {
        Some(reddb_types::Value::UnsignedInteger(value)) => value,
        Some(reddb_types::Value::Integer(value)) => u64::try_from(value).unwrap_or(default),
        Some(reddb_types::Value::Text(value)) => value.parse::<u64>().unwrap_or(default),
        _ => default,
    }
}

pub(crate) fn view_records_to_entities(
    table: &str,
    records: &[UnifiedRecord],
) -> Vec<crate::storage::UnifiedEntity> {
    use std::collections::HashMap;
    let table_arc: std::sync::Arc<str> = std::sync::Arc::from(table);
    let mut out = Vec::with_capacity(records.len());
    for record in records {
        let mut named: HashMap<String, reddb_types::Value> = HashMap::new();
        for (name, value) in record.iter_fields() {
            named.insert(name.to_string(), value.clone());
        }
        let entity = crate::storage::UnifiedEntity::new(
            crate::storage::EntityId::new(0),
            crate::storage::EntityKind::TableRow {
                table: std::sync::Arc::clone(&table_arc),
                row_id: 0,
            },
            EntityData::Row(crate::storage::RowData {
                named: Some(Box::new(named)),
                ..Default::default()
            }),
        );
        out.push(entity);
    }
    out
}

pub(super) fn system_keyed_collection_contract(
    name: &str,
    model: crate::catalog::CollectionModel,
) -> CollectionContract {
    let now = crate::utils::now_unix_millis() as u128;
    CollectionContract {
        name: name.to_string(),
        declared_model: model,
        schema_mode: crate::catalog::SchemaMode::Dynamic,
        origin: crate::physical::ContractOrigin::Implicit,
        version: 1,
        created_at_unix_ms: now,
        updated_at_unix_ms: now,
        vector_index_strategy: crate::catalog::VectorIndexStrategy::Standard,
        ..Default::default()
    }
}

pub(crate) fn table_row_index_fields(
    entity: &crate::storage::unified::entity::UnifiedEntity,
) -> Vec<(String, reddb_types::Value)> {
    let EntityData::Row(row) = &entity.data else {
        return Vec::new();
    };
    if let Some(named) = &row.named {
        return named
            .iter()
            .map(|(name, value)| (name.clone(), value.clone()))
            .collect();
    }
    if let Some(schema) = &row.schema {
        return schema
            .iter()
            .zip(row.columns.iter())
            .map(|(name, value)| (name.clone(), value.clone()))
            .collect();
    }
    Vec::new()
}

#[cfg(windows)]
fn recovery_needs_larger_stack() -> bool {
    let (mut low, mut high) = (0, 0);
    unsafe {
        windows_sys::Win32::System::Threading::GetCurrentThreadStackLimits(&mut low, &mut high);
    }
    high.saturating_sub(low) < 2 * 1024 * 1024
}

impl RedDBRuntime {
    pub fn memory_only() -> RedDBResult<Self> {
        Self::with_options(RedDBOptions::memory_only())
    }
    pub fn in_memory() -> RedDBResult<Self> {
        Self::with_options(RedDBOptions::temporary())
    }
    pub fn flush(&self) -> RedDBResult<()> {
        if let Some(repl) = self.primary_replication() {
            repl.sync_durable_projections()
                .map_err(RedDBError::internal)?;
            repl.flush_dirty_slots();
        }
        let store = self.inner.db.snapshot().store();
        let publication = store.vault_publication_lock.lock();
        let btree_checkpoint = self.index_store_ref().paged_btree_checkpoint();
        self.inner
            .db
            .snapshot()
            .flush_local_only()
            .map_err(RedDBError::internal)?;
        let deferred = store.checkpoint_deferred_rows();
        let retired_btrees = btree_checkpoint.publish(&deferred);
        self.index_store_ref().hash.clear_paged_retired(&deferred);
        drop(publication);
        drop(retired_btrees);
        if let Err(err) = self.assert_remote_write_allowed("flush") {
            tracing::warn!(
                target: "reddb::serverless::lease",
                error = %err,
                "flush: skipping remote upload — lease not held"
            );
            return Ok(());
        }
        self.publish_remote_snapshot()
    }
    pub fn lock_manager(&self) -> std::sync::Arc<LockManager> {
        self.inner.lock_manager.clone()
    }
    pub fn config_registry(&self) -> std::sync::Arc<ConfigRegistry> {
        self.inner.config_registry.clone()
    }
    pub fn query_audit(&self) -> std::sync::Arc<QueryAuditStream> {
        self.inner.query_audit.clone()
    }
    pub fn control_events_require_persistence(&self) -> bool {
        self.inner.control_event_config.require_persistence()
    }
    pub fn control_event_config(&self) -> ControlEventConfig {
        self.inner.control_event_config
    }
    pub fn control_event_ledger(&self) -> Arc<dyn ControlEventLedger> {
        self.inner.control_event_ledger.read().clone()
    }
    #[doc(hidden)]
    pub fn replace_control_event_ledger_for_tests(&self, ledger: Arc<dyn ControlEventLedger>) {
        *self.inner.control_event_ledger.write() = ledger;
    }
    #[inline(never)]
    pub fn with_options(options: RedDBOptions) -> RedDBResult<Self> {
        Self::with_pool(options, ConnectionPoolConfig::default())
    }
    pub fn memory_budget(&self) -> MemoryBudget {
        self.inner.memory_budget
    }
    pub fn hardware_envelope(&self) -> &HardwareEnvelope {
        &self.inner.hardware_envelope
    }
    pub fn auto_tuning_plan(&self) -> crate::utils::AutoTuningPlan {
        self.inner.auto_tuning_plan
    }
    pub fn hardware_governor(&self) -> &HardwareGovernor {
        &self.inner.hardware_governor
    }
    pub(crate) fn queue_hot_index(&self) -> &QueueHotIndex {
        &self.inner.queue_hot_index
    }
    pub fn memory_accounting(&self) -> &MemoryAccounting {
        &self.inner.memory_accounting
    }
    pub fn with_pool(
        options: RedDBOptions,
        pool_config: ConnectionPoolConfig,
    ) -> RedDBResult<Self> {
        Self::with_pool_and_limits(
            options,
            pool_config,
            super::resource_limits::ResourceLimits::from_env(),
        )
    }
    pub(super) fn with_pool_and_limits(
        options: RedDBOptions,
        pool_config: ConnectionPoolConfig,
        resource_limits: super::resource_limits::ResourceLimits,
    ) -> RedDBResult<Self> {
        #[cfg(windows)]
        if options
            .data_path
            .as_ref()
            .is_some_and(|path| path.is_file())
            && recovery_needs_larger_stack()
        {
            return std::thread::Builder::new()
                .name("reddb-recovery".into())
                .stack_size(8 * 1024 * 1024)
                .spawn(move || Self::open_runtime(options, pool_config, resource_limits))
                .map_err(|error| crate::err!(Internal, "start recovery: {error}"))?
                .join()
                .unwrap_or_else(|panic| std::panic::resume_unwind(panic));
        }
        Self::open_runtime(options, pool_config, resource_limits)
    }
    fn open_runtime(
        mut options: RedDBOptions,
        pool_config: ConnectionPoolConfig,
        resource_limits: super::resource_limits::ResourceLimits,
    ) -> RedDBResult<Self> {
        options
            .replication
            .validate_failover_profile()
            .map_err(RedDBError::InvalidConfig)?;
        let lifecycle = crate::runtime::lifecycle::Lifecycle::new();
        let memory_budget = crate::storage::memory_budget::resolve_for_boot(
            options.storage_profile.deploy_profile,
            options.memory_budget_bytes,
        )
        .map_err(RedDBError::invalid_config)?;
        crate::storage::memory_budget::log_resolved_once(&memory_budget);
        let memory_shares = crate::utils::hardware_envelope::resolve_boot_memory_shares(
            memory_budget,
            options.storage_profile.deploy_profile,
        );
        memory_shares.log_once();
        let embedded_single_file = options.storage_profile.deploy_profile
            == DeployProfile::Embedded
            && options.storage_profile.packaging == crate::storage::StoragePackaging::SingleFile;
        let embedded_local_open = embedded_single_file
            && options.replication.role == ReplicationRole::Standalone
            && options.scratch_dir.is_none();
        let embedded_driver = embedded_local_open && options.embedded_driver;
        let force_fsync_probe = std::env::var("REDDB_ENABLE_EMBEDDED_FSYNC_PROBE")
            .ok()
            .is_some_and(|raw| crate::utils::hardware_envelope::parse_env_truthy(&raw));
        let run_fsync_probe = options.mode.is_persistent()
            && !options.read_only
            && (!embedded_local_open || force_fsync_probe);
        let (effective_vcpus, cpu_quota_source, physical_cpus) =
            crate::utils::cgroup_cpu::resolve_effective_vcpus();
        let storage_probe = match options.data_path.as_deref() {
            Some(path) => {
                reddb_file::fs_probe::StorageHardwareProbe::probe_path(path, run_fsync_probe)
            }
            None => reddb_file::fs_probe::StorageHardwareProbe::in_memory(),
        };
        let probed_fs_profile = options
            .data_path
            .is_some()
            .then(|| storage_probe.fs.clone());
        let hardware_envelope = HardwareEnvelope::from_parts(
            effective_vcpus,
            cpu_quota_source,
            physical_cpus,
            memory_budget,
            storage_probe,
        );
        let auto_tuning_plan =
            hardware_envelope.derive_tuning_plan(options.storage_profile.deploy_profile);
        hardware_envelope.log_once(&auto_tuning_plan);
        if options.group_commit.window_ms == 0 && options.group_commit.window_us_override.is_none()
        {
            let effective_window_us = if embedded_local_open
                && !run_fsync_probe
                && hardware_envelope.storage_tier == reddb_file::fs_probe::StorageTier::Ssd
                && probed_fs_profile.as_ref().is_some_and(|fs| fs.is_local)
            {
                0
            } else {
                auto_tuning_plan.group_commit_window_us
            };
            options.group_commit.window_us_override = Some(effective_window_us);
            if effective_window_us >= 1_000 {
                options.group_commit.window_ms = effective_window_us / 1_000;
            }
        }
        if options.wal_lanes.is_none() {
            options.wal_lanes = Some(auto_tuning_plan.wal_lanes);
        }
        if options.wal_prealloc_bytes.is_none() {
            options.wal_prealloc_bytes = Some(auto_tuning_plan.wal_prealloc_bytes);
        }
        if options.group_commit.async_ring_max_bytes == crate::api::DEFAULT_ASYNC_RING_MAX_BYTES {
            let budget_cap = (memory_budget.resolved_bytes / 16)
                .clamp(1024 * 1024, crate::api::DEFAULT_ASYNC_RING_MAX_BYTES);
            options.group_commit.async_ring_max_bytes = budget_cap;
        }
        let claim_scratch = || -> RedDBResult<_> {
            Ok(match (&options.scratch_dir, &options.data_path) {
                (Some(dir), Some(data_path)) => Some(
                    reddb_file::host::ScratchDir::claim(dir, data_path, scratch_limit_bytes(dir))
                        .map_err(|err| {
                        crate::err!(InvalidConfig, "scratch directory {}: {err}", dir.display())
                    })?,
                ),
                (Some(dir), None) => {
                    crate::bail!(
                        InvalidConfig,
                        "scratch directory {} needs a data path",
                        dir.display()
                    )
                }
                (None, _) => None,
            })
        };
        let defer_scratch = !options.create_if_missing
            && options.scratch_dir.is_some()
            && options.data_path.as_deref().is_some_and(|path| {
                crate::storage::existing_store::probe_existing_store(path).is_err()
            });
        let mut scratch_dir = if defer_scratch {
            None
        } else {
            claim_scratch()?
        };
        let mut timings = RecoveryTimings::default();
        let (mut raw_db, fresh_paged_boot) = RedDB::open_with_timings_plan_and_defer(
            &options,
            &mut timings,
            Some((memory_budget, auto_tuning_plan)),
            true,
        )
        .map_err(|err| match err.downcast::<crate::storage::StoreError>() {
            Ok(store_err) => RedDBError::from(*store_err),
            Err(err) => RedDBError::Internal(err.to_string()),
        })?;
        if let Some(restore) = timings.restore_ms {
            lifecycle.set_restore_started_at_ms(restore.start);
            lifecycle.set_restore_ready_at_ms(restore.end);
        }
        if let Some(replay) = timings.wal_replay_ms {
            lifecycle.set_wal_replay_started_at_ms(replay.start);
            lifecycle.set_wal_replay_ready_at_ms(replay.end);
        }
        if defer_scratch {
            scratch_dir = claim_scratch()?;
        }
        if let Some(bytes) = resource_limits.disk_reserve_bytes {
            raw_db.store().set_disk_reserve(bytes);
        }
        let initial_primary = raw_db.replication.take();
        if let Some(primary) = &initial_primary {
            primary.tell_the_disk_room(&raw_db.store());
        }
        let initial_quorum = raw_db.quorum.take();
        let db = Arc::new(raw_db);
        let boot_config = db.store().load_boot_config_snapshot()?;
        let env_config_overrides = crate::runtime::config_overlay::collect_env_overrides();
        let cache_l1_share = memory_shares.blob_cache_l1_bytes();
        let cache_l1_default = u64::try_from(cache_l1_share).unwrap_or(u64::MAX);
        let configured_l1 = usize::try_from(boot_cache_u64(
            db.store().as_ref(),
            &env_config_overrides,
            "cache.blob.l1_bytes_max",
            cache_l1_default,
        ))
        .map_err(|_| RedDBError::invalid_config("cache.blob.l1_bytes_max is too large"))?;
        let configured_l2 = boot_cache_u64(
            db.store().as_ref(),
            &env_config_overrides,
            "cache.blob.l2_bytes_max",
            crate::storage::cache::DEFAULT_BLOB_L2_BYTES_MAX,
        );
        let configured_namespaces = usize::try_from(boot_cache_u64(
            db.store().as_ref(),
            &env_config_overrides,
            "cache.blob.max_namespaces",
            u64::try_from(crate::storage::cache::DEFAULT_BLOB_MAX_NAMESPACES).unwrap_or(u64::MAX),
        ))
        .map_err(|_| RedDBError::invalid_config("cache.blob.max_namespaces is too large"))?;
        crate::bail_if!(
            configured_namespaces == 0,
            RedDBError::invalid_config("cache.blob.max_namespaces must be greater than zero")
        );
        let configured_namespace_bytes = usize::try_from(boot_cache_u64(
            db.store().as_ref(),
            &env_config_overrides,
            "cache.blob.namespace_bytes_max",
            u64::try_from(configured_l1).unwrap_or(u64::MAX),
        ))
        .map_err(|_| RedDBError::invalid_config("cache.blob.namespace_bytes_max is too large"))?;
        crate::bail_if!(
            configured_namespace_bytes == 0,
            RedDBError::invalid_config("cache.blob.namespace_bytes_max must be greater than zero")
        );
        let result_blob_cache_config = BlobCacheConfig::default()
            .with_l1_bytes_max(configured_l1.min(cache_l1_share))
            .with_namespace_bytes_max(
                configured_namespace_bytes
                    .min(configured_l1)
                    .min(cache_l1_share),
            )
            .with_l2_bytes_max(if options.read_only { 0 } else { configured_l2 })
            .with_max_namespaces(configured_namespaces);
        let result_blob_cache = crate::storage::cache::BlobCache::open_with_internal_l2(
            result_blob_cache_config,
            db.store(),
        )
        .map_err(|err| {
            crate::err!(
                Internal,
                "open single-file result Blob Cache failed: {err:?}"
            )
        })?;
        let no_auth_boot = options.no_auth_active();
        let replication_state = super::impl_failover::RuntimeReplicationState::new(
            &options,
            initial_primary,
            initial_quorum,
        )?;
        let write_gate = Arc::new(crate::runtime::write_gate::WriteGate::from_options(
            &options,
        ));
        write_gate.sync_primary_replica_term(replication_state.term_store.cached_term());
        let runtime_ledger = Arc::new(RuntimeLedger::new(db.store()));
        let control_event_ledger: Arc<dyn ControlEventLedger> =
            Arc::clone(&runtime_ledger) as Arc<dyn ControlEventLedger>;
        let (audit_dest, slow_dest) = options
            .resolve_tiered_layout()
            .filter(|_| options.mode.is_persistent() && !options.read_only)
            .map(|(_, paths)| (paths.audit_log_destination, paths.slow_log_destination))
            .unwrap_or((LogDestination::Stderr, LogDestination::Stderr));
        let effective_vcpus = hardware_envelope.effective_vcpus;
        let hardware_governor = Arc::new(HardwareGovernor::for_runtime(
            &hardware_envelope,
            &auto_tuning_plan,
            options.storage_profile.deploy_profile,
            embedded_driver && options.background_work,
        ));
        if let Some(pager) = db.store().pager() {
            pager.configure_read_stream(
                auto_tuning_plan.read_stream_config(
                    crate::storage::engine::PAGE_SIZE,
                    hardware_governor.mode(),
                ),
            );
        }
        let bg_maintenance_low_priority = auto_tuning_plan.bg_maintenance_low_priority;
        #[cfg(feature = "ai")]
        let has_answers = result_blob_cache.namespace_exists(ASK_ANSWER_CACHE_NAMESPACE);
        #[cfg(not(feature = "ai"))]
        let has_answers = false;
        let has_persisted_result_cache =
            has_answers || result_blob_cache.namespace_exists("runtime.result_cache");
        let runtime = Self {
            background_tasks: Some(Arc::new(background_tasks::RuntimeBackgroundTasks::new(
                options.background_work,
            ))),
            inner: Arc::new(RuntimeInner {
                #[cfg(test)]
                short_ways: Default::default(),
                legacy_uuid_conflicts: Default::default(),
                functions: parking_lot::RwLock::new(
                    super::function_catalog::FunctionCatalog::load(&db)?,
                ),
                db: crate::replication::swap_db::SwapDb::from_arc(Arc::clone(&db)),
                layout: PhysicalLayout::from_options(&options),
                embedded_single_file,
                memory_budget,
                hardware_envelope,
                auto_tuning_plan,
                hardware_governor,
                memory_accounting: Arc::new(MemoryAccounting::from_shares(
                    memory_budget,
                    memory_shares,
                )),
                memory_reservations: parking_lot::Mutex::new(
                    super::memory_admission::MemoryReservations::default(),
                ),
                memory_line: Default::default(),
                memory_count: super::memory_accounting::LastCount::default(),
                probe_answers: Default::default(),
                room_on_disk: Default::default(),
                last_accounting_fingerprint: AtomicU64::new(0),
                accounting_has_pending_reservations: std::sync::atomic::AtomicBool::new(false),
                mvcc_maintenance: parking_lot::Mutex::new(Default::default()),
                indices: IndexCatalog::register_default_vector_graph(
                    options.has_capability(crate::api::Capability::Table),
                    options.has_capability(crate::api::Capability::Graph),
                ),
                pool_config,
                pool: Mutex::new(PoolState::default()),
                execution_admission: parking_lot::RwLock::new(
                    crate::transport::execution_admission::ExecutionAdmission::from_tuning_plan(
                        &auto_tuning_plan,
                    ),
                ),
                execution_watchdog: Default::default(),
                execution_queue_timeout_ms: AtomicU64::new(30_000),
                started_at_unix_ms: SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_millis(),
                probabilistic: super::probabilistic_store::ProbabilisticStore::new(),
                index_store: super::index_store::IndexStore::new(),
                batch_insert_config: super::batch_insert::BatchInsertConfig::from_env(),
                cdc: crate::replication::cdc::CdcBuffer::new(
                    options
                        .cdc_buffer_capacity
                        .or_else(|| {
                            std::env::var("REDDB_CDC_BUFFER_CAPACITY")
                                .ok()
                                .and_then(|raw| raw.trim().parse::<usize>().ok())
                        })
                        .unwrap_or(match options.storage_profile.deploy_profile {
                            DeployProfile::Embedded | DeployProfile::Serverless => 16_384,
                            DeployProfile::PrimaryReplica | DeployProfile::Cluster => 100_000,
                        }),
                ),
                checkpoint_projection_stats: super::CheckpointProjectionStats::default(),
                scrub_state: parking_lot::Mutex::new(super::ScrubRuntimeState::default()),
                checkpoint_columnar_emission_budget_chunks: options
                    .checkpoint_columnar_emission_budget_chunks,
                columnar_projection_size_floor_rows: options.columnar_projection_size_floor_rows,
                sealed_series: Default::default(),
                backup_scheduler: crate::replication::scheduler::BackupScheduler::new(3600),
                query_cache: parking_lot::RwLock::new(PlanCache::new(1000)),
                fast_point_lookup_cache: parking_lot::RwLock::new(HashMap::new()),
                fast_range_limit_cache: parking_lot::RwLock::new(HashMap::new()),
                fast_param_insert_cache: parking_lot::RwLock::new(HashMap::new()),
                fast_param_update_cache: parking_lot::RwLock::new(HashMap::new()),
                runtime_cache_id: {
                    static NEXT_RUNTIME_CACHE_ID: std::sync::atomic::AtomicU64 =
                        std::sync::atomic::AtomicU64::new(1);
                    NEXT_RUNTIME_CACHE_ID.fetch_add(1, Ordering::Relaxed)
                },
                result_blob_cache,
                result_cache_format_lock: parking_lot::Mutex::new(()),
                result_blob_promotion: parking_lot::Mutex::new(()),
                result_blob_entries: parking_lot::RwLock::new((
                    HashMap::new(),
                    VecDeque::new(),
                    has_persisted_result_cache,
                    0,
                    HashSet::new(),
                    None,
                    db.store().result_cache_epoch().unwrap_or(0),
                )),
                #[cfg(feature = "ai")]
                ask_threads: Default::default(),
                #[cfg(feature = "ai")]
                ask_answer_cache_entries: parking_lot::RwLock::new((
                    HashSet::new(),
                    VecDeque::new(),
                )),
                result_cache_hits: std::sync::atomic::AtomicU64::new(0),
                result_cache_misses: std::sync::atomic::AtomicU64::new(0),
                result_cache_evictions: std::sync::atomic::AtomicU64::new(0),
                result_cache_revision: std::sync::atomic::AtomicU64::new(0),
                result_cache_populated: std::sync::atomic::AtomicBool::new(
                    has_persisted_result_cache,
                ),
                #[cfg(feature = "ai")]
                ask_daily_spend: parking_lot::RwLock::new(HashMap::new()),
                queue_message_locks: parking_lot::RwLock::new(HashMap::new()),
                rmw_locks: RmwLockTable::new(),
                row_reservations: Default::default(),
                planner_dirty_tables: parking_lot::RwLock::new(HashSet::new()),
                #[cfg(all(feature = "server", not(target_family = "wasm")))]
                ec_registry: Arc::new(crate::ec::config::EcRegistry::new()),
                #[cfg(all(feature = "server", not(target_family = "wasm")))]
                ec_pending_sizes: Default::default(),
                config_registry: Arc::new(ConfigRegistry::new()),
                #[cfg(all(feature = "server", not(target_family = "wasm")))]
                ec_worker: crate::ec::worker::EcWorker::new(),
                auth_store: parking_lot::RwLock::new(None),
                auth_store_present: std::sync::atomic::AtomicBool::new(false),
                oauth_validator: parking_lot::RwLock::new(None),
                #[cfg(all(feature = "server", not(target_family = "wasm")))]
                browser_token_authority: parking_lot::RwLock::new(None),
                views: Default::default(),
                altered_views: parking_lot::Mutex::new(HashSet::new()),
                materialized_views: parking_lot::RwLock::new(MaterializedViewCache::new()),
                view_scheduler: Default::default(),
                retention_sweeper: parking_lot::RwLock::new(RetentionSweeperState::new()),
                transaction_state: crate::runtime::transaction_state::TransactionState::new(),
                lock_manager: Arc::new({
                    let timeout_ms = env_config_overrides
                        .get("concurrency.locking.deadlock_timeout_ms")
                        .and_then(|raw| raw.parse::<u64>().ok())
                        .unwrap_or_else(|| {
                            match crate::runtime::config_matrix::default_for(
                                "concurrency.locking.deadlock_timeout_ms",
                            ) {
                                Some(crate::serde_json::Value::Number(n)) => n as u64,
                                _ => 5000,
                            }
                        });
                    let cfg = LockConfig {
                        default_timeout: std::time::Duration::from_millis(timeout_ms),
                        ..Default::default()
                    };
                    LockManager::new(cfg)
                }),
                env_config_overrides,
                rls_policies: parking_lot::RwLock::new(HashMap::new()),
                rls_enabled_tables: parking_lot::RwLock::new(HashSet::new()),
                rls_enabled_count: std::sync::atomic::AtomicUsize::new(0),
                rls_subquery_policies: std::sync::atomic::AtomicBool::new(false),
                rls_requires_policy: parking_lot::RwLock::new(HashSet::new()),
                masked_tables: parking_lot::RwLock::new(HashMap::new()),
                masked_tables_count: std::sync::atomic::AtomicUsize::new(0),
                foreign_tables: Arc::new(ForeignTableRegistry::with_builtins()),
                pending_tombstones: parking_lot::RwLock::new(HashMap::new()),
                pending_versioned_updates: parking_lot::RwLock::new(HashMap::new()),
                pending_queue_dedup: parking_lot::RwLock::new(HashMap::new()),
                pending_queue_changes: parking_lot::RwLock::new(HashMap::new()),
                pending_kv_watch_events: parking_lot::RwLock::new(HashMap::new()),
                pending_kv_keys: parking_lot::RwLock::new(HashMap::new()),
                pending_vault_writes: parking_lot::RwLock::new(HashMap::new()),
                pending_store_wal_actions: parking_lot::RwLock::new(HashMap::new()),
                pending_logical_records: parking_lot::Mutex::new(HashMap::new()),
                pending_changes: parking_lot::Mutex::new(HashMap::new()),
                pending_commit_policies: parking_lot::Mutex::new(HashMap::new()),
                pending_commit_policies_count: std::sync::atomic::AtomicUsize::new(0),
                logical_publication: parking_lot::ReentrantMutex::new(()),
                logical_sending: parking_lot::ReentrantMutex::new(()),
                logical_allocated_lsn: std::sync::atomic::AtomicU64::new(0),
                pending_outbox_lsns: parking_lot::Mutex::new(std::collections::BTreeSet::new()),
                changes_to_announce: std::sync::atomic::AtomicU64::new(0),
                pending_outbox_cv: parking_lot::Condvar::new(),
                outbox_tracker: parking_lot::Mutex::new(
                    transactional_replication::PrimaryOutboxTracker::default(),
                ),
                pending_claim_locks: parking_lot::RwLock::new(HashMap::new()),
                queue_wait_registry: std::sync::Arc::new(QueueWaitRegistry::new()),
                stream_coordinator: std::sync::Arc::new(StreamCoordinator::new()),
                queue_hot_index: std::sync::Arc::new(QueueHotIndex::new(
                    memory_budget.resolved_bytes,
                    effective_vcpus,
                    options.storage_profile.deploy_profile,
                )),
                pending_queue_wakes: parking_lot::RwLock::new(HashMap::new()),
                tenant_tables: parking_lot::RwLock::new(HashMap::new()),
                ddl_epoch: std::sync::atomic::AtomicU64::new(0),
                write_gate,
                commit_settings: crate::replication::commit_policy::CommitSettings::from_env(),
                lifecycle,
                resource_limits,
                query_budget_slots: AtomicU64::new(0),
                audit_log: if !options.mode.is_persistent() {
                    Arc::new(AuditLogger::stderr())
                } else {
                    let data_path = if embedded_single_file || options.read_only {
                        reddb_file::host::temp_dir()
                            .join("reddb-embedded-runtime")
                            .join(format!("audit-{}", crate::crypto::uuid::Uuid::new_v4()))
                    } else {
                        options
                            .data_path
                            .clone()
                            .unwrap_or_else(|| reddb_file::host::temp_dir().join("reddb"))
                    };
                    if !matches!(audit_dest, LogDestination::File(_))
                        && (embedded_single_file
                            || options.read_only
                            || options
                                .metadata
                                .contains_key(crate::api::EPHEMERAL_RUNTIME_METADATA_KEY))
                    {
                        let audit_path = reddb_file::layout::sibling_path(
                            &data_path,
                            &reddb_file::layout::sidecar_file_name(&data_path, "audit.log"),
                        );
                        Arc::new(AuditLogger::with_path(audit_path))
                    } else {
                        Arc::new(AuditLogger::for_destination(&audit_dest, &data_path))
                    }
                },
                control_event_ledger: parking_lot::RwLock::new(control_event_ledger),
                runtime_ledger,
                control_event_config: options.control_events,
                query_audit: Arc::new(QueryAuditStream::new(
                    db.store(),
                    options.query_audit.clone(),
                )),
                lease_lifecycle: std::sync::OnceLock::new(),
                serverless_wal_archive: std::sync::OnceLock::new(),
                #[cfg(all(feature = "server", not(target_family = "wasm")))]
                routing_primary_endpoints: parking_lot::RwLock::new(Default::default()),
                #[cfg(all(feature = "server", not(target_family = "wasm")))]
                volume_observations: Default::default(),
                replica_apply_metrics: std::sync::LazyLock::new(Default::default),
                replica_relay_materialization: parking_lot::ReentrantMutex::new(()),
                #[cfg(all(feature = "server", not(target_family = "wasm")))]
                replica_link_metrics: std::sync::LazyLock::new(Default::default),
                replica_watermark_signal: std::sync::LazyLock::new(Default::default),
                replication_state,
                quota_bucket: crate::runtime::quota_bucket::QuotaBucket::from_env(),
                schema_vocabulary: parking_lot::RwLock::new(SchemaVocabulary::new()),
                #[cfg(feature = "ai")]
                description_enrichment: parking_lot::Mutex::new(Default::default()),
                slow_query_logger: {
                    let server_logs = options
                        .scratch_dir
                        .as_ref()
                        .and(options.data_path.as_deref())
                        .and_then(|data_path| {
                            reddb_file::layout::audit_log_path_in(
                                &reddb_file::layout::support_dir_for(data_path),
                            )
                            .parent()
                            .map(std::path::Path::to_path_buf)
                        });
                    let fallback_dir = if let Some(server_logs) = server_logs {
                        server_logs
                    } else if embedded_single_file || options.read_only {
                        reddb_file::host::temp_dir()
                            .join("reddb-embedded-runtime")
                            .join(format!("slow-{}", reddb_file::host::instance_id()))
                    } else {
                        options
                            .data_path
                            .as_ref()
                            .and_then(|p| p.parent().map(std::path::PathBuf::from))
                            .unwrap_or_else(|| reddb_file::host::temp_dir().join("reddb"))
                    };
                    let threshold_ms = std::env::var("RED_SLOW_QUERY_THRESHOLD_MS")
                        .ok()
                        .and_then(|s| s.parse::<u64>().ok())
                        .unwrap_or(1000);
                    let sample_pct = std::env::var("RED_SLOW_QUERY_SAMPLE_PCT")
                        .ok()
                        .and_then(|s| s.parse::<u8>().ok())
                        .unwrap_or(100);
                    SlowQueryLogger::for_destination(
                        &slow_dest,
                        &fallback_dir,
                        threshold_ms,
                        sample_pct,
                    )
                },
                slow_query_store: crate::telemetry::slow_query_store::SlowQueryStore::new(
                    crate::telemetry::slow_query_store::DEFAULT_CAP,
                ),
                kv_stats: crate::runtime::KvStatsCounters::default(),
                metrics_ingest_stats: crate::runtime::MetricsIngestCounters::default(),
                last_rollups: parking_lot::Mutex::new(None),
                reconciled_rollups: parking_lot::Mutex::new(std::collections::HashMap::new()),
                metrics_tenant_activity_stats:
                    crate::runtime::MetricsTenantActivityCounters::default(),
                claim_telemetry: Arc::new(ClaimTelemetryCounters::default()),
                queue_telemetry: Arc::new(QueueTelemetryCounters::default()),
                query_latency_telemetry: Arc::new(QueryLatencyTelemetry::default()),
                occupancy_sampler: Arc::new(OccupancySampler::new()),
                node_load_telemetry: Arc::new(NodeLoadTelemetry::default()),
                queue_presence: Arc::new(ConsumerPresenceRegistry::new()),
                topology_init: Default::default(),
                #[cfg(feature = "ai")]
                ai_transport: Default::default(),
                vector_introspection: std::sync::LazyLock::new(Default::default),
                kv_tag_index: crate::runtime::KvTagIndex::default(),
                chain_tip_cache: parking_lot::Mutex::new(HashMap::new()),
                chain_integrity_broken: parking_lot::Mutex::new(HashMap::new()),
                integrity_tombstones: parking_lot::Mutex::new(Vec::new()),
                integrity_tombstones_state: std::sync::atomic::AtomicU8::new(0),
                #[cfg(all(feature = "server", not(target_family = "wasm")))]
                has_cluster_coordinator: std::sync::atomic::AtomicBool::new(false),
                #[cfg(all(feature = "server", not(target_family = "wasm")))]
                cluster_coordinator: parking_lot::RwLock::new(None),
                #[cfg(all(test, feature = "server", not(target_family = "wasm")))]
                fast_lookup_sim_hook: parking_lot::Mutex::new(None),
                #[cfg(not(test))]
                background_tasks_ref: std::sync::OnceLock::new(),
                #[cfg(not(test))]
                count_projection_worker_started: std::sync::atomic::AtomicBool::new(false),
                _scratch_dir: scratch_dir,
            }),
        };
        #[cfg(not(test))]
        if let Some(tasks) = runtime.background_tasks.as_ref() {
            let _ = runtime
                .inner
                .background_tasks_ref
                .set(Arc::downgrade(tasks));
        }
        runtime.install_hash_candidate_admission();
        crate::telemetry::operator_event::install_global_audit_sink(Arc::clone(
            &runtime.inner.audit_log,
        ));
        runtime
            .inner
            .slow_query_logger
            .attach_store(Arc::clone(&runtime.inner.slow_query_store));
        if options.mode.is_persistent() {
            if let (Some(data_path), Some(fs_profile)) =
                (options.data_path.as_deref(), probed_fs_profile.as_ref())
            {
                tracing::info!(
                    target: "reddb::storage::fs",
                    path = %data_path.display(),
                    fs = %fs_profile.summary(),
                    "probed backing filesystem"
                );
                for warning in fs_profile.diagnostic_warnings() {
                    tracing::warn!(
                        target: "reddb::storage::fs",
                        path = %data_path.display(),
                        fs = %fs_profile.kind,
                        "{warning}"
                    );
                }
            }
        }
        let primary_repl = runtime.primary_replication();
        let inherited_replication_lsn = if primary_repl.is_some() {
            let promotion_lsn = runtime
                .primary_replica_timeline_history()?
                .and_then(|history| history.entries.last().map(|entry| entry.fork_lsn))
                .unwrap_or(0);
            runtime
                .config_u64("replication.last_applied_lsn", 0)
                .max(promotion_lsn)
        } else {
            0
        };
        let restored_cdc_lsn = primary_repl
            .as_ref()
            .map(|repl| {
                repl.logical_wal_spool
                    .as_ref()
                    .map(|spool| spool.current_lsn())
                    .unwrap_or(0)
            })
            .unwrap_or(0)
            .max(runtime.config_u64("timeline.last_archived_lsn", 0))
            .max(inherited_replication_lsn);
        runtime.inner.cdc.set_current_lsn(restored_cdc_lsn);
        runtime
            .inner
            .logical_allocated_lsn
            .store(restored_cdc_lsn, Ordering::Release);
        runtime.rehydrate_snapshot_xid_floor()?;
        runtime.rehydrate_vcs_snapshot_pins()?;
        runtime.hydrate_table_masking_from_contracts();
        runtime.forget_dropped_hypertables();
        assert!(runtime
            .inner
            .db
            .snapshot()
            .runtime
            .set(super::WeakRuntime(Arc::downgrade(&runtime.inner)))
            .is_ok());
        assert!(
            runtime
                .inner
                .db
                .snapshot()
                .store()
                .snapshot_manager
                .set(runtime.snapshot_manager())
                .is_ok(),
            "a new runtime owns the store transaction outcomes"
        );
        let deferred_system_contracts = runtime
            .bootstrap_system_keyed_collections_with_defer(fresh_paged_boot)
            .map_err(|err| crate::err!(Internal, "bootstrap system collections: {err}"))?;
        runtime.rehydrate_declared_column_schemas();
        runtime.rehydrate_fts_indexes()?;
        super::control_event_index::prepare(&runtime)?;
        super::queue_storage_index::prepare(&runtime)?;
        super::stream_storage_index::prepare(&runtime)?;
        runtime.rehydrate_runtime_index_registry()?;
        runtime.rehydrate_kv_tags()?;
        runtime
            .load_probabilistic_state_with_config(&boot_config)
            .map_err(|err| crate::err!(Internal, "load probabilistic state: {err}"))?;
        runtime.rehydrate_tenant_tables_with_config(&boot_config)?;
        runtime.warn_about_foreign_key_tenancy();
        runtime.rehydrate_primary_key_indexes();
        runtime
            .db()
            .store()
            .publish_secondary_indices_missed_by_replay();
        runtime.rehydrate_materialized_view_descriptors()?;
        runtime.recover_store_forks()?;
        if let Some(repl) = runtime.primary_replication() {
            repl.wal_buffer.set_current_lsn(restored_cdc_lsn);
            if let Some(spool) = &repl.logical_wal_spool {
                spool.restore_lsn_floor(restored_cdc_lsn);
            }
        }
        runtime.recover_transactional_replication()?;
        runtime.publish_all_table_rules()?;
        if options.mode.is_persistent() {
            runtime.heal_legacy_uuid_unique()?;
            runtime.move_old_sketches()?;
            runtime.repair_keyword_indexes();
        }
        if matches!(options.replication.role, ReplicationRole::Replica { .. }) {
            let replica_id = runtime.replication_replica_id();
            if !replica_id.is_empty() {
                runtime.validate_replica_relay_history(&replica_id)?;
            }
        }
        let needs_final_boot_publish = fresh_paged_boot || !deferred_system_contracts.is_empty();
        let overlay_written = {
            let store = runtime.inner.db.snapshot().store();
            let config_already_seeded = store
                .get_collection("red.config")
                .map(|m| m.count())
                .unwrap_or(0)
                > 10;
            let write_system_info = !embedded_single_file
                || !config_already_seeded
                || boot_config.get("system.os").is_none();
            let written = store
                .with_non_data_publication(|| {
                    store.with_batched_config_seed_mode(!needs_final_boot_publish, || {
                        if write_system_info {
                            let sys = SystemInfo::collect();
                            store.set_config_tree(
                                "system",
                                &crate::serde_json::json!({
                                    "pid": sys.pid,
                                    "cpu_cores": sys.cpu_cores,
                                    "total_memory_bytes": sys.total_memory_bytes,
                                    "available_memory_bytes": sys.available_memory_bytes,
                                    "os": sys.os,
                                    "arch": sys.arch,
                                    "hostname": sys.hostname,
                                    "started_at": SystemTime::now()
                                        .duration_since(UNIX_EPOCH)
                                        .unwrap_or_default()
                                        .as_millis() as u64
                                }),
                            );
                        }
                        if !config_already_seeded {
                    #[cfg(feature = "ai")]
                    let default_ai_model = crate::ai::DEFAULT_OPENAI_PROMPT_MODEL;
                    #[cfg(not(feature = "ai"))]
                    let default_ai_model = "gpt-4o-mini";
                    store.set_config_tree("ai", &crate::json!({
                        "default": crate::json!({
                            "provider": "openai",
                            "model": default_ai_model
                        }),
                        "max_embedding_inputs": 256,
                        "max_prompt_batch": 256,
                        "timeout": crate::json!({ "connect_secs": 10, "read_secs": 90, "write_secs": 30 })
                    }));
                    store.set_config_tree(
                        "server",
                        &crate::json!({
                            "max_scan_limit": 1000,
                            "max_body_size": 1048576,
                            "read_timeout_ms": 5000,
                            "write_timeout_ms": 5000
                        }),
                    );
                    store.set_config_tree(
                        "storage",
                        &crate::json!({
                            "page_size": 4096,
                            "page_cache_capacity": 100000,
                            "auto_checkpoint_pages": 1000,
                            "snapshot_retention": 16,
                            "verify_checksums": true,
                            "segment": crate::json!({
                                "max_entities": 100000,
                                "max_bytes": 268435456_u64,
                                "compression_level": 6
                            }),
                            "hnsw": crate::json!({ "m": 16, "ef_construction": 100, "ef_search": 50 }),
                            "ivf": crate::json!({ "n_lists": 100, "n_probes": 10 }),
                            "bm25": crate::json!({ "k1": 1.2, "b": 0.75 })
                        }),
                    );
                    store.set_config_tree(
                        "search",
                        &crate::json!({
                            "rag": crate::json!({
                                "max_chunks_per_source": 10,
                                "max_total_chunks": 25,
                                "similarity_threshold": 0.8,
                                "graph_depth": 2,
                                "min_relevance": 0.3
                            }),
                            "fusion": crate::json!({
                                "vector_weight": 0.5,
                                "graph_weight": 0.3,
                                "table_weight": 0.2,
                                "dedup_threshold": 0.85
                            })
                        }),
                    );
                    store.set_config_tree(
                        "auth",
                        &crate::json!({
                            "enabled": false,
                            "session_ttl_secs": 3600,
                            "require_auth": false
                        }),
                    );
                    store.set_config_tree(
                        "query",
                        &crate::json!({
                            "connection_pool": crate::json!({ "max_connections": 64, "max_idle": 16 }),
                            "max_recursion_depth": 1000
                        }),
                    );
                    store.set_config_tree(
                        "indexes",
                        &crate::json!({
                            "auto_select": true,
                            "bloom_filter": crate::json!({
                                "enabled": true,
                                "false_positive_rate": 0.01,
                                "prune_on_scan": true
                            }),
                            "hash": crate::json!({ "enabled": true }),
                            "bitmap": crate::json!({ "enabled": true, "max_cardinality": 1000 }),
                            "spatial": crate::json!({ "enabled": true })
                        }),
                    );
                    store.set_config_tree(
                        "probabilistic",
                        &crate::json!({
                            "hll_registers": 16384,
                            "sketch_default_width": 1000,
                            "sketch_default_depth": 5,
                            "filter_default_capacity": 100000
                        }),
                    );
                    store.set_config_tree(
                        "timeseries",
                        &crate::json!({
                            "default_chunk_size": 1024,
                            "compression": crate::json!({
                                "timestamps": "delta_of_delta",
                                "values": "gorilla_xor"
                            }),
                            "default_retention_days": 0
                        }),
                    );
                    store.set_config_tree(
                        "queue",
                        &crate::json!({
                            "default_max_size": 0,
                            "default_max_attempts": 3,
                            "visibility_timeout_ms": 30000,
                            "consumer_idle_timeout_ms": 60000
                        }),
                    );
                    store.set_config_tree(
                        "backup",
                        &crate::json!({
                            "enabled": false,
                            "interval_secs": 3600,
                            "backend": "local"
                        }),
                    );
                    store.set_config_tree(
                        "wal",
                        &crate::json!({
                            "archive": crate::json!({
                                "enabled": false,
                                "retention_hours": 168
                            })
                        }),
                    );
                    store.set_config_tree(
                        "cdc",
                        &crate::json!({
                            "enabled": true,
                            "buffer_size": 100000
                        }),
                    );
                    store.set_config_tree(
                        "secret",
                        &crate::json!({
                            "auto_encrypt": true,
                            "auto_decrypt": true
                        }),
                    );
                }
                let deploy_matches = {
                    let sel = options.storage_profile;
                    let str_eq = |key: &str, expected: &str| {
                        matches!(
                            boot_config.get(key),
                            Some(reddb_types::Value::Text(ref v)) if v.as_ref() == expected
                        )
                    };
                    let int_eq = |key: &str, expected: u64| {
                        matches!(
                            boot_config.get(key),
                            Some(reddb_types::Value::UnsignedInteger(v)) if *v == expected
                        ) || matches!(
                            boot_config.get(key),
                            Some(reddb_types::Value::Integer(v)) if u64::try_from(*v).ok() == Some(expected)
                        )
                    };
                    let bool_eq = |key: &str, expected: bool| {
                        matches!(
                            boot_config.get(key),
                            Some(reddb_types::Value::Boolean(v)) if *v == expected
                        )
                    };
                    str_eq("storage.deploy.profile", sel.deploy_profile.as_str())
                        && str_eq("storage.deploy.packaging", sel.packaging.as_str())
                        && str_eq("storage.deploy.preset", sel.preset_name())
                        && int_eq("storage.deploy.replica_count", u64::from(sel.replica_count))
                        && bool_eq("storage.deploy.managed_backup", sel.managed_backup)
                        && bool_eq("storage.deploy.wal_retention", sel.wal_retention)
                };
                if !deploy_matches {
                    seed_storage_deploy_config(store.as_ref(), options.storage_profile);
                }
                let vcs_seeded = boot_config.get("vcs.default_branch").is_some();
                if !vcs_seeded {
                    store.set_config_tree(
                        crate::application::vcs_collections::CONFIG_NAMESPACE,
                        &crate::json!({
                            "default_branch": "main",
                            "author": crate::json!({
                                "name": "reddb",
                                "email": "reddb@localhost"
                            }),
                            "protected_branches": crate::json!(["main"]),
                            "closure": crate::json!({
                                "enabled": true,
                                "lazy": true
                            }),
                            "merge": crate::json!({
                                "default_strategy": "auto",
                                "fast_forward": true
                            })
                        }),
                    );
                }
                let overlay_path = crate::runtime::config_overlay::config_file_path();
                let overlay_written = crate::runtime::config_overlay::apply_config_file(
                    store.as_ref(),
                    &overlay_path,
                    !config_already_seeded,
                );
                runtime.seed_initial_durability_in_batch();
                if config_already_seeded
                    && deploy_matches
                    && vcs_seeded
                    && overlay_written == 0
                    && boot_config.get("durability.mode").is_some()
                {
                    crate::runtime::config_matrix::heal_critical_keys_with_snapshot(
                        store.as_ref(),
                        &boot_config,
                    );
                } else {
                    crate::runtime::config_matrix::heal_critical_keys(store.as_ref());
                }
                overlay_written
                })
            })
            .map_err(RedDBError::from)?;
            let mut deferred_system_contracts = deferred_system_contracts;
            if needs_final_boot_publish {
                let db = runtime.inner.db.snapshot();
                if !db.options().read_only {
                    if let (_, Some(contract)) = runtime.pending_control_events_retention_contract()
                    {
                        deferred_system_contracts.push(contract);
                    }
                }
                db.persist_metadata_with_contracts(&deferred_system_contracts)
                    .map_err(|err| crate::err!(Internal, "persist initial metadata: {err}"))?;
            }
            let lehman_yao = runtime.config_bool("storage.btree.lehman_yao", true);
            crate::storage::engine::btree::lehman_yao::set_enabled(lehman_yao);
            if lehman_yao {
                tracing::info!(
                    "storage.btree.lehman_yao=true — lock-free concurrent descent enabled"
                );
            }
            written
        };
        if let Err(err) = runtime.apply_control_events_retention() {
            tracing::warn!(
                target: "reddb::control_events",
                "could not apply control_events.retention: {err}"
            );
        }
        runtime.apply_execution_admission_reserve_config();
        runtime.apply_dashboard_dedupe_config();
        if runtime.mvcc_follower_read_retention_ms() > 0 {
            runtime
                .inner
                .db
                .snapshot()
                .store()
                .set_hlc_stamping_enabled(true);
        }
        runtime.use_saved_durability()?;
        {
            let store = runtime.inner.db.snapshot().store();
            for name in crate::application::vcs_collections::ALL {
                let _ = store.get_or_create_collection(*name);
            }
        }
        {
            let store = runtime.inner.db.snapshot().store();
            for name in crate::application::migration_collections::ALL {
                let _ = store.get_or_create_collection(*name);
            }
        }
        let startup = options.startup_policy;
        if startup
            .overrides
            .graph
            .unwrap_or(startup.policy)
            .prepare(|| options.prepare_topology && !embedded_driver)
        {
            let _ = crate::application::topology_collections::ensure(&runtime);
        }
        #[cfg(feature = "ai")]
        if startup
            .overrides
            .ai
            .unwrap_or(startup.policy)
            .prepare(|| has_answers)
        {
            ai::transport::AiTransport::from_runtime(&runtime);
        }
        #[cfg(not(feature = "ai"))]
        let _ = has_answers;
        let vector = startup.overrides.vector.unwrap_or(startup.policy);
        if options.has_capability(crate::api::Capability::Vector)
            && vector.prepare(|| {
                runtime
                    .db()
                    .store()
                    .physical_file_header()
                    .is_some_and(|h| h.vector_artifact_page != 0)
            })
        {
            runtime.db().vector_sq8_cache();
            std::sync::LazyLock::force(&runtime.inner.vector_introspection);
        }
        runtime.prepare_paged_counts()?;
        runtime.list_chunks_of_recovered_rows();
        runtime.revalidate_sealed_projections(super::impl_timeseries::ProjectionRefresh::Reopen);
        if no_auth_boot {
            use crate::runtime::control_events::{
                ActorRef, ControlEvent, ControlEventCtx, EventKind, Outcome,
            };
            let ledger = std::sync::Arc::clone(&runtime.inner.control_event_ledger.read());
            let ctx = ControlEventCtx {
                actor: ActorRef::System("boot"),
                scope: None,
                request_id: None,
                trace_id: None,
            };
            let event = ControlEvent {
                kind: EventKind::AuthDisabled,
                outcome: Outcome::Allowed,
                action: std::borrow::Cow::Borrowed("auth.disabled"),
                resource: Some("server".into()),
                reason: Some("--no-auth / --dev".into()),
                matched_policy_id: None,
                fields: std::collections::HashMap::new(),
            };
            if let Err(err) = ledger.emit(&ctx, event) {
                tracing::warn!(
                    target: "reddb::security",
                    error = %err,
                    "could not record the auth-disabled boot in the control-event ledger"
                );
            }
        }
        {
            let weak = Arc::downgrade(&runtime.inner);
            let retention_interval = std::time::Duration::from_millis(500);
            runtime
                .background_tasks
                .as_ref()
                .expect("foreground runtime")
                .spawn(
                    std::thread::Builder::new()
                        .name("reddb-maintenance".into())
                        .stack_size(8 * 1024 * 1024),
                    move |stopped| {
                        if bg_maintenance_low_priority {
                            crate::utils::apply_background_thread_priority();
                        }
                        let tick = std::time::Duration::from_millis(200);
                        let work_interval = std::time::Duration::from_secs(60);
                        let mut last_work = std::time::Instant::now();
                        let mut last_retention = std::time::Instant::now();
                        #[cfg(all(feature = "server", not(target_family = "wasm")))]
                        let (mut retry_checkpoint, mut next_delta) = (std::time::Instant::now(), None);
                        #[cfg(all(feature = "server", not(target_family = "wasm")))]
                        let mut pending_checkpoint = None;
                        let mut allocator_pressure =
                            super::allocator_pressure::AllocatorPressure::default();
                        loop {
                            std::thread::park_timeout(tick);
                            if stopped.load(AtomicOrdering::Acquire) {
                                break;
                            }
                            let Some(inner) = weak.upgrade() else {
                                break;
                            };
                            if last_work.elapsed() >= work_interval {
                                let _stats = inner.db.snapshot().store().context_index().stats();
                                last_work = std::time::Instant::now();
                            }
                            let rt = RedDBRuntime {
                                background_tasks: None,
                                inner,
                            };
                            let budget_bytes = rt.memory_accounting().budget().resolved_bytes;
                            let mem_util_ratio = if budget_bytes > 0 {
                                rt.memory_accounting().total_used_bytes() as f64
                                    / budget_bytes as f64
                            } else {
                                0.0
                            };
                            if let Some(posture) = rt.hardware_governor().tick_live(mem_util_ratio) {
                                rt.memory_accounting().apply_governor_posture(
                                    posture.elastic_reserve_bp,
                                    posture.pause_elastic_borrowing,
                                );
                                if let Some(pager) = rt.db().store().pager() {
                                    pager.set_readahead_ceiling(
                                        rt.auto_tuning_plan()
                                            .effective_readahead_distance(posture.mode),
                                    );
                                }
                            }
                            rt.try_reclaim_history_burst();
                            if !rt.hardware_governor().should_shed_background() {
                                rt.checkpoint_for_waiting_reclaim();
                            }
                            #[cfg(all(feature = "server", not(target_family = "wasm")))]
                            if let Some(coord) = rt.cluster_coordinator() {
                                use super::memory_admission::CLUSTER_DELTA_ROWS;
                                let threshold = next_delta.get_or_insert_with(|| {
                                    let peers = coord.config().data_peers_sorted();
                                    let rank = peers
                                        .iter()
                                        .position(|p| p.node_id == coord.node_id())
                                        .unwrap_or(0);
                                    CLUSTER_DELTA_ROWS / 2
                                        + CLUSTER_DELTA_ROWS * rank / peers.len().max(1)
                                });
                                if std::time::Instant::now() >= retry_checkpoint {
                                    match rt.checkpoint_cluster_delta(
                                        *threshold,
                                        &mut pending_checkpoint,
                                        || coord.checkpoint_quiet_period(),
                                    ) {
                                        Ok(true) => *threshold = CLUSTER_DELTA_ROWS,
                                        Ok(false) => {}
                                        Err(error) => {
                                            tracing::warn!(%error, "cluster background checkpoint failed");
                                            retry_checkpoint = std::time::Instant::now()
                                                + std::time::Duration::from_secs(30);
                                        }
                                    }
                                }
                            }
                            allocator_pressure.tick(&rt);
                            rt.tick_memory_line();
                            rt.find_wanted_value_types(&stopped);
                            if stopped.load(AtomicOrdering::Acquire) {
                                break;
                            }
                            if embedded_driver {
                                rt.sweep_result_cache_tick();
                                if last_retention.elapsed() >= retention_interval {
                                    if !rt.write_gate().is_read_only() {
                                        rt.sweep_retention_tick(
                                            crate::runtime::retention_sweeper::DEFAULT_SWEEPER_BATCH,
                                        );
                                        rt.sweep_individual_ttl_tick(
                                            crate::runtime::retention_sweeper::DEFAULT_SWEEPER_BATCH,
                                        );
                                    }
                                    last_retention = std::time::Instant::now();
                                }
                            }
                        }
                    },
                );
        }
        if !embedded_driver {
            let weak = Arc::downgrade(&runtime.inner);
            runtime
                .background_tasks
                .as_ref()
                .expect("foreground runtime")
                .spawn(
                    std::thread::Builder::new().name("reddb-cache-sweeper".into()),
                    move |stopped| {
                        if bg_maintenance_low_priority {
                            crate::utils::apply_background_thread_priority();
                        }
                        loop {
                            std::thread::park_timeout(std::time::Duration::from_millis(250));
                            if stopped.load(AtomicOrdering::Acquire) {
                                break;
                            }
                            let Some(inner) = weak.upgrade() else {
                                break;
                            };
                            let rt = RedDBRuntime {
                                background_tasks: None,
                                inner,
                            };
                            rt.sweep_result_cache_tick();
                        }
                    },
                );
        }
        runtime.warn_about_event_filters();
        runtime.apply_backup_schedule();
        #[cfg(all(feature = "server", not(target_family = "wasm")))]
        {
            let cutover = runtime.inner.replication_state.swap_cutover_lock.write();
            if overlay_written == 0 {
                runtime
                    .inner
                    .ec_registry
                    .load_from_boot_config(&boot_config);
            } else {
                runtime
                    .inner
                    .ec_registry
                    .try_load_from_config_store(runtime.inner.db.snapshot().store().as_ref())?;
            }
            runtime.start_ec_worker_if_needed(&cutover);
        }
        #[cfg(any(not(feature = "server"), target_family = "wasm"))]
        let _ = (overlay_written, &boot_config);
        #[cfg(all(feature = "server", not(target_family = "wasm")))]
        {
            let weak_for_shutdown = Arc::downgrade(&runtime.inner);
            runtime
                .background_tasks
                .as_ref()
                .expect("foreground runtime")
                .register_shutdown_hook(move || {
                    if let Some(inner) = weak_for_shutdown.upgrade() {
                        let rt = RedDBRuntime {
                            background_tasks: None,
                            inner,
                        };
                        rt.stop_replica_loop();
                    }
                });
            if let (true, ReplicationRole::Replica { primary_addr }) = (
                runtime.db().options().replica_loop_enabled
                    && runtime.db().options().background_work
                    && !runtime.db().options().read_only,
                runtime.replication_role(),
            ) {
                runtime.start_replica_loop(primary_addr);
            }
        }
        runtime.inner.lifecycle.mark_ready();
        #[cfg(not(test))]
        if runtime
            .db()
            .store()
            .config()
            .resident_memory_bytes_max
            .is_some()
            && !runtime.db().options().read_only
        {
            runtime.ensure_count_projection_worker();
            runtime.start_old_index_check();
        }
        if !options
            .metadata
            .contains_key(crate::api::SERVER_METADATA_KEY)
        {
            runtime.enable_view_scheduler(options.startup_policy.materialized_views());
        }
        if embedded_driver {
            let mut unlisted = runtime.tables_with_unlisted_chunks();
            if !unlisted.is_empty() {
                let weak_inner = Arc::downgrade(&runtime.inner);
                runtime
                    .background_tasks
                    .as_ref()
                    .expect("foreground runtime")
                    .spawn(
                        std::thread::Builder::new()
                            .name("reddb-chunk-lister".into())
                            .stack_size(crate::utils::BACKGROUND_THREAD_STACK_BYTES),
                        move |stopped| {
                            while let Some(table) = unlisted.pop() {
                                if stopped.load(AtomicOrdering::Acquire) {
                                    break;
                                }
                                let Some(inner) = weak_inner.upgrade() else {
                                    break;
                                };
                                let rt = RedDBRuntime {
                                    background_tasks: None,
                                    inner,
                                };
                                let stop = || stopped.load(AtomicOrdering::Acquire);
                                if let Err(error) = rt.list_all_chunks(&table, stop) {
                                    tracing::warn!(
                                        collection = %table,
                                        error = %error,
                                        "the chunk list stays incomplete, so queries read more rows"
                                    );
                                }
                            }
                        },
                    );
            }
        } else {
            let weak_inner = Arc::downgrade(&runtime.inner);
            let mut unlisted = runtime.tables_with_unlisted_chunks();
            let retention_interval = std::time::Duration::from_millis(500);
            runtime
                .background_tasks
                .as_ref()
                .expect("foreground runtime")
                .spawn(
                    std::thread::Builder::new()
                        .name("reddb-retention-sweeper".into())
                        .stack_size(crate::utils::BACKGROUND_THREAD_STACK_BYTES),
                    move |stopped| loop {
                        std::thread::park_timeout(retention_interval);
                        if stopped.load(AtomicOrdering::Acquire) {
                            break;
                        }
                        let Some(inner) = weak_inner.upgrade() else {
                            break;
                        };
                        let rt = RedDBRuntime {
                            background_tasks: None,
                            inner,
                        };
                        if let Some(table) = unlisted.pop() {
                            let stop = || stopped.load(AtomicOrdering::Acquire);
                            if let Err(error) = rt.list_all_chunks(&table, stop) {
                                tracing::warn!(
                                    collection = %table,
                                    error = %error,
                                    "the chunk list stays incomplete, so queries read more rows"
                                );
                            }
                        }
                        if rt.write_gate().is_read_only() {
                            continue;
                        }
                        rt.sweep_retention_tick(
                            crate::runtime::retention_sweeper::DEFAULT_SWEEPER_BATCH,
                        );
                        rt.sweep_individual_ttl_tick(
                            crate::runtime::retention_sweeper::DEFAULT_SWEEPER_BATCH,
                        );
                    },
                );
        }
        runtime.inner.db.snapshot().store().reserve_user_id_floor();
        Ok(runtime)
    }
    fn sweep_result_cache_tick(&self) {
        let _ = BlobCacheSweeper::sweep_expired(
            &self.inner.result_blob_cache,
            SweepLimit::Either {
                entries: 512,
                millis: 5,
            },
        );
        self.promote_volatile_result_cache_entry();
    }
    pub(super) fn rehydrate_snapshot_xid_floor(&self) -> RedDBResult<()> {
        let store = self.inner.db.snapshot().store();
        let snapshot_manager = self.inner.transaction_state.snapshot_manager();
        let base_high_water_mark = store.startup_xid_high_water_mark();
        let mut high_water_mark = base_high_water_mark.unwrap_or(0);
        for collection in store.list_collections() {
            let Some(manager) = store.get_collection(&collection) else {
                continue;
            };
            if base_high_water_mark.is_some() {
                high_water_mark = high_water_mark.max(manager.resident_max_xid());
            } else {
                manager.try_for_each_entity(usize::MAX, |entity| {
                    high_water_mark = high_water_mark.max(entity.xmin).max(entity.xmax);
                    true
                })?;
            }
        }
        snapshot_manager.observe_committed_xid(high_water_mark);
        snapshot_manager.opened();
        if base_high_water_mark.is_none() {
            store.remember_startup_xid_high_water_mark(
                snapshot_manager.peek_next_xid().saturating_sub(1),
            );
        }
        Ok(())
    }
    pub(crate) fn ensure_materialized_view_backing(&self, name: &str) -> RedDBResult<()> {
        let store = self.inner.db.snapshot().store();
        let mut changed = false;
        if store.get_collection(name).is_none() {
            store.get_or_create_collection(name);
            changed = true;
        }
        if self.inner.db.snapshot().collection_contract(name).is_none() {
            self.inner
                .db
                .snapshot()
                .save_collection_contract(system_keyed_collection_contract(
                    name,
                    CollectionModel::TABLE,
                ))
                .map_err(RedDBError::internal)?;
            changed = true;
        }
        if changed {
            self.inner
                .db
                .snapshot()
                .persist_metadata()
                .map_err(RedDBError::internal)?;
        }
        Ok(())
    }
    pub(crate) fn drop_materialized_view_backing(&self, name: &str) -> RedDBResult<()> {
        let locks = self.locks_to_change(name);
        let _held = locks.lock();
        let store = self.inner.db.snapshot().store();
        if store.get_collection(name).is_none() {
            return Ok(());
        }
        self.publish_collection_drop(name)?;
        store.drop_collection(name).map_err(RedDBError::internal)?;
        if self.inner.db.snapshot().collection_contract(name).is_some() {
            self.inner
                .db
                .snapshot()
                .remove_collection_contract(name)
                .map_err(RedDBError::internal)?;
        }
        self.invalidate_result_cache();
        self.inner
            .db
            .snapshot()
            .persist_metadata()
            .map_err(RedDBError::internal)?;
        Ok(())
    }
    pub(super) fn bootstrap_system_keyed_collections(&self) -> RedDBResult<()> {
        let _ = self.bootstrap_system_keyed_collections_with_defer(false)?;
        Ok(())
    }
    fn bootstrap_system_keyed_collections_with_defer(
        &self,
        defer_publish: bool,
    ) -> RedDBResult<Vec<CollectionContract>> {
        let mut collections_created = false;
        let mut missing_contracts = Vec::new();
        for (name, model) in [
            ("red.config", CollectionModel::CONFIG),
            ("red.vault", CollectionModel::VAULT),
            (
                crate::runtime::continuous_materialized_view::CATALOG_COLLECTION,
                CollectionModel::CONFIG,
            ),
        ] {
            if self
                .inner
                .db
                .snapshot()
                .store()
                .get_collection(name)
                .is_none()
            {
                self.inner
                    .db
                    .snapshot()
                    .store()
                    .get_or_create_collection(name);
                collections_created = true;
            }
            if self.inner.db.snapshot().collection_contract(name).is_none() {
                let contract = system_keyed_collection_contract(name, model);
                if self.inner.db.snapshot().options().read_only {
                    self.inner
                        .db
                        .snapshot()
                        .cache_read_only_bootstrap_contract(contract);
                } else {
                    missing_contracts.push(contract);
                }
            }
        }
        let db = self.inner.db.snapshot();
        if defer_publish && db.is_paged_mode() && !db.options().read_only {
            return Ok(missing_contracts);
        }
        let saved_contracts = !missing_contracts.is_empty();
        if (collections_created || saved_contracts) && db.is_paged_mode() && !db.options().read_only
        {
            db.persist_metadata_with_contracts(&missing_contracts)
                .map_err(RedDBError::internal)?;
            return Ok(Vec::new());
        }
        if saved_contracts {
            db.save_collection_contracts_batch(missing_contracts)
                .map_err(RedDBError::internal)?;
        }
        if (collections_created || saved_contracts)
            && !(saved_contracts && db.contract_save_publishes_immediately())
        {
            db.persist_metadata().map_err(RedDBError::internal)?;
        }
        Ok(Vec::new())
    }
    pub fn db(&self) -> Arc<RedDB> {
        self.inner.db.read_noncausal()
    }
    pub fn index_store_ref(&self) -> &super::index_store::IndexStore {
        &self.inner.index_store
    }
    pub(crate) fn schema_vocabulary_apply(
        &self,
        event: crate::runtime::schema_vocabulary::DdlEvent,
    ) {
        self.inner.schema_vocabulary.write().on_ddl(event.clone());
        #[cfg(feature = "ai")]
        self.schedule_collection_description_enrichment(&event);
        #[cfg(not(feature = "ai"))]
        let _ = event;
    }
    pub(crate) fn schema_vocabulary_sync_descriptions(&self, collection: &str) {
        let Some(contract) = self.inner.db.snapshot().collection_contract(collection) else {
            return;
        };
        let columns = contract
            .declared_columns
            .iter()
            .filter_map(|column| {
                column
                    .description
                    .as_ref()
                    .map(|description| (column.name.clone(), description.clone()))
            })
            .collect::<Vec<_>>();
        self.inner.schema_vocabulary.write().update_descriptions(
            collection,
            contract.description.as_deref(),
            &columns,
        );
    }
    pub fn schema_vocabulary_lookup(&self, token: &str) -> Vec<VocabHit> {
        self.inner.schema_vocabulary.read().lookup(token).to_vec()
    }
    pub fn set_auth_store(&self, store: Arc<AuthStore>) {
        *store.credential_registry.write() = self.persistent_credential_registry();
        *self.inner.auth_store.write() = Some(Arc::clone(&store));
        if store.attach_runtime(WeakRuntime(Arc::downgrade(&self.inner))) {
            self.start_access_rules(&store);
        }
        self.inner.auth_store_present.store(true, Ordering::Release);
        self.reload_login_settings();
    }
    pub(crate) fn apply_execution_admission_reserve_config(&self) {
        use crate::transport::execution_admission::{
            AnalyticsReservePolicy, ANALYTICS_MAX_CONCURRENCY_CONFIG_KEY,
            OLTP_RESERVED_SLOTS_CONFIG_KEY,
        };
        let store = self.inner.db.snapshot().store();
        let parse_stored = |key: &str| -> usize {
            match store.get_config(key) {
                Some(val) => match AnalyticsReservePolicy::parse_config_value(key, &val) {
                    Ok(n) => n,
                    Err(err) => {
                        tracing::warn!(
                            target: "reddb::admission",
                            "ignoring invalid persisted {key}: {err}"
                        );
                        0
                    }
                },
                None => 0,
            }
        };
        let policy = AnalyticsReservePolicy {
            analytics_max_concurrency: parse_stored(ANALYTICS_MAX_CONCURRENCY_CONFIG_KEY),
            oltp_reserved_slots: parse_stored(OLTP_RESERVED_SLOTS_CONFIG_KEY),
        };
        if !policy.is_enabled() {
            return;
        }
        if let Err(err) = self
            .execution_admission()
            .set_analytics_reserve_policy(policy)
        {
            tracing::warn!(
                target: "reddb::admission",
                "ignoring out-of-range persisted execution admission reserve policy: {err}"
            );
        }
    }
    pub(crate) fn apply_dashboard_dedupe_config(&self) {
        use super::query_exec::dashboard_dedupe::{
            coordinator_for_store, DashboardDedupeMode, DASHBOARD_DEDUPE_MODE_CONFIG_KEY,
        };
        let store = self.inner.db.snapshot().store();
        let coord = coordinator_for_store(&store);
        let mode = match store.get_config(DASHBOARD_DEDUPE_MODE_CONFIG_KEY) {
            Some(val) => match DashboardDedupeMode::parse_config_value(
                DASHBOARD_DEDUPE_MODE_CONFIG_KEY,
                &val,
            ) {
                Ok(parsed) => parsed,
                Err(err) => {
                    tracing::warn!(
                        target: "reddb::dashboard_dedupe",
                        "ignoring invalid persisted {DASHBOARD_DEDUPE_MODE_CONFIG_KEY}: {err}"
                    );
                    DashboardDedupeMode::Off
                }
            },
            None => DashboardDedupeMode::Off,
        };
        coord.set_mode(mode);
        self.execution_admission().attach_dashboard_dedupe(coord);
    }
    fn persistent_credential_registry(&self) -> Option<Arc<CredentialRegistry>> {
        CredentialRegistry::persistent(
            self.inner.db.snapshot().options(),
            self.inner.db.snapshot().path(),
        )
        .map(Arc::new)
    }
    pub fn auth_store(&self) -> Option<Arc<AuthStore>> {
        self.inner.auth_store.read().clone()
    }
    pub fn set_oauth_validator(&self, validator: Option<Arc<OAuthValidator>>) {
        *self.inner.oauth_validator.write() = validator;
    }
    pub fn oauth_validator(&self) -> Option<Arc<OAuthValidator>> {
        self.inner.oauth_validator.read().clone()
    }
    #[cfg(all(feature = "server", not(target_family = "wasm")))]
    pub fn set_browser_token_authority(&self, authority: Option<Arc<BrowserTokenAuthority>>) {
        if let (Some(authority), Some(registry)) =
            (&authority, self.persistent_credential_registry())
        {
            authority.set_registry(registry);
        }
        *self.inner.browser_token_authority.write() = authority;
    }
    #[cfg(all(feature = "server", not(target_family = "wasm")))]
    pub fn browser_token_authority(&self) -> Option<Arc<BrowserTokenAuthority>> {
        self.inner.browser_token_authority.read().clone()
    }
}

#[cfg(test)]
mod startup_tests {
    use super::*;
    use crate::application::topology_collections as topology;
    use crate::startup::StartupMode;

    #[test]
    fn local_startup_defers_optional_resources_until_first_use() {
        let mut options = RedDBOptions::in_memory();
        options.prepare_topology = false;
        let runtime = RedDBRuntime::with_options(options).expect("local runtime");
        let store = runtime.db().store();
        assert!(store.get_collection(topology::CLUSTER).is_none());
        assert!(runtime.db().vector_sq8_cache.get().is_none());
        #[cfg(feature = "ai")]
        assert!(runtime.inner.ai_transport.lock().is_none());
        std::thread::scope(|scope| {
            for _ in 0..4 {
                scope.spawn(|| topology::ensure(&runtime).expect("concurrent first use"));
            }
        });
        let refreshed = topology::refresh_from_runtime(&runtime).expect("populate topology");
        let graph = topology::build_graph_doc(&runtime, refreshed.cache_status(), false)
            .expect("read topology");
        assert_eq!(graph.nodes.len(), 1);
        assert!(store.get_collection(topology::META).is_some());
        runtime.db().vector_sq8_cache();
        assert!(runtime.db().vector_sq8_cache.get().is_some());
        #[cfg(feature = "ai")]
        {
            ai::transport::AiTransport::from_runtime(&runtime);
            assert!(runtime.inner.ai_transport.lock().is_some());
        }
    }

    #[test]
    fn startup_overrides_prepare_only_selected_resources() {
        let mut options = RedDBOptions::in_memory();
        options.startup_policy.policy = StartupMode::Lazy;
        options.startup_policy.overrides.vector = Some(StartupMode::Eager);
        options.startup_policy.overrides.ai = Some(StartupMode::Eager);
        let runtime = RedDBRuntime::with_options(options).expect("lazy runtime");
        assert!(runtime
            .db()
            .store()
            .get_collection(topology::CLUSTER)
            .is_none());
        assert!(runtime.db().vector_sq8_cache.get().is_some());
        #[cfg(feature = "ai")]
        assert!(runtime.inner.ai_transport.lock().is_some());
        topology::refresh_from_runtime(&runtime).expect("first topology request");
        assert!(runtime
            .db()
            .store()
            .get_collection(topology::CLUSTER)
            .is_some());
    }

    #[test]
    fn fresh_paged_boot_persists_system_contracts_config_and_durability_without_extra_flush() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("fresh-boot.rdb");
        let options = RedDBOptions::persistent(&path).for_embedded_driver();
        {
            let runtime = RedDBRuntime::with_options(options.clone()).expect("fresh open");
            assert!(runtime.db().collection_contract("red.config").is_some());
            assert!(runtime.db().collection_contract("red.vault").is_some());
            assert!(runtime
                .db()
                .collection_contract(
                    crate::runtime::continuous_materialized_view::CATALOG_COLLECTION
                )
                .is_some());
            let control_events_contract = runtime
                .db()
                .collection_contract(crate::runtime::control_events::CONTROL_EVENTS_COLLECTION)
                .expect("control events retention contract");
            assert!(control_events_contract.timestamps_enabled);
            assert!(control_events_contract.retention_duration_ms.is_some());
            assert!(!runtime.db().store().has_pending_deferred_count_builds());
            assert!(runtime.db().store().get_config("durability.mode").is_some());
            assert!(runtime
                .db()
                .store()
                .get_config("storage.page_size")
                .is_some());
        }
        let reopened =
            RedDBRuntime::with_options(options.clone()).expect("reopen without explicit flush");
        assert!(reopened.db().collection_contract("red.config").is_some());
        assert!(reopened.db().collection_contract("red.vault").is_some());
        assert!(reopened
            .db()
            .collection_contract(crate::runtime::continuous_materialized_view::CATALOG_COLLECTION)
            .is_some());
        let reopened_control_events = reopened
            .db()
            .collection_contract(crate::runtime::control_events::CONTROL_EVENTS_COLLECTION)
            .expect("reopened control events retention contract");
        assert!(reopened_control_events.timestamps_enabled);
        assert!(reopened_control_events.retention_duration_ms.is_some());
        assert!(reopened
            .db()
            .store()
            .get_config("durability.mode")
            .is_some());
        assert!(reopened
            .db()
            .store()
            .get_config("storage.page_size")
            .is_some());
        assert!(reopened.db().store().get_config("system.os").is_some());
        assert_eq!(
            reopened.db().store().format_version(),
            reddb_file::STORE_VERSION_CURRENT
        );
        drop(reopened);

        let clean_path = dir.path().join("clean-boot.rdb");
        let clean_options = RedDBOptions::persistent(&clean_path).for_embedded_driver();
        {
            let clean =
                RedDBRuntime::with_options(clean_options.clone()).expect("clean fresh open");
            assert!(!clean.db().store().has_pending_deferred_count_builds());
            clean.flush().expect("clean flush");
        }
        let clean_reopened = RedDBRuntime::with_options(clean_options).expect("clean reopen");
        assert!(!clean_reopened
            .db()
            .store()
            .has_pending_deferred_count_builds());
    }

    #[test]
    fn uninitialized_one_page_file_from_failed_boot_retains_current_format_version() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("failed-fresh-boot.rdb");
        {
            let pager = crate::storage::engine::Pager::open(
                &path,
                crate::storage::engine::PagerConfig {
                    disk_residency: true,
                    ..crate::storage::engine::PagerConfig::default()
                },
            )
            .expect("create uninitialized 1-page file");
            pager
                .fence_required_capabilities(
                    reddb_file::file_format::FILE_CAPABILITY_TREE_PROOFS
                        | reddb_file::file_format::FILE_CAPABILITY_DWB_PUBLICATION
                        | reddb_file::file_format::FILE_CAPABILITY_DISK_RESIDENCY,
                )
                .expect("fence capabilities");
        }
        let options = RedDBOptions::persistent(&path).for_embedded_driver();
        {
            let runtime = RedDBRuntime::with_options(options.clone()).expect("open after failure");
            assert_eq!(
                runtime.db().store().format_version(),
                reddb_file::STORE_VERSION_CURRENT
            );
        }
        let reopened = RedDBRuntime::with_options(options).expect("reopen after recovery");
        assert_eq!(
            reopened.db().store().format_version(),
            reddb_file::STORE_VERSION_CURRENT
        );
    }
}

#[cfg(test)]
mod cache_boot_tests {
    use super::*;
    #[test]
    fn persisted_cache_limits_apply_on_next_boot_within_memory_budget() {
        let directory = tempfile::tempdir().expect("");
        let options = RedDBOptions::persistent(directory.path().join("cache-config.rdb"))
            .with_memory_budget(64 * 1024 * 1024);
        let runtime = RedDBRuntime::with_options(options.clone()).expect("");
        runtime.db().store().set_config_tree(
            "cache.blob",
            &crate::json!({
                "l1_bytes_max": 1024 * 1024,
                "l2_bytes_max": 2 * 1024 * 1024,
                "namespace_bytes_max": 256 * 1024,
                "max_namespaces": 7
            }),
        );
        runtime.flush().expect("");
        drop(runtime);
        let reopened = RedDBRuntime::with_options(options).expect("");
        let stats = reopened.result_blob_cache().stats();
        assert_eq!(stats.l1_bytes_max(), 1024 * 1024);
        assert_eq!(stats.l2_bytes_max(), 2 * 1024 * 1024);
        assert_eq!(stats.namespace_bytes_max(), 256 * 1024);
        assert_eq!(stats.max_namespaces(), 7);
    }
    #[test]
    fn single_file_l2_survives_runtime_restart_without_sidecar() {
        let directory = tempfile::tempdir().expect("");
        let path = directory.path().join("cache-l2.rdb");
        let options = RedDBOptions::persistent(&path).with_bounded_disk_residency(false);
        let runtime = RedDBRuntime::with_options(options.clone()).expect("");
        runtime
            .result_blob_cache()
            .put(
                "tenant",
                "key",
                crate::storage::cache::BlobCachePut::new(b"durable".to_vec()).with_policy(
                    crate::storage::cache::BlobCachePolicy::default()
                        .l1_admission(crate::storage::cache::L1Admission::Never),
                ),
            )
            .expect("");
        assert!(runtime.result_blob_cache().l2_path().is_none());
        runtime.flush().expect("");
        drop(runtime);
        let reopened = RedDBRuntime::with_options(options).expect("");
        assert_eq!(
            reopened
                .result_blob_cache()
                .get("tenant", "key")
                .expect("")
                .bytes()
                .as_ref(),
            b"durable"
        );
        drop(reopened);
        let siblings: Vec<_> = std::fs::read_dir(directory.path())
            .expect("")
            .filter_map(Result::ok)
            .map(|entry| entry.file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(siblings, vec!["cache-l2.rdb"]);
    }
    #[test]
    fn single_file_l2_deadline_survives_restart_and_sweeps_atomically() {
        let directory = tempfile::tempdir().expect("");
        let path = directory.path().join("cache-l2-ttl.rdb");
        let options = RedDBOptions::persistent(&path);
        let mut runtime = RedDBRuntime::with_options(options.clone()).expect("");
        drop(runtime.background_tasks.take());
        runtime
            .result_blob_cache()
            .put(
                "tenant",
                "expired",
                crate::storage::cache::BlobCachePut::new(b"expired".to_vec()).with_policy(
                    crate::storage::cache::BlobCachePolicy::default()
                        .expires_at_unix_ms(1)
                        .l1_admission(crate::storage::cache::L1Admission::Never),
                ),
            )
            .expect("");
        runtime.flush().expect("");
        drop(runtime);
        let mut reopened = RedDBRuntime::with_options(options).expect("");
        drop(reopened.background_tasks.take());
        let manager = reopened
            .db()
            .store()
            .get_collection(crate::storage::cache::blob::INTERNAL_L2_COLLECTION)
            .expect("");
        assert_eq!(manager.scheduled_metadata_expiry_count(), 1);
        let bytes_before = reopened.result_blob_cache().stats().l2_bytes_in_use();
        assert!(bytes_before > 0);
        assert_eq!(reopened.sweep_individual_ttl_tick_at(64, u64::MAX), 0);
        assert_eq!(
            reopened.result_blob_cache().stats().l2_bytes_in_use(),
            bytes_before
        );
        let report = crate::storage::cache::BlobCacheSweeper::sweep_expired(
            reopened.result_blob_cache(),
            crate::storage::cache::SweepLimit::Entries(1),
        );
        assert_eq!(report.entries_evicted, 1);
        assert_eq!(reopened.result_blob_cache().stats().l2_bytes_in_use(), 0);
        assert_eq!(manager.scheduled_metadata_expiry_count(), 0);
    }
    #[test]
    fn expired_l2_payload_pages_are_reused() {
        let directory = tempfile::tempdir().expect("");
        let path = directory.path().join("cache-l2-reuse.rdb");
        let options = RedDBOptions::persistent(&path)
            .with_memory_budget(32 * 1024 * 1024)
            .with_bounded_disk_residency(true);
        let mut runtime = RedDBRuntime::with_options(options.clone()).expect("");
        drop(runtime.background_tasks.take());
        let mut state = 0x9e37_79b9_7f4a_7c15u64;
        let payload: Vec<u8> = std::iter::repeat_with(|| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state.to_le_bytes()[0]
        })
        .take(64 * 1024)
        .collect();
        for id in 0..8 {
            runtime
                .result_blob_cache()
                .put(
                    "reuse",
                    format!("expired-{id}"),
                    crate::storage::cache::BlobCachePut::new(payload.clone()).with_policy(
                        crate::storage::cache::BlobCachePolicy::default()
                            .expires_at_unix_ms(1)
                            .l1_admission(crate::storage::cache::L1Admission::Never),
                    ),
                )
                .expect("");
        }
        runtime.checkpoint().expect("");
        let (initial_pages, initial_in_use) = {
            let db = runtime.db();
            let store = db.store();
            let pager = store.pager().expect("");
            let pages = pager.page_count().expect("");
            (pages, pages - pager.free_page_count().expect(""))
        };
        drop(runtime);
        let mut runtime = RedDBRuntime::with_options(options).expect("");
        drop(runtime.background_tasks.take());
        let store = runtime.db().store();
        let pager = store.pager().expect("");
        let report = crate::storage::cache::BlobCacheSweeper::sweep_expired(
            runtime.result_blob_cache(),
            crate::storage::cache::SweepLimit::Entries(64),
        );
        assert_eq!(report.entries_evicted, 8);
        runtime.checkpoint().expect("");
        let mut cursor = store
            .mvcc_reclaim_cursor(crate::storage::cache::blob::INTERNAL_L2_COLLECTION.to_string())
            .expect("");
        for _ in 0..64 {
            store
                .reclaim_mvcc_tick(
                    &mut cursor,
                    &runtime.snapshot_manager(),
                    runtime.mvcc_vacuum_cutoff_xid(),
                    64,
                    8,
                )
                .expect("");
            if cursor.finished() {
                break;
            }
        }
        assert!(cursor.finished());
        drop(cursor);
        for _ in 0..3 {
            runtime.checkpoint().expect("");
        }
        let free_before_reuse = pager.free_page_count().expect("");
        let pages_before_reuse = pager.page_count().expect("");
        for id in 0..8 {
            runtime
                .result_blob_cache()
                .put(
                    "reuse",
                    format!("replacement-{id}"),
                    crate::storage::cache::BlobCachePut::new(payload.clone()).with_policy(
                        crate::storage::cache::BlobCachePolicy::default()
                            .expires_at_unix_ms(u64::MAX)
                            .l1_admission(crate::storage::cache::L1Admission::Never),
                    ),
                )
                .expect("");
        }
        for _ in 0..2 {
            runtime.checkpoint().expect("");
        }
        let pages_after_reuse = pager.page_count().expect("");
        let in_use_after_reuse = pages_after_reuse - pager.free_page_count().expect("");
        assert!(
            pages_after_reuse <= pages_before_reuse.saturating_add(16)
                && in_use_after_reuse <= initial_in_use.saturating_add(16),
            "{initial_pages} {initial_in_use} {pages_before_reuse} {free_before_reuse} {pages_after_reuse} {in_use_after_reuse}"
        );
    }
    #[test]
    fn zero_cache_namespace_limit_is_rejected_on_boot() {
        let directory = tempfile::tempdir().expect("");
        let options = RedDBOptions::persistent(directory.path().join("cache-config-zero.rdb"));
        let runtime = RedDBRuntime::with_options(options.clone()).expect("");
        runtime
            .db()
            .store()
            .set_config_tree("cache.blob.max_namespaces", &crate::json!(0));
        runtime.flush().expect("");
        drop(runtime);
        let error = match RedDBRuntime::with_options(options) {
            Ok(_) => panic!(),
            Err(error) => error,
        };
        assert!(error
            .to_string()
            .contains("cache.blob.max_namespaces must be greater than zero"));
    }
    #[test]
    fn zero_cache_namespace_memory_limit_is_rejected_on_boot() {
        let directory = tempfile::tempdir().expect("");
        let options = RedDBOptions::persistent(directory.path().join("cache-bytes-zero.rdb"));
        let runtime = RedDBRuntime::with_options(options.clone()).expect("");
        runtime
            .db()
            .store()
            .set_config_tree("cache.blob.namespace_bytes_max", &crate::json!(0));
        runtime.flush().expect("");
        drop(runtime);
        let error = match RedDBRuntime::with_options(options) {
            Ok(_) => panic!(),
            Err(error) => error,
        };
        assert!(error
            .to_string()
            .contains("cache.blob.namespace_bytes_max must be greater than zero"));
    }
}

#[cfg(test)]
mod xid_resume_tests {
    use super::*;
    use reddb_engine::storage::collection_read::{CollectionCursor, CollectionRead, EncodedRecord};
    struct Unreadable;
    fn unavailable() -> crate::storage::StoreError {
        crate::storage::StoreError::Io(std::io::Error::other("XID bootstrap read a base payload"))
    }
    impl CollectionRead for Unreadable {
        fn get_record(
            &self,
            id: crate::storage::EntityId,
            _: usize,
        ) -> Result<Option<EncodedRecord>, crate::storage::StoreError> {
            if id.raw() == 999 {
                Ok(None)
            } else {
                Err(unavailable())
            }
        }
        fn cursor(&self) -> Result<Box<dyn CollectionCursor + '_>, crate::storage::StoreError> {
            Err(unavailable())
        }
        fn owned_cursor(&self) -> Result<Box<dyn CollectionCursor>, crate::storage::StoreError> {
            Err(unavailable())
        }
    }
    #[test]
    fn xid_resume_survives_pending_checkpoint_process_exit() {
        const FIXTURE: &str = "REDDB_XID_RESUME_CRASH_FIXTURE";
        let open = |path: std::path::PathBuf| {
            let options = RedDBOptions::persistent(path)
                .with_memory_budget(64 * 1024 * 1024)
                .with_storage_profile(
                    crate::storage::profile::StorageDeployPreset::PrimaryReplicaDev.selection(),
                )
                .expect("");
            crate::storage::RedDB::with_disk_residency_for_qualification(|| {
                RedDBRuntime::with_options(options)
            })
            .expect("")
        };
        if let Some(root) = std::env::var_os(FIXTURE) {
            let root = std::path::PathBuf::from(root);
            assert_eq!(
                std::fs::read_to_string(root.join("owned-fixture")).expect(""),
                "xid-resume-crash-v1"
            );
            let runtime = open(root.join("crash.rdb"));
            for sql in [
                "CREATE TABLE crash_rows (id INTEGER, payload TEXT)",
                "INSERT INTO crash_rows (id, payload) VALUES (1, 'committed')",
                "BEGIN",
                "UPDATE crash_rows SET payload = 'pending' WHERE id = 1",
                "INSERT INTO crash_rows (id, payload) VALUES (2, 'pending')",
            ] {
                runtime.exec(sql);
            }
            runtime.flush().expect("");
            std::fs::write(
                root.join("checkpoint-complete"),
                "pending transaction remains open",
            )
            .expect("");
            std::process::exit(0);
        }
        let directory = tempfile::tempdir().expect("");
        std::fs::write(
            directory.path().join("owned-fixture"),
            "xid-resume-crash-v1",
        )
        .expect("");
        let child = std::process::Command::new(std::env::current_exe().expect(""))
            .args([
                "--exact",
                "runtime::impl_lifecycle::xid_resume_tests::xid_resume_survives_pending_checkpoint_process_exit",
                "--test-threads=1",
            ])
            .env(FIXTURE, directory.path())
            .output()
            .expect("");
        assert!(child.status.success());
        assert!(directory.path().join("checkpoint-complete").is_file());
        let path = directory.path().join("crash.rdb");
        assert!(path.is_file());
        let runtime = open(path.clone());
        let result = runtime.exec("SELECT id, payload FROM crash_rows ORDER BY id");
        assert_eq!(result.result.records.len(), 1);
        assert_eq!(result.result.records[0].get("id"), Some(&Value::Integer(1)));
        assert_eq!(
            result.result.records[0].get("payload"),
            Some(&Value::text("committed"))
        );
        runtime.exec("INSERT INTO crash_rows (id, payload) VALUES (3, 'after')");
        runtime.flush().expect("");
        drop(runtime);
        let reopened = open(path);
        let result = reopened.exec("SELECT id FROM crash_rows ORDER BY id");
        assert_eq!(result.result.records.len(), 2);
        assert_eq!(result.result.records[0].get("id"), Some(&Value::Integer(1)));
        assert_eq!(result.result.records[1].get("id"), Some(&Value::Integer(3)));
    }
    #[test]
    fn xid_resume_skips_known_base_payloads_but_rejects_an_unproven_root() {
        let directory = tempfile::tempdir().expect("resume fixture");
        let options = RedDBOptions::persistent(directory.path().join("resume.rdb"))
            .with_memory_budget(64 * 1024 * 1024)
            .with_storage_profile(
                crate::storage::profile::StorageDeployPreset::PrimaryReplicaDev.selection(),
            )
            .expect("profile");
        let runtime = crate::storage::RedDB::with_disk_residency_for_qualification(|| {
            RedDBRuntime::with_options(options)
        })
        .expect("runtime");
        runtime.exec("CREATE TABLE resume_rows (id INTEGER)");
        runtime.exec("INSERT INTO resume_rows (id) VALUES (1)");
        runtime.flush().expect("publish complete XID summary");
        let store = runtime.db().store();
        assert!(store.startup_xid_high_water_mark().is_some());
        let root = store
            .collection_root_page("resume_rows")
            .expect("published root");
        let manager = store.get_collection("resume_rows").expect("manager");
        for (candidate, proven) in [(root, true), (root + 1, false)] {
            manager.install_backing(
                Arc::new(Unreadable),
                candidate,
                store.format_version(),
                4096,
                1,
            );
            let mut overlay = crate::storage::UnifiedEntity::table_row(
                crate::storage::EntityId::new(999),
                "resume_rows",
                999,
                vec![Value::Integer(2)],
            );
            overlay.xmin = 500_000;
            overlay.xmax = 600_000;
            manager.insert(overlay).expect("resident WAL overlay");
            let result = runtime.rehydrate_snapshot_xid_floor();
            assert_eq!(result.is_ok(), proven, "root={candidate}: {result:?}");
            if proven {
                assert!(runtime.snapshot_manager().peek_next_xid() > 600_000);
            }
        }
    }
}

#[cfg(test)]
mod b72c_reopen_tests {
    use super::*;
    use reddb_types::Value;
    use std::time::Instant;
    fn build_26k_embedded_fixture(path: &std::path::Path, rows: i64) {
        let options = RedDBOptions::embedded_single_file(path).expect("");
        let runtime = RedDBRuntime::with_options(options).expect("");
        runtime.exec(
            "CREATE TABLE bench (id INTEGER PRIMARY KEY, grp INTEGER, val INTEGER, payload TEXT)",
        );
        runtime.exec("CREATE INDEX idx_bench_grp ON bench (grp) USING BTREE");
        let chunk = 500i64;
        let mut id = 1i64;
        while id <= rows {
            let end = (id + chunk - 1).min(rows);
            let mut sql = String::with_capacity(64 * 1024);
            sql.push_str("INSERT INTO bench (id, grp, val, payload) VALUES ");
            for r in id..=end {
                if r > id {
                    sql.push(',');
                }
                sql.push_str(&format!(
                    "({}, {}, {}, 'payload-row-{:06}-abcdefghijklmnop')",
                    r,
                    r % 100,
                    (r * 17) % 10_000,
                    r
                ));
            }
            runtime.exec(&sql);
            id = end + 1;
        }
        runtime.flush().expect("");
        drop(runtime);
    }
    #[test]
    fn b72c_embedded_reopen_phase_profile() {
        let dir = tempfile::tempdir().expect("");
        let path = dir.path().join("reopen_26k.rdb");
        let total_rows = 26_000i64;
        build_26k_embedded_fixture(&path, total_rows);
        let t_artifact = Instant::now();
        let (artifact, snapshot) =
            crate::storage::EmbeddedRdbArtifact::try_open_with_snapshot(&path).expect("");
        let artifact_us = t_artifact.elapsed().as_micros();
        let snapshot = snapshot.expect("");
        let snapshot_len = snapshot.len();
        let wal_live = artifact.manifest.wal_live_bytes;
        let t_decode = Instant::now();
        let (resident, version) =
            reddb_engine::storage::resident_store::ResidentStore::from_snapshot(
                &snapshot,
                &reddb_engine::storage::manager::ManagerConfig::default(),
                true,
                1000,
            )
            .expect("");
        let decode_us = t_decode.elapsed().as_micros();
        assert_eq!(
            resident.get_collection("bench").expect("").count(),
            total_rows as usize
        );
        drop(resident);
        let mut open_us = Vec::new();
        let mut count_us = Vec::new();
        let mut pk_us = Vec::new();
        let mut range_us = Vec::new();
        let mut close_us = Vec::new();
        for _ in 0..3 {
            let t0 = Instant::now();
            let runtime =
                RedDBRuntime::with_options(RedDBOptions::embedded_single_file(&path).expect(""))
                    .expect("");
            open_us.push(t0.elapsed().as_micros());
            let t1 = Instant::now();
            let cnt = runtime.exec("SELECT COUNT(*) FROM bench");
            count_us.push(t1.elapsed().as_micros());
            assert_eq!(cnt.result.records.len(), 1);
            let t2 = Instant::now();
            let pk = runtime.exec_params(
                "SELECT id, grp, val, payload FROM bench WHERE id = $1",
                &[Value::Integer(13_579)],
            );
            pk_us.push(t2.elapsed().as_micros());
            assert_eq!(pk.result.records.len(), 1);
            assert_eq!(
                pk.result.records[0].get("id"),
                Some(&Value::Integer(13_579))
            );
            assert_eq!(
                pk.result.records[0].get("grp"),
                Some(&Value::Integer(13_579 % 100))
            );
            let t3 = Instant::now();
            let rng = runtime.exec("SELECT id FROM bench WHERE grp = 42");
            range_us.push(t3.elapsed().as_micros());
            assert_eq!(rng.result.records.len(), (total_rows / 100) as usize);
            let t4 = Instant::now();
            drop(runtime);
            close_us.push(t4.elapsed().as_micros());
        }
        eprintln!(
            "B72C_PROFILE rows={total_rows} snapshot_bytes={snapshot_len} wal_live={wal_live} version={version} \
             artifact_us={artifact_us} from_snapshot_us={decode_us} \
             open_us={open_us:?} count_us={count_us:?} pk_us={pk_us:?} range_us={range_us:?} close_us={close_us:?}"
        );
        let rt = RedDBRuntime::with_options(RedDBOptions::embedded_single_file(&path).expect(""))
            .expect("");
        let mgr = rt.db().store().get_collection("bench").expect("");
        assert_eq!(mgr.compact_recovered_rows(), 0);
        let agg = rt.exec("SELECT grp, COUNT(*) AS c, SUM(val) AS s FROM bench GROUP BY grp");
        assert_eq!(agg.result.records.len(), 100);
        assert!(rt
            .execute_query("INSERT INTO bench (id, grp, val, payload) VALUES (1, 0, 0, 'dup')")
            .is_err());
        rt.exec("INSERT INTO bench (id, grp, val, payload) VALUES (99999, 7, 777, 'fresh')");
        rt.exec("UPDATE bench SET val = 888 WHERE id = 99999");
        let updated = rt.exec("SELECT val FROM bench WHERE id = 99999");
        assert_eq!(updated.result.records.len(), 1);
        assert_eq!(
            updated.result.records[0].get("val"),
            Some(&Value::Integer(888))
        );
        rt.exec("DELETE FROM bench WHERE id = 99999");
        let gone = rt.exec("SELECT id FROM bench WHERE id = 99999");
        assert!(gone.result.records.is_empty());
    }
    #[test]
    fn b72c_clean_reopen_preserves_multimodel_indexes_flexible_ttl_and_xid() {
        let dir = tempfile::tempdir().expect("");
        let path = dir.path().join("multimodel_b72c.rdb");
        let ttl_deadline = 4_102_444_800_000i64;
        let ttl_entity_id: crate::storage::EntityId;
        let max_xid_before: u64;
        {
            let rt =
                RedDBRuntime::with_options(RedDBOptions::embedded_single_file(&path).expect(""))
                    .expect("");
            rt.exec(
                "CREATE TABLE orders (z_id INTEGER PRIMARY KEY, a_grp INTEGER, m_val INTEGER, b_note TEXT)",
            );
            rt.exec("CREATE INDEX idx_orders_grp_bt ON orders (a_grp) USING BTREE");
            rt.exec("CREATE INDEX idx_orders_val_h ON orders (m_val) USING HASH");
            rt.exec("CREATE INDEX idx_orders_grp_bm ON orders (a_grp) USING BITMAP");
            rt.exec("CREATE INDEX idx_orders_comp ON orders (a_grp, m_val) USING BTREE");
            for id in 1..=120i64 {
                rt.exec(&format!(
                    "INSERT INTO orders (z_id, a_grp, m_val, b_note) VALUES ({id}, {}, {}, 'ord-{id}')",
                    id % 12,
                    id * 5
                ));
            }
            rt.exec("DELETE FROM orders WHERE z_id IN (25, 50, 75)");
            let mgr = rt.db().store().get_collection("orders").expect("");
            let sample = mgr
                .query_all(|e| {
                    e.xmax == 0
                        && e.data.as_row().and_then(|r| r.get_field("z_id"))
                            == Some(&Value::Integer(10))
                })
                .into_iter()
                .next()
                .expect("");
            ttl_entity_id = sample.id;
            let mut meta = crate::storage::Metadata::new();
            meta.set(
                "_expires_at",
                crate::storage::MetadataValue::Int(ttl_deadline),
            );
            mgr.set_metadata(ttl_entity_id, meta).expect("");
            rt.exec("CREATE TABLE flex_items (id INTEGER PRIMARY KEY, price INTEGER) FLEXIBLE");
            rt.exec("INSERT INTO flex_items (id, price) VALUES (1, 100)");
            rt.exec(
                "INSERT INTO flex_items (id, price, color, wattage) VALUES (2, 200, 'red', 60)",
            );
            rt.exec("CREATE KV bench_kv");
            rt.exec("INSERT INTO bench_kv KV (key, value) VALUES ('k1', 'v1'), ('k2', 'v2')");
            rt.exec("CREATE DOCUMENT docs");
            rt.exec("CREATE INDEX idx_docs_kind ON docs (kind) USING HASH");
            rt.exec(r#"INSERT INTO docs DOCUMENT VALUES ({"doc_id":1,"kind":"spec","score":90})"#);
            rt.exec(r#"INSERT INTO docs DOCUMENT VALUES ({"doc_id":2,"kind":"other","score":10})"#);
            rt.exec("CREATE VECTOR vecs DIM 3 METRIC cosine");
            rt.exec(
                "INSERT INTO vecs VECTOR (dense, content) VALUES ([1.0, 0.0, 0.0], 'alpha') WITH METADATA (tag='keep')",
            );
            rt.exec(
                "INSERT INTO vecs VECTOR (dense, content) VALUES ([0.0, 1.0, 0.0], 'beta') WITH METADATA (tag='drop')",
            );
            rt.exec("CREATE GRAPH net");
            let node_id = rt.db().store().next_entity_id();
            let mut props = std::collections::HashMap::new();
            props.insert("name".to_owned(), Value::text("Ada"));
            let node = crate::storage::UnifiedEntity::graph_node(node_id, "Person", "User", props);
            rt.db().store().insert("net", node).expect("");
            rt.db()
                .store()
                .update_graph_label_index("net", "Person", node_id);
            max_xid_before = {
                let store = rt.db().store();
                let mut max_xid = 0u64;
                for name in store.list_collections() {
                    if let Some(mgr) = store.get_collection(&name) {
                        mgr.for_each_entity(|e| {
                            max_xid = max_xid.max(e.xmin).max(e.xmax);
                            true
                        });
                    }
                }
                max_xid
            };
            assert!(max_xid_before > 0);
            rt.flush().expect("");
        }
        for pass in 0..2 {
            let rt =
                RedDBRuntime::with_options(RedDBOptions::embedded_single_file(&path).expect(""))
                    .expect("");
            let reopened_store = rt.db().store();
            for name in reopened_store.list_collections() {
                if let Some(mgr) = reopened_store.get_collection(&name) {
                    let mut scanned = 0u64;
                    mgr.for_each_entity(|e| {
                        scanned = scanned.max(e.xmin).max(e.xmax);
                        true
                    });
                    assert!(mgr.resident_max_xid() >= scanned);
                }
            }
            assert!(rt.snapshot_manager().peek_next_xid() > max_xid_before);
            let pk = rt.exec_params(
                "SELECT z_id, a_grp, m_val, b_note FROM orders WHERE z_id = $1",
                &[Value::Integer(42)],
            );
            assert_eq!(pk.result.records.len(), 1);
            assert_eq!(
                pk.result.records[0].get("b_note"),
                Some(&Value::text("ord-42"))
            );
            let range = rt.exec("SELECT z_id FROM orders WHERE a_grp >= 2 AND a_grp <= 4");
            assert_eq!(range.result.records.len(), 28);
            let hash_q = rt.exec("SELECT z_id FROM orders WHERE m_val = 200");
            assert_eq!(hash_q.result.records.len(), 1);
            assert_eq!(
                hash_q.result.records[0].get("z_id"),
                Some(&Value::Integer(40))
            );
            let comp_q = rt.exec("SELECT z_id FROM orders WHERE a_grp = 4 AND m_val = 200");
            assert_eq!(comp_q.result.records.len(), 1);
            let cnt = rt.exec("SELECT COUNT(*) AS n FROM orders");
            assert_eq!(cnt.result.records[0].get("n"), Some(&Value::Integer(117)));
            let grp = rt.exec("SELECT a_grp, SUM(m_val) AS s FROM orders GROUP BY a_grp");
            assert_eq!(grp.result.records.len(), 12);
            let mgr = rt.db().store().get_collection("orders").expect("");
            assert_eq!(
                mgr.metadata_expiry_deadline(ttl_entity_id),
                Some(ttl_deadline as u64)
            );
            let flex = rt.exec("SELECT * FROM flex_items WHERE id = 2");
            assert_eq!(flex.result.records.len(), 1);
            assert_eq!(
                flex.result.records[0].get("color"),
                Some(&Value::text("red"))
            );
            assert_eq!(
                flex.result.records[0].get("wattage"),
                Some(&Value::Integer(60))
            );
            let flex1 = rt.exec("SELECT id, color FROM flex_items WHERE id = 1");
            assert!(matches!(
                flex1.result.records[0].get("color"),
                None | Some(Value::Null)
            ));
            let kv = rt.exec("SELECT value FROM bench_kv WHERE key = 'k2'");
            assert_eq!(kv.result.records.len(), 1);
            assert_eq!(kv.result.records[0].get("value"), Some(&Value::text("v2")));
            let doc = rt.exec("SELECT body FROM docs WHERE kind = 'spec'");
            assert_eq!(doc.result.records.len(), 1);
            let vec_q = rt
                .exec(
                    "VECTOR SEARCH vecs SIMILAR TO [1.0, 0.0, 0.0] WHERE tag = 'keep' MODE EXACT LIMIT 5",
                );
            assert_eq!(vec_q.result.records.len(), 1);
            assert_eq!(
                rt.db()
                    .store()
                    .lookup_graph_nodes_by_label_in("net", "Person")
                    .len(),
                1
            );
            if pass == 0 {
                rt.flush().expect("");
            }
        }
    }
    #[test]
    fn b72c_dirty_wal_replay_and_atomic_tx_reopen_parity() {
        let dir = tempfile::tempdir().expect("");
        let path = dir.path().join("dirty_wal_b72c.rdb");
        let crash_path = dir.path().join("dirty_wal_b72c_crash.rdb");
        {
            let rt =
                RedDBRuntime::with_options(RedDBOptions::embedded_single_file(&path).expect(""))
                    .expect("");
            rt.exec(
                "CREATE TABLE ledger (z_id INTEGER PRIMARY KEY, a_bucket INTEGER, amount INTEGER)",
            );
            rt.exec("CREATE INDEX idx_ledger_bucket ON ledger (a_bucket) USING BTREE");
            let mut sql = String::from("INSERT INTO ledger (z_id, a_bucket, amount) VALUES ");
            for i in 1..=500i64 {
                if i > 1 {
                    sql.push(',');
                }
                sql.push_str(&format!("({i}, {}, {})", i % 10, i * 2));
            }
            rt.exec(&sql);
            rt.flush().expect("");
            rt.exec("BEGIN");
            for i in 501..=520i64 {
                rt.exec(&format!(
                    "INSERT INTO ledger (z_id, a_bucket, amount) VALUES ({i}, {}, {})",
                    i % 10,
                    i * 3
                ));
            }
            rt.exec("UPDATE ledger SET amount = 99999 WHERE z_id = 10");
            rt.exec("DELETE FROM ledger WHERE z_id = 20");
            rt.exec("COMMIT");
            std::fs::copy(&path, &crash_path).expect("");
        }
        let artifact = crate::storage::EmbeddedRdbArtifact::open(&crash_path).expect("");
        assert!(artifact.manifest.wal_live_bytes > 0);
        drop(artifact);
        let rt =
            RedDBRuntime::with_options(RedDBOptions::embedded_single_file(&crash_path).expect(""))
                .expect("");
        let cnt = rt.exec("SELECT COUNT(*) AS n FROM ledger");
        assert_eq!(cnt.result.records[0].get("n"), Some(&Value::Integer(519)));
        let upd = rt.exec_params(
            "SELECT amount FROM ledger WHERE z_id = $1",
            &[Value::Integer(10)],
        );
        assert_eq!(
            upd.result.records[0].get("amount"),
            Some(&Value::Integer(99999))
        );
        let del = rt.exec_params(
            "SELECT z_id FROM ledger WHERE z_id = $1",
            &[Value::Integer(20)],
        );
        assert!(del.result.records.is_empty());
        let wal_row = rt.exec_params(
            "SELECT amount FROM ledger WHERE z_id = $1",
            &[Value::Integer(520)],
        );
        assert_eq!(
            wal_row.result.records[0].get("amount"),
            Some(&Value::Integer(520 * 3))
        );
        let bucket0 = rt.exec("SELECT z_id FROM ledger WHERE a_bucket = 0");
        assert_eq!(bucket0.result.records.len(), 51);
    }
    #[test]
    fn b72c_negative_control_corrupt_embedded_snapshot_rejected() {
        let dir = tempfile::tempdir().expect("");
        let path = dir.path().join("corrupt_b72c.rdb");
        {
            let rt =
                RedDBRuntime::with_options(RedDBOptions::embedded_single_file(&path).expect(""))
                    .expect("");
            rt.exec("CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT)");
            rt.exec("INSERT INTO items (id, label) VALUES (1, 'ok'), (2, 'good')");
            rt.flush().expect("");
            rt.exec("INSERT INTO items (id, label) VALUES (3, 'third')");
            rt.flush().expect("");
        }
        let open = crate::storage::EmbeddedRdbArtifact::open(&path).expect("");
        let wal_end = (open.manifest.wal_region_offset + open.manifest.wal_region_bytes) as usize;
        let snap_bytes = crate::storage::EmbeddedRdbArtifact::read_snapshot(&open)
            .expect("")
            .expect("");
        drop(open);
        let mut corrupt_snap = snap_bytes;
        let mid = corrupt_snap.len() / 2;
        corrupt_snap[mid] ^= 0xA5;
        assert!(crate::storage::unified::UnifiedStore::load_from_bytes(&corrupt_snap).is_err());
        let mut raw = std::fs::read(&path).expect("");
        assert!(raw.len() > wal_end + 32);
        for byte in &mut raw[wal_end..] {
            *byte ^= 0xA5;
        }
        std::fs::write(&path, &raw).expect("");
        let err = RedDBRuntime::with_options(RedDBOptions::embedded_single_file(&path).expect(""));
        assert!(err.is_err());
    }
    #[test]
    fn embedded_cold_open_skips_blocking_fsync_probe_and_preserves_config_invariants() {
        let dir = tempfile::tempdir().expect("");
        let path = dir.path().join("cold_embedded.rdb");
        {
            let rt =
                RedDBRuntime::with_options(RedDBOptions::embedded_single_file(&path).expect(""))
                    .expect("");
            assert_eq!(rt.hardware_envelope().baseline_fsync_us, 0);
            let probe_files: Vec<_> = std::fs::read_dir(dir.path())
                .expect("")
                .filter_map(Result::ok)
                .filter(|entry| {
                    entry
                        .file_name()
                        .to_string_lossy()
                        .starts_with(".reddb-hw-probe-")
                })
                .collect();
            assert!(probe_files.is_empty());
            let store = rt.db().store();
            for key in [
                "system.os",
                "system.pid",
                "system.started_at",
                "vcs.default_branch",
                "storage.deploy.profile",
            ] {
                assert!(store.try_get_config(key).expect("").is_some());
            }
            rt.exec("CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)");
            rt.exec("INSERT INTO notes (id, body) VALUES (1, 'hello')");
            rt.flush().expect("");
        }
        {
            let reopened =
                RedDBRuntime::with_options(RedDBOptions::embedded_single_file(&path).expect(""))
                    .expect("");
            assert_eq!(reopened.hardware_envelope().baseline_fsync_us, 0);
            let store = reopened.db().store();
            assert!(store.try_get_config("system.os").expect("").is_some());
            assert_eq!(
                store.try_get_config("vcs.default_branch").expect(""),
                Some(Value::text("main"))
            );
            let rows = reopened.exec("SELECT body FROM notes WHERE id = 1");
            assert_eq!(rows.result.records.len(), 1);
            assert_eq!(
                rows.result.records[0].get("body"),
                Some(&Value::text("hello"))
            );
        }
        let artifact = crate::storage::EmbeddedRdbArtifact::open(&path).expect("");
        assert_eq!(artifact.manifest.wal_live_bytes, 0);
    }
    #[test]
    fn server_profile_open_retains_hardware_fsync_probe() {
        let dir = tempfile::tempdir().expect("");
        let path = dir.path().join("server_probe.rdb");
        let options = RedDBOptions::persistent(&path)
            .with_storage_profile(
                crate::storage::profile::StorageDeployPreset::PrimaryReplicaDev.selection(),
            )
            .expect("");
        let rt = RedDBRuntime::with_options(options).expect("");
        let env = rt.hardware_envelope();
        assert!(
            env.baseline_fsync_us > 0
                || env.storage_tier == reddb_file::fs_probe::StorageTier::Tmpfs
        );
    }
}
