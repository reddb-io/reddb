//! Runtime bootstrap / constructor / handle accessors.
//!
//! Extracted verbatim from `impl_core.rs` (impl_core slice 8/10, issue #1629).
//! Houses the in-memory / options constructors, the ~800-line `with_pool`
//! constructor (moved verbatim — restructuring it is future work), snapshot
//! rehydration and materialized-view backing lifecycle, system keyed-collection
//! bootstrap, and the db / index-store / schema-vocabulary / auth-store /
//! oauth / browser-token / registry handle accessors.
//!
//! - **Free helpers** — `view_records_to_entities`,
//!   `system_keyed_collection_contract`, `table_row_index_fields`.
use super::impl_config_secret::seed_storage_deploy_config;
use super::*;

/// Cap on bytes held in the scratch directory: `REDDB_TEMP_MAX_BYTES`
/// (`0` = no cap), else a quarter of the free space on its volume at open, so
/// a runaway spill fails its query before the database's own writes do.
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

/// Convert the rows produced by a materialized-view body into
/// `UnifiedEntity` table rows targeting the backing collection.
/// Issue #595 slice 9c — feeds `UnifiedStore::refresh_collection`.
///
/// Graph fragments and vector hits are ignored: a materialized view
/// is a relational result set (SELECT-shaped); slices 11+ may extend
/// this once we have a richer view body shape. Each row materialises
/// the union of its schema-bound columns + overflow.
pub(crate) fn view_records_to_entities(
    table: &str,
    records: &[crate::storage::query::unified::UnifiedRecord],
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
            crate::storage::EntityData::Row(crate::storage::RowData {
                columns: Vec::new(),
                named: Some(Box::new(named)),
                schema: None,
            }),
        );
        out.push(entity);
    }
    out
}

pub(super) fn system_keyed_collection_contract(
    name: &str,
    model: crate::catalog::CollectionModel,
) -> crate::physical::CollectionContract {
    let now = crate::utils::now_unix_millis() as u128;
    crate::physical::CollectionContract {
        graph_contract: None,
        name: name.to_string(),
        description: None,
        description_generated: false,
        declared_model: model,
        schema_mode: crate::catalog::SchemaMode::Dynamic,
        origin: crate::physical::ContractOrigin::Implicit,
        version: 1,
        created_at_unix_ms: now,
        updated_at_unix_ms: now,
        default_ttl_ms: None,
        vector_dimension: None,
        vector_metric: None,
        vector_index_strategy: crate::catalog::VectorIndexStrategy::Standard,
        context_index_fields: Vec::new(),
        declared_columns: Vec::new(),
        table_def: None,
        timestamps_enabled: false,
        context_index_enabled: false,
        metrics_raw_retention_ms: None,
        pg_publications: Vec::new(),
        metrics_rollup_policies: Vec::new(),
        metrics_tenant_identity: None,
        metrics_namespace: None,
        append_only: false,
        subscriptions: Vec::new(),
        analytics_config: Vec::new(),
        session_key: None,
        session_gap_ms: None,
        retention_duration_ms: None,
        retention_column: None,
        analytical_storage: None,

        ai_policy: None,
        stream_config: None,
    }
}

pub(crate) fn table_row_index_fields(
    entity: &crate::storage::unified::entity::UnifiedEntity,
) -> Vec<(String, reddb_types::Value)> {
    let crate::storage::EntityData::Row(row) = &entity.data else {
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

// Preserve the caller's thread-local context when it has the usual Rust
// worker stack or larger. Windows also allows 1 MiB host threads.
#[cfg(windows)]
fn recovery_needs_larger_stack() -> bool {
    let (mut low, mut high) = (0, 0);
    // SAFETY: both outputs point to distinct live usize values. Windows
    // writes the calling thread's stack bounds synchronously.
    unsafe {
        windows_sys::Win32::System::Threading::GetCurrentThreadStackLimits(&mut low, &mut high);
    }
    high.saturating_sub(low) < 2 * 1024 * 1024
}

impl RedDBRuntime {
    /// Open a process-local database without a data or WAL file.
    pub fn memory_only() -> RedDBResult<Self> {
        Self::with_options(RedDBOptions::memory_only())
    }

    /// Legacy constructor for a database backed by a temporary file.
    pub fn in_memory() -> RedDBResult<Self> {
        Self::with_options(RedDBOptions::temporary())
    }

    pub fn flush(&self) -> RedDBResult<()> {
        if let Some(repl) = self.primary_replication() {
            repl.sync_durable_projections()
                .map_err(|err| RedDBError::Internal(err.to_string()))?;
            repl.flush_dirty_slots();
        }
        let store = self.inner.db.snapshot().store();
        let publication = store.vault_publication_lock.lock();
        let btree_checkpoint = self.index_store_ref().paged_btree_checkpoint();
        self.inner
            .db
            .snapshot()
            .flush_local_only()
            .map_err(|err| RedDBError::Internal(err.to_string()))?;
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

    /// Handle to the intent-lock manager for tests + introspection.
    /// Production code acquires via `LockerGuard::new(rt.lock_manager())`
    /// rather than touching the manager directly.
    pub fn lock_manager(&self) -> std::sync::Arc<crate::runtime::lock_manager::LockManager> {
        self.inner.lock_manager.clone()
    }

    /// Process-local governance registry for managed policy/config guardrails.
    pub fn config_registry(&self) -> std::sync::Arc<crate::auth::registry::ConfigRegistry> {
        self.inner.config_registry.clone()
    }

    pub fn query_audit(&self) -> std::sync::Arc<crate::runtime::query_audit::QueryAuditStream> {
        self.inner.query_audit.clone()
    }

    pub fn control_events_require_persistence(&self) -> bool {
        self.inner.control_event_config.require_persistence()
    }

    pub fn control_event_config(&self) -> crate::runtime::control_events::ControlEventConfig {
        self.inner.control_event_config
    }

    pub fn control_event_ledger(
        &self,
    ) -> Arc<dyn crate::runtime::control_events::ControlEventLedger> {
        self.inner.control_event_ledger.read().clone()
    }

    #[doc(hidden)]
    pub fn replace_control_event_ledger_for_tests(
        &self,
        ledger: Arc<dyn crate::runtime::control_events::ControlEventLedger>,
    ) {
        *self.inner.control_event_ledger.write() = ledger;
    }

    #[inline(never)]
    pub fn with_options(options: RedDBOptions) -> RedDBResult<Self> {
        Self::with_pool(options, ConnectionPoolConfig::default())
    }

    /// The memory budget resolved at boot (ADR 0073 §1). Immutable for the
    /// process lifetime; echoed by the boot log and the `red.stats` budget
    /// section.
    pub fn memory_budget(&self) -> crate::storage::memory_budget::MemoryBudget {
        self.inner.memory_budget
    }

    /// Boot-resolved host/container CPU, RAM, and storage envelope.
    pub fn hardware_envelope(&self) -> &crate::utils::HardwareEnvelope {
        &self.inner.hardware_envelope
    }

    /// Hardware-derived concurrency, WAL, replication, and maintenance plan.
    pub fn auto_tuning_plan(&self) -> crate::utils::AutoTuningPlan {
        self.inner.auto_tuning_plan
    }

    /// Live neighbor-aware runtime hardware governor (`HardwareEnvelope` v2).
    pub fn hardware_governor(&self) -> &crate::utils::HardwareGovernor {
        &self.inner.hardware_governor
    }

    /// Per-queue lock-striped hot in-memory index.
    pub(crate) fn queue_hot_index(&self) -> &crate::runtime::queue_hot_index::QueueHotIndex {
        &self.inner.queue_hot_index
    }

    /// The one shared accounting pool (ADR 0073 §2). Per-pool shares are fixed
    /// at boot; live usage is refreshed by
    /// [`RedDBRuntime::refresh_memory_accounting`].
    pub fn memory_accounting(&self) -> &crate::storage::memory_pools::MemoryAccounting {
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
        // Native Windows hosts may enter with a 1 MiB stack. Recovery
        // includes both page replay and runtime catalog reconstruction.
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
                .map_err(|error| RedDBError::Internal(format!("start recovery: {error}")))?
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
        // PLAN.md Phase 9.1 — capture wall-clock before storage
        // open so the cold-start phase markers can be backfilled
        // once Lifecycle is constructed below. Storage open
        // encapsulates auto-restore + WAL replay; we treat the
        // whole window as one combined "restore" + "wal_replay"
        // phase split at the same boundary because the storage
        // layer doesn't yet emit a finer signal.
        let boot_open_start_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);
        // ADR 0073 §1 — resolve the one memory budget before anything is
        // opened, so a nonsensical operator value fails the boot before the
        // process touches disk. The log line fires once per process.
        let memory_budget = crate::storage::memory_budget::resolve_for_boot(
            options.storage_profile.deploy_profile,
            options.memory_budget_bytes,
        )
        .map_err(|err| RedDBError::InvalidConfig(err.to_string()))?;
        crate::storage::memory_budget::log_resolved_once(&memory_budget);
        // ADR 0073 §2 — divide the budget among the pools before any of them
        // is constructed. Uses Big-RAM adaptive shares (`45%`/`65%` PageCache
        // on `>= 4 GiB`/`>= 16 GiB`) unless `REDDB_DISABLE_AUTOTUNED_PAGE_CACHE_BUDGET=1`
        // reverts to legacy fixed `20%` shares; `< 4 GiB` and Serverless are identical.
        let memory_shares = crate::utils::hardware_envelope::resolve_boot_memory_shares(
            memory_budget,
            options.storage_profile.deploy_profile,
        );
        memory_shares.log_once();
        let embedded_single_file = options.storage_profile.deploy_profile
            == crate::storage::DeployProfile::Embedded
            && options.storage_profile.packaging == crate::storage::StoragePackaging::SingleFile;
        // Standalone embedded single-file opens skip the blocking 9-fsync boot
        // micro-benchmark (which adds ~200+ ms on cold process starts) unless
        // explicitly opted in via `REDDB_ENABLE_EMBEDDED_FSYNC_PROBE=1`.
        // Server / replicated / scratch-dir profiles keep full hardware probing.
        let embedded_local_open = embedded_single_file
            && options.replication.role == crate::replication::ReplicationRole::Standalone
            && options.scratch_dir.is_none();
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
        let hardware_envelope = crate::utils::HardwareEnvelope::from_parts(
            effective_vcpus,
            cpu_quota_source,
            physical_cpus,
            memory_budget,
            storage_probe,
        );
        let auto_tuning_plan =
            hardware_envelope.derive_tuning_plan(options.storage_profile.deploy_profile);
        hardware_envelope.log_once(&auto_tuning_plan);
        // Propagate the hardware-derived group-commit window directly into
        // `GroupCommitOptions` when the caller left `window_ms` at auto (`0`).
        // Fast NVMe (`group_commit_window_us == 0`) gets `Some(0)` -> true
        // `Duration::ZERO` (preventing fallback to the 200 µs floor), while
        // slow microSD/network mounts (`>= 1000 µs`) set `window_ms` and
        // `window_us_override`.
        if options.group_commit.window_ms == 0 && options.group_commit.window_us_override.is_none()
        {
            // When standalone embedded local opens skip the fsync benchmark on
            // local non-rotational storage, avoid defaulting single-writer
            // autocommits to a 250 us coalescing sleep.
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
        // A must-exist open may hydrate a missing local store from a
        // replica or remote backup. Let that gate run before creating or
        // cleaning scratch files when there is no local store yet.
        let claim_scratch = || -> RedDBResult<_> {
            Ok(match (&options.scratch_dir, &options.data_path) {
                (Some(dir), Some(data_path)) => Some(
                    reddb_file::host::ScratchDir::claim(dir, data_path, scratch_limit_bytes(dir))
                        .map_err(|err| {
                        RedDBError::InvalidConfig(format!(
                            "scratch directory {}: {err}",
                            dir.display()
                        ))
                    })?,
                ),
                (Some(dir), None) => {
                    return Err(RedDBError::InvalidConfig(format!(
                        "scratch directory {} needs a data path",
                        dir.display()
                    )))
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
        let mut raw_db = RedDB::open_with_options(&options).map_err(|err| {
            match err.downcast::<crate::storage::StoreError>() {
                Ok(store_err) => RedDBError::from(*store_err),
                Err(err) => RedDBError::Internal(err.to_string()),
            }
        })?;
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
        let env_config_overrides = crate::runtime::config_overlay::collect_env_overrides();
        // Query results are disposable. Do not create a second persistent
        // database outside the .rdb and its WAL for the cache.
        let cache_l1_share = memory_shares.blob_cache_l1_bytes();
        let cache_l1_default = u64::try_from(cache_l1_share).unwrap_or(u64::MAX);
        let configured_l1 = usize::try_from(boot_cache_u64(
            db.store().as_ref(),
            &env_config_overrides,
            "cache.blob.l1_bytes_max",
            cache_l1_default,
        ))
        .map_err(|_| RedDBError::InvalidConfig("cache.blob.l1_bytes_max is too large".into()))?;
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
        .map_err(|_| RedDBError::InvalidConfig("cache.blob.max_namespaces is too large".into()))?;
        if configured_namespaces == 0 {
            return Err(RedDBError::InvalidConfig(
                "cache.blob.max_namespaces must be greater than zero".into(),
            ));
        }
        let configured_namespace_bytes = usize::try_from(boot_cache_u64(
            db.store().as_ref(),
            &env_config_overrides,
            "cache.blob.namespace_bytes_max",
            u64::try_from(configured_l1).unwrap_or(u64::MAX),
        ))
        .map_err(|_| {
            RedDBError::InvalidConfig("cache.blob.namespace_bytes_max is too large".into())
        })?;
        if configured_namespace_bytes == 0 {
            return Err(RedDBError::InvalidConfig(
                "cache.blob.namespace_bytes_max must be greater than zero".into(),
            ));
        }
        let result_blob_cache_config = crate::storage::cache::BlobCacheConfig::default()
            // The cache-specific setting may reserve less memory, but never
            // escapes the process-wide memory budget.
            .with_l1_bytes_max(configured_l1.min(cache_l1_share))
            .with_namespace_bytes_max(
                configured_namespace_bytes
                    .min(configured_l1)
                    .min(cache_l1_share),
            )
            // Zero is the explicit off switch. Read-only runtimes cannot
            // maintain expiry/invalidation state in the internal collection.
            .with_l2_bytes_max(if options.read_only { 0 } else { configured_l2 })
            .with_max_namespaces(configured_namespaces);
        let result_blob_cache = crate::storage::cache::BlobCache::open_with_internal_l2(
            result_blob_cache_config,
            db.store(),
        )
        .map_err(|err| {
            RedDBError::Internal(format!(
                "open single-file result Blob Cache failed: {err:?}"
            ))
        })?;
        let storage_ready_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);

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
        let runtime_ledger = Arc::new(crate::runtime::control_events::RuntimeLedger::new(
            db.store(),
        ));
        let control_event_ledger: Arc<dyn crate::runtime::control_events::ControlEventLedger> =
            Arc::clone(&runtime_ledger)
                as Arc<dyn crate::runtime::control_events::ControlEventLedger>;
        // The process-wide layout is for diagnostics. Another database can
        // replace it between opening the store and constructing these sinks.
        let (audit_dest, slow_dest) = options
            .resolve_tiered_layout()
            .filter(|_| options.mode.is_persistent() && !options.read_only)
            .map(|(_, paths)| (paths.audit_log_destination, paths.slow_log_destination))
            .unwrap_or((
                crate::storage::layout::LogDestination::Stderr,
                crate::storage::layout::LogDestination::Stderr,
            ));
        let effective_vcpus = hardware_envelope.effective_vcpus;
        let hardware_governor = Arc::new(crate::utils::HardwareGovernor::new(
            &hardware_envelope,
            &auto_tuning_plan,
            options.storage_profile.deploy_profile,
        ));
        // Wire HardwareEnvelope's PG 19 split `readahead_distance` / `combine_distance`
        // cold-scan config into the live native Pager before serving user queries.
        if let Some(pager) = db.store().pager() {
            pager.configure_read_stream(
                auto_tuning_plan.read_stream_config(
                    crate::storage::engine::PAGE_SIZE,
                    hardware_governor.mode(),
                ),
            );
        }
        let bg_maintenance_low_priority = auto_tuning_plan.bg_maintenance_low_priority;
        let has_persisted_result_cache = result_blob_cache.namespace_exists("runtime.result_cache")
            || result_blob_cache.namespace_exists(ASK_ANSWER_CACHE_NAMESPACE);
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
                memory_accounting: Arc::new(
                    crate::storage::memory_pools::MemoryAccounting::from_shares(
                        memory_budget,
                        memory_shares,
                    ),
                ),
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
                cdc: crate::replication::cdc::CdcBuffer::new(
                    options
                        .cdc_buffer_capacity
                        .or_else(|| {
                            std::env::var("REDDB_CDC_BUFFER_CAPACITY")
                                .ok()
                                .and_then(|raw| raw.trim().parse::<usize>().ok())
                        })
                        .unwrap_or(match options.storage_profile.deploy_profile {
                            crate::storage::DeployProfile::Embedded
                            | crate::storage::DeployProfile::Serverless => 16_384,
                            crate::storage::DeployProfile::PrimaryReplica
                            | crate::storage::DeployProfile::Cluster => 100_000,
                        }),
                ),
                checkpoint_projection_stats: super::CheckpointProjectionStats::default(),
                scrub_state: parking_lot::Mutex::new(super::ScrubRuntimeState::default()),
                checkpoint_columnar_emission_budget_chunks: options
                    .checkpoint_columnar_emission_budget_chunks,
                columnar_projection_size_floor_rows: options.columnar_projection_size_floor_rows,
                sealed_series: Default::default(),
                backup_scheduler: crate::replication::scheduler::BackupScheduler::new(3600),
                query_cache: parking_lot::RwLock::new(
                    crate::storage::query::planner::cache::PlanCache::new(1000),
                ),
                fast_point_lookup_cache: parking_lot::RwLock::new(HashMap::new()),
                fast_range_limit_cache: parking_lot::RwLock::new(HashMap::new()),
                fast_param_insert_cache: parking_lot::RwLock::new(HashMap::new()),
                fast_param_update_cache: parking_lot::RwLock::new(HashMap::new()),
                runtime_cache_id: {
                    static NEXT_RUNTIME_CACHE_ID: std::sync::atomic::AtomicU64 =
                        std::sync::atomic::AtomicU64::new(1);
                    NEXT_RUNTIME_CACHE_ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
                },
                result_blob_cache,
                result_cache_format_lock: parking_lot::Mutex::new(()),
                result_blob_promotion: parking_lot::Mutex::new(()),
                result_blob_entries: parking_lot::RwLock::new((
                    HashMap::new(),
                    std::collections::VecDeque::new(),
                    has_persisted_result_cache,
                    0,
                    HashSet::new(),
                    None,
                    db.store().result_cache_epoch().unwrap_or(0),
                )),
                ask_threads: Default::default(),
                ask_answer_cache_entries: parking_lot::RwLock::new((
                    HashSet::new(),
                    std::collections::VecDeque::new(),
                )),
                result_cache_hits: std::sync::atomic::AtomicU64::new(0),
                result_cache_misses: std::sync::atomic::AtomicU64::new(0),
                result_cache_evictions: std::sync::atomic::AtomicU64::new(0),
                result_cache_revision: std::sync::atomic::AtomicU64::new(0),
                result_cache_populated: std::sync::atomic::AtomicBool::new(
                    has_persisted_result_cache,
                ),
                ask_daily_spend: parking_lot::RwLock::new(HashMap::new()),
                queue_message_locks: parking_lot::RwLock::new(HashMap::new()),
                rmw_locks: RmwLockTable::new(),
                row_reservations: Default::default(),
                planner_dirty_tables: parking_lot::RwLock::new(HashSet::new()),
                ec_registry: Arc::new(crate::ec::config::EcRegistry::new()),
                ec_pending_sizes: Default::default(),
                config_registry: Arc::new(crate::auth::registry::ConfigRegistry::new()),
                ec_worker: crate::ec::worker::EcWorker::new(),
                auth_store: parking_lot::RwLock::new(None),
                auth_store_present: std::sync::atomic::AtomicBool::new(false),
                oauth_validator: parking_lot::RwLock::new(None),
                #[cfg(not(target_family = "wasm"))]
                browser_token_authority: parking_lot::RwLock::new(None),
                views: Default::default(),
                altered_views: parking_lot::Mutex::new(HashSet::new()),
                materialized_views: parking_lot::RwLock::new(
                    crate::storage::cache::result::MaterializedViewCache::new(),
                ),
                retention_sweeper: parking_lot::RwLock::new(
                    crate::runtime::retention_sweeper::RetentionSweeperState::new(),
                ),
                transaction_state: crate::runtime::transaction_state::TransactionState::new(),
                env_config_overrides,
                lock_manager: Arc::new({
                    // Sourced from the matrix: Tier B key
                    // `concurrency.locking.deadlock_timeout_ms`
                    // (default 5000). Env var wins at boot so
                    // operators can tune without touching red.config.
                    let env = crate::runtime::config_overlay::collect_env_overrides();
                    let timeout_ms = env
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
                    let cfg = crate::runtime::lock_manager::LockConfig {
                        default_timeout: std::time::Duration::from_millis(timeout_ms),
                        ..Default::default()
                    };
                    crate::runtime::lock_manager::LockManager::new(cfg)
                }),
                rls_policies: parking_lot::RwLock::new(HashMap::new()),
                rls_enabled_tables: parking_lot::RwLock::new(HashSet::new()),
                rls_enabled_count: std::sync::atomic::AtomicUsize::new(0),
                rls_subquery_policies: std::sync::atomic::AtomicBool::new(false),
                rls_requires_policy: parking_lot::RwLock::new(HashSet::new()),
                masked_tables: parking_lot::RwLock::new(HashMap::new()),
                masked_tables_count: std::sync::atomic::AtomicUsize::new(0),
                foreign_tables: Arc::new(crate::storage::fdw::ForeignTableRegistry::with_builtins()),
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
                queue_wait_registry: std::sync::Arc::new(
                    crate::runtime::queue_wait_registry::QueueWaitRegistry::new(),
                ),
                stream_coordinator: std::sync::Arc::new(
                    crate::runtime::stream_coordinator::StreamCoordinator::new(),
                ),
                queue_hot_index: std::sync::Arc::new(
                    crate::runtime::queue_hot_index::QueueHotIndex::new(
                        memory_budget.resolved_bytes,
                        effective_vcpus,
                        options.storage_profile.deploy_profile,
                    ),
                ),
                pending_queue_wakes: parking_lot::RwLock::new(HashMap::new()),
                tenant_tables: parking_lot::RwLock::new(HashMap::new()),
                ddl_epoch: std::sync::atomic::AtomicU64::new(0),
                write_gate,
                commit_settings: crate::replication::commit_policy::CommitSettings::from_env(),
                lifecycle: crate::runtime::lifecycle::Lifecycle::new(),
                resource_limits,
                query_budget_slots: AtomicU64::new(0),
                audit_log: if !options.mode.is_persistent() {
                    Arc::new(crate::runtime::audit_log::AuditLogger::stderr())
                } else {
                    // Default audit-log path for the temporary case
                    // sits in the system temp dir; persistent runs
                    // place it next to the resolved data file.
                    //
                    // gh-471 iter 2: route through the resolved
                    // `LogDestination`. Performance/Max tiers emit a
                    // file-backed log destination under the file-owned
                    // support-directory logs tier;
                    // lower tiers / ephemeral runs report `Stderr`
                    // and we keep the legacy file-next-to-data sink.
                    // #1375 — single-file embedded mode keeps the data
                    // directory to exactly the `.rdb` artifact, so the audit
                    // log must NOT land as a sibling. Route it to a
                    // runtime-unique temp location even when a data path is
                    // set; only the non-embedded case uses the data dir.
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
                    if !matches!(audit_dest, crate::storage::layout::LogDestination::File(_))
                        && (embedded_single_file
                            || options.read_only
                            || options
                                .metadata
                                .contains_key(crate::api::EPHEMERAL_RUNTIME_METADATA_KEY))
                    {
                        // The Stderr/Syslog lower-tier sink resolves to a
                        // `for_data_path` sibling that collides across concurrent
                        // temp-dir runtimes — nextest's process-per-test model
                        // truncates one shared file, flaking audit assertions.
                        // Pin a unique sibling for these short-lived ephemeral /
                        // single-file embedded runtimes. The file-owned support-
                        // dir tier (`File`) is already per-data unique, so leave
                        // it to `for_destination` (#1375: the embedded audit then
                        // still never lands a sibling next to the `.rdb`).
                        let audit_path = reddb_file::layout::sibling_path(
                            &data_path,
                            &reddb_file::layout::sidecar_file_name(&data_path, "audit.log"),
                        );
                        Arc::new(crate::runtime::audit_log::AuditLogger::with_path(
                            audit_path,
                        ))
                    } else {
                        Arc::new(crate::runtime::audit_log::AuditLogger::for_destination(
                            &audit_dest,
                            &data_path,
                        ))
                    }
                },
                control_event_ledger: parking_lot::RwLock::new(control_event_ledger),
                runtime_ledger,
                control_event_config: options.control_events,
                query_audit: Arc::new(crate::runtime::query_audit::QueryAuditStream::new(
                    db.store(),
                    options.query_audit.clone(),
                )),
                lease_lifecycle: std::sync::OnceLock::new(),
                serverless_wal_archive: std::sync::OnceLock::new(),
                routing_primary_endpoints: parking_lot::RwLock::new(Default::default()),
                #[cfg(not(target_family = "wasm"))]
                volume_observations: Default::default(),
                replica_apply_metrics: std::sync::Arc::new(
                    crate::replication::logical::ReplicaApplyMetrics::default(),
                ),
                replica_relay_materialization: parking_lot::ReentrantMutex::new(()),
                replica_link_metrics: std::sync::Arc::new(
                    crate::replication::reconnect::ReplicaLinkMetrics::default(),
                ),
                replica_watermark_signal: std::sync::Arc::new(
                    crate::replication::lsn_wait::LsnWaitRegistry::new(),
                ),
                replication_state,
                quota_bucket: crate::runtime::quota_bucket::QuotaBucket::from_env(),
                schema_vocabulary: parking_lot::RwLock::new(
                    crate::runtime::schema_vocabulary::SchemaVocabulary::new(),
                ),
                description_enrichment: parking_lot::Mutex::new(Default::default()),
                slow_query_logger: {
                    // Issue #205 — slow-query sink lives in the same
                    // directory the audit log uses, so backup/restore
                    // ships them together. Threshold + sample-pct
                    // default conservatively (1 s, 100% sampling) so
                    // emitted lines are rare and complete. Operators
                    // tune via env / config matrix in a follow-up.
                    //
                    // gh-471 iter 2: same routing as the audit log —
                    // `LogDestination::File(...)` for Performance/Max
                    // lands under the file-owned support-directory logs tier;
                    // lower tiers fall back to `red-slow.log` in the
                    // data directory.
                    // #1375 — see the audit-log note above: single-file mode
                    // never writes the slow-query log as a sibling of the
                    // `.rdb`. Route to a process-unique temp dir when embedded,
                    // regardless of the data path.
                    // A server (one that owns a scratch directory) keeps even
                    // this fallback on its data volume, beside the audit log.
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
                    crate::telemetry::slow_query_logger::SlowQueryLogger::for_destination(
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
                claim_telemetry: Arc::new(
                    crate::runtime::claim_telemetry::ClaimTelemetryCounters::default(),
                ),
                queue_telemetry: Arc::new(
                    crate::runtime::queue_telemetry::QueueTelemetryCounters::default(),
                ),
                query_latency_telemetry: Arc::new(
                    crate::runtime::query_latency_telemetry::QueryLatencyTelemetry::default(),
                ),
                occupancy_sampler: Arc::new(
                    crate::runtime::occupancy_sampler::OccupancySampler::new(),
                ),
                node_load_telemetry: Arc::new(
                    crate::runtime::node_load_telemetry::NodeLoadTelemetry::default(),
                ),
                queue_presence: Arc::new(
                    crate::storage::queue::presence::ConsumerPresenceRegistry::new(),
                ),
                vector_introspection: Arc::new(
                    crate::storage::vector::introspection::VectorIntrospectionRegistry::new(),
                ),
                kv_tag_index: crate::runtime::KvTagIndex::default(),
                chain_tip_cache: parking_lot::Mutex::new(HashMap::new()),
                chain_integrity_broken: parking_lot::Mutex::new(HashMap::new()),
                integrity_tombstones: parking_lot::Mutex::new(Vec::new()),
                integrity_tombstones_state: std::sync::atomic::AtomicU8::new(0),
                #[cfg(not(target_family = "wasm"))]
                has_cluster_coordinator: std::sync::atomic::AtomicBool::new(false),
                #[cfg(not(target_family = "wasm"))]
                cluster_coordinator: parking_lot::RwLock::new(None),
                #[cfg(all(test, not(target_family = "wasm")))]
                fast_lookup_sim_hook: parking_lot::Mutex::new(None),
                _scratch_dir: scratch_dir,
            }),
        };

        runtime.install_hash_candidate_admission();

        // Issue #205 — install the process-wide OperatorEvent sink so
        // emit sites buried in storage / replication / signal handlers
        // can record without threading an `&AuditLogger` through every
        // call stack. First registration wins; subsequent in-memory
        // runtimes (test harnesses) fall through to tracing+eprintln.
        crate::telemetry::operator_event::install_global_audit_sink(Arc::clone(
            &runtime.inner.audit_log,
        ));

        // Issue #1238 — wire the slow-query telemetry substrate (ADR 0060).
        // The logger dual-writes: file sink (existing) + ring store (new).
        runtime
            .inner
            .slow_query_logger
            .attach_store(Arc::clone(&runtime.inner.slow_query_store));

        // PLAN.md Phase 9.1 — backfill cold-start phase markers
        // from the wall-clock captured before storage open. The
        // entire `RedDB::open_with_options` call covers both
        // auto-restore (when configured) and WAL replay. We
        // record both phases against the same boundary today;
        // a follow-up will split them once the storage layer
        // surfaces a finer-grained event.
        runtime
            .inner
            .lifecycle
            .set_restore_started_at_ms(boot_open_start_ms);
        runtime
            .inner
            .lifecycle
            .set_restore_ready_at_ms(storage_ready_ms);
        runtime
            .inner
            .lifecycle
            .set_wal_replay_started_at_ms(boot_open_start_ms);
        runtime
            .inner
            .lifecycle
            .set_wal_replay_ready_at_ms(storage_ready_ms);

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
            .store(restored_cdc_lsn, std::sync::atomic::Ordering::Release);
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
        runtime
            .bootstrap_system_keyed_collections()
            .map_err(|err| RedDBError::Internal(format!("bootstrap system collections: {err}")))?;
        runtime.rehydrate_declared_column_schemas();
        // Registry restoration can checkpoint missing required projections.
        // Register their projectors before that epoch.
        super::control_event_index::prepare(&runtime)?;
        super::queue_storage_index::prepare(&runtime)?;
        super::stream_storage_index::prepare(&runtime)?;
        runtime.rehydrate_runtime_index_registry()?;
        if runtime
            .db()
            .store()
            .config()
            .resident_memory_bytes_max
            .is_some()
        {
            runtime
                .db()
                .store()
                .checkpoint_missing_secondary_indices()?;
        }
        runtime.rehydrate_kv_tags()?;
        runtime
            .load_probabilistic_state()
            .map_err(|err| RedDBError::Internal(format!("load probabilistic state: {err}")))?;

        // Phase 2.5.4: replay `tenant_tables.{table}.column` markers so
        // tables declared via `TENANT BY (col)` survive restart. Each
        // entry re-registers the auto-policy and flips RLS on again.
        runtime.rehydrate_tenant_tables()?;
        runtime.warn_about_foreign_key_tenancy();
        // Auto-index declared table PRIMARY KEY columns so O(1) point
        // lookups, unique admission, and ON CONFLICT work out of the box.
        runtime.rehydrate_primary_key_indexes();
        runtime
            .db()
            .store()
            .publish_secondary_indices_missed_by_replay();
        // Issue #593 slice 9a — replay persisted materialized-view
        // descriptors so `CREATE MATERIALIZED VIEW v AS …` survives a
        // restart. Runs after the system-keyed collections bootstrap
        // and before the API opens.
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
        if matches!(
            options.replication.role,
            crate::replication::ReplicationRole::Replica { .. }
        ) {
            let replica_id = runtime.replication_replica_id();
            if !replica_id.is_empty() {
                // Restore any WAL-backed relay file and verify the recovered history.
                runtime.validate_replica_relay_history(&replica_id)?;
            }
        }

        // Save system info and seed default config to red.config in ONE atomic
        // WAL batch instead of ~105 separate synchronous WAL fsyncs on boot.
        {
            let store = runtime.inner.db.snapshot().store();
            let config_already_seeded = store
                .get_collection("red.config")
                .map(|m| m.count())
                .unwrap_or(0)
                > 10;
            // Already-bootstrapped embedded single-file reopens already carry
            // persisted `system.*` metadata; skipping per-open `started_at`/
            // `pid` rewrites prevents read-only embedded sessions from dirtying
            // the embedded WAL with zero user mutations.
            let write_system_info = !embedded_single_file
                || !config_already_seeded
                || store.try_get_config("system.os").ok().flatten().is_none();
            let _ = store.with_non_data_publication(|| {
                store.with_batched_config_seed(|| {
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

                // Seed defaults on first boot (only if red.config is empty or missing defaults)
                if !config_already_seeded
                {
                    store.set_config_tree("ai", &crate::json!({
                        "default": crate::json!({
                            "provider": "openai",
                            "model": crate::ai::DEFAULT_OPENAI_PROMPT_MODEL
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

                // Seed the active storage profile BEFORE `heal_critical_keys`
                // so serverless boots never write embedded defaults only to
                // delete & rewrite 5 keys on the very next line. Skip writing
                // when the persisted `storage.deploy.*` keys already match the
                // active selection so clean reopens append zero WAL records.
                let deploy_matches = {
                    let sel = options.storage_profile;
                    let str_eq = |key: &str, expected: &str| {
                        matches!(
                            store.try_get_config(key).ok().flatten(),
                            Some(reddb_types::Value::Text(ref v)) if v.as_ref() == expected
                        )
                    };
                    let int_eq = |key: &str, expected: u64| {
                        matches!(
                            store.try_get_config(key).ok().flatten(),
                            Some(reddb_types::Value::UnsignedInteger(v)) if v == expected
                        ) || matches!(
                            store.try_get_config(key).ok().flatten(),
                            Some(reddb_types::Value::Integer(v)) if u64::try_from(v).ok() == Some(expected)
                        )
                    };
                    let bool_eq = |key: &str, expected: bool| {
                        matches!(
                            store.try_get_config(key).ok().flatten(),
                            Some(reddb_types::Value::Boolean(v)) if v == expected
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

                // Seed VCS config namespace in the same single boot WAL batch
                // (first boot only) so fresh embedded opens avoid a second
                // synchronous WAL commit and reopens neither clobber overrides
                // nor dirty the WAL.
                let vcs_seeded = store
                    .try_get_config("vcs.default_branch")
                    .ok()
                    .flatten()
                    .is_some();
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

                // Config file overlay — mounted `/etc/reddb/config.json`
                // (override path via REDDB_CONFIG_FILE). On the first start
                // it replaces the defaults stored above. Later it only fills
                // in what is missing, so a user's `SET CONFIG` always wins.
                // It comes before the healing below, or the default of a new
                // critical key would win. Missing file = silent no-op.
                let overlay_path = crate::runtime::config_overlay::config_file_path();
                let _ = crate::runtime::config_overlay::apply_config_file(
                    store.as_ref(),
                    &overlay_path,
                    !config_already_seeded,
                );
                crate::runtime::config_matrix::heal_critical_keys(store.as_ref());
                })
            });

            // Phase 5 — Lehman-Yao runtime flag. Read the Tier A
            // `storage.btree.lehman_yao` value from the matrix (env
            // > file > red.config > default) and publish it to the
            // storage layer's atomic so the B-tree read / split
            // paths can branch without re-reading the config on
            // every hot-path call.
            let lehman_yao = runtime.config_bool("storage.btree.lehman_yao", true);
            crate::storage::engine::btree::lehman_yao::set_enabled(lehman_yao);
            if lehman_yao {
                tracing::info!(
                    "storage.btree.lehman_yao=true — lock-free concurrent descent enabled"
                );
            }
        }

        // Issue #2900 — bound `red.control_events` with the declarative
        // retention policy once env / file / red.config are all resolved.
        if let Err(err) = runtime.apply_control_events_retention() {
            tracing::warn!(
                target: "reddb::control_events",
                "could not apply control_events.retention: {err}"
            );
        }
        runtime.apply_execution_admission_reserve_config();
        runtime.apply_dashboard_dedupe_config();
        runtime.use_saved_durability()?;

        // VCS ("Git for Data") — create the `red_*` metadata
        // collections on first boot. Idempotent: `get_or_create_collection`
        // is a no-op if the collection already exists.
        {
            let store = runtime.inner.db.snapshot().store();
            for name in crate::application::vcs_collections::ALL {
                let _ = store.get_or_create_collection(*name);
            }
        }

        // Migrations — create the `red.migration.definitions` / `red.migration.dependencies`
        // system collections on first boot. Idempotent.
        {
            let store = runtime.inner.db.snapshot().store();
            for name in crate::application::migration_collections::ALL {
                let _ = store.get_or_create_collection(*name);
            }
        }

        // Topology graph (#803) — ensure the built-in `red.topology.cluster`
        // graph collection (declared WITH ANALYTICS) and its metadata sidecar
        // exist. Idempotent and survives restarts via the WAL-backed contract.
        let _ = crate::application::topology_collections::ensure(&runtime);

        // Bootstrapping topology can publish a metadata checkpoint. Register
        // the optional COUNT projection only after that publication, so old
        // data is not backfilled before readiness. Queries scan until the next
        // checkpoint publishes the projection.
        runtime.prepare_paged_counts()?;
        runtime.list_chunks_of_recovered_rows();
        runtime.revalidate_sealed_projections(super::impl_timeseries::ProjectionRefresh::Reopen);

        // Anonymous access is the most consequential posture an operator can
        // choose. Record it before reserving the user-ID floor so the boot-time
        // audit entity remains in the internal range.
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
                resource: Some("server".to_string()),
                reason: Some("--no-auth / --dev".to_string()),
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

        // Start background maintenance thread (context index refresh +
        // session purge). Held by a WEAK reference to `RuntimeInner`
        // to avoid an ownership cycle. The last foreground owner unparks
        // and joins the worker before releasing its inner reference, so
        // an active weak upgrade cannot retain the pager lock after close.
        // The 60-second work cadence is tracked via `last_work`.
        //
        // The previous version captured `rt = runtime.clone()` by
        // strong reference and ran an unterminated `loop`, which held
        // Arc<RuntimeInner> forever — reopening a persistent database
        // in the same process failed with "Database is locked" because
        // the pager could never drop. See the regression test
        // `finding_1_select_after_bulk_insert_persistent_reopen`.
        {
            let weak = Arc::downgrade(&runtime.inner);
            runtime
                .background_tasks
                .as_ref()
                .expect("foreground runtime")
                .spawn(
                    std::thread::Builder::new()
                        .name("reddb-maintenance".into())
                        // A checkpoint can descend through the paged tree and its proofs.
                        .stack_size(8 * 1024 * 1024),
                    move |stopped| {
                        if bg_maintenance_low_priority {
                            crate::utils::apply_background_thread_priority();
                        }
                        let tick = std::time::Duration::from_millis(200);
                        let work_interval = std::time::Duration::from_secs(60);
                        let mut last_work = std::time::Instant::now();
                        #[cfg(not(target_family = "wasm"))]
                        let (mut retry_checkpoint, mut next_delta) = (std::time::Instant::now(), None);
                        #[cfg(not(target_family = "wasm"))]
                        let mut pending_checkpoint = None;
                        let mut allocator_pressure =
                            super::allocator_pressure::AllocatorPressure::default();
                        loop {
                            std::thread::park_timeout(tick);
                            if stopped.load(AtomicOrdering::Acquire) {
                                break;
                            }
                            let Some(inner) = weak.upgrade() else {
                                // All strong references dropped — the
                                // runtime is gone, exit cleanly.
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
                            #[cfg(not(target_family = "wasm"))]
                            if let Some(coord) = rt.cluster_coordinator() {
                                use super::memory_admission::CLUSTER_DELTA_ROWS;
                                // Stagger the first cut. Fully replicated ranges otherwise
                                // cross the same threshold on all peers at the same time.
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
                        }
                    },
                );
        }

        // Blob Cache expiration is active maintenance, not a read-path side
        // effect. Each pulse scans a rotating bounded slice so expired keys
        // release their L1 budget even when they are never accessed again.
        // A dedicated low-priority worker keeps this work isolated from query
        // execution workers.
        {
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
                            let _ = crate::storage::cache::sweeper::BlobCacheSweeper::sweep_expired(
                                &inner.result_blob_cache,
                                crate::storage::cache::sweeper::SweepLimit::Either {
                                    entries: 512,
                                    millis: 5,
                                },
                            );
                            let rt = RedDBRuntime {
                                background_tasks: None,
                                inner,
                            };
                            rt.promote_volatile_result_cache_entry();
                        }
                    },
                );
        }

        runtime.warn_about_event_filters();
        runtime.apply_backup_schedule();

        // Load EC registry from red.config and start worker
        {
            let cutover = runtime.inner.replication_state.swap_cutover_lock.write();
            runtime
                .inner
                .ec_registry
                .try_load_from_config_store(runtime.inner.db.snapshot().store().as_ref())?;
            runtime.start_ec_worker_if_needed(&cutover);
        }

        #[cfg(not(target_family = "wasm"))]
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
            if let (true, crate::replication::ReplicationRole::Replica { primary_addr }) = (
                runtime.db().options().replica_loop_enabled
                    && runtime.db().options().background_work
                    && !runtime.db().options().read_only,
                runtime.replication_role(),
            ) {
                runtime.start_replica_loop(primary_addr);
            }
        }

        // PLAN.md Phase 1 — Lifecycle Contract. Mark Ready once every
        // boot stage above has completed (WAL replay, restore-from-
        // remote, replica-loop spawn). Health probes flip from 503 to
        // 200 here; shutdown begins from this state.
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
            runtime.start_count_projection_worker();
            runtime.start_old_index_check();
        }

        // Issue #583 slice 10 — ContinuousMaterializedView scheduler.
        // Low-priority background ticker that drains the cache's
        // `claim_due_at` set every ~50ms. Holds only a Weak<RuntimeInner>
        // to avoid an ownership cycle; foreground close unparks and drains
        // an active refresh before releasing storage. Materialized views without
        // a `REFRESH EVERY` clause stay on the manual-refresh path
        // and are skipped by `claim_due_at`, so the loop is a no-op
        // when no scheduled views exist.
        {
            let weak_inner = Arc::downgrade(&runtime.inner);
            runtime
                .background_tasks
                .as_ref()
                .expect("foreground runtime")
                .spawn(
                    std::thread::Builder::new()
                        .name("reddb-mv-scheduler".into())
                        // Rust's default for spawned threads is 2 MiB, which is too
                        // small for the query-execution path that refresh_due_materialized_views
                        // runs (StatementExecutionFrame + guards per view). Match the
                        // 8 MiB that the OS gives the main thread.
                        .stack_size(8 * 1024 * 1024),
                    move |stopped| loop {
                        std::thread::park_timeout(std::time::Duration::from_millis(50));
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
                        rt.refresh_due_materialized_views();
                    },
                );
        }

        // Issue #584 slice 12 — DeclarativeRetention background sweeper.
        // Low-priority ticker that physically reclaims rows whose
        // timestamp has fallen beyond the retention window. Holds a
        // `Weak<RuntimeInner>`; foreground close drains an active tick
        // before releasing storage (shutdown leaves storage consistent
        // because each tick goes through the standard DELETE path —
        // there is no half-finished mutation state to clean up). The
        // tick interval is intentionally longer than the MV scheduler
        // (500ms) because retention is order-of-seconds at minimum.
        // Always spawn the retention sweeper (skips ticks while read-only) so
        // a node booted as Replica and later hot-promoted to Primary runs
        // retention sweeps without requiring a process restart.
        {
            let weak_inner = Arc::downgrade(&runtime.inner);
            let mut unlisted = runtime.tables_with_unlisted_chunks();
            runtime
                .background_tasks
                .as_ref()
                .expect("foreground runtime")
                .spawn(
                    std::thread::Builder::new()
                        .name("reddb-retention-sweeper".into())
                        .stack_size(crate::utils::BACKGROUND_THREAD_STACK_BYTES),
                    move |stopped| loop {
                        std::thread::park_timeout(std::time::Duration::from_millis(500));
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
                        // Once after an upgrade, one table per tick. After an
                        // error, the next start tries again.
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

        // #1369 — reserve the fixed internal-id floor only after every boot
        // stage has finished. Some persistent-only startup paths publish
        // internal entities, so reserving it earlier lets those paths consume
        // the first documented user `rid`. `register_entity_id` only raises
        // the allocator, leaving databases already past the floor untouched.
        runtime.inner.db.snapshot().store().reserve_user_id_floor();

        Ok(runtime)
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
                // The catalog covers the exact immutable roots. Resident segments
                // maintain their monotonic XID high-water mark in O(1), covering
                // both embedded snapshots and replayed WAL overlays (`B-72c`).
                high_water_mark = high_water_mark.max(manager.resident_max_xid());
            } else {
                // Older or unproven generations require complete physical
                // validation, one bounded record at a time, before filtering.
                manager.try_for_each_entity(usize::MAX, |entity| {
                    high_water_mark = high_water_mark.max(entity.xmin).max(entity.xmax);
                    true
                })?;
            }
        }
        // At boot only the maximum advances the allocator and retires reserved slots.
        snapshot_manager.observe_committed_xid(high_water_mark);
        snapshot_manager.opened();
        if base_high_water_mark.is_none() {
            store.remember_startup_xid_high_water_mark(
                snapshot_manager.peek_next_xid().saturating_sub(1),
            );
        }
        Ok(())
    }

    /// Provision an empty Table-shaped collection that backs a
    /// `CREATE MATERIALIZED VIEW v` (issue #594 slice 9b of #575).
    /// `SELECT FROM v` reads this collection directly; the rewriter is
    /// configured to skip materialized views so the body is no longer
    /// substituted. REFRESH still writes to the cache slot — wiring it
    /// into this backing collection is the job of slice 9c.
    ///
    /// Idempotent: re-running for the same name leaves the existing
    /// collection in place (mirrors `CREATE TABLE IF NOT EXISTS`
    /// semantics). This keeps `CREATE OR REPLACE MATERIALIZED VIEW v`
    /// cheap — the body change does not invalidate already-buffered
    /// rows. Until 9c lands the backing is always empty anyway.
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
                    crate::catalog::CollectionModel::TABLE,
                ))
                .map_err(|err| RedDBError::Internal(err.to_string()))?;
            changed = true;
        }
        if changed {
            self.inner
                .db
                .snapshot()
                .persist_metadata()
                .map_err(|err| RedDBError::Internal(err.to_string()))?;
        }
        Ok(())
    }

    /// Inverse of [`ensure_materialized_view_backing`] — drops the
    /// backing collection on `DROP MATERIALIZED VIEW v`. No-op when
    /// the collection was never created (e.g. a `DROP MATERIALIZED
    /// VIEW IF EXISTS v` against an unknown name).
    pub(crate) fn drop_materialized_view_backing(&self, name: &str) -> RedDBResult<()> {
        let locks = self.locks_to_change(name);
        let _held = locks.lock();
        let store = self.inner.db.snapshot().store();
        if store.get_collection(name).is_none() {
            return Ok(());
        }
        self.publish_collection_drop(name)?;
        store
            .drop_collection(name)
            .map_err(|err| RedDBError::Internal(err.to_string()))?;
        // The contract may have been dropped already (DROP TABLE path)
        // — ignore "not found" errors by checking presence first.
        if self.inner.db.snapshot().collection_contract(name).is_some() {
            self.inner
                .db
                .snapshot()
                .remove_collection_contract(name)
                .map_err(|err| RedDBError::Internal(err.to_string()))?;
        }
        self.invalidate_result_cache();
        self.inner
            .db
            .snapshot()
            .persist_metadata()
            .map_err(|err| RedDBError::Internal(err.to_string()))?;
        Ok(())
    }

    pub(super) fn bootstrap_system_keyed_collections(&self) -> RedDBResult<()> {
        let mut collections_created = false;
        let mut missing_contracts = Vec::new();
        for (name, model) in [
            ("red.config", crate::catalog::CollectionModel::CONFIG),
            ("red.vault", crate::catalog::CollectionModel::VAULT),
            // Issue #593 — materialized-view catalog. One row per
            // `CREATE MATERIALIZED VIEW`; rehydrated at boot before
            // the API opens.
            (
                crate::runtime::continuous_materialized_view::CATALOG_COLLECTION,
                crate::catalog::CollectionModel::CONFIG,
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
        let saved_contracts = !missing_contracts.is_empty();
        if saved_contracts {
            self.inner
                .db
                .snapshot()
                .save_collection_contracts_batch(missing_contracts)
                .map_err(|err| RedDBError::Internal(err.to_string()))?;
        }
        if (collections_created || saved_contracts)
            && !(saved_contracts
                && self
                    .inner
                    .db
                    .snapshot()
                    .contract_save_publishes_immediately())
        {
            self.inner
                .db
                .snapshot()
                .persist_metadata()
                .map_err(|err| RedDBError::Internal(err.to_string()))?;
        }
        Ok(())
    }

    pub fn db(&self) -> Arc<RedDB> {
        self.inner.db.read_noncausal()
    }

    /// Direct access to the runtime's secondary-index store.
    /// Used by bulk-insert entry points (gRPC binary bulk, HTTP bulk,
    /// wire bulk) that need to push new rows through the per-index
    /// maintenance hook after `store.bulk_insert` returns.
    pub fn index_store_ref(&self) -> &super::index_store::IndexStore {
        &self.inner.index_store
    }

    /// Apply a DDL event to the schema-vocabulary reverse index
    /// (issue #120). Called by DDL execution paths after the catalog
    /// mutation has succeeded so the index never holds entries for
    /// half-applied DDL.
    pub(crate) fn schema_vocabulary_apply(
        &self,
        event: crate::runtime::schema_vocabulary::DdlEvent,
    ) {
        self.inner.schema_vocabulary.write().on_ddl(event.clone());
        self.schedule_collection_description_enrichment(&event);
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

    /// Lookup `token` in the schema-vocabulary reverse index. Returns
    /// an owned `Vec<VocabHit>` because the underlying read lock
    /// cannot be borrowed across the call boundary; the slice from
    /// `SchemaVocabulary::lookup` is cloned per hit.
    pub fn schema_vocabulary_lookup(
        &self,
        token: &str,
    ) -> Vec<crate::runtime::schema_vocabulary::VocabHit> {
        self.inner.schema_vocabulary.read().lookup(token).to_vec()
    }

    /// Inject an AuthStore into the runtime. Called by server boot
    /// after the vault has been bootstrapped, so that `Value::Secret`
    /// auto-encrypt/decrypt can reach the vault AES key.
    pub fn set_auth_store(&self, store: Arc<crate::auth::store::AuthStore>) {
        *store.credential_registry.write() = self.persistent_credential_registry();
        *self.inner.auth_store.write() = Some(Arc::clone(&store));
        if store.attach_runtime(WeakRuntime(Arc::downgrade(&self.inner))) {
            self.start_access_rules(&store);
        }
        self.inner
            .auth_store_present
            .store(true, std::sync::atomic::Ordering::Release);
        // Layer `red.config` over the environment-only settings the store
        // was built with.
        self.reload_login_settings();
    }

    /// Reload opt-in `B-84b` execution-admission analytics reserve settings from
    /// `red.config` at boot (strictly default-OFF when unset or `0`).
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

    /// Reload opt-in `B-84a` same-cut dashboard aggregate dedupe mode from
    /// `red.config` at boot (strictly default-OFF when unset) and wire its
    /// coordinator into `/metrics`.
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

    fn persistent_credential_registry(
        &self,
    ) -> Option<Arc<crate::auth::credential_registry::CredentialRegistry>> {
        crate::auth::credential_registry::CredentialRegistry::persistent(
            self.inner.db.snapshot().options(),
            self.inner.db.snapshot().path(),
        )
        .map(Arc::new)
    }

    /// Snapshot the current AuthStore (if any). Used by the wire listener
    /// to validate bearer tokens issued via HTTP `/auth/login`.
    pub fn auth_store(&self) -> Option<Arc<crate::auth::store::AuthStore>> {
        self.inner.auth_store.read().clone()
    }

    /// Inject an `OAuthValidator` into the runtime. When set, HTTP and
    /// wire transports try OAuth JWT validation before falling back to
    /// the local AuthStore lookup. Pass `None` to disable.
    pub fn set_oauth_validator(&self, validator: Option<Arc<crate::auth::oauth::OAuthValidator>>) {
        *self.inner.oauth_validator.write() = validator;
    }

    /// Returns a clone of the configured `OAuthValidator` Arc, if any.
    /// Hot path: called per HTTP request when an Authorization header
    /// is present, so we hand back a cheap Arc clone.
    pub fn oauth_validator(&self) -> Option<Arc<crate::auth::oauth::OAuthValidator>> {
        self.inner.oauth_validator.read().clone()
    }

    /// Inject the browser-token authority (issue #936). When set, the
    /// RedWire WS handshake accepts the short-lived access JWT it mints
    /// (alongside, and tried before, the federated OAuth validator), and
    /// the `/auth/browser/*` HTTP endpoints can issue/rotate the pair.
    /// `None` leaves the browser credential flow inert.
    #[cfg(not(target_family = "wasm"))]
    pub fn set_browser_token_authority(
        &self,
        authority: Option<Arc<crate::auth::browser_token::BrowserTokenAuthority>>,
    ) {
        if let (Some(authority), Some(registry)) =
            (&authority, self.persistent_credential_registry())
        {
            authority.set_registry(registry);
        }
        *self.inner.browser_token_authority.write() = authority;
    }

    /// Snapshot the browser-token authority, if wired. Read on the WS
    /// handshake path and by the `/auth/browser/*` handlers; a cheap Arc
    /// clone keeps the lock hold short.
    #[cfg(not(target_family = "wasm"))]
    pub fn browser_token_authority(
        &self,
    ) -> Option<Arc<crate::auth::browser_token::BrowserTokenAuthority>> {
        self.inner.browser_token_authority.read().clone()
    }
}

#[cfg(test)]
mod cache_boot_tests {
    use super::*;

    #[test]
    fn persisted_cache_limits_apply_on_next_boot_within_memory_budget() {
        let directory = tempfile::tempdir().expect("cache config fixture");
        let options = RedDBOptions::persistent(directory.path().join("cache-config.rdb"))
            .with_memory_budget(64 * 1024 * 1024);
        let runtime = RedDBRuntime::with_options(options.clone()).expect("initial runtime");
        runtime.db().store().set_config_tree(
            "cache.blob",
            &crate::json!({
                "l1_bytes_max": 1024 * 1024,
                "l2_bytes_max": 2 * 1024 * 1024,
                "namespace_bytes_max": 256 * 1024,
                "max_namespaces": 7
            }),
        );
        runtime.flush().expect("persist cache config");
        drop(runtime);

        let reopened = RedDBRuntime::with_options(options).expect("configured runtime");
        let stats = reopened.result_blob_cache().stats();
        assert_eq!(stats.l1_bytes_max(), 1024 * 1024);
        assert_eq!(stats.l2_bytes_max(), 2 * 1024 * 1024);
        assert_eq!(stats.namespace_bytes_max(), 256 * 1024);
        assert_eq!(stats.max_namespaces(), 7);
    }

    #[test]
    fn single_file_l2_survives_runtime_restart_without_sidecar() {
        let directory = tempfile::tempdir().expect("single-file L2 fixture");
        let path = directory.path().join("cache-l2.rdb");
        let options = RedDBOptions::persistent(&path).with_bounded_disk_residency(false);
        let runtime = RedDBRuntime::with_options(options.clone()).expect("initial runtime");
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
            .expect("write internal L2");
        assert!(runtime.result_blob_cache().l2_path().is_none());
        runtime.flush().expect("checkpoint internal L2");
        drop(runtime);

        let reopened = RedDBRuntime::with_options(options).expect("reopen runtime");
        assert_eq!(
            reopened
                .result_blob_cache()
                .get("tenant", "key")
                .expect("L2 hit after restart")
                .bytes()
                .as_ref(),
            b"durable"
        );
        drop(reopened);
        let siblings: Vec<_> = std::fs::read_dir(directory.path())
            .expect("list fixture")
            .filter_map(Result::ok)
            .map(|entry| entry.file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(siblings, vec!["cache-l2.rdb"]);
    }

    #[test]
    fn single_file_l2_deadline_survives_restart_and_sweeps_atomically() {
        let directory = tempfile::tempdir().expect("single-file L2 TTL fixture");
        let path = directory.path().join("cache-l2-ttl.rdb");
        let options = RedDBOptions::persistent(&path);
        let mut runtime = RedDBRuntime::with_options(options.clone()).expect("initial runtime");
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
            .expect("write expiring L2 entry");
        runtime.flush().expect("checkpoint L2 deadline");
        drop(runtime);

        let mut reopened = RedDBRuntime::with_options(options).expect("reopen runtime");
        drop(reopened.background_tasks.take());
        let manager = reopened
            .db()
            .store()
            .get_collection(crate::storage::cache::blob::INTERNAL_L2_COLLECTION)
            .expect("L2 collection");
        assert_eq!(manager.scheduled_metadata_expiry_count(), 1);
        let bytes_before = reopened.result_blob_cache().stats().l2_bytes_in_use();
        assert!(bytes_before > 0);

        // Generic row TTL must not bypass the cache's atomic byte-counter
        // update. The dedicated cache sweeper owns this collection.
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
        let directory = tempfile::tempdir().expect("L2 page reuse fixture");
        let path = directory.path().join("cache-l2-reuse.rdb");
        let options = RedDBOptions::persistent(&path)
            .with_memory_budget(32 * 1024 * 1024)
            .with_bounded_disk_residency(true);
        let mut runtime = RedDBRuntime::with_options(options.clone()).expect("runtime");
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
                .expect("expired L2 payload");
        }
        runtime.checkpoint().expect("initial L2 checkpoint");
        let (initial_pages, initial_in_use) = {
            let db = runtime.db();
            let store = db.store();
            let pager = store.pager().expect("pager");
            let pages = pager.page_count().expect("initial page count");
            (
                pages,
                pages - pager.free_page_count().expect("initial free pages"),
            )
        };
        drop(runtime);

        let mut runtime = RedDBRuntime::with_options(options).expect("reopened runtime");
        drop(runtime.background_tasks.take());
        let store = runtime.db().store();
        let pager = store.pager().expect("pager");
        let report = crate::storage::cache::BlobCacheSweeper::sweep_expired(
            runtime.result_blob_cache(),
            crate::storage::cache::SweepLimit::Entries(64),
        );
        assert_eq!(report.entries_evicted, 8);
        runtime.checkpoint().expect("expired L2 checkpoint");

        let mut cursor = store
            .mvcc_reclaim_cursor(crate::storage::cache::blob::INTERNAL_L2_COLLECTION.to_string())
            .expect("L2 reclaim cursor");
        for _ in 0..64 {
            store
                .reclaim_mvcc_tick(
                    &mut cursor,
                    &runtime.snapshot_manager(),
                    runtime.mvcc_vacuum_cutoff_xid(),
                    64,
                    8,
                )
                .expect("L2 MVCC reclaim");
            if cursor.finished() {
                break;
            }
        }
        assert!(cursor.finished());
        drop(cursor);
        for _ in 0..3 {
            runtime.checkpoint().expect("publish reusable L2 pages");
        }
        let free_before_reuse = pager.free_page_count().expect("free pages");
        let pages_before_reuse = pager.page_count().expect("page count before reuse");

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
                .expect("replacement L2 payload");
        }
        runtime.checkpoint().expect("replacement L2 checkpoint");
        let pages_after_reuse = pager.page_count().expect("page count after reuse");
        let in_use_after_reuse =
            pages_after_reuse - pager.free_page_count().expect("free pages after reuse");
        // Pages a checkpoint retires are free from the next publication, so
        // the file may grow by one checkpoint's rewrite after the sweep. The
        // replacement payloads must fit in the pages the reclaim returned,
        // and no reclaimed page may stay in use.
        assert!(
            pages_after_reuse <= pages_before_reuse.saturating_add(16)
                && in_use_after_reuse <= initial_in_use.saturating_add(16),
            "expired L2 pages were not reused: initial={initial_pages} (in use {initial_in_use}), \
             before reuse={pages_before_reuse} (free {free_before_reuse}), \
             after={pages_after_reuse} (in use {in_use_after_reuse})"
        );
    }

    #[test]
    fn zero_cache_namespace_limit_is_rejected_on_boot() {
        let directory = tempfile::tempdir().expect("cache config fixture");
        let options = RedDBOptions::persistent(directory.path().join("cache-config-zero.rdb"));
        let runtime = RedDBRuntime::with_options(options.clone()).expect("initial runtime");
        runtime
            .db()
            .store()
            .set_config_tree("cache.blob.max_namespaces", &crate::json!(0));
        runtime.flush().expect("persist cache config");
        drop(runtime);

        let error = match RedDBRuntime::with_options(options) {
            Ok(_) => panic!("zero limit must fail boot"),
            Err(error) => error,
        };
        assert!(error
            .to_string()
            .contains("cache.blob.max_namespaces must be greater than zero"));
    }

    #[test]
    fn zero_cache_namespace_memory_limit_is_rejected_on_boot() {
        let directory = tempfile::tempdir().expect("cache config fixture");
        let options = RedDBOptions::persistent(directory.path().join("cache-bytes-zero.rdb"));
        let runtime = RedDBRuntime::with_options(options.clone()).expect("initial runtime");
        runtime
            .db()
            .store()
            .set_config_tree("cache.blob.namespace_bytes_max", &crate::json!(0));
        runtime.flush().expect("persist cache config");
        drop(runtime);

        let error = match RedDBRuntime::with_options(options) {
            Ok(_) => panic!("zero namespace memory limit must fail boot"),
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
                .expect("profile");
            crate::storage::RedDB::with_disk_residency_for_qualification(|| {
                RedDBRuntime::with_options(options)
            })
            .expect("crash recovery runtime")
        };
        if let Some(root) = std::env::var_os(FIXTURE) {
            let root = std::path::PathBuf::from(root);
            assert_eq!(
                std::fs::read_to_string(root.join("owned-fixture")).expect("owned fixture"),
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
                runtime.execute_query(sql).expect("crash fixture statement");
            }
            runtime
                .flush()
                .expect("checkpoint with pending transaction");
            std::fs::write(
                root.join("checkpoint-complete"),
                "pending transaction remains open",
            )
            .expect("acknowledged fixture checkpoint");
            // Deliberately skip all runtime destructors and rollback. The
            // parent must recover the committed preimage from the native file.
            std::process::exit(0);
        }
        let directory = tempfile::tempdir().expect("owned crash fixture");
        std::fs::write(
            directory.path().join("owned-fixture"),
            "xid-resume-crash-v1",
        )
        .expect("ownership marker");
        let child = std::process::Command::new(std::env::current_exe().expect("test executable"))
            .args([
                "--exact",
                "runtime::impl_lifecycle::xid_resume_tests::xid_resume_survives_pending_checkpoint_process_exit",
                "--test-threads=1",
            ])
            .env(FIXTURE, directory.path())
            .output()
            .expect("crashing owned child");
        assert!(
            child.status.success(),
            "{}",
            String::from_utf8_lossy(&child.stderr)
        );
        assert!(directory.path().join("checkpoint-complete").is_file());
        let path = directory.path().join("crash.rdb");
        assert!(path.is_file());
        let runtime = open(path.clone());
        let result = runtime
            .execute_query("SELECT id, payload FROM crash_rows ORDER BY id")
            .expect("committed preimage");
        assert_eq!(
            result.result.records.len(),
            1,
            "pending insert must stay invisible"
        );
        assert_eq!(result.result.records[0].get("id"), Some(&Value::Integer(1)));
        assert_eq!(
            result.result.records[0].get("payload"),
            Some(&Value::text("committed"))
        );
        runtime
            .execute_query("INSERT INTO crash_rows (id, payload) VALUES (3, 'after')")
            .expect("new writer after recovery");
        runtime.flush().expect("recovered checkpoint");
        drop(runtime);
        let reopened = open(path);
        let result = reopened
            .execute_query("SELECT id FROM crash_rows ORDER BY id")
            .expect("second recovery");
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
        runtime
            .execute_query("CREATE TABLE resume_rows (id INTEGER)")
            .expect("table");
        runtime
            .execute_query("INSERT INTO resume_rows (id) VALUES (1)")
            .expect("row");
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
        let options = RedDBOptions::embedded_single_file(path).expect("embedded options");
        let runtime = RedDBRuntime::with_options(options).expect("create fixture");
        runtime
            .execute_query(
                "CREATE TABLE bench (id INTEGER PRIMARY KEY, grp INTEGER, val INTEGER, payload TEXT)",
            )
            .expect("create table");
        runtime
            .execute_query("CREATE INDEX idx_bench_grp ON bench (grp) USING BTREE")
            .expect("create secondary index");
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
            runtime.execute_query(&sql).expect("insert chunk");
            id = end + 1;
        }
        runtime.flush().expect("flush fixture");
        drop(runtime);
    }

    #[test]
    fn b72c_embedded_reopen_phase_profile() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("reopen_26k.rdb");
        let total_rows = 26_000i64;
        build_26k_embedded_fixture(&path, total_rows);

        // Phase breakdown: raw file snapshot read + ResidentStore::from_snapshot
        let t_artifact = Instant::now();
        let (artifact, snapshot) =
            crate::storage::EmbeddedRdbArtifact::try_open_with_snapshot(&path).expect("artifact");
        let artifact_us = t_artifact.elapsed().as_micros();
        let snapshot = snapshot.expect("snapshot bytes");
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
            .expect("from_snapshot");
        let decode_us = t_decode.elapsed().as_micros();
        assert_eq!(
            resident.get_collection("bench").expect("bench").count(),
            total_rows as usize
        );
        drop(resident);

        // Full end-to-end RedDBRuntime::with_options reopen + first COUNT(*) + first PK lookup + close
        let mut open_us = Vec::new();
        let mut count_us = Vec::new();
        let mut pk_us = Vec::new();
        let mut range_us = Vec::new();
        let mut close_us = Vec::new();
        for _ in 0..3 {
            let t0 = Instant::now();
            let runtime = RedDBRuntime::with_options(
                RedDBOptions::embedded_single_file(&path).expect("embedded options"),
            )
            .expect("reopen");
            open_us.push(t0.elapsed().as_micros());

            let t1 = Instant::now();
            let cnt = runtime
                .execute_query("SELECT COUNT(*) FROM bench")
                .expect("count");
            count_us.push(t1.elapsed().as_micros());
            assert_eq!(cnt.result.records.len(), 1);

            let t2 = Instant::now();
            let pk = runtime
                .execute_query_with_params(
                    "SELECT id, grp, val, payload FROM bench WHERE id = $1",
                    &[Value::Integer(13_579)],
                )
                .expect("pk lookup");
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
            let rng = runtime
                .execute_query("SELECT id FROM bench WHERE grp = 42")
                .expect("secondary idx lookup");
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

        // Verify GROUP BY, schema alignment, and post-reopen DML + PK uniqueness.
        let rt = RedDBRuntime::with_options(
            RedDBOptions::embedded_single_file(&path).expect("embedded options"),
        )
        .expect("verify reopen");
        let mgr = rt.db().store().get_collection("bench").expect("bench");
        assert_eq!(
            mgr.compact_recovered_rows(),
            0,
            "clean reopen rows must already match declared schema without recompaction"
        );
        let agg = rt
            .execute_query("SELECT grp, COUNT(*) AS c, SUM(val) AS s FROM bench GROUP BY grp")
            .expect("group by");
        assert_eq!(agg.result.records.len(), 100);
        // Duplicate PK must be rejected after reopen.
        assert!(
            rt.execute_query("INSERT INTO bench (id, grp, val, payload) VALUES (1, 0, 0, 'dup')")
                .is_err(),
            "PK uniqueness must stay enforced after fast reopen"
        );
        // Fresh INSERT + UPDATE + DELETE must work seamlessly.
        rt.execute_query(
            "INSERT INTO bench (id, grp, val, payload) VALUES (99999, 7, 777, 'fresh')",
        )
        .expect("post-reopen insert");
        rt.execute_query("UPDATE bench SET val = 888 WHERE id = 99999")
            .expect("post-reopen update");
        let updated = rt
            .execute_query("SELECT val FROM bench WHERE id = 99999")
            .expect("read updated");
        assert_eq!(updated.result.records.len(), 1);
        assert_eq!(
            updated.result.records[0].get("val"),
            Some(&Value::Integer(888))
        );
        rt.execute_query("DELETE FROM bench WHERE id = 99999")
            .expect("post-reopen delete");
        let gone = rt
            .execute_query("SELECT id FROM bench WHERE id = 99999")
            .expect("read deleted");
        assert!(gone.result.records.is_empty());
    }

    #[test]
    fn b72c_clean_reopen_preserves_multimodel_indexes_flexible_ttl_and_xid() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("multimodel_b72c.rdb");
        let ttl_deadline = 4_102_444_800_000i64;
        let ttl_entity_id: crate::storage::EntityId;
        let max_xid_before: u64;

        {
            let rt = RedDBRuntime::with_options(
                RedDBOptions::embedded_single_file(&path).expect("embedded options"),
            )
            .expect("create");
            // 1. Non-alphabetical TABLE with PK + BTREE + HASH + BITMAP + 2-col composite BTREE.
            rt.execute_query(
                "CREATE TABLE orders (z_id INTEGER PRIMARY KEY, a_grp INTEGER, m_val INTEGER, b_note TEXT)",
            )
            .expect("create orders");
            rt.execute_query("CREATE INDEX idx_orders_grp_bt ON orders (a_grp) USING BTREE")
                .expect("btree idx");
            rt.execute_query("CREATE INDEX idx_orders_val_h ON orders (m_val) USING HASH")
                .expect("hash idx");
            rt.execute_query("CREATE INDEX idx_orders_grp_bm ON orders (a_grp) USING BITMAP")
                .expect("bitmap idx");
            rt.execute_query("CREATE INDEX idx_orders_comp ON orders (a_grp, m_val) USING BTREE")
                .expect("composite idx");

            for id in 1..=120i64 {
                rt.execute_query(&format!(
                    "INSERT INTO orders (z_id, a_grp, m_val, b_note) VALUES ({id}, {}, {}, 'ord-{id}')",
                    id % 12,
                    id * 5
                ))
                .expect("insert order");
            }
            // Delete a few middle rows to create gapped entity IDs + high xmax.
            rt.execute_query("DELETE FROM orders WHERE z_id IN (25, 50, 75)")
                .expect("delete gap rows");
            // Attach TTL metadata to one live row.
            let mgr = rt.db().store().get_collection("orders").expect("orders");
            let sample = mgr
                .query_all(|e| {
                    e.xmax == 0
                        && e.data.as_row().and_then(|r| r.get_field("z_id"))
                            == Some(&Value::Integer(10))
                })
                .into_iter()
                .next()
                .expect("row 10");
            ttl_entity_id = sample.id;
            let mut meta = crate::storage::Metadata::new();
            meta.set(
                "_expires_at",
                crate::storage::MetadataValue::Int(ttl_deadline),
            );
            mgr.set_metadata(ttl_entity_id, meta).expect("set ttl");

            // 2. FLEXIBLE table with sparse custom fields.
            rt.execute_query(
                "CREATE TABLE flex_items (id INTEGER PRIMARY KEY, price INTEGER) FLEXIBLE",
            )
            .expect("create flex");
            rt.execute_query("INSERT INTO flex_items (id, price) VALUES (1, 100)")
                .expect("flex 1");
            rt.execute_query(
                "INSERT INTO flex_items (id, price, color, wattage) VALUES (2, 200, 'red', 60)",
            )
            .expect("flex 2");

            // 3. Native KV collection + tags.
            rt.execute_query("CREATE KV bench_kv").expect("create kv");
            rt.execute_query(
                "INSERT INTO bench_kv KV (key, value) VALUES ('k1', 'v1'), ('k2', 'v2')",
            )
            .expect("insert kv");

            // 4. DOCUMENT collection with single-source body secondary index.
            rt.execute_query("CREATE DOCUMENT docs")
                .expect("create docs");
            rt.execute_query("CREATE INDEX idx_docs_kind ON docs (kind) USING HASH")
                .expect("doc idx");
            rt.execute_query(
                r#"INSERT INTO docs DOCUMENT VALUES ({"doc_id":1,"kind":"spec","score":90})"#,
            )
            .expect("insert doc 1");
            rt.execute_query(
                r#"INSERT INTO docs DOCUMENT VALUES ({"doc_id":2,"kind":"other","score":10})"#,
            )
            .expect("insert doc 2");

            // 5. VECTOR collection with metadata.
            rt.execute_query("CREATE VECTOR vecs DIM 3 METRIC cosine")
                .expect("create vecs");
            rt.execute_query(
                "INSERT INTO vecs VECTOR (dense, content) VALUES ([1.0, 0.0, 0.0], 'alpha') WITH METADATA (tag='keep')",
            )
            .expect("vec 1");
            rt.execute_query(
                "INSERT INTO vecs VECTOR (dense, content) VALUES ([0.0, 1.0, 0.0], 'beta') WITH METADATA (tag='drop')",
            )
            .expect("vec 2");

            // 6. GRAPH collection with nodes + label index.
            rt.execute_query("CREATE GRAPH net").expect("create graph");
            let node_id = rt.db().store().next_entity_id();
            let mut props = std::collections::HashMap::new();
            props.insert("name".to_owned(), Value::text("Ada"));
            let node = crate::storage::UnifiedEntity::graph_node(node_id, "Person", "User", props);
            rt.db()
                .store()
                .insert("net", node)
                .expect("insert graph node");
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
            assert!(
                max_xid_before > 0,
                "fixture must persist non-zero MVCC XIDs"
            );
            rt.flush().expect("flush multimodel");
        }

        // Reopen twice (2nd pass verifies clean round-trip after fast reopen).
        for pass in 0..2 {
            let rt = RedDBRuntime::with_options(
                RedDBOptions::embedded_single_file(&path).expect("embedded options"),
            )
            .expect("reopen multimodel");

            // Verify O(1) `resident_max_xid()` matches full entity scan on every collection.
            let reopened_store = rt.db().store();
            for name in reopened_store.list_collections() {
                if let Some(mgr) = reopened_store.get_collection(&name) {
                    let mut scanned = 0u64;
                    mgr.for_each_entity(|e| {
                        scanned = scanned.max(e.xmin).max(e.xmax);
                        true
                    });
                    assert!(
                        mgr.resident_max_xid() >= scanned,
                        "pass {pass}: resident_max_xid for {name} must cover scanned max XID"
                    );
                }
            }
            assert!(
                rt.snapshot_manager().peek_next_xid() > max_xid_before,
                "pass {pass}: XID allocator must resume above persisted max XID ({max_xid_before})"
            );

            // TABLE queries: PK point lookup, BTREE range, HASH eq, BITMAP, composite, COUNT, GROUP BY.
            let pk = rt
                .execute_query_with_params(
                    "SELECT z_id, a_grp, m_val, b_note FROM orders WHERE z_id = $1",
                    &[Value::Integer(42)],
                )
                .expect("pk");
            assert_eq!(pk.result.records.len(), 1);
            assert_eq!(
                pk.result.records[0].get("b_note"),
                Some(&Value::text("ord-42"))
            );

            let range = rt
                .execute_query("SELECT z_id FROM orders WHERE a_grp >= 2 AND a_grp <= 4")
                .expect("btree range");
            // 30 rows across buckets 2..=4 minus deleted z_id=50 (50%12=2) and z_id=75 (75%12=3) = 28.
            assert_eq!(range.result.records.len(), 28);

            let hash_q = rt
                .execute_query("SELECT z_id FROM orders WHERE m_val = 200")
                .expect("hash eq");
            assert_eq!(hash_q.result.records.len(), 1);
            assert_eq!(
                hash_q.result.records[0].get("z_id"),
                Some(&Value::Integer(40))
            );

            let comp_q = rt
                .execute_query("SELECT z_id FROM orders WHERE a_grp = 4 AND m_val = 200")
                .expect("composite");
            assert_eq!(comp_q.result.records.len(), 1);

            let cnt = rt
                .execute_query("SELECT COUNT(*) AS n FROM orders")
                .expect("count");
            assert_eq!(cnt.result.records[0].get("n"), Some(&Value::Integer(117)));

            let grp = rt
                .execute_query("SELECT a_grp, SUM(m_val) AS s FROM orders GROUP BY a_grp")
                .expect("group by");
            assert_eq!(grp.result.records.len(), 12);

            // TTL metadata preserved.
            let mgr = rt.db().store().get_collection("orders").expect("orders");
            assert_eq!(
                mgr.metadata_expiry_deadline(ttl_entity_id),
                Some(ttl_deadline as u64),
                "pass {pass}: TTL expiry metadata must survive fast reopen"
            );

            // FLEXIBLE sparse custom fields preserved.
            let flex = rt
                .execute_query("SELECT * FROM flex_items WHERE id = 2")
                .expect("flex select");
            assert_eq!(flex.result.records.len(), 1);
            assert_eq!(
                flex.result.records[0].get("color"),
                Some(&Value::text("red"))
            );
            assert_eq!(
                flex.result.records[0].get("wattage"),
                Some(&Value::Integer(60))
            );
            let flex1 = rt
                .execute_query("SELECT id, color FROM flex_items WHERE id = 1")
                .expect("flex missing");
            assert!(
                matches!(
                    flex1.result.records[0].get("color"),
                    None | Some(Value::Null)
                ),
                "sparse custom field absent on row 1 must return missing/null"
            );

            // KV preserved.
            let kv = rt
                .execute_query("SELECT value FROM bench_kv WHERE key = 'k2'")
                .expect("kv");
            assert_eq!(kv.result.records.len(), 1);
            assert_eq!(kv.result.records[0].get("value"), Some(&Value::text("v2")));

            // DOCUMENT body-backed index preserved.
            let doc = rt
                .execute_query("SELECT body FROM docs WHERE kind = 'spec'")
                .expect("doc body idx");
            assert_eq!(doc.result.records.len(), 1);

            // VECTOR metadata filter preserved.
            let vec_q = rt
                .execute_query(
                    "VECTOR SEARCH vecs SIMILAR TO [1.0, 0.0, 0.0] WHERE tag = 'keep' MODE EXACT LIMIT 5",
                )
                .expect("vec search");
            assert_eq!(vec_q.result.records.len(), 1);

            // GRAPH label index preserved.
            assert_eq!(
                rt.db()
                    .store()
                    .lookup_graph_nodes_by_label_in("net", "Person")
                    .len(),
                1
            );

            if pass == 0 {
                rt.flush().expect("second flush");
            }
        }
    }

    #[test]
    fn b72c_dirty_wal_replay_and_atomic_tx_reopen_parity() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("dirty_wal_b72c.rdb");
        let crash_path = dir.path().join("dirty_wal_b72c_crash.rdb");
        {
            let rt = RedDBRuntime::with_options(
                RedDBOptions::embedded_single_file(&path).expect("embedded options"),
            )
            .expect("create");
            rt.execute_query(
                "CREATE TABLE ledger (z_id INTEGER PRIMARY KEY, a_bucket INTEGER, amount INTEGER)",
            )
            .expect("create");
            rt.execute_query("CREATE INDEX idx_ledger_bucket ON ledger (a_bucket) USING BTREE")
                .expect("idx");
            let mut sql = String::from("INSERT INTO ledger (z_id, a_bucket, amount) VALUES ");
            for i in 1..=500i64 {
                if i > 1 {
                    sql.push(',');
                }
                sql.push_str(&format!("({i}, {}, {})", i % 10, i * 2));
            }
            rt.execute_query(&sql).expect("seed 500");
            rt.flush().expect("snapshot 500");

            // Uncheckpointed atomic multi-statement transaction (RDBETXB1 WAL overlay).
            rt.execute_query("BEGIN").expect("begin");
            for i in 501..=520i64 {
                rt.execute_query(&format!(
                    "INSERT INTO ledger (z_id, a_bucket, amount) VALUES ({i}, {}, {})",
                    i % 10,
                    i * 3
                ))
                .expect("wal insert");
            }
            rt.execute_query("UPDATE ledger SET amount = 99999 WHERE z_id = 10")
                .expect("wal update");
            rt.execute_query("DELETE FROM ledger WHERE z_id = 20")
                .expect("wal delete");
            rt.execute_query("COMMIT").expect("commit");
            // Capture the crash image BEFORE graceful drop (which checkpoints the WAL).
            std::fs::copy(&path, &crash_path).expect("copy crash image");
        }

        let artifact =
            crate::storage::EmbeddedRdbArtifact::open(&crash_path).expect("open artifact");
        assert!(
            artifact.manifest.wal_live_bytes > 0,
            "fixture must have live embedded WAL bytes before reopen"
        );
        drop(artifact);

        let rt = RedDBRuntime::with_options(
            RedDBOptions::embedded_single_file(&crash_path).expect("embedded options"),
        )
        .expect("reopen with dirty WAL");

        let cnt = rt
            .execute_query("SELECT COUNT(*) AS n FROM ledger")
            .expect("count");
        assert_eq!(cnt.result.records[0].get("n"), Some(&Value::Integer(519)));

        let upd = rt
            .execute_query_with_params(
                "SELECT amount FROM ledger WHERE z_id = $1",
                &[Value::Integer(10)],
            )
            .expect("updated pk");
        assert_eq!(
            upd.result.records[0].get("amount"),
            Some(&Value::Integer(99999))
        );

        let del = rt
            .execute_query_with_params(
                "SELECT z_id FROM ledger WHERE z_id = $1",
                &[Value::Integer(20)],
            )
            .expect("deleted pk");
        assert!(del.result.records.is_empty());

        let wal_row = rt
            .execute_query_with_params(
                "SELECT amount FROM ledger WHERE z_id = $1",
                &[Value::Integer(520)],
            )
            .expect("wal inserted pk");
        assert_eq!(
            wal_row.result.records[0].get("amount"),
            Some(&Value::Integer(520 * 3))
        );

        // Secondary index must reflect both snapshot and WAL mutations.
        let bucket0 = rt
            .execute_query("SELECT z_id FROM ledger WHERE a_bucket = 0")
            .expect("bucket 0");
        // 500/10=50 + 20/10=2 - 1 deleted (id=20) = 51
        assert_eq!(bucket0.result.records.len(), 51);
    }

    #[test]
    fn b72c_negative_control_corrupt_embedded_snapshot_rejected() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("corrupt_b72c.rdb");
        {
            let rt = RedDBRuntime::with_options(
                RedDBOptions::embedded_single_file(&path).expect("embedded options"),
            )
            .expect("create");
            rt.execute_query("CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT)")
                .expect("create");
            rt.execute_query("INSERT INTO items (id, label) VALUES (1, 'ok'), (2, 'good')")
                .expect("insert");
            rt.flush().expect("flush slot 1");
            rt.execute_query("INSERT INTO items (id, label) VALUES (3, 'third')")
                .expect("insert 3");
            rt.flush().expect("flush slot 2");
        }
        let open = crate::storage::EmbeddedRdbArtifact::open(&path).expect("artifact");
        let wal_end = (open.manifest.wal_region_offset + open.manifest.wal_region_bytes) as usize;
        let snap_bytes = crate::storage::EmbeddedRdbArtifact::read_snapshot(&open)
            .expect("read snapshot")
            .expect("snapshot present");
        drop(open);

        // Single-bit corruption inside snapshot bytes must fail UnifiedStore::load_from_bytes.
        let mut corrupt_snap = snap_bytes;
        let mid = corrupt_snap.len() / 2;
        corrupt_snap[mid] ^= 0xA5;
        assert!(
            crate::storage::unified::UnifiedStore::load_from_bytes(&corrupt_snap).is_err(),
            "corrupted snapshot payload must fail UnifiedStore::load_from_bytes"
        );

        // Corrupting every snapshot image slot past the WAL region must fail embedded reopen
        // even with A/B dual-superblock fallback.
        let mut raw = std::fs::read(&path).expect("read rdb");
        assert!(raw.len() > wal_end + 32);
        for byte in &mut raw[wal_end..] {
            *byte ^= 0xA5;
        }
        std::fs::write(&path, &raw).expect("write corrupt rdb");

        let err = RedDBRuntime::with_options(
            RedDBOptions::embedded_single_file(&path).expect("embedded options"),
        );
        assert!(
            err.is_err(),
            "corrupted embedded snapshot slots must fail reopen"
        );
    }

    #[test]
    fn embedded_cold_open_skips_blocking_fsync_probe_and_preserves_config_invariants() {
        let dir = tempfile::tempdir().expect("invariant: create cold temp dir");
        let path = dir.path().join("cold_embedded.rdb");

        {
            let rt = RedDBRuntime::with_options(
                RedDBOptions::embedded_single_file(&path)
                    .expect("invariant: embedded single-file options"),
            )
            .expect("invariant: open fresh embedded database");

            // Standalone embedded single-file open skips the 9-fsync boot probe.
            assert_eq!(
                rt.hardware_envelope().baseline_fsync_us,
                0,
                "embedded local open must skip blocking fsync micro-benchmark"
            );
            let probe_files: Vec<_> = std::fs::read_dir(dir.path())
                .expect("invariant: read temp dir")
                .filter_map(Result::ok)
                .filter(|entry| {
                    entry
                        .file_name()
                        .to_string_lossy()
                        .starts_with(".reddb-hw-probe-")
                })
                .collect();
            assert!(
                probe_files.is_empty(),
                "embedded open must not leave probe files behind: {probe_files:?}"
            );

            // Boot config invariants remain intact in the single boot batch.
            let store = rt.db().store();
            for key in [
                "system.os",
                "system.pid",
                "system.started_at",
                "vcs.default_branch",
                "storage.deploy.profile",
            ] {
                assert!(
                    store
                        .try_get_config(key)
                        .expect("invariant: read config key")
                        .is_some(),
                    "expected boot config key '{key}' to be populated"
                );
            }

            rt.execute_query("CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)")
                .expect("invariant: create table");
            rt.execute_query("INSERT INTO notes (id, body) VALUES (1, 'hello')")
                .expect("invariant: insert row");
            rt.flush().expect("invariant: flush embedded database");
        }

        // Cold reopen must also skip the fsync probe, preserve all config and
        // user rows, and append zero WAL bytes when no user writes occur.
        {
            let reopened = RedDBRuntime::with_options(
                RedDBOptions::embedded_single_file(&path)
                    .expect("invariant: reopen embedded options"),
            )
            .expect("invariant: reopen embedded database");
            assert_eq!(
                reopened.hardware_envelope().baseline_fsync_us,
                0,
                "embedded reopen must skip blocking fsync micro-benchmark"
            );
            let store = reopened.db().store();
            assert!(
                store
                    .try_get_config("system.os")
                    .expect("invariant: read system.os")
                    .is_some(),
                "system.os must persist across embedded reopen"
            );
            assert_eq!(
                store
                    .try_get_config("vcs.default_branch")
                    .expect("invariant: read vcs.default_branch"),
                Some(Value::text("main"))
            );
            let rows = reopened
                .execute_query("SELECT body FROM notes WHERE id = 1")
                .expect("invariant: query persisted row");
            assert_eq!(rows.result.records.len(), 1);
            assert_eq!(
                rows.result.records[0].get("body"),
                Some(&Value::text("hello"))
            );
        }

        let artifact = crate::storage::EmbeddedRdbArtifact::open(&path)
            .expect("invariant: open artifact after clean reopen");
        assert_eq!(
            artifact.manifest.wal_live_bytes, 0,
            "clean embedded reopen without user writes must append zero WAL bytes"
        );
    }

    #[test]
    fn server_profile_open_retains_hardware_fsync_probe() {
        let dir = tempfile::tempdir().expect("invariant: create server temp dir");
        let path = dir.path().join("server_probe.rdb");
        let options = RedDBOptions::persistent(&path)
            .with_storage_profile(
                crate::storage::profile::StorageDeployPreset::PrimaryReplicaDev.selection(),
            )
            .expect("invariant: server storage profile");
        let rt = RedDBRuntime::with_options(options).expect("invariant: open server profile");
        let env = rt.hardware_envelope();
        assert!(
            env.baseline_fsync_us > 0
                || env.storage_tier == reddb_file::fs_probe::StorageTier::Tmpfs,
            "non-embedded server profile must retain hardware fsync probe (env={env:?})"
        );
    }
}
