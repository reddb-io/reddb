use super::*;
use crate::api::DurabilityMode;
use reddb_types::encoding::hex;

#[cfg(test)]
fn flush_local_only_qualification_phase(started: &std::time::Instant, name: &str) {
    if std::env::var_os("REDDB_QUALIFICATION_CHECKPOINT_PHASES").is_some() {
        eprintln!(
            "runtime qualification phase=checkpoint_native name={name} elapsed_us={}",
            started.elapsed().as_micros()
        );
    }
}

#[cfg(not(target_family = "wasm"))]
fn write_optional_snapshot_sidecar(
    bytes: Option<&[u8]>,
    path: &std::path::Path,
) -> Result<(), Box<dyn std::error::Error>> {
    let Some(bytes) = bytes else {
        return Ok(());
    };
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    std::fs::write(path, bytes)?;
    Ok(())
}

fn store_config_from_options(
    options: &RedDBOptions,
) -> Result<UnifiedStoreConfig, crate::storage::InvalidMemoryBudget> {
    // ADR 0073 §2 — the page cache is pre-sized from its share of the one
    // budget this process resolved at boot, never from a hardcoded slot count.
    // Resolution is a pure function of the profile and the operator's setting,
    // so re-deriving it here yields the same number `RedDBRuntime` logged; a
    // nonsensical setting fails the open rather than falling back to a guess.
    let profile = options.storage_profile.deploy_profile;
    let budget =
        crate::storage::memory_budget::resolve_for_boot(profile, options.memory_budget_bytes)?;
    let disable_autotune = crate::utils::hardware_envelope::autotuned_page_cache_budget_disabled();
    let shares = crate::utils::hardware_envelope::resolve_boot_memory_shares_with_flag(
        budget,
        profile,
        disable_autotune,
    );
    let envelope = crate::utils::HardwareEnvelope::detect(budget, None, false);
    let plan = envelope.derive_tuning_plan(profile);
    let page_cache_slots = crate::utils::hardware_envelope::resolve_page_cache_construction_slots(
        budget,
        profile,
        &plan,
        options.explicit_cache_pages(),
        disable_autotune,
    );

    let mut config = UnifiedStoreConfig::default()
        .with_durability_mode(options.durability_mode)
        .with_group_commit(options.group_commit)
        .with_page_cache_slots(page_cache_slots);
    config.auto_index_id = options.auto_index_id;
    config.wal_lanes = options
        .wal_lanes
        .map(|lanes| lanes.clamp(1, reddb_file::MAX_WAL_LANES));
    if let Ok(value) = std::env::var("REDDB_WAL_LANES") {
        if let Ok(parsed) = value.parse::<usize>() {
            config.wal_lanes = Some(parsed.clamp(1, reddb_file::MAX_WAL_LANES));
        }
    }
    config.wal_prealloc_bytes = options.wal_prealloc_bytes;
    config.memory_budget_bytes = Some(budget.resolved_bytes);
    let arena = shares.share_bytes(crate::storage::memory_pools::MemoryPool::SegmentArena);
    if options.bounded_disk_residency
        || (cfg!(test) && QUALIFICATION_DISK_RESIDENCY.with(|enabled| enabled.get()))
    {
        config.resident_memory_bytes_max = Some(arena);
    } else if options.automatic_disk_residency && options.supports_disk_residency() {
        config.automatic_resident_bytes = Some(arena);
    }
    if options.replication.role != crate::replication::ReplicationRole::Standalone {
        // All rows stay in memory. Small segments grow and lose their deleted
        // rows with little memory of their own; to merge them would need a
        // second copy of the rows.
        config.manager_config.seal_between_batches = true;
        config.manager_config.max_sealed_segments = usize::MAX;
    }

    let mut group_commit = config.group_commit;
    if let Ok(value) = std::env::var("REDDB_DURABILITY") {
        if let Some((mode, parsed_window_ms)) = DurabilityMode::parse_spec(&value) {
            config = config.with_durability_mode(mode);
            if let Some(window_ms) = parsed_window_ms {
                group_commit.window_ms = window_ms;
            }
        }
    }

    if let Ok(value) = std::env::var("REDDB_GROUP_COMMIT_WINDOW_MS") {
        if let Ok(parsed) = value.parse::<u64>() {
            group_commit.window_ms = parsed;
        }
    }
    if let Ok(value) = std::env::var("REDDB_GROUP_COMMIT_MAX_STATEMENTS") {
        if let Ok(parsed) = value.parse::<usize>() {
            group_commit.max_statements = parsed.max(1);
        }
    }
    if let Ok(value) = std::env::var("REDDB_GROUP_COMMIT_MAX_WAL_BYTES") {
        if let Ok(parsed) = value.parse::<u64>() {
            group_commit.max_wal_bytes = parsed.max(1);
        }
    }
    if let Ok(value) = std::env::var("REDDB_ASYNC_RING_MAX_BYTES") {
        if let Ok(parsed) = value.parse::<u64>() {
            group_commit.async_ring_max_bytes = parsed.max(64 * 1024);
        }
    }
    Ok(config.with_group_commit(group_commit))
}

/// Materialise the support directories the tiered layout demands
/// (logs/wal/snapshots/etc). Failure degrades the layout, never the open.
fn ensure_tier_support_dirs(options: &RedDBOptions) {
    if options.read_only || embedded_single_file_selected(options) {
        return;
    }
    if let Some((_, paths)) = options.resolve_tiered_layout() {
        if let Err(err) = paths.ensure_dirs() {
            tracing::warn!(
                target: "reddb::tier_wiring",
                error = %err,
                support_dir = %paths.support_dir.display(),
                "failed to ensure tier support directories; continuing with degraded layout"
            );
        }
    }
}

/// The outermost ancestor of `path` that does not exist yet, if any.
fn first_missing_ancestor(path: &Path) -> Option<PathBuf> {
    let mut missing = None;
    let mut current = path.parent();
    while let Some(dir) = current {
        if dir.as_os_str().is_empty() || dir.exists() {
            break;
        }
        missing = Some(dir.to_path_buf());
        current = dir.parent();
    }
    missing
}

/// Remove the empty directories between `path` and `top` (inclusive),
/// innermost first, stopping at the first one that is not empty.
fn remove_empty_dirs_up_to(path: &Path, top: &Path) {
    let mut current = path.parent();
    while let Some(dir) = current {
        if std::fs::remove_dir(dir).is_err() || dir == top {
            break;
        }
        current = dir.parent();
    }
}

fn embedded_single_file_selected(options: &RedDBOptions) -> bool {
    options.storage_profile.deploy_profile == crate::storage::DeployProfile::Embedded
        && options.storage_profile.packaging == crate::storage::StoragePackaging::SingleFile
}

fn active_rebootstrap_matches_ready_marker(
    data_path: &Path,
    ready: &reddb_file::ReplicaRebootstrapReadyMarker,
) -> Result<bool, Box<dyn std::error::Error>> {
    let artifact = crate::storage::EmbeddedRdbArtifact::open(data_path).map_err(|err| {
        format!(
            "open active replica rebootstrap candidate {}: {err}",
            data_path.display()
        )
    })?;
    let Some(snapshot) =
        crate::storage::EmbeddedRdbArtifact::read_snapshot(&artifact).map_err(|err| {
            format!(
                "read active replica rebootstrap candidate {}: {err}",
                data_path.display()
            )
        })?
    else {
        return Ok(false);
    };
    let store = UnifiedStore::load_from_bytes_with_config(
        &snapshot,
        crate::storage::unified::UnifiedStoreConfig::default(),
    )
    .map_err(|err| {
        format!(
            "decode active replica rebootstrap candidate {}: {err}",
            data_path.display()
        )
    })?;
    store.normalize_red_config_keys().map_err(|err| {
        format!(
            "normalize config keys in active replica rebootstrap candidate {}: {err}",
            data_path.display()
        )
    })?;
    Ok(matches!(
        store.get_config("replication.last_applied_lsn"),
        Some(reddb_types::Value::Integer(value))
            if value >= 0 && value as u64 == ready.checkpoint_lsn
    ) || matches!(
        store.get_config("replication.last_applied_lsn"),
        Some(reddb_types::Value::UnsignedInteger(value))
            if value == ready.checkpoint_lsn
    ))
}

fn promote_ready_replica_rebootstrap(
    data_path: &Path,
    read_only: bool,
) -> Result<bool, Box<dyn std::error::Error>> {
    let marker = reddb_file::layout::rebootstrap_ready_marker_path(data_path);
    if !marker.exists() {
        return Ok(false);
    }
    if read_only {
        return Err(format!(
            "replica rebootstrap is ready but database opened read-only: {}",
            marker.display()
        )
        .into());
    }

    let ready = reddb_file::read_rebootstrap_ready_marker(data_path).map_err(|err| {
        format!(
            "read pending replica rebootstrap marker {}: {err}",
            marker.display()
        )
    })?;
    let pending = ready.pending_path.clone();
    if !pending.exists() {
        if data_path.exists() && active_rebootstrap_matches_ready_marker(data_path, &ready)? {
            reddb_file::discard_ready_rebootstrap_marker(data_path)?;
            return Ok(false);
        }
        return Err(format!(
            "replica rebootstrap marker exists but pending database is missing: {}",
            pending.display()
        )
        .into());
    }

    let artifact = crate::storage::EmbeddedRdbArtifact::open(&pending).map_err(|err| {
        format!(
            "open pending replica rebootstrap {}: {err}",
            pending.display()
        )
    })?;
    crate::storage::EmbeddedRdbArtifact::read_snapshot(&artifact).map_err(|err| {
        format!(
            "validate pending replica rebootstrap {}: {err}",
            pending.display()
        )
    })?;

    reddb_file::promote_rebootstrap_pending_database(data_path)?;
    Ok(true)
}

fn operational_store_from_embedded_artifact(
    path: &Path,
    config: UnifiedStoreConfig,
) -> Result<Option<UnifiedStore>, Box<dyn std::error::Error>> {
    use crate::storage::EmbeddedRdbArtifact;
    if EmbeddedRdbArtifact::try_open(path).is_err() {
        return Ok(None);
    }
    let _writer = reddb_file::EmbeddedRdbWriterLock::acquire(path)?;
    let (artifact, snapshot) = EmbeddedRdbArtifact::try_open_with_snapshot(path)?;
    // The conversion replaces this file, so it must hold every commit.
    EmbeddedRdbArtifact::check_recovered_wal(&artifact)?;
    let source = match snapshot {
        Some(snapshot) => UnifiedStore::load_from_bytes_with_config(&snapshot, config.clone())?,
        None => UnifiedStore::with_config(config.clone()),
    };
    for payload in EmbeddedRdbArtifact::read_wal_payloads(&artifact)? {
        source.apply_encoded_store_wal_action(&payload)?;
    }
    source.normalize_red_config_keys()?;

    // Keep the embedded file intact until its paged catalog and rows are durable.
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let staging = tempfile::tempdir_in(parent)?;
    let image = staging.path().join("converted.rdb");
    let store = UnifiedStore::open_with_config(&image, config.clone())?;
    use crate::replication::metadata::{read, SOURCE_CODEC};
    if let Some(bytes) = read(&source, SOURCE_CODEC)? {
        let codec = u32::from_le_bytes(bytes.try_into().map_err(|_| "invalid basebackup codec")?);
        if !(reddb_file::STORE_VERSION_V11..=reddb_file::STORE_VERSION_CURRENT).contains(&codec) {
            return Err("unsupported basebackup codec".into());
        }
        store.set_format_version(codec);
    } else if source.format_version() >= reddb_file::STORE_VERSION_V12 {
        store.set_format_version(source.format_version());
    }
    for collection in source.list_collections() {
        store.create_collection(collection.clone())?;
        let Some(manager) = source.get_collection(&collection) else {
            continue;
        };
        if let Some(schema) = manager.column_schema() {
            if let Some(target) = store.get_collection(&collection) {
                target.set_column_schema_if_empty(schema.to_vec());
            }
        }
        for entity in manager.query_all(|_| true) {
            store.insert_auto(&collection, entity)?;
        }
    }
    let aux = source.aux_metadata();
    store.persist()?;
    if !aux.is_empty() {
        // Embedded files keep the full declaration in the snapshot/WAL. Paged
        // recovery reads it from the internal physical metadata record instead.
        let contracts = crate::physical::deserialize_collection_contracts(&aux)?;
        let staged = RedDB::finish_open(
            &RedDBOptions::persistent(path),
            store,
            Some(image.clone()),
            true,
            None,
            None,
        )?;
        let mut metadata = staged.load_or_bootstrap_physical_metadata(false)?;
        metadata.collection_contracts = contracts;
        crate::reserved_fields::validate_physical_metadata_contracts(&metadata)?;
        for contract in &metadata.collection_contracts {
            staged.store.fence_required_capabilities(
                reddb_engine::storage::entity_codec::required_file_capabilities_for_contract(
                    contract,
                ),
            )?;
        }
        staged.persist_physical_metadata_record(&metadata)?;
        staged.store.persist()?;
    } else {
        drop(store);
    }
    std::fs::set_permissions(&image, std::fs::metadata(path)?.permissions())?;
    File::options()
        .read(true)
        .write(true)
        .open(&image)?
        .sync_all()?;
    std::fs::rename(&image, path)?;
    #[cfg(unix)]
    File::open(parent)?.sync_all()?;
    Ok(Some(UnifiedStore::open_with_config(path, config)?))
}

fn should_cleanup_ephemeral_data_path(options: &RedDBOptions, path: &Path) -> bool {
    options
        .metadata
        .get(crate::api::EPHEMERAL_RUNTIME_METADATA_KEY)
        .map(|value| value == "true")
        .unwrap_or(false)
        && super::is_ephemeral_data_path(path)
}

impl RedDB {
    fn remote_head_key(options: &RedDBOptions) -> String {
        options.default_backup_head_key()
    }

    /// Parse `RED_RESTORE_TO_TIMESTAMP` into the millis-since-epoch
    /// representation `PointInTimeRecovery::restore_to` expects.
    /// Accepts:
    ///   - bare integer (millis since UNIX epoch)
    ///   - `unix:<secs>` or `unix_ms:<millis>` shorthand
    ///   - bare integer in seconds when value is small enough to be
    ///     unambiguous (< 1e12 = roughly year 33658 in millis, which
    ///     is impossible — so anything < 1e12 is treated as seconds)
    ///
    /// Full RFC3339 parsing is deliberately not pulled in to keep
    /// the engine cargo-free of a date/time crate; operators that
    /// want a human-readable timestamp can use `date -d '...' +%s`
    /// at the env-injection site.
    fn parse_restore_timestamp(raw: &str) -> Option<u64> {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return None;
        }
        let (prefix, body) = match trimmed.split_once(':') {
            Some((p, b)) => (Some(p), b),
            None => (None, trimmed),
        };
        let parsed: u64 = body.parse().ok()?;
        Some(match prefix {
            Some("unix") => parsed.saturating_mul(1000),
            Some("unix_ms") | Some("ms") => parsed,
            _ if parsed < 1_000_000_000_000 => parsed.saturating_mul(1000),
            _ => parsed,
        })
    }

    fn resolve_remote_bootstrap_key(
        options: &RedDBOptions,
        prefer_last_copy: bool,
    ) -> Result<Option<String>, crate::storage::backend::BackendError> {
        let Some(backend) = &options.remote_backend else {
            return Ok(options.remote_key.clone());
        };
        // Every online backup uploads this file first, so it is never older.
        if let Some(key) = options.remote_key.as_ref().filter(|_| prefer_last_copy) {
            if backend.exists(key)? {
                return Ok(Some(key.clone()));
            }
        }
        let head_key = Self::remote_head_key(options);
        if let Some(head) = crate::storage::wal::load_backup_head(backend.as_ref(), &head_key)? {
            return Ok(Some(head.snapshot_key));
        }
        Ok(options.remote_key.clone())
    }

    #[cfg(target_family = "wasm")]
    fn bootstrap_replica_snapshot(
        _primary_addr: &str,
        _local_path: &Path,
        _replica_id: &str,
        _request_auth: &crate::replication::request_auth::ReplicaRequestAuth,
    ) -> Result<Option<u64>, Box<dyn std::error::Error>> {
        Err("replica bootstrap requires a server transport".into())
    }

    #[cfg(not(target_family = "wasm"))]
    fn bootstrap_replica_snapshot(
        primary_addr: &str,
        local_path: &Path,
        replica_id: &str,
        request_auth: &crate::replication::request_auth::ReplicaRequestAuth,
    ) -> Result<Option<u64>, Box<dyn std::error::Error>> {
        let endpoint = if primary_addr.starts_with("http") {
            primary_addr.to_string()
        } else {
            format!("http://{primary_addr}")
        };

        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        let folder = local_path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        std::fs::create_dir_all(folder)?;
        // A replica that was stopped during the copy leaves its part behind.
        let prefix = format!(
            "{}.first-copy-",
            local_path.file_name().unwrap_or_default().to_string_lossy()
        );
        for entry in std::fs::read_dir(folder)?.flatten() {
            if entry.file_name().to_string_lossy().starts_with(&prefix) {
                let _ = std::fs::remove_file(entry.path());
            }
        }
        // Publish the image last. Its presence tells the next boot it can skip bootstrap.
        let mut image = tempfile::Builder::new()
            .prefix(&prefix)
            .tempfile_in(folder)?;
        let copy = runtime.block_on(async {
            use crate::grpc::proto::red_db_client::RedDbClient;
            let max_message_bytes = crate::transport::grpc_max_message_bytes();
            let mut client = RedDbClient::connect(endpoint)
                .await?
                .max_decoding_message_size(max_message_bytes)
                .max_encoding_message_size(max_message_bytes);
            crate::replication::replica::fetch_first_copy(
                &mut client,
                replica_id,
                request_auth,
                image.as_file_mut(),
            )
            .await
        })?;
        let Some(copy) = copy else {
            return Ok(None);
        };
        let snapshot_lsn = copy
            .snapshot_lsn
            .ok_or("replication snapshot omitted its WAL position")?;
        image.as_file().sync_all()?;

        let metadata_binary_path =
            crate::physical::PhysicalMetadataFile::metadata_binary_path_for(local_path);
        write_optional_snapshot_sidecar(copy.metadata_binary.as_deref(), &metadata_binary_path)?;

        let metadata_json_path =
            crate::physical::PhysicalMetadataFile::metadata_path_for(local_path);
        write_optional_snapshot_sidecar(copy.metadata_json.as_deref(), &metadata_json_path)?;
        image.persist_noclobber(local_path)?;
        Ok(Some(snapshot_lsn))
    }

    /// Construct an ephemeral RedDB instance backed by a unique tempfile.
    ///
    pub fn new() -> Self {
        Self::open_with_options(&RedDBOptions::temporary()).expect("failed to open ephemeral RedDB")
    }

    /// Open or create a RedDB instance with persistence
    pub fn open(path: impl AsRef<Path>) -> Result<Self, Box<dyn std::error::Error>> {
        Self::open_with_options(&RedDBOptions::persistent(path.as_ref()))
    }

    /// Open using the crate-level runtime options.
    pub fn open_with_options(options: &RedDBOptions) -> Result<Self, Box<dyn std::error::Error>> {
        if options.mode == StorageMode::InMemory {
            if options.data_path.is_some()
                || options.read_only
                || options.bounded_disk_residency
                || options.replication.role != ReplicationRole::Standalone
                || options.remote_backend.is_some()
                || options.remote_backend_atomic.is_some()
            {
                return Err(
                    "memory-only databases require writable, standalone, pathless options".into(),
                );
            }
            let store = UnifiedStore::with_config(store_config_from_options(options)?);
            store.set_format_version(reddb_file::STORE_VERSION_CURRENT);
            return Self::finish_open(options, store, None, false, None, None);
        }
        if options.read_only
            && !options
                .resolved_path(reddb_file::default_database_path())
                .exists()
        {
            return Err("read-only database path does not exist".into());
        }
        if options.bounded_disk_residency && !options.supports_disk_residency() {
            return Err(
                "bounded disk residency requires standalone single-file local storage".into(),
            );
        }
        // Readers keep a shared fence across format probes until the native
        // pager owns its lock. The probes themselves are nonblocking, including
        // for writable opens: native writers hold the data lock for their lifetime.
        let _read_only_open_lock = if options.read_only {
            let file = File::open(options.resolved_path(reddb_file::default_database_path()))?;
            file.try_lock_shared().map_err(std::io::Error::from)?;
            Some(file)
        } else {
            None
        };
        // Tier wiring: flip the six tier-flag global toggles from the
        // resolved StorageLayout, then materialise the support
        // directories the layout demands (logs/wal/snapshots/etc).
        // Must run before any physical-layer call site reads the
        // toggles, so it sits at the top of open_with_options.
        options.apply_tier_defaults();
        // `create_if_missing = false` means the data must already exist: no
        // support directory is materialised until the data file is proven to
        // hold a store (after any replica/remote hydration below), so a
        // refused boot leaves nothing behind.
        let require_existing = !options.create_if_missing;
        if !require_existing {
            ensure_tier_support_dirs(options);
        }

        let local_path = options.resolved_path(reddb_file::default_database_path());
        let created_ancestor = require_existing
            .then(|| first_missing_ancestor(&local_path))
            .flatten();
        if promote_ready_replica_rebootstrap(&local_path, options.read_only)? {
            tracing::info!(
                target: "reddb::replication::rebootstrap",
                path = %local_path.display(),
                "promoted staged replica rebootstrap before opening database"
            );
        }

        let mut replica_bootstrap = None;
        if let ReplicationRole::Replica { primary_addr } = &options.replication.role {
            let request_auth = crate::replication::request_auth::ReplicaRequestAuth::from_env()?;
            let local_path = options.resolved_path(reddb_file::default_database_path());
            let is_ephemeral = options
                .metadata
                .get(crate::api::EPHEMERAL_RUNTIME_METADATA_KEY)
                .is_some_and(|v| v == "true");
            if options.replica_loop_enabled && !local_path.exists() {
                let replica_id = request_auth
                    .principal()
                    .map(str::to_string)
                    .unwrap_or_else(|| crate::crypto::uuid::Uuid::new_v4().to_string());
                let snapshot = Self::bootstrap_replica_snapshot(
                    primary_addr,
                    &local_path,
                    &replica_id,
                    &request_auth,
                );
                if request_auth.principal().is_some() {
                    let snapshot_lsn = snapshot
                        .map_err(|_| "authenticated replica snapshot bootstrap failed")?
                        .ok_or("authenticated replica snapshot was unavailable")?;
                    replica_bootstrap = Some((snapshot_lsn, replica_id));
                } else if is_ephemeral {
                    if let Ok(Some(snapshot_lsn)) = snapshot {
                        replica_bootstrap = Some((snapshot_lsn, replica_id));
                    }
                } else {
                    let snapshot_lsn = snapshot?.ok_or("replica snapshot was unavailable")?;
                    replica_bootstrap = Some((snapshot_lsn, replica_id));
                }
            }
        }

        // Keep the writer fence across hydration and open: replacing a cached
        // snapshot must never overwrite another live runtime's local artifact.
        let mut bootstrap_writer_lock = None;
        // If remote backend configured, download before opening
        if let Some(backend) = &options.remote_backend {
            let local_path = options.resolved_path(reddb_file::default_database_path());
            if let Some(snapshot_key) = &options.remote_bootstrap_key {
                if options.read_only {
                    return Err(
                        "serverless snapshot hydration requires a writable local cache".into(),
                    );
                }
                if embedded_single_file_selected(options) {
                    bootstrap_writer_lock =
                        Some(reddb_file::EmbeddedRdbWriterLock::acquire(&local_path)?);
                }
                if let Some(parent) = local_path.parent() {
                    std::fs::create_dir_all(parent)?;
                }
                let snapshot = reddb_file::ServerlessWriterLeaseTempFile::new("snapshot-hydration");
                match backend.download(snapshot_key, snapshot.path()) {
                    Ok(true) => {
                        if bootstrap_writer_lock.is_some() {
                            std::fs::copy(snapshot.path(), &local_path)?;
                        } else {
                            // Operational hydration must use an isolated cache,
                            // never replace a live native pager or reuse its WAL.
                            let mut output = std::fs::OpenOptions::new()
                                .write(true)
                                .create_new(true)
                                .open(&local_path)?;
                            std::io::copy(&mut File::open(snapshot.path())?, &mut output)?;
                            output.sync_all()?;
                        }
                    }
                    Ok(false) => {
                        return Err(format!(
                            "serverless bootstrap snapshot '{snapshot_key}' does not exist"
                        )
                        .into());
                    }
                    Err(err) => {
                        return Err(format!(
                            "serverless bootstrap snapshot download failed: {err}"
                        )
                        .into());
                    }
                }
            } else if !local_path.exists() {
                // Ensure parent directory exists for the download target
                if let Some(parent) = local_path.parent() {
                    if !parent.exists() {
                        std::fs::create_dir_all(parent)?;
                    }
                }

                // PLAN.md (cloud-agnostic) Phase 3.1 — auto-restore
                // from remote when /data is empty AND a backend is
                // configured AND `RED_AUTO_RESTORE=true` (default).
                // Uses the PITR pipeline so the restored database
                // includes WAL replay since the latest snapshot,
                // honoring `RED_RESTORE_TO_TIMESTAMP` /
                // `RED_RESTORE_TO_LSN` overrides.
                //
                // PITR requires a published snapshot manifest. When
                // the operator hasn't published one yet (e.g. the
                // remote was seeded with only the default database blob),
                // we fall through to the legacy single-key download
                // path below.
                let auto_restore_requested = std::env::var("RED_AUTO_RESTORE")
                    .ok()
                    .map(|v| matches!(v.to_ascii_lowercase().as_str(), "1" | "true" | "yes" | "on"))
                    .unwrap_or(true);
                let allow_incomplete = std::env::var("RED_RESTORE_INCOMPLETE")
                    .is_ok_and(|value| matches!(value.trim(), "1" | "true"));
                let mut restored_via_pitr = false;
                if auto_restore_requested {
                    let target_time_ms = std::env::var("RED_RESTORE_TO_TIMESTAMP")
                        .ok()
                        .and_then(|raw| Self::parse_restore_timestamp(&raw))
                        .unwrap_or(0);

                    let snapshot_prefix = options.default_snapshot_prefix();
                    let wal_prefix = options.default_wal_archive_prefix();
                    let recovery = crate::storage::wal::PointInTimeRecovery::new(
                        Arc::clone(backend),
                        snapshot_prefix,
                        wal_prefix,
                    )
                    .with_head_key(options.default_backup_head_key())
                    .with_last_copy(options.remote_key.clone())
                    .allow_incomplete(allow_incomplete);
                    // Only a store without a usable backup may fall back to the single
                    // file. After any other error that would be older data without a word.
                    let restored = match recovery.plan_restore(target_time_ms) {
                        Ok(plan) => {
                            let report =
                                recovery
                                    .execute_restore(&plan, &local_path)
                                    .map_err(|err| {
                                        // The next start must not use a part of a backup.
                                        let _ = std::fs::remove_file(&local_path);
                                        format!("restore from the remote store failed: {err}")
                                    })?;
                            Ok(report)
                        }
                        Err(err) => Err(err),
                    };
                    match restored {
                        Ok(report) => {
                            if let Some(warning) = &report.warning {
                                tracing::warn!(
                                    target: "reddb::serverless::auto_restore",
                                    "{warning}"
                                );
                            }
                            tracing::info!(
                                target: "reddb::serverless::auto_restore",
                                snapshot_used = report.snapshot_used,
                                records_applied = report.records_applied,
                                wal_segments_replayed = report.wal_segments_replayed,
                                recovered_to_lsn = report.recovered_to_lsn,
                                target_time_ms,
                                "auto-restore from remote completed"
                            );
                            restored_via_pitr = true;
                        }
                        Err(err) => {
                            tracing::warn!(
                                target: "reddb::serverless::auto_restore",
                                error = %err,
                                "PITR auto-restore unavailable; falling back to direct snapshot key"
                            );
                            // Wipe whatever partial bytes the failed
                            // download left so the legacy fallback
                            // doesn't open a corrupt file.
                            let _ = std::fs::remove_file(&local_path);
                        }
                    }
                }

                if !restored_via_pitr {
                    let remote_key =
                        Self::resolve_remote_bootstrap_key(options, !auto_restore_requested)
                            .map_err(|e| format!("remote bootstrap key resolution failed: {e}"))?;
                    if let Some(key) = remote_key {
                        // Download from remote to local cache
                        match backend.download(&key, &local_path) {
                            Ok(true) => { /* downloaded successfully */ }
                            // The description of the newest backup names this file.
                            Ok(false)
                                if !allow_incomplete
                                    && options.remote_key.as_ref() != Some(&key) =>
                            {
                                return Err(format!(
                                    "the newest backup, `{key}`, is missing. Look for it first. \
                                     To start with an empty database instead, set \
                                     RED_RESTORE_INCOMPLETE=true"
                                )
                                .into());
                            }
                            Ok(false) => { /* doesn't exist remotely, will create fresh */ }
                            Err(e) => {
                                return Err(format!("remote backend download failed: {e}").into());
                            }
                        }
                    }
                }
            }
        }

        let path_buf = options.resolved_path(reddb_file::default_database_path());
        if require_existing {
            // Hydration (staged replica rebootstrap, replica snapshot, remote
            // restore) has had its chance; from here on every open path would
            // initialise a fresh store, so this is the one gate.
            if let Err(message) = crate::storage::existing_store::require_existing_store(&path_buf)
            {
                drop(bootstrap_writer_lock);
                if let Some(ancestor) = &created_ancestor {
                    // Directories that did not exist when this open began
                    // (staged for a remote download) are removed while empty;
                    // anything holding bytes is left for the operator.
                    remove_empty_dirs_up_to(&path_buf, ancestor);
                }
                return Err(message.into());
            }
            ensure_tier_support_dirs(options);
        }
        let store_config = store_config_from_options(options)?;
        // Existing snapshots keep their writer lock and factory. Native files
        // decide residency from the locked superblock inside the pager open.
        let create_paged =
            store_config.automatic_resident_bytes.is_some() && !path_buf.try_exists()?;
        // Bootstrapping runtime catalogs may update the resident view. A
        // read-only open must never attach a writer to the source artifact.
        let embedded_store_config = if options.read_only {
            store_config.clone()
        } else {
            store_config
                .clone()
                .with_embedded_wal_path(path_buf.clone())
        };
        // Taken before reading the snapshot: every writer holds the whole
        // store in memory and checkpoints it on close, so a second writer
        // process would silently discard the first one's commits.
        let embedded_writer_lock = if bootstrap_writer_lock.is_some() {
            bootstrap_writer_lock
        } else if embedded_single_file_selected(options)
            && !options.bounded_disk_residency
            && !create_paged
            && !options.read_only
            && (path_buf.exists() || options.create_if_missing)
            && (!path_buf.exists()
                || Self::is_binary_dump(&path_buf)?
                // Detect the embedded container without validating/copying its
                // snapshot a second time before the actual open below.
                || crate::storage::EmbeddedRdbArtifact::try_open_strict_manifest(&path_buf).is_ok())
        {
            Some(reddb_file::EmbeddedRdbWriterLock::acquire(&path_buf)?)
        } else {
            None
        };
        let embedded_open = if options.bounded_disk_residency || create_paged {
            // The snapshot-backed embedded factory has no durable page ownership
            // coordinator. Explicit residency must create/open the native pager,
            // including on the very first boot, before registering disk indexes.
            if !path_buf.exists() && !options.create_if_missing {
                return Err(format!(
                    "database path does not exist and create_if_missing is false: {}",
                    path_buf.display()
                )
                .into());
            }
            if path_buf.exists()
                && (Self::is_binary_dump(&path_buf)?
                    || crate::storage::EmbeddedRdbArtifact::try_open(&path_buf).is_ok())
            {
                return Err("bounded disk residency requires a native paged database; restore legacy snapshots into an independent paged copy first".into());
            }
            let existed_before = path_buf.exists();
            let store = if options.read_only {
                UnifiedStore::open_read_only_with_config(&path_buf, store_config.clone())?
            } else {
                if options.create_if_missing && !existed_before {
                    if let Some(parent) = path_buf.parent() {
                        std::fs::create_dir_all(parent)?;
                    }
                }
                UnifiedStore::open_with_config(&path_buf, store_config.clone())?
            };
            // Every brand-new, empty writable paged database selects the current
            // native codec (>= V12) and persists page 1 metadata BEFORE accepting
            // any WAL records so crash-recovery replays WAL under the same codec
            // (`B-88a`). Existing/legacy files NEVER enter this branch.
            if !existed_before && !options.read_only && store.list_collections().is_empty() {
                store.set_format_version(reddb_file::STORE_VERSION_CURRENT);
                store.flush_paged_registry()?;
            }
            Some((store, Some(path_buf.clone()), true))
        } else if embedded_single_file_selected(options) {
            if path_buf.exists() {
                let validation_started = std::time::Instant::now();
                match crate::storage::EmbeddedRdbArtifact::try_open_with_snapshot(&path_buf) {
                    Ok((artifact, snapshot)) => {
                        crate::storage::EmbeddedRdbArtifact::check_recovered_wal(&artifact)?;
                        tracing::debug!(
                            target: "reddb::storage::startup",
                            path = %path_buf.display(),
                            phase = "embedded_snapshot_validation_and_read",
                            elapsed = ?validation_started.elapsed(),
                            snapshot_bytes = artifact.manifest.snapshot_bytes,
                            wal_live_bytes = artifact.manifest.wal_live_bytes,
                            "database startup phase completed"
                        );
                        let snapshot_decode_started = std::time::Instant::now();
                        let (store, artifact) = match snapshot {
                            Some(snapshot) => (
                                UnifiedStore::load_from_bytes_with_config(
                                    &snapshot,
                                    embedded_store_config.clone(),
                                )?,
                                artifact,
                            ),
                            None => {
                                let store =
                                    UnifiedStore::with_config(embedded_store_config.clone());
                                let artifact = if !options.read_only
                                    && embedded_writer_lock.is_some()
                                    && artifact.manifest.snapshot_bytes == 0
                                    && artifact.manifest.wal_live_bytes == 0
                                {
                                    // A brand-new empty embedded container (created under
                                    // `embedded_writer_lock` with zero snapshot and zero live
                                    // WAL bytes) selects the current native codec (>= V12) and
                                    // persists an empty snapshot BEFORE accepting WAL writes so
                                    // crash-recovery replays WAL under the same codec. Any
                                    // existing snapshotless container with live WAL bytes is
                                    // never blindly promoted.
                                    store.set_format_version(reddb_file::STORE_VERSION_CURRENT);
                                    let empty_snapshot =
                                        store.to_binary_dump_bytes().map_err(|err| {
                                            format!(
                                                "encode empty embedded snapshot {}: {err}",
                                                path_buf.display()
                                            )
                                        })?;
                                    crate::storage::EmbeddedRdbArtifact::write_snapshot(
                                        &path_buf,
                                        &empty_snapshot,
                                    )
                                    .map_err(|err| {
                                        format!(
                                            "initialize empty embedded rdb snapshot {}: {err}",
                                            path_buf.display()
                                        )
                                    })?
                                } else {
                                    artifact
                                };
                                (store, artifact)
                            }
                        };
                        crate::storage::unified::store::trace_startup_phase(
                            &path_buf,
                            "embedded_snapshot_decode",
                            snapshot_decode_started,
                        );
                        let wal_replay_started = std::time::Instant::now();
                        for payload in
                            crate::storage::EmbeddedRdbArtifact::read_wal_payloads(&artifact)?
                        {
                            store
                                .apply_encoded_store_wal_action(&payload)
                                .map_err(|err| format!("replay embedded rdb wal action: {err}"))?;
                        }
                        crate::storage::unified::store::trace_startup_phase(
                            &path_buf,
                            "embedded_wal_replay",
                            wal_replay_started,
                        );
                        Some((store, Some(path_buf.clone()), false))
                    }
                    Err(_) if Self::is_binary_dump(&path_buf)? => {
                        let snapshot = std::fs::read(&path_buf).map_err(|err| {
                            format!(
                                "read legacy embedded snapshot {}: {err}",
                                path_buf.display()
                            )
                        })?;
                        let store = UnifiedStore::load_from_bytes_with_config(
                            &snapshot,
                            embedded_store_config.clone(),
                        )
                        .map_err(|err| format!("load legacy embedded snapshot: {err}"))?;
                        if !options.read_only {
                            crate::storage::EmbeddedRdbArtifact::create_with_snapshot(
                                &path_buf, &snapshot,
                            )
                            .map_err(|err| {
                                format!("promote legacy snapshot to embedded rdb: {err}")
                            })?;
                        }
                        Some((store, Some(path_buf.clone()), false))
                    }
                    Err(_) => None,
                }
            } else {
                if !options.create_if_missing {
                    return Err(format!(
                        "database path does not exist and create_if_missing is false: {}",
                        path_buf.display()
                    )
                    .into());
                }
                let store = UnifiedStore::with_config(embedded_store_config);
                store.set_format_version(reddb_file::STORE_VERSION_CURRENT);
                let empty_snapshot = store.to_binary_dump_bytes().map_err(|err| {
                    format!(
                        "encode empty embedded snapshot {}: {err}",
                        path_buf.display()
                    )
                })?;
                crate::storage::EmbeddedRdbArtifact::create_with_snapshot(
                    &path_buf,
                    &empty_snapshot,
                )
                .map_err(|err| {
                    format!("create embedded rdb artifact {}: {err}", path_buf.display())
                })?;
                Some((store, Some(path_buf.clone()), false))
            }
        } else {
            None
        };

        let embedded_writer_lock = embedded_writer_lock.filter(|_| embedded_open.is_some());
        let (store, path, paged_mode) = if let Some(opened) = embedded_open {
            opened
        } else if path_buf.exists() {
            if Self::is_binary_dump(&path_buf)? {
                (
                    UnifiedStore::load_from_file(&path_buf)?,
                    Some(path_buf),
                    false,
                )
            } else if options.read_only {
                (
                    UnifiedStore::open_read_only_with_config(&path_buf, store_config.clone())?,
                    Some(path_buf),
                    true,
                )
            } else if let Some(store) =
                operational_store_from_embedded_artifact(&path_buf, store_config.clone())?
            {
                (store, Some(path_buf), true)
            } else {
                (
                    UnifiedStore::open_with_config(&path_buf, store_config.clone())?,
                    Some(path_buf),
                    true,
                )
            }
        } else {
            if !options.create_if_missing {
                return Err(format!(
                    "database path does not exist and create_if_missing is false: {}",
                    path_buf.display()
                )
                .into());
            }
            let store = UnifiedStore::open_with_config(&path_buf, store_config)?;
            // Every brand-new, empty writable paged database (Standalone,
            // 3N Cluster, PrimaryReplica Primary/Replica, Serverless, etc.)
            // selects the current native codec (>= V12) and persists page 1
            // metadata BEFORE accepting any WAL, CDC, or bootstrap traffic
            // (`B-88a`). Existing/legacy files never enter this branch.
            if !options.read_only && store.list_collections().is_empty() {
                store.set_format_version(reddb_file::STORE_VERSION_CURRENT);
                store.flush_paged_registry()?;
            }
            (store, Some(path_buf), true)
        };

        Self::finish_open(
            options,
            store,
            path,
            paged_mode,
            embedded_writer_lock,
            replica_bootstrap,
        )
    }

    fn finish_open(
        options: &RedDBOptions,
        store: UnifiedStore,
        path: Option<PathBuf>,
        paged_mode: bool,
        embedded_writer_lock: Option<reddb_file::EmbeddedRdbWriterLock>,
        replica_bootstrap: Option<(u64, String)>,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        if options.read_only {
            // A tool may read such a store. A server would answer without the
            // settings, so without tenancy.
            if options
                .metadata
                .contains_key(crate::api::SERVER_METADATA_KEY)
                && (store.old_config_to_move() || !store.access_rules_to_move()?.is_empty())
            {
                return Err(
                    "this database still has its settings, tenancy included, where a version \
                     before v1.48.5 left them, and a read-only server can't move them: start it \
                     once without the read-only option"
                        .into(),
                );
            }
            store.require_normalized_red_config_keys()?;
        } else {
            let normalized_config_keys = store.normalize_red_config_keys()?;
            if normalized_config_keys > 0 {
                tracing::warn!(
                    migrated = normalized_config_keys,
                    "normalized legacy red.config keys before database initialization"
                );
            }
            let unread = store.unread_old_settings()?;
            if !unread.is_empty() {
                eprintln!(
                    "warning: this version does not use {} settings from a version before \
                     v1.48.5. If a tenant_tables or rls name is among them, another value counts \
                     for that table, so check that it is the right one: {}",
                    unread.len(),
                    unread.join(", ")
                );
            }
        }

        let remote_key = options.remote_key.clone();

        let store = Arc::new(store);
        if let Some(pager) = store.pager() {
            let profile = options.storage_profile.deploy_profile;
            if let Ok(budget) = crate::storage::memory_budget::resolve_for_boot(
                profile,
                options.memory_budget_bytes,
            ) {
                let envelope = crate::utils::HardwareEnvelope::detect(budget, None, false);
                let plan = envelope.derive_tuning_plan(profile);
                pager.configure_read_stream(plan.read_stream_config(
                    crate::storage::engine::PAGE_SIZE,
                    crate::utils::HardwareGreedMode::Balanced,
                ));
            }
        }
        // Embedded WAL replay may have advanced the result-cache epoch after
        // loading the snapshot; publish that recovered value before boot writes.
        store.load_result_cache_epoch()?;
        if let Some((snapshot_lsn, replica_id)) = &replica_bootstrap {
            store.try_set_config_tree(
                "replication",
                &crate::json!({
                    "last_applied_lsn": snapshot_lsn,
                    "replayed_wal": "",
                    "replica_id": replica_id,
                }),
            )?;
        }
        // Initialize primary replication state if configured as primary.
        let replication = match &options.replication.role {
            ReplicationRole::Primary if !options.read_only => {
                Some(Arc::new(PrimaryReplication::new_with_store(
                    path.as_deref(),
                    &options.replication,
                    Arc::clone(&store),
                )?))
            }
            _ => None,
        };

        // Initialise quorum coordinator alongside primary replication.
        // Async mode (default) is the historical behaviour — wait-for-quorum
        // returns instantly so no write path changes are required. Sync /
        // Regions modes kick in only when the caller overrides the config.
        let quorum = replication.as_ref().map(|primary| {
            Arc::new(crate::replication::quorum::QuorumCoordinator::new(
                Arc::clone(primary),
                options.replication.quorum.clone(),
            ))
        });
        let ephemeral_cleanup = path
            .as_ref()
            .filter(|path| should_cleanup_ephemeral_data_path(options, path))
            .cloned()
            .map(super::EphemeralDataPathCleanup::new);

        let db = Self {
            store,
            runtime: std::sync::OnceLock::new(),
            preprocessors: Arc::new(RwLock::new(Vec::new())),
            index_config: IndexConfig::default(),
            path,
            options: options.clone(),
            paged_mode,
            vector_indexes: RwLock::new(HashMap::new()),
            collection_ttl_defaults_ms: RwLock::new(HashMap::new()),
            collection_contract_cache: super::contract_cache::CollectionContractCache::default(),
            index_view_cache: super::index_view::IndexViewCache::default(),
            remote_backend: options.remote_backend.clone(),
            remote_backend_atomic: options.remote_backend_atomic.clone(),
            remote_key,
            replication,
            quorum,
            ec_registry: std::sync::Arc::new(crate::ec::config::EcRegistry::new()),
            ml_runtime: std::sync::OnceLock::new(),
            semantic_cache: std::sync::OnceLock::new(),
            hypertables: std::sync::OnceLock::new(),
            doc_bitmap_cache: std::sync::OnceLock::new(),
            vector_sq8_cache: std::sync::OnceLock::new(),
            continuous_aggregates: std::sync::OnceLock::new(),
            turbo_collections: std::sync::OnceLock::new(),
            turbo_rebuild_workers: parking_lot::Mutex::new(Vec::new()),
            _embedded_writer_lock: embedded_writer_lock,
            skip_embedded_drop_snapshot: std::sync::atomic::AtomicBool::new(false),
            unwritten_header: std::sync::OnceLock::new(),
            _ephemeral_cleanup: ephemeral_cleanup,
        }
        .with_initialized_metadata()
        .map_err(|err| format!("initialize RedDB metadata: {err}"))?;
        if replica_bootstrap.is_some() {
            db.flush_local_only()?;
        }
        Ok(db)
    }

    /// Flush changes to disk (if persistence is enabled).
    /// Consolidates all pending EC transactions before persisting.
    ///
    /// Two-phase: local fsync first, then optional remote upload. The
    /// runtime gates the remote phase on serverless writer-lease state
    /// (PLAN.md Phase 5 / W6) — losing the lease must not silently
    /// blast over a peer's snapshot. Callers that need lease-fenced
    /// behaviour use `flush_local_only()` + `upload_to_remote_backend()`
    /// separately so the gate fits between the two halves.
    pub fn flush(&self) -> Result<(), Box<dyn std::error::Error>> {
        if self.options.read_only {
            return Ok(());
        }
        if self.remote_backend.is_none() || self.remote_key.is_none() || self.path.is_none() {
            return self.flush_local_only();
        }
        // The upload has no WAL: no checkpoint may change a page of the file in
        // place while it is read. Writers wait for a copy, not for the backend.
        let copy = {
            let _publication = self.store.lock_publication_for_pages();
            self.flush_local_only()?;
            self.copy_data_file()?
        };
        self.upload_checkpoint_to_remote_backend(copy.path())
    }

    /// A copy of the data file. The caller holds the publication fence since a
    /// checkpoint, or the copy needs the WAL to be read.
    pub(crate) fn copy_data_file(
        &self,
    ) -> Result<reddb_file::ServerlessWriterLeaseTempFile, Box<dyn std::error::Error>> {
        use reddb_file::VfsFile;
        use std::io::Write;
        let copy = reddb_file::ServerlessWriterLeaseTempFile::new("snapshot-payload");
        if let Some(pager) = self.store.pager() {
            // Use the pager's own handle: Windows excludes reads through any
            // second handle while the native writer owns the file lock.
            pager.with_file(|source| -> std::io::Result<()> {
                let mut output = std::fs::File::create(copy.path())?;
                source.seek(std::io::SeekFrom::Start(0))?;
                let mut buffer = [0u8; 65536];
                loop {
                    let count = source.read(&mut buffer)?;
                    if count == 0 {
                        break;
                    }
                    output.write_all(&buffer[..count])?;
                }
                output.sync_all()
            })??;
        } else {
            let path = self
                .path()
                .ok_or("a copy of the data file requires persistent local storage")?;
            std::fs::copy(path, copy.path())?;
        }
        Ok(copy)
    }

    /// Local fsync without touching the remote backend. Used by
    /// shutdown / checkpoint paths where the runtime decides whether
    /// the remote upload is allowed (lease, dry-run, read-only).
    pub fn flush_local_only(&self) -> Result<(), Box<dyn std::error::Error>> {
        self.flush_local_only_with(Default::default())
    }

    /// `flush_local_only`, which may leave a collection a reader holds where
    /// the previous checkpoint published it.
    pub(crate) fn flush_local_only_with(
        &self,
        deferral: crate::storage::unified::store::ReaderDeferral,
    ) -> Result<(), Box<dyn std::error::Error>> {
        if self.options.read_only {
            return Ok(());
        }
        let waiting = std::time::Instant::now();
        tracing::debug!(phase = "local_flush_lock", "waiting for publication lock");
        let _publication = self.store.vault_publication_lock.lock();
        let wait_ms = waiting.elapsed().as_millis() as u64;
        if wait_ms >= 200 {
            tracing::info!(
                phase = "local_flush_lock",
                wait_ms,
                "acquired publication lock"
            );
        } else {
            tracing::debug!(
                phase = "local_flush_lock",
                wait_ms,
                "acquired publication lock"
            );
        }
        self.flush_local_data(false, None, deferral, None, None)?;
        self.finish_local_flush()
    }

    /// The caller owns publication through the first durable data cut. It
    /// retires its runtime overlays and releases publication in finish_cut,
    /// which runs before the pages are written when `release_early` allows it.
    /// `prepared` ends before the next checkpoint begins: it still names the
    /// trees that the cut published, and that one took it for a reader of all
    /// of them, and copied every table.
    pub(crate) fn flush_local_after_runtime_snapshots(
        &self,
        prepared: Option<crate::storage::unified::store::PreparedPrimary>,
        deferral: crate::storage::unified::store::ReaderDeferral,
        repack_collection: Option<&str>,
        release_early: bool,
        finish_cut: impl FnOnce(),
    ) -> Result<(), Box<dyn std::error::Error>> {
        if !self.paged_mode || self.options.read_only {
            self.flush_local_only()?;
            finish_cut();
            return Ok(());
        }
        let mut finish_cut = Some(finish_cut);
        let mut finish = || {
            if let Some(finish) = finish_cut.take() {
                finish();
            }
        };
        let release: Option<&mut dyn FnMut()> = release_early.then_some(&mut finish);
        self.flush_local_data(
            true,
            prepared.as_ref(),
            deferral,
            repack_collection,
            release,
        )?;
        drop(prepared);
        finish();
        self.finish_local_flush()
    }

    fn flush_local_data(
        &self,
        runtime_snapshots_durable: bool,
        prepared: Option<&crate::storage::unified::store::PreparedPrimary>,
        deferral: crate::storage::unified::store::ReaderDeferral,
        repack_collection: Option<&str>,
        release: Option<&mut dyn FnMut()>,
    ) -> Result<(), Box<dyn std::error::Error>> {
        #[cfg(test)]
        let qualification_started = std::time::Instant::now();
        let _ = self.ec_consolidate_all();
        #[cfg(test)]
        flush_local_only_qualification_phase(&qualification_started, "ec-consolidation");
        if let Some(path) = &self.path {
            if self.paged_mode {
                // The physical metadata of the checkpoint is written first, so
                // that its record and native pages go out in the same catalog
                // publication as the data: one publication per checkpoint
                // instead of a second one for the metadata alone. Nothing in
                // the metadata depends on the data publication.
                self.persist_metadata_with(
                    super::impl_metadata::CatalogPublication::WithCheckpoint,
                )?;
                #[cfg(test)]
                flush_local_only_qualification_phase(
                    &qualification_started,
                    "metadata-publication",
                );
                let row_blocks = self.append_only_block_policies()?;
                self.store.persist_checkpoint_releasing(
                    runtime_snapshots_durable,
                    prepared,
                    deferral,
                    repack_collection,
                    &row_blocks,
                    release,
                )?;
            } else if embedded_single_file_selected(&self.options) {
                self.write_embedded_snapshot(path, "flush")?;
            } else {
                self.store.save_to_file(path)?;
            }
            #[cfg(test)]
            flush_local_only_qualification_phase(&qualification_started, "store-persist");
        }
        Ok(())
    }

    fn append_only_block_policies(
        &self,
    ) -> crate::RedDBResult<
        HashMap<String, reddb_engine::storage::metadata_codec::AppendOnlyBlockPolicy>,
    > {
        use reddb_engine::storage::metadata_codec::AppendOnlyBlockPolicy;
        use std::num::NonZeroU64;

        let mut policies = HashMap::new();
        for contract in self.contract_cache_map().values() {
            if !contract.append_only
                || contract.declared_model != crate::catalog::CollectionModel::TABLE
                || crate::runtime::is_system_schema_name(&contract.name)
            {
                continue;
            }
            // The caller holds the checkpoint publication fence. Use the
            // durable tenant catalog even during replica/catalog transitions.
            let tenant_column = match self
                .store
                .try_get_config(&format!("tenant_tables.{}.column", contract.name))?
            {
                Some(reddb_types::Value::Text(column)) if !column.is_empty() => {
                    Some(column.to_string())
                }
                None | Some(reddb_types::Value::Null) => None,
                _ => continue,
            };
            let time_partition = match self.hypertables().get(&contract.name) {
                Some(spec) => {
                    let Some(width) = NonZeroU64::new(spec.chunk_interval_ns) else {
                        continue;
                    };
                    Some((spec.time_column, width))
                }
                None => None,
            };
            policies.insert(
                contract.name.clone(),
                AppendOnlyBlockPolicy {
                    tenant_column,
                    time_partition,
                },
            );
        }
        Ok(policies)
    }

    pub(crate) fn compact_embedded_snapshot(&self) -> crate::RedDBResult<bool> {
        if self.paged_mode
            || self.options.read_only
            || !embedded_single_file_selected(&self.options)
        {
            return Ok(false);
        }
        let Some(path) = &self.path else {
            return Ok(false);
        };
        let _publication = self.store.vault_publication_lock.lock();
        let snap_fence = self.store.begin_embedded_snapshot_fence();
        let _ = self.ec_consolidate_all();
        let snapshot = self.embedded_snapshot_bytes()?;
        let _ = crate::storage::EmbeddedRdbArtifact::compact_snapshot(path, &snapshot)?;
        snap_fence.commit_snapshot();
        Ok(true)
    }

    pub(super) fn write_embedded_snapshot(
        &self,
        path: &Path,
        reason: &'static str,
    ) -> crate::RedDBResult<()> {
        let started = std::time::Instant::now();
        let snap_fence = self.store.begin_embedded_snapshot_fence();
        let snapshot = self.embedded_snapshot_bytes()?;
        let serialized = std::time::Instant::now();
        let published = crate::storage::EmbeddedRdbArtifact::write_snapshot(path, &snapshot)?;
        snap_fence.commit_snapshot();
        tracing::debug!(
            target: "reddb::embedded_checkpoint",
            path = %path.display(),
            reason,
            snapshot_bytes = snapshot.len(),
            snapshot_offset = published.manifest.snapshot_offset,
            generation = published.selected_superblock.generation,
            serialize_elapsed = ?serialized.duration_since(started),
            publish_elapsed = ?serialized.elapsed(),
            "embedded snapshot checkpoint completed"
        );
        Ok(())
    }

    fn finish_local_flush(&self) -> Result<(), Box<dyn std::error::Error>> {
        if let Some(path) = &self.path {
            let _publication = self.store.vault_publication_lock.lock();
            #[cfg(test)]
            let qualification_started = std::time::Instant::now();
            // A paged store published its metadata with the data. Writes
            // committed after that cut stay in the WAL until the next one.
            if !self.paged_mode {
                self.persist_metadata_with(
                    super::impl_metadata::CatalogPublication::WithCheckpoint,
                )?;
                #[cfg(test)]
                flush_local_only_qualification_phase(
                    &qualification_started,
                    "metadata-publication",
                );
            }
            self.remove_imported_metadata_sidecars(path)?;
            // Issue #674 — tie `vector.turbo` `.tv` snapshot dumps to
            // the WAL checkpoint cycle. Each turbo collection with a
            // resolved snapshot path spawns at most one in-flight
            // dump; the dump itself is fully async so checkpoint
            // completion latency is unaffected. Embedded mode
            // (`StorageLayout::Minimal`) has no snapshot path and is
            // a no-op.
            self.dump_turbo_snapshots(0);
        }
        Ok(())
    }

    /// WAL records that no checkpoint has covered yet. The commits of one append
    /// share a record, so this can be lower than the number of commits.
    pub fn embedded_pending_wal_records(&self) -> Option<u64> {
        if self.paged_mode || !embedded_single_file_selected(&self.options) {
            return None;
        }
        let path = self.path.as_ref()?;
        let artifact = crate::storage::EmbeddedRdbArtifact::open(path).ok()?;
        let payloads = crate::storage::EmbeddedRdbArtifact::read_wal_payloads(&artifact).ok()?;
        Some((payloads.len() as u64).saturating_add(self.store.embedded_async_buffered_count()))
    }

    /// Walk the registered `vector.turbo` collections and trigger one
    /// async snapshot dump per collection. `lsn` is recorded in the
    /// snapshot header; pass `0` when the runtime layer doesn't track
    /// a precise checkpoint LSN (snapshot loading does not rely on
    /// LSN ordering — see `vector_turbo_kind::ensure_populated`).
    pub(crate) fn dump_turbo_snapshots(&self, lsn: u64) {
        let Some(map) = self.turbo_collections.get() else {
            return;
        };
        let entries: Vec<_> = map
            .lock()
            .iter()
            .map(|(collection, state)| (collection.clone(), Arc::clone(state)))
            .collect();
        for (collection, state) in entries {
            state.dump_snapshot_async(&self.store, &collection, lsn);
        }
    }

    /// Push the on-disk database file to the configured remote
    /// backend. Caller is responsible for any lease / role / read-only
    /// check that gates the upload — this is a raw side-effect.
    /// No-op when the runtime is in-memory or no remote backend is
    /// configured.
    pub fn upload_to_remote_backend(&self) -> Result<(), Box<dyn std::error::Error>> {
        let Some(path) = &self.path else {
            return Ok(());
        };
        self.upload_checkpoint_to_remote_backend(path)
    }

    pub(crate) fn upload_checkpoint_to_remote_backend(
        &self,
        path: &Path,
    ) -> Result<(), Box<dyn std::error::Error>> {
        if let (Some(backend), Some(key)) = (&self.remote_backend, &self.remote_key) {
            backend
                .upload(path, key)
                .map_err(|e| format!("remote backend upload failed: {e}"))?;
        }
        Ok(())
    }

    /// List all collections in the store
    pub fn collections(&self) -> Vec<String> {
        self.store.list_collections()
    }

    /// Get path to the current persistent database, if any.
    pub fn path(&self) -> Option<&Path> {
        self.path.as_deref()
    }

    /// Get the options used to construct this database.
    pub fn options(&self) -> &RedDBOptions {
        &self.options
    }

    /// Whether this database is backed by the page-based storage backend.
    pub fn is_paged(&self) -> bool {
        self.paged_mode
    }

    /// Return aggregated store statistics.
    pub fn stats(&self) -> StoreStats {
        self.store.stats()
    }

    /// Project the expected native file header from the current persisted physical metadata.
    pub fn expected_native_header(&self) -> Option<PhysicalFileHeader> {
        self.physical_metadata()
            .map(|metadata| Self::native_header_from_metadata(&metadata))
    }

    /// Compare the page-0 native header against the persisted physical metadata.
    pub fn inspect_native_header(&self) -> Option<NativeHeaderInspection> {
        let native = self.store.physical_file_header()?;
        let metadata = self.physical_metadata()?;
        Some(Self::inspect_native_header_against_metadata(
            native, &metadata,
        ))
    }

    /// Read native collection roots persisted in the paged file, when available.
    pub fn native_collection_roots(&self) -> Option<BTreeMap<String, u64>> {
        let header = self.store.physical_file_header()?;
        self.store
            .read_native_collection_roots(header.collection_roots_page)
            .ok()
    }

    /// Read native manifest summary persisted in the paged file, when available.
    pub fn native_manifest_summary(&self) -> Option<NativeManifestSummary> {
        let header = self.store.physical_file_header()?;
        self.store
            .read_native_manifest_summary(header.manifest_page)
            .ok()
    }

    /// Read native operational registry summary persisted in the paged file, when available.
    pub fn native_registry_summary(&self) -> Option<NativeRegistrySummary> {
        let header = self.store.physical_file_header()?;
        self.store
            .read_native_registry_summary(header.registry_page)
            .ok()
    }

    /// Read native snapshot/export summary persisted in the paged file, when available.
    pub fn native_recovery_summary(&self) -> Option<NativeRecoverySummary> {
        let header = self.store.physical_file_header()?;
        self.store
            .read_native_recovery_summary(header.recovery_page)
            .ok()
    }

    /// Read native catalog summary persisted in the paged file, when available.
    pub fn native_catalog_summary(&self) -> Option<NativeCatalogSummary> {
        let header = self.store.physical_file_header()?;
        self.store
            .read_native_catalog_summary(header.catalog_page)
            .ok()
    }

    /// Read native metadata status persisted in the paged file, when available.
    pub fn native_metadata_state_summary(&self) -> Option<NativeMetadataStateSummary> {
        let header = self.store.physical_file_header()?;
        self.store
            .read_native_metadata_state_summary(header.metadata_state_page)
            .ok()
    }

    /// Read the consolidated native physical publication state from the paged file.
    pub fn native_physical_state(&self) -> Option<NativePhysicalState> {
        self.store.read_native_physical_state().ok()
    }

    /// Read native vector artifact pages persisted in the paged file, when available.
    pub fn native_vector_artifact_pages(&self) -> Option<Vec<NativeVectorArtifactPageSummary>> {
        let header = self.store.physical_file_header()?;
        self.store
            .read_native_vector_artifact_store(header.vector_artifact_page)
            .ok()
    }

    pub fn inspect_native_vector_artifact(
        &self,
        collection: &str,
        artifact_kind: Option<&str>,
    ) -> Result<NativeVectorArtifactInspection, String> {
        let header = self
            .store
            .physical_file_header()
            .ok_or_else(|| "native physical header is not available".to_string())?;
        if header.vector_artifact_page == 0 {
            return Err("native vector artifact store is not available".to_string());
        }
        let artifact_kind = artifact_kind.unwrap_or("hnsw");
        let (summary, bytes) = self
            .store
            .read_native_vector_artifact_blob(
                header.vector_artifact_page,
                collection,
                Some(artifact_kind),
            )
            .map_err(|err| err.to_string())?
            .ok_or_else(|| {
                format!(
                    "native vector artifact not found for collection '{collection}' and kind '{artifact_kind}'"
                )
            })?;
        match artifact_kind {
            "hnsw" => {
                let index = HnswIndex::from_bytes(&bytes)?;
                let stats = index.stats();
                Ok(NativeVectorArtifactInspection {
                    collection: summary.collection,
                    artifact_kind: summary.artifact_kind,
                    root_page: summary.root_page,
                    page_count: summary.page_count,
                    byte_len: summary.byte_len,
                    checksum: summary.checksum,
                    node_count: stats.node_count as u64,
                    dimension: stats.dimension as u32,
                    max_layer: stats.max_layer as u32,
                    total_connections: stats.total_connections as u64,
                    avg_connections: stats.avg_connections,
                    entry_point: stats.entry_point,
                    ivf_n_lists: None,
                    ivf_non_empty_lists: None,
                    ivf_trained: None,
                    graph_edge_count: None,
                    graph_node_count: None,
                    graph_label_count: None,
                    text_doc_count: None,
                    text_term_count: None,
                    text_posting_count: None,
                    document_doc_count: None,
                    document_path_count: None,
                    document_value_count: None,
                    document_unique_value_count: None,
                })
            }
            "ivf" => {
                let index = IvfIndex::from_bytes(&bytes)?;
                let stats: IvfStats = index.stats();
                Ok(NativeVectorArtifactInspection {
                    collection: summary.collection,
                    artifact_kind: summary.artifact_kind,
                    root_page: summary.root_page,
                    page_count: summary.page_count,
                    byte_len: summary.byte_len,
                    checksum: summary.checksum,
                    node_count: stats.total_vectors as u64,
                    dimension: stats.dimension as u32,
                    max_layer: 0,
                    total_connections: 0,
                    avg_connections: 0.0,
                    entry_point: None,
                    ivf_n_lists: Some(stats.n_lists as u32),
                    ivf_non_empty_lists: Some(stats.non_empty_lists as u32),
                    ivf_trained: Some(stats.trained),
                    graph_edge_count: None,
                    graph_node_count: None,
                    graph_label_count: None,
                    text_doc_count: None,
                    text_term_count: None,
                    text_posting_count: None,
                    document_doc_count: None,
                    document_path_count: None,
                    document_value_count: None,
                    document_unique_value_count: None,
                })
            }
            "graph.adjacency" => {
                let (edge_count, node_count, label_count) =
                    Self::inspect_native_graph_adjacency_artifact(&bytes)?;
                Ok(NativeVectorArtifactInspection {
                    collection: summary.collection,
                    artifact_kind: summary.artifact_kind,
                    root_page: summary.root_page,
                    page_count: summary.page_count,
                    byte_len: summary.byte_len,
                    checksum: summary.checksum,
                    node_count: edge_count,
                    dimension: 0,
                    max_layer: 0,
                    total_connections: edge_count,
                    avg_connections: if node_count == 0 {
                        0.0
                    } else {
                        edge_count as f64 / node_count as f64
                    },
                    entry_point: None,
                    ivf_n_lists: None,
                    ivf_non_empty_lists: None,
                    ivf_trained: None,
                    graph_edge_count: Some(edge_count),
                    graph_node_count: Some(node_count),
                    graph_label_count: Some(label_count),
                    text_doc_count: None,
                    text_term_count: None,
                    text_posting_count: None,
                    document_doc_count: None,
                    document_path_count: None,
                    document_value_count: None,
                    document_unique_value_count: None,
                })
            }
            "text.fulltext" => {
                let (doc_count, term_count, posting_count) =
                    Self::inspect_native_fulltext_artifact(&bytes)?;
                Ok(NativeVectorArtifactInspection {
                    collection: summary.collection,
                    artifact_kind: summary.artifact_kind,
                    root_page: summary.root_page,
                    page_count: summary.page_count,
                    byte_len: summary.byte_len,
                    checksum: summary.checksum,
                    node_count: posting_count,
                    dimension: 0,
                    max_layer: term_count as u32,
                    total_connections: posting_count,
                    avg_connections: if doc_count == 0 {
                        0.0
                    } else {
                        posting_count as f64 / doc_count as f64
                    },
                    entry_point: None,
                    ivf_n_lists: None,
                    ivf_non_empty_lists: None,
                    ivf_trained: None,
                    graph_edge_count: None,
                    graph_node_count: None,
                    graph_label_count: None,
                    text_doc_count: Some(doc_count),
                    text_term_count: Some(term_count),
                    text_posting_count: Some(posting_count),
                    document_doc_count: None,
                    document_path_count: None,
                    document_value_count: None,
                    document_unique_value_count: None,
                })
            }
            "document.pathvalue" => {
                let (doc_count, path_count, value_count, unique_value_count) =
                    Self::inspect_native_document_pathvalue_artifact(&bytes)?;
                Ok(NativeVectorArtifactInspection {
                    collection: summary.collection,
                    artifact_kind: summary.artifact_kind,
                    root_page: summary.root_page,
                    page_count: summary.page_count,
                    byte_len: summary.byte_len,
                    checksum: summary.checksum,
                    node_count: value_count,
                    dimension: 0,
                    max_layer: path_count as u32,
                    total_connections: value_count,
                    avg_connections: if doc_count == 0 {
                        0.0
                    } else {
                        value_count as f64 / doc_count as f64
                    },
                    entry_point: None,
                    ivf_n_lists: None,
                    ivf_non_empty_lists: None,
                    ivf_trained: None,
                    graph_edge_count: None,
                    graph_node_count: None,
                    graph_label_count: None,
                    text_doc_count: None,
                    text_term_count: None,
                    text_posting_count: None,
                    document_doc_count: Some(doc_count),
                    document_path_count: Some(path_count),
                    document_value_count: Some(value_count),
                    document_unique_value_count: Some(unique_value_count),
                })
            }
            other => Err(format!("unsupported native vector artifact kind '{other}'")),
        }
    }

    pub fn warmup_native_vector_artifact(
        &self,
        collection: &str,
        artifact_kind: Option<&str>,
    ) -> Result<NativeVectorArtifactInspection, String> {
        self.inspect_native_vector_artifact(collection, artifact_kind)
    }

    pub fn inspect_native_vector_artifacts(
        &self,
    ) -> Result<NativeVectorArtifactBatchInspection, String> {
        let summaries = self
            .native_vector_artifact_pages()
            .ok_or_else(|| "native vector artifact store is not available".to_string())?;
        let mut artifacts = Vec::new();
        let mut failures = Vec::new();
        for summary in summaries {
            match self
                .inspect_native_vector_artifact(&summary.collection, Some(&summary.artifact_kind))
            {
                Ok(artifact) => artifacts.push(artifact),
                Err(err) => failures.push((summary.collection, summary.artifact_kind, err)),
            }
        }
        Ok(NativeVectorArtifactBatchInspection {
            inspected_count: artifacts.len() + failures.len(),
            valid_count: artifacts.len(),
            artifacts,
            failures,
        })
    }

    pub fn warmup_native_vector_artifacts(
        &self,
    ) -> Result<NativeVectorArtifactBatchInspection, String> {
        self.inspect_native_vector_artifacts()
    }

    /// Inspect which physical source is currently authoritative for operational recovery.
    pub fn physical_authority_status(&self) -> PhysicalAuthorityStatus {
        if self.options.mode != StorageMode::Persistent {
            return PhysicalAuthorityStatus {
                preference: "not_persistent".to_string(),
                sidecar_available: false,
                native_state_available: false,
                native_bootstrap_ready: false,
                native_registry_complete: None,
                native_recovery_complete: None,
                native_catalog_complete: None,
                sidecar_loaded_from: None,
                native_header_repair_policy: None,
                metadata_sequence: None,
                native_sequence: None,
                native_metadata_last_loaded_from: None,
                native_metadata_generated_at_unix_ms: None,
            };
        }

        let native_state = self.native_physical_state();
        let native_header_repair_policy = self.native_header_repair_policy().map(|policy| {
            match policy {
                NativeHeaderRepairPolicy::InSync => "in_sync",
                NativeHeaderRepairPolicy::RepairNativeFromMetadata => "repair_native_from_metadata",
                NativeHeaderRepairPolicy::NativeAheadOfMetadata => "native_ahead_of_metadata",
            }
            .to_string()
        });

        let Some(path) = self.path() else {
            return PhysicalAuthorityStatus {
                preference: "path_unavailable".to_string(),
                sidecar_available: false,
                native_state_available: native_state.is_some(),
                native_bootstrap_ready: native_state
                    .as_ref()
                    .map(Self::native_state_is_bootstrap_complete)
                    .unwrap_or(false),
                native_registry_complete: native_state
                    .as_ref()
                    .and_then(|state| state.registry.as_ref())
                    .map(|registry| {
                        registry.collections_complete
                            && registry.indexes_complete
                            && registry.graph_projections_complete
                            && registry.analytics_jobs_complete
                            && registry.vector_artifacts_complete
                    }),
                native_recovery_complete: native_state
                    .as_ref()
                    .and_then(|state| state.recovery.as_ref())
                    .map(|recovery| recovery.snapshots_complete && recovery.exports_complete),
                native_catalog_complete: native_state
                    .as_ref()
                    .and_then(|state| state.catalog.as_ref())
                    .map(|catalog| catalog.collections_complete),
                sidecar_loaded_from: None,
                native_header_repair_policy,
                metadata_sequence: None,
                native_sequence: native_state.as_ref().map(|state| state.header.sequence),
                native_metadata_last_loaded_from: native_state
                    .as_ref()
                    .and_then(|state| state.metadata_state.as_ref())
                    .and_then(|summary| summary.last_loaded_from.clone()),
                native_metadata_generated_at_unix_ms: native_state
                    .as_ref()
                    .and_then(|state| state.metadata_state.as_ref())
                    .map(|summary| summary.generated_at_unix_ms),
            };
        };

        let sidecar = PhysicalMetadataFile::inspect_for_data_path_with_source(path).ok();
        PhysicalAuthorityStatus {
            preference: self
                .physical_metadata_preference()
                .unwrap_or("unknown")
                .to_string(),
            sidecar_available: sidecar.is_some(),
            native_state_available: native_state.is_some(),
            native_bootstrap_ready: native_state
                .as_ref()
                .map(Self::native_state_is_bootstrap_complete)
                .unwrap_or(false),
            native_registry_complete: native_state
                .as_ref()
                .and_then(|state| state.registry.as_ref())
                .map(|registry| {
                    registry.collections_complete
                        && registry.indexes_complete
                        && registry.graph_projections_complete
                        && registry.analytics_jobs_complete
                        && registry.vector_artifacts_complete
                }),
            native_recovery_complete: native_state
                .as_ref()
                .and_then(|state| state.recovery.as_ref())
                .map(|recovery| recovery.snapshots_complete && recovery.exports_complete),
            native_catalog_complete: native_state
                .as_ref()
                .and_then(|state| state.catalog.as_ref())
                .map(|catalog| catalog.collections_complete),
            sidecar_loaded_from: sidecar
                .as_ref()
                .map(|(_, source)| source.as_str().to_string()),
            native_header_repair_policy,
            metadata_sequence: self
                .physical_metadata()
                .map(|metadata| metadata.superblock.sequence),
            native_sequence: native_state.as_ref().map(|state| state.header.sequence),
            native_metadata_last_loaded_from: native_state
                .as_ref()
                .and_then(|state| state.metadata_state.as_ref())
                .and_then(|summary| summary.last_loaded_from.clone()),
            native_metadata_generated_at_unix_ms: native_state
                .as_ref()
                .and_then(|state| state.metadata_state.as_ref())
                .map(|summary| summary.generated_at_unix_ms),
        }
    }

    /// Decide how to reconcile page-0 native state against persisted physical metadata.
    pub fn native_header_repair_policy(&self) -> Option<NativeHeaderRepairPolicy> {
        let inspection = self.inspect_native_header()?;
        Some(Self::repair_policy_for_inspection(&inspection))
    }

    /// Repair the native header from persisted physical metadata when it is safe to do so.
    pub fn repair_native_header_from_metadata(
        &self,
    ) -> Result<NativeHeaderRepairPolicy, Box<dyn std::error::Error>> {
        if !self.paged_mode || self.options.read_only {
            return Ok(NativeHeaderRepairPolicy::InSync);
        }

        let Some(inspection) = self.inspect_native_header() else {
            return Ok(NativeHeaderRepairPolicy::InSync);
        };
        let policy = Self::repair_policy_for_inspection(&inspection);

        if policy == NativeHeaderRepairPolicy::RepairNativeFromMetadata {
            self.store
                .update_physical_file_header(inspection.expected)?;
            self.store.persist()?;
        }

        Ok(policy)
    }

    /// Republish the full native physical publication state from the current physical metadata view.
    pub fn repair_native_physical_state_from_metadata(
        &self,
    ) -> Result<bool, Box<dyn std::error::Error>> {
        if self.options.mode != StorageMode::Persistent
            || !self.paged_mode
            || self.options.read_only
        {
            return Ok(false);
        }

        let metadata = self.load_or_bootstrap_physical_metadata(true)?;
        self.persist_native_physical_header(&metadata)?;
        Ok(true)
    }

    /// Provide a compact catalog snapshot for management/runtime layers.
    pub fn catalog_snapshot(&self) -> CatalogSnapshot {
        let mut stats_by_collection = std::collections::BTreeMap::new();
        for name in self.store.list_collections() {
            if let Some(manager) = self.store.get_collection(&name) {
                let manager_stats = manager.stats();
                let summary = manager.resident_summary();
                #[cfg(test)]
                crate::catalog::note_observed_entities_for_test(summary.visited);
                stats_by_collection.insert(
                    name,
                    CollectionStats {
                        entities: manager_stats.total_entities,
                        cross_refs: summary.cross_refs,
                        segments: manager_stats.growing_count
                            + manager_stats.sealed_count
                            + manager_stats.archived_count,
                    },
                );
            }
        }

        CatalogSnapshot {
            name: "reddb".to_string(),
            total_entities: stats_by_collection
                .values()
                .map(|stats| stats.entities)
                .sum(),
            total_collections: stats_by_collection.len(),
            stats_by_collection,
            updated_at: std::time::SystemTime::now(),
        }
    }

    /// Full logical catalog snapshot including inferred collection models and indices.
    ///
    /// After a restart, queues show the default settings here until their settings
    /// are in memory. `stored_catalog_model_snapshot` reads them.
    pub fn catalog_model_snapshot(&self) -> CatalogModelSnapshot {
        self.model_snapshot(crate::catalog::resident_queue_policies(&self.store))
    }

    /// The same, with the settings of every queue. It reads all deliveries that
    /// are not finished, so it is for views, not for each statement.
    pub(crate) fn stored_catalog_model_snapshot(
        &self,
    ) -> Result<CatalogModelSnapshot, crate::storage::StoreError> {
        Ok(self.model_snapshot(crate::catalog::stored_queue_policies(&self.store)?))
    }

    fn model_snapshot(
        &self,
        queue_policies: HashMap<String, crate::catalog::QueuePolicySnapshot>,
    ) -> CatalogModelSnapshot {
        let catalog = self.runtime_index_catalog();
        let contracts = self.collection_contracts();
        let declarations = self
            .physical_metadata()
            .map(|metadata| CatalogDeclarations {
                operational_indexes: self
                    .physical_indexes_from_declarations(metadata.indexes.clone()),
                declared_indexes: metadata.indexes,
                declared_graph_projections: metadata.graph_projections.clone(),
                declared_analytics_jobs: metadata.analytics_jobs.clone(),
                operational_graph_projections: metadata.graph_projections,
                operational_analytics_jobs: metadata.analytics_jobs,
            });
        crate::catalog::snapshot_store_with_queue_policies(
            "reddb",
            self.store.as_ref(),
            Some(&catalog),
            declarations.as_ref(),
            Some(contracts.as_slice()),
            queue_policies,
        )
    }

    /// Read complete catalog observations without hydrating persistent collections.
    pub fn try_catalog_model_snapshot(
        &self,
        read_bytes_max: usize,
    ) -> Result<CatalogModelSnapshot, crate::storage::StoreError> {
        let catalog = self.runtime_index_catalog();
        let contracts = self.collection_contracts();
        let declarations = self
            .physical_metadata()
            .map(|metadata| CatalogDeclarations {
                operational_indexes: self
                    .physical_indexes_from_declarations(metadata.indexes.clone()),
                declared_indexes: metadata.indexes,
                declared_graph_projections: metadata.graph_projections.clone(),
                declared_analytics_jobs: metadata.analytics_jobs.clone(),
                operational_graph_projections: metadata.graph_projections,
                operational_analytics_jobs: metadata.analytics_jobs,
            });
        crate::catalog::try_snapshot_store_with_declarations(
            "reddb",
            self.store.as_ref(),
            Some(&catalog),
            declarations.as_ref(),
            Some(contracts.as_slice()),
            read_bytes_max,
        )
    }

    /// Read catalog inventory for only the requested collections. Declared
    /// model/schema and manager counters stay on the metadata path; payload
    /// observation is reserved for requested legacy collections without a
    /// persisted contract.
    pub fn try_catalog_model_snapshot_for_collections(
        &self,
        collection_names: Option<&std::collections::HashSet<String>>,
        observe_legacy_payloads: bool,
        read_bytes_max: usize,
    ) -> Result<CatalogModelSnapshot, crate::storage::StoreError> {
        let catalog = self.runtime_index_catalog();
        let contracts = self.collection_contracts();
        let declarations = self
            .physical_metadata()
            .map(|metadata| CatalogDeclarations {
                operational_indexes: self
                    .physical_indexes_from_declarations(metadata.indexes.clone()),
                declared_indexes: metadata.indexes,
                declared_graph_projections: metadata.graph_projections.clone(),
                declared_analytics_jobs: metadata.analytics_jobs.clone(),
                operational_graph_projections: metadata.graph_projections,
                operational_analytics_jobs: metadata.analytics_jobs,
            });
        crate::catalog::try_snapshot_store_inventory_with_declarations(
            "reddb",
            self.store.as_ref(),
            Some(&catalog),
            declarations.as_ref(),
            Some(contracts.as_slice()),
            collection_names,
            observe_legacy_payloads,
            read_bytes_max,
        )
    }

    pub fn catalog_consistency_report(&self) -> CatalogConsistencyReport {
        consistency_report(&self.catalog_model_snapshot())
    }

    pub fn readiness_for_query(&self) -> bool {
        let report = self.health();
        self.readiness_flags_from_health(&report).0
    }

    pub fn readiness_for_query_serverless(&self) -> bool {
        let report = self.health();
        self.readiness_flags_from_health_serverless(&report).0
    }

    pub fn readiness_for_write(&self) -> bool {
        let report = self.health();
        self.readiness_flags_from_health(&report).1
    }

    pub fn readiness_for_write_serverless(&self) -> bool {
        let report = self.health();
        self.readiness_flags_from_health_serverless(&report).1
    }

    pub fn readiness_for_repair(&self) -> bool {
        let report = self.health();
        self.readiness_flags_from_health(&report).2
    }

    pub fn readiness_for_repair_serverless(&self) -> bool {
        let report = self.health();
        self.readiness_flags_from_health_serverless(&report).2
    }

    pub(crate) fn readiness_flags_from_health(&self, report: &HealthReport) -> (bool, bool, bool) {
        let embedded_single_file = self.options.storage_profile.deploy_profile
            == crate::storage::DeployProfile::Embedded
            && self.options.storage_profile.packaging
                == crate::storage::StoragePackaging::SingleFile;
        let query_allowed = if self.options.mode == StorageMode::Persistent && !embedded_single_file
        {
            let authority = self.physical_authority_status();
            // The native registry is sampled. A database that outgrows it can
            // still recover from its complete, in-sync internal metadata record.
            let internal_ready = authority.preference == "internal_record"
                && authority.native_header_repair_policy.as_deref() == Some("in_sync");
            (internal_ready
                || authority.native_bootstrap_ready
                || authority.sidecar_loaded_from.is_some())
                && report.allows_serving_traffic()
        } else {
            report.allows_serving_traffic()
        };

        let write_allowed = !self.options.read_only && report.state != HealthState::Unhealthy;
        let repair_allowed = self.options.mode == StorageMode::Persistent
            && !self.options.read_only
            && report.state != HealthState::Unhealthy;

        (query_allowed, write_allowed, repair_allowed)
    }

    pub(crate) fn readiness_flags_from_health_serverless(
        &self,
        report: &HealthReport,
    ) -> (bool, bool, bool) {
        if self.options.mode != StorageMode::Persistent {
            let query_allowed = matches!(report.state, HealthState::Healthy);
            let write_allowed = !self.options.read_only && report.state != HealthState::Unhealthy;
            let repair_allowed = !self.options.read_only && report.state != HealthState::Unhealthy;

            return (query_allowed, write_allowed, repair_allowed);
        }

        // Readiness needs only native completeness. Full authority diagnostics
        // also reconcile physical metadata, unnecessarily waiting behind
        // checkpoint publication for each query/write/repair flag.
        let native_bootstrap_ready = self
            .native_physical_state()
            .as_ref()
            .is_some_and(Self::native_state_is_bootstrap_complete);
        let query_allowed = native_bootstrap_ready && matches!(report.state, HealthState::Healthy);
        let write_allowed = !self.options.read_only
            && native_bootstrap_ready
            && report.state != HealthState::Unhealthy;
        let repair_allowed = !self.options.read_only
            && native_bootstrap_ready
            && report.state != HealthState::Unhealthy;

        (query_allowed, write_allowed, repair_allowed)
    }
}

thread_local! {
    static QUALIFICATION_DISK_RESIDENCY: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

#[cfg(test)]
mod serverless_readiness_tests {
    use super::*;

    #[test]
    fn native_readiness_does_not_wait_for_metadata_publication() {
        let directory = tempfile::tempdir().expect("temporary database");
        let options = RedDBOptions::persistent(directory.path().join("ready.rdb"))
            .with_storage_profile(crate::StorageDeployPreset::Serverless.selection())
            .expect("serverless profile");
        let runtime = Arc::new(crate::RedDBRuntime::with_options(options).expect("runtime"));
        runtime
            .execute_query("CREATE TABLE readiness_probe (value INT)")
            .expect("collection");
        runtime.checkpoint().expect("published native state");
        let expected = runtime
            .db()
            .readiness_flags_from_health_serverless(&HealthReport::healthy());

        let store = runtime.db().store();
        let publication = store.vault_publication_lock.lock();
        let (send, receive) = std::sync::mpsc::sync_channel(1);
        let reader = Arc::clone(&runtime);
        let worker = std::thread::spawn(move || {
            let flags = reader
                .db()
                .readiness_flags_from_health_serverless(&HealthReport::healthy());
            send.send(flags).expect("readiness receiver");
        });
        let flags = receive.recv_timeout(std::time::Duration::from_secs(2));
        // Release before asserting so a regression cannot leave a blocked
        // worker behind. The old authority-diagnostic path waits on this lock.
        drop(publication);
        worker.join().expect("readiness worker");
        assert_eq!(
            flags.expect("native readiness must not wait for metadata publication"),
            expected
        );
    }
}

#[cfg(test)]
mod ephemeral_cleanup_tests {
    use super::*;

    #[test]
    fn in_memory_options_arm_ephemeral_cleanup_for_their_generated_path() {
        let options = RedDBOptions::in_memory();
        let path = options.data_path.as_ref().expect("in-memory data path");

        assert!(should_cleanup_ephemeral_data_path(&options, path));
        if let Some(parent) = path.parent() {
            let _ = std::fs::remove_dir_all(parent);
        }
    }

    #[test]
    fn persistent_options_do_not_arm_cleanup_for_matching_temp_path() {
        let path = std::env::temp_dir().join(format!(
            "reddb-ephemeral-{}-persistent-user.rdb",
            std::process::id()
        ));
        let options = RedDBOptions::persistent(&path);

        assert!(!should_cleanup_ephemeral_data_path(&options, &path));
    }
}

#[cfg(test)]
impl RedDB {
    pub(crate) fn with_disk_residency_for_qualification<T>(operation: impl FnOnce() -> T) -> T {
        struct Restore(bool);
        impl Drop for Restore {
            fn drop(&mut self) {
                QUALIFICATION_DISK_RESIDENCY.with(|enabled| enabled.set(self.0));
            }
        }
        let previous = QUALIFICATION_DISK_RESIDENCY.with(|enabled| enabled.replace(true));
        let _restore = Restore(previous);
        operation()
    }
}

#[cfg(test)]
mod qualification_scope_tests {
    use super::*;

    #[test]
    fn qualification_factory_selection_is_nested_thread_local_and_unwind_safe() {
        let options = RedDBOptions::in_memory().with_memory_budget(64 * 1024 * 1024);
        let selected = || {
            store_config_from_options(&options)
                .expect("config")
                .resident_memory_bytes_max
        };
        assert_eq!(selected(), None);
        RedDB::with_disk_residency_for_qualification(|| {
            assert!(selected().is_some());
            RedDB::with_disk_residency_for_qualification(|| assert!(selected().is_some()));
            assert!(selected().is_some());
            std::thread::scope(|threads| {
                threads.spawn(|| assert_eq!(selected(), None));
            });
        });
        assert_eq!(selected(), None);
        let result = std::panic::catch_unwind(|| {
            RedDB::with_disk_residency_for_qualification(|| panic!("qualification fixture"));
        });
        assert!(result.is_err());
        assert_eq!(selected(), None);
    }
}

#[cfg(test)]
mod b73_embedded_atomicity_tests {
    use super::*;
    use crate::api::DurabilityMode;
    use crate::storage::EmbeddedRdbArtifact;
    use reddb_types::Value;

    fn query_count(rt: &crate::RedDBRuntime, table: &str) -> i64 {
        let res = rt
            .execute_query(&format!("SELECT COUNT(*) AS n FROM {table}"))
            .expect("count query");
        match res.result.records[0].get("n") {
            Some(Value::Integer(n)) => *n,
            other => panic!("unexpected count value: {other:?}"),
        }
    }

    fn verify_baseline_rows(rt: &crate::RedDBRuntime, table: &str, baseline: i64) {
        let res = rt
            .execute_query(&format!("SELECT id, val FROM {table} ORDER BY id"))
            .expect("baseline rows query");
        assert_eq!(res.result.records.len(), baseline as usize);
        for (idx, row) in res.result.records.iter().enumerate() {
            let expected_id = (idx as i64) + 1;
            assert_eq!(row.get("id"), Some(&Value::Integer(expected_id)));
            assert_eq!(row.get("val"), Some(&Value::Integer(expected_id * 10)));
        }
    }

    fn torn_cuts(diff_start: usize, diff_end: usize) -> Vec<(&'static str, usize)> {
        let mut cuts = Vec::new();
        let mut push_in_range = |label: &'static str, cut: usize| {
            if cut > diff_start && cut < diff_end {
                cuts.push((label, cut));
            }
        };
        push_in_range("plus_1b", diff_start + 1);
        push_in_range("plus_396b", diff_start + 396);
        push_in_range("plus_512b", diff_start + 512);
        push_in_range("plus_4096b", diff_start + 4096);
        let aligned_4k = ((diff_start + 4095) / 4096) * 4096;
        push_in_range("aligned_4k", aligned_4k);
        push_in_range("aligned_4k_plus_4k", aligned_4k + 4096);
        push_in_range("midpoint", diff_start + (diff_end - diff_start) / 2);
        push_in_range("len_minus_1", diff_end - 1);
        cuts
    }

    #[test]
    fn b73_embedded_multi_statement_txn_torn_prefix_is_strictly_atomic() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("txn_atomic.rdb");
        let rt = crate::RedDBRuntime::with_options(
            RedDBOptions::persistent(&path)
                .with_bounded_disk_residency(false)
                .with_durability_mode(DurabilityMode::WalDurableGrouped),
        )
        .expect("open embedded runtime");
        rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
            .expect("disable result cache");
        rt.execute_query("CREATE TABLE items (id INT PRIMARY KEY, grp INT, val INT, payload TEXT)")
            .expect("create table");

        // Committed baseline in snapshot (25 rows) + prior acknowledged WAL txn (25 rows).
        rt.execute_query("BEGIN").expect("begin seed1");
        for id in 1..=25_i64 {
            rt.execute_query_with_params(
                "INSERT INTO items (id, grp, val, payload) VALUES ($1, $2, $3, $4)",
                &[
                    Value::Integer(id),
                    Value::Integer(id % 7),
                    Value::Integer(id * 10),
                    Value::text(format!("seed-{id:04}-payload-0123456789abcdef")),
                ],
            )
            .expect("insert seed1");
        }
        rt.execute_query("COMMIT").expect("commit seed1");
        rt.checkpoint().expect("checkpoint seed1");

        rt.execute_query("BEGIN").expect("begin seed2");
        for id in 26..=50_i64 {
            rt.execute_query_with_params(
                "INSERT INTO items (id, grp, val, payload) VALUES ($1, $2, $3, $4)",
                &[
                    Value::Integer(id),
                    Value::Integer(id % 7),
                    Value::Integer(id * 10),
                    Value::text(format!("ack-{id:04}-payload-0123456789abcdef")),
                ],
            )
            .expect("insert seed2");
        }
        rt.execute_query("COMMIT").expect("commit seed2");

        let baseline = 50_i64;
        let before_artifact = EmbeddedRdbArtifact::open(&path).expect("open before");
        let before_wal_frames = EmbeddedRdbArtifact::read_wal_payloads(&before_artifact)
            .expect("read wal before")
            .len();
        let before = std::fs::read(&path).expect("read before image");

        // Unacknowledged multi-statement transaction: 100 individual prepared INSERTs.
        rt.execute_query("BEGIN").expect("begin txn");
        for i in 1..=100_i64 {
            let id = baseline + i;
            rt.execute_query_with_params(
                "INSERT INTO items (id, grp, val, payload) VALUES ($1, $2, $3, $4)",
                &[
                    Value::Integer(id),
                    Value::Integer(id % 7),
                    Value::Integer(id * 10),
                    Value::text(format!("txn-{id:04}-payload-0123456789abcdef")),
                ],
            )
            .expect("insert txn row");
        }
        rt.execute_query("COMMIT").expect("commit txn");

        let after_artifact = EmbeddedRdbArtifact::open(&path).expect("open after");
        let after_wal_frames = EmbeddedRdbArtifact::read_wal_payloads(&after_artifact)
            .expect("read wal after")
            .len();
        let after = std::fs::read(&path).expect("read after image");
        drop(rt);

        assert_eq!(
            before.len(),
            after.len(),
            "append stayed inside preallocated WAL ring"
        );
        let diff_positions: Vec<usize> = before
            .iter()
            .zip(after.iter())
            .enumerate()
            .filter_map(|(idx, (a, b))| (a != b).then_some(idx))
            .collect();
        assert!(!diff_positions.is_empty(), "commit must write WAL bytes");
        let diff_start = *diff_positions.first().unwrap();
        let diff_end = *diff_positions.last().unwrap() + 1;
        let wal_start = after_artifact.manifest.wal_region_offset as usize;
        let wal_end = wal_start + after_artifact.manifest.wal_region_bytes as usize;
        assert!(
            diff_start >= wal_start && diff_end <= wal_end,
            "diff [{diff_start}, {diff_end}) must stay inside WAL ring [{wal_start}, {wal_end})"
        );
        assert_eq!(
            after_wal_frames,
            before_wal_frames + 1,
            "100-statement transaction must emit exactly ONE V3 WAL frame (before={before_wal_frames}, after={after_wal_frames})"
        );

        // Every torn prefix must reopen cleanly to strictly baseline + 0 rows.
        for (label, cut) in torn_cuts(diff_start, diff_end) {
            let torn_path = dir.path().join(format!("torn_{label}.rdb"));
            let mut torn = before.clone();
            torn[..cut].copy_from_slice(&after[..cut]);
            std::fs::write(&torn_path, &torn).expect("write torn image");

            let reopened = crate::RedDBRuntime::with_options(
                RedDBOptions::persistent(&torn_path).with_bounded_disk_residency(false),
            )
            .unwrap_or_else(|err| panic!("reopen torn {label} failed: {err}"));
            let recovered_count = query_count(&reopened, "items");
            assert_eq!(
                recovered_count,
                baseline,
                "torn prefix {label} (cut={cut}, delta={}) leaked {} partial rows",
                cut - diff_start,
                recovered_count - baseline
            );
            verify_baseline_rows(&reopened, "items", baseline);
        }

        // Corrupted last byte of the committed frame must also roll back completely.
        {
            let corrupt_path = dir.path().join("corrupt_tail.rdb");
            let mut corrupt = after.clone();
            corrupt[diff_end - 1] ^= 0xFF;
            std::fs::write(&corrupt_path, &corrupt).expect("write corrupt tail image");

            let reopened = crate::RedDBRuntime::with_options(
                RedDBOptions::persistent(&corrupt_path).with_bounded_disk_residency(false),
            )
            .expect("reopen corrupt tail");
            assert_eq!(query_count(&reopened, "items"), baseline);
            verify_baseline_rows(&reopened, "items", baseline);
        }

        // Intact post-commit image must recover all baseline + 100 rows.
        {
            let intact_path = dir.path().join("intact.rdb");
            std::fs::write(&intact_path, &after).expect("write intact image");
            let reopened = crate::RedDBRuntime::with_options(
                RedDBOptions::persistent(&intact_path).with_bounded_disk_residency(false),
            )
            .expect("reopen intact");
            assert_eq!(query_count(&reopened, "items"), baseline + 100);
        }
    }

    #[test]
    fn b73_embedded_strict_async_and_result_cache_modes_preserve_txn_atomicity() {
        // 1. Strict durability + result cache enabled (exercises extra_actions epoch bundling).
        {
            let dir = tempfile::tempdir().expect("tempdir");
            let path = dir.path().join("strict_cache.rdb");
            let rt = crate::RedDBRuntime::with_options(
                RedDBOptions::persistent(&path)
                    .with_bounded_disk_residency(false)
                    .with_durability_mode(DurabilityMode::Strict),
            )
            .expect("open strict runtime");
            rt.execute_query("SET CONFIG runtime.result_cache.enabled = true")
                .expect("enable result cache");
            rt.execute_query(
                "CREATE TABLE items (id INT PRIMARY KEY, grp INT, val INT, payload TEXT)",
            )
            .expect("create table");
            rt.execute_query("BEGIN").expect("begin seed");
            for id in 1..=10_i64 {
                rt.execute_query_with_params(
                    "INSERT INTO items (id, grp, val, payload) VALUES ($1, $2, $3, $4)",
                    &[
                        Value::Integer(id),
                        Value::Integer(id % 3),
                        Value::Integer(id * 10),
                        Value::text(format!("strict-seed-{id:04}")),
                    ],
                )
                .expect("seed row");
            }
            rt.execute_query("COMMIT").expect("commit seed");
            // Warm result cache so subsequent write appends a ResultCacheEpoch extra action.
            assert_eq!(query_count(&rt, "items"), 10);
            rt.checkpoint().expect("checkpoint seed");

            let before_frames = EmbeddedRdbArtifact::read_wal_payloads(
                &EmbeddedRdbArtifact::open(&path).expect("open before"),
            )
            .expect("wal before")
            .len();
            let before = std::fs::read(&path).expect("read before");

            rt.execute_query("BEGIN").expect("begin strict txn");
            for id in 11..=70_i64 {
                rt.execute_query_with_params(
                    "INSERT INTO items (id, grp, val, payload) VALUES ($1, $2, $3, $4)",
                    &[
                        Value::Integer(id),
                        Value::Integer(id % 3),
                        Value::Integer(id * 10),
                        Value::text(format!("strict-txn-{id:04}-payload-abcdef0123456789")),
                    ],
                )
                .expect("insert strict row");
            }
            rt.execute_query("COMMIT").expect("commit strict txn");

            let after_frames = EmbeddedRdbArtifact::read_wal_payloads(
                &EmbeddedRdbArtifact::open(&path).expect("open after"),
            )
            .expect("wal after")
            .len();
            let after = std::fs::read(&path).expect("read after");
            drop(rt);

            assert_eq!(
                after_frames,
                before_frames + 1,
                "strict multi-statement txn (+ epoch extra action) must emit ONE V3 frame"
            );
            let diff_positions: Vec<usize> = before
                .iter()
                .zip(after.iter())
                .enumerate()
                .filter_map(|(idx, (a, b))| (a != b).then_some(idx))
                .collect();
            let diff_start = *diff_positions.first().unwrap();
            let diff_end = *diff_positions.last().unwrap() + 1;
            for (label, cut) in torn_cuts(diff_start, diff_end) {
                let torn_path = dir.path().join(format!("strict_torn_{label}.rdb"));
                let mut torn = before.clone();
                torn[..cut].copy_from_slice(&after[..cut]);
                std::fs::write(&torn_path, &torn).expect("write torn");
                let reopened = crate::RedDBRuntime::with_options(
                    RedDBOptions::persistent(&torn_path).with_bounded_disk_residency(false),
                )
                .expect("reopen torn strict");
                assert_eq!(query_count(&reopened, "items"), 10, "strict torn {label}");
                verify_baseline_rows(&reopened, "items", 10);
            }
            let intact_path = dir.path().join("strict_intact.rdb");
            std::fs::write(&intact_path, &after).expect("write intact");
            let reopened = crate::RedDBRuntime::with_options(
                RedDBOptions::persistent(&intact_path).with_bounded_disk_residency(false),
            )
            .expect("reopen intact strict");
            assert_eq!(query_count(&reopened, "items"), 70);
        }

        // 2. Async durability mode: two multi-statement txns flushed together preserve per-txn atomicity.
        {
            let dir = tempfile::tempdir().expect("tempdir");
            let path = dir.path().join("async_atomic.rdb");
            let rt = crate::RedDBRuntime::with_options(
                RedDBOptions::persistent(&path)
                    .with_bounded_disk_residency(false)
                    .with_durability_mode(DurabilityMode::Async),
            )
            .expect("open async runtime");
            rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
                .expect("disable result cache");
            rt.execute_query("CREATE TABLE items (id INT PRIMARY KEY, val INT, payload TEXT)")
                .expect("create table");
            rt.execute_query("BEGIN").expect("begin seed");
            for id in 1..=10_i64 {
                rt.execute_query_with_params(
                    "INSERT INTO items (id, val, payload) VALUES ($1, $2, $3)",
                    &[
                        Value::Integer(id),
                        Value::Integer(id * 10),
                        Value::text(format!("async-seed-{id:04}")),
                    ],
                )
                .expect("insert seed");
            }
            rt.execute_query("COMMIT").expect("commit seed");
            rt.checkpoint().expect("checkpoint seed");

            let before = std::fs::read(&path).expect("read before async");
            for tx in 0..2_i64 {
                rt.execute_query("BEGIN").expect("begin async tx");
                for i in 1..=30_i64 {
                    let id = 10 + tx * 30 + i;
                    rt.execute_query_with_params(
                        "INSERT INTO items (id, val, payload) VALUES ($1, $2, $3)",
                        &[
                            Value::Integer(id),
                            Value::Integer(id * 10),
                            Value::text(format!("async-tx{tx}-{id:04}-payload-0123456789")),
                        ],
                    )
                    .expect("insert async row");
                }
                rt.execute_query("COMMIT").expect("commit async tx");
            }
            // Flush async buffer to WAL without checkpointing so both envelopes sit in WAL.
            rt.db()
                .store()
                .flush_embedded_async_buffer(&path)
                .expect("flush async wal");

            let after_artifact = EmbeddedRdbArtifact::open(&path).expect("open async after");
            let after_frames = EmbeddedRdbArtifact::read_wal_payloads(&after_artifact)
                .expect("read async wal")
                .len();
            // One flush is one frame. The async window may expire in between and
            // flush the first transaction on its own.
            assert!((1..=2).contains(&after_frames), "{after_frames} V3 frames");
            let after = std::fs::read(&path).expect("read after async");
            drop(rt);

            let diff_positions: Vec<usize> = before
                .iter()
                .zip(after.iter())
                .enumerate()
                .filter_map(|(idx, (a, b))| (a != b).then_some(idx))
                .collect();
            let diff_start = *diff_positions.first().unwrap();
            let diff_end = *diff_positions.last().unwrap() + 1;
            for (label, cut) in torn_cuts(diff_start, diff_end) {
                let torn_path = dir.path().join(format!("async_torn_{label}.rdb"));
                let mut torn = before.clone();
                torn[..cut].copy_from_slice(&after[..cut]);
                std::fs::write(&torn_path, &torn).expect("write async torn");
                let reopened = crate::RedDBRuntime::with_options(
                    RedDBOptions::persistent(&torn_path).with_bounded_disk_residency(false),
                )
                .expect("reopen async torn");
                let count = query_count(&reopened, "items");
                assert!(
                    count == 10 || count == 40,
                    "async torn {label} must recover strictly whole txn boundaries (10 or 40), got {count}"
                );
            }
            let intact_path = dir.path().join("async_intact.rdb");
            std::fs::write(&intact_path, &after).expect("write async intact");
            let reopened = crate::RedDBRuntime::with_options(
                RedDBOptions::persistent(&intact_path).with_bounded_disk_residency(false),
            )
            .expect("reopen async intact");
            assert_eq!(query_count(&reopened, "items"), 70);
        }
    }

    #[test]
    fn b73_embedded_multi_statement_txn_wal_ring_wraparound_is_atomic() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("wraparound.rdb");
        let rt = crate::RedDBRuntime::with_options(
            RedDBOptions::persistent(&path)
                .with_bounded_disk_residency(false)
                .with_durability_mode(DurabilityMode::WalDurableGrouped),
        )
        .expect("open runtime");
        rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
            .expect("disable result cache");
        rt.execute_query("CREATE TABLE items (id INT PRIMARY KEY, val INT, payload TEXT)")
            .expect("create table");
        rt.checkpoint().expect("initial checkpoint");

        // Advance the circular WAL append pointer until it sits within 3 KiB of the
        // end of the 64 KiB WAL ring, then checkpoint so wal_live_bytes == 0 while
        // wal_recovery_boundary stays right near the tail of the ring.
        let mut next_id = 1_i64;
        let filler_payload = "W".repeat(900);
        loop {
            let open = EmbeddedRdbArtifact::open(&path).expect("open ring probe");
            let wal_end = open.manifest.wal_region_offset + open.manifest.wal_region_bytes;
            let remaining_to_tail = wal_end - open.manifest.wal_recovery_boundary;
            if remaining_to_tail <= 3072 && remaining_to_tail >= 512 {
                break;
            }
            assert!(
                next_id < 500,
                "failed to position WAL boundary near ring end"
            );
            rt.execute_query_with_params(
                "INSERT INTO items (id, val, payload) VALUES ($1, $2, $3)",
                &[
                    Value::Integer(next_id),
                    Value::Integer(next_id * 10),
                    Value::text(filler_payload.clone()),
                ],
            )
            .expect("advance ring pointer");
            next_id += 1;
        }
        rt.checkpoint().expect("quiesce ring at tail boundary");

        let baseline = next_id - 1;
        let before_open = EmbeddedRdbArtifact::open(&path).expect("open before wrap");
        assert_eq!(before_open.manifest.wal_live_bytes, 0);
        let wal_start = before_open.manifest.wal_region_offset as usize;
        let wal_len = before_open.manifest.wal_region_bytes as usize;
        let wal_end = wal_start + wal_len;
        let tail_start = before_open.manifest.wal_recovery_boundary as usize;
        assert!(
            wal_end - tail_start <= 3072 && wal_end - tail_start >= 512,
            "expected append boundary near ring end, got remaining={}",
            wal_end - tail_start
        );
        let before = std::fs::read(&path).expect("read before wrap");

        // Commit a 100-statement transaction (~10 KiB) that MUST wrap around the ring.
        rt.execute_query("BEGIN").expect("begin wrapped txn");
        for i in 0..100_i64 {
            let id = baseline + 1 + i;
            rt.execute_query_with_params(
                "INSERT INTO items (id, val, payload) VALUES ($1, $2, $3)",
                &[
                    Value::Integer(id),
                    Value::Integer(id * 10),
                    Value::text(format!("wrap-{id:04}-payload-0123456789abcdef0123456789")),
                ],
            )
            .expect("insert wrapped row");
        }
        rt.execute_query("COMMIT").expect("commit wrapped txn");

        let after_open = EmbeddedRdbArtifact::open(&path).expect("open after wrap");
        let after_boundary = after_open.manifest.wal_recovery_boundary as usize;
        assert!(
            after_boundary < tail_start,
            "wrapped single-frame txn must wrap boundary past ring end (before={tail_start}, after={after_boundary})"
        );
        assert_eq!(
            EmbeddedRdbArtifact::read_wal_payloads(&after_open)
                .expect("read wrapped wal")
                .len(),
            1,
            "wrapped 100-statement txn must occupy exactly ONE V3 frame"
        );
        let after = std::fs::read(&path).expect("read after wrap");
        drop(rt);
        assert_eq!(before.len(), after.len());

        // Tear 1: partial tail written before wrap boundary (512 B).
        let tear_cases: Vec<(&str, Vec<u8>)> = vec![
            ("tail_512b", {
                let mut img = before.clone();
                img[tail_start..tail_start + 512]
                    .copy_from_slice(&after[tail_start..tail_start + 512]);
                img
            }),
            // Tear 2: entire tail segment written, wrapped head segment completely unwritten.
            ("tail_only_no_head", {
                let mut img = before.clone();
                img[tail_start..wal_end].copy_from_slice(&after[tail_start..wal_end]);
                img
            }),
            // Tear 3: entire tail segment + first 512 B of wrapped head written.
            ("tail_plus_head_512b", {
                let mut img = before.clone();
                img[tail_start..wal_end].copy_from_slice(&after[tail_start..wal_end]);
                let head_cut = (wal_start + 512).min(after_boundary - 1);
                img[wal_start..head_cut].copy_from_slice(&after[wal_start..head_cut]);
                img
            }),
            // Tear 4: entire tail + all of wrapped head except the very last byte.
            ("tail_plus_head_minus_1", {
                let mut img = before.clone();
                img[tail_start..wal_end].copy_from_slice(&after[tail_start..wal_end]);
                img[wal_start..after_boundary - 1]
                    .copy_from_slice(&after[wal_start..after_boundary - 1]);
                img
            }),
            // Tear 5: intact wrapped write with corrupted final byte.
            ("corrupt_wrapped_last_byte", {
                let mut img = after.clone();
                img[after_boundary - 1] ^= 0x5A;
                img
            }),
        ];

        for (label, img) in tear_cases {
            let torn_path = dir.path().join(format!("wrap_torn_{label}.rdb"));
            std::fs::write(&torn_path, &img).expect("write wrapped torn image");
            let reopened = crate::RedDBRuntime::with_options(
                RedDBOptions::persistent(&torn_path).with_bounded_disk_residency(false),
            )
            .unwrap_or_else(|err| panic!("reopen wrapped torn {label} failed: {err}"));
            assert_eq!(
                query_count(&reopened, "items"),
                baseline,
                "wrapped torn {label} must recover strictly baseline + 0 rows"
            );
            verify_baseline_rows(&reopened, "items", baseline);
        }

        // Intact wrapped image recovers baseline + 100 rows cleanly.
        let intact_path = dir.path().join("wrap_intact.rdb");
        std::fs::write(&intact_path, &after).expect("write wrapped intact");
        let reopened = crate::RedDBRuntime::with_options(
            RedDBOptions::persistent(&intact_path).with_bounded_disk_residency(false),
        )
        .expect("reopen wrapped intact");
        assert_eq!(query_count(&reopened, "items"), baseline + 100);
    }

    #[test]
    fn b73_embedded_oversized_multi_statement_txn_overflow_and_reopen() {
        for mode in [DurabilityMode::WalDurableGrouped, DurabilityMode::Strict] {
            let dir = tempfile::tempdir().expect("tempdir");
            let path = dir.path().join(format!("oversized_{mode:?}.rdb"));
            {
                let rt = crate::RedDBRuntime::with_options(
                    RedDBOptions::persistent(&path)
                        .with_bounded_disk_residency(false)
                        .with_durability_mode(mode),
                )
                .expect("open runtime");
                rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
                    .expect("disable result cache");
                rt.execute_query("CREATE TABLE blobs (id INT PRIMARY KEY, body TEXT)")
                    .expect("create table");
                rt.checkpoint().expect("checkpoint empty table");

                // Incompressible ~900 B rows * 120 statements > initial 64 KiB WAL region.
                rt.execute_query("BEGIN").expect("begin oversized txn");
                for id in 1..=120_i64 {
                    let mut state = (id as u64)
                        .wrapping_mul(6364136223846793005)
                        .wrapping_add(1);
                    let body: String = (0..900)
                        .map(|_| {
                            state = state
                                .wrapping_mul(6364136223846793005)
                                .wrapping_add(1442695040888963407);
                            char::from(b'!' + ((state >> 32) % 90) as u8)
                        })
                        .collect();
                    rt.execute_query_with_params(
                        "INSERT INTO blobs (id, body) VALUES ($1, $2)",
                        &[Value::Integer(id), Value::text(body)],
                    )
                    .expect("insert oversized row");
                }
                rt.execute_query("COMMIT").expect("commit oversized txn");

                // Follow up with a second multi-statement txn into the expanded WAL.
                rt.execute_query("BEGIN").expect("begin followup txn");
                for id in 121..=140_i64 {
                    rt.execute_query_with_params(
                        "INSERT INTO blobs (id, body) VALUES ($1, $2)",
                        &[
                            Value::Integer(id),
                            Value::text(format!("after-expand-{id}")),
                        ],
                    )
                    .expect("insert followup row");
                }
                rt.execute_query("COMMIT").expect("commit followup txn");
            }

            let open = EmbeddedRdbArtifact::open(&path).expect("open after oversized");
            assert!(
                open.manifest.wal_region_bytes > 64 * 1024,
                "oversized multi-statement txn must expand WAL region cleanly ({mode:?})"
            );
            let reopened = crate::RedDBRuntime::with_options(
                RedDBOptions::persistent(&path).with_bounded_disk_residency(false),
            )
            .expect("reopen after oversized");
            assert_eq!(query_count(&reopened, "blobs"), 140, "{mode:?}");
        }
    }

    #[test]
    fn b73_embedded_legacy_single_frame_wal_replays_alongside_tx_batch_envelope() {
        use crate::storage::{EntityId, UnifiedEntity};
        use reddb_engine::storage::store_wal::StoreWalAction;

        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("legacy_compat.rdb");
        let format_version = {
            let rt = crate::RedDBRuntime::with_options(
                RedDBOptions::persistent(&path).with_bounded_disk_residency(false),
            )
            .expect("open runtime");
            rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
                .expect("disable result cache");
            rt.execute_query("CREATE TABLE items (id INT PRIMARY KEY, val INT)")
                .expect("create table");
            rt.execute_query("INSERT INTO items (id, val) VALUES (1, 10)")
                .expect("seed row");
            rt.checkpoint().expect("checkpoint seed");
            rt.db().store().format_version()
        };

        // Append two legacy raw single-action V3 WAL frames directly (first byte == 0x01).
        let legacy_1 = {
            let mut e = UnifiedEntity::table_row(
                EntityId::new(1001),
                "items",
                1001,
                vec![Value::Integer(2), Value::Integer(20)],
            );
            e.ensure_table_logical_id();
            StoreWalAction::upsert_entity("items", &e, None, format_version).encode()
        };
        let legacy_2 = {
            let mut e = UnifiedEntity::table_row(
                EntityId::new(1002),
                "items",
                1002,
                vec![Value::Integer(3), Value::Integer(30)],
            );
            e.ensure_table_logical_id();
            StoreWalAction::upsert_entity("items", &e, None, format_version).encode()
        };
        assert!(!reddb_file::is_store_wal_tx_batch_envelope(&legacy_1));
        assert!(!reddb_file::is_store_wal_tx_batch_envelope(&legacy_2));
        // One append each: payloads of the same append would share a frame.
        for legacy in [legacy_1, legacy_2] {
            EmbeddedRdbArtifact::append_wal_payloads(&path, &[legacy])
                .expect("append legacy v3 frame");
        }

        // Reopen, verify legacy frames replayed, then commit a new RDBETXB1 batch txn.
        {
            let rt = crate::RedDBRuntime::with_options(
                RedDBOptions::persistent(&path).with_bounded_disk_residency(false),
            )
            .expect("reopen with legacy frames");
            assert_eq!(query_count(&rt, "items"), 3);
            rt.execute_query("BEGIN").expect("begin mixed txn");
            rt.execute_query("INSERT INTO items (id, val) VALUES (4, 40)")
                .expect("insert 4");
            rt.execute_query("INSERT INTO items (id, val) VALUES (5, 50)")
                .expect("insert 5");
            rt.execute_query("COMMIT").expect("commit mixed txn");
        }

        // Verify all 5 rows (snapshot + legacy single frames + new RDBETXB1 batch) survive reopen.
        let rt = crate::RedDBRuntime::with_options(
            RedDBOptions::persistent(&path).with_bounded_disk_residency(false),
        )
        .expect("final reopen");
        assert_eq!(query_count(&rt, "items"), 5);
        verify_baseline_rows(&rt, "items", 5);
    }

    #[test]
    fn b72b_embedded_200_multi_row_txns_amortize_wal_growth_and_preserve_b73_atomicity() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("b72b_200tx.rdb");
        let rt = crate::RedDBRuntime::with_options(
            RedDBOptions::persistent(&path)
                .with_bounded_disk_residency(false)
                .with_durability_mode(DurabilityMode::WalDurableGrouped),
        )
        .expect("open runtime");
        rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
            .expect("disable result cache");
        rt.execute_query("CREATE TABLE accounts (id INT PRIMARY KEY, grp INT, val INT, body TEXT)")
            .expect("create table");

        // Seed 6,000 baseline rows in one bulk-style seed + checkpoint to model
        // an existing embedded table with a compact ZSTD-compressed snapshot.
        let mut seed_sql = String::from("INSERT INTO accounts (id, grp, val, body) VALUES ");
        for id in 1..=6_000_i64 {
            if id > 1 {
                seed_sql.push(',');
            }
            use std::fmt::Write;
            let _ = write!(
                seed_sql,
                "({id},{},{},'seed-{id:05}-0123456789abcdef0123456789abcdef')",
                id % 64,
                id * 3
            );
        }
        rt.execute_query(&seed_sql).expect("seed 6000 rows");
        rt.checkpoint().expect("checkpoint baseline");

        let overflows_before = rt.db().store().embedded_wal_overflow_checkpoint_count();
        // Run 200 explicit multi-statement transactions (100 single-row INSERTs each = 20,000 rows).
        for batch in 0..200_i64 {
            rt.execute_query("BEGIN").expect("begin batch");
            for slot in 0..100_i64 {
                let id = 6_001 + batch * 100 + slot;
                rt.execute_query_with_params(
                    "INSERT INTO accounts (id, grp, val, body) VALUES ($1, $2, $3, $4)",
                    &[
                        Value::Integer(id),
                        Value::Integer(id % 64),
                        Value::Integer(id * 3),
                        Value::text(format!(
                            "batch-{batch:03}-slot-{slot:02}-payload-{id:06}-abcdef0123456789"
                        )),
                    ],
                )
                .expect("insert row");
            }
            rt.execute_query("COMMIT").expect("commit batch");
        }
        let overflows = rt
            .db()
            .store()
            .embedded_wal_overflow_checkpoint_count()
            .saturating_sub(overflows_before);
        let open_after_200 = EmbeddedRdbArtifact::open(&path).expect("open after 200 txns");
        assert!(
            overflows <= 3,
            "200 x 100-row embedded transactions must amortize to <= 3 overflow checkpoints (got {overflows}, wal_region_bytes={})",
            open_after_200.manifest.wal_region_bytes
        );
        assert!(
            open_after_200.manifest.wal_region_bytes >= 2 * 1024 * 1024
                && open_after_200.manifest.wal_region_bytes <= 8 * 1024 * 1024,
            "dynamic embedded WAL region must grow within [2 MiB, 8 MiB] (got {})",
            open_after_200.manifest.wal_region_bytes
        );

        // Verify B-73 atomicity stays 100% intact on the dynamically expanded WAL ring.
        let before = std::fs::read(&path).expect("read before 201st txn");
        rt.execute_query("BEGIN").expect("begin 201st txn");
        for slot in 0..100_i64 {
            let id = 26_001 + slot;
            rt.execute_query_with_params(
                "INSERT INTO accounts (id, grp, val, body) VALUES ($1, $2, $3, $4)",
                &[
                    Value::Integer(id),
                    Value::Integer(id % 64),
                    Value::Integer(id * 3),
                    Value::text(format!("final-atomic-check-{id:06}-abcdef0123456789")),
                ],
            )
            .expect("insert 201st row");
        }
        rt.execute_query("COMMIT").expect("commit 201st txn");
        let after = std::fs::read(&path).expect("read after 201st txn");
        drop(rt);

        assert_eq!(before.len(), after.len());
        let diff_positions: Vec<usize> = before
            .iter()
            .zip(after.iter())
            .enumerate()
            .filter_map(|(idx, (a, b))| (a != b).then_some(idx))
            .collect();
        let diff_start = *diff_positions.first().unwrap();
        let diff_end = *diff_positions.last().unwrap() + 1;
        for (label, cut) in [
            ("plus_512b", diff_start + 512),
            ("plus_4096b", diff_start + 4096),
            ("midpoint", diff_start + (diff_end - diff_start) / 2),
            ("len_minus_1", diff_end - 1),
        ] {
            if cut <= diff_start || cut >= diff_end {
                continue;
            }
            let torn_path = dir.path().join(format!("b72b_torn_{label}.rdb"));
            let mut torn = before.clone();
            torn[..cut].copy_from_slice(&after[..cut]);
            std::fs::write(&torn_path, &torn).expect("write torn");
            let reopened = crate::RedDBRuntime::with_options(
                RedDBOptions::persistent(&torn_path).with_bounded_disk_residency(false),
            )
            .expect("reopen torn");
            assert_eq!(
                query_count(&reopened, "accounts"),
                26_000,
                "expanded WAL torn {label} must recover strictly 26,000 + 0 rows"
            );
        }
        let intact_path = dir.path().join("b72b_intact.rdb");
        std::fs::write(&intact_path, &after).expect("write intact");
        let reopened = crate::RedDBRuntime::with_options(
            RedDBOptions::persistent(&intact_path).with_bounded_disk_residency(false),
        )
        .expect("reopen intact");
        assert_eq!(query_count(&reopened, "accounts"), 26_100);
    }

    #[test]
    fn b72b_embedded_strict_mode_multi_row_burst_amortizes_wal_growth() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("b72b_strict.rdb");
        let rt = crate::RedDBRuntime::with_options(
            RedDBOptions::persistent(&path)
                .with_bounded_disk_residency(false)
                .with_durability_mode(DurabilityMode::Strict),
        )
        .expect("open strict runtime");
        rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
            .expect("disable result cache");
        rt.execute_query("CREATE TABLE items (id INT PRIMARY KEY, body TEXT)")
            .expect("create table");
        rt.checkpoint().expect("checkpoint empty");

        let overflows_before = rt.db().store().embedded_wal_overflow_checkpoint_count();
        for batch in 0..40_i64 {
            rt.execute_query("BEGIN").expect("begin strict batch");
            for slot in 0..100_i64 {
                let id = 1 + batch * 100 + slot;
                rt.execute_query_with_params(
                    "INSERT INTO items (id, body) VALUES ($1, $2)",
                    &[
                        Value::Integer(id),
                        Value::text(format!(
                            "strict-batch-{batch:03}-slot-{slot:02}-payload-{id:05}-0123456789abcdef"
                        )),
                    ],
                )
                .expect("insert strict row");
            }
            rt.execute_query("COMMIT").expect("commit strict batch");
        }
        let overflows = rt
            .db()
            .store()
            .embedded_wal_overflow_checkpoint_count()
            .saturating_sub(overflows_before);
        drop(rt);

        assert!(
            overflows <= 2,
            "40 x 100-row Strict embedded batches must amortize to <= 2 overflow checkpoints (got {overflows})"
        );
        let reopened = crate::RedDBRuntime::with_options(
            RedDBOptions::persistent(&path).with_bounded_disk_residency(false),
        )
        .expect("reopen strict");
        assert_eq!(query_count(&reopened, "items"), 4_000);
    }

    #[test]
    fn b88d_fresh_embedded_single_file_opens_v14_inserts_ts_fields_and_survives_abrupt_reopen() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("b88d_embedded.rdb");
        let options = RedDBOptions::embedded_single_file(&path).expect("embedded options");

        {
            let rt = crate::RedDBRuntime::with_options(options.clone()).expect("open fresh");
            assert_eq!(
                rt.db().store().format_version(),
                reddb_file::STORE_VERSION_CURRENT,
                "brand-new embedded single-file database must open at STORE_VERSION_CURRENT before any checkpoint"
            );
            rt.execute_query("CREATE TIMESERIES ticks")
                .expect("create timeseries");
            rt.execute_query(
                "INSERT INTO ticks (metric, value, timestamp, region, units) VALUES ('cpu', 1.0, 1700000000000000000, 'a', 40)",
            )
            .expect("insert extra timeseries fields before any checkpoint");

            let live = rt
                .execute_query("SELECT metric, value, region, units FROM ticks")
                .expect("select live");
            assert_eq!(live.result.records.len(), 1);
            assert_eq!(
                live.result.records[0].get("region"),
                Some(&Value::text("a"))
            );
            assert_eq!(
                live.result.records[0].get("units"),
                Some(&Value::Integer(40))
            );

            // Simulate an abrupt process exit before any checkpoint or drop snapshot
            // rewrite so reopen MUST replay the embedded WAL directly on top of the
            // initialized empty V14 snapshot.
            let before_drop = EmbeddedRdbArtifact::open(&path).expect("open artifact before drop");
            assert!(
                before_drop.manifest.snapshot_bytes > 0,
                "initial empty V14 snapshot must already be persisted on open"
            );
            assert!(
                before_drop.manifest.wal_live_bytes > 0,
                "inserted timeseries row must be present in embedded WAL before drop"
            );
            rt.db().mark_embedded_snapshot_clean_for_close();
        }

        let reopened = crate::RedDBRuntime::with_options(options).expect("abrupt reopen");
        assert_eq!(
            reopened.db().store().format_version(),
            reddb_file::STORE_VERSION_CURRENT
        );
        let rows = reopened
            .execute_query("SELECT metric, value, region, units FROM ticks")
            .expect("select after abrupt reopen");
        assert_eq!(rows.result.records.len(), 1);
        assert_eq!(
            rows.result.records[0].get("metric"),
            Some(&Value::text("cpu"))
        );
        assert_eq!(
            rows.result.records[0].get("region"),
            Some(&Value::text("a"))
        );
        assert_eq!(
            rows.result.records[0].get("units"),
            Some(&Value::Integer(40))
        );
    }

    #[test]
    fn b88d_fresh_persistent_non_paged_primary_opens_v14_and_inserts_ts_fields() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("b88d_primary.rdb");
        let options = RedDBOptions::persistent(&path)
            .with_memory_budget(1 << 30)
            .with_bounded_disk_residency(false)
            .with_replication(crate::replication::ReplicationConfig::primary());

        let rt = crate::RedDBRuntime::with_options(options.clone()).expect("open primary");
        assert_eq!(
            rt.db().store().format_version(),
            reddb_file::STORE_VERSION_CURRENT
        );
        rt.execute_query("CREATE TIMESERIES ticks")
            .expect("create timeseries");
        rt.execute_query(
            "INSERT INTO ticks (metric, value, timestamp, region, units) VALUES ('mem', 2.5, 1700000000000000001, 'eu', 80)",
        )
        .expect("insert extra fields on fresh non-paged primary");

        rt.db().mark_embedded_snapshot_clean_for_close();
        drop(rt);

        let reopened = crate::RedDBRuntime::with_options(options).expect("reopen primary");
        assert_eq!(
            reopened.db().store().format_version(),
            reddb_file::STORE_VERSION_CURRENT
        );
        let rows = reopened
            .execute_query("SELECT region, units FROM ticks")
            .expect("select after reopen");
        assert_eq!(rows.result.records.len(), 1);
        assert_eq!(
            rows.result.records[0].get("region"),
            Some(&Value::text("eu"))
        );
        assert_eq!(
            rows.result.records[0].get("units"),
            Some(&Value::Integer(80))
        );
    }

    #[test]
    fn b88d_snapshotless_embedded_with_live_wal_is_not_blindly_promoted() {
        use crate::storage::{EntityId, UnifiedEntity};
        use reddb_engine::storage::store_wal::StoreWalAction;

        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("b88d_legacy_wal_only.rdb");

        // Construct a snapshotless embedded container (`snapshot_bytes == 0`) with
        // a pre-existing legacy V11 WAL frame (`wal_live_bytes > 0`).
        EmbeddedRdbArtifact::create_with_snapshot(&path, &[]).expect("create snapshotless");
        let legacy_row = UnifiedEntity::table_row(
            EntityId::new(1),
            "legacy_items",
            1,
            vec![Value::Integer(42)],
        );
        let legacy_frame = StoreWalAction::upsert_entity(
            "legacy_items",
            &legacy_row,
            None,
            reddb_file::STORE_VERSION_V11,
        )
        .encode();
        let seeded = EmbeddedRdbArtifact::append_wal_payloads(&path, &[legacy_frame])
            .expect("append legacy wal");
        assert_eq!(seeded.manifest.snapshot_bytes, 0);
        assert!(seeded.manifest.wal_live_bytes > 0);

        let options = RedDBOptions::embedded_single_file(&path).expect("embedded options");
        let db = RedDB::open_with_options(&options).expect("open snapshotless with live wal");
        assert_eq!(
            db.store().format_version(),
            reddb_file::STORE_VERSION_V11,
            "snapshotless container with existing live WAL bytes must NOT be blindly promoted to V14"
        );
        assert!(
            db.store().get("legacy_items", EntityId::new(1)).is_some(),
            "legacy V11 WAL payload must replay intact"
        );
        db.mark_embedded_snapshot_clean_for_close();
    }

    #[test]
    fn b88d_in_memory_opens_v14_and_accepts_timeseries_extra_fields() {
        let rt = crate::RedDBRuntime::with_options(RedDBOptions::memory_only())
            .expect("open memory_only");
        assert_eq!(
            rt.db().store().format_version(),
            reddb_file::STORE_VERSION_CURRENT
        );
        rt.execute_query("CREATE TIMESERIES ticks")
            .expect("create timeseries");
        rt.execute_query(
            "INSERT INTO ticks (metric, value, timestamp, region, units) VALUES ('io', 3.0, 1700000000000000002, 'us', 12)",
        )
        .expect("insert extra fields in memory_only");
        let rows = rt
            .execute_query("SELECT region, units FROM ticks")
            .expect("select in memory_only");
        assert_eq!(rows.result.records.len(), 1);
        assert_eq!(
            rows.result.records[0].get("region"),
            Some(&Value::text("us"))
        );
        assert_eq!(
            rows.result.records[0].get("units"),
            Some(&Value::Integer(12))
        );
    }
}
