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

fn write_optional_snapshot_sidecar(
    json: &crate::json::Value,
    field: &str,
    path: &std::path::Path,
) -> Result<(), Box<dyn std::error::Error>> {
    let Some(value_hex) = json.get(field).and_then(crate::json::Value::as_str) else {
        return Ok(());
    };
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    std::fs::write(path, hex::decode(value_hex)?)?;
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
    let arena = shares.share_bytes(crate::storage::memory_pools::MemoryPool::SegmentArena);
    if options.bounded_disk_residency
        || (cfg!(test) && QUALIFICATION_DISK_RESIDENCY.with(|enabled| enabled.get()))
    {
        config.resident_memory_bytes_max = Some(arena);
    } else if options.automatic_disk_residency && options.supports_disk_residency() {
        config.automatic_resident_bytes = Some(arena);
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
    ) -> Result<Option<String>, crate::storage::backend::BackendError> {
        let Some(backend) = &options.remote_backend else {
            return Ok(options.remote_key.clone());
        };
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
        let mut request = request_auth.request(crate::grpc::proto::Empty {});
        request.metadata_mut().insert(
            "x-reddb-replica-id",
            replica_id.parse().map_err(|_| "invalid replica identity")?,
        );
        let payload = runtime.block_on(async move {
            use crate::grpc::proto::red_db_client::RedDbClient;
            let max_message_bytes = crate::transport::grpc_max_message_bytes();
            let mut client = RedDbClient::connect(endpoint)
                .await?
                .max_decoding_message_size(max_message_bytes)
                .max_encoding_message_size(max_message_bytes);
            let response = client.replication_snapshot(request).await?;
            Ok::<String, Box<dyn std::error::Error>>(response.into_inner().payload)
        })?;

        let json = crate::json::from_str::<crate::json::Value>(&payload)?;
        let Some(snapshot_hex) = json
            .get("snapshot_hex")
            .and_then(crate::json::Value::as_str)
        else {
            return Ok(None);
        };
        let snapshot_lsn = json
            .get("snapshot_lsn")
            .and_then(crate::json::Value::as_u64)
            .ok_or("replication snapshot omitted its WAL position")?;

        let bytes = hex::decode(snapshot_hex)?;
        if let Some(parent) = local_path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        // Publish the image last. Its presence tells the next boot it can skip bootstrap.
        let mut image = tempfile::NamedTempFile::new_in(
            local_path
                .parent()
                .filter(|p| !p.as_os_str().is_empty())
                .unwrap_or(Path::new(".")),
        )?;
        std::io::Write::write_all(image.as_file_mut(), &bytes)?;
        image.as_file().sync_all()?;

        let metadata_binary_path =
            crate::physical::PhysicalMetadataFile::metadata_binary_path_for(local_path);
        write_optional_snapshot_sidecar(&json, "metadata_binary_hex", &metadata_binary_path)?;

        let metadata_json_path =
            crate::physical::PhysicalMetadataFile::metadata_path_for(local_path);
        write_optional_snapshot_sidecar(&json, "metadata_json_hex", &metadata_json_path)?;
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
                    );
                    match recovery.restore_to(target_time_ms, &local_path) {
                        Ok(report) => {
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
                    let remote_key = Self::resolve_remote_bootstrap_key(options)
                        .map_err(|e| format!("remote bootstrap key resolution failed: {e}"))?;
                    if let Some(key) = remote_key {
                        // Download from remote to local cache
                        match backend.download(&key, &local_path) {
                            Ok(true) => { /* downloaded successfully */ }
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
            let store = if options.read_only {
                UnifiedStore::open_read_only_with_config(&path_buf, store_config.clone())?
            } else {
                if options.create_if_missing && !path_buf.try_exists()? {
                    if let Some(parent) = path_buf.parent() {
                        std::fs::create_dir_all(parent)?;
                    }
                }
                UnifiedStore::open_with_config(&path_buf, store_config.clone())?
            };
            Some((store, Some(path_buf.clone()), true))
        } else if embedded_single_file_selected(options) {
            if path_buf.exists() {
                let validation_started = std::time::Instant::now();
                match crate::storage::EmbeddedRdbArtifact::try_open_with_snapshot(&path_buf) {
                    Ok((artifact, snapshot)) => {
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
                        let store = match snapshot {
                            Some(snapshot) => UnifiedStore::load_from_bytes_with_config(
                                &snapshot,
                                embedded_store_config.clone(),
                            )?,
                            None => UnifiedStore::with_config(embedded_store_config.clone()),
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
                crate::storage::EmbeddedRdbArtifact::create(&path_buf).map_err(|err| {
                    format!("create embedded rdb artifact {}: {err}", path_buf.display())
                })?;
                Some((
                    UnifiedStore::with_config(embedded_store_config),
                    Some(path_buf.clone()),
                    false,
                ))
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
            // Only a new, empty primary can select its codec here. Persist it
            // before issuing any CDC record or handing out a bootstrap image.
            if options.storage_profile.deploy_profile
                == crate::storage::DeployProfile::PrimaryReplica
                && matches!(options.replication.role, ReplicationRole::Primary)
                && store.list_collections().is_empty()
            {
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
            store.require_normalized_red_config_keys()?;
        } else {
            let normalized_config_keys = store.normalize_red_config_keys()?;
            if normalized_config_keys > 0 {
                tracing::warn!(
                    migrated = normalized_config_keys,
                    "normalized legacy red.config keys before database initialization"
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
        self.flush_local_only()?;
        self.upload_to_remote_backend()?;
        Ok(())
    }

    /// Local fsync without touching the remote backend. Used by
    /// shutdown / checkpoint paths where the runtime decides whether
    /// the remote upload is allowed (lease, dry-run, read-only).
    pub fn flush_local_only(&self) -> Result<(), Box<dyn std::error::Error>> {
        if self.options.read_only {
            return Ok(());
        }
        let _publication = self.store.vault_publication_lock.lock();
        self.flush_local_data(false, None, Default::default(), None)?;
        self.finish_local_flush()
    }

    /// The caller owns publication through the first durable data cut. It
    /// retires its runtime overlays and releases publication in finish_cut.
    pub(crate) fn flush_local_after_runtime_snapshots(
        &self,
        prepared: Option<&crate::storage::unified::store::PreparedPrimary>,
        deferral: crate::storage::unified::store::ReaderDeferral,
        repack_collection: Option<&str>,
        finish_cut: impl FnOnce(),
    ) -> Result<(), Box<dyn std::error::Error>> {
        if !self.paged_mode || self.options.read_only {
            self.flush_local_only()?;
            finish_cut();
            return Ok(());
        }
        self.flush_local_data(true, prepared, deferral, repack_collection)?;
        finish_cut();
        self.finish_local_flush()
    }

    fn flush_local_data(
        &self,
        runtime_snapshots_durable: bool,
        prepared: Option<&crate::storage::unified::store::PreparedPrimary>,
        deferral: crate::storage::unified::store::ReaderDeferral,
        repack_collection: Option<&str>,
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
                self.store.persist_checkpoint(
                    runtime_snapshots_durable,
                    prepared,
                    deferral,
                    repack_collection,
                    &row_blocks,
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
                let mut cross_refs = 0;
                manager.for_each_entity(|entity| {
                    cross_refs += entity.cross_refs().len();
                    true
                });
                stats_by_collection.insert(
                    name,
                    CollectionStats {
                        entities: manager_stats.total_entities,
                        cross_refs,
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
    pub fn catalog_model_snapshot(&self) -> CatalogModelSnapshot {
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
        snapshot_store_with_declarations(
            "reddb",
            self.store.as_ref(),
            Some(&catalog),
            declarations.as_ref(),
            Some(contracts.as_slice()),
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
