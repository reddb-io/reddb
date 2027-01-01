use super::*;
use crate::api::DurabilityMode;
use crate::storage::unified::store::{trace_startup_phase, RecoveryTimings};
use crate::utils::now_unix_millis;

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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SniffedStoreFormat {
    Missing,
    BinaryDump,
    EmbeddedArtifact,
    NativeOrOther,
}

fn sniff_store_format(path: &Path) -> Result<SniffedStoreFormat, std::io::Error> {
    use std::io::{Seek, SeekFrom};
    let mut file = match File::open(path) {
        Ok(file) => file,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            return Ok(SniffedStoreFormat::Missing);
        }
        Err(err) => return Err(err),
    };
    let mut header = [0u8; 8];
    let read = file.read(&mut header)?;
    if read >= 4 && reddb_file::native_store_magic_matches(&header[..4]) {
        return Ok(SniffedStoreFormat::BinaryDump);
    }
    if read == 8 && &header == b"RDBSBLK1" {
        return Ok(SniffedStoreFormat::EmbeddedArtifact);
    }
    if read >= 4 && header[..4] == reddb_file::PAGE_FILE_MAGIC {
        return Ok(SniffedStoreFormat::NativeOrOther);
    }
    if file
        .seek(SeekFrom::Start(
            reddb_file::EMBEDDED_RDB_SUPERBLOCK_1_OFFSET,
        ))
        .is_ok()
    {
        let mut slot1 = [0u8; 8];
        if file.read(&mut slot1)? == 8 && &slot1 == b"RDBSBLK1" {
            return Ok(SniffedStoreFormat::EmbeddedArtifact);
        }
    }
    Ok(SniffedStoreFormat::NativeOrOther)
}

type BootTuning = (
    crate::storage::memory_budget::MemoryBudget,
    crate::utils::AutoTuningPlan,
);

fn resolve_boot_tuning_plan(
    options: &RedDBOptions,
    precomputed: Option<BootTuning>,
) -> Result<BootTuning, crate::storage::InvalidMemoryBudget> {
    if let Some(tuning) = precomputed {
        return Ok(tuning);
    }
    let profile = options.storage_profile.deploy_profile;
    let budget =
        crate::storage::memory_budget::resolve_for_boot(profile, options.memory_budget_bytes)?;
    let envelope = crate::utils::HardwareEnvelope::detect(budget, None, false);
    Ok((budget, envelope.derive_tuning_plan(profile)))
}

#[cfg(test)]
fn store_config_from_options(
    options: &RedDBOptions,
) -> Result<UnifiedStoreConfig, crate::storage::InvalidMemoryBudget> {
    let (budget, plan) = resolve_boot_tuning_plan(options, None)?;
    Ok(store_config_from_options_with_plan(options, budget, &plan))
}

fn store_config_from_options_with_plan(
    options: &RedDBOptions,
    budget: crate::storage::memory_budget::MemoryBudget,
    plan: &crate::utils::AutoTuningPlan,
) -> UnifiedStoreConfig {
    let profile = options.storage_profile.deploy_profile;
    let disable_autotune = crate::utils::hardware_envelope::autotuned_page_cache_budget_disabled();
    let shares = crate::utils::hardware_envelope::resolve_boot_memory_shares_with_flag(
        budget,
        profile,
        disable_autotune,
    );
    let page_cache_slots = crate::utils::hardware_envelope::resolve_page_cache_construction_slots(
        budget,
        profile,
        plan,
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
    if options.replication.role != crate::replication::ReplicationRole::Standalone {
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
    config.with_group_commit(group_commit)
}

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
    crate::bail_if!(
        read_only,
        format!(
            "replica rebootstrap is ready but database opened read-only: {}",
            marker.display()
        )
        .into()
    );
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
    timings: &mut RecoveryTimings,
) -> Result<Option<UnifiedStore>, Box<dyn std::error::Error>> {
    use crate::storage::EmbeddedRdbArtifact;
    if EmbeddedRdbArtifact::try_open(path).is_err() {
        return Ok(None);
    }
    let _writer = reddb_file::EmbeddedRdbWriterLock::acquire(path)?;
    let restore_start = now_unix_millis();
    let (artifact, snapshot) = EmbeddedRdbArtifact::try_open_with_snapshot(path)?;
    EmbeddedRdbArtifact::check_recovered_wal(&artifact)?;
    let source = match snapshot {
        Some(snapshot) => UnifiedStore::load_from_bytes_with_config(&snapshot, config.clone())?,
        None => UnifiedStore::with_config(config.clone()),
    };
    let replay_start = now_unix_millis();
    timings.restore_ms = Some(restore_start..replay_start);
    for payload in EmbeddedRdbArtifact::read_wal_payloads(&artifact)? {
        source.apply_encoded_store_wal_action(&payload)?;
    }
    timings.wal_replay_ms = Some(replay_start..now_unix_millis());
    source.normalize_red_config_keys()?;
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
        crate::bail_if!(
            !(reddb_file::STORE_VERSION_V11..=reddb_file::STORE_VERSION_CURRENT).contains(&codec),
            "unsupported basebackup codec".into()
        );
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
        let contracts = crate::physical::deserialize_collection_contracts(&aux)?;
        let staged = RedDB::finish_open(
            &RedDBOptions::persistent(path),
            store,
            Some(image.clone()),
            true,
            None,
            None,
            None,
            true,
            true,
            false,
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
    #[cfg(all(feature = "server", not(target_family = "wasm")))]
    fn bootstrap_replica_snapshot(
        primary_addr: &str,
        local_path: &Path,
        replica_id: &str,
        request_auth: &crate::replication::request_auth::ReplicaRequestAuth,
    ) -> Result<Option<u64>, Box<dyn std::error::Error>> {
        let endpoint = reddb_wire::grpc_endpoint(primary_addr)
            .map_err(|message| format!("address of the primary: {message}"))?;
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        let folder = local_path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        std::fs::create_dir_all(folder)?;
        let prefix = format!(
            "{}.first-copy-",
            local_path.file_name().unwrap_or_default().to_string_lossy()
        );
        for entry in std::fs::read_dir(folder)?.flatten() {
            if entry.file_name().to_string_lossy().starts_with(&prefix) {
                let _ = std::fs::remove_file(entry.path());
            }
        }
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
    pub fn new() -> Self {
        Self::open_with_options(&RedDBOptions::temporary()).expect("failed to open ephemeral RedDB")
    }
    pub fn open(path: impl AsRef<Path>) -> Result<Self, Box<dyn std::error::Error>> {
        Self::open_with_options(&RedDBOptions::persistent(path.as_ref()))
    }
    pub fn open_with_options(options: &RedDBOptions) -> Result<Self, Box<dyn std::error::Error>> {
        Self::open_with_timings(options, &mut RecoveryTimings::default())
    }
    pub(crate) fn open_with_timings(
        options: &RedDBOptions,
        timings: &mut RecoveryTimings,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        Self::open_with_timings_and_plan(options, timings, None)
    }
    pub(crate) fn open_with_timings_and_plan(
        options: &RedDBOptions,
        timings: &mut RecoveryTimings,
        precomputed_plan: Option<BootTuning>,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        Self::open_with_timings_plan_and_defer(options, timings, precomputed_plan, false)
            .map(|(db, _)| db)
    }
    pub(crate) fn open_with_timings_plan_and_defer(
        options: &RedDBOptions,
        timings: &mut RecoveryTimings,
        precomputed_plan: Option<BootTuning>,
        defer_fresh_bootstrap: bool,
    ) -> Result<(Self, bool), Box<dyn std::error::Error>> {
        if options.mode == StorageMode::InMemory {
            crate::bail_if!(
                options.data_path.is_some()
                    || options.read_only
                    || options.bounded_disk_residency
                    || options.replication.role != ReplicationRole::Standalone
                    || options.remote_backend.is_some()
                    || options.remote_backend_atomic.is_some(),
                "memory-only databases require writable, standalone, pathless options".into()
            );
            let (budget, plan) = resolve_boot_tuning_plan(options, precomputed_plan)?;
            let store = UnifiedStore::with_config(store_config_from_options_with_plan(
                options, budget, &plan,
            ));
            store.set_format_version(reddb_file::STORE_VERSION_CURRENT);
            return Self::finish_open(
                options,
                store,
                None,
                false,
                None,
                None,
                Some(&plan),
                false,
                false,
                false,
            )
            .map(|db| (db, false));
        }
        crate::bail_if!(
            options.read_only
                && !options
                    .resolved_path(reddb_file::default_database_path())
                    .exists(),
            "read-only database path does not exist".into()
        );
        crate::bail_if!(
            options.bounded_disk_residency && !options.supports_disk_residency(),
            "bounded disk residency requires standalone single-file local storage".into()
        );
        let _read_only_open_lock = if options.read_only {
            let file = File::open(options.resolved_path(reddb_file::default_database_path()))?;
            file.try_lock_shared().map_err(std::io::Error::from)?;
            Some(file)
        } else {
            None
        };
        options.apply_tier_defaults();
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
        #[allow(unused_mut)]
        let mut replica_bootstrap = None;
        #[cfg(all(feature = "server", not(target_family = "wasm")))]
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
                let started = std::time::Instant::now();
                let snapshot = Self::bootstrap_replica_snapshot(
                    primary_addr,
                    &local_path,
                    &replica_id,
                    &request_auth,
                );
                trace_startup_phase(&local_path, "replica_snapshot_bootstrap", started);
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
        #[cfg(any(not(feature = "server"), target_family = "wasm"))]
        if matches!(options.replication.role, ReplicationRole::Replica { .. })
            && options.replica_loop_enabled
            && !options
                .resolved_path(reddb_file::default_database_path())
                .exists()
        {
            return Err("replica bootstrap requires a server transport".into());
        }
        let mut bootstrap_writer_lock = None;
        if let Some(backend) = &options.remote_backend {
            let local_path = options.resolved_path(reddb_file::default_database_path());
            if let Some(snapshot_key) = &options.remote_bootstrap_key {
                crate::bail_if!(
                    options.read_only,
                    "serverless snapshot hydration requires a writable local cache".into()
                );
                if embedded_single_file_selected(options) {
                    bootstrap_writer_lock =
                        Some(reddb_file::EmbeddedRdbWriterLock::acquire(&local_path)?);
                }
                if let Some(parent) = local_path.parent() {
                    std::fs::create_dir_all(parent)?;
                }
                let snapshot = reddb_file::ServerlessWriterLeaseTempFile::new("snapshot-hydration");
                let started = std::time::Instant::now();
                match backend.download(snapshot_key, snapshot.path()) {
                    Ok(true) => {
                        if bootstrap_writer_lock.is_some() {
                            std::fs::copy(snapshot.path(), &local_path)?;
                        } else {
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
                trace_startup_phase(&local_path, "remote_snapshot_hydration", started);
            } else if !local_path.exists() {
                if let Some(parent) = local_path.parent() {
                    if !parent.exists() {
                        std::fs::create_dir_all(parent)?;
                    }
                }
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
                    let started = std::time::Instant::now();
                    let plan = recovery.plan_restore(target_time_ms);
                    trace_startup_phase(&local_path, "remote_pitr_plan", started);
                    let restored = match plan {
                        Ok(plan) => {
                            let started = std::time::Instant::now();
                            let report =
                                recovery
                                    .execute_restore(&plan, &local_path)
                                    .map_err(|err| {
                                        let _ = std::fs::remove_file(&local_path);
                                        format!("restore from the remote store failed: {err}")
                                    })?;
                            trace_startup_phase(&local_path, "remote_pitr_restore", started);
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
                            let _ = std::fs::remove_file(&local_path);
                        }
                    }
                }
                if !restored_via_pitr {
                    let started = std::time::Instant::now();
                    let remote_key =
                        Self::resolve_remote_bootstrap_key(options, !auto_restore_requested)
                            .map_err(|e| format!("remote bootstrap key resolution failed: {e}"))?;
                    trace_startup_phase(&local_path, "remote_snapshot_lookup", started);
                    if let Some(key) = remote_key {
                        let started = std::time::Instant::now();
                        match backend.download(&key, &local_path) {
                            Ok(true) => {}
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
                            Ok(false) => {}
                            Err(e) => {
                                return Err(format!("remote backend download failed: {e}").into());
                            }
                        }
                        trace_startup_phase(&local_path, "remote_snapshot_download", started);
                    }
                }
            }
        }
        let path_buf = options.resolved_path(reddb_file::default_database_path());
        if require_existing {
            if let Err(message) = crate::storage::existing_store::require_existing_store(&path_buf)
            {
                drop(bootstrap_writer_lock);
                if let Some(ancestor) = &created_ancestor {
                    remove_empty_dirs_up_to(&path_buf, ancestor);
                }
                return Err(message.into());
            }
            ensure_tier_support_dirs(options);
        }
        let (budget, tuning_plan) = resolve_boot_tuning_plan(options, precomputed_plan)?;
        let store_config = store_config_from_options_with_plan(options, budget, &tuning_plan);
        let sniffed = sniff_store_format(&path_buf)?;
        let file_exists = sniffed != SniffedStoreFormat::Missing;
        let defer_fresh_paged = defer_fresh_bootstrap
            && !file_exists
            && !options.read_only
            && options.replication.role == ReplicationRole::Standalone
            && replica_bootstrap.is_none();
        let create_paged = store_config.automatic_resident_bytes.is_some() && !file_exists;
        let embedded_store_config = if options.read_only {
            store_config.clone()
        } else {
            store_config
                .clone()
                .with_embedded_wal_path(path_buf.clone())
        };
        let embedded_writer_lock = if bootstrap_writer_lock.is_some() {
            bootstrap_writer_lock
        } else if embedded_single_file_selected(options)
            && !options.bounded_disk_residency
            && !create_paged
            && !options.read_only
            && (file_exists || options.create_if_missing)
            && (!file_exists
                || sniffed == SniffedStoreFormat::BinaryDump
                || (sniffed == SniffedStoreFormat::EmbeddedArtifact
                    && crate::storage::EmbeddedRdbArtifact::try_open_strict_manifest(&path_buf)
                        .is_ok()))
        {
            Some(reddb_file::EmbeddedRdbWriterLock::acquire(&path_buf)?)
        } else {
            None
        };
        let embedded_open = if options.bounded_disk_residency || create_paged {
            crate::bail_if!(
                !file_exists && !options.create_if_missing,
                format!(
                    "database path does not exist and create_if_missing is false: {}",
                    path_buf.display()
                )
                .into()
            );
            crate::bail_if!(file_exists
                && (sniffed == SniffedStoreFormat::BinaryDump
                    || (sniffed == SniffedStoreFormat::EmbeddedArtifact
                        && crate::storage::EmbeddedRdbArtifact::try_open(&path_buf).is_ok())), "bounded disk residency requires a native paged database; restore legacy snapshots into an independent paged copy first".into());
            let existed_before = file_exists;
            let (store, config_normalized, epoch_loaded) = if options.read_only {
                (
                    UnifiedStore::open_read_only_timed(&path_buf, store_config.clone(), timings)?,
                    false,
                    true,
                )
            } else {
                if options.create_if_missing && !existed_before {
                    if let Some(parent) = path_buf.parent() {
                        std::fs::create_dir_all(parent)?;
                    }
                }
                (
                    UnifiedStore::open_paged_timed(&path_buf, store_config.clone(), None, timings)?,
                    true,
                    true,
                )
            };
            let uninitialized_empty_paged = !options.read_only
                && store.list_collections().is_empty()
                && (!existed_before
                    || store.pager().is_some_and(|pager| {
                        pager
                            .manifest_reference()
                            .ok()
                            .is_some_and(|r| r.page_id == 0)
                    }));
            if uninitialized_empty_paged {
                store.set_format_version(reddb_file::STORE_VERSION_CURRENT);
                if !defer_fresh_paged {
                    store.flush_paged_registry()?;
                }
            }
            Some((
                store,
                Some(path_buf.clone()),
                true,
                config_normalized,
                epoch_loaded,
            ))
        } else if embedded_single_file_selected(options) {
            if file_exists {
                let restore_start = now_unix_millis();
                let validation_started = std::time::Instant::now();
                if sniffed == SniffedStoreFormat::BinaryDump {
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
                    timings.restore_ms = Some(restore_start..now_unix_millis());
                    if !options.read_only {
                        crate::storage::EmbeddedRdbArtifact::create_with_snapshot(
                            &path_buf, &snapshot,
                        )
                        .map_err(|err| format!("promote legacy snapshot to embedded rdb: {err}"))?;
                    }
                    Some((store, Some(path_buf.clone()), false, false, true))
                } else if sniffed == SniffedStoreFormat::EmbeddedArtifact {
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
                                        .map_err(
                                            |err| {
                                                format!(
                                                "initialize empty embedded rdb snapshot {}: {err}",
                                                path_buf.display()
                                            )
                                            },
                                        )?
                                    } else {
                                        artifact
                                    };
                                    (store, artifact)
                                }
                            };
                            trace_startup_phase(
                                &path_buf,
                                "embedded_snapshot_decode",
                                snapshot_decode_started,
                            );
                            let replay_start = now_unix_millis();
                            timings.restore_ms = Some(restore_start..replay_start);
                            let wal_replay_started = std::time::Instant::now();
                            for payload in
                                crate::storage::EmbeddedRdbArtifact::read_wal_payloads(&artifact)?
                            {
                                store
                                    .apply_encoded_store_wal_action(&payload)
                                    .map_err(|err| {
                                        format!("replay embedded rdb wal action: {err}")
                                    })?;
                            }
                            timings.wal_replay_ms = Some(replay_start..now_unix_millis());
                            trace_startup_phase(
                                &path_buf,
                                "embedded_wal_replay",
                                wal_replay_started,
                            );
                            Some((store, Some(path_buf.clone()), false, false, false))
                        }
                        Err(_) => None,
                    }
                } else {
                    None
                }
            } else {
                crate::bail_if!(
                    !options.create_if_missing,
                    format!(
                        "database path does not exist and create_if_missing is false: {}",
                        path_buf.display()
                    )
                    .into()
                );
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
                Some((store, Some(path_buf.clone()), false, false, false))
            }
        } else {
            None
        };
        let embedded_writer_lock = embedded_writer_lock.filter(|_| embedded_open.is_some());
        let (store, path, paged_mode, config_keys_normalized, result_cache_epoch_loaded) =
            if let Some(opened) = embedded_open {
                opened
            } else if file_exists {
                if sniffed == SniffedStoreFormat::BinaryDump {
                    let restore_start = now_unix_millis();
                    let store = UnifiedStore::load_from_file(&path_buf)?;
                    timings.restore_ms = Some(restore_start..now_unix_millis());
                    (store, Some(path_buf), false, false, true)
                } else if options.read_only {
                    (
                        UnifiedStore::open_read_only_timed(
                            &path_buf,
                            store_config.clone(),
                            timings,
                        )?,
                        Some(path_buf),
                        true,
                        false,
                        true,
                    )
                } else if sniffed == SniffedStoreFormat::EmbeddedArtifact {
                    if let Some(store) = operational_store_from_embedded_artifact(
                        &path_buf,
                        store_config.clone(),
                        timings,
                    )? {
                        (store, Some(path_buf), true, true, true)
                    } else {
                        (
                            UnifiedStore::open_paged_timed(
                                &path_buf,
                                store_config.clone(),
                                None,
                                timings,
                            )?,
                            Some(path_buf),
                            true,
                            true,
                            true,
                        )
                    }
                } else {
                    let store = UnifiedStore::open_paged_timed(
                        &path_buf,
                        store_config.clone(),
                        None,
                        timings,
                    )?;
                    if !options.read_only
                        && store.list_collections().is_empty()
                        && store.pager().is_some_and(|pager| {
                            pager
                                .manifest_reference()
                                .ok()
                                .is_some_and(|r| r.page_id == 0)
                        })
                    {
                        store.set_format_version(reddb_file::STORE_VERSION_CURRENT);
                        if !defer_fresh_paged {
                            store.flush_paged_registry()?;
                        }
                    }
                    (store, Some(path_buf), true, true, true)
                }
            } else {
                crate::bail_if!(
                    !options.create_if_missing,
                    format!(
                        "database path does not exist and create_if_missing is false: {}",
                        path_buf.display()
                    )
                    .into()
                );
                let store = UnifiedStore::open_paged_timed(&path_buf, store_config, None, timings)?;
                if !options.read_only && store.list_collections().is_empty() {
                    store.set_format_version(reddb_file::STORE_VERSION_CURRENT);
                    if !defer_fresh_paged {
                        store.flush_paged_registry()?;
                    }
                }
                (store, Some(path_buf), true, true, true)
            };
        let fresh_paged_boot = defer_fresh_paged && paged_mode;
        Self::finish_open(
            options,
            store,
            path,
            paged_mode,
            embedded_writer_lock,
            replica_bootstrap,
            Some(&tuning_plan),
            config_keys_normalized,
            result_cache_epoch_loaded,
            fresh_paged_boot,
        )
        .map(|db| (db, fresh_paged_boot))
    }
    #[allow(clippy::too_many_arguments)]
    fn finish_open(
        options: &RedDBOptions,
        store: UnifiedStore,
        path: Option<PathBuf>,
        paged_mode: bool,
        embedded_writer_lock: Option<reddb_file::EmbeddedRdbWriterLock>,
        replica_bootstrap: Option<(u64, String)>,
        tuning_plan: Option<&crate::utils::AutoTuningPlan>,
        config_keys_normalized: bool,
        result_cache_epoch_loaded: bool,
        defer_fresh_bootstrap: bool,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        if options.read_only {
            crate::bail_if!(
                options
                    .metadata
                    .contains_key(crate::api::SERVER_METADATA_KEY)
                    && (store.old_config_to_move() || !store.access_rules_to_move()?.is_empty()),
                "this database still has its settings, tenancy included, where a version \
                     before v1.48.5 left them, and a read-only server can't move them: start it \
                     once without the read-only option"
                    .into()
            );
            store.require_normalized_red_config_keys()?;
        } else {
            if !config_keys_normalized {
                let normalized_config_keys = store.normalize_red_config_keys()?;
                if normalized_config_keys > 0 {
                    tracing::warn!(
                        migrated = normalized_config_keys,
                        "normalized legacy red.config keys before database initialization"
                    );
                }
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
            let plan = match tuning_plan {
                Some(plan) => Some(*plan),
                None => {
                    let profile = options.storage_profile.deploy_profile;
                    crate::storage::memory_budget::resolve_for_boot(
                        profile,
                        options.memory_budget_bytes,
                    )
                    .ok()
                    .map(|budget| {
                        crate::utils::HardwareEnvelope::detect(budget, None, false)
                            .derive_tuning_plan(profile)
                    })
                }
            };
            if let Some(plan) = plan {
                pager.configure_read_stream(plan.read_stream_config(
                    crate::storage::engine::PAGE_SIZE,
                    crate::utils::HardwareGreedMode::Balanced,
                ));
            }
        }
        if !result_cache_epoch_loaded {
            store.load_result_cache_epoch()?;
        }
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
            catalog_copy: Default::default(),
            remote_backend: options.remote_backend.clone(),
            remote_backend_atomic: options.remote_backend_atomic.clone(),
            remote_key,
            replication,
            quorum,
            #[cfg(all(feature = "server", not(target_family = "wasm")))]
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
        .with_initialized_metadata_mode(defer_fresh_bootstrap)
        .map_err(|err| format!("initialize RedDB metadata: {err}"))?;
        if replica_bootstrap.is_some() {
            db.flush_local_only()?;
        }
        Ok(db)
    }
    pub(crate) fn is_paged_mode(&self) -> bool {
        self.paged_mode
    }
    pub fn flush(&self) -> Result<(), Box<dyn std::error::Error>> {
        if self.options.read_only {
            return Ok(());
        }
        self.flush_local_only()?;
        self.upload_to_remote_backend()?;
        Ok(())
    }
    pub fn flush_local_only(&self) -> Result<(), Box<dyn std::error::Error>> {
        self.flush_local_only_with(Default::default())
    }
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
        self.flush_local_data(false, None, deferral, None)?;
        self.finish_local_flush()
    }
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
        #[cfg(all(feature = "server", not(target_family = "wasm")))]
        if self.runtime.get().is_none() {
            let _ = self.ec_consolidate_all();
        }
        #[cfg(test)]
        flush_local_only_qualification_phase(&qualification_started, "ec-consolidation");
        if let Some(path) = &self.path {
            if self.paged_mode {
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
        #[cfg(all(feature = "server", not(target_family = "wasm")))]
        if self.runtime.get().is_none() {
            let _ = self.ec_consolidate_all();
        }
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
    pub fn collections(&self) -> Vec<String> {
        self.store.list_collections()
    }
    pub fn path(&self) -> Option<&Path> {
        self.path.as_deref()
    }
    pub fn options(&self) -> &RedDBOptions {
        &self.options
    }
    pub fn is_paged(&self) -> bool {
        self.paged_mode
    }
    pub fn stats(&self) -> StoreStats {
        self.store.stats()
    }
    pub fn expected_native_header(&self) -> Option<PhysicalFileHeader> {
        self.physical_metadata()
            .map(|metadata| Self::native_header_from_metadata(&metadata))
    }
    pub fn inspect_native_header(&self) -> Option<NativeHeaderInspection> {
        let native = self.store.physical_file_header()?;
        let metadata = self.physical_metadata()?;
        Some(Self::inspect_native_header_against_metadata(
            native, &metadata,
        ))
    }
    pub fn native_collection_roots(&self) -> Option<BTreeMap<String, u64>> {
        let header = self.store.physical_file_header()?;
        self.store
            .read_native_collection_roots(header.collection_roots_page)
            .ok()
    }
    pub fn native_manifest_summary(&self) -> Option<NativeManifestSummary> {
        let header = self.store.physical_file_header()?;
        self.store
            .read_native_manifest_summary(header.manifest_page)
            .ok()
    }
    pub fn native_registry_summary(&self) -> Option<NativeRegistrySummary> {
        let header = self.store.physical_file_header()?;
        self.store
            .read_native_registry_summary(header.registry_page)
            .ok()
    }
    pub fn native_recovery_summary(&self) -> Option<NativeRecoverySummary> {
        let header = self.store.physical_file_header()?;
        self.store
            .read_native_recovery_summary(header.recovery_page)
            .ok()
    }
    pub fn native_catalog_summary(&self) -> Option<NativeCatalogSummary> {
        let header = self.store.physical_file_header()?;
        self.store
            .read_native_catalog_summary(header.catalog_page)
            .ok()
    }
    pub fn native_metadata_state_summary(&self) -> Option<NativeMetadataStateSummary> {
        let header = self.store.physical_file_header()?;
        self.store
            .read_native_metadata_state_summary(header.metadata_state_page)
            .ok()
    }
    pub fn native_physical_state(&self) -> Option<NativePhysicalState> {
        self.store.read_native_physical_state().ok()
    }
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
        crate::bail_if!(
            header.vector_artifact_page == 0,
            "native vector artifact store is not available".to_string()
        );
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
                    ..Default::default()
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
                    ivf_n_lists: Some(stats.n_lists as u32),
                    ivf_non_empty_lists: Some(stats.non_empty_lists as u32),
                    ivf_trained: Some(stats.trained),
                    ..Default::default()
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
                    total_connections: edge_count,
                    avg_connections: if node_count == 0 {
                        0.0
                    } else {
                        edge_count as f64 / node_count as f64
                    },
                    graph_edge_count: Some(edge_count),
                    graph_node_count: Some(node_count),
                    graph_label_count: Some(label_count),
                    ..Default::default()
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
                    max_layer: term_count as u32,
                    total_connections: posting_count,
                    avg_connections: if doc_count == 0 {
                        0.0
                    } else {
                        posting_count as f64 / doc_count as f64
                    },
                    text_doc_count: Some(doc_count),
                    text_term_count: Some(term_count),
                    text_posting_count: Some(posting_count),
                    ..Default::default()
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
                    max_layer: path_count as u32,
                    total_connections: value_count,
                    avg_connections: if doc_count == 0 {
                        0.0
                    } else {
                        value_count as f64 / doc_count as f64
                    },
                    document_doc_count: Some(doc_count),
                    document_path_count: Some(path_count),
                    document_value_count: Some(value_count),
                    document_unique_value_count: Some(unique_value_count),
                    ..Default::default()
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
    pub fn physical_authority_status(&self) -> PhysicalAuthorityStatus {
        if self.options.mode != StorageMode::Persistent {
            return PhysicalAuthorityStatus {
                preference: "not_persistent".into(),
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
                preference: "path_unavailable".into(),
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
    pub fn native_header_repair_policy(&self) -> Option<NativeHeaderRepairPolicy> {
        let inspection = self.inspect_native_header()?;
        Some(Self::repair_policy_for_inspection(&inspection))
    }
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
            name: "reddb".into(),
            total_entities: stats_by_collection
                .values()
                .map(|stats| stats.entities)
                .sum(),
            total_collections: stats_by_collection.len(),
            stats_by_collection,
            updated_at: std::time::SystemTime::now(),
        }
    }
    pub fn catalog_model_snapshot(&self) -> CatalogModelSnapshot {
        self.model_snapshot(crate::catalog::resident_queue_policies(&self.store))
    }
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
    fn cold_start_traces_remote_hydration_before_local_restore_and_replay() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let snapshot = directory.path().join("snapshot.rdb");
        let source = RedDBOptions::persistent(&snapshot).with_bounded_disk_residency(false);
        RedDB::open_with_options(&source)
            .expect("open source")
            .flush()
            .expect("save snapshot");
        let mut options = RedDBOptions::persistent(directory.path().join("hydrated.rdb"));
        options.remote_backend = Some(Arc::new(crate::storage::backend::LocalBackend));
        options.remote_bootstrap_key = Some(snapshot.to_string_lossy().into_owned());
        let log_path = directory.path().join("startup.log");
        let log = File::create(&log_path).expect("create trace");
        let subscriber = tracing_subscriber::fmt()
            .with_env_filter("reddb::storage::startup=debug")
            .with_ansi(false)
            .with_writer(move || log.try_clone().expect("trace file"))
            .finish();
        let mut timings = RecoveryTimings::default();
        tracing::subscriber::with_default(subscriber, || {
            RedDB::open_with_timings(&options, &mut timings).expect("hydrate snapshot");
        });
        let trace = std::fs::read_to_string(log_path).expect("read trace");
        let remote = trace.find("remote_snapshot_hydration").expect("hydration");
        let restore = trace.find("embedded_snapshot_decode").expect("decode");
        let replay = trace.find("embedded_wal_replay").expect("replay");
        assert!(remote < restore && restore < replay);
        assert_eq!(
            timings.restore_ms.expect("local restore").end,
            timings.wal_replay_ms.expect("local replay").start
        );
    }

    #[test]
    fn native_readiness_does_not_wait_for_metadata_publication() {
        let directory = tempfile::tempdir().expect("");
        let options = RedDBOptions::persistent(directory.path().join("ready.rdb"))
            .with_storage_profile(crate::StorageDeployPreset::Serverless.selection())
            .expect("");
        let runtime = Arc::new(crate::RedDBRuntime::with_options(options).expect(""));
        runtime.exec("CREATE TABLE readiness_probe (value INT)");
        runtime.checkpoint().expect("");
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
            send.send(flags).expect("");
        });
        let flags = receive.recv_timeout(std::time::Duration::from_secs(2));
        drop(publication);
        worker.join().expect("");
        assert_eq!(flags.expect(""), expected);
    }
}

#[cfg(test)]
mod ephemeral_cleanup_tests {
    use super::*;
    #[test]
    fn in_memory_options_arm_ephemeral_cleanup_for_their_generated_path() {
        let options = RedDBOptions::in_memory();
        let path = options.data_path.as_ref().expect("");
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
                .expect("")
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
            RedDB::with_disk_residency_for_qualification(|| panic!());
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
        let res = rt.exec(&format!("SELECT COUNT(*) AS n FROM {table}"));
        match res.result.records[0].get("n") {
            Some(Value::Integer(n)) => *n,
            other => panic!("unexpected count value: {other:?}"),
        }
    }
    fn verify_baseline_rows(rt: &crate::RedDBRuntime, table: &str, baseline: i64) {
        let res = rt.exec(&format!("SELECT id, val FROM {table} ORDER BY id"));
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
        let dir = tempfile::tempdir().expect("");
        let path = dir.path().join("txn_atomic.rdb");
        let rt = crate::RedDBRuntime::with_options(
            RedDBOptions::persistent(&path)
                .with_bounded_disk_residency(false)
                .with_durability_mode(DurabilityMode::WalDurableGrouped),
        )
        .expect("");
        rt.exec("SET CONFIG runtime.result_cache.enabled = false");
        rt.exec("CREATE TABLE items (id INT PRIMARY KEY, grp INT, val INT, payload TEXT)");
        rt.exec("BEGIN");
        for id in 1..=25_i64 {
            rt.exec_params(
                "INSERT INTO items (id, grp, val, payload) VALUES ($1, $2, $3, $4)",
                &[
                    Value::Integer(id),
                    Value::Integer(id % 7),
                    Value::Integer(id * 10),
                    Value::text(format!("seed-{id:04}-payload-0123456789abcdef")),
                ],
            );
        }
        rt.exec("COMMIT");
        rt.checkpoint().expect("");
        rt.exec("BEGIN");
        for id in 26..=50_i64 {
            rt.exec_params(
                "INSERT INTO items (id, grp, val, payload) VALUES ($1, $2, $3, $4)",
                &[
                    Value::Integer(id),
                    Value::Integer(id % 7),
                    Value::Integer(id * 10),
                    Value::text(format!("ack-{id:04}-payload-0123456789abcdef")),
                ],
            );
        }
        rt.exec("COMMIT");
        let baseline = 50_i64;
        let before_artifact = EmbeddedRdbArtifact::open(&path).expect("");
        let before_wal_frames = EmbeddedRdbArtifact::read_wal_payloads(&before_artifact)
            .expect("")
            .len();
        let before = std::fs::read(&path).expect("");
        rt.exec("BEGIN");
        for i in 1..=100_i64 {
            let id = baseline + i;
            rt.exec_params(
                "INSERT INTO items (id, grp, val, payload) VALUES ($1, $2, $3, $4)",
                &[
                    Value::Integer(id),
                    Value::Integer(id % 7),
                    Value::Integer(id * 10),
                    Value::text(format!("txn-{id:04}-payload-0123456789abcdef")),
                ],
            );
        }
        rt.exec("COMMIT");
        let after_artifact = EmbeddedRdbArtifact::open(&path).expect("");
        let after_wal_frames = EmbeddedRdbArtifact::read_wal_payloads(&after_artifact)
            .expect("")
            .len();
        let after = std::fs::read(&path).expect("");
        drop(rt);
        assert_eq!(before.len(), after.len());
        let diff_positions: Vec<usize> = before
            .iter()
            .zip(after.iter())
            .enumerate()
            .filter_map(|(idx, (a, b))| (a != b).then_some(idx))
            .collect();
        assert!(!diff_positions.is_empty());
        let diff_start = *diff_positions.first().unwrap();
        let diff_end = *diff_positions.last().unwrap() + 1;
        let wal_start = after_artifact.manifest.wal_region_offset as usize;
        let wal_end = wal_start + after_artifact.manifest.wal_region_bytes as usize;
        assert!(diff_start >= wal_start && diff_end <= wal_end);
        assert_eq!(after_wal_frames, before_wal_frames + 1);
        for (label, cut) in torn_cuts(diff_start, diff_end) {
            let torn_path = dir.path().join(format!("torn_{label}.rdb"));
            let mut torn = before.clone();
            torn[..cut].copy_from_slice(&after[..cut]);
            std::fs::write(&torn_path, &torn).expect("");
            let reopened = crate::RedDBRuntime::with_options(
                RedDBOptions::persistent(&torn_path).with_bounded_disk_residency(false),
            )
            .unwrap_or_else(|err| panic!("{label} {err}"));
            let recovered_count = query_count(&reopened, "items");
            assert_eq!(recovered_count, baseline);
            verify_baseline_rows(&reopened, "items", baseline);
        }
        {
            let corrupt_path = dir.path().join("corrupt_tail.rdb");
            let mut corrupt = after.clone();
            corrupt[diff_end - 1] ^= 0xFF;
            std::fs::write(&corrupt_path, &corrupt).expect("");
            let reopened = crate::RedDBRuntime::with_options(
                RedDBOptions::persistent(&corrupt_path).with_bounded_disk_residency(false),
            )
            .expect("");
            assert_eq!(query_count(&reopened, "items"), baseline);
            verify_baseline_rows(&reopened, "items", baseline);
        }
        {
            let intact_path = dir.path().join("intact.rdb");
            std::fs::write(&intact_path, &after).expect("");
            let reopened = crate::RedDBRuntime::with_options(
                RedDBOptions::persistent(&intact_path).with_bounded_disk_residency(false),
            )
            .expect("");
            assert_eq!(query_count(&reopened, "items"), baseline + 100);
        }
    }
    #[test]
    fn b73_embedded_strict_async_and_result_cache_modes_preserve_txn_atomicity() {
        {
            let dir = tempfile::tempdir().expect("tempdir");
            let path = dir.path().join("strict_cache.rdb");
            let rt = crate::RedDBRuntime::with_options(
                RedDBOptions::persistent(&path)
                    .with_bounded_disk_residency(false)
                    .with_durability_mode(DurabilityMode::Strict),
            )
            .expect("open strict runtime");
            rt.exec("SET CONFIG runtime.result_cache.enabled = true");
            rt.exec("CREATE TABLE items (id INT PRIMARY KEY, grp INT, val INT, payload TEXT)");
            rt.exec("BEGIN");
            for id in 1..=10_i64 {
                rt.exec_params(
                    "INSERT INTO items (id, grp, val, payload) VALUES ($1, $2, $3, $4)",
                    &[
                        Value::Integer(id),
                        Value::Integer(id % 3),
                        Value::Integer(id * 10),
                        Value::text(format!("strict-seed-{id:04}")),
                    ],
                );
            }
            rt.exec("COMMIT");
            assert_eq!(query_count(&rt, "items"), 10);
            rt.checkpoint().expect("checkpoint seed");
            let before_frames = EmbeddedRdbArtifact::read_wal_payloads(
                &EmbeddedRdbArtifact::open(&path).expect("open before"),
            )
            .expect("wal before")
            .len();
            let before = std::fs::read(&path).expect("read before");
            rt.exec("BEGIN");
            for id in 11..=70_i64 {
                rt.exec_params(
                    "INSERT INTO items (id, grp, val, payload) VALUES ($1, $2, $3, $4)",
                    &[
                        Value::Integer(id),
                        Value::Integer(id % 3),
                        Value::Integer(id * 10),
                        Value::text(format!("strict-txn-{id:04}-payload-abcdef0123456789")),
                    ],
                );
            }
            rt.exec("COMMIT");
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
        {
            let dir = tempfile::tempdir().expect("tempdir");
            let path = dir.path().join("async_atomic.rdb");
            let rt = crate::RedDBRuntime::with_options(
                RedDBOptions::persistent(&path)
                    .with_bounded_disk_residency(false)
                    .with_durability_mode(DurabilityMode::Async),
            )
            .expect("open async runtime");
            rt.exec("SET CONFIG runtime.result_cache.enabled = false");
            rt.exec("CREATE TABLE items (id INT PRIMARY KEY, val INT, payload TEXT)");
            rt.exec("BEGIN");
            for id in 1..=10_i64 {
                rt.exec_params(
                    "INSERT INTO items (id, val, payload) VALUES ($1, $2, $3)",
                    &[
                        Value::Integer(id),
                        Value::Integer(id * 10),
                        Value::text(format!("async-seed-{id:04}")),
                    ],
                );
            }
            rt.exec("COMMIT");
            rt.checkpoint().expect("checkpoint seed");
            let before = std::fs::read(&path).expect("read before async");
            for tx in 0..2_i64 {
                rt.exec("BEGIN");
                for i in 1..=30_i64 {
                    let id = 10 + tx * 30 + i;
                    rt.exec_params(
                        "INSERT INTO items (id, val, payload) VALUES ($1, $2, $3)",
                        &[
                            Value::Integer(id),
                            Value::Integer(id * 10),
                            Value::text(format!("async-tx{tx}-{id:04}-payload-0123456789")),
                        ],
                    );
                }
                rt.exec("COMMIT");
            }
            rt.db()
                .store()
                .flush_embedded_async_buffer(&path)
                .expect("flush async wal");
            let after_artifact = EmbeddedRdbArtifact::open(&path).expect("open async after");
            let after_frames = EmbeddedRdbArtifact::read_wal_payloads(&after_artifact)
                .expect("read async wal")
                .len();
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
        let dir = tempfile::tempdir().expect("");
        let path = dir.path().join("wraparound.rdb");
        let rt = crate::RedDBRuntime::with_options(
            RedDBOptions::persistent(&path)
                .with_bounded_disk_residency(false)
                .with_durability_mode(DurabilityMode::WalDurableGrouped),
        )
        .expect("");
        rt.exec("SET CONFIG runtime.result_cache.enabled = false");
        rt.exec("CREATE TABLE items (id INT PRIMARY KEY, val INT, payload TEXT)");
        rt.checkpoint().expect("");
        let mut next_id = 1_i64;
        let filler_payload = "W".repeat(900);
        loop {
            let open = EmbeddedRdbArtifact::open(&path).expect("");
            let wal_end = open.manifest.wal_region_offset + open.manifest.wal_region_bytes;
            let remaining_to_tail = wal_end - open.manifest.wal_recovery_boundary;
            if remaining_to_tail <= 3072 && remaining_to_tail >= 512 {
                break;
            }
            assert!(next_id < 500);
            rt.exec_params(
                "INSERT INTO items (id, val, payload) VALUES ($1, $2, $3)",
                &[
                    Value::Integer(next_id),
                    Value::Integer(next_id * 10),
                    Value::text(filler_payload.clone()),
                ],
            );
            next_id += 1;
        }
        rt.checkpoint().expect("");
        let baseline = next_id - 1;
        let before_open = EmbeddedRdbArtifact::open(&path).expect("");
        assert_eq!(before_open.manifest.wal_live_bytes, 0);
        let wal_start = before_open.manifest.wal_region_offset as usize;
        let wal_len = before_open.manifest.wal_region_bytes as usize;
        let wal_end = wal_start + wal_len;
        let tail_start = before_open.manifest.wal_recovery_boundary as usize;
        assert!(wal_end - tail_start <= 3072 && wal_end - tail_start >= 512);
        let before = std::fs::read(&path).expect("");
        rt.exec("BEGIN");
        for i in 0..100_i64 {
            let id = baseline + 1 + i;
            rt.exec_params(
                "INSERT INTO items (id, val, payload) VALUES ($1, $2, $3)",
                &[
                    Value::Integer(id),
                    Value::Integer(id * 10),
                    Value::text(format!("wrap-{id:04}-payload-0123456789abcdef0123456789")),
                ],
            );
        }
        rt.exec("COMMIT");
        let after_open = EmbeddedRdbArtifact::open(&path).expect("");
        let after_boundary = after_open.manifest.wal_recovery_boundary as usize;
        assert!(after_boundary < tail_start);
        assert_eq!(
            EmbeddedRdbArtifact::read_wal_payloads(&after_open)
                .expect("")
                .len(),
            1
        );
        let after = std::fs::read(&path).expect("");
        drop(rt);
        assert_eq!(before.len(), after.len());
        let tear_cases: Vec<(&str, Vec<u8>)> = vec![
            ("tail_512b", {
                let mut img = before.clone();
                img[tail_start..tail_start + 512]
                    .copy_from_slice(&after[tail_start..tail_start + 512]);
                img
            }),
            ("tail_only_no_head", {
                let mut img = before.clone();
                img[tail_start..wal_end].copy_from_slice(&after[tail_start..wal_end]);
                img
            }),
            ("tail_plus_head_512b", {
                let mut img = before.clone();
                img[tail_start..wal_end].copy_from_slice(&after[tail_start..wal_end]);
                let head_cut = (wal_start + 512).min(after_boundary - 1);
                img[wal_start..head_cut].copy_from_slice(&after[wal_start..head_cut]);
                img
            }),
            ("tail_plus_head_minus_1", {
                let mut img = before.clone();
                img[tail_start..wal_end].copy_from_slice(&after[tail_start..wal_end]);
                img[wal_start..after_boundary - 1]
                    .copy_from_slice(&after[wal_start..after_boundary - 1]);
                img
            }),
            ("corrupt_wrapped_last_byte", {
                let mut img = after.clone();
                img[after_boundary - 1] ^= 0x5A;
                img
            }),
        ];
        for (label, img) in tear_cases {
            let torn_path = dir.path().join(format!("wrap_torn_{label}.rdb"));
            std::fs::write(&torn_path, &img).expect("");
            let reopened = crate::RedDBRuntime::with_options(
                RedDBOptions::persistent(&torn_path).with_bounded_disk_residency(false),
            )
            .unwrap_or_else(|err| panic!("{label} {err}"));
            assert_eq!(query_count(&reopened, "items"), baseline);
            verify_baseline_rows(&reopened, "items", baseline);
        }
        let intact_path = dir.path().join("wrap_intact.rdb");
        std::fs::write(&intact_path, &after).expect("");
        let reopened = crate::RedDBRuntime::with_options(
            RedDBOptions::persistent(&intact_path).with_bounded_disk_residency(false),
        )
        .expect("");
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
                rt.exec("SET CONFIG runtime.result_cache.enabled = false");
                rt.exec("CREATE TABLE blobs (id INT PRIMARY KEY, body TEXT)");
                rt.checkpoint().expect("checkpoint empty table");
                rt.exec("BEGIN");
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
                    rt.exec_params(
                        "INSERT INTO blobs (id, body) VALUES ($1, $2)",
                        &[Value::Integer(id), Value::text(body)],
                    );
                }
                rt.exec("COMMIT");
                rt.exec("BEGIN");
                for id in 121..=140_i64 {
                    rt.exec_params(
                        "INSERT INTO blobs (id, body) VALUES ($1, $2)",
                        &[
                            Value::Integer(id),
                            Value::text(format!("after-expand-{id}")),
                        ],
                    );
                }
                rt.exec("COMMIT");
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
        let dir = tempfile::tempdir().expect("");
        let path = dir.path().join("legacy_compat.rdb");
        let format_version = {
            let rt = crate::RedDBRuntime::with_options(
                RedDBOptions::persistent(&path).with_bounded_disk_residency(false),
            )
            .expect("");
            rt.exec("SET CONFIG runtime.result_cache.enabled = false");
            rt.exec("CREATE TABLE items (id INT PRIMARY KEY, val INT)");
            rt.exec("INSERT INTO items (id, val) VALUES (1, 10)");
            rt.checkpoint().expect("");
            rt.db().store().format_version()
        };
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
        for legacy in [legacy_1, legacy_2] {
            EmbeddedRdbArtifact::append_wal_payloads(&path, &[legacy]).expect("");
        }
        {
            let rt = crate::RedDBRuntime::with_options(
                RedDBOptions::persistent(&path).with_bounded_disk_residency(false),
            )
            .expect("");
            assert_eq!(query_count(&rt, "items"), 3);
            rt.exec("BEGIN");
            rt.exec("INSERT INTO items (id, val) VALUES (4, 40)");
            rt.exec("INSERT INTO items (id, val) VALUES (5, 50)");
            rt.exec("COMMIT");
        }
        let rt = crate::RedDBRuntime::with_options(
            RedDBOptions::persistent(&path).with_bounded_disk_residency(false),
        )
        .expect("");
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
        rt.exec("SET CONFIG runtime.result_cache.enabled = false");
        rt.exec("CREATE TABLE accounts (id INT PRIMARY KEY, grp INT, val INT, body TEXT)");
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
        rt.exec(&seed_sql);
        rt.checkpoint().expect("checkpoint baseline");
        let overflows_before = rt.db().store().embedded_wal_overflow_checkpoint_count();
        for batch in 0..200_i64 {
            rt.exec("BEGIN");
            for slot in 0..100_i64 {
                let id = 6_001 + batch * 100 + slot;
                rt.exec_params(
                    "INSERT INTO accounts (id, grp, val, body) VALUES ($1, $2, $3, $4)",
                    &[
                        Value::Integer(id),
                        Value::Integer(id % 64),
                        Value::Integer(id * 3),
                        Value::text(format!(
                            "batch-{batch:03}-slot-{slot:02}-payload-{id:06}-abcdef0123456789"
                        )),
                    ],
                );
            }
            rt.exec("COMMIT");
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
        let before = std::fs::read(&path).expect("read before 201st txn");
        rt.exec("BEGIN");
        for slot in 0..100_i64 {
            let id = 26_001 + slot;
            rt.exec_params(
                "INSERT INTO accounts (id, grp, val, body) VALUES ($1, $2, $3, $4)",
                &[
                    Value::Integer(id),
                    Value::Integer(id % 64),
                    Value::Integer(id * 3),
                    Value::text(format!("final-atomic-check-{id:06}-abcdef0123456789")),
                ],
            );
        }
        rt.exec("COMMIT");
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
        let dir = tempfile::tempdir().expect("");
        let path = dir.path().join("b72b_strict.rdb");
        let rt = crate::RedDBRuntime::with_options(
            RedDBOptions::persistent(&path)
                .with_bounded_disk_residency(false)
                .with_durability_mode(DurabilityMode::Strict),
        )
        .expect("");
        rt.exec("SET CONFIG runtime.result_cache.enabled = false");
        rt.exec("CREATE TABLE items (id INT PRIMARY KEY, body TEXT)");
        rt.checkpoint().expect("");
        let overflows_before = rt.db().store().embedded_wal_overflow_checkpoint_count();
        for batch in 0..40_i64 {
            rt.exec("BEGIN");
            for slot in 0..100_i64 {
                let id = 1 + batch * 100 + slot;
                rt.exec_params(
                    "INSERT INTO items (id, body) VALUES ($1, $2)",
                    &[
                        Value::Integer(id),
                        Value::text(format!(
                            "strict-batch-{batch:03}-slot-{slot:02}-payload-{id:05}-0123456789abcdef"
                        )),
                    ],
                );
            }
            rt.exec("COMMIT");
        }
        let overflows = rt
            .db()
            .store()
            .embedded_wal_overflow_checkpoint_count()
            .saturating_sub(overflows_before);
        drop(rt);
        assert!(overflows <= 2);
        let reopened = crate::RedDBRuntime::with_options(
            RedDBOptions::persistent(&path).with_bounded_disk_residency(false),
        )
        .expect("");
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
            rt.exec("CREATE TIMESERIES ticks");
            rt.exec(
                "INSERT INTO ticks (metric, value, timestamp, region, units) VALUES ('cpu', 1.0, 1700000000000000000, 'a', 40)",
            );
            let live = rt.exec("SELECT metric, value, region, units FROM ticks");
            assert_eq!(live.result.records.len(), 1);
            assert_eq!(
                live.result.records[0].get("region"),
                Some(&Value::text("a"))
            );
            assert_eq!(
                live.result.records[0].get("units"),
                Some(&Value::Integer(40))
            );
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
        let rows = reopened.exec("SELECT metric, value, region, units FROM ticks");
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
        let dir = tempfile::tempdir().expect("");
        let path = dir.path().join("b88d_primary.rdb");
        let options = RedDBOptions::persistent(&path)
            .with_memory_budget(1 << 30)
            .with_bounded_disk_residency(false)
            .with_replication(crate::replication::ReplicationConfig::primary());
        let rt = crate::RedDBRuntime::with_options(options.clone()).expect("");
        assert_eq!(
            rt.db().store().format_version(),
            reddb_file::STORE_VERSION_CURRENT
        );
        rt.exec("CREATE TIMESERIES ticks");
        rt.exec(
            "INSERT INTO ticks (metric, value, timestamp, region, units) VALUES ('mem', 2.5, 1700000000000000001, 'eu', 80)",
        );
        rt.db().mark_embedded_snapshot_clean_for_close();
        drop(rt);
        let reopened = crate::RedDBRuntime::with_options(options).expect("");
        assert_eq!(
            reopened.db().store().format_version(),
            reddb_file::STORE_VERSION_CURRENT
        );
        let rows = reopened.exec("SELECT region, units FROM ticks");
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
        let rt = crate::RedDBRuntime::memory_only().expect("");
        assert_eq!(
            rt.db().store().format_version(),
            reddb_file::STORE_VERSION_CURRENT
        );
        rt.exec("CREATE TIMESERIES ticks");
        rt.exec(
            "INSERT INTO ticks (metric, value, timestamp, region, units) VALUES ('io', 3.0, 1700000000000000002, 'us', 12)",
        );
        let rows = rt.exec("SELECT region, units FROM ticks");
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
    #[test]
    fn single_sniff_and_boot_config_snapshot_cover_all_store_formats_and_cache_invalidation() {
        use std::io::{Seek, SeekFrom, Write};
        let dir = tempfile::tempdir().expect("invariant: create tempdir");
        // 1. Missing file
        let missing = dir.path().join("does_not_exist.rdb");
        assert_eq!(
            sniff_store_format(&missing).expect("invariant: sniff missing"),
            SniffedStoreFormat::Missing
        );
        // 2. Native paged database
        let paged_path = dir.path().join("native_paged.rdb");
        {
            let rt = crate::RedDBRuntime::with_options(
                RedDBOptions::persistent(&paged_path)
                    .with_memory_budget(64 * 1024 * 1024)
                    .with_bounded_disk_residency(true),
            )
            .expect("invariant: create native paged runtime");
            rt.exec("CREATE TABLE probe (id INT, v TEXT)");
            rt.exec("INSERT INTO probe (id, v) VALUES (1, 'paged-ok')");
            rt.exec("SET CONFIG app.boot_probe = 'from-snapshot'");
            rt.graceful_shutdown(false)
                .expect("invariant: clean checkpoint");
        }
        assert_eq!(
            sniff_store_format(&paged_path).expect("invariant: sniff paged"),
            SniffedStoreFormat::NativeOrOther
        );
        {
            let db = RedDB::open_with_options(
                &RedDBOptions::persistent(&paged_path)
                    .with_memory_budget(64 * 1024 * 1024)
                    .with_bounded_disk_residency(true),
            )
            .expect("invariant: reopen native paged");
            let snapshot = db
                .store()
                .load_boot_config_snapshot()
                .expect("invariant: single-pass boot config snapshot");
            assert_eq!(
                snapshot.get("app.boot_probe"),
                Some(&Value::text("from-snapshot"))
            );
            // Both positive and negative config lookups must hit complete RAM cache with 0 page reads.
            let ((pos, neg), metrics) = reddb_engine::storage::scan_metrics::capture(|| {
                let pos = db
                    .store()
                    .try_get_config("app.boot_probe")
                    .expect("invariant: cached positive lookup");
                let neg = db
                    .store()
                    .try_get_config("app.definitely_absent_key")
                    .expect("invariant: cached negative lookup");
                (pos, neg)
            });
            assert_eq!(pos, Some(Value::text("from-snapshot")));
            assert_eq!(neg, None);
            assert_eq!(
                metrics.logical_page_reads, 0,
                "complete boot config cache must serve both hits and misses without page reads"
            );
            // Subsequent mutation must invalidate the complete cache immediately.
            db.store()
                .set_config_tree("app.definitely_absent_key", &crate::json!("now-present"));
            assert_eq!(
                db.store()
                    .try_get_config("app.definitely_absent_key")
                    .expect("invariant: lookup after mutation"),
                Some(Value::text("now-present"))
            );
        }
        // 3. Binary dump (RDST)
        let dump_path = dir.path().join("legacy_dump.rdb");
        {
            let store = UnifiedStore::new();
            store
                .create_collection("dump_items")
                .expect("invariant: create dump collection");
            store
                .insert(
                    "dump_items",
                    crate::storage::UnifiedEntity::table_row(
                        crate::storage::EntityId::new(1),
                        "dump_items",
                        1,
                        vec![Value::text("dump-ok")],
                    ),
                )
                .expect("invariant: insert dump row");
            store
                .save_to_file(&dump_path)
                .expect("invariant: write binary dump");
        }
        assert_eq!(
            sniff_store_format(&dump_path).expect("invariant: sniff binary dump"),
            SniffedStoreFormat::BinaryDump
        );
        {
            let db = RedDB::open_with_options(&RedDBOptions::persistent(&dump_path))
                .expect("invariant: open binary dump");
            assert!(
                db.store()
                    .get("dump_items", crate::storage::EntityId::new(1))
                    .is_some(),
                "binary dump row must load cleanly after single magic sniff"
            );
        }
        // 4. Embedded single-file artifact (healthy slot 0 AND damaged slot 0 fallback to slot 1)
        let emb_path = dir.path().join("embedded_single.rdb");
        {
            let rt = crate::RedDBRuntime::with_options(
                RedDBOptions::embedded_single_file(&emb_path).expect("invariant: embedded options"),
            )
            .expect("invariant: create embedded runtime");
            rt.exec("CREATE TABLE emb_items (id INT, v TEXT)");
            rt.exec("INSERT INTO emb_items (id, v) VALUES (1, 'emb-ok')");
            rt.flush().expect("invariant: flush embedded");
        }
        assert_eq!(
            sniff_store_format(&emb_path).expect("invariant: sniff embedded"),
            SniffedStoreFormat::EmbeddedArtifact
        );
        // Zero slot 0 magic to verify slot 1 fallback on the same open file handle.
        {
            let mut f = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(&emb_path)
                .expect("invariant: open embedded for slot0 damage");
            f.seek(SeekFrom::Start(0)).expect("invariant: seek 0");
            f.write_all(&[0u8; 8]).expect("invariant: zero slot0 magic");
            f.sync_all().expect("invariant: sync damaged slot0");
        }
        assert_eq!(
            sniff_store_format(&emb_path).expect("invariant: sniff embedded slot1 fallback"),
            SniffedStoreFormat::EmbeddedArtifact
        );
        {
            let rt = crate::RedDBRuntime::with_options(
                RedDBOptions::embedded_single_file(&emb_path).expect("invariant: embedded options"),
            )
            .expect("invariant: reopen embedded via slot1 fallback");
            let res = rt.exec("SELECT v FROM emb_items WHERE id = 1");
            assert_eq!(res.result.records.len(), 1);
            assert_eq!(res.result.records[0].get("v"), Some(&Value::text("emb-ok")));
        }
    }
}
