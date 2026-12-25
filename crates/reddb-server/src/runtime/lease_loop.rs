//! Writer-lease boot path with optional serverless snapshot hydration.
//!
//! Boot-time entrypoint that opts the runtime into lease-fenced
//! writes when:
//!   * `RED_LEASE_REQUIRED=true` (or `1`) is set, and
//!   * a remote backend is configured (S3, FS, HTTP, …).
//!
//! All transitions (acquire / refresh / lost / release) are
//! delegated to `LeaseLifecycle`; this module only owns env-var
//! parsing, lifecycle construction, and the refresh thread.
//!
//! The refresh thread uses `LeaseTimerWheel` instead of a fixed
//! `thread::sleep(ttl_ms / 3)` polling loop. The wheel wakes the
//! thread exactly when the next refresh is due and reschedules after
//! each successful refresh, so idle leases cost zero CPU.
//!
//! Env knobs:
//!   * `RED_LEASE_REQUIRED` — `true` / `1` to enable. Default off.
//!   * `RED_LEASE_TTL_SECS` — lease TTL in seconds. Default 60.
//!   * `RED_LEASE_HOLDER_ID` — explicit holder id. Default
//!     `<hostname>-<pid>`.
//!   * `RED_LEASE_PREFIX` — backend prefix for the lease object key.
//!     Default `leases/`. In a file store with an absolute path, a relative
//!     prefix is below the folder of the remote database file.

use std::sync::Arc;
use std::thread;
use std::time::Instant;

use crate::api::{RedDBError, RedDBResult};
use crate::replication::lease::{LeaseError, LeaseStore, WriterLease};
use crate::replication::ReplicationRole;
use crate::runtime::lease_files;
use crate::runtime::lease_lifecycle::{ClaimHook, LeaseLifecycle, MarkDraining};
use crate::runtime::lease_timer_wheel::LeaseTimerWheel;
use crate::runtime::serverless_snapshot_publication::SnapshotPublicationStore;
use crate::runtime::serverless_wal_archive::{
    archive_enabled, first_free_lsn, last_archived_lsn, restore_generation, RestoredStream,
    ServerlessArchiveConfig, ServerlessWalArchive,
};
use crate::runtime::RedDBRuntime;
use crate::storage::unified::store::WalArchiveTap;

pub struct LeaseBootPlan {
    store: Arc<LeaseStore>,
    backend: Arc<dyn crate::storage::backend::AtomicRemoteBackend>,
    snapshot_publication: Option<Arc<SnapshotPublicationStore>>,
    /// Where the archived write log continues (generation heads). `None` when
    /// the local files are newer: they are published as a new generation.
    restored: Option<RestoredStream>,
    holder_id: String,
    database_key: String,
    ttl_ms: u64,
    initial_snapshot_required: bool,
}

/// Observe the exact snapshot head before runtime hydration. The later lease
/// claim CASes that observed version; publication racing with boot therefore
/// aborts this boot instead of letting it serve a stale local snapshot.
pub fn prepare_lease_loop_if_required(
    options: &mut crate::api::RedDBOptions,
) -> RedDBResult<Option<LeaseBootPlan>> {
    prepare_lease_loop(options, true)
}

fn prepare_lease_loop(
    options: &mut crate::api::RedDBOptions,
    wait_for_folder: bool,
) -> RedDBResult<Option<LeaseBootPlan>> {
    if !lease_required() {
        return Ok(None);
    }
    // A replica doesn't write. With the lease it would keep its primary from
    // starting, and it can't start while the primary has it. It takes the
    // lease when it is promoted.
    if matches!(options.replication.role, ReplicationRole::Replica { .. }) {
        return Ok(None);
    }
    if options.read_only {
        return Err(RedDBError::InvalidOperation(
            "serverless writer leases require a writable local cache".into(),
        ));
    }
    let backend = options.remote_backend_atomic.clone().ok_or_else(|| {
        RedDBError::Internal(
            "RED_LEASE_REQUIRED=true but the configured backend does not support atomic CAS — \
             use s3, fs, or http with RED_HTTP_CONDITIONAL_WRITES=true"
                .to_string(),
        )
    })?;
    let database_key = options
        .remote_key
        .clone()
        .filter(|key| !key.is_empty())
        .filter(|_| options.remote_backend.is_some())
        .ok_or_else(|| {
            RedDBError::InvalidOperation(
                "serverless writer leases require a remote backend and database key".into(),
            )
        })?;
    let store = Arc::new(LeaseStore::from_env(backend.clone()));
    // A primary/replica or cluster lease fences ownership of its local store.
    // Only snapshot-backed profiles may replace that store from a remote head.
    let snapshot_publication = match options.storage_profile.deploy_profile {
        crate::storage::DeployProfile::Embedded | crate::storage::DeployProfile::Serverless => {
            Some(Arc::new(SnapshotPublicationStore::new(
                backend.clone(),
                database_key.clone(),
            )))
        }
        crate::storage::DeployProfile::PrimaryReplica | crate::storage::DeployProfile::Cluster => {
            None
        }
    };
    if snapshot_publication.is_some() {
        verify_conditional_writes(backend.as_ref(), &store.probe_key(&database_key))?;
    }
    if wait_for_folder && snapshot_publication.is_some() {
        // The lease of a killed process lasts as long, so nothing is slower.
        lease_files::wait_for_folder(
            &options.resolved_path(reddb_file::default_database_path()),
            std::time::Duration::from_secs(lease_ttl_secs()),
        )
        .map_err(RedDBError::InvalidOperation)?;
    }
    options.remote_bootstrap_key = snapshot_publication
        .as_ref()
        .map(|publication| publication.observe_for_boot())
        .transpose()
        .map_err(|err| RedDBError::Internal(err.to_string()))?
        .flatten();
    let mut restored = None;
    if let Some(publication) = &snapshot_publication {
        let local = options.resolved_path(reddb_file::default_database_path());
        let remembers = match (publication.observed_head(), options.remote_backend.clone()) {
            (Some(head), _) if head.generation.is_some() => {
                if !archive_enabled() {
                    return Err(RedDBError::InvalidOperation(
                        "the serverless head points at a physical generation; \
                         RED_SERVERLESS_WAL_ARCHIVE=false cannot hydrate it"
                            .into(),
                    ));
                }
                let copy = lease_files::RemoteCopy::Generation(backend.as_ref());
                let (remembers, stream) = use_data_folder(options, copy, &head, &local)?;
                restored = stream;
                remembers
            }
            (Some(head), Some(remote)) => {
                let copy = lease_files::RemoteCopy::Snapshot(remote.as_ref());
                use_data_folder(options, copy, &head, &local)?.0
            }
            _ => {
                lease_files::refuse_unfinished(&local).map_err(RedDBError::InvalidOperation)?;
                true
            }
        };
        if remembers {
            publication.remember_claims_beside(local);
        }
    }
    let initial_snapshot_required = snapshot_publication
        .as_ref()
        .is_some_and(|publication| publication.observed_head().is_none());
    Ok(Some(LeaseBootPlan {
        store,
        backend,
        snapshot_publication,
        restored,
        holder_id: lease_holder_id(),
        database_key,
        ttl_ms: lease_ttl_secs() * 1000,
        initial_snapshot_required,
    }))
}

/// The remote copy is only as new as the last checkpoint. Rows confirmed since
/// are in the local files, so those stay unless another server has claimed the
/// store. `false` when this start runs in a temporary folder.
fn use_data_folder(
    options: &mut crate::api::RedDBOptions,
    copy: lease_files::RemoteCopy<'_>,
    head: &reddb_file::ServerlessSnapshotHead,
    local: &std::path::Path,
) -> RedDBResult<(bool, Option<RestoredStream>)> {
    // A single file can only be opened in its place. A generation never holds
    // one, and it brings its own write log.
    let single_file = options.storage_profile.deploy_profile
        == crate::storage::DeployProfile::Embedded
        && matches!(copy, lease_files::RemoteCopy::Snapshot(_));
    match lease_files::prepare_data_folder(copy, head, local, single_file, single_file) {
        Ok(stream) => {
            options.remote_bootstrap_key = None;
            if let Some(stream) = &stream {
                log_restored(stream);
            }
            Ok((true, stream))
        }
        Err(lease_files::Refused::Folder { why, newer_rows }) if !single_file => {
            // The copy is loaded into an empty folder, so no old write log can
            // be replayed over it. The data folder doesn't learn of this claim:
            // its next start sees that somebody else has claimed the store.
            let cache = crate::api::RedDBOptions::in_memory();
            let stream = match copy {
                lease_files::RemoteCopy::Snapshot(_) => {
                    options.data_path = cache.data_path;
                    None
                }
                lease_files::RemoteCopy::Generation(backend) => {
                    let dir = cache
                        .data_path
                        .as_deref()
                        .and_then(std::path::Path::parent)
                        .ok_or_else(|| {
                            RedDBError::Internal("temporary cache has no directory".into())
                        })?;
                    let stream = restore_generation(backend, head, dir).map_err(|err| {
                        let _ = std::fs::remove_dir_all(dir);
                        RedDBError::Internal(format!(
                            "serverless generation restore failed: {err}; before that: {why}"
                        ))
                    })?;
                    log_restored(&stream);
                    options.data_path = Some(stream.data_path.clone());
                    options.remote_bootstrap_key = None;
                    Some(stream)
                }
            };
            options.metadata.insert(
                crate::api::EPHEMERAL_RUNTIME_METADATA_KEY.into(),
                "true".into(),
            );
            let waiting = if newer_rows {
                options.metadata.insert(
                    crate::api::UNUSED_LOCAL_DATA_METADATA_KEY.into(),
                    local.display().to_string(),
                );
                format!(
                    ". {} CAN HOLD NEWER CONFIRMED ROWS that are not shown now. The next start \
                     that can write there moves them to a folder next to it",
                    local.display()
                )
            } else {
                String::new()
            };
            lease_files::tell(&format!(
                "started with the remote copy '{}' in a temporary folder: {why}{waiting}",
                head.snapshot_key
            ));
            Ok((false, stream))
        }
        Err(lease_files::Refused::Folder { why, .. } | lease_files::Refused::Start(why)) => {
            Err(RedDBError::Internal(why))
        }
    }
}

fn log_restored(stream: &RestoredStream) {
    tracing::info!(
        target: "reddb::serverless::archive",
        generation_wal_lsn = stream.generation_wal_lsn,
        restored_lsn = stream.last_lsn,
        segments = stream.segments_replayed,
        frames = stream.frames_replayed,
        bytes = stream.bytes_downloaded,
        duration_ms = stream.duration.as_millis() as u64,
        "serverless generation restored"
    );
}

/// Try to start the writer-lease lifecycle if the operator opted in.
/// Returns `Ok(())` when:
///   * `RED_LEASE_REQUIRED` is unset / false, or
///   * the lease was acquired and the refresh thread is running.
///
/// Returns `Err` when the operator asked for a lease and we couldn't
/// get one — the caller should refuse to serve in that case.
pub fn start_lease_loop_if_required(runtime: &RedDBRuntime) -> RedDBResult<()> {
    let mut options = runtime.db().options().clone();
    // This runtime has the folder open itself.
    let plan = prepare_lease_loop(&mut options, false)?;
    if options.remote_bootstrap_key.is_some()
        || plan.as_ref().is_some_and(|plan| plan.restored.is_some())
    {
        return Err(RedDBError::InvalidOperation(
            "serverless snapshot head must be observed before runtime hydration; use the prepared lease boot path"
                .to_string(),
        ));
    }
    start_prepared_lease_loop(runtime, plan)
}

pub fn start_prepared_lease_loop(
    runtime: &RedDBRuntime,
    plan: Option<LeaseBootPlan>,
) -> RedDBResult<()> {
    let Some(plan) = plan else {
        return Ok(());
    };
    // Paged stores publish physical generations plus the archived WAL. A
    // generation head always continues in that mode.
    if let Some(publication) = &plan.snapshot_publication {
        let has_generation = publication
            .observed_head()
            .is_some_and(|head| head.generation.is_some());
        if has_generation || (archive_enabled() && runtime.db().is_paged()) {
            return start_generation_lease_loop(runtime, plan);
        }
    }
    // Existing heads are claimed without re-uploading or re-checkpointing the
    // hydrated database. Only migration to the first head needs a payload.
    let local_snapshot = if plan.initial_snapshot_required {
        Some(runtime.capture_serverless_snapshot()?)
    } else {
        None
    };
    let runtime_for_drain = Arc::downgrade(&runtime.inner);
    let mark_draining: MarkDraining = Arc::new(move || {
        if let Some(inner) = runtime_for_drain.upgrade() {
            inner.lifecycle.mark_draining();
        }
    });
    let term = runtime.current_replication_term();
    let current_term = Arc::new(move || term);
    let mut lifecycle = LeaseLifecycle::new(
        plan.store,
        runtime.write_gate_arc(),
        runtime.audit_log_arc(),
        mark_draining,
        current_term,
        plan.holder_id,
        plan.database_key,
        plan.ttl_ms,
    );
    if let Some(publication) = plan.snapshot_publication {
        let database = runtime.db();
        let snapshot_path = local_snapshot
            .as_ref()
            .map(|snapshot| snapshot.path())
            .or_else(|| database.path())
            .ok_or_else(|| {
                RedDBError::InvalidOperation(
                    "serverless boot requires a persistent local cache".into(),
                )
            })?;
        lifecycle = lifecycle.with_snapshot_publication(publication, snapshot_path);
    }
    let lifecycle = Arc::new(lifecycle);
    lifecycle.try_acquire()?;

    // Stash the lifecycle on the runtime so admin handlers and the
    // refresh thread share one instance. The OnceLock guarantees
    // idempotency — re-entering the boot path (tests, double-init)
    // returns Err and we drop the duplicate.
    let lifecycle_for_runtime = Arc::clone(&lifecycle);
    let _ = runtime.set_lease_lifecycle(lifecycle_for_runtime);

    spawn_refresh_thread(runtime.clone(), lifecycle);
    Ok(())
}

/// Generation mode: attach the WAL archive tap before any write is admitted,
/// publish the first generation when the head has none, claim the head with
/// this boot's stream epoch, then start the archive and refresh loops.
fn start_generation_lease_loop(runtime: &RedDBRuntime, plan: LeaseBootPlan) -> RedDBResult<()> {
    let publication = plan
        .snapshot_publication
        .clone()
        .ok_or_else(|| RedDBError::Internal("generation mode needs a publication store".into()))?;
    if plan.restored.is_none() {
        // Don't upload a whole database for a claim that can't succeed yet.
        let now_ms = crate::utils::now_unix_millis();
        if let Ok(Some(current)) = plan.store.current(&plan.database_key) {
            if !current.is_expired(now_ms) && current.holder_id != plan.holder_id {
                return Err(RedDBError::Internal(format!(
                    "acquire writer lease: {}",
                    LeaseError::Held { current, now_ms }
                )));
            }
        }
    }
    let epoch = publication
        .next_claim_epoch()
        .map_err(|err| RedDBError::Internal(err.to_string()))?;
    let (start_lsn, prev_sha) = match &plan.restored {
        Some(restored) => (restored.last_lsn + 1, restored.last_sha256),
        None => {
            let head = publication.observed_head();
            let start = first_free_lsn(plan.backend.as_ref(), &plan.database_key, head.as_ref())
                .map_err(RedDBError::Internal)?;
            (start, None)
        }
    };
    let config = ServerlessArchiveConfig::from_env();
    let tap = Arc::new(WalArchiveTap::new(
        epoch,
        start_lsn,
        prev_sha,
        config.max_segment_bytes,
    ));
    runtime
        .db()
        .store()
        .attach_wal_archive_tap(Arc::clone(&tap))
        .map_err(|err| RedDBError::Internal(format!("attach WAL archive: {err}")))?;
    let archive = Arc::new(ServerlessWalArchive::new(
        Arc::clone(&plan.backend),
        Arc::clone(&publication),
        tap,
        epoch,
        config,
        start_lsn,
        plan.restored.as_ref(),
    ));
    // A head without a generation (first boot, or a single-file head being
    // migrated) gets one before the claim, and so does one whose archive is
    // behind the local files. It is uploaded before the lease is taken so no
    // object-store transfer runs under the lease lock.
    let initial = if plan.restored.is_none() {
        Some(
            archive
                .stage_and_upload_generation(runtime, epoch, false)?
                .0,
        )
    } else {
        None
    };
    // The restore listed the previous writer's segments before this node
    // held the lease. A writer that flushed more WAL and then released the
    // lease (graceful sleep whose final generation failed) would have those
    // segments ignored forever once this claim starts the stream at
    // `start_lsn`. Re-list under the lease and refuse to claim over them;
    // the next boot restores them.
    let previous_epoch = plan
        .restored
        .as_ref()
        .and_then(|_| publication.observed_head())
        .and_then(|head| head.generation)
        .and_then(|generation| generation.wal_epochs.last().map(|claim| claim.epoch));
    let claim_backend = Arc::clone(&plan.backend);
    let claim_database = plan.database_key.clone();
    let claim_publication = Arc::clone(&publication);
    let claim: ClaimHook = Arc::new(move |lease| {
        if let Some(epoch) = previous_epoch {
            let late = last_archived_lsn(claim_backend.as_ref(), &claim_database, epoch)
                .map_err(|err| format!("before claiming: {err}"))?
                .filter(|last| *last >= start_lsn);
            if let Some(last) = late {
                return Err(format!(
                    "the previous writer archived WAL through stream LSN {last} after this boot \
                     restored through {}; restart to restore it",
                    start_lsn.saturating_sub(1)
                ));
            }
        }
        claim_publication
            .claim_generation_stream(lease, start_lsn, initial.as_ref())
            .map(|_| ())
            .map_err(|err| err.to_string())
    });
    let runtime_for_drain = Arc::downgrade(&runtime.inner);
    let mark_draining: MarkDraining = Arc::new(move || {
        if let Some(inner) = runtime_for_drain.upgrade() {
            inner.lifecycle.mark_draining();
        }
    });
    let term = runtime.current_replication_term();
    let lifecycle = Arc::new(
        LeaseLifecycle::new(
            plan.store,
            runtime.write_gate_arc(),
            runtime.audit_log_arc(),
            mark_draining,
            Arc::new(move || term),
            plan.holder_id,
            plan.database_key,
            plan.ttl_ms,
        )
        .with_claim_hook(claim),
    );
    lifecycle.try_acquire()?;
    archive.attach_lease(Arc::clone(&lifecycle));
    let _ = runtime.set_lease_lifecycle(Arc::clone(&lifecycle));
    runtime.set_serverless_wal_archive(Arc::clone(&archive));
    archive.spawn(runtime.clone());
    spawn_refresh_thread(runtime.clone(), lifecycle);
    Ok(())
}

/// Renew the lease that a promotion took, if the operator asked for leases.
/// Without this it ends after its TTL while the promoted server still writes.
pub(crate) fn keep_promoted_lease(
    runtime: &RedDBRuntime,
    store: Arc<LeaseStore>,
    lease: &WriterLease,
    ttl_ms: u64,
) -> RedDBResult<Option<WriterLease>> {
    if !lease_required() {
        return Ok(None);
    }
    let runtime_for_drain = Arc::downgrade(&runtime.inner);
    let mark_draining: MarkDraining = Arc::new(move || {
        if let Some(inner) = runtime_for_drain.upgrade() {
            inner.lifecycle.mark_draining();
        }
    });
    let term = lease.term;
    let lifecycle = Arc::new(LeaseLifecycle::new(
        store,
        runtime.write_gate_arc(),
        runtime.audit_log_arc(),
        mark_draining,
        Arc::new(move || term),
        lease.holder_id.clone(),
        lease.database_key.clone(),
        ttl_ms,
    ));
    lifecycle.try_acquire()?;
    let kept = lifecycle.current_lease();
    let _ = runtime.set_lease_lifecycle(Arc::clone(&lifecycle));
    spawn_refresh_thread(runtime.clone(), lifecycle);
    Ok(kept)
}

fn spawn_refresh_thread(runtime: RedDBRuntime, lifecycle: Arc<LeaseLifecycle>) {
    // Timer wheel replaces thread::sleep(interval) — wakes exactly when the
    // next refresh is due. Zero CPU during the idle window.
    let wheel = Arc::new(LeaseTimerWheel::new(1));
    wheel.schedule(
        "lease-refresh".to_string(),
        Instant::now() + lifecycle.refresh_delay(),
    );

    let wheel_for_handler = Arc::clone(&wheel);
    let _ = thread::Builder::new()
        .name("reddb-lease-refresh".into())
        .spawn(move || {
            wheel.run_until_shutdown(move |_id| {
                // Keep the lease through drain and final publication. Shutdown
                // releases it only after the last snapshot; a lease-loss path
                // terminates below when refresh fails.
                let phase = runtime.lifecycle().phase();
                if phase == crate::runtime::lifecycle::Phase::Stopped {
                    let _ = lifecycle.release();
                    return false;
                }

                if lifecycle.refresh().is_err() {
                    return false;
                }

                // Reschedule the next refresh.
                wheel_for_handler.schedule(
                    "lease-refresh".to_string(),
                    Instant::now() + lifecycle.refresh_delay(),
                );
                true
            });
        });
}

/// Boot self-test for lease mode: the backend must refuse a PUT whose
/// `If-Match` names a superseded version, and a create-only PUT on an
/// existing key. A backend that silently ignores the precondition (OCI's
/// S3-compatible API does) lets every writer win and cannot fence a lease,
/// so startup fails instead of running unfenced.
pub fn verify_conditional_writes(
    backend: &dyn crate::storage::backend::AtomicRemoteBackend,
    probe_key: &str,
) -> RedDBResult<()> {
    // Transport hiccups are retried; a backend that accepts a stale
    // precondition fails at once. The sentinel is removed either way.
    let mut result = probe_conditional_writes(backend, probe_key);
    for attempt in 1..=2u64 {
        match &result {
            Err(RedDBError::Internal(_)) => {
                std::thread::sleep(std::time::Duration::from_millis(250 * attempt));
                result = probe_conditional_writes(backend, probe_key);
            }
            _ => break,
        }
    }
    let _ = backend.delete(probe_key);
    result
}

fn probe_conditional_writes(
    backend: &dyn crate::storage::backend::AtomicRemoteBackend,
    probe_key: &str,
) -> RedDBResult<()> {
    use crate::storage::backend::{BackendError, ConditionalPut};
    let internal = |err: BackendError| {
        RedDBError::Internal(format!("conditional-write self-test on {probe_key}: {err}"))
    };
    let probe = reddb_file::ServerlessWriterLeaseTempFile::new("cas-probe");
    let write = |tag: &str| {
        probe
            .write_bytes(format!("{tag}-{}", crate::utils::now_unix_nanos()).as_bytes())
            .map_err(|err| RedDBError::Internal(err.to_string()))
    };
    // A concurrent boot may advance the sentinel between our reads; retry.
    for _ in 0..3 {
        write("base")?;
        let base =
            match backend.upload_conditional(probe.path(), probe_key, ConditionalPut::IfAbsent) {
                Ok(version) => version,
                Err(BackendError::PreconditionFailed(_)) => {
                    match backend.object_version(probe_key).map_err(internal)? {
                        Some(version) => version,
                        None => continue,
                    }
                }
                Err(err) => return Err(internal(err)),
            };
        write("next")?;
        match backend.upload_conditional(
            probe.path(),
            probe_key,
            ConditionalPut::IfVersion(base.clone()),
        ) {
            Ok(_) => {}
            Err(BackendError::PreconditionFailed(_)) => continue,
            Err(err) => return Err(internal(err)),
        }
        write("stale")?;
        let stale =
            backend.upload_conditional(probe.path(), probe_key, ConditionalPut::IfVersion(base));
        let duplicate =
            backend.upload_conditional(probe.path(), probe_key, ConditionalPut::IfAbsent);
        let refused = |result: &Result<_, BackendError>| {
            matches!(result, Err(BackendError::PreconditionFailed(_)))
        };
        if refused(&stale) && refused(&duplicate) {
            return Ok(());
        }
        if stale.is_ok() || duplicate.is_ok() {
            return Err(RedDBError::InvalidOperation(format!(
                "RED_LEASE_REQUIRED=true but the remote backend accepted a write whose \
                 precondition no longer held ({probe_key}); it does not enforce If-Match / \
                 If-None-Match and cannot fence a writer lease"
            )));
        }
        // Both failed and at least one failure was not a 412.
        return Err([stale.err(), duplicate.err()]
            .into_iter()
            .flatten()
            .find(|err| !matches!(err, BackendError::PreconditionFailed(_)))
            .map_or_else(
                || {
                    RedDBError::Internal(format!(
                        "conditional-write self-test on {probe_key} failed"
                    ))
                },
                internal,
            ));
    }
    Err(RedDBError::Internal(format!(
        "conditional-write self-test on {probe_key} kept racing another boot"
    )))
}

fn lease_required() -> bool {
    std::env::var("RED_LEASE_REQUIRED")
        .ok()
        .map(|v| {
            let t = v.trim();
            t.eq_ignore_ascii_case("true") || t == "1" || t.eq_ignore_ascii_case("yes")
        })
        .unwrap_or(false)
}

fn lease_ttl_secs() -> u64 {
    std::env::var("RED_LEASE_TTL_SECS")
        .ok()
        .and_then(|s| s.trim().parse::<u64>().ok())
        .filter(|v| *v > 0)
        .unwrap_or(60)
}

fn lease_holder_id() -> String {
    if let Some(explicit) = crate::utils::env_with_file_fallback("RED_LEASE_HOLDER_ID") {
        return explicit;
    }
    let host = std::env::var("HOSTNAME")
        .or_else(|_| std::env::var("HOST"))
        .unwrap_or_else(|_| "unknown-host".to_string());
    format!("{}-{}", host, reddb_file::host::instance_id())
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::storage::backend::{AtomicRemoteBackend as _, RemoteBackend as _};

    /// An S3-compatible API that accepts every conditional write (as OCI's
    /// does) must fail the boot self-test.
    struct IgnoresPreconditions(crate::storage::backend::LocalBackend);

    impl crate::storage::backend::RemoteBackend for IgnoresPreconditions {
        fn name(&self) -> &str {
            "ignores-preconditions"
        }
        fn download(
            &self,
            key: &str,
            path: &std::path::Path,
        ) -> Result<bool, crate::storage::backend::BackendError> {
            self.0.download(key, path)
        }
        fn upload(
            &self,
            path: &std::path::Path,
            key: &str,
        ) -> Result<(), crate::storage::backend::BackendError> {
            self.0.upload(path, key)
        }
        fn exists(&self, key: &str) -> Result<bool, crate::storage::backend::BackendError> {
            self.0.exists(key)
        }
        fn delete(&self, key: &str) -> Result<(), crate::storage::backend::BackendError> {
            self.0.delete(key)
        }
        fn list(&self, prefix: &str) -> Result<Vec<String>, crate::storage::backend::BackendError> {
            self.0.list(prefix)
        }
    }

    impl crate::storage::backend::AtomicRemoteBackend for IgnoresPreconditions {
        fn object_version(
            &self,
            key: &str,
        ) -> Result<
            Option<crate::storage::backend::BackendObjectVersion>,
            crate::storage::backend::BackendError,
        > {
            self.0.object_version(key)
        }
        fn upload_conditional(
            &self,
            path: &std::path::Path,
            key: &str,
            _condition: crate::storage::backend::ConditionalPut,
        ) -> Result<
            crate::storage::backend::BackendObjectVersion,
            crate::storage::backend::BackendError,
        > {
            self.0.upload(path, key)?;
            Ok(self.0.object_version(key)?.expect("object just written"))
        }
        fn delete_conditional(
            &self,
            key: &str,
            _condition: crate::storage::backend::ConditionalDelete,
        ) -> Result<(), crate::storage::backend::BackendError> {
            self.0.delete(key)
        }
    }

    #[test]
    fn conditional_write_self_test_accepts_cas_and_rejects_ignored_preconditions() {
        let root = tempfile::tempdir().unwrap();
        let key = root.path().join("leases/db.cas-probe");
        let key = key.to_string_lossy();
        verify_conditional_writes(&crate::storage::backend::LocalBackend, &key)
            .expect("a CAS backend passes, on first boot and again later");
        verify_conditional_writes(&crate::storage::backend::LocalBackend, &key)
            .expect("an existing sentinel is reused");
        let ignoring = IgnoresPreconditions(crate::storage::backend::LocalBackend);
        let err = verify_conditional_writes(&ignoring, &key).expect_err("must refuse");
        assert!(err.to_string().contains("cannot fence"), "{err}");
    }

    #[test]
    fn lease_required_parses_truthy_values() {
        unsafe {
            std::env::set_var("RED_LEASE_REQUIRED", "true");
        }
        assert!(lease_required());
        unsafe {
            std::env::set_var("RED_LEASE_REQUIRED", "1");
        }
        assert!(lease_required());
        unsafe {
            std::env::set_var("RED_LEASE_REQUIRED", "yes");
        }
        assert!(lease_required());
        unsafe {
            std::env::set_var("RED_LEASE_REQUIRED", "false");
        }
        assert!(!lease_required());
        unsafe {
            std::env::remove_var("RED_LEASE_REQUIRED");
        }
        assert!(!lease_required());
    }

    #[test]
    fn ttl_defaults_to_60_when_unset() {
        unsafe {
            std::env::remove_var("RED_LEASE_TTL_SECS");
        }
        assert_eq!(lease_ttl_secs(), 60);
    }

    #[test]
    fn ttl_rejects_zero_and_negative() {
        unsafe {
            std::env::set_var("RED_LEASE_TTL_SECS", "0");
        }
        assert_eq!(lease_ttl_secs(), 60);
        unsafe {
            std::env::set_var("RED_LEASE_TTL_SECS", "abc");
        }
        assert_eq!(lease_ttl_secs(), 60);
        unsafe {
            std::env::set_var("RED_LEASE_TTL_SECS", "30");
        }
        assert_eq!(lease_ttl_secs(), 30);
        unsafe {
            std::env::remove_var("RED_LEASE_TTL_SECS");
        }
    }

    #[test]
    fn holder_id_falls_back_when_no_env() {
        unsafe {
            std::env::remove_var("RED_LEASE_HOLDER_ID");
        }
        let id = lease_holder_id();
        assert!(id.contains('-'));
        assert!(!id.is_empty());
    }

    #[test]
    fn holder_id_uses_explicit_when_set() {
        unsafe {
            std::env::set_var("RED_LEASE_HOLDER_ID", "explicit-writer-1");
        }
        assert_eq!(lease_holder_id(), "explicit-writer-1");
        unsafe {
            std::env::remove_var("RED_LEASE_HOLDER_ID");
        }
    }
}
