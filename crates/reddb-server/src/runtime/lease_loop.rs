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
//!     Default `leases/`.

use std::sync::Arc;
use std::thread;
use std::time::Instant;

use crate::api::{RedDBError, RedDBResult};
use crate::replication::lease::LeaseStore;
use crate::runtime::lease_lifecycle::{ClaimHook, LeaseLifecycle, MarkDraining};
use crate::runtime::lease_timer_wheel::LeaseTimerWheel;
use crate::runtime::serverless_snapshot_publication::SnapshotPublicationStore;
use crate::runtime::serverless_wal_archive::{
    archive_enabled, restore_generation, RestoredStream, ServerlessArchiveConfig,
    ServerlessWalArchive,
};
use crate::runtime::RedDBRuntime;
use crate::storage::unified::store::WalArchiveTap;

pub struct LeaseBootPlan {
    store: Arc<LeaseStore>,
    backend: Arc<dyn crate::storage::backend::AtomicRemoteBackend>,
    snapshot_publication: Option<Arc<SnapshotPublicationStore>>,
    /// Generation restored before the runtime opened (generation heads).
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
    if !lease_required() {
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
    let prefix = std::env::var("RED_LEASE_PREFIX")
        .ok()
        .filter(|value| !value.trim().is_empty())
        .unwrap_or_else(|| "leases/".to_string());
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
    options.remote_bootstrap_key = snapshot_publication
        .as_ref()
        .map(|publication| publication.observe_for_boot())
        .transpose()
        .map_err(|err| RedDBError::Internal(err.to_string()))?
        .flatten();
    let generation_head = snapshot_publication
        .as_ref()
        .and_then(|publication| publication.observed_head())
        .filter(|head| head.generation.is_some());
    let mut restored = None;
    if let Some(head) = generation_head {
        if !archive_enabled() {
            return Err(RedDBError::InvalidOperation(
                "the serverless head points at a physical generation; \
                 RED_SERVERLESS_WAL_ARCHIVE=false cannot hydrate it"
                    .into(),
            ));
        }
        // Rebuild the generation and its archived WAL in an isolated cache;
        // normal crash recovery replays the WAL when the runtime opens it.
        let cache = crate::api::RedDBOptions::temporary();
        let dir = cache
            .data_path
            .as_deref()
            .and_then(std::path::Path::parent)
            .ok_or_else(|| RedDBError::Internal("temporary cache has no directory".into()))?
            .to_path_buf();
        let stream = restore_generation(backend.as_ref(), &head, &dir).map_err(|err| {
            RedDBError::Internal(format!("serverless generation restore failed: {err}"))
        })?;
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
        options.data_path = Some(stream.data_path.clone());
        options.metadata.insert(
            crate::api::EPHEMERAL_RUNTIME_METADATA_KEY.into(),
            "true".into(),
        );
        options.remote_bootstrap_key = None;
        restored = Some(stream);
    } else if options.remote_bootstrap_key.is_some()
        && options.storage_profile.deploy_profile != crate::storage::DeployProfile::Embedded
    {
        // Operational caches have WAL and metadata siblings. Hydrate into an
        // isolated boot directory so an old local WAL cannot replay over the
        // authoritative snapshot. Reuse the existing ephemeral cleanup owner.
        let cache = crate::api::RedDBOptions::in_memory();
        options.data_path = cache.data_path;
        options.metadata.insert(
            crate::api::EPHEMERAL_RUNTIME_METADATA_KEY.into(),
            "true".into(),
        );
    }
    let initial_snapshot_required = snapshot_publication.is_some()
        && options.remote_bootstrap_key.is_none()
        && restored.is_none();
    Ok(Some(LeaseBootPlan {
        store: Arc::new(LeaseStore::new(backend.clone()).with_prefix(prefix)),
        backend,
        snapshot_publication,
        restored,
        holder_id: lease_holder_id(),
        database_key,
        ttl_ms: lease_ttl_secs() * 1000,
        initial_snapshot_required,
    }))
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
    let plan = prepare_lease_loop_if_required(&mut options)?;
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
    // restored generation head always continues in that mode.
    if plan.snapshot_publication.is_some()
        && (plan.restored.is_some() || (archive_enabled() && runtime.db().is_paged()))
    {
        return start_generation_lease_loop(runtime, plan);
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
    let epoch = publication
        .next_claim_epoch()
        .map_err(|err| RedDBError::Internal(err.to_string()))?;
    let (start_lsn, prev_sha) = plan
        .restored
        .as_ref()
        .map(|restored| (restored.last_lsn + 1, restored.last_sha256))
        .unwrap_or((1, None));
    let tap = Arc::new(WalArchiveTap::new(epoch, start_lsn, prev_sha));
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
        ServerlessArchiveConfig::from_env(),
        plan.restored.as_ref(),
    ));
    // A head without a generation (first boot, or a single-file head being
    // migrated) gets one before the claim. It is uploaded before the lease
    // is taken so no object-store transfer runs under the lease lock.
    let initial = if plan.restored.is_none() {
        Some(archive.stage_and_upload_generation(runtime, epoch)?.0)
    } else {
        None
    };
    let claim_publication = Arc::clone(&publication);
    let claim: ClaimHook = Arc::new(move |lease| {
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
    format!("{}-{}", host, std::process::id())
}

#[cfg(test)]
mod tests {
    use super::*;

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
