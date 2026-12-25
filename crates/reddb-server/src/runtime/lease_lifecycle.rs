//! Serverless writer-lease state machine.
//!
//! Single owner of the `{acquire, refresh, refresh_failed, lost_race,
//! release}` transitions. Centralises the side-effects that must
//! happen together so the `WriteGate` lease state and the
//! `AuditLogger` lease/* records can never drift out of sync.
//!
//! Before this module those transitions lived inline in
//! `lease_loop::spawn_refresh_thread` and in
//! `handlers_admin::handle_admin_failover_promote`, with each
//! caller manually pairing `write_gate.set_lease_state(...)` and
//! `audit_log.record("lease/...")`. Four call sites, four chances
//! for drift.
//!
//! Test surface:
//!   * Construct with stand-alone `WriteGate` + `AuditLogger`.
//!   * Inject a `MarkDraining` callback (production wires it to
//!     `Lifecycle::mark_draining`).
//!   * Drive transitions; assert gate state + audit lines together.

use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::api::{RedDBError, RedDBResult};
use crate::replication::lease::{LeaseError, LeaseStore, WriterLease};
use crate::runtime::audit_log::{
    AuditAuthSource, AuditEvent, AuditFieldEscaper, AuditLogger, Outcome,
};
use crate::runtime::serverless_snapshot_publication::SnapshotPublicationError;
use crate::runtime::write_gate::{LeaseGateState, WriteGate};
use crate::storage::backend::try_again;

/// Pauses between the tries of one refresh. Each is twice the one before.
const FIRST_REFRESH_PAUSE: Duration = Duration::from_millis(50);
const LONGEST_REFRESH_PAUSE: Duration = Duration::from_secs(1);

/// Callback the lifecycle uses to ask the surrounding runtime to
/// drain when the lease is lost. Production wires it to
/// `Lifecycle::mark_draining`. Tests pass a recorder.
pub type MarkDraining = Arc<dyn Fn() + Send + Sync>;
pub type CurrentTerm = Arc<dyn Fn() -> u64 + Send + Sync>;
/// Claims the publication head right after the lease is acquired. Generation
/// mode installs one so the claim also records WAL stream ownership.
pub type ClaimHook = Arc<dyn Fn(&WriterLease) -> Result<(), String> + Send + Sync>;

/// Drives the serverless writer lease for one database key.
///
/// Owns the `WriterLease` snapshot, the `LeaseStore` it talks to,
/// and the side-effect channels (`WriteGate`, `AuditLogger`,
/// `MarkDraining`). All transitions go through methods on this
/// struct so the gate/audit pair stays consistent.
pub struct LeaseLifecycle {
    store: Arc<LeaseStore>,
    write_gate: Arc<WriteGate>,
    audit_log: Arc<AuditLogger>,
    mark_draining: MarkDraining,
    current_term: CurrentTerm,
    holder_id: String,
    database_key: String,
    ttl_ms: u64,
    current: Mutex<Option<WriterLease>>,
    transition: Mutex<()>,
    snapshot_publication:
        Option<Arc<crate::runtime::serverless_snapshot_publication::SnapshotPublicationStore>>,
    initial_snapshot_path: Option<PathBuf>,
    claim_hook: Option<ClaimHook>,
}

impl LeaseLifecycle {
    pub fn new(
        store: Arc<LeaseStore>,
        write_gate: Arc<WriteGate>,
        audit_log: Arc<AuditLogger>,
        mark_draining: MarkDraining,
        current_term: CurrentTerm,
        holder_id: String,
        database_key: String,
        ttl_ms: u64,
    ) -> Self {
        write_gate.set_lease_state(LeaseGateState::NotHeld);
        // A refresh starts with two thirds of the lease left. A store that
        // doesn't answer must leave time for another try.
        let limit = Duration::from_millis(ttl_ms / 6).max(Duration::from_secs(1));
        Self {
            store: store.with_request_limit(limit),
            write_gate,
            audit_log,
            mark_draining,
            current_term,
            holder_id,
            database_key,
            ttl_ms,
            current: Mutex::new(None),
            transition: Mutex::new(()),
            snapshot_publication: None,
            initial_snapshot_path: None,
            claim_hook: None,
        }
    }

    /// Replace the single-file snapshot claim with `hook`.
    pub fn with_claim_hook(mut self, hook: ClaimHook) -> Self {
        self.claim_hook = Some(hook);
        self
    }

    /// Whether the local lease is held right now (deadline included).
    pub fn is_held(&self) -> bool {
        self.write_gate.lease_state() == LeaseGateState::Held
    }

    pub fn with_snapshot_publication(
        mut self,
        publication: Arc<crate::runtime::serverless_snapshot_publication::SnapshotPublicationStore>,
        initial_snapshot_path: impl Into<PathBuf>,
    ) -> Self {
        self.snapshot_publication = Some(publication);
        self.initial_snapshot_path = Some(initial_snapshot_path.into());
        self
    }

    pub fn holder_id(&self) -> &str {
        &self.holder_id
    }

    pub fn database_key(&self) -> &str {
        &self.database_key
    }

    pub fn ttl_ms(&self) -> u64 {
        self.ttl_ms
    }

    pub(crate) fn refresh_delay(&self) -> Duration {
        self.write_gate.lease_remaining() / 3
    }

    pub fn current_lease(&self) -> Option<WriterLease> {
        self.current.lock().expect("poisoned lease mutex").clone()
    }

    /// Acquire the writer lease and flip the gate to `Held`. Audit
    /// line records the outcome (ok / err) either way.
    pub fn try_acquire(&self) -> RedDBResult<()> {
        let _transition = self.transition.lock().expect("poisoned lease transition");
        self.write_gate.set_lease_state(LeaseGateState::NotHeld);
        // Refuse a TTL that can't work before the store has the lease.
        self.request_deadline()?;
        // If a failed try arrived, the next one finds this holder.
        let acquired = try_again(is_backend_error, || {
            let asked_at = Instant::now();
            let term = (self.current_term)();
            self.store
                .try_acquire_for_term(&self.database_key, &self.holder_id, self.ttl_ms, term)
                .map(|lease| (lease, asked_at))
        });
        match acquired {
            Ok((lease, asked_at)) => {
                let deadline = self.deadline_from(asked_at)?;
                let claim = if let Some(hook) = &self.claim_hook {
                    hook(&lease)
                } else {
                    Ok(())
                };
                if let Err(err) = claim {
                    let _ = release_in_store(&self.store, &lease);
                    self.audit_log.record_event(
                        AuditEvent::builder("lease/acquire")
                            .principal(self.holder_id.clone())
                            .source(AuditAuthSource::System)
                            .resource(self.database_key.clone())
                            .outcome(Outcome::Error)
                            .field(AuditFieldEscaper::field("error", err.clone()))
                            .build(),
                    );
                    return Err(RedDBError::ReadOnly(format!(
                        "writer lease acquired but generation head claim failed: {err}"
                    )));
                }
                if let Some(publication) = &self.snapshot_publication {
                    let local_snapshot =
                        self.initial_snapshot_path.as_deref().ok_or_else(|| {
                            RedDBError::Internal(
                                "snapshot publication configured without a local snapshot path"
                                    .to_string(),
                            )
                        })?;
                    if let Err(err) = publication.claim(&lease, local_snapshot) {
                        let _ = release_in_store(&self.store, &lease);
                        self.audit_log.record_event(
                            AuditEvent::builder("lease/acquire")
                                .principal(self.holder_id.clone())
                                .source(AuditAuthSource::System)
                                .resource(self.database_key.clone())
                                .outcome(Outcome::Error)
                                .field(AuditFieldEscaper::field("error", err.to_string()))
                                .build(),
                        );
                        return Err(RedDBError::ReadOnly(format!(
                            "writer lease acquired but snapshot head claim failed: {err}"
                        )));
                    }
                }
                if Instant::now() >= deadline {
                    self.on_refresh_lost("acquire response arrived after the local lease deadline");
                    return Err(RedDBError::ReadOnly(
                        "writer lease expired during acquire".into(),
                    ));
                }
                *self.current.lock().expect("poisoned lease mutex") = Some(lease.clone());
                self.write_gate.grant_lease_until(deadline);
                self.audit_log.record_event(
                    AuditEvent::builder("lease/acquire")
                        .principal(self.holder_id.clone())
                        .source(AuditAuthSource::System)
                        .resource(self.database_key.clone())
                        .outcome(Outcome::Success)
                        .field(AuditFieldEscaper::field(
                            "generation",
                            lease.generation as i64,
                        ))
                        .field(AuditFieldEscaper::field("term", lease.term as i64))
                        .field(AuditFieldEscaper::field("ttl_ms", self.ttl_ms))
                        .build(),
                );
                Ok(())
            }
            Err(err) => {
                self.audit_log.record_event(
                    AuditEvent::builder("lease/acquire")
                        .principal(self.holder_id.clone())
                        .source(AuditAuthSource::System)
                        .resource(self.database_key.clone())
                        .outcome(Outcome::Error)
                        .field(AuditFieldEscaper::field("error", err.to_string()))
                        .build(),
                );
                Err(RedDBError::Internal(format!("acquire writer lease: {err}")))
            }
        }
    }

    /// Publish a checkpoint through the generation-fenced immutable-snapshot
    /// protocol. Returns `Ok(false)` for lease-only lifecycles that have no
    /// publication store attached.
    pub fn publish_snapshot(
        &self,
        prepare_snapshot: impl FnOnce() -> RedDBResult<reddb_file::ServerlessWriterLeaseTempFile>,
    ) -> RedDBResult<bool> {
        let Some(publication) = &self.snapshot_publication else {
            return Ok(false);
        };
        // Hold the transition lock only to read a consistent lease. Capture
        // and upload run without it so lease refresh never waits on object
        // storage: a long upload must not cost the writer its lease. The
        // head CAS inside `publish` is the fence against a successor.
        let lease = self.held_lease_for_publication()?;
        let local_snapshot = prepare_snapshot()?;
        match publication.publish(&lease, local_snapshot.path()) {
            Ok(()) => Ok(true),
            Err(err @ SnapshotPublicationError::Fenced(_)) => {
                self.mark_publication_fenced(&err.to_string());
                Err(RedDBError::ReadOnly(format!(
                    "writer snapshot publication lost its fence: {err}"
                )))
            }
            // Nobody else has the head. The remote copy stays as old as it
            // was, and the next checkpoint publishes again.
            Err(err) => {
                tracing::warn!(
                    target: "reddb::serverless::lease",
                    error = %err,
                    database_key = %self.database_key,
                    "snapshot publication failed; the server keeps its lease"
                );
                Err(RedDBError::Internal(err.to_string()))
            }
        }
    }

    /// Snapshot of the held lease for a publication, or `ReadOnly` when the
    /// local deadline already passed. Never held across an upload.
    pub fn held_lease_for_publication(&self) -> RedDBResult<WriterLease> {
        let _transition = self.transition.lock().expect("poisoned lease transition");
        if self.write_gate.lease_state() != LeaseGateState::Held {
            self.on_refresh_lost("local writer lease expired before snapshot publication");
            return Err(RedDBError::ReadOnly(
                "writer lease expired before snapshot publication".to_string(),
            ));
        }
        self.current
            .lock()
            .expect("poisoned lease mutex")
            .clone()
            .ok_or_else(|| {
                RedDBError::ReadOnly(
                    "snapshot publication requires an acquired writer lease".to_string(),
                )
            })
    }

    /// A publication lost its fence (a successor claimed the head): give up
    /// the lease locally, exactly as a failed refresh does.
    pub fn mark_publication_fenced(&self, reason: &str) {
        let _transition = self.transition.lock().expect("poisoned lease transition");
        self.on_refresh_lost(reason);
    }

    /// Refresh the held lease. On success, updates the in-memory
    /// snapshot and returns `Ok(())`. A backend error doesn't say that
    /// somebody else has the lease, so the refresh is tried again until
    /// the local deadline of the lease. When the lease is lost or the
    /// deadline comes, flips the gate to `NotHeld`, audits `lease/lost`,
    /// asks the runtime to drain, and returns `Err`.
    ///
    /// The refresh thread should treat `Err` as terminal and exit
    /// — re-acquiring after a loss could race a freshly promoted
    /// writer.
    pub fn refresh(&self) -> RedDBResult<()> {
        let mut pause = FIRST_REFRESH_PAUSE;
        while !self.try_refresh(pause)? {
            // Without the transition lock, so a stop doesn't wait for this.
            std::thread::sleep(pause);
            pause = (pause * 2).min(LONGEST_REFRESH_PAUSE);
        }
        Ok(())
    }

    /// `Ok(false)`: the backend failed, and the lease is still valid after
    /// `pause`.
    fn try_refresh(&self, pause: Duration) -> RedDBResult<bool> {
        let _transition = self.transition.lock().expect("poisoned lease transition");
        let deadline = self.request_deadline()?;
        let snapshot = match self.current.lock().expect("poisoned lease mutex").clone() {
            Some(lease) => lease,
            None => {
                return Err(RedDBError::Internal(
                    "refresh called without an acquired lease".to_string(),
                ));
            }
        };
        if self.write_gate.lease_state() != LeaseGateState::Held {
            self.on_refresh_lost("local writer lease deadline expired");
            return Err(RedDBError::ReadOnly(
                "writer lease expired before refresh".into(),
            ));
        }
        let term = (self.current_term)();
        match self.store.refresh_for_term(&snapshot, self.ttl_ms, term) {
            Ok(updated) => {
                if Instant::now() >= deadline {
                    self.on_refresh_lost("refresh response arrived after the local lease deadline");
                    return Err(RedDBError::ReadOnly(
                        "writer lease expired during refresh".into(),
                    ));
                }
                *self.current.lock().expect("poisoned lease mutex") = Some(updated);
                self.write_gate.grant_lease_until(deadline);
                Ok(true)
            }
            Err(LeaseError::Backend(err)) if self.write_gate.lease_remaining() > pause => {
                tracing::warn!(
                    target: "reddb::serverless::lease",
                    error = %err,
                    holder = %self.holder_id,
                    database_key = %self.database_key,
                    remaining_ms = self.write_gate.lease_remaining().as_millis() as u64,
                    "lease refresh failed; trying again while the lease is valid"
                );
                Ok(false)
            }
            Err(err) => {
                self.on_refresh_lost(err);
                Err(RedDBError::Internal("writer lease lost".to_string()))
            }
        }
    }

    /// Everything the local files hold is in the last published snapshot, and
    /// no write can follow. A later takeover then replaces them without a copy.
    pub(crate) fn note_clean_stop(&self) {
        let Some(publication) = &self.snapshot_publication else {
            return;
        };
        if let Err(err) = publication.note_clean_stop(None) {
            // Without the note the files count as changed and are kept.
            tracing::warn!(
                target: "reddb::serverless::lease",
                error = %err,
                "could not note the clean stop next to the local data"
            );
        }
    }

    /// Release the held lease and flip the gate to `NotHeld`. Best-
    /// effort: a backend failure is logged but does not propagate
    /// — shutdown should not block on a remote release.
    pub fn release(&self) -> RedDBResult<()> {
        let _transition = self.transition.lock().expect("poisoned lease transition");
        // Revoke local admission before a potentially slow backend release.
        self.write_gate.set_lease_state(LeaseGateState::NotHeld);
        let snapshot = match self.current.lock().expect("poisoned lease mutex").take() {
            Some(lease) => lease,
            None => {
                // Idempotent: already released. Make sure the gate is
                // closed in case a previous transition didn't run.
                self.write_gate.set_lease_state(LeaseGateState::NotHeld);
                return Ok(());
            }
        };
        let result = release_in_store(&self.store, &snapshot);
        self.write_gate.set_lease_state(LeaseGateState::NotHeld);
        match result {
            Ok(()) => {
                self.audit_log.record_event(
                    AuditEvent::builder("lease/release")
                        .principal(self.holder_id.clone())
                        .source(AuditAuthSource::System)
                        .resource(self.database_key.clone())
                        .outcome(Outcome::Success)
                        .build(),
                );
                Ok(())
            }
            Err(err) => {
                self.audit_log.record_event(
                    AuditEvent::builder("lease/release")
                        .principal(self.holder_id.clone())
                        .source(AuditAuthSource::System)
                        .resource(self.database_key.clone())
                        .outcome(Outcome::Error)
                        .field(AuditFieldEscaper::field("error", err.to_string()))
                        .build(),
                );
                tracing::warn!(
                    target: "reddb::serverless::lease",
                    error = %err,
                    "lease release on shutdown failed"
                );
                Ok(())
            }
        }
    }

    fn request_deadline(&self) -> RedDBResult<Instant> {
        self.deadline_from(Instant::now())
    }

    /// End of a lease whose request was sent at `asked_at`.
    fn deadline_from(&self, asked_at: Instant) -> RedDBResult<Instant> {
        // Charge all backend latency against the lease, including a delayed
        // response; using response time would incorrectly extend ownership.
        // The backend expiry is truncated to whole wall-clock milliseconds.
        // Subtract its quantization so our precise clock never grants longer.
        let ttl = self
            .ttl_ms
            .checked_sub(1)
            .filter(|ttl| *ttl > 0)
            .ok_or_else(|| {
                RedDBError::InvalidOperation("writer lease TTL must exceed 1 ms".into())
            })?;
        asked_at
            .checked_add(Duration::from_millis(ttl))
            .ok_or_else(|| RedDBError::InvalidOperation("writer lease TTL is too large".into()))
    }

    fn on_refresh_lost(&self, err: impl std::fmt::Display) {
        tracing::error!(
            target: "reddb::serverless::lease",
            error = %err,
            holder = %self.holder_id,
            database_key = %self.database_key,
            "lease refresh failed; flipping to NotHeld + drain"
        );
        *self.current.lock().expect("poisoned lease mutex") = None;
        self.write_gate.set_lease_state(LeaseGateState::NotHeld);
        self.audit_log.record_event(
            AuditEvent::builder("lease/lost")
                .principal(self.holder_id.clone())
                .source(AuditAuthSource::System)
                .resource(self.database_key.clone())
                .outcome(Outcome::Error)
                .field(AuditFieldEscaper::field("error", err.to_string()))
                .build(),
        );
        (self.mark_draining)();
    }
}

fn is_backend_error(err: &LeaseError) -> bool {
    matches!(err, LeaseError::Backend(_))
}

/// Until the lease is gone, no other server can start.
fn release_in_store(store: &LeaseStore, lease: &WriterLease) -> Result<(), LeaseError> {
    let mut asked = false;
    try_again(is_backend_error, || {
        let result = store.release(lease);
        let arrived_before =
            asked && matches!(&result, Err(LeaseError::Stale { observed: None, .. }));
        asked = true;
        if arrived_before {
            Ok(())
        } else {
            result
        }
    })
}

/// Admin-driven failover promotion: acquire the writer lease as a
/// stand-alone action without flipping the local gate. The instance
/// stays a `Replica` until the operator restarts it as primary; the
/// gate flip is deliberately left out so an unintended promotion
/// can't accept writes mid-process.
///
/// Audited under `admin/failover/promote` regardless of outcome.
pub fn admin_promote_lease(
    store: &LeaseStore,
    audit_log: &AuditLogger,
    database_key: &str,
    holder_id: &str,
    ttl_ms: u64,
    term: u64,
) -> Result<WriterLease, LeaseError> {
    let acquired = try_again(is_backend_error, || {
        store.try_acquire_for_term(database_key, holder_id, ttl_ms, term)
    });
    match acquired {
        Ok(lease) => {
            audit_log.record_event(
                AuditEvent::builder("admin/failover/promote")
                    .principal(lease.holder_id.clone())
                    .source(AuditAuthSource::System)
                    .resource(database_key.to_string())
                    .outcome(Outcome::Success)
                    .field(AuditFieldEscaper::field(
                        "holder_id",
                        lease.holder_id.clone(),
                    ))
                    .field(AuditFieldEscaper::field(
                        "generation",
                        lease.generation as i64,
                    ))
                    .field(AuditFieldEscaper::field("term", lease.term as i64))
                    .field(AuditFieldEscaper::field("ttl_ms", ttl_ms))
                    .build(),
            );
            Ok(lease)
        }
        Err(err) => {
            audit_log.record_event(
                AuditEvent::builder("admin/failover/promote")
                    .principal(holder_id.to_string())
                    .source(AuditAuthSource::System)
                    .resource(database_key.to_string())
                    .outcome(Outcome::Error)
                    .field(AuditFieldEscaper::field("error", err.to_string()))
                    .build(),
            );
            Err(err)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::RedDBOptions;
    use crate::storage::backend::{
        AtomicRemoteBackend, BackendError, BackendObjectVersion, ConditionalDelete, ConditionalPut,
        LocalBackend, RemoteBackend,
    };
    use std::collections::VecDeque;
    use std::path::{Path, PathBuf};
    use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

    fn temp_prefix(tag: &str) -> PathBuf {
        let mut p = PathBuf::from(std::env::temp_dir());
        p.push(format!(
            "reddb-lease-lifecycle-{tag}-{}-{}",
            std::process::id(),
            crate::utils::now_unix_nanos(),
        ));
        std::fs::create_dir_all(&p).unwrap();
        p
    }

    fn build_lifecycle(
        tag: &str,
    ) -> (
        Arc<LeaseLifecycle>,
        Arc<WriteGate>,
        Arc<AuditLogger>,
        Arc<AtomicUsize>,
        PathBuf,
    ) {
        let (lifecycle, write_gate, audit_log, drain_counter, _current_term, prefix) =
            build_lifecycle_with_term(tag, 1);
        (lifecycle, write_gate, audit_log, drain_counter, prefix)
    }

    fn build_lifecycle_with_term(
        tag: &str,
        initial_term: u64,
    ) -> (
        Arc<LeaseLifecycle>,
        Arc<WriteGate>,
        Arc<AuditLogger>,
        Arc<AtomicUsize>,
        Arc<AtomicU64>,
        PathBuf,
    ) {
        let prefix = temp_prefix(tag);
        let store = Arc::new(
            LeaseStore::new(Arc::new(LocalBackend))
                .with_prefix(prefix.to_string_lossy().to_string()),
        );
        let mut opts = RedDBOptions::default();
        opts.read_only = false;
        let write_gate = Arc::new(WriteGate::from_options(&opts));
        let audit_log = Arc::new(AuditLogger::for_data_path(&prefix.join("data.rdb")));
        let drain_counter = Arc::new(AtomicUsize::new(0));
        let drain_counter_clone = Arc::clone(&drain_counter);
        let mark_draining: MarkDraining = Arc::new(move || {
            drain_counter_clone.fetch_add(1, Ordering::SeqCst);
        });
        let current_term_value = Arc::new(AtomicU64::new(initial_term));
        let current_term_clone = Arc::clone(&current_term_value);
        let current_term: CurrentTerm = Arc::new(move || current_term_clone.load(Ordering::SeqCst));
        let lifecycle = Arc::new(LeaseLifecycle::new(
            store,
            Arc::clone(&write_gate),
            Arc::clone(&audit_log),
            mark_draining,
            current_term,
            "writer-1".to_string(),
            "main".to_string(),
            60_000,
        ));
        (
            lifecycle,
            write_gate,
            audit_log,
            drain_counter,
            current_term_value,
            prefix,
        )
    }

    /// What happens to one lease write.
    enum Write {
        /// It doesn't arrive.
        Lost,
        /// It arrives, its answer doesn't.
        AnswerLost,
        /// It arrives just before the next one.
        Late,
        /// It doesn't arrive, and another server takes the lease.
        LostToAnother,
    }

    /// A folder as a store that can be reached badly.
    #[derive(Default)]
    struct BadLine {
        /// Reads that fail from now on.
        failing_reads: AtomicUsize,
        reads: AtomicUsize,
        writes: Mutex<VecDeque<Write>>,
        /// Deletes that arrive, but whose answer doesn't.
        unanswered_deletes: AtomicUsize,
        late: Mutex<Option<(Vec<u8>, ConditionalPut)>>,
    }

    fn no_answer<T>() -> Result<T, BackendError> {
        Err(BackendError::Transport("no answer".into()))
    }

    impl RemoteBackend for BadLine {
        fn name(&self) -> &str {
            "bad-line"
        }
        fn download(&self, key: &str, path: &Path) -> Result<bool, BackendError> {
            LocalBackend.download(key, path)
        }
        fn upload(&self, path: &Path, key: &str) -> Result<(), BackendError> {
            LocalBackend.upload(path, key)
        }
        fn exists(&self, key: &str) -> Result<bool, BackendError> {
            LocalBackend.exists(key)
        }
        fn delete(&self, key: &str) -> Result<(), BackendError> {
            LocalBackend.delete(key)
        }
        fn list(&self, prefix: &str) -> Result<Vec<String>, BackendError> {
            LocalBackend.list(prefix)
        }
    }

    impl AtomicRemoteBackend for BadLine {
        fn object_version(&self, key: &str) -> Result<Option<BackendObjectVersion>, BackendError> {
            self.reads.fetch_add(1, Ordering::SeqCst);
            let fails = self
                .failing_reads
                .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                    left.checked_sub(1)
                })
                .is_ok();
            if fails {
                return no_answer();
            }
            LocalBackend.object_version(key)
        }
        fn upload_conditional(
            &self,
            path: &Path,
            key: &str,
            condition: ConditionalPut,
        ) -> Result<BackendObjectVersion, BackendError> {
            let late = self.late.lock().unwrap().take();
            if let Some((bytes, condition)) = late {
                let earlier = path.with_extension("late");
                std::fs::write(&earlier, bytes).unwrap();
                LocalBackend
                    .upload_conditional(&earlier, key, condition)
                    .expect("the late write is still valid");
                std::fs::remove_file(earlier).unwrap();
            }
            let write = self.writes.lock().unwrap().pop_front();
            match write {
                None => LocalBackend.upload_conditional(path, key, condition),
                Some(Write::Lost) => no_answer(),
                Some(Write::AnswerLost) => {
                    LocalBackend.upload_conditional(path, key, condition)?;
                    no_answer()
                }
                Some(Write::Late) => {
                    let bytes = std::fs::read(path).unwrap();
                    *self.late.lock().unwrap() = Some((bytes, condition));
                    no_answer()
                }
                Some(Write::LostToAnother) => {
                    let ours = std::fs::read(path).unwrap();
                    let mut lease = reddb_file::decode_serverless_writer_lease_json(&ours).unwrap();
                    lease.holder_id = "writer-2".to_string();
                    lease.generation += 1;
                    let theirs = reddb_file::encode_serverless_writer_lease_json(&lease).unwrap();
                    std::fs::write(path, theirs).unwrap();
                    LocalBackend.upload_conditional(path, key, condition)?;
                    no_answer()
                }
            }
        }
        fn delete_conditional(
            &self,
            key: &str,
            condition: ConditionalDelete,
        ) -> Result<(), BackendError> {
            LocalBackend.delete_conditional(key, condition)?;
            let unanswered = self
                .unanswered_deletes
                .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                    left.checked_sub(1)
                })
                .is_ok();
            if unanswered {
                return no_answer();
            }
            Ok(())
        }
    }

    struct OnBadLine {
        lifecycle: Arc<LeaseLifecycle>,
        line: Arc<BadLine>,
        gate: Arc<WriteGate>,
        drained: Arc<AtomicUsize>,
        prefix: PathBuf,
    }

    /// A server that has the lease, before anything goes wrong.
    fn on_bad_line(tag: &str, ttl_ms: u64) -> OnBadLine {
        let (mut lifecycle, gate, _audit, drained, prefix) = build_lifecycle(tag);
        let line = Arc::new(BadLine::default());
        let owned = Arc::get_mut(&mut lifecycle).expect("test owns the lifecycle");
        owned.store = Arc::new(
            LeaseStore::new(Arc::clone(&line) as Arc<dyn AtomicRemoteBackend>)
                .with_prefix(prefix.to_string_lossy().to_string()),
        );
        owned.ttl_ms = ttl_ms;
        lifecycle.try_acquire().expect("acquire");
        line.reads.store(0, Ordering::SeqCst);
        OnBadLine {
            lifecycle,
            line,
            gate,
            drained,
            prefix,
        }
    }

    impl OnBadLine {
        fn assert_kept(&self) {
            assert_eq!(self.gate.lease_state(), LeaseGateState::Held);
            assert_eq!(self.drained.load(Ordering::SeqCst), 0);
            let published = self.lifecycle.store.current("main").expect("read");
            assert_eq!(published, self.lifecycle.current_lease());
            assert_eq!(published.expect("a lease").holder_id, "writer-1");
        }

        fn assert_lost(&self) {
            assert_eq!(self.gate.lease_state(), LeaseGateState::NotHeld);
            assert_eq!(self.drained.load(Ordering::SeqCst), 1);
            assert!(self.lifecycle.current_lease().is_none());
        }
    }

    impl Drop for OnBadLine {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.prefix);
        }
    }

    #[test]
    fn a_failed_request_does_not_cost_the_lease() {
        let server = on_bad_line("one-failure", 60_000);
        let before = server.lifecycle.current_lease().expect("lease");
        server.line.failing_reads.store(1, Ordering::SeqCst);
        std::thread::sleep(Duration::from_millis(5));
        server.lifecycle.refresh().expect("the second try works");
        server.assert_kept();
        let after = server.lifecycle.current_lease().expect("lease");
        assert!(after.expires_at_ms > before.expires_at_ms);

        server.line.writes.lock().unwrap().push_back(Write::Lost);
        server.lifecycle.refresh().expect("the second write works");
        server.assert_kept();
    }

    #[test]
    fn a_store_that_stays_away_costs_the_lease_at_its_deadline() {
        let server = on_bad_line("no-store", 1_500);
        let left = server.gate.lease_remaining();
        let started = Instant::now();
        server
            .line
            .failing_reads
            .store(usize::MAX, Ordering::SeqCst);
        server.lifecycle.refresh().expect_err("no store");
        let took = started.elapsed();
        server.assert_lost();
        assert!(
            server.line.reads.load(Ordering::SeqCst) >= 3,
            "several tries"
        );
        // It gives up when the next pause would end after the deadline, and
        // the gate is closed at the deadline however long a try takes.
        assert!(took >= left / 3, "gave up after {took:?} of {left:?}");
    }

    #[test]
    fn a_refresh_that_arrived_without_an_answer_is_its_own() {
        let server = on_bad_line("answer-lost", 60_000);
        for write in [Write::AnswerLost, Write::Late] {
            server.line.writes.lock().unwrap().push_back(write);
            server.lifecycle.refresh().expect("it knows its own write");
            assert!(server.line.writes.lock().unwrap().is_empty());
            assert!(server.line.late.lock().unwrap().is_none());
            server.assert_kept();
        }
        assert_eq!(server.lifecycle.current_lease().unwrap().generation, 1);
    }

    #[test]
    fn another_holder_ends_the_tries_at_once() {
        let server = on_bad_line("second-holder", 60_000);
        server
            .line
            .writes
            .lock()
            .unwrap()
            .push_back(Write::LostToAnother);
        server.lifecycle.refresh().expect_err("writer-2 has it");
        server.assert_lost();
        // Two for the try whose write failed, two for the one that saw writer-2.
        assert_eq!(server.line.reads.load(Ordering::SeqCst), 4);
        let published = server.lifecycle.store.current("main").unwrap().unwrap();
        assert_eq!(published.holder_id, "writer-2");
    }

    /// A small HTTP store with `If-Match`. It accepts as many connections as
    /// `silent` says without ever answering them.
    fn http_store(silent: Arc<AtomicUsize>) -> String {
        use std::io::{BufRead, BufReader, Read, Write};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("listen");
        let url = format!("http://{}", listener.local_addr().expect("address"));
        std::thread::spawn(move || {
            let mut unanswered = Vec::new();
            let mut objects = std::collections::HashMap::<String, (String, Vec<u8>)>::new();
            let mut version = 0_u64;
            for stream in listener.incoming().flatten() {
                let is_silent = silent
                    .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                        left.checked_sub(1)
                    })
                    .is_ok();
                if is_silent {
                    unanswered.push(stream);
                    continue;
                }
                let mut reader = BufReader::new(stream);
                let mut head = Vec::new();
                loop {
                    let mut line = String::new();
                    if reader.read_line(&mut line).unwrap_or(0) == 0 || line == "\r\n" {
                        break;
                    }
                    head.push(line.trim_end().to_string());
                }
                let Some(request) = head.first() else {
                    continue;
                };
                let mut words = request.split(' ');
                let method = words.next().unwrap_or_default().to_string();
                let key = words.next().unwrap_or_default().to_string();
                let header = |name: &str| {
                    head.iter().find_map(|line| {
                        let (found, value) = line.split_once(':')?;
                        found
                            .eq_ignore_ascii_case(name)
                            .then(|| value.trim().to_string())
                    })
                };
                let length = header("content-length").and_then(|value| value.parse().ok());
                let mut body = vec![0; length.unwrap_or(0)];
                reader.read_exact(&mut body).expect("request body");
                let stored = objects.get(&key).map(|(tag, _)| tag.clone());
                let (status, tag, answer) = match (method.as_str(), stored) {
                    ("PUT", stored) => {
                        let allowed = match header("if-match") {
                            Some(wanted) => stored == Some(wanted),
                            None => stored.is_none(),
                        };
                        if allowed {
                            version += 1;
                            let tag = format!("\"{version}\"");
                            objects.insert(key, (tag.clone(), body));
                            ("200 OK", tag, Vec::new())
                        } else {
                            ("412 Precondition Failed", String::new(), Vec::new())
                        }
                    }
                    (_, None) => ("404 Not Found", String::new(), Vec::new()),
                    ("GET", Some(tag)) => ("200 OK", tag, objects[&key].1.clone()),
                    (_, Some(tag)) => ("200 OK", tag, Vec::new()),
                };
                let mut stream = reader.into_inner();
                let _ = write!(
                    stream,
                    "HTTP/1.1 {status}\r\nETag: {tag}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    answer.len()
                );
                let _ = stream.write_all(&answer);
            }
        });
        url
    }

    #[test]
    fn a_store_that_is_silent_for_a_while_does_not_cost_the_lease() {
        use crate::storage::backend::{AtomicHttpBackend, HttpBackendConfig};
        let silent = Arc::new(AtomicUsize::new(0));
        let config =
            HttpBackendConfig::new(http_store(Arc::clone(&silent))).with_conditional_writes(true);
        let backend = AtomicHttpBackend::try_new(config).expect("conditional writes");
        let (parts, gate, audit, drained, prefix) = build_lifecycle("silent-store");
        // One request may take two seconds.
        let ttl_ms = 12_000;
        let lifecycle = LeaseLifecycle::new(
            Arc::new(LeaseStore::new(Arc::new(backend))),
            Arc::clone(&gate),
            audit,
            Arc::clone(&parts.mark_draining),
            Arc::clone(&parts.current_term),
            "writer-1".to_string(),
            "main".to_string(),
            ttl_ms,
        );
        lifecycle.try_acquire().expect("acquire");
        let before = lifecycle.current_lease().expect("lease");

        silent.store(1, Ordering::SeqCst);
        let started = Instant::now();
        lifecycle.refresh().expect("the store answers again");
        assert_eq!(silent.load(Ordering::SeqCst), 0);
        assert!(started.elapsed() >= Duration::from_millis(1_500));
        assert_eq!(gate.lease_state(), LeaseGateState::Held);
        assert_eq!(drained.load(Ordering::SeqCst), 0);
        let after = lifecycle.current_lease().expect("lease");
        assert!(after.expires_at_ms > before.expires_at_ms);
        assert_eq!(lifecycle.store.current("main").expect("read"), Some(after));
        let _ = std::fs::remove_dir_all(prefix);
    }

    #[test]
    fn a_stop_does_not_wait_for_the_tries() {
        let server = on_bad_line("stop", 60_000);
        server
            .line
            .failing_reads
            .store(usize::MAX, Ordering::SeqCst);
        let worker = Arc::clone(&server.lifecycle);
        let refresh = std::thread::spawn(move || worker.refresh());
        while server.line.reads.load(Ordering::SeqCst) < 2 {
            std::thread::sleep(Duration::from_millis(5));
        }
        let started = Instant::now();
        server.lifecycle.release().expect("release");
        assert!(refresh.join().expect("no panic").is_err());
        assert!(started.elapsed() < Duration::from_secs(20));
        assert_eq!(server.gate.lease_state(), LeaseGateState::NotHeld);
        assert_eq!(server.drained.load(Ordering::SeqCst), 0, "it was no loss");
    }

    #[test]
    fn one_failed_request_does_not_stop_a_start_or_a_release() {
        let server = on_bad_line("start-and-stop", 60_000);
        server.lifecycle.release().expect("release");
        assert_eq!(server.lifecycle.store.current("main").expect("read"), None);

        for write in [Write::Lost, Write::AnswerLost] {
            server.line.writes.lock().unwrap().push_back(write);
            server.lifecycle.try_acquire().expect("acquire");
            server.assert_kept();

            server.line.unanswered_deletes.store(1, Ordering::SeqCst);
            assert!(release_in_store(
                &server.lifecycle.store,
                &server.lifecycle.current_lease().expect("lease")
            )
            .is_ok());
            assert_eq!(server.line.unanswered_deletes.load(Ordering::SeqCst), 0);
            assert_eq!(server.lifecycle.store.current("main").expect("read"), None);
        }
    }

    #[test]
    fn a_release_after_a_takeover_is_still_refused() {
        let server = on_bad_line("late-release", 60_000);
        let ours = server.lifecycle.current_lease().expect("lease");
        server.lifecycle.store.release(&ours).expect("release");
        let theirs = server
            .lifecycle
            .store
            .try_acquire("main", "writer-2", 60_000)
            .expect("takeover");
        assert!(release_in_store(&server.lifecycle.store, &ours).is_err());
        assert_eq!(
            server.lifecycle.store.current("main").expect("read"),
            Some(theirs)
        );
    }

    #[test]
    fn only_a_lost_fence_ends_the_lease_after_a_failed_publication() {
        let (mut lifecycle, gate, _audit, drain, prefix) = build_lifecycle("failed-publication");
        let remote = prefix.join("remote").join("main.rdb");
        let remote = remote.to_string_lossy().to_string();
        let line = Arc::new(BadLine::default());
        let publication = Arc::new(
            crate::runtime::serverless_snapshot_publication::SnapshotPublicationStore::new(
                Arc::clone(&line) as Arc<dyn AtomicRemoteBackend>,
                remote.clone(),
            ),
        );
        publication.observe_for_boot().expect("observe empty head");
        let initial = prefix.join("initial.rdb");
        std::fs::write(&initial, b"initial").unwrap();
        {
            let owned = Arc::get_mut(&mut lifecycle).expect("test owns the lifecycle");
            owned.snapshot_publication = Some(publication);
            owned.initial_snapshot_path = Some(initial.clone());
        }
        lifecycle.try_acquire().expect("acquire");
        let snapshot = || {
            let payload = reddb_file::ServerlessWriterLeaseTempFile::new("publication");
            payload.write_bytes(b"new").expect("write snapshot");
            Ok(payload)
        };

        line.failing_reads.store(usize::MAX, Ordering::SeqCst);
        assert!(lifecycle.publish_snapshot(snapshot).is_err());
        assert_eq!(gate.lease_state(), LeaseGateState::Held);
        assert_eq!(drain.load(Ordering::SeqCst), 0);

        line.failing_reads.store(0, Ordering::SeqCst);
        assert!(lifecycle.publish_snapshot(snapshot).expect("publish"));

        let successor =
            crate::runtime::serverless_snapshot_publication::SnapshotPublicationStore::new(
                Arc::new(LocalBackend),
                remote,
            );
        successor.observe_for_boot().expect("observe the head");
        let mut theirs = lifecycle.current_lease().expect("lease");
        theirs.holder_id = "writer-2".to_string();
        successor.claim(&theirs, &initial).expect("takeover");
        assert!(lifecycle.publish_snapshot(snapshot).is_err());
        assert_eq!(gate.lease_state(), LeaseGateState::NotHeld);
        assert_eq!(drain.load(Ordering::SeqCst), 1);
        let _ = std::fs::remove_dir_all(&prefix);
    }

    /// A publication must allow lease renewals throughout capture and upload.
    #[test]
    fn long_snapshot_upload_never_costs_the_lease() {
        let (mut lifecycle, gate, _audit, drain, prefix) = build_lifecycle("long-upload");
        let remote = prefix.join("remote").join("main.rdb");
        let publication = Arc::new(
            crate::runtime::serverless_snapshot_publication::SnapshotPublicationStore::new(
                Arc::new(LocalBackend),
                remote.to_string_lossy().to_string(),
            ),
        );
        publication.observe_for_boot().expect("observe empty head");
        let initial = prefix.join("initial.rdb");
        std::fs::write(&initial, b"initial").unwrap();
        {
            let owned = Arc::get_mut(&mut lifecycle).expect("test owns the lifecycle");
            owned.snapshot_publication = Some(publication);
            owned.initial_snapshot_path = Some(initial);
        }
        lifecycle
            .try_acquire()
            .expect("acquire with initial snapshot");

        // Hold capture open until three actual renewals have completed.
        // A transition lock held across capture would block the first one.
        let published = lifecycle
            .publish_snapshot(|| {
                let (done, renewed) = std::sync::mpsc::channel();
                let owner = Arc::clone(&lifecycle);
                let refresher = std::thread::spawn(move || {
                    for _ in 0..3 {
                        owner.refresh().expect("renewal keeps succeeding");
                    }
                    done.send(()).expect("capture is waiting for renewal");
                });
                renewed
                    .recv_timeout(Duration::from_secs(15))
                    .expect("renew while capture is blocked");
                refresher.join().expect("refresher finished");
                let payload = reddb_file::ServerlessWriterLeaseTempFile::new("slow-upload");
                payload.write_bytes(b"slow").expect("write snapshot");
                Ok(payload)
            })
            .expect("slow publication succeeds");
        assert!(published);
        assert_eq!(gate.lease_state(), LeaseGateState::Held);
        assert_eq!(drain.load(Ordering::SeqCst), 0);
        let _ = std::fs::remove_dir_all(&prefix);
    }

    #[test]
    fn acquire_flips_gate_to_held_and_records_audit() {
        let (lifecycle, gate, audit, drain, prefix) = build_lifecycle("acquire");
        assert!(lifecycle.try_acquire().is_ok());
        assert_eq!(gate.lease_state(), LeaseGateState::Held);
        assert!(lifecycle.current_lease().is_some());
        assert_eq!(drain.load(Ordering::SeqCst), 0);
        // Audit log file should contain one acquire success line.
        assert!(audit.wait_idle(std::time::Duration::from_secs(2)));
        let body = std::fs::read_to_string(audit.path()).unwrap();
        assert!(body.contains("lease/acquire"));
        assert!(body.contains("\"outcome\":\"success\""));
        let _ = std::fs::remove_dir_all(&prefix);
    }

    #[test]
    fn successor_acquire_cannot_leave_expired_predecessor_writable() {
        let (mut lifecycle, gate, _audit, drain, prefix) = build_lifecycle("expiry");
        Arc::get_mut(&mut lifecycle)
            .expect("invariant: test owns the only lifecycle reference")
            .ttl_ms = 1_000;
        lifecycle
            .try_acquire()
            .expect("first writer acquires lease");
        let first = lifecycle
            .current_lease()
            .expect("acquire publishes the current lease");
        let remaining = first
            .expires_at_ms
            .saturating_sub(crate::utils::now_unix_millis());
        std::thread::sleep(Duration::from_millis(remaining + 20));
        let successor = lifecycle
            .store
            .try_acquire_for_term("main", "writer-2", 60_000, 1)
            .expect("successor acquires expired lease");
        assert!(successor.generation > first.generation);
        assert!(gate
            .check(crate::runtime::write_gate::WriteKind::Dml)
            .is_err());
        assert!(lifecycle.refresh().is_err());
        assert_eq!(drain.load(Ordering::SeqCst), 1);
        assert!(lifecycle.current_lease().is_none());
        lifecycle
            .store
            .release(&successor)
            .expect("successor lease releases cleanly");
        let _ = std::fs::remove_dir_all(prefix);
    }

    #[test]
    fn refresh_cannot_reopen_a_released_gate() {
        let (lifecycle, gate, _audit, _drain, prefix) = build_lifecycle("release-race");
        lifecycle.try_acquire().expect("writer acquires lease");
        let worker = lifecycle.clone();
        let refresh = std::thread::spawn(move || worker.refresh());
        lifecycle.release().expect("lease release succeeds");
        let _ = refresh.join().expect("refresh worker does not panic");
        assert_eq!(gate.lease_state(), LeaseGateState::NotHeld);
        assert!(lifecycle.current_lease().is_none());
        let _ = std::fs::remove_dir_all(prefix);
    }

    #[test]
    fn renewal_installs_a_new_local_deadline() {
        let (lifecycle, gate, _audit, _drain, prefix) = build_lifecycle("renewal");
        lifecycle.try_acquire().expect("writer acquires lease");
        gate.grant_lease_until(Instant::now() + Duration::from_millis(100));
        lifecycle.refresh().expect("lease refresh succeeds");
        std::thread::sleep(Duration::from_millis(120));
        assert_eq!(gate.lease_state(), LeaseGateState::Held);
        lifecycle.release().expect("lease release succeeds");
        let _ = std::fs::remove_dir_all(prefix);
    }

    #[test]
    fn minimum_configured_ttl_schedules_refresh_before_expiry() {
        let (mut lifecycle, gate, _audit, _drain, prefix) = build_lifecycle("short-ttl");
        Arc::get_mut(&mut lifecycle)
            .expect("invariant: test owns the only lifecycle reference")
            .ttl_ms = 1_000;
        lifecycle.try_acquire().expect("writer acquires lease");
        let delay = lifecycle.refresh_delay();
        assert!(delay < Duration::from_millis(334));
        assert!(delay < gate.lease_remaining());
        // A slow acquire/refresh response must shorten the next sleep too.
        gate.grant_lease_until(Instant::now() + Duration::from_millis(90));
        assert!(lifecycle.refresh_delay() <= Duration::from_millis(30));
        lifecycle.release().expect("lease release succeeds");
        let _ = std::fs::remove_dir_all(prefix);
    }

    #[test]
    fn local_deadline_accounts_for_backend_timestamp_quantization() {
        let (mut lifecycle, _gate, _audit, _drain, prefix) = build_lifecycle("quantization");
        Arc::get_mut(&mut lifecycle)
            .expect("invariant: test owns the only lifecycle reference")
            .ttl_ms = 1;
        assert!(lifecycle.request_deadline().is_err());
        Arc::get_mut(&mut lifecycle)
            .expect("invariant: test owns the only lifecycle reference")
            .ttl_ms = 1_000;
        let deadline = lifecycle
            .request_deadline()
            .expect("one-second TTL has a conservative deadline");
        assert!(deadline.saturating_duration_since(Instant::now()) <= Duration::from_millis(999));
        let _ = std::fs::remove_dir_all(prefix);
    }

    #[test]
    fn delayed_acquire_response_never_opens_admission() {
        let (mut lifecycle, gate, _audit, _drain, prefix) = build_lifecycle("delayed-acquire");
        let lifecycle_mut = Arc::get_mut(&mut lifecycle)
            .expect("invariant: test owns the only lifecycle reference");
        lifecycle_mut.ttl_ms = 2;
        lifecycle_mut.current_term = Arc::new(|| {
            std::thread::sleep(Duration::from_millis(5));
            1
        });
        assert!(lifecycle.try_acquire().is_err());
        assert_eq!(gate.lease_state(), LeaseGateState::NotHeld);
        assert!(lifecycle.current_lease().is_none());
        let _ = std::fs::remove_dir_all(prefix);
    }

    #[test]
    fn acquire_stamps_current_replication_term() {
        let (lifecycle, _gate, _audit, _drain, _term, prefix) =
            build_lifecycle_with_term("acquire-term", 7);
        lifecycle.try_acquire().unwrap();
        assert_eq!(lifecycle.current_lease().unwrap().term, 7);
        let _ = std::fs::remove_dir_all(&prefix);
    }

    #[test]
    fn release_flips_gate_to_not_held_and_clears_inner_state() {
        let (lifecycle, gate, audit, _drain, prefix) = build_lifecycle("release");
        lifecycle.try_acquire().unwrap();
        assert!(lifecycle.release().is_ok());
        assert_eq!(gate.lease_state(), LeaseGateState::NotHeld);
        assert!(lifecycle.current_lease().is_none());
        assert!(audit.wait_idle(std::time::Duration::from_secs(2)));
        let body = std::fs::read_to_string(audit.path()).unwrap();
        assert!(body.contains("lease/release"));
        let _ = std::fs::remove_dir_all(&prefix);
    }

    #[test]
    fn release_is_idempotent_when_no_lease_held() {
        let (lifecycle, gate, _audit, _drain, prefix) = build_lifecycle("release-idem");
        // No prior acquire; release should still close the gate.
        assert!(lifecycle.release().is_ok());
        assert_eq!(gate.lease_state(), LeaseGateState::NotHeld);
        let _ = std::fs::remove_dir_all(&prefix);
    }

    #[test]
    fn refresh_without_acquire_keeps_gate_closed() {
        let (lifecycle, gate, _audit, drain, prefix) = build_lifecycle("refresh-noop");
        let err = lifecycle.refresh().unwrap_err();
        match err {
            RedDBError::Internal(msg) => assert!(msg.contains("without an acquired lease")),
            other => panic!("expected Internal, got {other:?}"),
        }
        assert_eq!(gate.lease_state(), LeaseGateState::NotHeld);
        assert_eq!(drain.load(Ordering::SeqCst), 0);
        let _ = std::fs::remove_dir_all(&prefix);
    }

    #[test]
    fn refresh_fences_when_current_term_advances() {
        let (lifecycle, gate, _audit, drain, current_term, prefix) =
            build_lifecycle_with_term("refresh-stale-term", 4);
        lifecycle.try_acquire().unwrap();
        current_term.store(5, Ordering::SeqCst);

        let err = lifecycle.refresh().unwrap_err();

        match err {
            RedDBError::Internal(msg) => assert_eq!(msg, "writer lease lost"),
            other => panic!("expected Internal, got {other:?}"),
        }
        assert_eq!(gate.lease_state(), LeaseGateState::NotHeld);
        assert_eq!(drain.load(Ordering::SeqCst), 1);
        assert!(lifecycle.current_lease().is_none());
        let _ = std::fs::remove_dir_all(&prefix);
    }

    #[test]
    fn admin_promote_lease_audits_success() {
        let prefix = temp_prefix("admin-ok");
        let store = LeaseStore::new(Arc::new(LocalBackend))
            .with_prefix(prefix.to_string_lossy().to_string());
        let audit = AuditLogger::for_data_path(&prefix.join("data.rdb"));
        let lease = admin_promote_lease(&store, &audit, "main", "promoter-1", 30_000, 9).unwrap();
        assert_eq!(lease.holder_id, "promoter-1");
        assert_eq!(lease.term, 9);
        assert!(audit.wait_idle(std::time::Duration::from_secs(2)));
        let body = std::fs::read_to_string(audit.path()).unwrap();
        assert!(body.contains("admin/failover/promote"));
        assert!(body.contains("\"outcome\":\"success\""));
        let _ = std::fs::remove_dir_all(&prefix);
    }

    #[test]
    fn admin_promote_lease_does_not_flip_a_separate_gate() {
        // The promote helper takes no gate; verify the documentation
        // contract by constructing a gate and confirming nothing
        // touches it. (Trivial, but locks the contract in the test
        // suite so a future refactor that adds a gate-flip side
        // effect breaks this case.)
        let prefix = temp_prefix("admin-no-gate");
        let store = LeaseStore::new(Arc::new(LocalBackend))
            .with_prefix(prefix.to_string_lossy().to_string());
        let audit = AuditLogger::for_data_path(&prefix.join("data.rdb"));
        let mut opts = RedDBOptions::default();
        opts.read_only = false;
        let gate = WriteGate::from_options(&opts);
        let _ = admin_promote_lease(&store, &audit, "main", "promoter-2", 30_000, 1).unwrap();
        assert_eq!(gate.lease_state(), LeaseGateState::NotRequired);
        let _ = std::fs::remove_dir_all(&prefix);
    }
}
