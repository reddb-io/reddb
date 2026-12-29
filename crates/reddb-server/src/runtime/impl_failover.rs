//! Zero-restart failover role transitions (`Replica <-> Primary`), durable
//! term fencing (`FileTermStore`), and online `SwapDb` rebootstrap cutover.

use std::path::PathBuf;

use super::*;
use crate::replication::fence::{FileTermStore, SharedTermStore, TermFence};
use crate::replication::primary::PrimaryReplication;
use crate::replication::quorum::QuorumCoordinator;
use crate::replication::swap_db::ExclusiveSwapError;
use crate::replication::ReplicationRole;

const ONLINE_REBOOTSTRAP_CUTOVER_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);
const ONLINE_REBOOTSTRAP_RETRY_SLEEP: std::time::Duration = std::time::Duration::from_millis(2);

pub(super) struct ReplicaLoopHandle {
    stopped: Arc<std::sync::atomic::AtomicBool>,
    shutdown_notify: Arc<tokio::sync::Notify>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl ReplicaLoopHandle {
    fn stop_and_join(&mut self) {
        self.stopped
            .store(true, std::sync::atomic::Ordering::Release);
        self.shutdown_notify.notify_waiters();
        if let Some(handle) = self.thread.take() {
            handle.thread().unpark();
            if handle.thread().id() != std::thread::current().id() {
                let _ = handle.join();
            }
        }
    }
}

impl Drop for ReplicaLoopHandle {
    fn drop(&mut self) {
        self.stop_and_join();
    }
}

pub(super) struct RuntimeReplicationState {
    pub(super) role_transition_lock: parking_lot::Mutex<()>,
    pub(super) swap_cutover_lock: parking_lot::RwLock<()>,
    pub(super) term_store: SharedTermStore,
    pub(super) term_fence: TermFence<SharedTermStore>,
    pub(super) last_vote_path: Option<PathBuf>,
    pub(super) primary: parking_lot::RwLock<Option<Arc<PrimaryReplication>>>,
    pub(super) quorum: parking_lot::RwLock<Option<Arc<QuorumCoordinator>>>,
    pub(super) replica_loop: parking_lot::Mutex<Option<ReplicaLoopHandle>>,
    /// The log positions before and after the records that this primary sent
    /// while it started.
    pub(super) start_records: parking_lot::Mutex<Option<(u64, u64)>>,
}

impl RuntimeReplicationState {
    pub(super) fn new(
        options: &RedDBOptions,
        primary: Option<Arc<PrimaryReplication>>,
        quorum: Option<Arc<QuorumCoordinator>>,
    ) -> RedDBResult<Self> {
        let (term_store, last_vote_path) = if options.mode.is_persistent() {
            if let Some(data_path) = options.data_path.as_deref() {
                let term_path = reddb_file::layout::replication_term_path(data_path);
                let vote_path = reddb_file::layout::election_last_vote_path(data_path);
                let store = FileTermStore::with_default_term(&term_path, options.replication.term);
                let shared = SharedTermStore::from_store(store, options.replication.term).map_err(
                    |err| {
                        RedDBError::Internal(format!("open durable replication term store: {err}"))
                    },
                )?;
                (shared, Some(vote_path))
            } else {
                (SharedTermStore::memory(options.replication.term), None)
            }
        } else {
            (SharedTermStore::memory(options.replication.term), None)
        };
        let term_fence = TermFence::new(term_store.clone());
        Ok(Self {
            role_transition_lock: parking_lot::Mutex::new(()),
            swap_cutover_lock: parking_lot::RwLock::new(()),
            term_store,
            term_fence,
            last_vote_path,
            primary: parking_lot::RwLock::new(primary),
            quorum: parking_lot::RwLock::new(quorum),
            replica_loop: parking_lot::Mutex::new(None),
            start_records: parking_lot::Mutex::new(None),
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HotPromotionOutcome {
    pub term: u64,
    pub timeline: reddb_file::TimelineId,
    pub applied_lsn: u64,
    pub head_lsn: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HotDemotionOutcome {
    pub term: u64,
    pub primary_addr: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OnlineRebootstrapOutcome {
    pub checkpoint_lsn: u64,
    pub timeline: reddb_file::TimelineId,
    pub snapshot_token: Option<String>,
}

fn owner_subject_for_actor(actor_id: &str) -> String {
    let cleaned: String = actor_id
        .chars()
        .map(|ch| {
            if ch.is_ascii_alphanumeric() || matches!(ch, '-' | '_' | '.') {
                ch
            } else {
                '-'
            }
        })
        .collect();
    let cn = if cleaned.is_empty() {
        "primary-replica-primary"
    } else {
        cleaned.as_str()
    };
    format!("CN={cn},O=reddb")
}

impl RedDBRuntime {
    /// Current live replication role of this runtime (reflects zero-restart
    /// hot promotions and demotions).
    pub fn replication_role(&self) -> ReplicationRole {
        self.inner.write_gate.role()
    }

    /// Lock-free check whether this runtime is currently serving as a replica.
    #[inline]
    pub fn is_replica(&self) -> bool {
        self.inner.write_gate.is_replica()
    }

    /// Active primary replication manager when this runtime is currently a
    /// primary, or `None` when standalone / replica / demoted.
    pub fn primary_replication(&self) -> Option<Arc<PrimaryReplication>> {
        self.inner.replication_state.primary.read().clone()
    }

    /// Active quorum coordinator when this runtime is currently a primary.
    pub fn quorum_coordinator(&self) -> Option<Arc<QuorumCoordinator>> {
        self.inner.replication_state.quorum.read().clone()
    }

    /// Highest durably adopted replication term (backed by `FileTermStore` in
    /// persistent mode; served from an atomic cache on hot paths).
    #[inline]
    pub fn current_replication_term(&self) -> u64 {
        self.inner.replication_state.term_store.cached_term()
    }

    /// Durably adopt `term` via `FileTermStore` if it exceeds the current term,
    /// returning the effective monotonic term.
    pub fn adopt_replication_term(&self, term: u64) -> RedDBResult<u64> {
        self.inner
            .replication_state
            .term_fence
            .adopt(term)
            .map_err(|err| RedDBError::Internal(format!("persist replication term: {err}")))?;
        let adopted = self.current_replication_term();
        self.inner.write_gate.sync_primary_replica_term(adopted);
        Ok(adopted)
    }

    pub(crate) fn term_fence(&self) -> &TermFence<SharedTermStore> {
        &self.inner.replication_state.term_fence
    }

    pub(crate) fn shared_term_store(&self) -> SharedTermStore {
        self.inner.replication_state.term_store.clone()
    }

    /// Path to this node's durable `FileLastVoteStore` outside the `.rdb` file,
    /// if persistent.
    pub fn election_last_vote_path(&self) -> Option<PathBuf> {
        self.inner.replication_state.last_vote_path.clone()
    }

    /// True while an online `SwapDb` rebootstrap is staging or cutting over.
    #[inline]
    pub fn is_rebootstrapping(&self) -> bool {
        self.inner.db.is_rebootstrapping()
    }

    /// Read handle for causal (bookmark) reads: fails closed with
    /// `RebootstrapInProgress` while the node is re-bootstrapping.
    pub fn db_causal(&self) -> RedDBResult<Arc<RedDB>> {
        self.inner
            .db
            .read_causal()
            .map_err(|err| RedDBError::InvalidOperation(err.to_string()))
    }

    #[cfg(not(target_family = "wasm"))]
    pub(crate) fn start_replica_loop(&self, primary_addr: String) {
        self.stop_replica_loop();
        let stopped = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let shutdown_notify = Arc::new(tokio::sync::Notify::new());
        let worker_stopped = Arc::clone(&stopped);
        let worker_notify = Arc::clone(&shutdown_notify);
        let weak_inner = Arc::downgrade(&self.inner);
        let thread = std::thread::Builder::new()
            .name("reddb-replica".into())
            .stack_size(crate::utils::BACKGROUND_THREAD_STACK_BYTES)
            .spawn(move || {
                let Some(inner) = weak_inner.upgrade() else {
                    return;
                };
                let rt = RedDBRuntime {
                    background_tasks: None,
                    inner,
                };
                rt.run_replica_loop(primary_addr, worker_stopped, worker_notify);
            })
            .ok();
        if let Some(thread) = thread {
            *self.inner.replication_state.replica_loop.lock() = Some(ReplicaLoopHandle {
                stopped,
                shutdown_notify,
                thread: Some(thread),
            });
        }
    }

    pub(crate) fn stop_replica_loop(&self) {
        let existing = self.inner.replication_state.replica_loop.lock().take();
        if let Some(mut handle) = existing {
            handle.stop_and_join();
        }
    }

    /// Promote a running replica into an active primary **in-process without
    /// restarting**. Stops and joins the replica pull loop, validates the local
    /// relay history, durably persists `new_term` (`FileTermStore`) and the
    /// forked `TimelineHistory` (`parent.next()`), initializes
    /// `PrimaryReplication` + `QuorumCoordinator` aligned to the applied LSN
    /// floor, re-grants `WriteGate::ownership`, and flips `WriteGate::role` to
    /// `ReplicationRole::Primary`.
    pub fn promote_to_primary_in_process(
        &self,
        actor_id: &str,
        new_term: u64,
        applied_lsn: u64,
    ) -> RedDBResult<HotPromotionOutcome> {
        let _role_guard = self.inner.replication_state.role_transition_lock.lock();
        if !self.is_replica() {
            return Err(RedDBError::InvalidOperation(
                "hot promotion requires current role to be Replica".into(),
            ));
        }
        let current_term = self.current_replication_term();
        if new_term < current_term {
            return Err(RedDBError::InvalidOperation(format!(
                "hot promotion term {new_term} is older than current term {current_term}"
            )));
        }

        // Stop and join the replica loop (and its ReplicaHealthWriter) BEFORE
        // acquiring `vault_publication_lock` so no concurrent apply or health
        // write can race promotion or form a lock-order inversion.
        self.stop_replica_loop();

        let cutover = self.inner.replication_state.swap_cutover_lock.write();
        let db = self.db();
        let store = db.store();

        self.validate_replica_relay_history(actor_id)?;
        let settings = crate::ec::config::EcRegistry::read_settings(&store)?;

        // Persist the new term durably before publishing timeline or opening writes.
        let adopted_term = self.adopt_replication_term(new_term)?;

        // Publish timeline history under `store.vault_publication_lock` (blocks
        // until any in-flight checkpoint finishes publishing).
        let history = self.record_verified_failover_timeline_promotion(actor_id, applied_lsn)?;
        let timeline = history
            .current()
            .unwrap_or_else(reddb_file::TimelineId::initial);

        let mut promoted_cfg = db.options().replication.clone();
        promoted_cfg.role = ReplicationRole::Primary;
        promoted_cfg.term = adopted_term;

        let primary = Arc::new(
            PrimaryReplication::new_with_store(db.path(), &promoted_cfg, Arc::clone(&store))
                .map_err(|err| {
                    RedDBError::Internal(format!(
                        "initialize primary replication on hot promotion: {err}"
                    ))
                })?,
        );

        let promotion_lsn = history
            .entries
            .last()
            .map(|entry| entry.fork_lsn)
            .unwrap_or(0);
        let spool_lsn = primary
            .logical_wal_spool
            .as_ref()
            .map(|spool| spool.current_lsn())
            .unwrap_or(0);
        let floor_lsn = applied_lsn
            .max(promotion_lsn)
            .max(spool_lsn)
            .max(self.config_u64("replication.last_applied_lsn", 0))
            .max(self.config_u64("timeline.last_archived_lsn", 0));

        self.inner.cdc.set_current_lsn(floor_lsn);
        self.inner
            .logical_allocated_lsn
            .store(floor_lsn, std::sync::atomic::Ordering::Release);
        primary.wal_buffer.set_current_lsn(floor_lsn);
        if let Some(spool) = &primary.logical_wal_spool {
            spool.restore_lsn_floor(floor_lsn);
        }

        let quorum = Arc::new(QuorumCoordinator::new(
            Arc::clone(&primary),
            promoted_cfg.quorum.clone(),
        ));

        primary.tell_the_disk_room(&store);
        *self.inner.replication_state.primary.write() = Some(Arc::clone(&primary));
        *self.inner.replication_state.quorum.write() = Some(quorum);

        // Recover any staged outbox records now that PrimaryReplication is installed.
        self.recover_transactional_replication()?;

        // Re-grant durable write ownership before opening the role gate.
        let owner_subject = owner_subject_for_actor(actor_id);
        self.inner
            .write_gate
            .assume_primary_replica_owner(&owner_subject, adopted_term)?;
        self.inner.ec_registry.replace_settings(settings);
        self.inner.write_gate.set_role(ReplicationRole::Primary);
        self.start_ec_worker_if_needed(&cutover);

        *self.inner.routing_primary_endpoints.write() = Default::default();
        primary.bump_topology_epoch();
        self.publish_replica_watermark(None);

        tracing::info!(
            target: "reddb::replication::failover",
            actor_id,
            term = adopted_term,
            timeline = timeline.0,
            applied_lsn,
            head_lsn = floor_lsn,
            "hot-promoted replica to primary in-process"
        );

        Ok(HotPromotionOutcome {
            term: adopted_term,
            timeline,
            applied_lsn,
            head_lsn: floor_lsn,
        })
    }

    /// Demote a running primary into a replica pointing at `primary_addr`
    /// **in-process without restarting**. Immediately fences public writes,
    /// durably adopts `new_term`, drains in-flight commits, shuts down open
    /// `StreamWalRecords` / `CommitWaiter` waiters in sub-millisecond time,
    /// releases WAL spool file handles, and starts the replica pull loop.
    pub fn demote_to_replica_in_process(
        &self,
        primary_addr: String,
        new_term: u64,
    ) -> RedDBResult<HotDemotionOutcome> {
        let _role_guard = self.inner.replication_state.role_transition_lock.lock();
        let current_term = self.current_replication_term();
        if new_term < current_term {
            return Err(RedDBError::InvalidOperation(format!(
                "hot demotion term {new_term} is older than current term {current_term}"
            )));
        }

        // Fence writes immediately (fail-closed) before draining or starting replica pull.
        let new_role = ReplicationRole::Replica {
            primary_addr: primary_addr.clone(),
        };
        self.inner.write_gate.begin_demotion();
        {
            let _cutover = self.inner.replication_state.swap_cutover_lock.write();
            self.inner.ec_worker.stop();
            self.inner.write_gate.set_role(new_role);
        }
        let new_owner_subject = owner_subject_for_actor(&primary_addr);
        let _ = self
            .inner
            .write_gate
            .promote_primary_replica_owner(&new_owner_subject, new_term);

        let adopted_term = if new_term > current_term {
            self.adopt_replication_term(new_term)?
        } else {
            current_term
        };

        let db = self.db();
        let store = db.store();

        // Drain any in-flight commit / CDC publish using strict lock order:
        // role_transition_lock -> vault_publication_lock -> logical_publication
        // -> logical_sending.
        let old_primary = {
            let _publication = store.vault_publication_lock.lock();
            let _logical = self.inner.logical_publication.lock();
            let _sending = self.inner.logical_sending.lock();
            *self.inner.replication_state.quorum.write() = None;
            self.inner.replication_state.primary.write().take()
        };

        let demoted_head_lsn = old_primary
            .as_ref()
            .map(|primary| primary.current_logical_lsn())
            .unwrap_or_else(|| self.current_durable_logical_lsn());
        // The records of its start repeat what this node already has. A primary
        // that took over earlier used the same positions for its own changes,
        // so follow from before them, unless a replica has them or something
        // else was written since.
        let start_records = self.inner.replication_state.start_records.lock().take();
        let demoted_head_lsn = match (start_records, &old_primary) {
            (Some((before, after)), Some(primary)) if after == demoted_head_lsn => primary
                .replica_snapshots()
                .iter()
                .map(|replica| replica.last_acked_lsn.max(replica.last_durable_lsn))
                .fold(before, u64::max)
                .min(after),
            _ => demoted_head_lsn,
        };

        if let Some(primary) = old_primary {
            primary.shutdown();
        }
        // Before the first row of the new primary, which can have the row id of
        // one of theirs. A COMMIT that waited for replicas has stopped above.
        self.end_transactions_of_the_former_primary();

        // Seed the replica's logical replay cursor from the old primary's
        // durable head LSN so when this node starts following the successor
        // primary, it requests records after `demoted_head_lsn` instead of
        // replaying from LSN 0 (which would collide with the successor's
        // WAL floor or re-apply already committed rows).
        store.set_config_tree(
            "replication",
            &crate::json!({
                "state": "connecting",
                "last_error": "",
                "last_applied_lsn": demoted_head_lsn,
            }),
        );
        self.publish_replica_watermark((demoted_head_lsn > 0).then_some(
            super::impl_replica_loop::ReplicaReplayWatermark {
                term: adopted_term,
                first_lsn: demoted_head_lsn,
                last_lsn: demoted_head_lsn,
            },
        ));

        #[cfg(not(target_family = "wasm"))]
        if db.options().replica_loop_enabled && !db.options().read_only {
            self.start_replica_loop(primary_addr.clone());
        }

        tracing::info!(
            target: "reddb::replication::failover",
            term = adopted_term,
            primary_addr = %primary_addr,
            "hot-demoted primary to replica in-process"
        );

        Ok(HotDemotionOutcome {
            term: adopted_term,
            primary_addr,
        })
    }

    /// Re-point an active replica's background pull loop to a newly elected
    /// primary address **without restarting the process**. Idempotent if
    /// already pointing at `new_primary_addr`.
    pub fn repoint_replica_primary(&self, new_primary_addr: String) -> RedDBResult<bool> {
        let _role_guard = self.inner.replication_state.role_transition_lock.lock();
        match self.replication_role() {
            ReplicationRole::Replica { primary_addr } if primary_addr == new_primary_addr => {
                return Ok(false);
            }
            ReplicationRole::Replica { .. } => {}
            _ => {
                return Err(RedDBError::InvalidOperation(
                    "repoint_replica_primary is only valid on a replica".into(),
                ));
            }
        }
        self.inner.write_gate.set_role(ReplicationRole::Replica {
            primary_addr: new_primary_addr.clone(),
        });
        let db = self.db();
        #[cfg(not(target_family = "wasm"))]
        if db.options().replica_loop_enabled && !db.options().read_only {
            self.start_replica_loop(new_primary_addr.clone());
        }
        tracing::info!(
            target: "reddb::replication::failover",
            primary_addr = %new_primary_addr,
            "re-pointed live replica pull loop to new primary without restart"
        );
        Ok(true)
    }

    /// Highest logical LSN durably applied on this node (primary head LSN when
    /// primary, or last applied logical LSN when replica).
    pub fn current_durable_logical_lsn(&self) -> u64 {
        if let Some(primary) = self.primary_replication() {
            return primary.current_logical_lsn();
        }
        self.db()
            .store()
            .get_config("replication.last_applied_lsn")
            .and_then(|v| match v {
                reddb_types::Value::Integer(n) if n >= 0 => Some(n as u64),
                reddb_types::Value::UnsignedInteger(n) => Some(n),
                _ => None,
            })
            .unwrap_or(0)
    }

    /// Highest LSN guaranteed durable to the configured quorum / commit
    /// watermark on this primary (or local applied LSN on a replica).
    ///
    /// For `Sync { min_replicas }`, this is the `min_replicas`-th highest
    /// replica-confirmed LSN. For `Async` (including per-request `ack_n=1`
    /// commits), this is the highest replica-confirmed LSN so every write
    /// confirmed to at least one replica is protected while an un-replicated
    /// local async tail can never deadlock failover.
    pub fn current_commit_watermark(&self) -> u64 {
        if let Some(primary) = self.primary_replication() {
            let mut acked: Vec<u64> = primary
                .replica_snapshots()
                .into_iter()
                .map(|s| s.last_durable_lsn.max(s.last_acked_lsn))
                .collect();
            acked.sort_unstable_by(|a, b| b.cmp(a));
            if let Some(quorum) = self.quorum_coordinator() {
                match &quorum.config().mode {
                    crate::replication::quorum::QuorumMode::Async => {
                        return acked.first().copied().unwrap_or(0);
                    }
                    crate::replication::quorum::QuorumMode::Sync { min_replicas } => {
                        if *min_replicas == 0 {
                            return acked.first().copied().unwrap_or(0);
                        }
                        return acked
                            .get(min_replicas.saturating_sub(1))
                            .copied()
                            .unwrap_or(0);
                    }
                    crate::replication::quorum::QuorumMode::Regions { .. } => {
                        return acked.last().copied().unwrap_or(0);
                    }
                }
            }
            return acked.first().copied().unwrap_or(0);
        }
        self.current_durable_logical_lsn()
    }

    /// Renew the supervisor writer lease on `WriteGate` until `deadline`,
    /// keeping the primary writable only while it holds majority contact.
    pub fn renew_supervisor_lease(&self, deadline: std::time::Instant) {
        self.inner.write_gate.grant_lease_until(deadline);
    }

    /// Immediately self-fence writes on this primary when quorum contact is
    /// lost beyond the lease safety margin (prevents split-brain writes).
    pub fn fence_supervisor_lease_loss(&self) {
        self.inner
            .write_gate
            .set_lease_state(crate::runtime::write_gate::LeaseGateState::NotHeld);
    }

    /// Remaining duration on the active supervisor writer lease, or `0` if
    /// unfenced/expired.
    pub fn supervisor_lease_remaining_ms(&self) -> u64 {
        if matches!(
            self.inner.write_gate.lease_state(),
            crate::runtime::write_gate::LeaseGateState::Held
        ) {
            self.inner.write_gate.lease_remaining().as_millis() as u64
        } else {
            0
        }
    }

    /// Complete a staged online rebootstrap by atomically replacing the active
    /// `RedDB` inside `SwapDb<RedDB>` and rehydrating all runtime registries
    /// and caches — with zero process restart.
    pub fn complete_online_rebootstrap(
        &self,
        expected_checkpoint_lsn: u64,
    ) -> RedDBResult<OnlineRebootstrapOutcome> {
        let _cutover_guard = self.inner.replication_state.swap_cutover_lock.write();
        if !self.is_replica() {
            return Err(RedDBError::InvalidOperation(
                "online rebootstrap swap is only allowed on a replica".into(),
            ));
        }
        let current_db = self.db();
        let data_path = current_db
            .options()
            .data_path
            .clone()
            .ok_or_else(|| RedDBError::Internal("replica data path unavailable".into()))?;

        let ready = reddb_file::read_rebootstrap_ready_marker(&data_path).map_err(|err| {
            RedDBError::Internal(format!("read rebootstrap ready marker before swap: {err}"))
        })?;
        if expected_checkpoint_lsn > 0 && ready.checkpoint_lsn != expected_checkpoint_lsn {
            return Err(RedDBError::Internal(format!(
                "rebootstrap ready marker checkpoint_lsn {} != expected {}",
                ready.checkpoint_lsn, expected_checkpoint_lsn
            )));
        }

        self.inner.db.begin_rebootstrap();

        let mut reopen_options = current_db.options().clone();
        reopen_options.replication.role = self.replication_role();
        reopen_options.replication.term = self.current_replication_term();
        drop(current_db);

        let open_fresh = |options: &RedDBOptions| -> RedDBResult<Arc<RedDB>> {
            let mut fresh =
                RedDB::open_with_options(options).map_err(|err| match err
                    .downcast::<crate::storage::StoreError>()
                {
                    Ok(store_err) => RedDBError::from(*store_err),
                    Err(err) => RedDBError::Internal(err.to_string()),
                })?;
            let _ = fresh.replication.take();
            let _ = fresh.quorum.take();
            let fresh = Arc::new(fresh);
            let _ = fresh.runtime.set(WeakRuntime(Arc::downgrade(&self.inner)));
            let _ = fresh.store().snapshot_manager.set(self.snapshot_manager());
            Ok(fresh)
        };
        let open_replacement = || -> RedDBResult<_> {
            let fresh = open_fresh(&reopen_options)?;
            let settings = crate::ec::config::EcRegistry::read_settings(&fresh.store())?;
            Ok((fresh, settings))
        };

        // The old database has to be closed before the new one takes its path:
        // on Windows, because its locks on the `.rdb` and its unified WAL prevent
        // the rename while any `Arc<UnifiedStore>` or `Arc<RedDB>` remains alive;
        // with single-file storage, because it is the one writer of that path.
        let close_old_first = cfg!(windows)
            || (reopen_options.storage_profile.deploy_profile
                == crate::storage::DeployProfile::Embedded
                && reopen_options.storage_profile.packaging
                    == crate::storage::StoragePackaging::SingleFile);
        let (fresh_db, settings) = {
            if !close_old_first {
                reddb_file::promote_rebootstrap_pending_database(&data_path).map_err(|err| {
                    RedDBError::Internal(format!("promote rebootstrap pending database: {err}"))
                })?;
                let (fresh, settings) = match open_replacement() {
                    Ok(fresh) => fresh,
                    Err(err) => {
                        // The old database is still open, but a restart needs
                        // its files at their own path.
                        if let Err(undo_err) = reddb_file::undo_rebootstrap_promotion(&data_path) {
                            tracing::error!(
                                target: "reddb::replication::rebootstrap",
                                error = %undo_err,
                                "cannot put the previous database back after a failed switch"
                            );
                        }
                        return Err(err);
                    }
                };
                let _old = self.inner.db.install_rebootstrap_arc(Arc::clone(&fresh));
                (fresh, settings)
            } else {
                // Detach runtime-owned store clones and run a deadlock-free
                // exclusive cutover retry loop.
                self.inner.result_blob_cache.detach_internal_l2();
                self.inner.runtime_ledger.detach_store();
                self.inner.query_audit.detach_store();

                let deadline = std::time::Instant::now() + ONLINE_REBOOTSTRAP_CUTOVER_TIMEOUT;
                let mut swapped_fresh = None;
                let mut reopened_old: Option<Arc<RedDB>> = None;
                // Without the new copy, keep answering from the old database.
                let reopen_old = || {
                    // The open would promote the copy again.
                    let _ = reddb_file::discard_ready_rebootstrap_marker(&data_path);
                    open_fresh(&reopen_options)
                        .map_err(|err| {
                            tracing::error!(
                                target: "reddb::replication::rebootstrap",
                                error = %err,
                                "cannot open the previous database after a failed switch; restart this server"
                            );
                        })
                        .ok()
                };
                loop {
                    let result = self.inner.db.try_exclusive_swap(|old_db| {
                        // Its rows are replaced, so don't write them out again.
                        old_db.mark_embedded_snapshot_clean_for_close();
                        drop(old_db);
                        if let Err(err) =
                            reddb_file::promote_rebootstrap_pending_database(&data_path)
                        {
                            reopened_old = reopen_old();
                            return Err((
                                RedDBError::Internal(format!(
                                    "promote rebootstrap pending database: {err}"
                                )),
                                reopened_old.clone(),
                            ));
                        }
                        match open_replacement() {
                            Ok((fresh, settings)) => {
                                swapped_fresh = Some((Arc::clone(&fresh), settings));
                                Ok(fresh)
                            }
                            Err(err) => {
                                match reddb_file::undo_rebootstrap_promotion(&data_path) {
                                    Ok(()) => reopened_old = reopen_old(),
                                    Err(undo_err) => tracing::error!(
                                        target: "reddb::replication::rebootstrap",
                                        error = %undo_err,
                                        "cannot put the previous database back after a failed switch"
                                    ),
                                }
                                Err((err, reopened_old.clone()))
                            }
                        }
                    });
                    match result {
                        Ok(()) => break,
                        Err(ExclusiveSwapError::Busy) => {
                            if std::time::Instant::now() >= deadline {
                                let restored_store = self.db().store();
                                let _ = self
                                    .inner
                                    .result_blob_cache
                                    .rebind_internal_l2(Arc::clone(&restored_store));
                                self.inner
                                    .runtime_ledger
                                    .rebind_store(Arc::clone(&restored_store));
                                self.inner.query_audit.rebind_store(restored_store);
                                return Err(RedDBError::Internal(
                                    "online rebootstrap cutover timed out waiting for in-flight readers to release old store handles".into(),
                                ));
                            }
                            std::thread::sleep(ONLINE_REBOOTSTRAP_RETRY_SLEEP);
                        }
                        Err(ExclusiveSwapError::Failed(err)) => {
                            let Some(reopened_old) = reopened_old else {
                                return Err(err);
                            };
                            let restored_store = reopened_old.store();
                            let _ = self
                                .inner
                                .result_blob_cache
                                .rebind_internal_l2(Arc::clone(&restored_store));
                            self.inner
                                .runtime_ledger
                                .rebind_store(Arc::clone(&restored_store));
                            self.inner.query_audit.rebind_store(restored_store);
                            // Indexes and catalogs still point to the closed store.
                            self.rehydrate_after_db_swap(&reopened_old)?;
                            return Err(err);
                        }
                    }
                }
                swapped_fresh.expect("successful exclusive swap installed the replacement")
            }
        };

        self.inner.ec_registry.replace_settings(settings);
        let new_store = fresh_db.store();
        self.inner
            .result_blob_cache
            .rebind_internal_l2(Arc::clone(&new_store))
            .map_err(|err| RedDBError::Internal(format!("rebind blob cache L2: {err:?}")))?;
        self.inner
            .runtime_ledger
            .rebind_store(Arc::clone(&new_store));
        self.inner.query_audit.rebind_store(new_store);
        self.rehydrate_after_db_swap(&fresh_db)?;
        self.inner.db.finish_rebootstrap();

        let token = self.config_string("replication.rebootstrap_snapshot_token", "");
        let snapshot_token = (!token.is_empty()).then_some(token);

        tracing::info!(
            target: "reddb::replication::rebootstrap",
            checkpoint_lsn = ready.checkpoint_lsn,
            timeline = ready.timeline.0,
            "completed online SwapDb rebootstrap without restart"
        );

        Ok(OnlineRebootstrapOutcome {
            checkpoint_lsn: ready.checkpoint_lsn,
            timeline: ready.timeline,
            snapshot_token,
        })
    }

    fn rehydrate_after_db_swap(&self, fresh_db: &Arc<RedDB>) -> RedDBResult<()> {
        // Clear stale in-memory query/metadata caches before rehydrating from fresh_db.
        self.inner.query_cache.write().clear();
        self.inner.fast_point_lookup_cache.write().clear();
        self.inner.fast_range_limit_cache.write().clear();
        self.inner.fast_param_insert_cache.write().clear();
        self.inner.fast_param_update_cache.write().clear();
        {
            let mut blob_entries = self.inner.result_blob_entries.write();
            blob_entries.0.clear();
            blob_entries.1.clear();
            blob_entries.2 = false;
            blob_entries.3 = blob_entries.3.wrapping_add(1);
            blob_entries.4.clear();
            blob_entries.5 = None;
            blob_entries.6 = 0;
            self.inner
                .result_cache_revision
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let ask_empty = self.inner.ask_answer_cache_entries.read().0.is_empty();
            if ask_empty
                && !self
                    .inner
                    .result_blob_cache
                    .namespace_exists(super::ASK_ANSWER_CACHE_NAMESPACE)
            {
                self.inner
                    .result_cache_populated
                    .store(false, std::sync::atomic::Ordering::Release);
            }
        }
        self.inner.sealed_series.write().clear();
        self.inner.chain_tip_cache.lock().clear();
        self.inner.chain_integrity_broken.lock().clear();
        self.inner.integrity_tombstones.lock().clear();
        self.inner
            .integrity_tombstones_state
            .store(0, std::sync::atomic::Ordering::Release);
        self.inner.views.write().clear();
        *self.inner.materialized_views.write() =
            crate::storage::cache::result::MaterializedViewCache::default();
        self.inner.tenant_tables.write().clear();
        self.inner.rls_policies.write().clear();
        self.inner.rls_enabled_tables.write().clear();
        self.inner
            .rls_enabled_count
            .store(0, std::sync::atomic::Ordering::Release);
        self.inner.rls_requires_policy.write().clear();
        *self.inner.schema_vocabulary.write() =
            crate::runtime::schema_vocabulary::SchemaVocabulary::new();
        self.inner.kv_tag_index.clear();
        self.inner.probabilistic.clear();
        self.inner.index_store.clear_all();

        let reloaded_functions = function_catalog::FunctionCatalog::load(fresh_db)?;
        *self.inner.functions.write() = reloaded_functions;

        self.rehydrate_snapshot_xid_floor()?;
        self.rehydrate_vcs_snapshot_pins()?;
        self.bootstrap_system_keyed_collections()
            .map_err(|err| RedDBError::Internal(format!("bootstrap system collections: {err}")))?;
        self.rehydrate_declared_column_schemas();
        super::control_event_index::prepare(self)?;
        super::queue_storage_index::prepare(self)?;
        self.rehydrate_runtime_index_registry()?;
        self.rehydrate_kv_tags()?;
        self.load_probabilistic_state()
            .map_err(|err| RedDBError::Internal(format!("load probabilistic state: {err}")))?;
        self.rehydrate_tenant_tables()?;
        self.hydrate_table_masking_from_contracts();
        let auth = self.inner.auth_store.read().clone();
        if let (Some(auth), Some(pager)) = (auth, fresh_db.store().pager()) {
            auth.replace_pager(Arc::clone(pager))
                .map_err(|error| RedDBError::Internal(error.to_string()))?;
        }
        self.rehydrate_primary_key_indexes();
        self.rehydrate_materialized_view_descriptors()?;
        fresh_db.store().reserve_user_id_floor();
        self.inner
            .ddl_epoch
            .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        self.publish_replica_watermark(None);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::replication::{AwaitOutcome, CausalBookmark, ReplicationConfig};
    use crate::storage::StorageDeployPreset;

    #[test]
    fn durable_file_term_store_survives_reopen_and_fences_lower_cli_term() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("term_fence.rdb");

        {
            let options =
                RedDBOptions::persistent(&path).with_replication(ReplicationConfig::primary());
            let runtime = RedDBRuntime::with_options(options).expect("boot primary");
            assert_eq!(runtime.current_replication_term(), 1);
            assert_eq!(runtime.adopt_replication_term(7).expect("adopt term 7"), 7);
            assert_eq!(runtime.current_replication_term(), 7);
        }

        // Reopen with default CLI term=1: FileTermStore must preserve term=7.
        let options =
            RedDBOptions::persistent(&path).with_replication(ReplicationConfig::primary());
        let reopened = RedDBRuntime::with_options(options).expect("reopen primary");
        assert_eq!(reopened.current_replication_term(), 7);
        assert!(matches!(
            reopened
                .term_fence()
                .classify(crate::replication::FenceBoundary::Handshake, 6,),
            Ok(crate::replication::FenceVerdict::Fenced(_))
        ));
    }

    /// A primary writes a second log, so it leaves more room on its disk.
    #[test]
    fn a_promoted_replica_leaves_as_much_room_as_a_primary() {
        use crate::storage::unified::store::disk_room::RoomUse;
        let folder = tempfile::tempdir().expect("folder");
        let open = |name: &str, replication: Option<ReplicationConfig>| {
            let mut options = RedDBOptions::persistent(folder.path().join(name))
                .with_storage_profile(StorageDeployPreset::PrimaryReplicaDev.selection())
                .expect("paged profile")
                .with_replica_loop_enabled(false);
            if let Some(replication) = replication {
                options = options.with_replication(replication);
            }
            RedDBRuntime::with_options(options).expect(name)
        };
        // Below this free space a `DELETE` is refused.
        let room_to_delete = |runtime: &RedDBRuntime| {
            let store = runtime.db().store();
            store.set_free_disk_for_test(Some(0));
            let refused = store.check_disk_room(RoomUse::Frees);
            store.set_free_disk_for_test(None);
            refused.expect_err("no room").needed
        };
        let primary = open("primary.rdb", Some(ReplicationConfig::primary()));
        let of_a_primary = room_to_delete(&primary);
        // A replica with a file doesn't ask its primary for one.
        let alone = open("replica.rdb", None);
        alone.checkpoint().expect("saved");
        drop(alone);
        let replica = ReplicationConfig::replica("127.0.0.1:1");
        let replica = open("replica.rdb", Some(replica));
        assert!(room_to_delete(&replica) < of_a_primary);
        replica
            .promote_to_primary_in_process("replica-a", 2, 10)
            .expect("promoted");
        assert_eq!(room_to_delete(&replica), of_a_primary);
    }

    #[test]
    fn hot_promote_and_hot_demote_roundtrip_without_restart() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("hot_flip.rdb");
        // Seed an existing local database file so booting as a replica does
        // not attempt an initial primary snapshot download from 127.0.0.1:1.
        {
            let seed = RedDBRuntime::with_options(
                RedDBOptions::persistent(&path).with_bounded_disk_residency(false),
            )
            .expect("seed local db");
            seed.checkpoint().expect("seed checkpoint");
        }
        let options = RedDBOptions::persistent(&path)
            .with_replication(ReplicationConfig::replica("127.0.0.1:1"))
            .with_replica_loop_enabled(false);
        let runtime = RedDBRuntime::with_options(options).expect("boot replica");

        assert!(runtime.is_replica());
        assert!(runtime.primary_replication().is_none());
        assert!(runtime
            .execute_query("CREATE TABLE before_flip (id INT)")
            .is_err());

        let promoted = runtime
            .promote_to_primary_in_process("replica-a", 2, 10)
            .expect("hot promote");
        assert_eq!(promoted.term, 2);
        assert_eq!(promoted.timeline, reddb_file::TimelineId(2));
        assert!(!runtime.is_replica());
        assert_eq!(runtime.current_replication_term(), 2);
        assert!(runtime.primary_replication().is_some());

        runtime
            .execute_query("CREATE TABLE after_flip (id INT, label TEXT)")
            .expect("ddl on promoted primary");
        runtime
            .execute_query("INSERT INTO after_flip (id, label) VALUES (1, 'hot')")
            .expect("dml on promoted primary");
        let rows = runtime
            .execute_query("SELECT id, label FROM after_flip")
            .expect("select on promoted primary");
        assert_eq!(rows.result.records.len(), 1);
        assert!(runtime.primary_logical_head_lsn() > 10);

        let old_primary = runtime
            .primary_replication()
            .expect("primary active before demote");
        let demoted = runtime
            .demote_to_replica_in_process("127.0.0.1:1".into(), 3)
            .expect("hot demote");
        assert_eq!(demoted.term, 3);
        assert!(runtime.is_replica());
        assert_eq!(runtime.current_replication_term(), 3);
        assert!(runtime.primary_replication().is_none());
        assert!(old_primary.is_demoted());
        assert!(runtime
            .execute_query("INSERT INTO after_flip (id, label) VALUES (2, 'fenced')")
            .is_err());
    }

    /// The next primary used the positions of the start records for its own
    /// changes, so a node must not skip them.
    #[test]
    fn hot_demote_follows_from_before_the_records_of_its_start() {
        for since_start in ["nothing", "confirmed", "written"] {
            let dir = tempfile::tempdir().expect("tempdir");
            let path = dir.path().join("old_primary.rdb");
            let open = || {
                let options = RedDBOptions::persistent(&path)
                    .with_replication(ReplicationConfig::primary())
                    .with_replica_loop_enabled(false);
                RedDBRuntime::with_options(options).expect("boot primary")
            };
            let runtime = open();
            runtime
                .execute_query("CREATE TABLE kept (id INT)")
                .expect("create table");
            let stopped_at = runtime.primary_logical_head_lsn();
            drop(runtime);

            let runtime = open();
            let started_at = runtime.primary_logical_head_lsn();
            assert!(started_at > stopped_at);
            let expected = match since_start {
                "nothing" => stopped_at,
                "confirmed" => {
                    // A new replica starts with everything sent so far.
                    let primary = runtime.primary_replication().expect("primary");
                    assert_eq!(primary.register_replica("replica".into()), started_at);
                    started_at
                }
                _ => {
                    runtime
                        .execute_query("INSERT INTO kept (id) VALUES (1)")
                        .expect("insert");
                    runtime.primary_logical_head_lsn()
                }
            };
            runtime
                .demote_to_replica_in_process("127.0.0.1:1".into(), 2)
                .expect("demote primary");
            assert_eq!(
                runtime.current_durable_logical_lsn(),
                expected,
                "{since_start}"
            );
        }
    }

    #[test]
    fn hot_demote_wakes_blocked_commit_waiter_immediately() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("demote_wake.rdb");
        let options = RedDBOptions::persistent(&path)
            .with_replication(ReplicationConfig::primary())
            .with_replica_loop_enabled(false);
        let runtime = RedDBRuntime::with_options(options).expect("boot primary");

        let parked = runtime
            .primary_replication()
            .unwrap()
            .commit_waiter
            .next_park();
        let waiter_rt = runtime.clone();
        let started = std::time::Instant::now();
        let handle = std::thread::spawn(move || {
            waiter_rt.await_replica_acks(999, 1, std::time::Duration::from_secs(30))
        });

        parked
            .recv_timeout(std::time::Duration::from_secs(2))
            .expect("commit waiter parked");
        runtime
            .demote_to_replica_in_process("127.0.0.1:1".into(), 2)
            .expect("demote primary");

        let outcome = handle.join().expect("waiter thread joined");
        assert!(matches!(outcome, AwaitOutcome::TimedOut { .. }));
        assert!(
            started.elapsed() < std::time::Duration::from_secs(3),
            "demotion must abort blocked commit waiters immediately, took {:?}",
            started.elapsed()
        );
    }

    #[test]
    fn online_swapdb_rebootstrap_refuses_causal_serves_noncausal_and_preserves_term() {
        online_swap(|path| {
            RedDBOptions::persistent(path)
                .with_storage_profile(StorageDeployPreset::PrimaryReplicaDev.selection())
                .expect("profile")
        });
    }

    /// The old database is the one writer of its file until it is closed.
    #[test]
    fn online_swapdb_rebootstrap_works_with_single_file_storage() {
        online_swap(|path| RedDBOptions::persistent(path).with_bounded_disk_residency(false));
    }

    /// Every log of the old database has to leave with it.
    #[test]
    fn online_swapdb_rebootstrap_works_with_four_logs() {
        online_swap(|path| {
            let mut options = RedDBOptions::persistent(path)
                .with_storage_profile(StorageDeployPreset::PrimaryReplicaDev.selection())
                .expect("profile");
            options.wal_lanes = Some(4);
            options
        });
    }

    /// Creates `items` for a tenant.
    fn create_items(runtime: &RedDBRuntime, tenant: &str) {
        crate::runtime::mvcc::set_current_tenant(tenant.into());
        let created = runtime.execute_query("CREATE TABLE items (id INT PRIMARY KEY, tag TEXT)");
        crate::runtime::mvcc::clear_current_tenant();
        created.expect("create items");
    }

    fn online_swap(options: impl Fn(&std::path::Path) -> RedDBOptions) {
        use crate::ec::config::{EcFieldConfig, EcMode, EcReducer};

        let dir = tempfile::tempdir().expect("tempdir");
        let replica_path = dir.path().join("replica.rdb");
        let pending_path = reddb_file::layout::rebootstrap_pending_path(&replica_path);

        // Seed v1 database on replica_path.
        {
            let seed_v1 = RedDBRuntime::with_options(options(&replica_path)).expect("seed v1");
            for sql in [
                r#"SET CONFIG ec.wallets.fields = '["balance", "retired"]'"#,
                "SET CONFIG ec.wallets.balance.reducer = 'max'",
                "SET CONFIG ec.wallets.balance.interval_secs = 3600",
                "SET CONFIG ec.wallets.retired.mode = 'sync'",
            ] {
                seed_v1.execute_query(sql).expect(sql);
            }
            create_items(&seed_v1, "globex");
            seed_v1
                .execute_query("INSERT INTO items (id, tag) VALUES (1, 'v1-old')")
                .expect("insert v1");
            seed_v1.checkpoint().expect("checkpoint v1");
            // These can still be in the logs when the copy arrives.
            for id in 2..=40 {
                seed_v1
                    .execute_query(&format!(
                        "INSERT INTO items (id, tag) VALUES ({id}, 'v1-late')"
                    ))
                    .expect("insert late v1");
            }
        }

        let wallet = {
            let seed_v2 = RedDBRuntime::with_options(options(&pending_path)).expect("seed v2");
            for sql in [
                r#"SET CONFIG ec.wallets.fields = '["balance", "arrivals"]'"#,
                "SET CONFIG ec.wallets.balance.mode = 'sync'",
                "SET CONFIG ec.wallets.balance.reducer = 'min'",
                "SET CONFIG ec.wallets.balance.interval_secs = 7200",
                "SET CONFIG ec.wallets.arrivals.interval_secs = 1800",
            ] {
                seed_v2.execute_query(sql).expect(sql);
            }
            let wallet = seed_v2
                .db()
                .row("wallets", vec![("arrivals", Value::Float(10.0))])
                .save()
                .expect("wallet")
                .raw();
            seed_v2
                .ec_add("wallets", "arrivals", wallet, 7.0, None)
                .expect("pending arrival");
            create_items(&seed_v2, "acme");
            seed_v2
                .execute_query("INSERT INTO items (id, tag) VALUES (42, 'v2-fresh')")
                .expect("insert v2");
            seed_v2.db().store().set_config_tree(
                "replication",
                &crate::json!({
                    "last_applied_lsn": 25,
                    "rebootstrap_snapshot_token": "tok-online-25",
                }),
            );
            seed_v2.checkpoint().expect("checkpoint v2");
            wallet
        };
        reddb_file::write_rebootstrap_ready_marker(
            &replica_path,
            &reddb_file::ReplicaRebootstrapReadyMarker {
                pending_path: pending_path.clone(),
                checkpoint_lsn: 25,
                timeline: reddb_file::TimelineId(2),
            },
        )
        .expect("write ready marker");

        // Remove ready marker temporarily while booting so boot-time promotion
        // doesn't consume it — we want to test ONLINE cutover on a live runtime.
        reddb_file::discard_ready_rebootstrap_marker(&replica_path).expect("defer marker");

        let runtime = RedDBRuntime::with_options(
            options(&replica_path)
                .with_replication(ReplicationConfig::replica("127.0.0.1:1"))
                .with_replica_loop_enabled(false),
        )
        .expect("boot live replica");

        let registry = &runtime.inner.ec_registry;
        let worker = &runtime.inner.ec_worker;
        assert!(!worker.is_running());
        let mut manual = EcFieldConfig::new("wallets", "manual");
        manual.mode = EcMode::Sync;
        runtime.ec_register_field(manual);
        let check_previous = || {
            let balance = registry
                .get("wallets", "balance")
                .expect("original balance");
            assert_eq!(balance.mode, EcMode::Async);
            assert_eq!(balance.reducer, EcReducer::Max);
            assert_eq!(balance.consolidation_interval_secs, 3600);
            assert!(registry.is_ec_field("wallets", "retired"));
            assert!(registry.is_ec_field("wallets", "manual"));
            assert!(!registry.is_ec_field("wallets", "arrivals"));
            assert!(!worker.is_running());
        };
        check_previous();

        // Advance durable term to 5 BEFORE snapshot swap: snapshot must NEVER roll back term!
        assert_eq!(runtime.adopt_replication_term(5).expect("adopt term 5"), 5);

        // Re-write ready marker as if background staging just completed.
        reddb_file::write_rebootstrap_ready_marker(
            &replica_path,
            &reddb_file::ReplicaRebootstrapReadyMarker {
                pending_path: pending_path.clone(),
                checkpoint_lsn: 25,
                timeline: reddb_file::TimelineId(2),
            },
        )
        .expect("rewrite ready marker");

        // A copy that cannot be opened: the replica keeps answering with its old rows.
        let good_copy = dir.path().join("good-copy.rdb");
        std::fs::rename(&pending_path, &good_copy).expect("set the good copy aside");
        crate::storage::EmbeddedRdbArtifact::create_with_snapshot(&pending_path, b"RDST broken")
            .expect("write a broken copy");
        runtime
            .complete_online_rebootstrap(25)
            .expect_err("a broken copy cannot be opened");
        check_previous();
        let kept_rows = runtime
            .execute_query("SELECT id, tag FROM items WHERE id = 1")
            .expect("read after a failed switch");
        assert_eq!(kept_rows.result.records.len(), 1);
        assert_eq!(
            kept_rows.result.records[0].get("tag"),
            Some(&Value::text("v1-old"))
        );
        let all_rows = |when: &str| {
            let rows = runtime.execute_query("SELECT id FROM items");
            rows.unwrap_or_else(|error| panic!("{when}: {error}"))
                .result
                .records
                .len()
        };
        assert_eq!(all_rows("after a failed switch"), 40);
        let owner = || crate::runtime::red_schema::collection_creator(&runtime.db(), "items");
        assert_eq!(owner(), Some(Some("globex".to_string())));
        assert!(runtime.db_causal().is_err());
        assert!(!reddb_file::layout::rebootstrap_ready_marker_path(&replica_path).exists());
        assert!(!reddb_file::layout::rebootstrap_previous_path(&replica_path).exists());

        // The next copy is good.
        std::fs::rename(&good_copy, &pending_path).expect("put the good copy back");
        reddb_file::write_rebootstrap_ready_marker(
            &replica_path,
            &reddb_file::ReplicaRebootstrapReadyMarker {
                pending_path,
                checkpoint_lsn: 25,
                timeline: reddb_file::TimelineId(2),
            },
        )
        .expect("write the marker of the good copy");

        // Enter rebootstrap: non-causal reads still see v1, causal reads fail closed!
        runtime.inner.db.begin_rebootstrap();
        assert!(runtime.is_rebootstrapping());
        let pre_rows = runtime
            .execute_query("SELECT id, tag FROM items WHERE id = 1")
            .expect("non-causal read succeeds during rebootstrap");
        assert_eq!(pre_rows.result.records.len(), 1);
        assert_eq!(
            pre_rows.result.records[0].get("tag"),
            Some(&Value::text("v1-old"))
        );
        assert!(runtime.db_causal().is_err());
        let causal_err = runtime
            .wait_for_causal_replay(
                &CausalBookmark::new(5, 1),
                std::time::Duration::from_millis(20),
            )
            .expect_err("causal wait must refuse during rebootstrap");
        assert!(
            causal_err.to_string().contains("re-bootstrapping"),
            "unexpected error: {causal_err}"
        );

        // Execute zero-restart online swap!
        let outcome = runtime
            .complete_online_rebootstrap(25)
            .expect("online SwapDb rebootstrap succeeds");
        assert_eq!(outcome.checkpoint_lsn, 25);
        assert_eq!(outcome.timeline, reddb_file::TimelineId(2));
        assert_eq!(outcome.snapshot_token.as_deref(), Some("tok-online-25"));
        assert!(!runtime.is_rebootstrapping());
        assert!(runtime.db_causal().is_ok());

        let balance = registry.get("wallets", "balance").expect("new balance");
        assert_eq!(balance.mode, EcMode::Sync);
        assert_eq!(balance.reducer, EcReducer::Min);
        assert_eq!(balance.consolidation_interval_secs, 7200);
        assert!(!registry.is_ec_field("wallets", "retired"));
        assert!(registry.is_ec_field("wallets", "manual"));
        let deferred = registry.async_configs();
        assert_eq!(deferred.len(), 1);
        assert_eq!(deferred[0].field, "arrivals");
        assert_eq!(deferred[0].consolidation_interval_secs, 1800);
        assert!(!worker.is_running());
        assert!(matches!(
            runtime.ec_consolidate("wallets", "arrivals", Some(wallet)),
            Err(RedDBError::ReadOnly(_))
        ));
        let status = runtime.ec_status("wallets", "arrivals", wallet);
        assert_eq!(status.consolidated, 10.0);
        assert_eq!(
            (status.pending_transactions, status.pending_value),
            (1, 7.0)
        );

        // Durable FileTermStore term must NOT have regressed!
        assert_eq!(runtime.current_replication_term(), 5);

        // Post-swap queries immediately observe v2 data & rehydrated PK index without restart!
        let old_lookup = runtime
            .execute_query("SELECT id FROM items WHERE id = 1")
            .expect("old id gone");
        assert_eq!(old_lookup.result.records.len(), 0);
        assert_eq!(all_rows("after the switch"), 1);
        assert_eq!(owner(), Some(Some("acme".to_string())));
        let new_lookup = runtime
            .execute_query("SELECT id, tag FROM items WHERE id = 42")
            .expect("new id visible");
        assert_eq!(new_lookup.result.records.len(), 1);
        assert_eq!(
            new_lookup.result.records[0].get("tag"),
            Some(&Value::text("v2-fresh"))
        );
    }

    #[test]
    fn swap_db_exclusive_swap_returns_busy_without_deadlocking_in_flight_readers() {
        let swap = crate::replication::swap_db::SwapDb::new(vec![1u64, 2, 3]);
        swap.begin_rebootstrap();
        let held_reader = swap.read_noncausal();

        let busy: Result<(), ExclusiveSwapError<&str>> =
            swap.try_exclusive_swap(|_old| Ok(Arc::new(vec![9u64])));
        assert!(matches!(busy, Err(ExclusiveSwapError::Busy)));
        // Reader can still call snapshot() recursively without deadlocking!
        assert_eq!(*swap.read_noncausal(), vec![1u64, 2, 3]);
        assert!(swap.is_rebootstrapping());

        drop(held_reader);
        swap.try_exclusive_swap::<_, &str>(|old| {
            drop(old);
            Ok(Arc::new(vec![9u64, 10]))
        })
        .expect("exclusive swap succeeds once reader drops");
        swap.finish_rebootstrap();
        assert!(!swap.is_rebootstrapping());
        assert_eq!(*swap.read_causal().expect("causal ok"), vec![9u64, 10]);
    }
}
