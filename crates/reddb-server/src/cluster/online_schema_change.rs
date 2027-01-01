#![deny(
    clippy::unwrap_used,
    clippy::too_many_lines,
    clippy::cast_possible_truncation
)]

//! Cluster online schema change coordinator (Google F1 state machine & chunked backfill driver).
//!
//! # Architecture
//!
//! - Pure F1 transition rules and lease-barrier invariants live in
//!   [`reddb_topology::online_schema`].
//! - This module owns the thread-safe control-plane [`OnlineSchemaChangeManager`], the
//!   transport/persistence port [`OnlineSchemaChangeHost`], Raft-serializable
//!   [`SchemaChangeCatalogEvent`] payloads, internal RPC wire messages, resumable chunked range
//!   backfill orchestration, safe F1 rollback on cancellation or unique-constraint violations,
//!   atomic metrics, and operator JSON views.
//! - Zero direct dependency on `LiveClusterCoordinator` or HTTP routing; those bind to
//!   [`OnlineSchemaChangeHost`] as thin adapters.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};

use parking_lot::{Mutex, RwLock};
use reddb_topology::online_schema::{
    compute_lease_barrier_deadline_ms, lease_barrier_satisfied, next_add_state, next_drop_state,
    next_rollback_state, RangeBackfillCheckpoint, SchemaChangeDirection, SchemaChangeJob,
    SchemaChangeJobStatus, SchemaChangeKind, SchemaElementState,
};
use serde::{Deserialize, Serialize};

pub const INTERNAL_SCHEMA_CHANGE_SYNC_PREFIX: &str = "--__REDDB_INTERNAL_SCHEMA_CHANGE__:";
pub const INTERNAL_SCHEMA_CHANGE_BACKFILL_PREFIX: &str = "--__REDDB_INTERNAL_SCHEMA_BACKFILL__:";
pub const DEFAULT_BACKFILL_CHUNK_SIZE: usize = 512;
pub const MAX_RETAINED_SCHEMA_JOBS: usize = 128;

const _: () = assert!(DEFAULT_BACKFILL_CHUNK_SIZE >= 1);
const _: () = assert!(MAX_RETAINED_SCHEMA_JOBS >= 1);

/// Internal RPC payload sent by the control leader to every data peer to apply an F1 phase.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SchemaChangePhaseSyncRequest {
    pub job_id: String,
    pub collection: String,
    pub kind: SchemaChangeKind,
    pub direction: SchemaChangeDirection,
    pub schema_version: u64,
    pub target_state: SchemaElementState,
    pub lease_barrier_epoch: u64,
}

/// Internal RPC payload sent by the control leader to a range owner to backfill one bounded chunk.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SchemaChangeBackfillChunkRequest {
    pub job_id: String,
    pub collection: String,
    pub kind: SchemaChangeKind,
    pub schema_version: u64,
    pub range_id: u64,
    pub owner_epoch: u64,
    pub after_entity_id: u64,
    pub max_rows: usize,
}

/// Reply returned by a range owner after scanning and idempotently backfilling one chunk.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SchemaChangeBackfillChunkReply {
    pub range_id: u64,
    pub owner_epoch: u64,
    pub last_entity_id: u64,
    pub rows_scanned: u64,
    pub rows_backfilled: u64,
    pub done: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unique_violation: Option<String>,
}

pub fn encode_phase_sync_request(req: &SchemaChangePhaseSyncRequest) -> Result<String, String> {
    let json = serde_json::to_string(req)
        .map_err(|err| format!("failed to encode SchemaChangePhaseSyncRequest: {err}"))?;
    Ok(format!("{INTERNAL_SCHEMA_CHANGE_SYNC_PREFIX}{json}"))
}

pub fn decode_phase_sync_request(
    raw: &str,
) -> Result<Option<SchemaChangePhaseSyncRequest>, String> {
    let Some(payload) = raw.strip_prefix(INTERNAL_SCHEMA_CHANGE_SYNC_PREFIX) else {
        return Ok(None);
    };
    serde_json::from_str(payload)
        .map(Some)
        .map_err(|err| format!("failed to decode SchemaChangePhaseSyncRequest: {err}"))
}

pub fn encode_backfill_chunk_request(
    req: &SchemaChangeBackfillChunkRequest,
) -> Result<String, String> {
    let json = serde_json::to_string(req)
        .map_err(|err| format!("failed to encode SchemaChangeBackfillChunkRequest: {err}"))?;
    Ok(format!("{INTERNAL_SCHEMA_CHANGE_BACKFILL_PREFIX}{json}"))
}

pub fn decode_backfill_chunk_request(
    raw: &str,
) -> Result<Option<SchemaChangeBackfillChunkRequest>, String> {
    let Some(payload) = raw.strip_prefix(INTERNAL_SCHEMA_CHANGE_BACKFILL_PREFIX) else {
        return Ok(None);
    };
    serde_json::from_str(payload)
        .map(Some)
        .map_err(|err| format!("failed to decode SchemaChangeBackfillChunkRequest: {err}"))
}

pub fn encode_backfill_chunk_reply(
    reply: &SchemaChangeBackfillChunkReply,
) -> Result<String, String> {
    serde_json::to_string(reply)
        .map_err(|err| format!("failed to encode SchemaChangeBackfillChunkReply: {err}"))
}

pub fn decode_backfill_chunk_reply(raw: &str) -> Result<SchemaChangeBackfillChunkReply, String> {
    serde_json::from_str(raw)
        .map_err(|err| format!("failed to decode SchemaChangeBackfillChunkReply: {err}"))
}

/// Durable control-plane catalog events persisted in the Raft catalog log for crash recovery.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum SchemaChangeCatalogEvent {
    UpsertJob {
        job: SchemaChangeJob,
    },
    AdvancePhase {
        job_id: String,
        schema_version: u64,
        state: SchemaElementState,
        status: SchemaChangeJobStatus,
        lease_barrier_epoch: u64,
        phase_started_at_ms: u64,
        lease_barrier_deadline_ms: u64,
        updated_at_ms: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        error: Option<String>,
    },
    RecordBackfill {
        job_id: String,
        checkpoint: RangeBackfillCheckpoint,
        updated_at_ms: u64,
    },
}

/// Atomic telemetry counters for online schema change orchestration.
#[derive(Debug, Default)]
pub struct OnlineSchemaChangeMetrics {
    pub jobs_started_total: AtomicU64,
    pub jobs_completed_total: AtomicU64,
    pub jobs_cancelled_total: AtomicU64,
    pub jobs_failed_total: AtomicU64,
    pub phase_transitions_total: AtomicU64,
    pub backfill_chunks_total: AtomicU64,
    pub backfill_rows_total: AtomicU64,
    pub active_jobs: AtomicU64,
    pub rollback_transitions_total: AtomicU64,
}

impl OnlineSchemaChangeMetrics {
    pub fn snapshot(&self) -> OnlineSchemaChangeMetricsSnapshot {
        OnlineSchemaChangeMetricsSnapshot {
            jobs_started_total: self.jobs_started_total.load(Ordering::Relaxed),
            jobs_completed_total: self.jobs_completed_total.load(Ordering::Relaxed),
            jobs_cancelled_total: self.jobs_cancelled_total.load(Ordering::Relaxed),
            jobs_failed_total: self.jobs_failed_total.load(Ordering::Relaxed),
            phase_transitions_total: self.phase_transitions_total.load(Ordering::Relaxed),
            backfill_chunks_total: self.backfill_chunks_total.load(Ordering::Relaxed),
            backfill_rows_total: self.backfill_rows_total.load(Ordering::Relaxed),
            active_jobs: self.active_jobs.load(Ordering::Relaxed),
            rollback_transitions_total: self.rollback_transitions_total.load(Ordering::Relaxed),
        }
    }
}

/// Serializable point-in-time snapshot of [`OnlineSchemaChangeMetrics`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct OnlineSchemaChangeMetricsSnapshot {
    pub jobs_started_total: u64,
    pub jobs_completed_total: u64,
    pub jobs_cancelled_total: u64,
    pub jobs_failed_total: u64,
    pub phase_transitions_total: u64,
    pub backfill_chunks_total: u64,
    pub backfill_rows_total: u64,
    pub active_jobs: u64,
    pub rollback_transitions_total: u64,
}

/// Host port abstracting cluster leadership, clocks, topology, Raft persistence, and peer RPCs.
pub trait OnlineSchemaChangeHost: Send + Sync {
    fn is_control_leader(&self) -> bool;
    fn has_valid_cluster_lease(&self) -> bool;
    fn now_ms(&self) -> u64;
    /// Returns `(lease_window_ms, lease_safety_margin_ms)`.
    fn lease_barrier_window_ms(&self) -> (u64, u64);
    fn all_data_peers(&self) -> Vec<String>;
    fn live_data_peers(&self) -> Vec<String>;
    /// Returns `(range_id, owner_id, owner_epoch)` for every range belonging to `collection`.
    fn collection_ranges(&self, collection: &str) -> Vec<(u64, String, u64)>;
    fn persist_event(&self, event: SchemaChangeCatalogEvent) -> Result<(), String>;
    /// Sends an F1 phase sync RPC to `peer_id` and returns the peer's `applied_schema_version`.
    fn sync_phase_to_peer(
        &self,
        peer_id: &str,
        req: &SchemaChangePhaseSyncRequest,
    ) -> Result<u64, String>;
    /// Dispatches one bounded idempotent backfill chunk RPC to `owner_id`.
    fn execute_backfill_chunk(
        &self,
        owner_id: &str,
        req: &SchemaChangeBackfillChunkRequest,
    ) -> Result<SchemaChangeBackfillChunkReply, String>;
}

/// Error returned by [`OnlineSchemaChangeManager::request_cancel`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CancelJobError {
    NotFound(String),
    AlreadyTerminal {
        job_id: String,
        status: SchemaChangeJobStatus,
    },
    PersistenceFailed(String),
}

impl fmt::Display for CancelJobError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotFound(job_id) => write!(f, "schema change job '{job_id}' was not found"),
            Self::AlreadyTerminal { job_id, status } => write!(
                f,
                "schema change job '{job_id}' is already in terminal state '{status}'"
            ),
            Self::PersistenceFailed(reason) => {
                write!(f, "failed to persist schema change cancellation: {reason}")
            }
        }
    }
}

impl std::error::Error for CancelJobError {}

/// Outcome produced by a single [`OnlineSchemaChangeManager::step_once`] control tick.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StepOutcome {
    Idle,
    NotLeaderOrNoLease,
    WaitingForLeaseBarrier {
        job_id: String,
        schema_version: u64,
        state: SchemaElementState,
        acked_peers: usize,
        total_peers: usize,
        deadline_ms: u64,
    },
    PhaseAdvanced {
        job_id: String,
        from_state: SchemaElementState,
        to_state: SchemaElementState,
        schema_version: u64,
        status: SchemaChangeJobStatus,
    },
    BackfillProgressed {
        job_id: String,
        range_id: u64,
        rows_scanned: u64,
        rows_backfilled: u64,
        range_done: bool,
    },
    RollbackInitiated {
        job_id: String,
        from_state: SchemaElementState,
        to_state: SchemaElementState,
        schema_version: u64,
        reason: String,
    },
    JobCompleted {
        job_id: String,
        status: SchemaChangeJobStatus,
    },
    RetryLater {
        job_id: String,
        reason: String,
    },
}

#[derive(Debug)]
struct ManagerState {
    jobs: BTreeMap<String, SchemaChangeJob>,
    peer_acks: BTreeMap<String, BTreeMap<String, u64>>,
    next_schema_version: u64,
    next_job_seq: u64,
}

impl Default for ManagerState {
    fn default() -> Self {
        Self {
            jobs: BTreeMap::new(),
            peer_acks: BTreeMap::new(),
            next_schema_version: 1,
            next_job_seq: 1,
        }
    }
}

/// Control-plane orchestrator driving online schema change jobs through Google F1 phases.
#[derive(Debug)]
pub struct OnlineSchemaChangeManager {
    driver_lock: Mutex<()>,
    state: RwLock<ManagerState>,
    metrics: OnlineSchemaChangeMetrics,
    backfill_chunk_size: usize,
}

impl Default for OnlineSchemaChangeManager {
    fn default() -> Self {
        Self::new()
    }
}

impl OnlineSchemaChangeManager {
    pub fn new() -> Self {
        Self::with_backfill_chunk_size(DEFAULT_BACKFILL_CHUNK_SIZE)
    }

    pub fn with_backfill_chunk_size(chunk_size: usize) -> Self {
        Self {
            driver_lock: Mutex::new(()),
            state: RwLock::new(ManagerState::default()),
            metrics: OnlineSchemaChangeMetrics::default(),
            backfill_chunk_size: chunk_size.max(1),
        }
    }

    pub fn metrics(&self) -> &OnlineSchemaChangeMetrics {
        &self.metrics
    }

    pub fn metrics_snapshot(&self) -> OnlineSchemaChangeMetricsSnapshot {
        self.metrics.snapshot()
    }

    pub fn backfill_chunk_size(&self) -> usize {
        self.backfill_chunk_size
    }

    pub fn get_job(&self, job_id: &str) -> Option<SchemaChangeJob> {
        self.state.read().jobs.get(job_id).cloned()
    }

    pub fn list_jobs(&self) -> Vec<SchemaChangeJob> {
        let mut jobs: Vec<SchemaChangeJob> = self.state.read().jobs.values().cloned().collect();
        jobs.sort_by(|left, right| {
            right
                .created_at_ms
                .cmp(&left.created_at_ms)
                .then_with(|| right.job_id.cmp(&left.job_id))
        });
        jobs
    }

    /// Idempotently replays a durable [`SchemaChangeCatalogEvent`] into local manager state.
    pub fn apply_catalog_event(&self, event: &SchemaChangeCatalogEvent) {
        let mut state = self.state.write();
        match event {
            SchemaChangeCatalogEvent::UpsertJob { job } => {
                state.next_schema_version = state
                    .next_schema_version
                    .max(job.schema_version.saturating_add(1));
                state.jobs.insert(job.job_id.clone(), job.clone());
                let job_count = u64::try_from(state.jobs.len()).unwrap_or(u64::MAX);
                state.next_job_seq = state.next_job_seq.max(job_count.saturating_add(1));
                evict_oldest_terminal_jobs(&mut state);
            }
            SchemaChangeCatalogEvent::AdvancePhase {
                job_id,
                schema_version,
                state: next_state,
                status,
                lease_barrier_epoch,
                phase_started_at_ms,
                lease_barrier_deadline_ms,
                updated_at_ms,
                error,
            } => {
                let mut applied = true;
                if let Some(job) = state.jobs.get_mut(job_id) {
                    let downgrades_cancelling = job.status == SchemaChangeJobStatus::Cancelling
                        && *status == SchemaChangeJobStatus::Running;
                    if !job.is_terminal()
                        && !downgrades_cancelling
                        && *schema_version >= job.schema_version
                    {
                        job.schema_version = *schema_version;
                        job.state = *next_state;
                        job.status = *status;
                        job.lease_barrier_epoch = *lease_barrier_epoch;
                        job.phase_started_at_ms = *phase_started_at_ms;
                        job.lease_barrier_deadline_ms = *lease_barrier_deadline_ms;
                        job.updated_at_ms = job.updated_at_ms.max(*updated_at_ms);
                        if error.is_some() {
                            job.error = error.clone();
                        }
                    } else {
                        applied = false;
                    }
                }
                if applied {
                    state.next_schema_version = state
                        .next_schema_version
                        .max(schema_version.saturating_add(1));
                }
            }
            SchemaChangeCatalogEvent::RecordBackfill {
                job_id,
                checkpoint,
                updated_at_ms,
            } => {
                if let Some(job) = state.jobs.get_mut(job_id) {
                    let should_apply = match job.backfill.get(&checkpoint.range_id) {
                        None => true,
                        Some(existing) => {
                            checkpoint.owner_epoch > existing.owner_epoch
                                || (checkpoint.owner_epoch == existing.owner_epoch
                                    && (checkpoint.last_entity_id > existing.last_entity_id
                                        || (checkpoint.done && !existing.done)
                                        || checkpoint.rows_scanned > existing.rows_scanned))
                        }
                    };
                    if should_apply {
                        job.backfill.insert(checkpoint.range_id, checkpoint.clone());
                    }
                    job.updated_at_ms = job.updated_at_ms.max(*updated_at_ms);
                }
            }
        }
        self.refresh_active_jobs_gauge(&state);
    }

    /// Validates, persists, and enqueues a new online schema change job for `collection`.
    pub fn submit_job(
        &self,
        host: &dyn OnlineSchemaChangeHost,
        collection: String,
        kind: SchemaChangeKind,
        direction: SchemaChangeDirection,
    ) -> Result<SchemaChangeJob, String> {
        let _driver_guard = self.driver_lock.lock();
        if !host.is_control_leader() || !host.has_valid_cluster_lease() {
            return Err("node is not control leader with a valid cluster lease".to_owned());
        }
        if collection.trim().is_empty() {
            return Err("collection name must not be empty".to_owned());
        }
        if kind.element_name().trim().is_empty() {
            return Err("schema element name must not be empty".to_owned());
        }
        if kind.expected_direction() != direction {
            return Err(format!(
                "schema change kind '{}' requires direction '{}', got '{}'",
                kind.kind_name(),
                kind.expected_direction(),
                direction
            ));
        }

        let now_ms = host.now_ms();
        let job = {
            let state = self.state.read();
            if let Some(existing) = state
                .jobs
                .values()
                .find(|job| job.collection == collection && !job.is_terminal())
            {
                return Err(format!(
                    "collection '{collection}' already has active schema change job '{}'",
                    existing.job_id
                ));
            }
            let mut seq = state.next_job_seq;
            let mut job_id = format!("osc-{now_ms}-{seq:06}");
            while state.jobs.contains_key(&job_id) {
                seq = seq.saturating_add(1);
                job_id = format!("osc-{now_ms}-{seq:06}");
            }
            let base_version = state.next_schema_version.saturating_sub(1);
            SchemaChangeJob {
                job_id,
                collection,
                kind,
                direction,
                schema_version: base_version,
                state: direction.initial_state(),
                status: SchemaChangeJobStatus::Pending,
                lease_barrier_epoch: base_version,
                phase_started_at_ms: now_ms,
                lease_barrier_deadline_ms: now_ms,
                backfill: BTreeMap::new(),
                created_at_ms: now_ms,
                updated_at_ms: now_ms,
                error: None,
            }
        };

        let event = SchemaChangeCatalogEvent::UpsertJob { job: job.clone() };
        host.persist_event(event.clone())?;
        self.apply_catalog_event(&event);
        {
            let mut state = self.state.write();
            state.next_job_seq = state.next_job_seq.saturating_add(1);
        }
        self.metrics
            .jobs_started_total
            .fetch_add(1, Ordering::Relaxed);
        Ok(job)
    }

    /// Requests safe cancellation of an active schema change job.
    pub fn request_cancel(
        &self,
        host: &dyn OnlineSchemaChangeHost,
        job_id: &str,
    ) -> Result<SchemaChangeJob, CancelJobError> {
        let _driver_guard = self.driver_lock.lock();
        if !host.is_control_leader() || !host.has_valid_cluster_lease() {
            return Err(CancelJobError::PersistenceFailed(
                "node is not control leader with a valid cluster lease".to_owned(),
            ));
        }
        let current = self
            .get_job(job_id)
            .ok_or_else(|| CancelJobError::NotFound(job_id.to_owned()))?;
        if current.is_terminal() {
            return Err(CancelJobError::AlreadyTerminal {
                job_id: current.job_id,
                status: current.status,
            });
        }
        if current.status == SchemaChangeJobStatus::Cancelling {
            return Ok(current);
        }
        if current.direction == SchemaChangeDirection::Drop
            && current.status == SchemaChangeJobStatus::Running
        {
            return Err(CancelJobError::PersistenceFailed(
                "cannot cancel an in-flight drop schema change once phase propagation has begun"
                    .to_owned(),
            ));
        }

        let now_ms = host.now_ms();
        let next_status = if current.status == SchemaChangeJobStatus::Pending {
            SchemaChangeJobStatus::Cancelled
        } else {
            SchemaChangeJobStatus::Cancelling
        };
        let event = SchemaChangeCatalogEvent::AdvancePhase {
            job_id: current.job_id.clone(),
            schema_version: current.schema_version,
            state: current.state,
            status: next_status,
            lease_barrier_epoch: current.lease_barrier_epoch,
            phase_started_at_ms: current.phase_started_at_ms,
            lease_barrier_deadline_ms: current.lease_barrier_deadline_ms,
            updated_at_ms: now_ms,
            error: current.error.clone(),
        };
        host.persist_event(event.clone())
            .map_err(CancelJobError::PersistenceFailed)?;
        self.apply_catalog_event(&event);
        if next_status == SchemaChangeJobStatus::Cancelled {
            self.metrics
                .jobs_cancelled_total
                .fetch_add(1, Ordering::Relaxed);
        }
        Ok(self
            .get_job(job_id)
            .expect("invariant: cancelled job remains present in manager state"))
    }

    /// Executes one deterministic control-plane tick across active online schema change jobs.
    pub fn step_once(&self, host: &dyn OnlineSchemaChangeHost) -> StepOutcome {
        let _driver_guard = self.driver_lock.lock();
        if !host.is_control_leader() || !host.has_valid_cluster_lease() {
            return StepOutcome::NotLeaderOrNoLease;
        }
        let active_jobs = self.sorted_active_jobs();
        if active_jobs.is_empty() {
            return StepOutcome::Idle;
        }
        let mut first_wait: Option<StepOutcome> = None;
        for job in active_jobs {
            let outcome = self.step_single_job(host, job);
            match outcome {
                StepOutcome::WaitingForLeaseBarrier { .. } => {
                    if first_wait.is_none() {
                        first_wait = Some(outcome);
                    }
                }
                other => return other,
            }
        }
        first_wait.unwrap_or(StepOutcome::Idle)
    }

    /// Operator JSON view of all tracked schema change jobs and telemetry metrics.
    pub fn list_jobs_json(&self) -> serde_json::Value {
        let jobs = self.list_jobs();
        let active_jobs = jobs.iter().filter(|job| !job.is_terminal()).count();
        let metrics = self.metrics_snapshot();
        serde_json::json!({
            "ok": true,
            "active_jobs": active_jobs,
            "total_jobs": jobs.len(),
            "metrics": metrics,
            "jobs": jobs,
        })
    }

    /// Operator JSON view for a single schema change job, including peer acks and backfill summary.
    pub fn job_json(&self, job_id: &str) -> Option<serde_json::Value> {
        let (job, acked_peers) = {
            let state = self.state.read();
            let job = state.jobs.get(job_id)?.clone();
            let acked = state.peer_acks.get(job_id).cloned().unwrap_or_default();
            (job, acked)
        };
        let ranges_total = job.backfill.len();
        let ranges_done = job.backfill.values().filter(|cp| cp.done).count();
        let (rows_scanned, rows_backfilled) = job.backfill_totals();
        Some(serde_json::json!({
            "ok": true,
            "job": job,
            "acked_peers": acked_peers,
            "backfill_summary": {
                "ranges_total": ranges_total,
                "ranges_done": ranges_done,
                "rows_scanned": rows_scanned,
                "rows_backfilled": rows_backfilled,
            }
        }))
    }

    fn sorted_active_jobs(&self) -> Vec<SchemaChangeJob> {
        let mut active: Vec<SchemaChangeJob> = self
            .state
            .read()
            .jobs
            .values()
            .filter(|job| !job.is_terminal())
            .cloned()
            .collect();
        active.sort_by(|left, right| {
            left.created_at_ms
                .cmp(&right.created_at_ms)
                .then_with(|| left.job_id.cmp(&right.job_id))
        });
        active
    }

    fn step_single_job(
        &self,
        host: &dyn OnlineSchemaChangeHost,
        job: SchemaChangeJob,
    ) -> StepOutcome {
        match job.status {
            SchemaChangeJobStatus::Pending => self.start_pending_job(host, &job),
            SchemaChangeJobStatus::Running => self.step_running_job(host, &job),
            SchemaChangeJobStatus::Cancelling => self.step_cancelling_job(host, &job),
            SchemaChangeJobStatus::Completed
            | SchemaChangeJobStatus::Cancelled
            | SchemaChangeJobStatus::Failed => StepOutcome::Idle,
        }
    }

    fn start_pending_job(
        &self,
        host: &dyn OnlineSchemaChangeHost,
        job: &SchemaChangeJob,
    ) -> StepOutcome {
        let next_state = match job.direction {
            SchemaChangeDirection::Add => next_add_state(job.state),
            SchemaChangeDirection::Drop => next_drop_state(job.state),
        };
        let Some(target_state) = next_state else {
            return self.finalize_job(host, job, SchemaChangeJobStatus::Completed);
        };
        self.transition_job_phase(
            host,
            job,
            target_state,
            SchemaChangeJobStatus::Running,
            None,
            false,
        )
    }

    fn step_running_job(
        &self,
        host: &dyn OnlineSchemaChangeHost,
        job: &SchemaChangeJob,
    ) -> StepOutcome {
        if let Some(wait) = self.ensure_lease_barrier(host, job) {
            return wait;
        }
        if job.direction == SchemaChangeDirection::Add && job.state == SchemaElementState::Backfill
        {
            if let Some(outcome) = self.step_backfill_phase(host, job) {
                return outcome;
            }
        }
        let next_state = match job.direction {
            SchemaChangeDirection::Add => next_add_state(job.state),
            SchemaChangeDirection::Drop => next_drop_state(job.state),
        };
        match next_state {
            Some(target_state) => self.transition_job_phase(
                host,
                job,
                target_state,
                SchemaChangeJobStatus::Running,
                None,
                false,
            ),
            None => self.finalize_job(host, job, SchemaChangeJobStatus::Completed),
        }
    }

    fn step_cancelling_job(
        &self,
        host: &dyn OnlineSchemaChangeHost,
        job: &SchemaChangeJob,
    ) -> StepOutcome {
        if let Some(wait) = self.ensure_lease_barrier(host, job) {
            return wait;
        }
        let next_state = if job.state == SchemaElementState::Public {
            next_drop_state(job.state)
        } else {
            next_rollback_state(job.state)
        };
        match next_state {
            Some(target_state) => self.transition_job_phase(
                host,
                job,
                target_state,
                SchemaChangeJobStatus::Cancelling,
                job.error.clone(),
                true,
            ),
            None => {
                let terminal = if job.error.is_some() {
                    SchemaChangeJobStatus::Failed
                } else {
                    SchemaChangeJobStatus::Cancelled
                };
                self.finalize_job(host, job, terminal)
            }
        }
    }

    fn step_backfill_phase(
        &self,
        host: &dyn OnlineSchemaChangeHost,
        job: &SchemaChangeJob,
    ) -> Option<StepOutcome> {
        if !job.kind.requires_backfill() {
            return None;
        }
        let mut ranges = host.collection_ranges(&job.collection);
        ranges.sort_by_key(|(range_id, _, _)| *range_id);
        let next_range = ranges.into_iter().find(|(range_id, _, _)| {
            job.backfill
                .get(range_id)
                .is_none_or(|checkpoint| !checkpoint.done)
        })?;

        let (range_id, owner_id, owner_epoch) = next_range;
        let prev = job
            .backfill
            .get(&range_id)
            .cloned()
            .unwrap_or_else(|| RangeBackfillCheckpoint::initial(range_id, owner_epoch));
        let req = SchemaChangeBackfillChunkRequest {
            job_id: job.job_id.clone(),
            collection: job.collection.clone(),
            kind: job.kind.clone(),
            schema_version: job.schema_version,
            range_id,
            owner_epoch,
            after_entity_id: prev.last_entity_id,
            max_rows: self.backfill_chunk_size,
        };

        match host.execute_backfill_chunk(&owner_id, &req) {
            Ok(reply) => {
                if reply.owner_epoch < owner_epoch {
                    return Some(StepOutcome::RetryLater {
                        job_id: job.job_id.clone(),
                        reason: format!(
                            "stale backfill reply for range {range_id}: expected epoch {owner_epoch}, got {}",
                            reply.owner_epoch
                        ),
                    });
                }
                if let Some(violation) = reply.unique_violation {
                    return Some(self.initiate_backfill_rollback(host, job, violation));
                }
                let checkpoint = RangeBackfillCheckpoint {
                    range_id,
                    owner_epoch: reply.owner_epoch,
                    last_entity_id: reply.last_entity_id.max(prev.last_entity_id),
                    rows_scanned: prev.rows_scanned.saturating_add(reply.rows_scanned),
                    rows_backfilled: prev.rows_backfilled.saturating_add(reply.rows_backfilled),
                    done: reply.done,
                };
                let event = SchemaChangeCatalogEvent::RecordBackfill {
                    job_id: job.job_id.clone(),
                    checkpoint,
                    updated_at_ms: host.now_ms(),
                };
                if let Err(err) = host.persist_event(event.clone()) {
                    return Some(StepOutcome::RetryLater {
                        job_id: job.job_id.clone(),
                        reason: format!("failed to persist backfill checkpoint: {err}"),
                    });
                }
                self.apply_catalog_event(&event);
                self.metrics
                    .backfill_chunks_total
                    .fetch_add(1, Ordering::Relaxed);
                self.metrics
                    .backfill_rows_total
                    .fetch_add(reply.rows_backfilled, Ordering::Relaxed);
                Some(StepOutcome::BackfillProgressed {
                    job_id: job.job_id.clone(),
                    range_id,
                    rows_scanned: reply.rows_scanned,
                    rows_backfilled: reply.rows_backfilled,
                    range_done: reply.done,
                })
            }
            Err(err) if is_unique_violation_error(&err) => {
                Some(self.initiate_backfill_rollback(host, job, err))
            }
            Err(err) => Some(StepOutcome::RetryLater {
                job_id: job.job_id.clone(),
                reason: err,
            }),
        }
    }

    fn initiate_backfill_rollback(
        &self,
        host: &dyn OnlineSchemaChangeHost,
        job: &SchemaChangeJob,
        reason: String,
    ) -> StepOutcome {
        let target_state = next_rollback_state(job.state)
            .expect("invariant: backfill state always has a valid F1 rollback predecessor");
        let outcome = self.transition_job_phase(
            host,
            job,
            target_state,
            SchemaChangeJobStatus::Cancelling,
            Some(reason.clone()),
            true,
        );
        match outcome {
            StepOutcome::PhaseAdvanced {
                job_id,
                from_state,
                to_state,
                schema_version,
                ..
            } => StepOutcome::RollbackInitiated {
                job_id,
                from_state,
                to_state,
                schema_version,
                reason,
            },
            other => other,
        }
    }

    fn ensure_lease_barrier(
        &self,
        host: &dyn OnlineSchemaChangeHost,
        job: &SchemaChangeJob,
    ) -> Option<StepOutcome> {
        let all_peers = host.all_data_peers();
        let live_peers = host.live_data_peers();
        self.sync_unacked_live_peers(host, job, &live_peers);

        let acked_map = self
            .state
            .read()
            .peer_acks
            .get(&job.job_id)
            .cloned()
            .unwrap_or_default();
        let now_ms = host.now_ms();
        if lease_barrier_satisfied(job, now_ms, &all_peers, &live_peers, &acked_map) {
            return None;
        }
        let acked_count = all_peers
            .iter()
            .filter(|peer| {
                acked_map
                    .get(*peer)
                    .is_some_and(|&ver| ver >= job.schema_version)
            })
            .count();
        Some(StepOutcome::WaitingForLeaseBarrier {
            job_id: job.job_id.clone(),
            schema_version: job.schema_version,
            state: job.state,
            acked_peers: acked_count,
            total_peers: all_peers.len(),
            deadline_ms: job.lease_barrier_deadline_ms,
        })
    }

    fn sync_unacked_live_peers(
        &self,
        host: &dyn OnlineSchemaChangeHost,
        job: &SchemaChangeJob,
        live_peers: &[String],
    ) {
        let unacked: Vec<String> = {
            let state = self.state.read();
            let acked = state.peer_acks.get(&job.job_id);
            live_peers
                .iter()
                .filter(|peer| {
                    acked
                        .and_then(|map| map.get(*peer))
                        .is_none_or(|&ver| ver < job.schema_version)
                })
                .cloned()
                .collect()
        };
        if unacked.is_empty() {
            return;
        }
        let req = phase_sync_request_for_job(job);
        for peer_id in unacked {
            if let Ok(applied_version) = host.sync_phase_to_peer(&peer_id, &req) {
                let mut state = self.state.write();
                let entry = state
                    .peer_acks
                    .entry(job.job_id.clone())
                    .or_default()
                    .entry(peer_id)
                    .or_insert(0);
                *entry = (*entry).max(applied_version);
            }
        }
    }

    fn transition_job_phase(
        &self,
        host: &dyn OnlineSchemaChangeHost,
        job: &SchemaChangeJob,
        target_state: SchemaElementState,
        target_status: SchemaChangeJobStatus,
        error: Option<String>,
        is_rollback: bool,
    ) -> StepOutcome {
        assert!(
            job.state.is_f1_compatible(target_state),
            "invariant: F1 phase transition {} -> {} must preserve state compatibility",
            job.state,
            target_state
        );
        let now_ms = host.now_ms();
        let (lease_window_ms, lease_safety_margin_ms) = host.lease_barrier_window_ms();
        let deadline_ms =
            compute_lease_barrier_deadline_ms(now_ms, lease_window_ms, lease_safety_margin_ms);
        let next_version = {
            let state = self.state.read();
            state
                .next_schema_version
                .max(job.schema_version.saturating_add(1))
        };
        let next_barrier_epoch = job.lease_barrier_epoch.saturating_add(1);
        let event = SchemaChangeCatalogEvent::AdvancePhase {
            job_id: job.job_id.clone(),
            schema_version: next_version,
            state: target_state,
            status: target_status,
            lease_barrier_epoch: next_barrier_epoch,
            phase_started_at_ms: now_ms,
            lease_barrier_deadline_ms: deadline_ms,
            updated_at_ms: now_ms,
            error,
        };
        if let Err(err) = host.persist_event(event.clone()) {
            return StepOutcome::RetryLater {
                job_id: job.job_id.clone(),
                reason: format!("failed to persist phase transition: {err}"),
            };
        }
        self.apply_catalog_event(&event);
        self.metrics
            .phase_transitions_total
            .fetch_add(1, Ordering::Relaxed);
        if is_rollback {
            self.metrics
                .rollback_transitions_total
                .fetch_add(1, Ordering::Relaxed);
        }
        let updated = self
            .get_job(&job.job_id)
            .expect("invariant: transitioned job remains present in manager state");
        let live_peers = host.live_data_peers();
        self.sync_unacked_live_peers(host, &updated, &live_peers);

        StepOutcome::PhaseAdvanced {
            job_id: updated.job_id,
            from_state: job.state,
            to_state: target_state,
            schema_version: next_version,
            status: target_status,
        }
    }

    fn finalize_job(
        &self,
        host: &dyn OnlineSchemaChangeHost,
        job: &SchemaChangeJob,
        terminal_status: SchemaChangeJobStatus,
    ) -> StepOutcome {
        assert!(
            terminal_status.is_terminal(),
            "invariant: finalize_job requires a terminal status"
        );
        let now_ms = host.now_ms();
        let event = SchemaChangeCatalogEvent::AdvancePhase {
            job_id: job.job_id.clone(),
            schema_version: job.schema_version,
            state: job.state,
            status: terminal_status,
            lease_barrier_epoch: job.lease_barrier_epoch,
            phase_started_at_ms: job.phase_started_at_ms,
            lease_barrier_deadline_ms: job.lease_barrier_deadline_ms,
            updated_at_ms: now_ms,
            error: job.error.clone(),
        };
        if let Err(err) = host.persist_event(event.clone()) {
            return StepOutcome::RetryLater {
                job_id: job.job_id.clone(),
                reason: format!("failed to persist job completion: {err}"),
            };
        }
        self.apply_catalog_event(&event);
        match terminal_status {
            SchemaChangeJobStatus::Completed => {
                self.metrics
                    .jobs_completed_total
                    .fetch_add(1, Ordering::Relaxed);
            }
            SchemaChangeJobStatus::Cancelled => {
                self.metrics
                    .jobs_cancelled_total
                    .fetch_add(1, Ordering::Relaxed);
            }
            SchemaChangeJobStatus::Failed => {
                self.metrics
                    .jobs_failed_total
                    .fetch_add(1, Ordering::Relaxed);
            }
            SchemaChangeJobStatus::Pending
            | SchemaChangeJobStatus::Running
            | SchemaChangeJobStatus::Cancelling => {}
        }
        StepOutcome::JobCompleted {
            job_id: job.job_id.clone(),
            status: terminal_status,
        }
    }

    fn refresh_active_jobs_gauge(&self, state: &ManagerState) {
        let active = state.jobs.values().filter(|job| !job.is_terminal()).count();
        let active_u64 = u64::try_from(active).unwrap_or(u64::MAX);
        self.metrics
            .active_jobs
            .store(active_u64, Ordering::Relaxed);
    }
}

fn phase_sync_request_for_job(job: &SchemaChangeJob) -> SchemaChangePhaseSyncRequest {
    SchemaChangePhaseSyncRequest {
        job_id: job.job_id.clone(),
        collection: job.collection.clone(),
        kind: job.kind.clone(),
        direction: job.direction,
        schema_version: job.schema_version,
        target_state: job.state,
        lease_barrier_epoch: job.lease_barrier_epoch,
    }
}

fn evict_oldest_terminal_jobs(state: &mut ManagerState) {
    while state.jobs.len() > MAX_RETAINED_SCHEMA_JOBS {
        let oldest_terminal = state
            .jobs
            .values()
            .filter(|job| job.is_terminal())
            .min_by(|left, right| {
                left.updated_at_ms
                    .cmp(&right.updated_at_ms)
                    .then_with(|| left.job_id.cmp(&right.job_id))
            })
            .map(|job| job.job_id.clone());
        let Some(job_id) = oldest_terminal else {
            break;
        };
        state.jobs.remove(&job_id);
        state.peer_acks.remove(&job_id);
    }
}

fn is_unique_violation_error(message: &str) -> bool {
    let lower = message.to_ascii_lowercase();
    lower.contains("duplicate key")
        || lower.contains("unique constraint")
        || lower.contains("unique index")
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeSet, HashSet};

    use reddb_topology::online_schema::verify_f1_two_version_invariant;

    use super::*;

    #[derive(Debug)]
    struct MockHostInner {
        is_leader: bool,
        has_lease: bool,
        now_ms: u64,
        lease_window_ms: u64,
        lease_safety_margin_ms: u64,
        all_peers: Vec<String>,
        partitioned_peers: BTreeSet<String>,
        /// Peer schema state: peer_id -> (schema_version, state).
        peer_states: BTreeMap<String, (u64, SchemaElementState)>,
        /// Collection ranges: collection -> Vec<(range_id, owner_id, owner_epoch)>.
        ranges: BTreeMap<String, Vec<(u64, String, u64)>>,
        /// Range rows: range_id -> Vec<(entity_id, key_value)>.
        range_rows: BTreeMap<u64, Vec<(u64, String)>>,
        /// Already-backfilled unique keys per (job_id, key) -> entity_id.
        indexed_keys: BTreeMap<(String, String), u64>,
        /// Recorded backfill calls: (range_id, after_entity_id).
        backfill_calls: Vec<(u64, u64)>,
        /// Durable Raft event log.
        event_log: Vec<SchemaChangeCatalogEvent>,
    }

    struct MockSchemaChangeHost {
        inner: Mutex<MockHostInner>,
    }

    impl MockSchemaChangeHost {
        fn new(peers: &[&str], initial_state: SchemaElementState) -> Self {
            let all_peers: Vec<String> = peers.iter().map(|p| (*p).to_owned()).collect();
            let mut peer_states = BTreeMap::new();
            for peer in &all_peers {
                peer_states.insert(peer.clone(), (0, initial_state));
            }
            Self {
                inner: Mutex::new(MockHostInner {
                    is_leader: true,
                    has_lease: true,
                    now_ms: 1_000,
                    lease_window_ms: 10_000,
                    lease_safety_margin_ms: 2_000,
                    all_peers,
                    partitioned_peers: BTreeSet::new(),
                    peer_states,
                    ranges: BTreeMap::new(),
                    range_rows: BTreeMap::new(),
                    indexed_keys: BTreeMap::new(),
                    backfill_calls: Vec::new(),
                    event_log: Vec::new(),
                }),
            }
        }

        fn reset_peers(&self, version: u64, state: SchemaElementState) {
            let mut inner = self.inner.lock();
            let peers = inner.all_peers.clone();
            for peer in peers {
                inner.peer_states.insert(peer, (version, state));
            }
        }

        fn set_ranges(&self, collection: &str, ranges: Vec<(u64, &str, u64)>) {
            let mut inner = self.inner.lock();
            inner.ranges.insert(
                collection.to_owned(),
                ranges
                    .into_iter()
                    .map(|(rid, owner, epoch)| (rid, owner.to_owned(), epoch))
                    .collect(),
            );
        }

        fn set_range_rows(&self, range_id: u64, rows: Vec<(u64, &str)>) {
            let mut inner = self.inner.lock();
            inner.range_rows.insert(
                range_id,
                rows.into_iter()
                    .map(|(eid, val)| (eid, val.to_owned()))
                    .collect(),
            );
        }

        fn partition_peer(&self, peer_id: &str) {
            self.inner
                .lock()
                .partitioned_peers
                .insert(peer_id.to_owned());
        }

        fn advance_clock_ms(&self, delta_ms: u64) {
            let mut inner = self.inner.lock();
            inner.now_ms = inner.now_ms.saturating_add(delta_ms);
        }

        fn event_log(&self) -> Vec<SchemaChangeCatalogEvent> {
            self.inner.lock().event_log.clone()
        }

        fn backfill_calls(&self) -> Vec<(u64, u64)> {
            self.inner.lock().backfill_calls.clone()
        }

        fn assert_live_f1_invariant(&self) {
            let inner = self.inner.lock();
            let live_observed: BTreeMap<String, (u64, SchemaElementState)> = inner
                .peer_states
                .iter()
                .filter(|(peer, _)| !inner.partitioned_peers.contains(*peer))
                .map(|(peer, val)| (peer.clone(), *val))
                .collect();
            verify_f1_two_version_invariant(&live_observed)
                .expect("F1 two-version invariant must hold across all live leased peers");
        }
    }

    impl OnlineSchemaChangeHost for MockSchemaChangeHost {
        fn is_control_leader(&self) -> bool {
            self.inner.lock().is_leader
        }

        fn has_valid_cluster_lease(&self) -> bool {
            self.inner.lock().has_lease
        }

        fn now_ms(&self) -> u64 {
            self.inner.lock().now_ms
        }

        fn lease_barrier_window_ms(&self) -> (u64, u64) {
            let inner = self.inner.lock();
            (inner.lease_window_ms, inner.lease_safety_margin_ms)
        }

        fn all_data_peers(&self) -> Vec<String> {
            self.inner.lock().all_peers.clone()
        }

        fn live_data_peers(&self) -> Vec<String> {
            let inner = self.inner.lock();
            inner
                .all_peers
                .iter()
                .filter(|peer| !inner.partitioned_peers.contains(*peer))
                .cloned()
                .collect()
        }

        fn collection_ranges(&self, collection: &str) -> Vec<(u64, String, u64)> {
            self.inner
                .lock()
                .ranges
                .get(collection)
                .cloned()
                .unwrap_or_default()
        }

        fn persist_event(&self, event: SchemaChangeCatalogEvent) -> Result<(), String> {
            self.inner.lock().event_log.push(event);
            Ok(())
        }

        fn sync_phase_to_peer(
            &self,
            peer_id: &str,
            req: &SchemaChangePhaseSyncRequest,
        ) -> Result<u64, String> {
            let mut inner = self.inner.lock();
            if inner.partitioned_peers.contains(peer_id) {
                return Err(format!("peer '{peer_id}' is partitioned"));
            }
            let current = inner
                .peer_states
                .get(peer_id)
                .copied()
                .unwrap_or((0, SchemaElementState::Absent));
            if req.schema_version >= current.0 {
                inner
                    .peer_states
                    .insert(peer_id.to_owned(), (req.schema_version, req.target_state));
            }
            // Verify the F1 two-version invariant immediately after EVERY single peer update!
            let live_observed: BTreeMap<String, (u64, SchemaElementState)> = inner
                .peer_states
                .iter()
                .filter(|(peer, _)| !inner.partitioned_peers.contains(*peer))
                .map(|(peer, val)| (peer.clone(), *val))
                .collect();
            verify_f1_two_version_invariant(&live_observed)
                .expect("F1 two-version invariant violated mid-broadcast");
            Ok(inner
                .peer_states
                .get(peer_id)
                .map_or(req.schema_version, |(ver, _)| *ver))
        }

        fn execute_backfill_chunk(
            &self,
            owner_id: &str,
            req: &SchemaChangeBackfillChunkRequest,
        ) -> Result<SchemaChangeBackfillChunkReply, String> {
            let mut inner = self.inner.lock();
            if inner.partitioned_peers.contains(owner_id) {
                return Err(format!("owner '{owner_id}' is partitioned"));
            }
            inner
                .backfill_calls
                .push((req.range_id, req.after_entity_id));
            let rows = inner
                .range_rows
                .get(&req.range_id)
                .cloned()
                .unwrap_or_default();
            let remaining: Vec<(u64, String)> = rows
                .into_iter()
                .filter(|(eid, _)| *eid > req.after_entity_id)
                .collect();
            let chunk: Vec<(u64, String)> = remaining.iter().take(req.max_rows).cloned().collect();
            let done = chunk.len() == remaining.len();
            let unique = matches!(req.kind, SchemaChangeKind::CreateIndex { unique: true, .. });
            let mut last_entity_id = req.after_entity_id;
            let mut rows_scanned = 0u64;
            let mut rows_backfilled = 0u64;
            let mut seen_in_chunk = HashSet::new();
            for (eid, val) in chunk {
                rows_scanned = rows_scanned.saturating_add(1);
                last_entity_id = last_entity_id.max(eid);
                if unique {
                    let key = (req.job_id.clone(), val.clone());
                    if let Some(&existing_eid) = inner.indexed_keys.get(&key) {
                        if existing_eid != eid {
                            return Ok(SchemaChangeBackfillChunkReply {
                                range_id: req.range_id,
                                owner_epoch: req.owner_epoch,
                                last_entity_id,
                                rows_scanned,
                                rows_backfilled,
                                done: false,
                                unique_violation: Some(format!(
                                    "duplicate key '{val}' violates unique index (existing entity {existing_eid}, conflicting entity {eid})"
                                )),
                            });
                        }
                        continue;
                    }
                    if !seen_in_chunk.insert(val.clone()) {
                        return Ok(SchemaChangeBackfillChunkReply {
                            range_id: req.range_id,
                            owner_epoch: req.owner_epoch,
                            last_entity_id,
                            rows_scanned,
                            rows_backfilled,
                            done: false,
                            unique_violation: Some(format!(
                                "duplicate key '{val}' violates unique index within chunk"
                            )),
                        });
                    }
                    inner.indexed_keys.insert(key, eid);
                }
                rows_backfilled = rows_backfilled.saturating_add(1);
            }
            Ok(SchemaChangeBackfillChunkReply {
                range_id: req.range_id,
                owner_epoch: req.owner_epoch,
                last_entity_id,
                rows_scanned,
                rows_backfilled,
                done,
                unique_violation: None,
            })
        }
    }

    fn create_index_kind(unique: bool) -> SchemaChangeKind {
        SchemaChangeKind::CreateIndex {
            index_name: "idx_orders_email".to_owned(),
            columns: vec!["email".to_owned()],
            method: "btree".to_owned(),
            unique,
            predicate_sql: None,
            raw_sql: "CREATE INDEX idx_orders_email ON orders (email)".to_owned(),
        }
    }

    fn drop_index_kind() -> SchemaChangeKind {
        SchemaChangeKind::DropIndex {
            index_name: "idx_orders_email".to_owned(),
            raw_sql: "DROP INDEX idx_orders_email ON orders".to_owned(),
        }
    }

    #[test]
    fn full_add_lifecycle_preserves_f1_invariant_at_every_tick() {
        let host = MockSchemaChangeHost::new(&["n1", "n2", "n3"], SchemaElementState::Absent);
        host.set_ranges("orders", vec![(10, "n1", 1), (11, "n2", 1)]);
        host.set_range_rows(10, vec![(1, "a@x.com"), (2, "b@x.com"), (3, "c@x.com")]);
        host.set_range_rows(11, vec![(4, "d@x.com"), (5, "e@x.com")]);

        let manager = OnlineSchemaChangeManager::with_backfill_chunk_size(2);
        let job = manager
            .submit_job(
                &host,
                "orders".to_owned(),
                create_index_kind(true),
                SchemaChangeDirection::Add,
            )
            .expect("submit Add job");
        assert_eq!(job.state, SchemaElementState::Absent);
        assert_eq!(job.status, SchemaChangeJobStatus::Pending);

        // Concurrent submission on the same collection is rejected while active.
        assert!(manager
            .submit_job(
                &host,
                "orders".to_owned(),
                create_index_kind(false),
                SchemaChangeDirection::Add,
            )
            .is_err());

        let mut observed_phases = Vec::new();
        for _ in 0..32 {
            let outcome = manager.step_once(&host);
            host.assert_live_f1_invariant();
            match outcome {
                StepOutcome::PhaseAdvanced { to_state, .. } => observed_phases.push(to_state),
                StepOutcome::JobCompleted { status, .. } => {
                    assert_eq!(status, SchemaChangeJobStatus::Completed);
                    break;
                }
                StepOutcome::BackfillProgressed { .. } => {}
                other => panic!("unexpected outcome during healthy Add lifecycle: {other:?}"),
            }
        }

        assert_eq!(
            observed_phases,
            vec![
                SchemaElementState::DeleteOnly,
                SchemaElementState::WriteOnly,
                SchemaElementState::Backfill,
                SchemaElementState::Public,
            ]
        );
        let final_job = manager.get_job(&job.job_id).expect("final job");
        assert_eq!(final_job.status, SchemaChangeJobStatus::Completed);
        assert_eq!(final_job.state, SchemaElementState::Public);
        assert_eq!(final_job.backfill_totals(), (5, 5));

        let snap = manager.metrics_snapshot();
        assert_eq!(snap.jobs_started_total, 1);
        assert_eq!(snap.jobs_completed_total, 1);
        assert_eq!(snap.active_jobs, 0);
        assert_eq!(snap.phase_transitions_total, 4);
        assert_eq!(snap.backfill_rows_total, 5);
        assert_eq!(snap.backfill_chunks_total, 3);

        let list_json = manager.list_jobs_json();
        assert_eq!(
            list_json.get("ok").and_then(serde_json::Value::as_bool),
            Some(true)
        );
        let detail_json = manager.job_json(&job.job_id).expect("job_json");
        assert_eq!(
            detail_json
                .pointer("/backfill_summary/rows_backfilled")
                .and_then(serde_json::Value::as_u64),
            Some(5)
        );
    }

    #[test]
    fn partitioned_peer_blocks_phase_transition_until_lease_barrier_deadline_expires() {
        let host = MockSchemaChangeHost::new(&["n1", "n2", "n3"], SchemaElementState::Absent);
        host.partition_peer("n3");

        let manager = OnlineSchemaChangeManager::new();
        let job = manager
            .submit_job(
                &host,
                "orders".to_owned(),
                create_index_kind(false),
                SchemaChangeDirection::Add,
            )
            .expect("submit job");

        // Tick 1: Pending -> DeleteOnly (syncs n1 and n2; n3 is partitioned).
        let first = manager.step_once(&host);
        assert!(matches!(
            first,
            StepOutcome::PhaseAdvanced {
                to_state: SchemaElementState::DeleteOnly,
                schema_version: 1,
                ..
            }
        ));
        host.assert_live_f1_invariant();

        // Before lease barrier deadline (1_000 + 10_000 + 2_000 = 13_000), MUST wait!
        host.advance_clock_ms(11_999);
        let waiting = manager.step_once(&host);
        assert!(matches!(
            waiting,
            StepOutcome::WaitingForLeaseBarrier {
                schema_version: 1,
                state: SchemaElementState::DeleteOnly,
                acked_peers: 2,
                total_peers: 3,
                deadline_ms: 13_000,
                ..
            }
        ));

        // Cross the exact deadline: partitioned n3's lease has expired -> advances to WriteOnly!
        host.advance_clock_ms(1);
        let advanced = manager.step_once(&host);
        assert!(matches!(
            advanced,
            StepOutcome::PhaseAdvanced {
                from_state: SchemaElementState::DeleteOnly,
                to_state: SchemaElementState::WriteOnly,
                schema_version: 2,
                ..
            }
        ));
        host.assert_live_f1_invariant();
        let current = manager.get_job(&job.job_id).expect("job");
        assert_eq!(current.state, SchemaElementState::WriteOnly);
    }

    #[test]
    fn leader_crash_mid_backfill_resumes_from_exact_persisted_checkpoint() {
        let host = MockSchemaChangeHost::new(&["n1", "n2", "n3"], SchemaElementState::Absent);
        host.set_ranges("orders", vec![(20, "n1", 3)]);
        host.set_range_rows(
            20,
            vec![(10, "k1"), (20, "k2"), (30, "k3"), (40, "k4"), (50, "k5")],
        );

        let leader_one = OnlineSchemaChangeManager::with_backfill_chunk_size(2);
        let job = leader_one
            .submit_job(
                &host,
                "orders".to_owned(),
                create_index_kind(false),
                SchemaChangeDirection::Add,
            )
            .expect("submit job");

        // Advance through DeleteOnly -> WriteOnly -> Backfill -> 1st backfill chunk (eids 10, 20).
        assert!(matches!(
            leader_one.step_once(&host),
            StepOutcome::PhaseAdvanced {
                to_state: SchemaElementState::DeleteOnly,
                ..
            }
        ));
        assert!(matches!(
            leader_one.step_once(&host),
            StepOutcome::PhaseAdvanced {
                to_state: SchemaElementState::WriteOnly,
                ..
            }
        ));
        assert!(matches!(
            leader_one.step_once(&host),
            StepOutcome::PhaseAdvanced {
                to_state: SchemaElementState::Backfill,
                ..
            }
        ));
        assert!(matches!(
            leader_one.step_once(&host),
            StepOutcome::BackfillProgressed {
                range_id: 20,
                rows_scanned: 2,
                rows_backfilled: 2,
                range_done: false,
                ..
            }
        ));

        // Simulate abrupt leader 1 crash; rehydrate brand-new leader 2 purely from persisted log!
        drop(leader_one);
        let leader_two = OnlineSchemaChangeManager::with_backfill_chunk_size(2);
        for event in host.event_log() {
            leader_two.apply_catalog_event(&event);
        }
        let rehydrated = leader_two.get_job(&job.job_id).expect("rehydrated job");
        let cp = rehydrated.backfill.get(&20).expect("range 20 checkpoint");
        assert_eq!(cp.last_entity_id, 20);
        assert_eq!(cp.rows_backfilled, 2);
        assert!(!cp.done);

        // Leader 2 resumes from after_entity_id == 20 (never re-scans 10..=20!) and finishes cleanly.
        for _ in 0..16 {
            let outcome = leader_two.step_once(&host);
            host.assert_live_f1_invariant();
            if matches!(
                outcome,
                StepOutcome::JobCompleted {
                    status: SchemaChangeJobStatus::Completed,
                    ..
                }
            ) {
                break;
            }
        }
        assert_eq!(host.backfill_calls(), vec![(20, 0), (20, 20), (20, 40)]);
        let done_job = leader_two.get_job(&job.job_id).expect("completed job");
        assert_eq!(done_job.status, SchemaChangeJobStatus::Completed);
        assert_eq!(done_job.state, SchemaElementState::Public);
        assert_eq!(done_job.backfill_totals(), (5, 5));
    }

    #[test]
    fn unique_violation_during_backfill_rolls_back_step_by_step_to_failed() {
        let host = MockSchemaChangeHost::new(&["n1", "n2", "n3"], SchemaElementState::Absent);
        host.set_ranges("orders", vec![(30, "n1", 1)]);
        host.set_range_rows(
            30,
            vec![
                (1, "dup@example.com"),
                (2, "unique@example.com"),
                (3, "dup@example.com"),
            ],
        );

        let manager = OnlineSchemaChangeManager::with_backfill_chunk_size(2);
        let job = manager
            .submit_job(
                &host,
                "orders".to_owned(),
                create_index_kind(true),
                SchemaChangeDirection::Add,
            )
            .expect("submit unique index job");

        let mut rollback_states = Vec::new();
        let mut saw_rollback_init = false;
        for _ in 0..32 {
            let outcome = manager.step_once(&host);
            host.assert_live_f1_invariant();
            match outcome {
                StepOutcome::RollbackInitiated {
                    to_state, reason, ..
                } => {
                    assert!(reason.contains("duplicate key"));
                    saw_rollback_init = true;
                    rollback_states.push(to_state);
                }
                StepOutcome::PhaseAdvanced {
                    to_state,
                    status: SchemaChangeJobStatus::Cancelling,
                    ..
                } => rollback_states.push(to_state),
                StepOutcome::JobCompleted { status, .. } => {
                    assert_eq!(status, SchemaChangeJobStatus::Failed);
                    break;
                }
                StepOutcome::PhaseAdvanced { .. } | StepOutcome::BackfillProgressed { .. } => {}
                other => panic!("unexpected outcome during rollback: {other:?}"),
            }
        }

        assert!(saw_rollback_init);
        assert_eq!(
            rollback_states,
            vec![
                SchemaElementState::WriteOnly,
                SchemaElementState::DeleteOnly,
                SchemaElementState::Absent,
            ]
        );
        let failed = manager.get_job(&job.job_id).expect("failed job");
        assert_eq!(failed.status, SchemaChangeJobStatus::Failed);
        assert_eq!(failed.state, SchemaElementState::Absent);
        assert!(failed
            .error
            .as_deref()
            .is_some_and(|msg| msg.contains("duplicate key")));

        let snap = manager.metrics_snapshot();
        assert_eq!(snap.jobs_failed_total, 1);
        assert_eq!(snap.rollback_transitions_total, 3);
        assert_eq!(snap.active_jobs, 0);
    }

    #[test]
    fn operator_cancel_during_write_only_rolls_back_to_cancelled_and_rejects_terminal_cancel() {
        let host = MockSchemaChangeHost::new(&["n1", "n2", "n3"], SchemaElementState::Absent);
        let manager = OnlineSchemaChangeManager::new();
        let job = manager
            .submit_job(
                &host,
                "orders".to_owned(),
                create_index_kind(false),
                SchemaChangeDirection::Add,
            )
            .expect("submit job");

        // Advance Pending -> DeleteOnly -> WriteOnly.
        assert!(matches!(
            manager.step_once(&host),
            StepOutcome::PhaseAdvanced {
                to_state: SchemaElementState::DeleteOnly,
                ..
            }
        ));
        assert!(matches!(
            manager.step_once(&host),
            StepOutcome::PhaseAdvanced {
                to_state: SchemaElementState::WriteOnly,
                ..
            }
        ));

        // Operator cancels while in WriteOnly.
        let cancelling = manager
            .request_cancel(&host, &job.job_id)
            .expect("request cancel");
        assert_eq!(cancelling.status, SchemaChangeJobStatus::Cancelling);
        assert_eq!(cancelling.state, SchemaElementState::WriteOnly);

        let mut rollback_states = Vec::new();
        for _ in 0..16 {
            let outcome = manager.step_once(&host);
            host.assert_live_f1_invariant();
            match outcome {
                StepOutcome::PhaseAdvanced { to_state, .. } => rollback_states.push(to_state),
                StepOutcome::JobCompleted { status, .. } => {
                    assert_eq!(status, SchemaChangeJobStatus::Cancelled);
                    break;
                }
                other => panic!("unexpected outcome during cancel rollback: {other:?}"),
            }
        }
        assert_eq!(
            rollback_states,
            vec![SchemaElementState::DeleteOnly, SchemaElementState::Absent]
        );

        let cancelled = manager.get_job(&job.job_id).expect("cancelled job");
        assert_eq!(cancelled.status, SchemaChangeJobStatus::Cancelled);
        assert_eq!(cancelled.state, SchemaElementState::Absent);
        assert!(cancelled.error.is_none());

        // Cancelling an already-terminal job returns AlreadyTerminal; unknown job returns NotFound.
        assert_eq!(
            manager.request_cancel(&host, &job.job_id),
            Err(CancelJobError::AlreadyTerminal {
                job_id: job.job_id.clone(),
                status: SchemaChangeJobStatus::Cancelled,
            })
        );
        assert_eq!(
            manager.request_cancel(&host, "missing-job"),
            Err(CancelJobError::NotFound("missing-job".to_owned()))
        );
    }

    #[test]
    fn full_drop_lifecycle_walks_public_to_absent_preserving_f1_invariant() {
        let host = MockSchemaChangeHost::new(&["n1", "n2", "n3"], SchemaElementState::Public);
        let manager = OnlineSchemaChangeManager::new();
        let job = manager
            .submit_job(
                &host,
                "orders".to_owned(),
                drop_index_kind(),
                SchemaChangeDirection::Drop,
            )
            .expect("submit Drop job");
        assert_eq!(job.state, SchemaElementState::Public);

        let mut observed_phases = Vec::new();
        for _ in 0..16 {
            let outcome = manager.step_once(&host);
            host.assert_live_f1_invariant();
            match outcome {
                StepOutcome::PhaseAdvanced { to_state, .. } => observed_phases.push(to_state),
                StepOutcome::JobCompleted { status, .. } => {
                    assert_eq!(status, SchemaChangeJobStatus::Completed);
                    break;
                }
                other => panic!("unexpected outcome during Drop lifecycle: {other:?}"),
            }
        }

        assert_eq!(
            observed_phases,
            vec![
                SchemaElementState::WriteOnly,
                SchemaElementState::DeleteOnly,
                SchemaElementState::Absent,
            ]
        );
        let done = manager.get_job(&job.job_id).expect("completed drop job");
        assert_eq!(done.status, SchemaChangeJobStatus::Completed);
        assert_eq!(done.state, SchemaElementState::Absent);
    }

    #[test]
    fn wire_prefix_encode_decode_roundtrips() {
        let phase_req = SchemaChangePhaseSyncRequest {
            job_id: "osc-42".to_owned(),
            collection: "orders".to_owned(),
            kind: create_index_kind(true),
            direction: SchemaChangeDirection::Add,
            schema_version: 3,
            target_state: SchemaElementState::Backfill,
            lease_barrier_epoch: 3,
        };
        let encoded = encode_phase_sync_request(&phase_req).expect("encode phase sync");
        assert!(encoded.starts_with(INTERNAL_SCHEMA_CHANGE_SYNC_PREFIX));
        assert_eq!(
            decode_phase_sync_request(&encoded).expect("decode phase sync"),
            Some(phase_req)
        );
        assert_eq!(
            decode_phase_sync_request("SELECT 1").expect("non-matching prefix"),
            None
        );

        let bf_req = SchemaChangeBackfillChunkRequest {
            job_id: "osc-42".to_owned(),
            collection: "orders".to_owned(),
            kind: create_index_kind(true),
            schema_version: 3,
            range_id: 9,
            owner_epoch: 2,
            after_entity_id: 100,
            max_rows: 512,
        };
        let encoded_bf = encode_backfill_chunk_request(&bf_req).expect("encode backfill req");
        assert!(encoded_bf.starts_with(INTERNAL_SCHEMA_CHANGE_BACKFILL_PREFIX));
        assert_eq!(
            decode_backfill_chunk_request(&encoded_bf).expect("decode backfill req"),
            Some(bf_req)
        );

        let bf_reply = SchemaChangeBackfillChunkReply {
            range_id: 9,
            owner_epoch: 2,
            last_entity_id: 250,
            rows_scanned: 150,
            rows_backfilled: 148,
            done: true,
            unique_violation: None,
        };
        let encoded_reply = encode_backfill_chunk_reply(&bf_reply).expect("encode reply");
        assert_eq!(
            decode_backfill_chunk_reply(&encoded_reply).expect("decode reply"),
            bf_reply
        );
    }

    #[test]
    fn apply_catalog_event_never_resurrects_terminal_or_cancelling_job() {
        let host = MockSchemaChangeHost::new(&["n1", "n2"], SchemaElementState::Absent);
        let manager = OnlineSchemaChangeManager::new();
        let job = manager
            .submit_job(
                &host,
                "orders".to_owned(),
                create_index_kind(false),
                SchemaChangeDirection::Add,
            )
            .expect("submit job");

        // Cancel while Pending -> immediately terminal Cancelled.
        let cancelled = manager
            .request_cancel(&host, &job.job_id)
            .expect("cancel pending job");
        assert_eq!(cancelled.status, SchemaChangeJobStatus::Cancelled);

        // Stale higher-version Running event must NEVER resurrect a terminal job.
        let stale_running = SchemaChangeCatalogEvent::AdvancePhase {
            job_id: job.job_id.clone(),
            schema_version: cancelled.schema_version.saturating_add(1),
            state: SchemaElementState::DeleteOnly,
            status: SchemaChangeJobStatus::Running,
            lease_barrier_epoch: cancelled.lease_barrier_epoch.saturating_add(1),
            phase_started_at_ms: 2_000,
            lease_barrier_deadline_ms: 4_000,
            updated_at_ms: 2_000,
            error: None,
        };
        manager.apply_catalog_event(&stale_running);
        let after = manager.get_job(&job.job_id).expect("job still present");
        assert_eq!(after.status, SchemaChangeJobStatus::Cancelled);
        assert_eq!(after.state, SchemaElementState::Absent);

        // Also verify Cancelling cannot be downgraded back to Running.
        let job2 = manager
            .submit_job(
                &host,
                "orders".to_owned(),
                create_index_kind(false),
                SchemaChangeDirection::Add,
            )
            .expect("submit second job");
        let _ = manager.step_once(&host);
        let cancelling = manager
            .request_cancel(&host, &job2.job_id)
            .expect("cancel running job");
        assert_eq!(cancelling.status, SchemaChangeJobStatus::Cancelling);
        manager.apply_catalog_event(&SchemaChangeCatalogEvent::AdvancePhase {
            job_id: job2.job_id.clone(),
            schema_version: cancelling.schema_version.saturating_add(1),
            state: SchemaElementState::WriteOnly,
            status: SchemaChangeJobStatus::Running,
            lease_barrier_epoch: cancelling.lease_barrier_epoch.saturating_add(1),
            phase_started_at_ms: 3_000,
            lease_barrier_deadline_ms: 5_000,
            updated_at_ms: 3_000,
            error: None,
        });
        let after2 = manager.get_job(&job2.job_id).expect("job2 still present");
        assert_eq!(after2.status, SchemaChangeJobStatus::Cancelling);
        assert_eq!(after2.state, SchemaElementState::DeleteOnly);
        assert_eq!(after2.schema_version, cancelling.schema_version);
    }

    #[test]
    fn concurrent_step_once_and_cancel_preserve_terminal_status_and_metric_parity() {
        use std::sync::{Arc, Barrier};
        use std::thread;

        let host = Arc::new(MockSchemaChangeHost::new(
            &["n1", "n2", "n3"],
            SchemaElementState::Absent,
        ));
        host.set_range_rows(1, vec![(1, "a"), (2, "b"), (3, "c")]);
        host.set_range_rows(2, vec![(4, "d"), (5, "e"), (6, "f")]);

        let manager = Arc::new(OnlineSchemaChangeManager::with_backfill_chunk_size(1));
        for round in 0..8 {
            let collection = format!("orders_{round}");
            host.set_ranges(&collection, vec![(1, "n1", 1), (2, "n2", 1)]);
            let job = manager
                .submit_job(
                    host.as_ref(),
                    collection,
                    create_index_kind(false),
                    SchemaChangeDirection::Add,
                )
                .expect("submit job");
            host.reset_peers(job.schema_version, SchemaElementState::Absent);

            let barrier = Arc::new(Barrier::new(3));
            let m1 = Arc::clone(&manager);
            let h1 = Arc::clone(&host);
            let b1 = Arc::clone(&barrier);
            let t1 = thread::spawn(move || {
                b1.wait();
                for _ in 0..16 {
                    if matches!(m1.step_once(h1.as_ref()), StepOutcome::Idle) {
                        break;
                    }
                }
            });

            let m2 = Arc::clone(&manager);
            let h2 = Arc::clone(&host);
            let b2 = Arc::clone(&barrier);
            let t2 = thread::spawn(move || {
                b2.wait();
                for _ in 0..16 {
                    if matches!(m2.step_once(h2.as_ref()), StepOutcome::Idle) {
                        break;
                    }
                }
            });

            barrier.wait();
            let cancel_res = manager.request_cancel(host.as_ref(), &job.job_id);
            t1.join().expect("driver 1 join");
            t2.join().expect("driver 2 join");

            // Drain any remaining rollback steps if cancel won before completion.
            for _ in 0..32 {
                if matches!(manager.step_once(host.as_ref()), StepOutcome::Idle) {
                    break;
                }
            }

            let final_job = manager.get_job(&job.job_id).expect("final job");
            match cancel_res {
                Ok(_) => {
                    assert_eq!(final_job.status, SchemaChangeJobStatus::Cancelled);
                    assert_eq!(final_job.state, SchemaElementState::Absent);
                }
                Err(CancelJobError::AlreadyTerminal { status, .. }) => {
                    assert_eq!(status, SchemaChangeJobStatus::Completed);
                    assert_eq!(final_job.status, SchemaChangeJobStatus::Completed);
                    assert_eq!(final_job.state, SchemaElementState::Public);
                }
                Err(other) => panic!("unexpected cancel error: {other}"),
            }
        }

        let snap = manager.metrics_snapshot();
        assert_eq!(snap.jobs_started_total, 8);
        assert_eq!(
            snap.jobs_completed_total + snap.jobs_cancelled_total + snap.jobs_failed_total,
            snap.jobs_started_total,
            "terminal job counters must equal jobs_started_total with zero double-counting"
        );
        assert_eq!(snap.active_jobs, 0);
    }
}
