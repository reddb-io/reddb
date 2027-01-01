#![deny(
    clippy::unwrap_used,
    clippy::too_many_lines,
    clippy::cast_possible_truncation
)]

//! Cluster-wide HLC changefeed coordinator, sinks, wire codecs, and telemetry.
//!
//! # Architecture
//!
//! - Pure zero-IO changefeed domain types, HLC ordering, split/merge cursor reconciliation, and
//!   monotonic resolved-timestamp calculation live in [`reddb_topology::changefeed`].
//! - This module provides the control-plane [`ClusterChangefeedManager`], the transport and
//!   persistence port [`ClusterChangefeedHost`], Raft-serializable [`ChangefeedCatalogEvent`]
//!   records, internal RPC codecs (`INTERNAL_CHANGEFEED_SCAN_PREFIX`,
//!   `INTERNAL_CHANGEFEED_ADMIN_PREFIX`), pluggable sinks (`PollBuffer`, `NdjsonFile`, `Webhook`),
//!   atomic metrics, and operator JSON views.
//! - All mutating lifecycle and driver ticks serialize behind `driver_lock` so concurrent HTTP
//!   control actions and background driver ticks never resurrect terminal jobs, regress cursors,
//!   or double-count metrics.

use std::collections::{BTreeMap, VecDeque};
use std::fmt;
use std::fs::OpenOptions;
use std::io::Write;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use parking_lot::{Mutex, RwLock};
use reddb_engine::hlc::HlcTimestamp;
pub use reddb_topology::changefeed::{
    compute_global_resolved_hlc, reconcile_range_merge, reconcile_range_split, ChangefeedEnvelope,
    ChangefeedEventKind, ChangefeedHlc, ChangefeedJob, ChangefeedJobStatus, ChangefeedSinkKind,
    ChangefeedSpec, RangeChangefeedCursor, ResolvedTimestampTracker,
    DEFAULT_CHANGEFEED_MAX_BATCH_ROWS, DEFAULT_CHANGEFEED_RESOLVED_INTERVAL_MS,
    MAX_CHANGEFEED_BATCH_ROWS, MAX_CHANGEFEED_RESOLVED_INTERVAL_MS,
    MIN_CHANGEFEED_RESOLVED_INTERVAL_MS,
};
use serde::{Deserialize, Serialize};

pub const INTERNAL_CHANGEFEED_SCAN_PREFIX: &str = "--__REDDB_INTERNAL_CHANGEFEED_SCAN__:";
pub const INTERNAL_CHANGEFEED_ADMIN_PREFIX: &str = "--__REDDB_INTERNAL_CHANGEFEED_ADMIN__:";
pub const CHANGEFEED_SCAN_REPLY_COLUMN: &str = "changefeed_scan_reply";
pub const CHANGEFEED_ADMIN_REPLY_COLUMN: &str = "changefeed_admin_reply";
pub const MAX_RETAINED_CHANGEFEED_JOBS: usize = 128;
pub const DEFAULT_POLL_BUFFER_CAPACITY: usize = 4_096;
pub const DEFAULT_POLL_EVENTS_LIMIT: usize = 256;
pub const DEFAULT_WEBHOOK_TIMEOUT_MS: u64 = 5_000;

const _: () = assert!(MAX_RETAINED_CHANGEFEED_JOBS >= 1);
const _: () = assert!(DEFAULT_POLL_BUFFER_CAPACITY >= 1);
const _: () = assert!(DEFAULT_POLL_EVENTS_LIMIT >= 1);
const _: () = assert!(DEFAULT_WEBHOOK_TIMEOUT_MS >= 100);

/// Converts a storage-engine [`HlcTimestamp`] into a topology [`ChangefeedHlc`].
#[inline]
pub const fn hlc_to_changefeed(ts: HlcTimestamp) -> ChangefeedHlc {
    ChangefeedHlc::from_parts(ts.physical_ms, ts.logical)
}

/// Converts a topology [`ChangefeedHlc`] into a storage-engine [`HlcTimestamp`].
#[inline]
pub const fn changefeed_to_hlc(ts: ChangefeedHlc) -> HlcTimestamp {
    HlcTimestamp::new(ts.physical_ms, ts.logical)
}

/// Internal RPC payload sent by the control leader to a range owner to scan HLC-ordered changes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChangefeedScanRangeRequest {
    pub job_id: String,
    pub collection: String,
    pub range_id: u64,
    pub owner_epoch: u64,
    pub after_hlc: ChangefeedHlc,
    pub after_entity_id: u64,
    pub up_to_hlc: ChangefeedHlc,
    pub max_rows: usize,
    pub include_before: bool,
}

/// Single row/entity change returned by a range owner during a changefeed range scan.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ChangefeedScannedChange {
    pub hlc: ChangefeedHlc,
    pub entity_id: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub logical_id: Option<String>,
    pub kind: ChangefeedEventKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub before: Option<serde_json::Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub after: Option<serde_json::Value>,
}

/// Reply returned by a range owner after scanning one bounded batch of HLC-ordered changes.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ChangefeedScanRangeReply {
    pub range_id: u64,
    pub owner_epoch: u64,
    pub changes: Vec<ChangefeedScannedChange>,
    pub range_closed_hlc: ChangefeedHlc,
    pub last_entity_id: u64,
    pub has_more: bool,
}

fn default_poll_events_limit() -> usize {
    DEFAULT_POLL_EVENTS_LIMIT
}

/// Internal control-plane admin RPC envelope for forwarding changefeed HTTP operations to leader.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum ChangefeedAdminRpc {
    List,
    Create {
        spec: ChangefeedSpec,
    },
    Pause {
        job_id: String,
    },
    Resume {
        job_id: String,
    },
    Cancel {
        job_id: String,
    },
    PollEvents {
        job_id: String,
        #[serde(default)]
        after_seq: u64,
        #[serde(default = "default_poll_events_limit")]
        limit: usize,
    },
}

/// Reply returned by the control leader after handling a [`ChangefeedAdminRpc`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum ChangefeedAdminRpcReply {
    Ok {
        status: u16,
        payload: serde_json::Value,
    },
    Err {
        status: u16,
        code: String,
        message: String,
    },
}

pub fn encode_changefeed_scan_request(req: &ChangefeedScanRangeRequest) -> Result<String, String> {
    let json = serde_json::to_string(req)
        .map_err(|err| format!("failed to encode ChangefeedScanRangeRequest: {err}"))?;
    Ok(format!("{INTERNAL_CHANGEFEED_SCAN_PREFIX}{json}"))
}

pub fn decode_changefeed_scan_request(
    raw: &str,
) -> Result<Option<ChangefeedScanRangeRequest>, String> {
    let Some(payload) = raw.strip_prefix(INTERNAL_CHANGEFEED_SCAN_PREFIX) else {
        return Ok(None);
    };
    serde_json::from_str(payload)
        .map(Some)
        .map_err(|err| format!("failed to decode ChangefeedScanRangeRequest: {err}"))
}

pub fn encode_changefeed_scan_reply(reply: &ChangefeedScanRangeReply) -> Result<String, String> {
    serde_json::to_string(reply)
        .map_err(|err| format!("failed to encode ChangefeedScanRangeReply: {err}"))
}

pub fn decode_changefeed_scan_reply(raw: &str) -> Result<ChangefeedScanRangeReply, String> {
    serde_json::from_str(raw)
        .map_err(|err| format!("failed to decode ChangefeedScanRangeReply: {err}"))
}

pub fn encode_changefeed_admin_rpc(req: &ChangefeedAdminRpc) -> Result<String, String> {
    let json = serde_json::to_string(req)
        .map_err(|err| format!("failed to encode ChangefeedAdminRpc: {err}"))?;
    Ok(format!("{INTERNAL_CHANGEFEED_ADMIN_PREFIX}{json}"))
}

pub fn decode_changefeed_admin_rpc(raw: &str) -> Result<Option<ChangefeedAdminRpc>, String> {
    let Some(payload) = raw.strip_prefix(INTERNAL_CHANGEFEED_ADMIN_PREFIX) else {
        return Ok(None);
    };
    serde_json::from_str(payload)
        .map(Some)
        .map_err(|err| format!("failed to decode ChangefeedAdminRpc: {err}"))
}

pub fn encode_changefeed_admin_reply(reply: &ChangefeedAdminRpcReply) -> Result<String, String> {
    serde_json::to_string(reply)
        .map_err(|err| format!("failed to encode ChangefeedAdminRpcReply: {err}"))
}

pub fn decode_changefeed_admin_reply(raw: &str) -> Result<ChangefeedAdminRpcReply, String> {
    serde_json::from_str(raw)
        .map_err(|err| format!("failed to decode ChangefeedAdminRpcReply: {err}"))
}

/// Durable control-plane catalog events persisted in the Raft catalog log for crash recovery.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum ChangefeedCatalogEvent {
    UpsertJob {
        job: ChangefeedJob,
    },
    UpdateStatus {
        job_id: String,
        status: ChangefeedJobStatus,
        updated_at_ms: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        error: Option<String>,
    },
    AdvanceCursor {
        job_id: String,
        cursor: RangeChangefeedCursor,
        events_delta: u64,
        updated_at_ms: u64,
    },
    AdvanceResolvedHlc {
        job_id: String,
        resolved_hlc: ChangefeedHlc,
        updated_at_ms: u64,
    },
}

/// Host port abstracting cluster leadership, HLC clock, topology, Raft persistence, and range RPCs.
pub trait ClusterChangefeedHost: Send + Sync {
    fn is_control_leader(&self) -> bool;
    fn has_valid_cluster_lease(&self) -> bool;
    fn now_ms(&self) -> u64;
    fn current_cluster_hlc(&self) -> ChangefeedHlc;
    /// Returns `(range_id, owner_id, owner_epoch)` for every range belonging to `collection`.
    fn collection_ranges(&self, collection: &str) -> Vec<(u64, String, u64)>;
    fn persist_event(&self, event: ChangefeedCatalogEvent) -> Result<(), String>;
    fn scan_range_changes(
        &self,
        owner_id: &str,
        req: &ChangefeedScanRangeRequest,
    ) -> Result<ChangefeedScanRangeReply, String>;
}

/// Error returned by changefeed lifecycle control operations (`pause`, `resume`, `cancel`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ChangefeedControlError {
    NotLeaderOrNoLease,
    NotFound(String),
    AlreadyTerminal {
        job_id: String,
        status: ChangefeedJobStatus,
    },
    PersistenceFailed(String),
}

impl fmt::Display for ChangefeedControlError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotLeaderOrNoLease => {
                f.write_str("node is not control leader with a valid cluster lease")
            }
            Self::NotFound(job_id) => write!(f, "changefeed job '{job_id}' was not found"),
            Self::AlreadyTerminal { job_id, status } => write!(
                f,
                "changefeed job '{job_id}' is already in terminal state '{status}'"
            ),
            Self::PersistenceFailed(reason) => {
                write!(f, "failed to persist changefeed state transition: {reason}")
            }
        }
    }
}

impl std::error::Error for ChangefeedControlError {}

/// Outcome produced by one [`ClusterChangefeedManager::step_once`] control tick.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChangefeedStepOutcome {
    Idle,
    NotLeaderOrNoLease,
    Stepped {
        jobs_scanned: usize,
        events_emitted: u64,
        resolved_emitted: u64,
        scan_errors: u64,
        sink_errors: u64,
    },
}

/// Atomic telemetry counters for cluster-wide HLC changefeeds.
#[derive(Debug, Default)]
pub struct ChangefeedMetrics {
    pub jobs_created_total: AtomicU64,
    pub active_jobs: AtomicU64,
    pub events_emitted_total: AtomicU64,
    pub resolved_timestamps_emitted_total: AtomicU64,
    pub sink_errors_total: AtomicU64,
    pub scan_errors_total: AtomicU64,
    pub max_resolved_lag_ms: AtomicU64,
}

impl ChangefeedMetrics {
    pub fn snapshot(&self) -> ChangefeedMetricsSnapshot {
        ChangefeedMetricsSnapshot {
            jobs_created_total: self.jobs_created_total.load(Ordering::Relaxed),
            active_jobs: self.active_jobs.load(Ordering::Relaxed),
            events_emitted_total: self.events_emitted_total.load(Ordering::Relaxed),
            resolved_timestamps_emitted_total: self
                .resolved_timestamps_emitted_total
                .load(Ordering::Relaxed),
            sink_errors_total: self.sink_errors_total.load(Ordering::Relaxed),
            scan_errors_total: self.scan_errors_total.load(Ordering::Relaxed),
            max_resolved_lag_ms: self.max_resolved_lag_ms.load(Ordering::Relaxed),
        }
    }
}

/// Serializable point-in-time snapshot of [`ChangefeedMetrics`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChangefeedMetricsSnapshot {
    pub jobs_created_total: u64,
    pub active_jobs: u64,
    pub events_emitted_total: u64,
    pub resolved_timestamps_emitted_total: u64,
    pub sink_errors_total: u64,
    pub scan_errors_total: u64,
    pub max_resolved_lag_ms: u64,
}

#[derive(Debug)]
struct JobPollBuffer {
    envelopes: VecDeque<ChangefeedEnvelope>,
    capacity: usize,
}

impl JobPollBuffer {
    fn new(capacity: usize) -> Self {
        let cap = capacity.max(1);
        Self {
            envelopes: VecDeque::with_capacity(cap.min(256)),
            capacity: cap,
        }
    }

    fn push_batch(&mut self, batch: &[ChangefeedEnvelope]) {
        for envelope in batch {
            if self.envelopes.len() >= self.capacity {
                self.envelopes.pop_front();
            }
            self.envelopes.push_back(envelope.clone());
        }
    }

    fn poll(&self, after_seq: u64, limit: usize) -> Vec<ChangefeedEnvelope> {
        if limit == 0 {
            return Vec::new();
        }
        let max_items = limit.min(self.capacity);
        self.envelopes
            .iter()
            .filter(|env| env.seq > after_seq)
            .take(max_items)
            .cloned()
            .collect()
    }
}

/// Durable append-only NDJSON file sink with `sync_data()` per batch.
#[derive(Debug, Default)]
pub struct NdjsonFileSink {
    write_lock: Mutex<()>,
}

impl NdjsonFileSink {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn write_batch(&self, path: &str, envelopes: &[ChangefeedEnvelope]) -> Result<(), String> {
        if envelopes.is_empty() {
            return Ok(());
        }
        if path.trim().is_empty() {
            return Err("ndjson sink path must not be empty".to_owned());
        }
        let mut payload = String::new();
        for envelope in envelopes {
            let line = serde_json::to_string(envelope)
                .map_err(|err| format!("failed to serialize changefeed envelope: {err}"))?;
            payload.push_str(&line);
            payload.push('\n');
        }
        let _guard = self.write_lock.lock();
        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .map_err(|err| format!("failed to open ndjson sink '{path}': {err}"))?;
        file.write_all(payload.as_bytes())
            .map_err(|err| format!("failed to write ndjson sink '{path}': {err}"))?;
        file.sync_data()
            .map_err(|err| format!("failed to sync ndjson sink '{path}': {err}"))?;
        Ok(())
    }
}

/// Bounded HTTP POST JSON webhook sink backed by `ureq`.
pub struct WebhookSink {
    agent: ureq::Agent,
}

impl fmt::Debug for WebhookSink {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WebhookSink").finish_non_exhaustive()
    }
}

impl Default for WebhookSink {
    fn default() -> Self {
        Self::new()
    }
}

impl WebhookSink {
    pub fn new() -> Self {
        Self::with_timeout_ms(DEFAULT_WEBHOOK_TIMEOUT_MS)
    }

    pub fn with_timeout_ms(timeout_ms: u64) -> Self {
        let timeout = Duration::from_millis(timeout_ms.max(100));
        let agent: ureq::Agent = ureq::Agent::config_builder()
            .timeout_global(Some(timeout))
            .http_status_as_error(false)
            .max_redirects(0)
            .build()
            .into();
        Self { agent }
    }

    pub fn post_batch(
        &self,
        url: &str,
        bearer_token: Option<&str>,
        envelopes: &[ChangefeedEnvelope],
    ) -> Result<(), String> {
        if envelopes.is_empty() {
            return Ok(());
        }
        let body = serde_json::json!({ "events": envelopes }).to_string();
        let auth_header = bearer_token.map(|token| format!("Bearer {token}"));
        let mut request = self
            .agent
            .post(url)
            .header("Content-Type", "application/json");
        if let Some(ref auth) = auth_header {
            request = request.header("Authorization", auth.as_str());
        }
        let response = request
            .send(body.as_bytes())
            .map_err(|err| format!("webhook delivery to '{url}' failed: {err}"))?;
        let status = response.status();
        if !status.is_success() {
            return Err(format!(
                "webhook delivery to '{url}' returned HTTP {status}"
            ));
        }
        Ok(())
    }
}

/// Dispatcher routing changefeed envelope batches to the job's configured sink.
#[derive(Debug)]
pub struct ChangefeedSinkDispatcher {
    poll_buffers: RwLock<BTreeMap<String, JobPollBuffer>>,
    poll_buffer_capacity: usize,
    ndjson: NdjsonFileSink,
    webhook: WebhookSink,
}

impl Default for ChangefeedSinkDispatcher {
    fn default() -> Self {
        Self::new()
    }
}

impl ChangefeedSinkDispatcher {
    pub fn new() -> Self {
        Self::with_poll_buffer_capacity(DEFAULT_POLL_BUFFER_CAPACITY)
    }

    pub fn with_poll_buffer_capacity(capacity: usize) -> Self {
        Self {
            poll_buffers: RwLock::new(BTreeMap::new()),
            poll_buffer_capacity: capacity.max(1),
            ndjson: NdjsonFileSink::new(),
            webhook: WebhookSink::new(),
        }
    }

    pub fn deliver_batch(
        &self,
        sink: &ChangefeedSinkKind,
        job_id: &str,
        envelopes: &[ChangefeedEnvelope],
    ) -> Result<(), String> {
        if envelopes.is_empty() {
            return Ok(());
        }
        match sink {
            ChangefeedSinkKind::PollBuffer => {
                let mut buffers = self.poll_buffers.write();
                let entry = buffers
                    .entry(job_id.to_owned())
                    .or_insert_with(|| JobPollBuffer::new(self.poll_buffer_capacity));
                entry.push_batch(envelopes);
                Ok(())
            }
            ChangefeedSinkKind::NdjsonFile { path } => self.ndjson.write_batch(path, envelopes),
            ChangefeedSinkKind::Webhook { url, bearer_token } => {
                self.webhook
                    .post_batch(url, bearer_token.as_deref(), envelopes)
            }
        }
    }

    pub fn poll_events(
        &self,
        job_id: &str,
        after_seq: u64,
        limit: usize,
    ) -> Vec<ChangefeedEnvelope> {
        let buffers = self.poll_buffers.read();
        buffers
            .get(job_id)
            .map(|buf| buf.poll(after_seq, limit))
            .unwrap_or_default()
    }

    pub fn remove_poll_buffer(&self, job_id: &str) {
        self.poll_buffers.write().remove(job_id);
    }
}

#[derive(Debug)]
struct ChangefeedManagerState {
    jobs: BTreeMap<String, ChangefeedJob>,
    trackers: BTreeMap<String, ResolvedTimestampTracker>,
    job_next_seq: BTreeMap<String, u64>,
    last_resolved_emit_ms: BTreeMap<String, u64>,
    next_job_seq: u64,
}

impl Default for ChangefeedManagerState {
    fn default() -> Self {
        Self {
            jobs: BTreeMap::new(),
            trackers: BTreeMap::new(),
            job_next_seq: BTreeMap::new(),
            last_resolved_emit_ms: BTreeMap::new(),
            next_job_seq: 1,
        }
    }
}

#[derive(Debug, Default)]
struct SingleJobStepStats {
    events_emitted: u64,
    resolved_emitted: u64,
    scan_errors: u64,
    sink_errors: u64,
}

struct RangeUpdatePlan {
    cursor: RangeChangefeedCursor,
    changed: bool,
    events_delta: u64,
    safe_watermark: Option<ChangefeedHlc>,
}

/// Thread-safe control-plane orchestrator for cluster-wide HLC changefeeds.
#[derive(Debug)]
pub struct ClusterChangefeedManager {
    driver_lock: Mutex<()>,
    state: RwLock<ChangefeedManagerState>,
    sinks: ChangefeedSinkDispatcher,
    metrics: ChangefeedMetrics,
}

impl Default for ClusterChangefeedManager {
    fn default() -> Self {
        Self::new()
    }
}

impl ClusterChangefeedManager {
    pub fn new() -> Self {
        Self::with_poll_buffer_capacity(DEFAULT_POLL_BUFFER_CAPACITY)
    }

    pub fn with_poll_buffer_capacity(capacity: usize) -> Self {
        Self {
            driver_lock: Mutex::new(()),
            state: RwLock::new(ChangefeedManagerState::default()),
            sinks: ChangefeedSinkDispatcher::with_poll_buffer_capacity(capacity),
            metrics: ChangefeedMetrics::default(),
        }
    }

    pub fn metrics(&self) -> &ChangefeedMetrics {
        &self.metrics
    }

    pub fn metrics_snapshot(&self) -> ChangefeedMetricsSnapshot {
        self.metrics.snapshot()
    }

    pub fn get_job(&self, job_id: &str) -> Option<ChangefeedJob> {
        self.state.read().jobs.get(job_id).cloned()
    }

    pub fn list_jobs(&self) -> Vec<ChangefeedJob> {
        let mut jobs: Vec<ChangefeedJob> = self.state.read().jobs.values().cloned().collect();
        jobs.sort_by(|left, right| {
            right
                .created_at_ms
                .cmp(&left.created_at_ms)
                .then_with(|| right.job_id.cmp(&left.job_id))
        });
        jobs
    }

    /// Idempotently replays a durable [`ChangefeedCatalogEvent`] into local manager state.
    ///
    /// Guards:
    /// - NEVER resurrects terminal (`Cancelled` or `Failed`) jobs.
    /// - NEVER regresses a range cursor's `high_water_hlc` or the job's `resolved_hlc`.
    pub fn apply_catalog_event(&self, event: &ChangefeedCatalogEvent) {
        let evicted = {
            let mut state = self.state.write();
            match event {
                ChangefeedCatalogEvent::UpsertJob { job } => {
                    apply_upsert_job(&mut state, job);
                }
                ChangefeedCatalogEvent::UpdateStatus {
                    job_id,
                    status,
                    updated_at_ms,
                    error,
                } => {
                    apply_update_status(&mut state, job_id, *status, *updated_at_ms, error);
                }
                ChangefeedCatalogEvent::AdvanceCursor {
                    job_id,
                    cursor,
                    events_delta,
                    updated_at_ms,
                } => {
                    apply_advance_cursor(&mut state, job_id, cursor, *events_delta, *updated_at_ms);
                }
                ChangefeedCatalogEvent::AdvanceResolvedHlc {
                    job_id,
                    resolved_hlc,
                    updated_at_ms,
                } => {
                    apply_advance_resolved_hlc(&mut state, job_id, *resolved_hlc, *updated_at_ms);
                }
            }
            let evicted = evict_oldest_terminal_jobs(&mut state);
            self.refresh_active_jobs_gauge(&state);
            evicted
        };
        for job_id in evicted {
            self.sinks.remove_poll_buffer(&job_id);
        }
    }

    /// Validates, persists, and starts a new cluster-wide HLC changefeed job.
    pub fn create_job(
        &self,
        host: &dyn ClusterChangefeedHost,
        spec: ChangefeedSpec,
    ) -> Result<ChangefeedJob, String> {
        let _driver_guard = self.driver_lock.lock();
        if !host.is_control_leader() || !host.has_valid_cluster_lease() {
            return Err("node is not control leader with a valid cluster lease".to_owned());
        }
        let spec = spec.normalized()?;
        let now_ms = host.now_ms();
        let job = {
            let state = self.state.read();
            let mut seq = state.next_job_seq;
            let mut job_id = format!("cf-{now_ms}-{seq:06}");
            while state.jobs.contains_key(&job_id) {
                seq = seq.saturating_add(1);
                job_id = format!("cf-{now_ms}-{seq:06}");
            }
            ChangefeedJob {
                job_id,
                resolved_hlc: spec.start_hlc,
                spec,
                status: ChangefeedJobStatus::Running,
                cursors: BTreeMap::new(),
                created_at_ms: now_ms,
                updated_at_ms: now_ms,
                events_emitted_total: 0,
                resolved_emitted_total: 0,
                error: None,
            }
        };

        let event = ChangefeedCatalogEvent::UpsertJob { job: job.clone() };
        host.persist_event(event.clone())?;
        self.apply_catalog_event(&event);
        {
            let mut state = self.state.write();
            state.next_job_seq = state.next_job_seq.saturating_add(1);
        }
        self.metrics
            .jobs_created_total
            .fetch_add(1, Ordering::Relaxed);
        Ok(job)
    }

    /// Pauses an active changefeed job without losing its persisted cursors.
    pub fn pause_job(
        &self,
        host: &dyn ClusterChangefeedHost,
        job_id: &str,
    ) -> Result<ChangefeedJob, ChangefeedControlError> {
        self.transition_job_status(host, job_id, ChangefeedJobStatus::Paused, None)
    }

    /// Resumes a paused changefeed job from its persisted cursors.
    pub fn resume_job(
        &self,
        host: &dyn ClusterChangefeedHost,
        job_id: &str,
    ) -> Result<ChangefeedJob, ChangefeedControlError> {
        self.transition_job_status(host, job_id, ChangefeedJobStatus::Running, None)
    }

    /// Permanently cancels a changefeed job (terminal state).
    pub fn cancel_job(
        &self,
        host: &dyn ClusterChangefeedHost,
        job_id: &str,
    ) -> Result<ChangefeedJob, ChangefeedControlError> {
        self.transition_job_status(host, job_id, ChangefeedJobStatus::Cancelled, None)
    }

    /// Permanently marks a changefeed job as failed with `reason` (terminal state).
    pub fn fail_job(
        &self,
        host: &dyn ClusterChangefeedHost,
        job_id: &str,
        reason: String,
    ) -> Result<ChangefeedJob, ChangefeedControlError> {
        self.transition_job_status(host, job_id, ChangefeedJobStatus::Failed, Some(reason))
    }

    /// Reconciles active changefeed cursors when `parent_range_id` splits into `right_range_id`.
    pub fn handle_range_split(
        &self,
        host: &dyn ClusterChangefeedHost,
        collection: &str,
        parent_range_id: u64,
        right_range_id: u64,
        new_epoch: u64,
    ) -> Result<usize, String> {
        let _driver_guard = self.driver_lock.lock();
        if !host.is_control_leader() || !host.has_valid_cluster_lease() {
            return Err("node is not control leader with a valid cluster lease".to_owned());
        }
        let now_ms = host.now_ms();
        let matching_jobs: Vec<ChangefeedJob> = self
            .state
            .read()
            .jobs
            .values()
            .filter(|job| {
                !job.is_terminal() && job.spec.collections.iter().any(|col| col == collection)
            })
            .cloned()
            .collect();

        let mut updated_count = 0usize;
        for job in matching_jobs {
            let mut cursors = job.cursors.clone();
            reconcile_range_split(
                &mut cursors,
                collection,
                parent_range_id,
                right_range_id,
                new_epoch,
            );
            let range_ids: Vec<u64> = if parent_range_id == right_range_id {
                vec![parent_range_id]
            } else {
                vec![parent_range_id, right_range_id]
            };
            for range_id in range_ids {
                if let Some(cursor) = cursors.get(&(collection.to_owned(), range_id)).cloned() {
                    let event = ChangefeedCatalogEvent::AdvanceCursor {
                        job_id: job.job_id.clone(),
                        cursor,
                        events_delta: 0,
                        updated_at_ms: now_ms,
                    };
                    host.persist_event(event.clone())?;
                    self.apply_catalog_event(&event);
                }
            }
            {
                let mut state = self.state.write();
                if let Some(tracker) = state.trackers.get_mut(&job.job_id) {
                    tracker.observe_split(collection, parent_range_id, right_range_id);
                }
            }
            updated_count = updated_count.saturating_add(1);
        }
        Ok(updated_count)
    }

    /// Reconciles active changefeed cursors locally during deterministic Raft log replay
    /// of a range split without issuing additional Raft proposals.
    pub fn observe_range_split_local(
        &self,
        collection: &str,
        parent_range_id: u64,
        right_range_id: u64,
        new_epoch: u64,
    ) {
        let mut state = self.state.write();
        let job_ids: Vec<String> = state
            .jobs
            .values()
            .filter(|job| {
                !job.is_terminal() && job.spec.collections.iter().any(|col| col == collection)
            })
            .map(|job| job.job_id.clone())
            .collect();
        for job_id in job_ids {
            if let Some(job) = state.jobs.get_mut(&job_id) {
                reconcile_range_split(
                    &mut job.cursors,
                    collection,
                    parent_range_id,
                    right_range_id,
                    new_epoch,
                );
            }
            if let Some(tracker) = state.trackers.get_mut(&job_id) {
                tracker.observe_split(collection, parent_range_id, right_range_id);
            }
        }
    }

    /// Reconciles active changefeed cursors locally during deterministic Raft log replay
    /// of a range merge without issuing additional Raft proposals.
    pub fn observe_range_merge_local(
        &self,
        collection: &str,
        surviving_range_id: u64,
        absorbed_range_id: u64,
        new_epoch: u64,
    ) {
        let mut state = self.state.write();
        let job_ids: Vec<String> = state
            .jobs
            .values()
            .filter(|job| {
                !job.is_terminal() && job.spec.collections.iter().any(|col| col == collection)
            })
            .map(|job| job.job_id.clone())
            .collect();
        for job_id in job_ids {
            if let Some(job) = state.jobs.get_mut(&job_id) {
                reconcile_range_merge(
                    &mut job.cursors,
                    collection,
                    surviving_range_id,
                    absorbed_range_id,
                    new_epoch,
                );
            }
            if let Some(tracker) = state.trackers.get_mut(&job_id) {
                tracker.observe_merge(collection, surviving_range_id, absorbed_range_id);
            }
        }
    }

    /// Executes one deterministic control-plane polling tick across all `Running` changefeeds.
    pub fn step_once(&self, host: &dyn ClusterChangefeedHost) -> ChangefeedStepOutcome {
        let _driver_guard = self.driver_lock.lock();
        if !host.is_control_leader() || !host.has_valid_cluster_lease() {
            return ChangefeedStepOutcome::NotLeaderOrNoLease;
        }
        let running_jobs = self.sorted_running_jobs();
        if running_jobs.is_empty() {
            self.metrics.max_resolved_lag_ms.store(0, Ordering::Relaxed);
            return ChangefeedStepOutcome::Idle;
        }
        let now_ms = host.now_ms();
        let target_hlc = host.current_cluster_hlc();
        let mut totals = SingleJobStepStats::default();
        for job in &running_jobs {
            let stats = self.step_single_job(host, job, target_hlc, now_ms);
            totals.events_emitted = totals.events_emitted.saturating_add(stats.events_emitted);
            totals.resolved_emitted = totals
                .resolved_emitted
                .saturating_add(stats.resolved_emitted);
            totals.scan_errors = totals.scan_errors.saturating_add(stats.scan_errors);
            totals.sink_errors = totals.sink_errors.saturating_add(stats.sink_errors);
        }
        self.refresh_max_resolved_lag_gauge(target_hlc, now_ms);
        ChangefeedStepOutcome::Stepped {
            jobs_scanned: running_jobs.len(),
            events_emitted: totals.events_emitted,
            resolved_emitted: totals.resolved_emitted,
            scan_errors: totals.scan_errors,
            sink_errors: totals.sink_errors,
        }
    }

    /// Polls buffered events for a `PollBuffer` changefeed job strictly after `after_seq`.
    pub fn poll_events(
        &self,
        job_id: &str,
        after_seq: u64,
        limit: usize,
    ) -> Option<Vec<ChangefeedEnvelope>> {
        if !self.state.read().jobs.contains_key(job_id) {
            return None;
        }
        Some(self.sinks.poll_events(job_id, after_seq, limit))
    }

    /// Operator JSON view of all tracked changefeed jobs (redacted) and telemetry metrics.
    pub fn list_jobs_json(&self) -> serde_json::Value {
        let jobs: Vec<ChangefeedJob> = self
            .list_jobs()
            .into_iter()
            .map(|job| job.redacted_for_display())
            .collect();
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

    /// Operator JSON view for a single changefeed job (with sink credentials redacted).
    pub fn job_json(&self, job_id: &str) -> Option<serde_json::Value> {
        let job = self.get_job(job_id)?.redacted_for_display();
        Some(serde_json::json!({
            "ok": true,
            "job": job,
            "range_count": job.cursors.len(),
        }))
    }

    /// Operator JSON response for `GET /cluster/changefeeds/:id/events`.
    pub fn poll_events_json(
        &self,
        job_id: &str,
        after_seq: u64,
        limit: usize,
    ) -> Option<serde_json::Value> {
        let job = self.get_job(job_id)?;
        let events = self.sinks.poll_events(job_id, after_seq, limit);
        let next_seq = events.last().map_or(after_seq, |env| env.seq);
        Some(serde_json::json!({
            "ok": true,
            "job_id": job.job_id,
            "status": job.status,
            "resolved_hlc": job.resolved_hlc,
            "after_seq": after_seq,
            "next_seq": next_seq,
            "count": events.len(),
            "events": events,
        }))
    }

    fn transition_job_status(
        &self,
        host: &dyn ClusterChangefeedHost,
        job_id: &str,
        target_status: ChangefeedJobStatus,
        error: Option<String>,
    ) -> Result<ChangefeedJob, ChangefeedControlError> {
        let _driver_guard = self.driver_lock.lock();
        if !host.is_control_leader() || !host.has_valid_cluster_lease() {
            return Err(ChangefeedControlError::NotLeaderOrNoLease);
        }
        let current = self
            .get_job(job_id)
            .ok_or_else(|| ChangefeedControlError::NotFound(job_id.to_owned()))?;
        if current.is_terminal() {
            return Err(ChangefeedControlError::AlreadyTerminal {
                job_id: current.job_id,
                status: current.status,
            });
        }
        if current.status == target_status {
            return Ok(current);
        }
        let event = ChangefeedCatalogEvent::UpdateStatus {
            job_id: current.job_id.clone(),
            status: target_status,
            updated_at_ms: host.now_ms(),
            error,
        };
        host.persist_event(event.clone())
            .map_err(ChangefeedControlError::PersistenceFailed)?;
        self.apply_catalog_event(&event);
        Ok(self
            .get_job(job_id)
            .expect("invariant: transitioned changefeed job remains in manager state"))
    }

    fn sorted_running_jobs(&self) -> Vec<ChangefeedJob> {
        let mut running: Vec<ChangefeedJob> = self
            .state
            .read()
            .jobs
            .values()
            .filter(|job| job.status == ChangefeedJobStatus::Running)
            .cloned()
            .collect();
        running.sort_by(|left, right| {
            left.created_at_ms
                .cmp(&right.created_at_ms)
                .then_with(|| left.job_id.cmp(&right.job_id))
        });
        running
    }

    fn step_single_job(
        &self,
        host: &dyn ClusterChangefeedHost,
        job: &ChangefeedJob,
        target_hlc: ChangefeedHlc,
        now_ms: u64,
    ) -> SingleJobStepStats {
        let mut stats = SingleJobStepStats::default();
        let discovered = discover_job_ranges(host, &job.spec.collections);
        if discovered.is_empty() {
            return stats;
        }
        let expected_ranges: Vec<(String, u64)> = discovered
            .iter()
            .map(|(col, rid, _, _)| (col.clone(), *rid))
            .collect();

        let (mut raw_changes, range_updates, scan_errors) =
            scan_discovered_ranges(host, job, &discovered, target_hlc);
        if scan_errors > 0 {
            self.metrics
                .scan_errors_total
                .fetch_add(scan_errors, Ordering::Relaxed);
            stats.scan_errors = stats.scan_errors.saturating_add(scan_errors);
        }

        raw_changes.sort_by(|left, right| {
            left.2
                .hlc
                .cmp(&right.2.hlc)
                .then_with(|| left.0.cmp(&right.0))
                .then_with(|| left.1.cmp(&right.1))
                .then_with(|| left.2.entity_id.cmp(&right.2.entity_id))
        });

        if !self.deliver_data_envelopes(job, raw_changes, &mut stats) {
            return stats;
        }

        self.commit_range_updates(
            host,
            &job.job_id,
            &expected_ranges,
            range_updates,
            now_ms,
            &mut stats,
        );
        self.maybe_emit_resolved(host, job, &expected_ranges, now_ms, &mut stats);
        stats
    }

    fn deliver_data_envelopes(
        &self,
        job: &ChangefeedJob,
        raw_changes: Vec<(String, u64, ChangefeedScannedChange)>,
        stats: &mut SingleJobStepStats,
    ) -> bool {
        if raw_changes.is_empty() {
            return true;
        }
        let base_seq = self.peek_next_seq(&job.job_id);
        let envelopes = build_data_envelopes(job, base_seq, raw_changes);
        if self
            .sinks
            .deliver_batch(&job.spec.sink, &job.job_id, &envelopes)
            .is_err()
        {
            self.metrics
                .sink_errors_total
                .fetch_add(1, Ordering::Relaxed);
            stats.sink_errors = stats.sink_errors.saturating_add(1);
            return false;
        }
        let count_u64 = u64::try_from(envelopes.len()).unwrap_or(u64::MAX);
        self.advance_next_seq(&job.job_id, count_u64);
        self.metrics
            .events_emitted_total
            .fetch_add(count_u64, Ordering::Relaxed);
        stats.events_emitted = stats.events_emitted.saturating_add(count_u64);
        true
    }

    fn commit_range_updates(
        &self,
        host: &dyn ClusterChangefeedHost,
        job_id: &str,
        expected_ranges: &[(String, u64)],
        range_updates: Vec<RangeUpdatePlan>,
        now_ms: u64,
        stats: &mut SingleJobStepStats,
    ) {
        {
            let mut state = self.state.write();
            if let Some(tracker) = state.trackers.get_mut(job_id) {
                tracker.retain_ranges(expected_ranges);
            }
        }
        for plan in range_updates {
            if plan.changed {
                let event = ChangefeedCatalogEvent::AdvanceCursor {
                    job_id: job_id.to_owned(),
                    cursor: plan.cursor.clone(),
                    events_delta: plan.events_delta,
                    updated_at_ms: now_ms,
                };
                if host.persist_event(event.clone()).is_err() {
                    self.metrics
                        .scan_errors_total
                        .fetch_add(1, Ordering::Relaxed);
                    stats.scan_errors = stats.scan_errors.saturating_add(1);
                    continue;
                }
                self.apply_catalog_event(&event);
            }
            if let Some(watermark) = plan.safe_watermark {
                let mut state = self.state.write();
                state
                    .trackers
                    .entry(job_id.to_owned())
                    .or_default()
                    .record_range_watermark(
                        plan.cursor.collection.clone(),
                        plan.cursor.range_id,
                        watermark,
                    );
            }
        }
    }

    fn maybe_emit_resolved(
        &self,
        host: &dyn ClusterChangefeedHost,
        job: &ChangefeedJob,
        expected_ranges: &[(String, u64)],
        now_ms: u64,
        stats: &mut SingleJobStepStats,
    ) {
        let candidate = {
            let state = self.state.read();
            let Some(current_job) = state.jobs.get(&job.job_id) else {
                return;
            };
            let Some(tracker) = state.trackers.get(&job.job_id) else {
                return;
            };
            let Some(next_hlc) = compute_global_resolved_hlc(
                current_job.resolved_hlc,
                expected_ranges,
                tracker.range_watermarks(),
            ) else {
                return;
            };
            let last_emit = state.last_resolved_emit_ms.get(&job.job_id).copied();
            if !should_emit_resolved(
                last_emit,
                now_ms,
                current_job.resolved_hlc,
                next_hlc,
                current_job.spec.resolved_interval_ms,
            ) {
                return;
            }
            next_hlc
        };

        let seq = self.peek_next_seq(&job.job_id);
        let envelope = ChangefeedEnvelope::resolved(seq, job.job_id.clone(), candidate);
        if self
            .sinks
            .deliver_batch(&job.spec.sink, &job.job_id, &[envelope])
            .is_err()
        {
            self.metrics
                .sink_errors_total
                .fetch_add(1, Ordering::Relaxed);
            stats.sink_errors = stats.sink_errors.saturating_add(1);
            return;
        }
        self.advance_next_seq(&job.job_id, 1);
        let event = ChangefeedCatalogEvent::AdvanceResolvedHlc {
            job_id: job.job_id.clone(),
            resolved_hlc: candidate,
            updated_at_ms: now_ms,
        };
        if host.persist_event(event.clone()).is_err() {
            self.metrics
                .scan_errors_total
                .fetch_add(1, Ordering::Relaxed);
            stats.scan_errors = stats.scan_errors.saturating_add(1);
            return;
        }
        self.apply_catalog_event(&event);
        {
            let mut state = self.state.write();
            state
                .last_resolved_emit_ms
                .insert(job.job_id.clone(), now_ms);
        }
        self.metrics
            .resolved_timestamps_emitted_total
            .fetch_add(1, Ordering::Relaxed);
        stats.resolved_emitted = stats.resolved_emitted.saturating_add(1);
    }

    fn peek_next_seq(&self, job_id: &str) -> u64 {
        self.state
            .read()
            .job_next_seq
            .get(job_id)
            .copied()
            .unwrap_or(1)
    }

    fn advance_next_seq(&self, job_id: &str, delta: u64) {
        let mut state = self.state.write();
        let entry = state.job_next_seq.entry(job_id.to_owned()).or_insert(1);
        *entry = entry.saturating_add(delta);
    }

    fn refresh_active_jobs_gauge(&self, state: &ChangefeedManagerState) {
        let active = state.jobs.values().filter(|job| !job.is_terminal()).count();
        let active_u64 = u64::try_from(active).unwrap_or(u64::MAX);
        self.metrics
            .active_jobs
            .store(active_u64, Ordering::Relaxed);
    }

    fn refresh_max_resolved_lag_gauge(&self, cluster_hlc: ChangefeedHlc, now_ms: u64) {
        let reference_ms = if cluster_hlc.physical_ms > 0 {
            cluster_hlc.physical_ms
        } else {
            now_ms
        };
        let state = self.state.read();
        let max_lag = state
            .jobs
            .values()
            .filter(|job| job.status == ChangefeedJobStatus::Running)
            .map(|job| {
                let baseline_ms = if job.resolved_hlc.is_zero() {
                    job.created_at_ms
                } else {
                    job.resolved_hlc.physical_ms
                };
                reference_ms.saturating_sub(baseline_ms)
            })
            .max()
            .unwrap_or(0);
        self.metrics
            .max_resolved_lag_ms
            .store(max_lag, Ordering::Relaxed);
    }
}

fn should_emit_resolved(
    last_emit_ms: Option<u64>,
    now_ms: u64,
    prev_resolved: ChangefeedHlc,
    next_resolved: ChangefeedHlc,
    resolved_interval_ms: u64,
) -> bool {
    match last_emit_ms {
        None => true,
        Some(prev_ms) => {
            now_ms.saturating_sub(prev_ms) >= resolved_interval_ms
                || next_resolved
                    .physical_ms
                    .saturating_sub(prev_resolved.physical_ms)
                    >= resolved_interval_ms
        }
    }
}

fn discover_job_ranges(
    host: &dyn ClusterChangefeedHost,
    collections: &[String],
) -> Vec<(String, u64, String, u64)> {
    let mut out = Vec::new();
    for collection in collections {
        let mut ranges = host.collection_ranges(collection);
        ranges.sort_by_key(|(range_id, _, _)| *range_id);
        for (range_id, owner_id, owner_epoch) in ranges {
            out.push((collection.clone(), range_id, owner_id, owner_epoch));
        }
    }
    out
}

fn scan_discovered_ranges(
    host: &dyn ClusterChangefeedHost,
    job: &ChangefeedJob,
    discovered: &[(String, u64, String, u64)],
    target_hlc: ChangefeedHlc,
) -> (
    Vec<(String, u64, ChangefeedScannedChange)>,
    Vec<RangeUpdatePlan>,
    u64,
) {
    let mut raw_changes = Vec::new();
    let mut range_updates = Vec::with_capacity(discovered.len());
    let mut scan_errors = 0u64;

    for (collection, range_id, owner_id, owner_epoch) in discovered {
        let existing = job.cursors.get(&(collection.clone(), *range_id));
        let start_cursor = existing.cloned().unwrap_or_else(|| {
            let fallback_hlc = job.resolved_hlc.max(job.spec.start_hlc);
            RangeChangefeedCursor::initial(
                collection.clone(),
                *range_id,
                *owner_epoch,
                fallback_hlc,
            )
        });
        let req = ChangefeedScanRangeRequest {
            job_id: job.job_id.clone(),
            collection: collection.clone(),
            range_id: *range_id,
            owner_epoch: *owner_epoch,
            after_hlc: start_cursor.high_water_hlc,
            after_entity_id: start_cursor.last_entity_id,
            up_to_hlc: target_hlc,
            max_rows: job.spec.max_batch_rows,
            include_before: job.spec.include_before,
        };
        let Ok(reply) = host.scan_range_changes(owner_id, &req) else {
            scan_errors = scan_errors.saturating_add(1);
            continue;
        };
        if reply.owner_epoch < *owner_epoch {
            scan_errors = scan_errors.saturating_add(1);
            continue;
        }
        let plan = compute_range_progress(&start_cursor, existing.is_some(), &reply);
        for change in reply.changes {
            raw_changes.push((collection.clone(), *range_id, change));
        }
        range_updates.push(plan);
    }

    (raw_changes, range_updates, scan_errors)
}

fn compute_range_progress(
    start_cursor: &RangeChangefeedCursor,
    had_existing_cursor: bool,
    reply: &ChangefeedScanRangeReply,
) -> RangeUpdatePlan {
    let max_emitted = reply.changes.iter().map(|c| (c.hlc, c.entity_id)).max();
    let (new_hlc, new_last_eid) = if reply.has_more {
        match max_emitted {
            Some((emitted_hlc, emitted_eid)) => {
                let last_eid = if emitted_hlc > start_cursor.high_water_hlc {
                    emitted_eid.max(reply.last_entity_id)
                } else {
                    start_cursor
                        .last_entity_id
                        .max(emitted_eid)
                        .max(reply.last_entity_id)
                };
                (start_cursor.high_water_hlc.max(emitted_hlc), last_eid)
            }
            None => (
                start_cursor.high_water_hlc,
                start_cursor.last_entity_id.max(reply.last_entity_id),
            ),
        }
    } else {
        let emitted_hlc = max_emitted.map_or(ChangefeedHlc::ZERO, |(hlc, _)| hlc);
        let closed_hlc = start_cursor
            .high_water_hlc
            .max(reply.range_closed_hlc)
            .max(emitted_hlc);
        let last_eid = if closed_hlc > emitted_hlc && closed_hlc > start_cursor.high_water_hlc {
            0
        } else if let Some((h, eid)) = max_emitted {
            if closed_hlc == h {
                let base = if closed_hlc == start_cursor.high_water_hlc {
                    start_cursor.last_entity_id
                } else {
                    0
                };
                base.max(eid).max(reply.last_entity_id)
            } else {
                start_cursor.last_entity_id.max(reply.last_entity_id)
            }
        } else if closed_hlc == start_cursor.high_water_hlc {
            start_cursor.last_entity_id.max(reply.last_entity_id)
        } else {
            0
        };
        (closed_hlc, last_eid)
    };

    let events_delta = u64::try_from(reply.changes.len()).unwrap_or(u64::MAX);
    let next_cursor = RangeChangefeedCursor {
        collection: start_cursor.collection.clone(),
        range_id: start_cursor.range_id,
        owner_epoch: start_cursor.owner_epoch.max(reply.owner_epoch),
        high_water_hlc: new_hlc,
        last_entity_id: new_last_eid,
        events_emitted: start_cursor.events_emitted.saturating_add(events_delta),
    };
    let changed = !had_existing_cursor || next_cursor != *start_cursor || events_delta > 0;
    let safe_watermark = if !reply.has_more {
        Some(next_cursor.high_water_hlc)
    } else if reply.range_closed_hlc < next_cursor.high_water_hlc {
        Some(reply.range_closed_hlc)
    } else {
        None
    };

    RangeUpdatePlan {
        cursor: next_cursor,
        changed,
        events_delta,
        safe_watermark,
    }
}

fn build_data_envelopes(
    job: &ChangefeedJob,
    base_seq: u64,
    raw_changes: Vec<(String, u64, ChangefeedScannedChange)>,
) -> Vec<ChangefeedEnvelope> {
    let mut envelopes = Vec::with_capacity(raw_changes.len());
    for (idx, (collection, range_id, change)) in raw_changes.into_iter().enumerate() {
        let offset = u64::try_from(idx).unwrap_or(u64::MAX);
        let seq = base_seq.saturating_add(offset);
        let before = if job.spec.include_before {
            change.before
        } else {
            None
        };
        let key = change.key.or(change.logical_id);
        envelopes.push(ChangefeedEnvelope {
            seq,
            job_id: job.job_id.clone(),
            kind: change.kind,
            hlc: change.hlc,
            collection: Some(collection),
            range_id: Some(range_id),
            entity_id: Some(change.entity_id),
            key,
            before,
            after: change.after,
        });
    }
    envelopes
}

fn apply_upsert_job(state: &mut ChangefeedManagerState, job: &ChangefeedJob) {
    if state
        .jobs
        .get(&job.job_id)
        .is_some_and(ChangefeedJob::is_terminal)
    {
        return;
    }
    state.jobs.insert(job.job_id.clone(), job.clone());
    let tracker = state
        .trackers
        .entry(job.job_id.clone())
        .or_insert_with(|| ResolvedTimestampTracker::new(job.resolved_hlc));
    tracker.raise_resolved_hlc(job.resolved_hlc);
    let min_next_seq = job
        .events_emitted_total
        .saturating_add(job.resolved_emitted_total)
        .saturating_add(1);
    let seq_entry = state.job_next_seq.entry(job.job_id.clone()).or_insert(1);
    *seq_entry = (*seq_entry).max(min_next_seq);
    let job_count = u64::try_from(state.jobs.len()).unwrap_or(u64::MAX);
    state.next_job_seq = state.next_job_seq.max(job_count.saturating_add(1));
}

fn apply_update_status(
    state: &mut ChangefeedManagerState,
    job_id: &str,
    status: ChangefeedJobStatus,
    updated_at_ms: u64,
    error: &Option<String>,
) {
    let Some(job) = state.jobs.get_mut(job_id) else {
        return;
    };
    if job.is_terminal() {
        return;
    }
    job.status = status;
    job.updated_at_ms = job.updated_at_ms.max(updated_at_ms);
    if error.is_some() {
        job.error = error.clone();
    }
}

fn apply_advance_cursor(
    state: &mut ChangefeedManagerState,
    job_id: &str,
    cursor: &RangeChangefeedCursor,
    events_delta: u64,
    updated_at_ms: u64,
) {
    let Some(job) = state.jobs.get_mut(job_id) else {
        return;
    };
    if job.is_terminal() {
        return;
    }
    let key = cursor.key();
    let should_apply = match job.cursors.get(&key) {
        None => true,
        Some(existing) => match cursor.high_water_hlc.cmp(&existing.high_water_hlc) {
            std::cmp::Ordering::Less => false,
            std::cmp::Ordering::Greater => true,
            std::cmp::Ordering::Equal => {
                cursor.last_entity_id > existing.last_entity_id
                    || cursor.owner_epoch > existing.owner_epoch
                    || cursor.events_emitted > existing.events_emitted
            }
        },
    };
    if !should_apply {
        return;
    }
    job.cursors.insert(key, cursor.clone());
    job.events_emitted_total = job.events_emitted_total.saturating_add(events_delta);
    job.updated_at_ms = job.updated_at_ms.max(updated_at_ms);
    let min_next_seq = job
        .events_emitted_total
        .saturating_add(job.resolved_emitted_total)
        .saturating_add(1);
    let seq_entry = state.job_next_seq.entry(job_id.to_owned()).or_insert(1);
    *seq_entry = (*seq_entry).max(min_next_seq);
}

fn apply_advance_resolved_hlc(
    state: &mut ChangefeedManagerState,
    job_id: &str,
    resolved_hlc: ChangefeedHlc,
    updated_at_ms: u64,
) {
    let Some(job) = state.jobs.get_mut(job_id) else {
        return;
    };
    if job.is_terminal() || resolved_hlc <= job.resolved_hlc {
        return;
    }
    job.resolved_hlc = resolved_hlc;
    job.resolved_emitted_total = job.resolved_emitted_total.saturating_add(1);
    job.updated_at_ms = job.updated_at_ms.max(updated_at_ms);
    state
        .trackers
        .entry(job_id.to_owned())
        .or_default()
        .raise_resolved_hlc(resolved_hlc);
    let min_next_seq = job
        .events_emitted_total
        .saturating_add(job.resolved_emitted_total)
        .saturating_add(1);
    let seq_entry = state.job_next_seq.entry(job_id.to_owned()).or_insert(1);
    *seq_entry = (*seq_entry).max(min_next_seq);
}

fn evict_oldest_terminal_jobs(state: &mut ChangefeedManagerState) -> Vec<String> {
    let mut evicted = Vec::new();
    while state.jobs.len() > MAX_RETAINED_CHANGEFEED_JOBS {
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
        state.trackers.remove(&job_id);
        state.job_next_seq.remove(&job_id);
        state.last_resolved_emit_ms.remove(&job_id);
        evicted.push(job_id);
    }
    evicted
}

#[cfg(test)]
mod tests {
    use std::io::{Read, Write as IoWrite};
    use std::net::TcpListener;
    use std::sync::{Arc, Barrier};
    use std::thread;

    use super::*;

    fn hlc(ms: u64, logical: u32) -> ChangefeedHlc {
        ChangefeedHlc::from_parts(ms, logical)
    }

    fn sample_change(
        ms: u64,
        logical: u32,
        entity_id: u64,
        kind: ChangefeedEventKind,
        key: &str,
        before: Option<serde_json::Value>,
        after: Option<serde_json::Value>,
    ) -> ChangefeedScannedChange {
        ChangefeedScannedChange {
            hlc: hlc(ms, logical),
            entity_id,
            logical_id: Some(key.to_owned()),
            kind,
            key: Some(key.to_owned()),
            before,
            after,
        }
    }

    #[derive(Debug)]
    struct MockHostInner {
        is_leader: bool,
        has_lease: bool,
        now_ms: u64,
        cluster_hlc: ChangefeedHlc,
        ranges: BTreeMap<String, Vec<(u64, String, u64)>>,
        range_changes: BTreeMap<(String, u64), Vec<ChangefeedScannedChange>>,
        range_closed_caps: BTreeMap<(String, u64), ChangefeedHlc>,
        scan_requests: Vec<ChangefeedScanRangeRequest>,
        event_log: Vec<ChangefeedCatalogEvent>,
    }

    struct MockChangefeedHost {
        inner: Mutex<MockHostInner>,
    }

    impl MockChangefeedHost {
        fn new(now_ms: u64, cluster_hlc: ChangefeedHlc) -> Self {
            Self {
                inner: Mutex::new(MockHostInner {
                    is_leader: true,
                    has_lease: true,
                    now_ms,
                    cluster_hlc,
                    ranges: BTreeMap::new(),
                    range_changes: BTreeMap::new(),
                    range_closed_caps: BTreeMap::new(),
                    scan_requests: Vec::new(),
                    event_log: Vec::new(),
                }),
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

        fn push_range_changes(
            &self,
            collection: &str,
            range_id: u64,
            changes: Vec<ChangefeedScannedChange>,
        ) {
            let mut inner = self.inner.lock();
            let entry = inner
                .range_changes
                .entry((collection.to_owned(), range_id))
                .or_default();
            entry.extend(changes);
            entry.sort_by(|left, right| {
                left.hlc
                    .cmp(&right.hlc)
                    .then_with(|| left.entity_id.cmp(&right.entity_id))
            });
        }

        fn set_range_closed_cap(
            &self,
            collection: &str,
            range_id: u64,
            cap: Option<ChangefeedHlc>,
        ) {
            let mut inner = self.inner.lock();
            let key = (collection.to_owned(), range_id);
            match cap {
                Some(ts) => {
                    inner.range_closed_caps.insert(key, ts);
                }
                None => {
                    inner.range_closed_caps.remove(&key);
                }
            }
        }

        fn advance_clock(&self, delta_ms: u64, new_cluster_hlc: ChangefeedHlc) {
            let mut inner = self.inner.lock();
            inner.now_ms = inner.now_ms.saturating_add(delta_ms);
            inner.cluster_hlc = new_cluster_hlc;
        }

        fn event_log(&self) -> Vec<ChangefeedCatalogEvent> {
            self.inner.lock().event_log.clone()
        }

        fn scan_requests(&self) -> Vec<ChangefeedScanRangeRequest> {
            self.inner.lock().scan_requests.clone()
        }
    }

    impl ClusterChangefeedHost for MockChangefeedHost {
        fn is_control_leader(&self) -> bool {
            self.inner.lock().is_leader
        }

        fn has_valid_cluster_lease(&self) -> bool {
            self.inner.lock().has_lease
        }

        fn now_ms(&self) -> u64 {
            self.inner.lock().now_ms
        }

        fn current_cluster_hlc(&self) -> ChangefeedHlc {
            self.inner.lock().cluster_hlc
        }

        fn collection_ranges(&self, collection: &str) -> Vec<(u64, String, u64)> {
            self.inner
                .lock()
                .ranges
                .get(collection)
                .cloned()
                .unwrap_or_default()
        }

        fn persist_event(&self, event: ChangefeedCatalogEvent) -> Result<(), String> {
            self.inner.lock().event_log.push(event);
            Ok(())
        }

        fn scan_range_changes(
            &self,
            _owner_id: &str,
            req: &ChangefeedScanRangeRequest,
        ) -> Result<ChangefeedScanRangeReply, String> {
            let mut inner = self.inner.lock();
            inner.scan_requests.push(req.clone());
            let key = (req.collection.clone(), req.range_id);
            let cap = inner
                .range_closed_caps
                .get(&key)
                .copied()
                .unwrap_or(req.up_to_hlc);
            let effective_up_to = req.up_to_hlc.min(cap);
            let all = inner.range_changes.get(&key).cloned().unwrap_or_default();
            let eligible: Vec<ChangefeedScannedChange> = all
                .into_iter()
                .filter(|change| {
                    let after_cursor = change.hlc > req.after_hlc
                        || (change.hlc == req.after_hlc && change.entity_id > req.after_entity_id);
                    after_cursor && change.hlc <= effective_up_to
                })
                .collect();
            let has_more = eligible.len() > req.max_rows;
            let batch: Vec<ChangefeedScannedChange> =
                eligible.into_iter().take(req.max_rows).collect();
            let last_entity_id = batch
                .last()
                .map_or(req.after_entity_id, |change| change.entity_id);
            let range_closed_hlc = if has_more {
                req.after_hlc
            } else {
                effective_up_to
            };
            Ok(ChangefeedScanRangeReply {
                range_id: req.range_id,
                owner_epoch: req.owner_epoch,
                changes: batch,
                range_closed_hlc,
                last_entity_id,
                has_more,
            })
        }
    }

    #[test]
    fn multi_range_hlc_ordered_delivery_and_resolved_watermark_waits_for_lagging_range() {
        let host = MockChangefeedHost::new(10_000, hlc(10_200, 0));
        host.set_ranges("orders", vec![(1, "n1", 1), (2, "n2", 1)]);
        // Range 2 lags behind at 10_050 while Range 1 is caught up to 10_200.
        host.set_range_closed_cap("orders", 2, Some(hlc(10_050, 0)));
        host.push_range_changes(
            "orders",
            1,
            vec![
                sample_change(
                    10_030,
                    0,
                    10,
                    ChangefeedEventKind::Insert,
                    "ord-10",
                    None,
                    Some(serde_json::json!({"amount": 100})),
                ),
                sample_change(
                    10_120,
                    1,
                    11,
                    ChangefeedEventKind::Delete,
                    "ord-11",
                    Some(serde_json::json!({"amount": 50})),
                    None,
                ),
            ],
        );
        host.push_range_changes(
            "orders",
            2,
            vec![
                sample_change(
                    10_020,
                    0,
                    20,
                    ChangefeedEventKind::Update,
                    "ord-20",
                    Some(serde_json::json!({"amount": 1})),
                    Some(serde_json::json!({"amount": 2})),
                ),
                sample_change(
                    10_110,
                    0,
                    21,
                    ChangefeedEventKind::Insert,
                    "ord-21",
                    None,
                    Some(serde_json::json!({"amount": 3})),
                ),
            ],
        );

        let manager = ClusterChangefeedManager::new();
        let mut spec =
            ChangefeedSpec::new(vec!["orders".to_owned()], ChangefeedSinkKind::PollBuffer);
        spec.include_before = true;
        spec.resolved_interval_ms = 100;
        let job = manager.create_job(&host, spec).expect("create changefeed");

        // Tick 1: emits ord-20@(10_020), ord-10@(10_030), ord-11@(10_120) in global HLC order;
        // global resolved_hlc is held at 10_050 because Range 2 is capped at 10_050!
        let step1 = manager.step_once(&host);
        assert_eq!(
            step1,
            ChangefeedStepOutcome::Stepped {
                jobs_scanned: 1,
                events_emitted: 3,
                resolved_emitted: 1,
                scan_errors: 0,
                sink_errors: 0,
            }
        );
        let events1 = manager
            .poll_events(&job.job_id, 0, 32)
            .expect("poll events 1");
        assert_eq!(events1.len(), 4);
        assert_eq!(events1[0].kind, ChangefeedEventKind::Update);
        assert_eq!(events1[0].hlc, hlc(10_020, 0));
        assert!(events1[0].before.is_some());
        assert_eq!(events1[1].kind, ChangefeedEventKind::Insert);
        assert_eq!(events1[1].hlc, hlc(10_030, 0));
        assert_eq!(events1[2].kind, ChangefeedEventKind::Delete);
        assert_eq!(events1[2].hlc, hlc(10_120, 1));
        assert_eq!(events1[3].kind, ChangefeedEventKind::Resolved);
        assert_eq!(events1[3].hlc, hlc(10_050, 0));

        // Tick 2 with Range 2 still lagging: resolved_hlc MUST NOT advance.
        host.advance_clock(200, hlc(10_300, 0));
        let step2 = manager.step_once(&host);
        assert_eq!(
            step2,
            ChangefeedStepOutcome::Stepped {
                jobs_scanned: 1,
                events_emitted: 0,
                resolved_emitted: 0,
                scan_errors: 0,
                sink_errors: 0,
            }
        );

        // Tick 3: Range 2 catches up -> emits ord-21@(10_110) and advances resolved_hlc to 10_300!
        host.set_range_closed_cap("orders", 2, None);
        host.advance_clock(200, hlc(10_300, 0));
        let step3 = manager.step_once(&host);
        assert_eq!(
            step3,
            ChangefeedStepOutcome::Stepped {
                jobs_scanned: 1,
                events_emitted: 1,
                resolved_emitted: 1,
                scan_errors: 0,
                sink_errors: 0,
            }
        );
        let events2 = manager
            .poll_events(&job.job_id, 4, 32)
            .expect("poll events 2");
        assert_eq!(events2.len(), 2);
        assert_eq!(events2[0].seq, 5);
        assert_eq!(events2[0].key.as_deref(), Some("ord-21"));
        assert_eq!(events2[1].seq, 6);
        assert_eq!(events2[1].kind, ChangefeedEventKind::Resolved);
        assert_eq!(events2[1].hlc, hlc(10_300, 0));

        let poll_json = manager
            .poll_events_json(&job.job_id, 4, 32)
            .expect("poll_events_json");
        assert_eq!(
            poll_json
                .get("next_seq")
                .and_then(serde_json::Value::as_u64),
            Some(6)
        );
    }

    #[test]
    fn pause_resume_cancel_lifecycle_and_terminal_guard_against_stale_events() {
        let host = MockChangefeedHost::new(5_000, hlc(5_100, 0));
        host.set_ranges("orders", vec![(1, "n1", 1)]);
        host.push_range_changes(
            "orders",
            1,
            vec![sample_change(
                5_050,
                0,
                1,
                ChangefeedEventKind::Insert,
                "k1",
                None,
                Some(serde_json::json!({"v": 1})),
            )],
        );

        let manager = ClusterChangefeedManager::new();
        let spec = ChangefeedSpec::new(vec!["orders".to_owned()], ChangefeedSinkKind::PollBuffer);
        let job = manager.create_job(&host, spec).expect("create job");

        let paused = manager.pause_job(&host, &job.job_id).expect("pause job");
        assert_eq!(paused.status, ChangefeedJobStatus::Paused);
        // Paused jobs are skipped by step_once.
        assert_eq!(manager.step_once(&host), ChangefeedStepOutcome::Idle);
        assert!(manager
            .poll_events(&job.job_id, 0, 10)
            .expect("poll while paused")
            .is_empty());

        let resumed = manager.resume_job(&host, &job.job_id).expect("resume job");
        assert_eq!(resumed.status, ChangefeedJobStatus::Running);
        assert!(matches!(
            manager.step_once(&host),
            ChangefeedStepOutcome::Stepped {
                events_emitted: 1,
                resolved_emitted: 1,
                ..
            }
        ));

        let cancelled = manager.cancel_job(&host, &job.job_id).expect("cancel job");
        assert_eq!(cancelled.status, ChangefeedJobStatus::Cancelled);
        assert_eq!(
            manager.resume_job(&host, &job.job_id),
            Err(ChangefeedControlError::AlreadyTerminal {
                job_id: job.job_id.clone(),
                status: ChangefeedJobStatus::Cancelled,
            })
        );

        // Stale catalog events MUST NOT resurrect a cancelled job or regress watermarks.
        manager.apply_catalog_event(&ChangefeedCatalogEvent::UpdateStatus {
            job_id: job.job_id.clone(),
            status: ChangefeedJobStatus::Running,
            updated_at_ms: 9_999,
            error: None,
        });
        manager.apply_catalog_event(&ChangefeedCatalogEvent::UpsertJob { job: resumed });
        manager.apply_catalog_event(&ChangefeedCatalogEvent::AdvanceResolvedHlc {
            job_id: job.job_id.clone(),
            resolved_hlc: hlc(9_999, 0),
            updated_at_ms: 9_999,
        });
        let after = manager.get_job(&job.job_id).expect("job still tracked");
        assert_eq!(after.status, ChangefeedJobStatus::Cancelled);
        assert_eq!(after.resolved_hlc, hlc(5_100, 0));
    }

    #[test]
    fn leader_crash_and_rehydration_resumes_from_exact_hlc_and_entity_id() {
        let host = MockChangefeedHost::new(2_000, hlc(2_500, 0));
        host.set_ranges("orders", vec![(10, "n1", 2)]);
        // Four rows sharing the exact same HLC timestamp (2_100, 0) with entity_ids 1..=4.
        host.push_range_changes(
            "orders",
            10,
            vec![
                sample_change(2_100, 0, 1, ChangefeedEventKind::Insert, "k1", None, None),
                sample_change(2_100, 0, 2, ChangefeedEventKind::Insert, "k2", None, None),
                sample_change(2_100, 0, 3, ChangefeedEventKind::Insert, "k3", None, None),
                sample_change(2_100, 0, 4, ChangefeedEventKind::Insert, "k4", None, None),
            ],
        );

        let leader_one = ClusterChangefeedManager::new();
        let mut spec =
            ChangefeedSpec::new(vec!["orders".to_owned()], ChangefeedSinkKind::PollBuffer);
        spec.max_batch_rows = 2;
        let job = leader_one.create_job(&host, spec).expect("create job");

        // Batch 1 emits entity_ids 1 and 2 with has_more == true; resolved does not advance yet.
        let tick1 = leader_one.step_once(&host);
        assert_eq!(
            tick1,
            ChangefeedStepOutcome::Stepped {
                jobs_scanned: 1,
                events_emitted: 2,
                resolved_emitted: 0,
                scan_errors: 0,
                sink_errors: 0,
            }
        );
        let batch1 = leader_one
            .poll_events(&job.job_id, 0, 10)
            .expect("leader 1 events");
        let ids1: Vec<Option<u64>> = batch1.iter().map(|e| e.entity_id).collect();
        assert_eq!(ids1, vec![Some(1), Some(2)]);

        // Crash leader 1 and rehydrate leader 2 purely from persisted catalog events.
        drop(leader_one);
        let leader_two = ClusterChangefeedManager::new();
        for event in host.event_log() {
            leader_two.apply_catalog_event(&event);
        }
        let rehydrated = leader_two.get_job(&job.job_id).expect("rehydrated job");
        let cursor = rehydrated
            .cursors
            .get(&("orders".to_owned(), 10))
            .expect("rehydrated cursor");
        assert_eq!(cursor.high_water_hlc, hlc(2_100, 0));
        assert_eq!(cursor.last_entity_id, 2);

        // Leader 2 resumes from (2_100.0, entity_id=2) and delivers 3, 4 + Resolved(2_500.0).
        let tick2 = leader_two.step_once(&host);
        assert_eq!(
            tick2,
            ChangefeedStepOutcome::Stepped {
                jobs_scanned: 1,
                events_emitted: 2,
                resolved_emitted: 1,
                scan_errors: 0,
                sink_errors: 0,
            }
        );
        let scan_reqs = host.scan_requests();
        assert_eq!(scan_reqs.len(), 2);
        assert_eq!(scan_reqs[1].after_hlc, hlc(2_100, 0));
        assert_eq!(scan_reqs[1].after_entity_id, 2);

        let batch2 = leader_two
            .poll_events(&job.job_id, 0, 10)
            .expect("leader 2 events");
        assert_eq!(batch2.len(), 3);
        assert_eq!(batch2[0].seq, 3);
        assert_eq!(batch2[0].entity_id, Some(3));
        assert_eq!(batch2[1].seq, 4);
        assert_eq!(batch2[1].entity_id, Some(4));
        assert_eq!(batch2[2].seq, 5);
        assert_eq!(batch2[2].kind, ChangefeedEventKind::Resolved);
        assert_eq!(batch2[2].hlc, hlc(2_500, 0));
    }

    #[test]
    fn online_range_split_mid_stream_inherits_parent_hlc_and_keeps_resolved_monotonic() {
        let host = MockChangefeedHost::new(3_000, hlc(3_200, 0));
        host.set_ranges("orders", vec![(1, "n1", 1)]);
        host.push_range_changes(
            "orders",
            1,
            vec![sample_change(
                3_100,
                0,
                1,
                ChangefeedEventKind::Insert,
                "pre-split",
                None,
                None,
            )],
        );

        let manager = ClusterChangefeedManager::new();
        let mut spec =
            ChangefeedSpec::new(vec!["orders".to_owned()], ChangefeedSinkKind::PollBuffer);
        spec.resolved_interval_ms = 100;
        let job = manager.create_job(&host, spec).expect("create job");

        let _ = manager.step_once(&host);
        assert_eq!(
            manager.get_job(&job.job_id).expect("job").resolved_hlc,
            hlc(3_200, 0)
        );

        // Online split: range 1 splits into range 1 and right child range 2 at epoch 2.
        let updated = manager
            .handle_range_split(&host, "orders", 1, 2, 2)
            .expect("handle range split");
        assert_eq!(updated, 1);
        let right_cursor = manager
            .get_job(&job.job_id)
            .expect("job after split")
            .cursors
            .get(&("orders".to_owned(), 2))
            .cloned()
            .expect("right child cursor inherited");
        assert_eq!(right_cursor.high_water_hlc, hlc(3_200, 0));
        assert_eq!(right_cursor.last_entity_id, 0);

        host.set_ranges("orders", vec![(1, "n1", 2), (2, "n2", 2)]);
        host.push_range_changes(
            "orders",
            1,
            vec![sample_change(
                3_350,
                0,
                2,
                ChangefeedEventKind::Insert,
                "left-post-split",
                None,
                None,
            )],
        );
        host.push_range_changes(
            "orders",
            2,
            vec![sample_change(
                3_250,
                0,
                3,
                ChangefeedEventKind::Insert,
                "right-post-split",
                None,
                None,
            )],
        );
        host.advance_clock(200, hlc(3_400, 0));

        let step = manager.step_once(&host);
        assert_eq!(
            step,
            ChangefeedStepOutcome::Stepped {
                jobs_scanned: 1,
                events_emitted: 2,
                resolved_emitted: 1,
                scan_errors: 0,
                sink_errors: 0,
            }
        );
        let post_events = manager
            .poll_events(&job.job_id, 2, 10)
            .expect("post-split events");
        assert_eq!(post_events.len(), 3);
        assert_eq!(post_events[0].key.as_deref(), Some("right-post-split"));
        assert_eq!(post_events[0].range_id, Some(2));
        assert_eq!(post_events[1].key.as_deref(), Some("left-post-split"));
        assert_eq!(post_events[1].range_id, Some(1));
        assert_eq!(post_events[2].kind, ChangefeedEventKind::Resolved);
        assert_eq!(post_events[2].hlc, hlc(3_400, 0));
    }

    #[test]
    fn ndjson_file_sink_writes_valid_envelopes_and_resolved_line() {
        let dir = tempfile::tempdir().expect("create tempdir");
        let file_path = dir.path().join("orders.ndjson");
        let path_str = file_path.to_string_lossy().into_owned();

        let host = MockChangefeedHost::new(4_000, hlc(4_200, 0));
        host.set_ranges("orders", vec![(1, "n1", 1)]);
        host.push_range_changes(
            "orders",
            1,
            vec![
                sample_change(
                    4_050,
                    0,
                    1,
                    ChangefeedEventKind::Insert,
                    "row-1",
                    None,
                    Some(serde_json::json!({"price": 10})),
                ),
                sample_change(
                    4_100,
                    2,
                    2,
                    ChangefeedEventKind::Update,
                    "row-2",
                    None,
                    Some(serde_json::json!({"price": 20})),
                ),
            ],
        );

        let manager = ClusterChangefeedManager::new();
        let spec = ChangefeedSpec::new(
            vec!["orders".to_owned()],
            ChangefeedSinkKind::NdjsonFile { path: path_str },
        );
        let _job = manager.create_job(&host, spec).expect("create ndjson job");
        let step = manager.step_once(&host);
        assert_eq!(
            step,
            ChangefeedStepOutcome::Stepped {
                jobs_scanned: 1,
                events_emitted: 2,
                resolved_emitted: 1,
                scan_errors: 0,
                sink_errors: 0,
            }
        );

        let raw = std::fs::read_to_string(&file_path).expect("read ndjson file");
        let lines: Vec<&str> = raw.lines().collect();
        assert_eq!(lines.len(), 3);
        let envelopes: Vec<ChangefeedEnvelope> = lines
            .iter()
            .map(|line| serde_json::from_str(line).expect("parse ndjson line"))
            .collect();
        assert_eq!(envelopes[0].seq, 1);
        assert_eq!(envelopes[0].kind, ChangefeedEventKind::Insert);
        assert_eq!(envelopes[1].seq, 2);
        assert_eq!(envelopes[1].kind, ChangefeedEventKind::Update);
        assert_eq!(envelopes[2].seq, 3);
        assert_eq!(envelopes[2].kind, ChangefeedEventKind::Resolved);
        assert_eq!(envelopes[2].hlc, hlc(4_200, 0));
    }

    fn find_http_header_end(buf: &[u8]) -> Option<usize> {
        buf.windows(4)
            .position(|window| window == b"\r\n\r\n")
            .map(|pos| pos + 4)
    }

    fn parse_content_length(header_bytes: &[u8]) -> usize {
        let headers = String::from_utf8_lossy(header_bytes);
        for line in headers.lines() {
            let Some((key, val)) = line.split_once(':') else {
                continue;
            };
            if key.eq_ignore_ascii_case("content-length") {
                return val.trim().parse().unwrap_or(0);
            }
        }
        0
    }

    #[test]
    fn webhook_sink_delivers_bearer_authenticated_batch_to_loopback() {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind loopback webhook");
        let addr = listener.local_addr().expect("local addr");
        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().expect("accept webhook");
            let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
            let mut raw = Vec::new();
            let mut buf = [0u8; 1024];
            let mut header_end: Option<usize> = None;
            let mut content_len = 0usize;
            loop {
                let n = stream.read(&mut buf).expect("read webhook request");
                if n == 0 {
                    break;
                }
                raw.extend_from_slice(&buf[..n]);
                if header_end.is_none() {
                    header_end = find_http_header_end(&raw);
                    if let Some(end) = header_end {
                        content_len = parse_content_length(&raw[..end]);
                    }
                }
                if header_end.is_some_and(|end| raw.len() >= end.saturating_add(content_len)) {
                    break;
                }
            }
            let _ = stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}");
            let _ = stream.flush();
            String::from_utf8_lossy(&raw).into_owned()
        });

        let sink = WebhookSink::with_timeout_ms(2_000);
        let env = ChangefeedEnvelope::resolved(1, "cf-hook".to_owned(), hlc(9_000, 0));
        sink.post_batch(&format!("http://{addr}/hook"), Some("tok-xyz"), &[env])
            .expect("webhook post succeeds");
        let received = server.join().expect("webhook server thread");
        let lower = received.to_ascii_lowercase();
        assert!(lower.contains("authorization: bearer tok-xyz"));
        assert!(received.contains("\"cf-hook\""));
    }

    #[test]
    fn concurrent_step_once_and_pause_cancel_preserve_terminal_status_and_metric_parity() {
        let host = Arc::new(MockChangefeedHost::new(1_000, hlc(1_500, 0)));
        let manager = Arc::new(ClusterChangefeedManager::new());

        for round in 0..8u64 {
            let collection = format!("orders_{round}");
            host.set_ranges(&collection, vec![(1, "n1", 1), (2, "n2", 1)]);
            host.push_range_changes(
                &collection,
                1,
                vec![
                    sample_change(
                        1_100 + round,
                        0,
                        1,
                        ChangefeedEventKind::Insert,
                        "a",
                        None,
                        None,
                    ),
                    sample_change(
                        1_200 + round,
                        0,
                        2,
                        ChangefeedEventKind::Insert,
                        "b",
                        None,
                        None,
                    ),
                ],
            );
            host.push_range_changes(
                &collection,
                2,
                vec![sample_change(
                    1_150 + round,
                    0,
                    3,
                    ChangefeedEventKind::Update,
                    "c",
                    None,
                    None,
                )],
            );

            let mut spec = ChangefeedSpec::new(vec![collection], ChangefeedSinkKind::PollBuffer);
            spec.max_batch_rows = 1;
            spec.resolved_interval_ms = 100;
            let job = manager
                .create_job(host.as_ref(), spec)
                .expect("create concurrent job");

            let barrier = Arc::new(Barrier::new(3));
            let m1 = Arc::clone(&manager);
            let h1 = Arc::clone(&host);
            let b1 = Arc::clone(&barrier);
            let t1 = thread::spawn(move || {
                b1.wait();
                for _ in 0..12 {
                    let _ = m1.step_once(h1.as_ref());
                }
            });

            let m2 = Arc::clone(&manager);
            let h2 = Arc::clone(&host);
            let b2 = Arc::clone(&barrier);
            let jid_pause = job.job_id.clone();
            let t2 = thread::spawn(move || {
                b2.wait();
                let _ = m2.pause_job(h2.as_ref(), &jid_pause);
                let _ = m2.resume_job(h2.as_ref(), &jid_pause);
            });

            barrier.wait();
            let _ = manager.step_once(host.as_ref());
            let cancel_res = manager.cancel_job(host.as_ref(), &job.job_id);
            assert!(cancel_res.is_ok());

            t1.join().expect("stepper join");
            t2.join().expect("pause/resume join");

            // Cancelled job must NEVER be resurrected.
            let final_job = manager.get_job(&job.job_id).expect("final job");
            assert_eq!(final_job.status, ChangefeedJobStatus::Cancelled);
        }

        let jobs = manager.list_jobs();
        let total_events: u64 = jobs.iter().map(|j| j.events_emitted_total).sum();
        let total_resolved: u64 = jobs.iter().map(|j| j.resolved_emitted_total).sum();
        let snap = manager.metrics_snapshot();
        assert_eq!(snap.jobs_created_total, 8);
        assert_eq!(snap.active_jobs, 0);
        assert_eq!(snap.events_emitted_total, total_events);
        assert_eq!(snap.resolved_timestamps_emitted_total, total_resolved);
    }

    #[test]
    fn wire_codecs_and_hlc_conversions_roundtrip() {
        let engine_ts = HlcTimestamp::new(1_700_000_000_123, 9);
        let cf_ts = hlc_to_changefeed(engine_ts);
        assert_eq!(cf_ts, hlc(1_700_000_000_123, 9));
        assert_eq!(changefeed_to_hlc(cf_ts), engine_ts);

        let scan_req = ChangefeedScanRangeRequest {
            job_id: "cf-42".to_owned(),
            collection: "orders".to_owned(),
            range_id: 7,
            owner_epoch: 3,
            after_hlc: hlc(1_000, 2),
            after_entity_id: 55,
            up_to_hlc: hlc(2_000, 0),
            max_rows: 256,
            include_before: true,
        };
        let encoded_scan = encode_changefeed_scan_request(&scan_req).expect("encode scan req");
        assert!(encoded_scan.starts_with(INTERNAL_CHANGEFEED_SCAN_PREFIX));
        assert_eq!(
            decode_changefeed_scan_request(&encoded_scan).expect("decode scan req"),
            Some(scan_req)
        );
        assert_eq!(
            decode_changefeed_scan_request("SELECT 1").expect("non-matching scan prefix"),
            None
        );

        let scan_reply = ChangefeedScanRangeReply {
            range_id: 7,
            owner_epoch: 3,
            changes: vec![sample_change(
                1_500,
                1,
                56,
                ChangefeedEventKind::Update,
                "ord-56",
                Some(serde_json::json!({"a": 1})),
                Some(serde_json::json!({"a": 2})),
            )],
            range_closed_hlc: hlc(2_000, 0),
            last_entity_id: 56,
            has_more: false,
        };
        let encoded_reply = encode_changefeed_scan_reply(&scan_reply).expect("encode scan reply");
        assert_eq!(
            decode_changefeed_scan_reply(&encoded_reply).expect("decode scan reply"),
            scan_reply
        );

        let admin_rpcs = [
            ChangefeedAdminRpc::List,
            ChangefeedAdminRpc::Create {
                spec: ChangefeedSpec::new(
                    vec!["orders".to_owned()],
                    ChangefeedSinkKind::PollBuffer,
                ),
            },
            ChangefeedAdminRpc::Pause {
                job_id: "cf-42".to_owned(),
            },
            ChangefeedAdminRpc::Resume {
                job_id: "cf-42".to_owned(),
            },
            ChangefeedAdminRpc::Cancel {
                job_id: "cf-42".to_owned(),
            },
            ChangefeedAdminRpc::PollEvents {
                job_id: "cf-42".to_owned(),
                after_seq: 10,
                limit: 100,
            },
        ];
        for rpc in admin_rpcs {
            let enc = encode_changefeed_admin_rpc(&rpc).expect("encode admin rpc");
            assert!(enc.starts_with(INTERNAL_CHANGEFEED_ADMIN_PREFIX));
            assert_eq!(
                decode_changefeed_admin_rpc(&enc).expect("decode admin rpc"),
                Some(rpc)
            );
        }
        assert_eq!(
            decode_changefeed_admin_rpc("SELECT 1").expect("non-matching admin prefix"),
            None
        );

        let ok_reply = ChangefeedAdminRpcReply::Ok {
            status: 200,
            payload: serde_json::json!({"ok": true}),
        };
        let enc_ok = encode_changefeed_admin_reply(&ok_reply).expect("encode ok reply");
        assert_eq!(
            decode_changefeed_admin_reply(&enc_ok).expect("decode ok reply"),
            ok_reply
        );

        let err_reply = ChangefeedAdminRpcReply::Err {
            status: 404,
            code: "not_found".to_owned(),
            message: "missing".to_owned(),
        };
        let enc_err = encode_changefeed_admin_reply(&err_reply).expect("encode err reply");
        assert_eq!(
            decode_changefeed_admin_reply(&enc_err).expect("decode err reply"),
            err_reply
        );
    }
}
