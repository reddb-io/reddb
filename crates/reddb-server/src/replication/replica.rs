//! Replica-side replication: connects to primary, consumes WAL records.

use std::path::Path;
use std::time::Duration;

use crate::json::Value as JsonValue;
use crate::telemetry::admin_intent_log::{
    AdminIntentLog, IntentArgs, IntentHandle, IntentLogError, IntentOp, IntentPhase,
    IntentProgress, IntentSummary,
};

/// Replica replication state.
pub struct ReplicaReplication {
    pub primary_addr: String,
    pub last_applied_lsn: u64,
    pub poll_interval: Duration,
    pub connected: bool,
}

/// Result of staging one basebackup response from `replication_snapshot`.
#[derive(Debug, Clone)]
pub struct StagedBaseBackupChunk {
    pub manifest: reddb_file::PrimaryReplicaBaseBackupManifest,
    pub chunk_ordinal: Option<u32>,
    pub snapshot_offset: u64,
    pub next_snapshot_offset: Option<u64>,
    pub snapshot_complete: bool,
}

#[derive(Debug, thiserror::Error)]
pub enum ReplicaBaseBackupError {
    #[error("missing basebackup field {0}")]
    MissingField(&'static str),
    #[error("invalid basebackup field {0}")]
    InvalidField(&'static str),
    #[error("decode basebackup payload: {0}")]
    Decode(String),
    #[error("{0}")]
    File(reddb_file::RdbFileError),
    #[error("{0}")]
    Io(std::io::Error),
}

impl From<reddb_file::RdbFileError> for ReplicaBaseBackupError {
    fn from(value: reddb_file::RdbFileError) -> Self {
        Self::File(value)
    }
}

impl From<std::io::Error> for ReplicaBaseBackupError {
    fn from(value: std::io::Error) -> Self {
        Self::Io(value)
    }
}

impl From<reddb_wire::replication::ReplicationPayloadError> for ReplicaBaseBackupError {
    fn from(value: reddb_wire::replication::ReplicationPayloadError) -> Self {
        match value {
            reddb_wire::replication::ReplicationPayloadError::MissingField(field) => {
                Self::MissingField(field)
            }
            reddb_wire::replication::ReplicationPayloadError::InvalidField(field)
            | reddb_wire::replication::ReplicationPayloadError::InvalidHex(field) => {
                Self::InvalidField(field)
            }
            reddb_wire::replication::ReplicationPayloadError::NotJson
            | reddb_wire::replication::ReplicationPayloadError::NotObject => {
                Self::Decode(value.to_string())
            }
        }
    }
}

/// Stage the basebackup chunk carried by one `replication_snapshot` response.
///
/// The wire payload carries a binary manifest plus at most one matching chunk
/// for the requested snapshot offset. This helper centralizes the validation:
/// manifest checksum, relative paths, per-chunk CRC, and atomic chunk write.
pub fn stage_basebackup_snapshot_chunk(
    payload: &reddb_wire::replication::BaseBackupChunk,
    parts_root: impl AsRef<Path>,
) -> Result<Option<StagedBaseBackupChunk>, ReplicaBaseBackupError> {
    if !payload.basebackup_available {
        return Ok(None);
    }

    let manifest_bytes = payload
        .required_basebackup_manifest()?
        .expect("basebackup_available checked above");
    let manifest = reddb_file::PrimaryReplicaBaseBackupManifest::decode(manifest_bytes)?;
    manifest.validate()?;

    let snapshot_offset = payload.snapshot_offset;
    let next_snapshot_offset = payload.next_snapshot_offset;
    let snapshot_complete = payload.snapshot_complete;

    let chunk_ordinal = match payload.basebackup_chunk_part()? {
        Some(part) => {
            let ordinal = part.ordinal;
            if !manifest.chunks.iter().any(|chunk| chunk.ordinal == ordinal) {
                return Err(ReplicaBaseBackupError::InvalidField(
                    reddb_wire::replication::BASEBACKUP_CHUNK_ORDINAL_FIELD,
                ));
            }
            manifest.stage_chunk_part(parts_root.as_ref(), ordinal, part.bytes)?;
            Some(ordinal)
        }
        None => None,
    };

    Ok(Some(StagedBaseBackupChunk {
        manifest,
        chunk_ordinal,
        snapshot_offset,
        next_snapshot_offset,
        snapshot_complete,
    }))
}

pub fn recover_staged_basebackup_chunks(
    manifest: &reddb_file::PrimaryReplicaBaseBackupManifest,
    parts_root: impl AsRef<Path>,
) -> Result<std::collections::BTreeSet<u32>, ReplicaBaseBackupError> {
    manifest
        .recover_staged_chunk_parts(parts_root)
        .map_err(Into::into)
}

impl ReplicaReplication {
    pub fn new(primary_addr: String, poll_interval_ms: u64) -> Self {
        Self {
            primary_addr,
            last_applied_lsn: 0,
            poll_interval: Duration::from_millis(poll_interval_ms),
            connected: false,
        }
    }
}

// ---------------------------------------------------------------------------
// Bootstrap resumability via AdminIntentLog
// ---------------------------------------------------------------------------

/// Resume point recovered from a previously checkpointed bootstrap intent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResumePoint {
    pub last_applied_lsn: u64,
    pub snapshot_token: Option<String>,
    pub snapshot_offset: u64,
}

/// Manages bootstrap lifecycle using [`AdminIntentLog`] for crash-resumability.
///
/// # Single-resumer policy
///
/// Each node only resumes its own intents (`args.replica_id == node_id`).
/// If multiple unfinished intents exist for this node (unexpected), none is
/// resumed — a fresh bootstrap is started and the dangling intents are left for
/// operator investigation via [`crate::telemetry::operator_event::OperatorEvent::DanglingAdminIntent`].
pub struct ReplicaBootstrapper {
    node_id: String,
}

impl ReplicaBootstrapper {
    pub fn new(node_id: impl Into<String>) -> Self {
        Self {
            node_id: node_id.into(),
        }
    }

    fn find_single_unfinished(
        &self,
        log: &AdminIntentLog,
    ) -> Option<crate::telemetry::admin_intent_log::UnfinishedIntent> {
        log.scan_and_report();
        let mut mine: Vec<_> = log
            .list_unfinished()
            .into_iter()
            .filter(|u| {
                u.op == IntentOp::ReplicaBootstrap
                    && u.args.get("replica_id").and_then(|v| v.as_str())
                        == Some(self.node_id.as_str())
            })
            .collect();
        (mine.len() == 1).then(|| mine.remove(0))
    }

    /// Scan `log` for unfinished bootstrap intents.
    ///
    /// Calls [`AdminIntentLog::scan_and_report`] first — this emits a
    /// `DanglingAdminIntent` operator event for every unfinished intent.
    /// Then applies the single-resumer policy: returns a [`ResumePoint`] only
    /// if exactly one unfinished `ReplicaBootstrap` intent for this `node_id`
    /// exists with at least one checkpoint record carrying `last_applied_lsn`.
    pub fn scan_for_resume(&self, log: &AdminIntentLog) -> Option<ResumePoint> {
        self.find_single_unfinished(log)?
            .last_progress
            .as_ref()
            .and_then(resume_point_from_progress)
    }

    /// Resume one unfinished bootstrap intent and return a handle that appends
    /// progress to the original intent id.
    pub fn resume<'a>(
        &self,
        log: &'a AdminIntentLog,
    ) -> Option<(ResumePoint, BootstrapHandle<'a>)> {
        let item = self.find_single_unfinished(log)?;
        let resume = resume_point_from_progress(item.last_progress.as_ref()?)?;
        let checkpoint_n = match item.last_phase {
            IntentPhase::Checkpoint(n) => n,
            _ => 0,
        };
        let handle = log.resume_unfinished(&item);
        Some((
            resume.clone(),
            BootstrapHandle {
                handle,
                checkpoint_n,
                last_applied_lsn: resume.last_applied_lsn,
            },
        ))
    }
}

fn resume_point_from_progress(
    progress: &crate::json::Map<String, JsonValue>,
) -> Option<ResumePoint> {
    let lsn = progress
        .get("last_applied_lsn")
        .and_then(|v| v.as_f64())
        .map(|f| f as u64)
        .unwrap_or(0);
    let snapshot_token = progress
        .get("snapshot_cursor")
        .or_else(|| progress.get("snapshot_token"))
        .and_then(|v| v.as_str())
        .map(ToOwned::to_owned);
    let snapshot_offset = progress
        .get("snapshot_offset")
        .and_then(|v| v.as_f64())
        .map(|f| f as u64)
        .unwrap_or(0);

    Some(ResumePoint {
        last_applied_lsn: lsn,
        snapshot_token,
        snapshot_offset,
    })
}

impl ReplicaBootstrapper {
    /// Begin a fresh bootstrap intent.
    ///
    /// `source_lsn`: LSN at the primary when bootstrap starts.
    /// `target_lsn_hint`: expected completion LSN (informational).
    pub fn begin<'a>(
        &self,
        log: &'a AdminIntentLog,
        source_lsn: u64,
        target_lsn_hint: u64,
    ) -> Result<BootstrapHandle<'a>, IntentLogError> {
        let args = IntentArgs::new()
            .insert("replica_id", JsonValue::String(self.node_id.clone()))
            .insert("source_lsn", JsonValue::Number(source_lsn as f64))
            .insert("target_lsn_hint", JsonValue::Number(target_lsn_hint as f64));
        let handle = log.begin(IntentOp::ReplicaBootstrap, &self.node_id, args)?;
        Ok(BootstrapHandle {
            handle,
            checkpoint_n: 0,
            last_applied_lsn: 0,
        })
    }
}

/// Active bootstrap handle. Call [`BootstrapHandle::checkpoint`] periodically
/// during catchup. Call [`BootstrapHandle::complete`] on success.
///
/// Dropping without calling `complete` writes `aborted` to the intent log
/// (guaranteed by [`IntentHandle`]'s `Drop` impl).
pub struct BootstrapHandle<'a> {
    handle: IntentHandle<'a>,
    checkpoint_n: u32,
    last_applied_lsn: u64,
}

impl<'a> BootstrapHandle<'a> {
    pub fn last_applied_lsn(&self) -> u64 {
        self.last_applied_lsn
    }

    fn record_checkpoint(
        &mut self,
        progress: IntentProgress,
        last_applied_lsn: u64,
        batches_applied: u64,
    ) -> Result<(), IntentLogError> {
        self.checkpoint_n += 1;
        let progress = progress
            .insert(
                "last_applied_lsn",
                JsonValue::Number(last_applied_lsn as f64),
            )
            .insert("batches_applied", JsonValue::Number(batches_applied as f64));
        self.handle.checkpoint(self.checkpoint_n, Some(progress))?;
        self.last_applied_lsn = last_applied_lsn;
        Ok(())
    }

    /// Write a checkpoint with current progress. Checkpoint number auto-increments.
    pub fn checkpoint(
        &mut self,
        last_applied_lsn: u64,
        batches_applied: u64,
    ) -> Result<(), IntentLogError> {
        self.record_checkpoint(IntentProgress::new(), last_applied_lsn, batches_applied)
    }

    /// Checkpoint an in-flight snapshot transfer so an interrupted bootstrap
    /// can resume from the last persisted byte offset instead of restarting
    /// from zero (issue #830).
    ///
    /// The snapshot token is stored under `snapshot_cursor` because
    /// [`AdminIntentLog`] redacts progress keys containing `token`; the public
    /// [`ResumePoint`] still surfaces it as `snapshot_token` to callers, which
    /// also read the legacy `snapshot_token` key as a fallback.
    pub fn checkpoint_snapshot_transfer(
        &mut self,
        snapshot_token: impl Into<String>,
        snapshot_offset: u64,
        last_applied_lsn: u64,
        batches_applied: u64,
    ) -> Result<(), IntentLogError> {
        let progress = IntentProgress::new()
            .insert("snapshot_cursor", JsonValue::String(snapshot_token.into()))
            .insert("snapshot_offset", JsonValue::Number(snapshot_offset as f64));
        self.record_checkpoint(progress, last_applied_lsn, batches_applied)
    }

    /// Mark bootstrap complete. Consumes the handle.
    pub fn complete(self, total_records: u64, duration_ms: u64) -> Result<(), IntentLogError> {
        let summary = IntentSummary::new()
            .insert("total_records", JsonValue::Number(total_records as f64))
            .insert("duration_ms", JsonValue::Number(duration_ms as f64));
        self.handle.complete(Some(summary))
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::path::PathBuf;

    struct TempLog(PathBuf);
    impl TempLog {
        fn new(label: &str) -> Self {
            Self(std::env::temp_dir().join(format!(
                "reddb-bootstrap-{label}-{}.log",
                std::process::id()
            )))
        }
        fn open(&self) -> AdminIntentLog {
            AdminIntentLog::open(&self.0).expect("open intent log")
        }
    }
    impl Drop for TempLog {
        fn drop(&mut self) {
            let _ = fs::remove_file(&self.0);
        }
    }

    #[test]
    fn rebootstrap_ready_marker_write_is_atomic_and_readable() {
        let data_path = std::env::temp_dir().join(format!(
            "reddb-rebootstrap-marker-{}.rdb",
            std::process::id()
        ));
        let marker_path = reddb_file::layout::rebootstrap_ready_marker_path(&data_path);
        let tmp_path = reddb_file::layout::atomic_temp_path(&marker_path);
        let pending_path = reddb_file::layout::rebootstrap_pending_path(&data_path);
        let _ = fs::remove_file(&marker_path);
        let _ = fs::remove_file(&tmp_path);

        let write_and_read = |checkpoint_lsn, timeline| {
            reddb_file::write_rebootstrap_ready_marker(
                &data_path,
                &reddb_file::ReplicaRebootstrapReadyMarker {
                    pending_path: pending_path.clone(),
                    checkpoint_lsn,
                    timeline,
                },
            )
            .expect("write marker");
            reddb_file::read_rebootstrap_ready_marker(&data_path).expect("read marker")
        };

        let ready = write_and_read(7, reddb_file::TimelineId::initial());
        assert_eq!(
            (ready.checkpoint_lsn, ready.pending_path),
            (7, pending_path.clone())
        );

        fs::write(&tmp_path, b"stale tmp").expect("write stale tmp");
        let ready = write_and_read(8, reddb_file::TimelineId(3));
        assert_eq!(
            (ready.checkpoint_lsn, ready.timeline),
            (8, reddb_file::TimelineId(3))
        );

        let _ = fs::remove_file(&marker_path);
        let _ = fs::remove_file(&tmp_path);
    }

    #[test]
    fn bootstrap_lifecycle_fresh_complete_abort_and_no_checkpoint_crash() {
        // 1. Fresh + completed intent leaves no resume point.
        let tmp = TempLog::new("fresh");
        let b = ReplicaBootstrapper::new("replica-1");
        let log = tmp.open();
        assert!(b.scan_for_resume(&log).is_none());
        b.begin(&log, 0, 1000).unwrap().complete(500, 100).unwrap();
        assert!(b.scan_for_resume(&tmp.open()).is_none());

        // 2. Multi-checkpoint completion is terminal.
        let tmp = TempLog::new("success");
        let b = ReplicaBootstrapper::new("replica-Y");
        {
            let log = tmp.open();
            let mut h = b.begin(&log, 0, 500).unwrap();
            h.checkpoint(250, 5).unwrap();
            h.checkpoint(500, 10).unwrap();
            h.complete(1000, 300).unwrap();
        }
        assert!(tmp.open().list_unfinished().is_empty());

        // 3. Drop without complete writes aborted (terminal).
        let tmp = TempLog::new("abort");
        let b = ReplicaBootstrapper::new("replica-X");
        {
            let log = tmp.open();
            let mut h = b.begin(&log, 0, 1000).unwrap();
            h.checkpoint(100, 2).unwrap();
        }
        assert!(tmp.open().list_unfinished().is_empty());

        // 4. Crash before any checkpoint yields no resume point.
        let tmp = TempLog::new("no-progress");
        let b = ReplicaBootstrapper::new("replica-Z");
        std::mem::forget(b.begin(&tmp.open(), 0, 1000).unwrap());
        assert!(b.scan_for_resume(&tmp.open()).is_none());
    }

    #[test]
    fn resume_after_crash_and_multi_replica_isolation() {
        let tmp = TempLog::new("resume");
        let b = ReplicaBootstrapper::new("replica-A");
        {
            let log = tmp.open();
            let mut h = b.begin(&log, 0, 1000).unwrap();
            h.checkpoint(500, 10).unwrap();
            std::mem::forget(h);
        }
        {
            let log2 = tmp.open();
            assert_eq!(
                b.scan_for_resume(&log2).expect("resume").last_applied_lsn,
                500
            );
            let mut h = b.begin(&log2, 500, 1000).unwrap();
            h.checkpoint(1000, 20).unwrap();
            h.complete(1000, 250).unwrap();
        }

        // Multi-replica isolation: each node only sees its own intent.
        let tmp = TempLog::new("multi");
        let log = tmp.open();
        let (b1, b2, b3) = (
            ReplicaBootstrapper::new("replica-1"),
            ReplicaBootstrapper::new("replica-2"),
            ReplicaBootstrapper::new("replica-3"),
        );
        let mut h1 = b1.begin(&log, 0, 1000).unwrap();
        h1.checkpoint(300, 5).unwrap();
        std::mem::forget(h1);
        let mut h2 = b2.begin(&log, 0, 2000).unwrap();
        h2.checkpoint(700, 12).unwrap();
        std::mem::forget(h2);

        let log2 = tmp.open();
        assert_eq!(
            b1.scan_for_resume(&log2).map(|r| r.last_applied_lsn),
            Some(300)
        );
        assert_eq!(
            b2.scan_for_resume(&log2).map(|r| r.last_applied_lsn),
            Some(700)
        );
        assert!(b3.scan_for_resume(&log2).is_none());
    }

    #[test]
    fn resume_snapshot_transfer_scans_and_completes_original_intent() {
        let tmp = TempLog::new("snapshot-resume");
        let b = ReplicaBootstrapper::new("replica-snapshot");
        {
            let log = tmp.open();
            let mut h = b.begin(&log, 10, 1000).unwrap();
            h.checkpoint_snapshot_transfer("snapshot-token-10", 4096, 10, 1)
                .unwrap();
            std::mem::forget(h);
        }
        {
            let log = tmp.open();
            let scan = b.scan_for_resume(&log).expect("scan resume");
            assert_eq!(
                (
                    scan.last_applied_lsn,
                    scan.snapshot_token.as_deref(),
                    scan.snapshot_offset
                ),
                (10, Some("snapshot-token-10"), 4096)
            );
            let (resume, mut handle) = b.resume(&log).expect("resume handle");
            assert_eq!(resume, scan);
            handle
                .checkpoint_snapshot_transfer("snapshot-token-10", 8192, 10, 2)
                .unwrap();
            handle.complete(2, 25).unwrap();
        }
        assert!(tmp.open().list_unfinished().is_empty());
    }
}
