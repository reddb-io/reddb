//! Point-in-Time Recovery (PITR) built on top of logical WAL segments.

use std::path::Path;
use std::sync::Arc;

use super::{
    load_archived_change_records, load_backup_head, load_snapshot_manifest,
    load_wal_segment_manifest,
};
use crate::replication::logical::{ApplyMode, ApplyOutcome, LogicalChangeApplier};
use crate::storage::backend::{BackendError, RemoteBackend};
use crate::storage::RedDB;
use reddb_types::Value;

/// A point to which the database can be restored.
#[derive(Debug, Clone)]
pub struct RestorePoint {
    pub snapshot_id: u64,
    pub snapshot_time: u64,
    pub wal_segment_count: usize,
    pub latest_recoverable_time: u64,
}

/// Result of a PITR operation.
#[derive(Debug, Clone)]
pub struct RecoveryResult {
    pub snapshot_used: u64,
    pub wal_segments_replayed: usize,
    pub records_applied: u64,
    pub recovered_to_lsn: u64,
    pub recovered_to_time: u64,
    /// Why nobody can say that the restored database is complete. `None`: it is.
    pub warning: Option<String>,
}

#[derive(Debug, PartialEq)]
enum Completeness {
    Complete,
    /// The backup doesn't say how far it goes.
    Unknown(String),
    /// A part of the backup is gone.
    Missing(String),
}

#[derive(Debug, Clone)]
pub struct RestorePlan {
    pub timeline_id: String,
    pub snapshot_key: String,
    pub snapshot_id: u64,
    pub snapshot_time: u64,
    pub base_lsn: u64,
    pub target_time: u64,
    pub wal_segments: Vec<String>,
    /// Hex-encoded SHA-256 of the snapshot bytes carried forward
    /// from the manifest. `None` when the manifest predates the
    /// checksum field (legacy backups). Restore-side verification
    /// fails closed when the value is `Some` and the recomputed hash
    /// doesn't match.
    pub snapshot_sha256: Option<String>,
    /// The archived segment that ends where the snapshot begins, if it is
    /// still there. It isn't replayed, but the first of `wal_segments` links to it.
    previous_wal_segment: Option<String>,
    /// Where the last of `wal_segments` ends.
    log_end: u64,
    /// What the newest backup promised, or why that isn't known.
    newest_backup: Result<reddb_file::BackupHead, String>,
}

impl RestorePlan {
    /// Whether the chosen moment is reached, if the log was read up to `reached`
    /// and no change after that moment was found.
    fn completeness(&self, reached: u64) -> Completeness {
        // A snapshot is complete for its own moment, without any log.
        if self.target_time != 0 && self.target_time <= self.snapshot_time {
            return Completeness::Complete;
        }
        let newest = match &self.newest_backup {
            Ok(newest) => newest,
            Err(reason) => return Completeness::Unknown(reason.clone()),
        };
        if newest.timeline_id != self.timeline_id {
            return Completeness::Unknown(format!(
                "the newest backup belongs to timeline '{}', this one to '{}'",
                newest.timeline_id, self.timeline_id
            ));
        }
        // Without a log, the position can begin again with every start of the server.
        let has_log = newest.last_archived_lsn > 0;
        if self.snapshot_time >= newest.snapshot_time || (has_log && reached >= newest.current_lsn)
        {
            return Completeness::Complete;
        }
        // The number can be higher than the position after a restore of the server.
        let archived = newest.last_archived_lsn.min(newest.current_lsn);
        if reached < archived {
            return Completeness::Missing(format!(
                "the log ends at position {reached}, but the backups go up to {archived}"
            ));
        }
        if self.target_time == 0 || self.target_time >= newest.snapshot_time {
            return Completeness::Missing(format!(
                "the newest backup, `{}`, is missing",
                newest.snapshot_key
            ));
        }
        // A single server stores no log at all.
        Completeness::Unknown(format!(
            "the stored log ends at position {reached}, so the result can be older than the \
             chosen time"
        ))
    }
}

/// How far a copy of a single-file database goes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct CopyPosition {
    /// Set once per database file. Another value means another history.
    created_at_unix_ms: u128,
    /// Rises with every checkpoint, also after a restart.
    generation: u64,
    /// Length of the log since that checkpoint.
    log_bytes: u64,
}

impl CopyPosition {
    fn read(path: &Path) -> Option<Self> {
        let copy = reddb_file::EmbeddedRdbArtifact::open(path).ok()?;
        Some(Self {
            created_at_unix_ms: copy.manifest.created_at_unix_ms,
            generation: copy.selected_superblock.generation,
            log_bytes: copy.selected_superblock.wal_live_bytes,
        })
    }

    /// Whether `self` has everything that `other` has, and more. `None`: they
    /// belong to different databases, so their numbers say nothing.
    fn is_after(&self, other: &Self) -> Option<bool> {
        (self.created_at_unix_ms == other.created_at_unix_ms)
            .then_some((self.generation, self.log_bytes) > (other.generation, other.log_bytes))
    }
}

#[derive(Debug, Clone)]
struct SnapshotDescriptor {
    key: String,
    snapshot_id: u64,
    snapshot_time: u64,
    timeline_id: String,
    base_lsn: u64,
    snapshot_sha256: Option<String>,
}

#[derive(Debug, Clone)]
struct WalSegmentDescriptor {
    key: String,
    lsn_start: u64,
    lsn_end: u64,
}

/// Point-in-Time Recovery engine.
pub struct PointInTimeRecovery {
    backend: Arc<dyn RemoteBackend>,
    snapshot_prefix: String,
    wal_prefix: String,
    head_key: String,
    allow_incomplete: bool,
    last_copy_key: Option<String>,
}

impl PointInTimeRecovery {
    pub fn new(
        backend: Arc<dyn RemoteBackend>,
        snapshot_prefix: impl Into<String>,
        wal_prefix: impl Into<String>,
    ) -> Self {
        let snapshot_prefix = snapshot_prefix.into();
        let root = reddb_file::backup_root_from_snapshot_prefix(&snapshot_prefix);
        Self {
            backend,
            head_key: reddb_file::backup_head_key(&root),
            snapshot_prefix,
            wal_prefix: wal_prefix.into(),
            allow_incomplete: false,
            last_copy_key: None,
        }
    }

    /// The file that a server uploads with every checkpoint. If it goes further
    /// than the newest backup and its log, a restore without a time takes it.
    pub(crate) fn with_last_copy(mut self, key: Option<String>) -> Self {
        self.last_copy_key = key;
        self
    }

    /// Where the description of the newest backup is, if not next to the snapshots.
    pub fn with_head_key(mut self, head_key: impl Into<String>) -> Self {
        self.head_key = head_key.into();
        self
    }

    /// Restore what is there, even if a part of the backup is missing.
    pub fn allow_incomplete(mut self, allow: bool) -> Self {
        self.allow_incomplete = allow;
        self
    }

    /// The warning for a restore that ended at `reached`, or an error if a part
    /// of the backup is missing.
    fn check_complete(
        &self,
        plan: &RestorePlan,
        reached: u64,
    ) -> Result<Option<String>, BackendError> {
        match plan.completeness(reached) {
            Completeness::Complete => Ok(None),
            Completeness::Unknown(reason) => Ok(Some(format!(
                "nobody can say whether this restore is complete: {reason}"
            ))),
            Completeness::Missing(reason) if self.allow_incomplete => {
                Ok(Some(format!("this restore is not complete: {reason}")))
            }
            Completeness::Missing(reason) => Err(BackendError::Internal(format!(
                "this restore would not be complete: {reason}. Look for the missing files \
                 first.{} To restore without them, use `red pitr-restore --allow-incomplete`, \
                 `\"allow_incomplete\": true` in `POST /admin/restore`, or \
                 RED_RESTORE_INCOMPLETE=true for a server that restores itself at the start",
                self.other_log_folder(plan)
            ))),
        }
    }

    /// Older versions stored the log away from the backups. Another database can
    /// have written there too, so say where it is, but don't read it unasked.
    fn other_log_folder(&self, plan: &RestorePlan) -> String {
        let folder = self.wal_prefix.trim_end_matches('/');
        match &plan.newest_backup {
            Ok(newest) if newest.wal_prefix.trim_end_matches('/') != folder => {
                format!(" The newest backup has its log in `{}`.", newest.wal_prefix)
            }
            _ => String::new(),
        }
    }

    /// Whether the log goes past the chosen time. Then nothing before it is missing.
    fn has_change_after_target(&self, plan: &RestorePlan) -> Result<bool, BackendError> {
        if plan.target_time == 0 {
            return Ok(false);
        }
        for key in plan.wal_segments.iter().rev() {
            let (records, _) = super::archiver::load_archived_change_records_with_sha256(
                self.backend.as_ref(),
                key,
            )?;
            if records
                .iter()
                .any(|record| record.lsn > plan.base_lsn && record.timestamp > plan.target_time)
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Replaces the downloaded snapshot with the last copy of the server, if that
    /// one goes further. Returns the position in the log that it reaches at least.
    fn take_newer_last_copy(
        &self,
        plan: &RestorePlan,
        dest_path: &Path,
    ) -> Result<Option<u64>, BackendError> {
        let Some(key) = self
            .last_copy_key
            .as_deref()
            .filter(|_| plan.target_time == 0)
        else {
            return Ok(None);
        };
        let copy = reddb_file::ServerlessWriterLeaseTempFile::new("last-copy");
        if !self.backend.download(key, copy.path())? {
            return Ok(None);
        }
        let undecided = |reason: &str| {
            BackendError::Internal(format!(
                "nobody can say whether the newest backup, `{}`, or the last copy of the server, \
                 `{key}`, has the newest rows: {reason}. To start with the last copy, set \
                 RED_AUTO_RESTORE=false. To start with the backup, set \
                 RED_RESTORE_TO_TIMESTAMP=9999999999999. Remove the setting after the start, and \
                 make a new backup",
                plan.snapshot_key
            ))
        };
        let last = CopyPosition::read(copy.path())
            .ok_or_else(|| undecided("the last copy can't be read"))?;
        let backup = CopyPosition::read(dest_path)
            .ok_or_else(|| undecided("the backup isn't a database in a single file"))?;
        let is_after = last
            .is_after(&backup)
            .ok_or_else(|| undecided("they come from different databases"))?;
        if !is_after {
            return Ok(None);
        }
        let mut reached = plan.base_lsn;
        if !plan.wal_segments.is_empty() {
            // The log continues after this backup. The last copy knows how far the
            // log was stored when it was written.
            let db = RedDB::open(copy.path())
                .map_err(|err| undecided(&format!("the last copy can't be opened: {err}")))?;
            let stored = db
                .store()
                .try_get_config("timeline.last_archived_lsn")
                .map_err(|err| undecided(&format!("the last copy can't be read: {err}")))?;
            reached = match stored {
                Some(Value::UnsignedInteger(lsn)) => lsn,
                Some(Value::Integer(lsn)) => u64::try_from(lsn).unwrap_or(0),
                _ => 0,
            };
            if reached < plan.log_end {
                return Ok(None);
            }
            drop(db);
        }
        std::fs::copy(copy.path(), dest_path)
            .and_then(|_| std::fs::OpenOptions::new().write(true).open(dest_path))
            .and_then(|file| file.sync_all())
            .map_err(|err| {
                BackendError::Transport(format!("copy of the last state failed: {err}"))
            })?;
        tracing::info!(
            target: "reddb::backup::restore",
            backup = %plan.snapshot_key,
            last_copy = %key,
            "the last copy of the server is newer than its newest backup"
        );
        Ok(Some(reached))
    }

    pub fn plan_restore(&self, target_time: u64) -> Result<RestorePlan, BackendError> {
        // Before the files are listed: a backup can end in between.
        let newest_backup = match load_backup_head(self.backend.as_ref(), &self.head_key) {
            Ok(Some(newest)) => Ok(newest),
            Ok(None) => Err(format!("`{}` is not there", self.head_key)),
            Err(err) => Err(err.to_string()),
        };
        let snapshots = self.list_snapshots()?;
        let selected = snapshots
            .iter()
            .filter(|snapshot| snapshot.snapshot_time <= target_time || target_time == 0)
            .max_by_key(|snapshot| snapshot.snapshot_time)
            .ok_or_else(|| {
                BackendError::NotFound(format!(
                    "no snapshot available at or before target timestamp {target_time}"
                ))
            })?;

        let (covered, needed): (Vec<_>, Vec<_>) = self
            .list_wal_segments()?
            .into_iter()
            .partition(|segment| segment.lsn_end <= selected.base_lsn);
        let previous_wal_segment = covered
            .into_iter()
            .max_by_key(|segment| segment.lsn_end)
            .map(|segment| segment.key);
        let log_end = needed
            .iter()
            .map(|segment| segment.lsn_end)
            .max()
            .unwrap_or(selected.base_lsn);
        let wal_segments = needed.into_iter().map(|segment| segment.key).collect();

        Ok(RestorePlan {
            timeline_id: selected.timeline_id.clone(),
            snapshot_key: selected.key.clone(),
            snapshot_id: selected.snapshot_id,
            snapshot_time: selected.snapshot_time,
            base_lsn: selected.base_lsn,
            target_time,
            wal_segments,
            previous_wal_segment,
            log_end,
            newest_backup,
            snapshot_sha256: selected.snapshot_sha256.clone(),
        })
    }

    pub fn restore_to(
        &self,
        target_time: u64,
        dest_path: &Path,
    ) -> Result<RecoveryResult, BackendError> {
        let plan = self.plan_restore(target_time)?;
        self.execute_restore(&plan, dest_path)
    }

    pub fn execute_restore(
        &self,
        plan: &RestorePlan,
        dest_path: &Path,
    ) -> Result<RecoveryResult, BackendError> {
        // Before the download, which can replace the database of the server.
        if let Err(missing) = self.check_complete(plan, plan.log_end) {
            if !self.has_change_after_target(plan)? {
                return Err(missing);
            }
        }
        if let Some(parent) = dest_path.parent() {
            std::fs::create_dir_all(parent).map_err(|err| {
                BackendError::Transport(format!(
                    "create restore destination directory failed: {err}"
                ))
            })?;
        }

        let downloaded = self.backend.download(&plan.snapshot_key, dest_path)?;
        if !downloaded {
            return Err(BackendError::NotFound(format!(
                "snapshot '{}' disappeared during restore",
                plan.snapshot_key
            )));
        }

        // Snapshot integrity check (PLAN.md Phase 4 — restore validation).
        //
        // When the manifest carries a `snapshot_sha256`, recompute it
        // against the downloaded file and refuse to open the database
        // if they disagree. The downloaded file is left in place for
        // operator forensics — they can re-run with `--ignore-checksum`
        // (not yet implemented) once the corruption source is known.
        //
        // When the manifest predates the checksum field (`None`),
        // proceed with a warning. Old backups stay restorable; new
        // backups get fail-closed protection.
        match &plan.snapshot_sha256 {
            Some(expected) => {
                let computed = reddb_file::SnapshotManifest::compute_snapshot_sha256(dest_path)
                    .map_err(|err| {
                        BackendError::Internal(format!(
                            "snapshot integrity hash failed for '{}': {err}",
                            plan.snapshot_key
                        ))
                    })?;
                if !computed.eq_ignore_ascii_case(expected) {
                    return Err(BackendError::Internal(format!(
                        "snapshot integrity check failed for '{}': manifest sha256 {} != computed sha256 {}; \
                         downloaded file kept at {} for forensics",
                        plan.snapshot_key,
                        expected,
                        computed,
                        dest_path.display(),
                    )));
                }
            }
            None => {
                tracing::warn!(
                    target: "reddb::backup::restore",
                    snapshot_key = %plan.snapshot_key,
                    "manifest predates snapshot_sha256 field; restore proceeding without integrity check"
                );
            }
        }

        if let Some(recovered_to_lsn) = self.take_newer_last_copy(plan, dest_path)? {
            return Ok(RecoveryResult {
                snapshot_used: plan.snapshot_id,
                wal_segments_replayed: 0,
                records_applied: 0,
                recovered_to_lsn,
                recovered_to_time: plan.snapshot_time,
                warning: None,
            });
        }

        let db = RedDB::open(dest_path).map_err(|err| {
            BackendError::Internal(format!("open restore database failed: {err}"))
        })?;

        let mut wal_segments_replayed = 0usize;
        let mut records_applied = 0u64;
        let mut recovered_to_lsn = plan.base_lsn;
        let mut read_to_lsn = plan.base_lsn;
        let mut recovered_to_time = plan.snapshot_time;

        // PLAN.md Phase 11.5 — stateful applier so restore enforces the
        // same LSN monotonicity guarantees a replica fetcher does.
        // Starting LSN is the snapshot's base_lsn; first applied record
        // must be `base_lsn + 1` (or any positive LSN if base_lsn == 0).
        let applier = LogicalChangeApplier::new(plan.base_lsn);

        // PLAN.md Phase 11.3 — track the previous segment's sha256 so
        // every iteration can verify `segment[i].prev_hash == segment[i-1].sha256`.
        // The first segment is allowed `prev_hash = None`; subsequent
        // segments must link explicitly. A break aborts restore.
        let mut prev_segment_sha: Option<String> = None;
        let mut reached_target = false;

        for (segment_idx, segment_key) in plan.wal_segments.iter().enumerate() {
            // PLAN.md Phase 2.4 — verify segment integrity via the
            // sidecar manifest's sha256 before applying its records.
            // Fail-closed parity with snapshot verification: a present-
            // but-wrong digest aborts restore so we don't ingest a
            // tampered tail; an absent manifest (legacy archive) logs
            // a warning and proceeds.
            let manifest = super::load_wal_segment_manifest(self.backend.as_ref(), segment_key)?;
            let (records, computed_sha) =
                super::archiver::load_archived_change_records_with_sha256(
                    self.backend.as_ref(),
                    segment_key,
                )?;
            match manifest.as_ref().and_then(|m| m.sha256.as_deref()) {
                Some(expected) => match computed_sha.as_deref() {
                    Some(actual) if actual.eq_ignore_ascii_case(expected) => {}
                    Some(actual) => {
                        return Err(BackendError::Internal(format!(
                            "wal segment integrity check failed for '{segment_key}': \
                             manifest sha256 {expected} != computed sha256 {actual}",
                        )));
                    }
                    None => {
                        return Err(BackendError::Internal(format!(
                            "wal segment integrity check failed for '{segment_key}': \
                             expected sha256 {expected} but segment was empty / unreadable",
                        )));
                    }
                },
                None => {
                    tracing::warn!(
                        target: "reddb::backup::restore",
                        segment_key = %segment_key,
                        "wal segment manifest absent or sha256-less; restore proceeding without integrity check"
                    );
                }
            }

            // PLAN.md Phase 11.3 — hash chain validation. The first
            // segment in the restore plan may have `prev_hash = None`
            // (fresh timeline). Every subsequent segment must point to
            // the prior segment's sha256. A break detects:
            //   * a segment removed from the middle (next segment's
            //     prev_hash refers to the missing one)
            //   * a tampered/replaced segment (prev_hash mismatches)
            //   * reordering (prev_hash refers to a non-adjacent peer)
            // Legacy segments (no manifest at all) skip the chain check
            // with a warning, same as the sha256 case.
            if let Some(m) = manifest.as_ref() {
                // Every backup archives the log up to its own snapshot, so the
                // first segment after a snapshot links to one that the snapshot
                // already covers.
                if segment_idx == 0 && m.prev_hash.is_some() {
                    if let Some(key) = &plan.previous_wal_segment {
                        prev_segment_sha = load_wal_segment_manifest(self.backend.as_ref(), key)?
                            .and_then(|previous| previous.sha256);
                    }
                }
                match (&m.prev_hash, &prev_segment_sha) {
                    (Some(declared), Some(actual)) => {
                        if !declared.eq_ignore_ascii_case(actual) {
                            return Err(BackendError::Internal(format!(
                                "wal segment hash chain broken at '{segment_key}' (index {segment_idx}): \
                                 declared prev_hash {declared} != prior segment sha256 {actual}; \
                                 a segment was removed, reordered, or replaced",
                            )));
                        }
                    }
                    (Some(declared), None) => {
                        return Err(BackendError::Internal(format!(
                            "wal segment hash chain broken at '{segment_key}' (index {segment_idx}): \
                             segment declares prev_hash {declared} but no prior segment was loaded; \
                             the first segment of the chain is missing",
                        )));
                    }
                    (None, Some(actual)) => {
                        return Err(BackendError::Internal(format!(
                            "wal segment hash chain broken at '{segment_key}' (index {segment_idx}): \
                             segment claims to be the first in its timeline but a prior segment \
                             (sha256 {actual}) was already replayed; reorder or merge of two timelines",
                        )));
                    }
                    (None, None) => {
                        // First segment of a fresh timeline — accepted.
                    }
                }
                // Advance the chain head only when this segment carries
                // a sha256. Without one we can't link the chain forward;
                // keep the previous head so a later segment can still
                // bridge over the gap (legacy archives mid-chain).
                if let Some(sha) = m.sha256.clone() {
                    prev_segment_sha = Some(sha);
                }
            } else {
                // No manifest at all — already warned above. Reset
                // chain tracking conservatively: the next segment
                // can't reasonably claim a prev_hash if we don't know
                // this one's sha256.
                prev_segment_sha = None;
            }

            let mut segment_applied = false;
            for record in records {
                if record.lsn <= plan.base_lsn {
                    continue;
                }
                // Stop here instead of skipping it: a later change can have an
                // earlier time, and can't be applied without this one.
                if plan.target_time != 0 && record.timestamp > plan.target_time {
                    reached_target = true;
                    break;
                }
                read_to_lsn = read_to_lsn.max(record.lsn);
                match applier.apply(&db, &record, ApplyMode::Restore) {
                    Ok(ApplyOutcome::Applied) => {
                        recovered_to_lsn = recovered_to_lsn.max(record.lsn);
                        recovered_to_time = recovered_to_time.max(record.timestamp);
                        records_applied += 1;
                        segment_applied = true;
                    }
                    Ok(ApplyOutcome::Idempotent) | Ok(ApplyOutcome::Skipped) => {}
                    Err(err) => {
                        return Err(BackendError::Internal(format!(
                            "restore apply failed at lsn {} in segment '{}': {}",
                            record.lsn, segment_key, err
                        )));
                    }
                }
            }
            if segment_applied {
                wal_segments_replayed += 1;
            }
            if reached_target {
                break;
            }
        }

        if records_applied > 0 {
            crate::runtime::note_restore(&db.store()).map_err(|err| {
                BackendError::Internal(format!("mark the restored database failed: {err}"))
            })?;
        }
        db.flush().map_err(|err| {
            BackendError::Internal(format!("flush restored database failed: {err}"))
        })?;
        // A later change proves that every change before it was there.
        let warning = if reached_target {
            None
        } else {
            self.check_complete(plan, read_to_lsn)?
        };

        Ok(RecoveryResult {
            snapshot_used: plan.snapshot_id,
            wal_segments_replayed,
            records_applied,
            recovered_to_lsn,
            recovered_to_time,
            warning,
        })
    }

    pub fn list_restore_points(&self) -> Result<Vec<RestorePoint>, BackendError> {
        let snapshots = self.list_snapshots()?;
        let wal_segments = self.list_wal_segments()?;
        let mut out = Vec::new();

        for snapshot in snapshots {
            let wal_segment_count = wal_segments
                .iter()
                .filter(|segment| segment.lsn_end > snapshot.base_lsn)
                .count();
            out.push(RestorePoint {
                snapshot_id: snapshot.snapshot_id,
                snapshot_time: snapshot.snapshot_time,
                wal_segment_count,
                latest_recoverable_time: snapshot.snapshot_time,
            });
        }

        out.sort_by_key(|point| point.snapshot_time);
        Ok(out)
    }

    fn list_snapshots(&self) -> Result<Vec<SnapshotDescriptor>, BackendError> {
        let snapshots = self.backend.list(&self.snapshot_prefix)?;
        let mut out = Vec::new();
        for key in snapshots {
            let Some((snapshot_id, snapshot_time)) = reddb_file::parse_archived_snapshot_key(&key)
            else {
                continue;
            };
            let manifest = load_snapshot_manifest(self.backend.as_ref(), &key)?;
            let (snapshot_id, snapshot_time, timeline_id, base_lsn, snapshot_sha256) =
                if let Some(manifest) = manifest {
                    (
                        manifest.snapshot_id,
                        manifest.snapshot_time,
                        manifest.timeline_id,
                        manifest.base_lsn,
                        manifest.snapshot_sha256,
                    )
                } else {
                    let (timeline_id, base_lsn) = self
                        .load_current_head()
                        .filter(|head| head.snapshot_id == snapshot_id)
                        .map(|head| (head.timeline_id, head.current_lsn))
                        .unwrap_or_else(|| ("main".to_string(), 0));
                    (snapshot_id, snapshot_time, timeline_id, base_lsn, None)
                };

            out.push(SnapshotDescriptor {
                key,
                snapshot_id,
                snapshot_time,
                timeline_id,
                base_lsn,
                snapshot_sha256,
            });
        }
        out.sort_by_key(|snapshot| snapshot.snapshot_time);
        Ok(out)
    }

    fn list_wal_segments(&self) -> Result<Vec<WalSegmentDescriptor>, BackendError> {
        let keys = self.backend.list(&self.wal_prefix)?;
        let mut out = Vec::new();
        for key in keys {
            let Some((lsn_start, lsn_end)) = reddb_file::parse_archived_wal_segment_key(&key)
            else {
                continue;
            };
            out.push(WalSegmentDescriptor {
                key,
                lsn_start,
                lsn_end,
            });
        }
        out.sort_by_key(|segment| segment.lsn_start);
        Ok(out)
    }

    fn load_current_head(&self) -> Option<reddb_file::BackupHead> {
        load_backup_head(self.backend.as_ref(), &self.head_key)
            .ok()
            .flatten()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::backend::LocalBackend;
    use crate::storage::wal::publish_snapshot_manifest;

    #[test]
    fn restore_to_downloads_latest_snapshot_before_target() {
        let temp_dir =
            std::env::temp_dir().join(format!("reddb_pitr_restore_{}_{}", std::process::id(), 1));
        let snapshot_dir = reddb_file::backup_snapshot_dir(&temp_dir);
        let restore_path = temp_dir.join("restore").join("data.rdb");
        let _ = std::fs::remove_dir_all(&temp_dir);
        std::fs::create_dir_all(&snapshot_dir).unwrap();

        let snapshot1 = std::path::PathBuf::from(reddb_file::archived_snapshot_key(
            &reddb_file::backup_snapshot_dir_prefix(&temp_dir),
            1,
            100,
        ));
        let snapshot2 = std::path::PathBuf::from(reddb_file::archived_snapshot_key(
            &reddb_file::backup_snapshot_dir_prefix(&temp_dir),
            2,
            200,
        ));
        RedDB::open(&snapshot1).unwrap().flush().unwrap();
        RedDB::open(&snapshot2).unwrap().flush().unwrap();
        publish_snapshot_manifest(
            &LocalBackend,
            &reddb_file::SnapshotManifest {
                timeline_id: "main".to_string(),
                snapshot_key: snapshot1.to_string_lossy().to_string(),
                snapshot_id: 1,
                snapshot_time: 100,
                base_lsn: 0,
                schema_version: crate::api::REDDB_FORMAT_VERSION,
                format_version: crate::api::REDDB_FORMAT_VERSION,
                snapshot_sha256: None,
            },
        )
        .unwrap();
        publish_snapshot_manifest(
            &LocalBackend,
            &reddb_file::SnapshotManifest {
                timeline_id: "main".to_string(),
                snapshot_key: snapshot2.to_string_lossy().to_string(),
                snapshot_id: 2,
                snapshot_time: 200,
                base_lsn: 0,
                schema_version: crate::api::REDDB_FORMAT_VERSION,
                format_version: crate::api::REDDB_FORMAT_VERSION,
                snapshot_sha256: None,
            },
        )
        .unwrap();

        let recovery = PointInTimeRecovery::new(
            Arc::new(LocalBackend),
            snapshot_dir.to_string_lossy().to_string(),
            reddb_file::backup_wal_dir(&temp_dir)
                .to_string_lossy()
                .to_string(),
        );

        let result = recovery.restore_to(150, &restore_path).unwrap();
        assert_eq!(result.snapshot_used, 1);
        assert_eq!(result.recovered_to_time, 100);
        assert!(restore_path.exists());

        let _ = std::fs::remove_dir_all(&temp_dir);
    }

    /// Helper: build a snapshot+wal layout, archive `n` segments
    /// linked by sha256 prev_hash, then run the restore loop and
    /// return its result. Lets the chain tests share boilerplate.
    fn run_chain_restore(
        tag: &str,
        base_lsn: u64,
        target_time: u64,
        mutate: impl FnOnce(&LocalBackend, &[reddb_file::WalSegmentMeta]),
    ) -> Result<RecoveryResult, BackendError> {
        use crate::replication::cdc::{change_record_from_entity, ChangeRecord};
        use crate::storage::{EntityData, EntityId, EntityKind, RowData, UnifiedEntity};
        use reddb_types::Value;
        let temp_dir = std::env::temp_dir().join(format!(
            "reddb_chain_{}_{}_{}",
            tag,
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::remove_dir_all(&temp_dir);
        let snapshot_dir = reddb_file::backup_snapshot_dir(&temp_dir);
        let wal_dir = reddb_file::backup_wal_dir(&temp_dir);
        let restore_path = temp_dir.join("restore").join("data.rdb");
        std::fs::create_dir_all(&snapshot_dir).unwrap();
        std::fs::create_dir_all(&wal_dir).unwrap();

        let snapshot_path = std::path::PathBuf::from(reddb_file::archived_snapshot_key(
            &reddb_file::backup_snapshot_dir_prefix(&temp_dir),
            1,
            100,
        ));
        RedDB::open(&snapshot_path).unwrap().flush().unwrap();
        publish_snapshot_manifest(
            &LocalBackend,
            &reddb_file::SnapshotManifest {
                timeline_id: "main".to_string(),
                snapshot_key: snapshot_path.to_string_lossy().to_string(),
                snapshot_id: 1,
                snapshot_time: 100,
                base_lsn,
                schema_version: crate::api::REDDB_FORMAT_VERSION,
                format_version: crate::api::REDDB_FORMAT_VERSION,
                snapshot_sha256: None,
            },
        )
        .unwrap();

        let wal_prefix = reddb_file::backup_wal_dir_prefix(&temp_dir);
        let mk = |lsn: u64| {
            // The second change has a later time than the third.
            let timestamp = [101, 103, 102][lsn as usize - 1];
            let mut entity = UnifiedEntity::new(
                EntityId::new(lsn),
                EntityKind::TableRow {
                    table: Arc::from("users"),
                    row_id: lsn,
                },
                EntityData::Row(RowData::with_names(
                    vec![
                        Value::UnsignedInteger(lsn),
                        Value::Text(format!("payload-{lsn}").into()),
                    ],
                    vec!["id".to_string(), "payload".to_string()],
                )),
            );
            entity.created_at = timestamp;
            entity.updated_at = timestamp;
            entity.sequence_id = lsn;
            change_record_from_entity(
                lsn,
                timestamp,
                crate::replication::cdc::ChangeOperation::Insert,
                "users",
                "row",
                &entity,
                crate::api::REDDB_FORMAT_VERSION,
                None,
            )
        };

        let mut metas = Vec::new();
        let mut prev: Option<String> = None;
        for lsn in [1u64, 2, 3] {
            let r = mk(lsn);
            let m = crate::storage::wal::archive_change_records(
                &LocalBackend,
                &wal_prefix,
                &[(r.lsn, r.encode())],
                prev.clone(),
            )
            .unwrap()
            .expect("archived");
            prev = m.sha256.clone();
            metas.push(m);
        }

        mutate(&LocalBackend, &metas);

        let recovery = PointInTimeRecovery::new(
            Arc::new(LocalBackend),
            snapshot_dir.to_string_lossy().to_string(),
            wal_prefix,
        );
        let result = recovery.restore_to(target_time, &restore_path);
        let _ = std::fs::remove_dir_all(&temp_dir);
        result
    }

    #[test]
    fn copies_of_different_databases_are_not_compared() {
        let copy = |created_at_unix_ms, generation, log_bytes| CopyPosition {
            created_at_unix_ms,
            generation,
            log_bytes,
        };
        assert_eq!(copy(1, 5, 0).is_after(&copy(1, 4, 9)), Some(true));
        assert_eq!(copy(1, 4, 9).is_after(&copy(1, 4, 8)), Some(true));
        assert_eq!(copy(1, 4, 9).is_after(&copy(1, 4, 9)), Some(false));
        assert_eq!(copy(1, 4, 9).is_after(&copy(1, 5, 0)), Some(false));
        assert_eq!(copy(1, 9, 0).is_after(&copy(2, 4, 0)), None);
    }

    #[test]
    fn a_restore_knows_whether_it_is_complete() {
        // The second of three backups at 100, 200 and 300 is restored.
        let check = |target_time, reached, archived, current_lsn| {
            RestorePlan {
                timeline_id: "main".into(),
                snapshot_key: reddb_file::archived_snapshot_key("", 2, 200),
                snapshot_id: 2,
                snapshot_time: 200,
                base_lsn: 20,
                target_time,
                wal_segments: Vec::new(),
                snapshot_sha256: None,
                previous_wal_segment: None,
                log_end: reached,
                newest_backup: Ok(reddb_file::BackupHead {
                    timeline_id: "main".into(),
                    snapshot_key: reddb_file::archived_snapshot_key("", 3, 300),
                    snapshot_id: 3,
                    snapshot_time: 300,
                    current_lsn,
                    last_archived_lsn: archived,
                    wal_prefix: "wal/".into(),
                }),
            }
            .completeness(reached)
        };
        use Completeness::{Complete, Missing, Unknown};
        for target_time in [0, 250, 300, 400] {
            assert_eq!(check(target_time, 30, 30, 30), Complete);
            assert!(matches!(check(target_time, 20, 30, 30), Missing(_)));
        }
        // The log ends before the newest backup.
        assert!(matches!(check(0, 25, 25, 30), Missing(_)));
        assert!(matches!(check(250, 25, 25, 30), Unknown(_)));
        // The moment of the backup itself needs no log.
        assert_eq!(check(200, 20, 30, 30), Complete);
        // A single server stores no log.
        assert!(matches!(check(0, 20, 0, 30), Missing(_)));
        assert!(matches!(check(400, 20, 0, 30), Missing(_)));
        assert!(matches!(check(250, 20, 0, 30), Unknown(_)));
        // It was started again before the third backup.
        assert!(matches!(check(0, 20, 0, 5), Missing(_)));
        // The positions began again after a restore of the server.
        assert_eq!(check(0, 30, 90, 30), Complete);
    }

    #[test]
    fn restore_succeeds_with_intact_chain() {
        let result = run_chain_restore("intact", 0, 0, |_, _| {});
        let r = result.expect("intact chain restore must succeed");
        assert_eq!(r.wal_segments_replayed, 3);
    }

    /// Every backup archives the log up to its own snapshot.
    #[test]
    fn restore_continues_from_a_snapshot_in_the_middle_of_the_chain() {
        let r = run_chain_restore("middle", 2, 0, |_, _| {}).expect("restore");
        assert_eq!((r.wal_segments_replayed, r.recovered_to_lsn), (1, 3));
    }

    #[test]
    fn restore_refuses_a_segment_that_does_not_follow_the_snapshot() {
        for missing in [false, true] {
            let result = run_chain_restore("notnext", 2, 0, |backend, metas| {
                let mut last =
                    crate::storage::wal::load_wal_segment_manifest(backend, &metas[2].key)
                        .unwrap()
                        .unwrap();
                last.prev_hash = Some("00".repeat(32));
                crate::storage::wal::publish_wal_segment_manifest(backend, &last).unwrap();
                if missing {
                    backend.delete(&metas[1].key).unwrap();
                }
            });
            let message = result.expect_err("another chain").to_string();
            assert!(message.contains("chain"), "{message}");
        }
    }

    /// The second of three segments is gone. It is in the middle of the chain,
    /// or the first one that the snapshot needs.
    #[test]
    fn restore_refuses_a_missing_segment() {
        for base_lsn in [0, 1] {
            let result = run_chain_restore("missing", base_lsn, 0, |backend, metas| {
                let manifest = reddb_file::wal_segment_manifest_key(&metas[1].key);
                backend.delete(&metas[1].key).expect("delete segment");
                backend.delete(&manifest).expect("delete manifest");
            });
            let message = result.expect_err("a missing segment").to_string();
            assert!(message.contains("chain"), "{message}");
        }
    }

    #[test]
    fn restore_stops_at_the_first_change_after_the_target() {
        let r = run_chain_restore("target", 0, 102, |_, _| {}).expect("restore");
        assert_eq!((r.records_applied, r.recovered_to_lsn), (1, 1));
    }

    #[test]
    fn restore_fails_closed_on_chain_break() {
        // Corrupt segment 2's sidecar manifest by overwriting the
        // declared prev_hash with a value that doesn't match segment 1.
        let result = run_chain_restore("chainbreak", 0, 0, |backend, metas| {
            let mut bad = crate::storage::wal::load_wal_segment_manifest(backend, &metas[1].key)
                .unwrap()
                .unwrap();
            bad.prev_hash = Some("00".repeat(32));
            crate::storage::wal::publish_wal_segment_manifest(backend, &bad).unwrap();
        });
        let err = result.expect_err("chain break must fail closed");
        let msg = err.to_string();
        assert!(
            msg.contains("chain"),
            "error must mention chain; got: {msg}"
        );
    }

    #[test]
    fn restore_fails_closed_on_sha256_corruption() {
        // Tamper segment 2's sidecar sha256 so the integrity check
        // (Phase 2.4) fires before the chain check (Phase 11.3).
        let result = run_chain_restore("shacorrupt", 0, 0, |backend, metas| {
            let mut bad = crate::storage::wal::load_wal_segment_manifest(backend, &metas[1].key)
                .unwrap()
                .unwrap();
            bad.sha256 = Some("ff".repeat(32));
            crate::storage::wal::publish_wal_segment_manifest(backend, &bad).unwrap();
        });
        let err = result.expect_err("sha mismatch must fail closed");
        let msg = err.to_string();
        assert!(
            msg.contains("integrity") || msg.contains("sha256"),
            "error must mention integrity/sha256; got: {msg}"
        );
    }
}
