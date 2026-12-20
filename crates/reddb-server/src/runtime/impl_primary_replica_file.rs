use super::*;
use reddb_types::encoding::hex;

const DEFAULT_REPLICA_RELAY_MAX_SEGMENTS: usize = 64;
// Keep the WAL-backed coalesced relay tail small enough to avoid O(N^2) rewrite
// write amplification inside the WAL while still collapsing small bursts into a
// single sealed relay segment file on disk. Stored as raw `Value::Blob` with
// automatic C3 TOAST zstd compression (zero hex bloat).
const COALESCED_RELAY_MAX_RECORDS: usize = 64;
const COALESCED_RELAY_MAX_BYTES: usize = 64 * 1024;
const REPLICA_STAGE_WAL_MAGIC: &[u8; 4] = b"RRW1";
const REPLICA_STAGE_WAL_HEADER_LEN: usize = 28;
const REPLICA_STAGE_WAL_TRUNCATE_THRESHOLD_BYTES: u64 = 16 * 1024 * 1024;

/// Sequential append-only staging WAL written by Stage 1 (`walreceiver`) of
/// the PG-style WAL-first replica loop (`M-07` Part 5).
///
/// Each received `StreamWalBidi` batch is persisted in ONE sequential
/// `write_all` + `sync_data()` (~250–400 B/row, zero `vault_publication_lock`,
/// zero B-tree/index work, zero O(N^2) relay re-encoding) so the replica can
/// immediately emit its inline binary `WalStreamBidiAck { durable_lsn }` while
/// Stage 2 (`startup` applier) decodes, applies, and advances `applied_lsn` /
/// `LsnWaitRegistry` in parallel.
///
/// Crash & promotion safety: `validate_replica_relay_history` (called on boot
/// recovery and failover promotion) replays any valid `lsn > last_applied_lsn`
/// frames from this file before opening reads or promoting the replica.
pub(super) struct ReplicaStageWal {
    file: std::fs::File,
    scratch: Vec<u8>,
    written_bytes: u64,
    max_staged_lsn: u64,
}

impl ReplicaStageWal {
    pub(super) fn open(path: &std::path::Path, initial_lsn: u64) -> std::io::Result<Self> {
        use std::io::Seek;

        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        // Use `read + write` with explicit seek-to-end instead of `append(true)`
        // so `set_len(0)` truncation succeeds on both Windows and Unix.
        let mut file = std::fs::OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .open(path)?;
        let written_bytes = file.seek(std::io::SeekFrom::End(0))?;
        Ok(Self {
            file,
            scratch: Vec::with_capacity(16 * 1024),
            written_bytes,
            max_staged_lsn: initial_lsn,
        })
    }

    pub(super) fn append_batch_and_sync(
        &mut self,
        records: &[(u64, u64, &[u8])],
    ) -> std::io::Result<u64> {
        use std::io::Write;

        if records.is_empty() {
            return Ok(self.max_staged_lsn);
        }
        self.scratch.clear();
        let est_bytes: usize = records
            .iter()
            .map(|(_, _, payload)| REPLICA_STAGE_WAL_HEADER_LEN + payload.len())
            .sum();
        self.scratch.reserve(est_bytes);
        let mut batch_max = self.max_staged_lsn;
        for &(lsn, term, payload) in records {
            let len = u32::try_from(payload.len()).map_err(|_| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "replica stage WAL record exceeds u32 length",
                )
            })?;
            let mut hasher = crc32fast::Hasher::new();
            let lsn_bytes = lsn.to_le_bytes();
            let term_bytes = term.to_le_bytes();
            let len_bytes = len.to_le_bytes();
            hasher.update(&lsn_bytes);
            hasher.update(&term_bytes);
            hasher.update(&len_bytes);
            hasher.update(payload);
            let crc = hasher.finalize();

            self.scratch.extend_from_slice(REPLICA_STAGE_WAL_MAGIC);
            self.scratch.extend_from_slice(&lsn_bytes);
            self.scratch.extend_from_slice(&term_bytes);
            self.scratch.extend_from_slice(&len_bytes);
            self.scratch.extend_from_slice(&crc.to_le_bytes());
            self.scratch.extend_from_slice(payload);
            batch_max = batch_max.max(lsn);
        }
        self.file.write_all(&self.scratch)?;
        self.file.sync_data()?;
        self.written_bytes = self.written_bytes.saturating_add(self.scratch.len() as u64);
        self.max_staged_lsn = batch_max;
        Ok(batch_max)
    }

    pub(super) fn maybe_truncate_if_caught_up(&mut self, applied_lsn: u64) -> std::io::Result<()> {
        if applied_lsn >= self.max_staged_lsn
            && self.written_bytes >= REPLICA_STAGE_WAL_TRUNCATE_THRESHOLD_BYTES
        {
            self.truncate_all()?;
        }
        Ok(())
    }

    pub(super) fn truncate_all(&mut self) -> std::io::Result<()> {
        use std::io::Seek;

        self.file.set_len(0)?;
        self.file.seek(std::io::SeekFrom::Start(0))?;
        self.file.sync_data()?;
        self.written_bytes = 0;
        Ok(())
    }
}

pub(super) fn read_staged_wal_records_after(
    path: &std::path::Path,
    after_lsn: u64,
) -> std::io::Result<Vec<(u64, Vec<u8>)>> {
    let bytes = match std::fs::read(path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(error),
    };
    let mut out: Vec<(u64, Vec<u8>)> = Vec::new();
    let mut cursor = 0usize;
    let mut highest = after_lsn;
    while cursor + REPLICA_STAGE_WAL_HEADER_LEN <= bytes.len() {
        if &bytes[cursor..cursor + 4] != REPLICA_STAGE_WAL_MAGIC {
            // Stop cleanly on any torn/unflushed tail frame after power loss.
            break;
        }
        let lsn = u64::from_le_bytes(
            bytes[cursor + 4..cursor + 12]
                .try_into()
                .expect("8-byte lsn"),
        );
        let term = u64::from_le_bytes(
            bytes[cursor + 12..cursor + 20]
                .try_into()
                .expect("8-byte term"),
        );
        let len = u32::from_le_bytes(
            bytes[cursor + 20..cursor + 24]
                .try_into()
                .expect("4-byte len"),
        ) as usize;
        let expected_crc = u32::from_le_bytes(
            bytes[cursor + 24..cursor + 28]
                .try_into()
                .expect("4-byte crc"),
        );
        let payload_start = cursor + REPLICA_STAGE_WAL_HEADER_LEN;
        let Some(payload_end) = payload_start.checked_add(len) else {
            break;
        };
        if payload_end > bytes.len() {
            break;
        }
        let payload = &bytes[payload_start..payload_end];
        let mut hasher = crc32fast::Hasher::new();
        hasher.update(&lsn.to_le_bytes());
        hasher.update(&term.to_le_bytes());
        hasher.update(&(len as u32).to_le_bytes());
        hasher.update(payload);
        if hasher.finalize() != expected_crc {
            break;
        }
        if lsn > highest {
            out.push((lsn, payload.to_vec()));
            highest = lsn;
        }
        cursor = payload_end;
    }
    Ok(out)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RelayDeferral {
    /// Segment file was already written and verified synchronously on disk.
    Synced,
    /// Segment is durably stored in the embedded WAL (`replication.relay.pending.<id>`)
    /// and still has room to coalesce subsequent small chunks before sealing a file.
    Buffered,
    /// Segment is durably stored in the embedded WAL and ready for background
    /// file materialization after the replica ACK completes.
    SealReady,
}

fn replica_relay_max_segments() -> usize {
    std::env::var("RED_REPLICA_RELAY_MAX_SEGMENTS")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .map(|v| v.max(1))
        .unwrap_or(DEFAULT_REPLICA_RELAY_MAX_SEGMENTS)
}

fn remove_pruned_relay_segments(paths: &[std::path::PathBuf]) {
    for path in paths {
        match std::fs::remove_file(path) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => {
                tracing::warn!(
                    path = %path.display(),
                    %error,
                    "failed to remove pruned replica relay segment"
                );
            }
        }
    }
}

fn replica_relay_wal_key(replica_id: &str) -> String {
    format!("replication.relay.pending.{}", hex::encode(replica_id))
}

struct PendingReplicaRelay {
    path: std::path::PathBuf,
    bytes: Vec<u8>,
    segment: reddb_file::ReplicaRelayLogSegment,
}

impl PendingReplicaRelay {
    fn materialize(&self) -> RedDBResult<()> {
        match std::fs::read(&self.path) {
            Ok(bytes) if bytes == self.bytes => return Ok(()),
            Ok(_) => {
                return Err(RedDBError::Internal(
                    "replica relay file differs from its WAL-backed segment".into(),
                ));
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        self.segment
            .write_verified_to_path(&self.path)
            .map_err(|err| RedDBError::Internal(err.to_string()))?;
        Ok(())
    }
}

impl RedDBRuntime {
    pub fn replica_relay_manifest_path(&self, replica_id: &str) -> Option<std::path::PathBuf> {
        let plan = self.primary_replica_file_plan()?;
        Some(plan.relay_manifest_path(replica_id))
    }

    pub fn replica_relay_manifest(
        &self,
        replica_id: &str,
    ) -> RedDBResult<Option<reddb_file::ReplicaRelayLogManifest>> {
        let store = self.inner.db.snapshot().store();
        let _publication = store.vault_publication_lock.lock();
        let key = format!("replication.relay.{}", hex::encode(replica_id));
        if let Some(bytes) = crate::replication::metadata::read(&store, &key)
            .map_err(|err| RedDBError::Internal(err.to_string()))?
        {
            return reddb_file::ReplicaRelayLogManifest::decode(&bytes)
                .map(Some)
                .map_err(|err| RedDBError::Internal(err.to_string()));
        }
        let Some(path) = self.replica_relay_manifest_path(replica_id) else {
            return Ok(None);
        };
        match reddb_file::ReplicaRelayLogManifest::read_from_path(path) {
            Ok(manifest) => Ok(Some(manifest)),
            Err(reddb_file::RdbFileError::Io(error))
                if error.kind() == std::io::ErrorKind::NotFound =>
            {
                Ok(None)
            }
            Err(error) => Err(RedDBError::Internal(error.to_string())),
        }
    }

    fn current_replica_relay_manifest(
        &self,
        replica_id: &str,
        timeline: reddb_file::TimelineId,
    ) -> RedDBResult<reddb_file::ReplicaRelayLogManifest> {
        let manifest = match self.replica_relay_manifest(replica_id)? {
            Some(manifest) => manifest,
            None => reddb_file::ReplicaRelayLogManifest::new(replica_id, timeline),
        };
        if manifest.replica_id != replica_id {
            return Err(RedDBError::Internal(format!(
                "relay manifest replica_id {} does not match {}",
                manifest.replica_id, replica_id
            )));
        }
        if manifest.timeline != timeline {
            return Err(RedDBError::Internal(format!(
                "relay manifest timeline {} is not current timeline {}",
                manifest.timeline.0, timeline.0
            )));
        }

        Ok(manifest)
    }

    pub(super) fn replica_stage_wal_path(&self, replica_id: &str) -> Option<std::path::PathBuf> {
        let plan = self.primary_replica_file_plan()?;
        Some(plan.relay_dir(replica_id).join("wal_stage.bin"))
    }

    /// Replay any `durable_lsn`-ACKed records persisted in `wal_stage.bin` past
    /// `replication.last_applied_lsn` into `.rdb` + relay manifest, then truncate
    /// the staging WAL. Guarantees zero data loss across crash recovery and
    /// failover promotion when Stage-1 WAL-first ACKs ran ahead of Stage-2 apply.
    pub(crate) fn recover_replica_stage_wal(&self, replica_id: &str) -> RedDBResult<u64> {
        let _relay = self.inner.replica_relay_materialization.lock();
        let Some(plan) = self.primary_replica_file_plan_result()? else {
            return Ok(self.config_u64("replication.last_applied_lsn", 0));
        };
        let stage_path = plan.relay_dir(replica_id).join("wal_stage.bin");
        let applied_before = self.config_u64("replication.last_applied_lsn", 0);
        let staged = read_staged_wal_records_after(&stage_path, applied_before)
            .map_err(|err| RedDBError::Internal(format!("read replica stage WAL: {err}")))?;
        if staged.is_empty() {
            if stage_path.is_file() {
                if let Ok(mut wal) = ReplicaStageWal::open(&stage_path, applied_before) {
                    let _ = wal.truncate_all();
                }
            }
            return Ok(applied_before);
        }
        let mut replayed_wal = self
            .replica_replay_watermark()?
            .filter(|applied| applied.last_lsn == applied_before);
        let starting_term = replayed_wal
            .map_or(crate::replication::DEFAULT_REPLICATION_TERM, |w| w.term)
            .max(self.current_replication_term());
        let applier =
            crate::replication::logical::LogicalChangeApplier::with_watermark_and_term_store(
                applied_before,
                starting_term,
                self.shared_term_store(),
                self.inner.replica_apply_metrics.clone(),
            );
        let range_authority = self.inner.write_gate.primary_replica_range_authority();
        let mut changes = Vec::with_capacity(staged.len());
        for (_, raw) in &staged {
            let change = crate::replication::cdc::ChangeRecord::decode(raw).map_err(|err| {
                RedDBError::Internal(format!("decode staged replica WAL record: {err}"))
            })?;
            changes.push(change);
        }
        let primary_lsn = changes
            .last()
            .map(|c| c.lsn)
            .unwrap_or(applied_before)
            .max(self.config_u64("replication.last_seen_primary_lsn", 0));
        let oldest_available = self.config_u64("replication.last_seen_oldest_lsn", 0);
        let oldest_opt = (oldest_available > 0).then_some(oldest_available);
        let mut last_lsn = applied_before;
        for change in &changes {
            replayed_wal = Some(super::impl_replica_loop::ReplicaReplayWatermark::including(
                replayed_wal,
                change,
            ));
            last_lsn = last_lsn.max(change.lsn);
        }
        let relay_records: Vec<(u64, &[u8])> = staged
            .iter()
            .map(|(lsn, raw)| (*lsn, raw.as_slice()))
            .collect();
        let all_plain = changes.iter().all(|c| {
            matches!(
                c.operation,
                crate::replication::cdc::ChangeOperation::Insert
                    | crate::replication::cdc::ChangeOperation::Update
                    | crate::replication::cdc::ChangeOperation::Delete
            )
        });
        if all_plain {
            let mut publish_progress =
                |actions: crate::storage::unified::DeferredStoreWalActions| {
                    let cursor = Self::replica_cursor_config(
                        last_lsn,
                        replayed_wal,
                        primary_lsn,
                        oldest_opt,
                    )?;
                    self.record_replica_relay_batch_with_cursor(
                        replica_id,
                        &relay_records,
                        last_lsn,
                        Some(&cursor),
                        actions,
                        true,
                    )
                    .map(|_| ())
                };
            applier
                .apply_replica_batch_with_progress(
                    self.inner.db.snapshot().as_ref(),
                    &changes,
                    range_authority.as_ref(),
                    Some(
                        &mut publish_progress
                            as &mut crate::replication::logical::ReplicaProgressPublisher<'_>,
                    ),
                )
                .map_err(|err| {
                    RedDBError::Internal(format!("replay staged replica WAL batch: {err}"))
                })?;
            for change in &changes {
                self.sync_replicated_aux_state(
                    &change.collection,
                    change.entity_id,
                    &change.entity_kind,
                    change.operation,
                );
            }
        } else {
            for change in &changes {
                applier
                    .apply_fenced_with_progress(
                        self.inner.db.snapshot().as_ref(),
                        change,
                        crate::replication::logical::ApplyMode::Replica,
                        range_authority.as_ref(),
                        None,
                    )
                    .map_err(|err| {
                        RedDBError::Internal(format!("replay staged replica WAL record: {err}"))
                    })?;
                self.sync_replicated_aux_state(
                    &change.collection,
                    change.entity_id,
                    &change.entity_kind,
                    change.operation,
                );
            }
            let cursor =
                Self::replica_cursor_config(last_lsn, replayed_wal, primary_lsn, oldest_opt)?;
            self.record_replica_relay_batch_with_cursor(
                replica_id,
                &relay_records,
                last_lsn,
                Some(&cursor),
                crate::storage::unified::DeferredStoreWalActions::default(),
                false,
            )?;
        }
        self.publish_replica_watermark(replayed_wal.filter(|w| w.last_lsn == last_lsn));
        if let Ok(mut wal) = ReplicaStageWal::open(&stage_path, last_lsn) {
            let _ = wal.truncate_all();
        }
        Ok(last_lsn)
    }

    pub(crate) fn validate_replica_relay_history(&self, replica_id: &str) -> RedDBResult<()> {
        let _relay = self.inner.replica_relay_materialization.lock();
        self.recover_replica_stage_wal(replica_id)?;
        let store = self.inner.db.snapshot().store();
        let _publication = store.vault_publication_lock.lock();
        if let Some(pending) = self.pending_replica_relay(replica_id)? {
            pending.materialize()?;
        }
        let Some(plan) = self.primary_replica_file_plan_result()? else {
            return Ok(());
        };
        self.current_replica_relay_manifest(replica_id, plan.timeline)?
            .validate_segments(plan.relay_dir(replica_id))
            .map_err(|err| {
                RedDBError::Internal(format!(
                    "validate replica {replica_id} relay history: {err}"
                ))
            })
    }

    // The manifest and the restart copy of its segment share a durable commit.
    // Copy them under the publication lock, then write the file outside it.
    pub(super) fn materialize_pending_replica_relay(&self, replica_id: &str) -> RedDBResult<()> {
        let _relay = self.inner.replica_relay_materialization.lock();
        let Some(pending) = self.pending_replica_relay(replica_id)? else {
            return Ok(());
        };
        pending.materialize()
    }

    fn pending_replica_relay(&self, replica_id: &str) -> RedDBResult<Option<PendingReplicaRelay>> {
        let store = self.inner.db.snapshot().store();
        let _publication = store.vault_publication_lock.lock();
        let Some(bytes) =
            crate::replication::metadata::read(&store, &replica_relay_wal_key(replica_id))?
        else {
            return Ok(None);
        };
        let plan = self
            .primary_replica_file_plan_result()?
            .ok_or_else(|| RedDBError::Internal("WAL-backed relay requires a file plan".into()))?;
        let segment = reddb_file::ReplicaRelayLogSegment::decode(&bytes)
            .map_err(|err| RedDBError::Internal(err.to_string()))?;
        let manifest = self.current_replica_relay_manifest(replica_id, plan.timeline)?;
        // A later synchronous batch can retire the last WAL-backed pending segment.
        // Never recreate a retired file or ignore a hole inside retained history.
        if segment.timeline == manifest.timeline
            && !segment.records.is_empty()
            && segment.end_lsn < manifest.applied_lsn
            && manifest
                .segments
                .first()
                .is_some_and(|first| segment.end_lsn < first.start_lsn)
        {
            return Ok(None);
        }
        let path = manifest
            .segments
            .iter()
            .find(|entry| {
                entry.start_lsn == segment.start_lsn
                    && entry.end_lsn == segment.end_lsn
                    && entry.checksum == crc32fast::hash(&bytes)
            })
            .filter(|_| segment.timeline == manifest.timeline && !segment.records.is_empty())
            .ok_or_else(|| {
                RedDBError::Internal("WAL-backed relay does not match its manifest".into())
            })?
            .relative_path
            .clone();
        Ok(Some(PendingReplicaRelay {
            path: plan.relay_dir(replica_id).join(path),
            bytes,
            segment,
        }))
    }

    pub fn primary_replica_file_plan(&self) -> Option<reddb_file::PrimaryReplicaFilePlan> {
        self.primary_replica_file_plan_result().ok().flatten()
    }

    fn primary_replica_root(&self) -> Option<std::path::PathBuf> {
        let db = self.db();
        let data_path = db.options().data_path.as_ref()?;
        Some(crate::replication::primary::PrimaryReplication::primary_replica_root_for(data_path))
    }

    pub fn primary_replica_file_plan_result(
        &self,
    ) -> RedDBResult<Option<reddb_file::PrimaryReplicaFilePlan>> {
        let Some(root) = self.primary_replica_root() else {
            return Ok(None);
        };
        let timeline = self.primary_replica_current_timeline(&root)?;
        Ok(Some(reddb_file::PrimaryReplicaFilePlan::new(
            root, timeline,
        )))
    }

    fn primary_replica_current_timeline(
        &self,
        root: &std::path::Path,
    ) -> RedDBResult<reddb_file::TimelineId> {
        let path = reddb_file::PrimaryReplicaFilePlan::new(root, reddb_file::TimelineId::initial())
            .timeline_history_path();
        crate::replication::metadata::timeline(&self.inner.db.snapshot().store(), &path)
            .map(|history| {
                history
                    .current()
                    .unwrap_or_else(reddb_file::TimelineId::initial)
            })
            .map_err(|err| RedDBError::Internal(err.to_string()))
    }

    pub fn create_primary_replica_basebackup(
        &self,
        chunk_bytes: usize,
    ) -> RedDBResult<Option<reddb_file::PrimaryReplicaBaseBackupManifest>> {
        let Some(plan) = self.primary_replica_file_plan_result()? else {
            return Ok(None);
        };
        if let Some(repl) = self.primary_replication() {
            repl.sync_durable_projections()
                .map_err(|err| RedDBError::Internal(err.to_string()))?;
        }
        let store = self.inner.db.snapshot().store();
        let _publication = store.vault_publication_lock.lock();
        self.flush()?;
        let checkpoint_lsn = self
            .primary_logical_head_lsn()
            .max(self.replication_commit_lsn());
        let backup = reddb_file::BaseBackupPlan::new(plan.timeline, 0, checkpoint_lsn);
        let path = plan.basebackup_path(&backup);
        if self.primary_replication().is_some() && path.try_exists()? {
            // Registering another replica changes local metadata without advancing the
            // logical WAL. Resume from the bytes already published for this frontier.
            let manifest = reddb_file::PrimaryReplicaBaseBackupManifest::read_from_path(&path)
                .map_err(|err| RedDBError::Internal(err.to_string()))?;
            if (
                manifest.timeline,
                manifest.start_lsn,
                manifest.checkpoint_lsn,
            ) != (backup.timeline, backup.start_lsn, backup.checkpoint_lsn)
            {
                return Err(RedDBError::Internal(
                    "basebackup manifest frontier mismatch".into(),
                ));
            }
            manifest
                .verify_snapshot_parts(plan.basebackup_dir())
                .map_err(|err| RedDBError::Internal(err.to_string()))?;
            return Ok(Some(manifest));
        }
        if store.is_paged() && self.primary_replication().is_some() {
            use crate::replication::metadata::{read, write, SOURCE_CODEC};
            let codec = store.format_version().to_le_bytes();
            if read(&store, SOURCE_CODEC)?.as_deref() != Some(codec.as_slice()) {
                write(&store, SOURCE_CODEC, &codec)?;
            }
        }
        let snapshot = store.basebackup_dump_bytes()?;
        let manifest = plan
            .write_basebackup_snapshot_parts(backup, &snapshot, chunk_bytes)
            .map_err(|err| RedDBError::Internal(err.to_string()))?;
        manifest
            .write_to_path(path)
            .map_err(|err| RedDBError::Internal(err.to_string()))?;
        Ok(Some(manifest))
    }

    pub fn materialize_primary_replica_basebackup_snapshot(
        &self,
        manifest: &reddb_file::PrimaryReplicaBaseBackupManifest,
        parts_root: impl AsRef<std::path::Path>,
        destination: impl AsRef<std::path::Path>,
    ) -> RedDBResult<u64> {
        self.materialize_primary_replica_basebackup_snapshot_for_replica(
            manifest,
            parts_root,
            destination,
            None,
            None,
        )
    }

    fn materialize_primary_replica_basebackup_snapshot_for_replica(
        &self,
        manifest: &reddb_file::PrimaryReplicaBaseBackupManifest,
        parts_root: impl AsRef<std::path::Path>,
        destination: impl AsRef<std::path::Path>,
        replica_id: Option<&str>,
        snapshot_token: Option<&str>,
    ) -> RedDBResult<u64> {
        let snapshot = manifest
            .read_snapshot_parts(parts_root)
            .map_err(|err| RedDBError::Internal(err.to_string()))?;
        let loaded = crate::storage::unified::UnifiedStore::load_from_bytes_with_config(
            &snapshot,
            crate::storage::unified::UnifiedStoreConfig::default(),
        )
        .map_err(|err| RedDBError::Internal(format!("validate basebackup snapshot: {err}")))?;
        loaded
            .normalize_red_config_keys()
            .map_err(RedDBError::from)?;
        super::sealed_timeseries::discard_snapshot_archive_addresses(&loaded)?;
        loaded.try_set_config_tree(
            "replication",
            &crate::json!({
                "last_applied_lsn": manifest.checkpoint_lsn,
                "replayed_wal": "",
                "state": "healthy",
                "last_error": "",
            }),
        )?;
        if let Some(replica_id) = replica_id {
            loaded.set_config_tree(
                "replication",
                &crate::json!({
                    "replica_id": replica_id,
                }),
            );
        }
        if let Some(snapshot_token) = snapshot_token {
            loaded.set_config_tree(
                "replication",
                &crate::json!({
                    "rebootstrap_snapshot_token": snapshot_token,
                }),
            );
        }
        let snapshot = loaded.to_binary_dump_bytes()?;
        let destination = destination.as_ref();
        if let Some(parent) = destination.parent() {
            std::fs::create_dir_all(parent)?;
        }
        crate::storage::EmbeddedRdbArtifact::create_with_snapshot(destination, &snapshot)?;
        Ok(manifest.checkpoint_lsn)
    }

    pub fn replica_rebootstrap_staging_root(&self) -> Option<std::path::PathBuf> {
        let db = self.db();
        let data_path = db.options().data_path.as_ref()?;
        Some(reddb_file::layout::rebootstrap_staging_root(data_path))
    }

    pub fn replica_rebootstrap_pending_path(&self) -> Option<std::path::PathBuf> {
        let db = self.db();
        let data_path = db.options().data_path.as_ref()?;
        Some(reddb_file::layout::rebootstrap_pending_path(data_path))
    }

    #[cfg(not(target_family = "wasm"))]
    pub(crate) async fn stage_primary_replica_rebootstrap_from_snapshot(
        &self,
        client: &mut crate::grpc::proto::red_db_client::RedDbClient<tonic::transport::Channel>,
        chunk_bytes: usize,
    ) -> RedDBResult<Option<u64>> {
        let Some(parts_root) = self.replica_rebootstrap_staging_root() else {
            return Ok(None);
        };
        let Some(pending_path) = self.replica_rebootstrap_pending_path() else {
            return Ok(None);
        };
        let data_path = self
            .db()
            .options()
            .data_path
            .clone()
            .ok_or_else(|| RedDBError::Internal("replica data path unavailable".into()))?;
        let intent_log_path = reddb_file::layout::rebootstrap_intent_log_path(&data_path);
        let intent_log = crate::telemetry::admin_intent_log::AdminIntentLog::open(intent_log_path)
            .map_err(|err| RedDBError::Internal(err.to_string()))?;
        let replica_id = self.resolve_replica_id();
        let bootstrapper =
            crate::replication::replica::ReplicaBootstrapper::new(replica_id.clone());
        let source_lsn = self.config_u64("replication.last_applied_lsn", 0);
        let _ = std::fs::remove_file(&pending_path);

        let chunk_bytes = chunk_bytes.max(1);
        let (resume, mut bootstrap_handle) = match bootstrapper.resume(&intent_log) {
            Some((resume, handle)) => (Some(resume), handle),
            None => (
                None,
                bootstrapper
                    .begin(&intent_log, source_lsn, 0)
                    .map_err(|err| RedDBError::Internal(err.to_string()))?,
            ),
        };
        let mut token: Option<String> = resume
            .as_ref()
            .and_then(|resume| resume.snapshot_token.clone());
        let mut manifest: Option<reddb_file::PrimaryReplicaBaseBackupManifest> = None;
        let mut written = std::collections::BTreeSet::new();
        let mut offset = resume
            .as_ref()
            .map(|resume| resume.snapshot_offset)
            .unwrap_or(0);

        let request_auth = crate::replication::request_auth::ReplicaRequestAuth::from_env()
            .map_err(|message| RedDBError::InvalidOperation(message.into()))?;
        loop {
            let mut request = tonic::Request::new(crate::grpc::proto::Empty {});
            request_auth.authorize(&mut request);
            request.metadata_mut().insert(
                "x-reddb-replica-id",
                replica_id
                    .parse()
                    .map_err(|err| RedDBError::Internal(format!("replica id metadata: {err}")))?,
            );
            request.metadata_mut().insert(
                "x-reddb-snapshot-max-bytes",
                chunk_bytes
                    .to_string()
                    .parse()
                    .map_err(|err| RedDBError::Internal(format!("snapshot max bytes: {err}")))?,
            );
            request.metadata_mut().insert(
                "x-reddb-snapshot-offset",
                offset
                    .to_string()
                    .parse()
                    .map_err(|err| RedDBError::Internal(format!("snapshot offset: {err}")))?,
            );
            if let Some(token) = &token {
                request.metadata_mut().insert(
                    "x-reddb-snapshot-token",
                    token.parse().map_err(|err| {
                        RedDBError::Internal(format!("snapshot token metadata: {err}"))
                    })?,
                );
            }

            let response = client
                .replication_snapshot(request)
                .await
                .map_err(|err| RedDBError::Internal(format!("replication snapshot: {err}")))?;
            let payload = reddb_wire::replication::BaseBackupChunk::decode_json(
                response.into_inner().payload.as_bytes(),
            )
            .map_err(|err| RedDBError::Internal(format!("parse replication snapshot: {err}")))?;
            if token.is_none() {
                token = payload.snapshot_token.clone();
            }
            let staged =
                crate::replication::replica::stage_basebackup_snapshot_chunk(&payload, &parts_root)
                    .map_err(|err| RedDBError::Internal(err.to_string()))?
                    .ok_or_else(|| {
                        RedDBError::Internal(
                            "replication snapshot did not include basebackup payload".into(),
                        )
                    })?;
            if let Some(existing) = &manifest {
                if existing != &staged.manifest {
                    return Err(RedDBError::Internal(
                        "replication snapshot basebackup manifest changed while downloading".into(),
                    ));
                }
            } else {
                manifest = Some(staged.manifest.clone());
                written.extend(
                    crate::replication::replica::recover_staged_basebackup_chunks(
                        &staged.manifest,
                        &parts_root,
                    )
                    .map_err(|err| RedDBError::Internal(err.to_string()))?,
                );
            }
            if let Some(ordinal) = staged.chunk_ordinal {
                written.insert(ordinal);
            }
            let current = manifest
                .as_ref()
                .expect("manifest set after staging basebackup chunk");
            if current
                .chunks
                .iter()
                .all(|chunk| written.contains(&chunk.ordinal))
            {
                current
                    .verify_snapshot_parts(&parts_root)
                    .map_err(|err| RedDBError::Internal(err.to_string()))?;
                let snapshot_token = token.as_deref().ok_or_else(|| {
                    RedDBError::Internal(
                        "replication snapshot omitted its installation token".into(),
                    )
                })?;
                let checkpoint_lsn = self
                    .materialize_primary_replica_basebackup_snapshot_for_replica(
                        current,
                        &parts_root,
                        &pending_path,
                        Some(&replica_id),
                        Some(snapshot_token),
                    )?;
                let data_path =
                    self.db().options().data_path.clone().ok_or_else(|| {
                        RedDBError::Internal("replica data path unavailable".into())
                    })?;
                reddb_file::write_rebootstrap_ready_marker(
                    &data_path,
                    &reddb_file::ReplicaRebootstrapReadyMarker {
                        pending_path: pending_path.clone(),
                        checkpoint_lsn,
                        timeline: current.timeline,
                    },
                )
                .map_err(|err| RedDBError::Internal(err.to_string()))?;
                self.inner.db.snapshot().store().set_config_tree(
                    "replication",
                    &crate::json!({
                        "state": "rebootstrap_ready",
                        "rebootstrap_pending_path": pending_path.display().to_string(),
                        "rebootstrap_checkpoint_lsn": checkpoint_lsn,
                        "rebootstrap_timeline": current.timeline.0,
                    }),
                );
                bootstrap_handle
                    .complete(current.chunks.len() as u64, 0)
                    .map_err(|err| RedDBError::Internal(err.to_string()))?;
                return Ok(Some(checkpoint_lsn));
            }
            let next = current
                .chunks
                .iter()
                .find(|chunk| !written.contains(&chunk.ordinal))
                .ok_or_else(|| RedDBError::Internal("basebackup chunk tracking stalled".into()))?;
            offset = next.snapshot_offset;
            if let Some(snapshot_token) = token.as_deref() {
                bootstrap_handle
                    .checkpoint_snapshot_transfer(
                        snapshot_token,
                        offset,
                        source_lsn,
                        written.len() as u64,
                    )
                    .map_err(|err| RedDBError::Internal(err.to_string()))?;
            }
        }
    }

    pub fn primary_replica_slot_catalog(
        &self,
    ) -> RedDBResult<Option<reddb_file::ReplicationSlotCatalog>> {
        if let Some(primary) = self.primary_replication() {
            primary
                .ensure_slot_metadata_durable()
                .map_err(|err| RedDBError::Internal(err.to_string()))?;
            if primary.has_dirty_slots() {
                primary.flush_dirty_slots();
                primary
                    .ensure_slot_metadata_durable()
                    .map_err(|err| RedDBError::Internal(err.to_string()))?;
            }
        }
        let store = self.inner.db.snapshot().store();
        let _publication = store.vault_publication_lock.lock();
        if let Some(primary) = self.primary_replication() {
            primary
                .ensure_slot_metadata_durable()
                .map_err(|err| RedDBError::Internal(err.to_string()))?;
        }
        if let Some(bytes) = crate::replication::metadata::read(
            &self.inner.db.snapshot().store(),
            crate::replication::metadata::SLOTS,
        )
        .map_err(|err| RedDBError::Internal(err.to_string()))?
        {
            return reddb_file::ReplicationSlotCatalog::decode(&bytes)
                .map(Some)
                .map_err(|err| RedDBError::Internal(err.to_string()));
        }
        let Some(plan) = self.primary_replica_file_plan_result()? else {
            return Ok(None);
        };
        match reddb_file::ReplicationSlotCatalog::read_from_path(plan.slots_path()) {
            Ok(catalog) => Ok(Some(catalog)),
            Err(reddb_file::RdbFileError::Io(err))
                if err.kind() == std::io::ErrorKind::NotFound =>
            {
                Ok(None)
            }
            Err(err) => Err(RedDBError::Internal(err.to_string())),
        }
    }

    fn primary_replica_fork_lsns(&self) -> RedDBResult<Vec<u64>> {
        let db = self.db();
        let Some(data_path) = db.options().data_path.as_ref() else {
            return Ok(Vec::new());
        };
        db.store()
            .operational_manifest_for_path(data_path)
            .list_forks()
            .map(|forks| forks.into_iter().map(|fork| fork.fork_lsn).collect())
            .map_err(|err| RedDBError::Internal(err.to_string()))
    }

    pub fn primary_replica_wal_retention_plan(
        &self,
    ) -> RedDBResult<Option<reddb_file::WalRetentionPlan>> {
        let Some(plan) = self.primary_replica_file_plan_result()? else {
            return Ok(None);
        };
        let Some(catalog) = self.primary_replica_slot_catalog()? else {
            return Ok(None);
        };
        let current_lsn = self
            .primary_logical_head_lsn()
            .max(self.replication_commit_lsn());
        let fork_lsns = self.primary_replica_fork_lsns()?;
        Ok(Some(
            plan.plan_wal_retention_with_fork_lsns(&catalog, &fork_lsns, current_lsn)
                .map_err(|err| RedDBError::Internal(err.to_string()))?,
        ))
    }

    pub fn primary_replica_catchup_mode(
        &self,
        available_from_lsn: u64,
        replica_lsn: u64,
    ) -> RedDBResult<Option<reddb_file::ReplicaCatchupMode>> {
        let Some(plan) = self.primary_replica_file_plan_result()? else {
            return Ok(None);
        };
        let basebackups = plan
            .list_basebackups()
            .map_err(|err| RedDBError::Internal(err.to_string()))?;
        Ok(Some(plan.catchup_mode_with_basebackups(
            available_from_lsn,
            replica_lsn,
            &basebackups,
        )))
    }

    pub fn primary_replica_timeline_history_path(&self) -> Option<std::path::PathBuf> {
        let root = self.primary_replica_root()?;
        Some(
            reddb_file::PrimaryReplicaFilePlan::new(root, reddb_file::TimelineId::initial())
                .timeline_history_path(),
        )
    }

    /// Authoritative history in the database, with read-only legacy import fallback.
    pub fn primary_replica_timeline_history(
        &self,
    ) -> RedDBResult<Option<reddb_file::TimelineHistory>> {
        let Some(path) = self.primary_replica_timeline_history_path() else {
            return Ok(None);
        };
        crate::replication::metadata::timeline(&self.inner.db.snapshot().store(), &path)
            .map(Some)
            .map_err(|err| RedDBError::Internal(err.to_string()))
    }

    pub fn primary_replica_rejoin_decision(
        &self,
        node_timeline: reddb_file::TimelineId,
        node_flushed_lsn: u64,
        available_from_lsn: u64,
    ) -> RedDBResult<Option<reddb_file::RejoinDecision>> {
        let Some(history) = self.primary_replica_timeline_history()? else {
            return Ok(None);
        };
        Ok(Some(history.rejoin_decision(
            node_timeline,
            node_flushed_lsn,
            available_from_lsn,
        )))
    }

    pub fn persist_primary_replica_rejoin_plan(
        &self,
        node_timeline: reddb_file::TimelineId,
        node_flushed_lsn: u64,
        available_from_lsn: u64,
    ) -> RedDBResult<Option<reddb_file::RejoinDecision>> {
        let Some(decision) = self.primary_replica_rejoin_decision(
            node_timeline,
            node_flushed_lsn,
            available_from_lsn,
        )?
        else {
            return Ok(None);
        };

        let (state, target_timeline, rewind_to_lsn, start_lsn) = match decision {
            reddb_file::RejoinDecision::AlreadyCurrent => {
                ("timeline_current", node_timeline.0, 0, node_flushed_lsn)
            }
            reddb_file::RejoinDecision::FollowNewTimeline {
                target_timeline,
                start_lsn,
            } => ("rejoin_follow_wal", target_timeline.0, 0, start_lsn),
            reddb_file::RejoinDecision::Rewind {
                target_timeline,
                rewind_to_lsn,
            } => (
                "rejoin_rewind_required",
                target_timeline.0,
                rewind_to_lsn,
                0,
            ),
            reddb_file::RejoinDecision::Reclone => ("reclone_required", 0, 0, 0),
        };
        let store = self.inner.db.snapshot().store();
        if decision != reddb_file::RejoinDecision::AlreadyCurrent {
            store.try_set_config_tree("replication", &crate::json!({ "replayed_wal": "" }))?;
        }
        store.try_set_config_tree(
            "replication",
            &crate::json!({
                "state": state,
                "rejoin_node_timeline": node_timeline.0,
                "rejoin_node_flushed_lsn": node_flushed_lsn,
                "rejoin_available_from_lsn": available_from_lsn,
                "rejoin_target_timeline": target_timeline,
                "rejoin_rewind_to_lsn": rewind_to_lsn,
                "rejoin_start_lsn": start_lsn,
                "rejoin_rewind_confirmed_timeline": 0,
                "rejoin_rewind_confirmed_lsn": 0,
            }),
        )?;

        Ok(Some(decision))
    }

    pub fn prune_primary_replica_wal_segments(
        &self,
    ) -> RedDBResult<Option<reddb_file::WalPruneResult>> {
        let current_lsn = self
            .primary_logical_head_lsn()
            .max(self.replication_commit_lsn());
        self.prune_primary_replica_wal_segments_at(current_lsn)
    }

    fn prune_primary_replica_wal_segments_at(
        &self,
        current_lsn: u64,
    ) -> RedDBResult<Option<reddb_file::WalPruneResult>> {
        let Some(plan) = self.primary_replica_file_plan_result()? else {
            return Ok(None);
        };
        let Some(catalog) = self.primary_replica_slot_catalog()? else {
            return Ok(None);
        };
        let fork_lsns = self.primary_replica_fork_lsns()?;
        let retention = plan
            .plan_wal_retention_with_fork_lsns(&catalog, &fork_lsns, current_lsn)
            .map_err(|err| RedDBError::Internal(err.to_string()))?;
        if retention.removable_segments.is_empty() {
            return Ok(Some(reddb_file::WalPruneResult {
                oldest_required_lsn: retention.oldest_required_lsn,
                retained_bytes_before_prune: retention.retained_bytes_before_prune,
                retained_bytes_after_prune: retention.retained_bytes_after_prune,
                removed_segments: Vec::new(),
            }));
        }
        if let Some(repl) = self.primary_replication() {
            repl.clear_wal_append_cache();
        }
        Ok(Some(
            plan.prune_wal_segments_with_fork_lsns(&catalog, &fork_lsns, current_lsn)
                .map_err(|err| RedDBError::Internal(err.to_string()))?,
        ))
    }

    pub fn ack_primary_replica_lsn_and_prune(
        &self,
        replica_id: &str,
        applied_lsn: u64,
        durable_lsn: u64,
        apply_errors_total: u64,
        divergence_total: u64,
    ) -> RedDBResult<Option<reddb_file::WalPruneResult>> {
        let Some(repl) = self.primary_replication() else {
            return Ok(None);
        };
        repl.ack_replica_lsn_with_observability(
            replica_id,
            applied_lsn,
            durable_lsn,
            apply_errors_total,
            divergence_total,
        );
        self.refresh_replication_flow_control();
        let current_lsn = self
            .primary_logical_head_lsn()
            .max(self.replication_commit_lsn())
            .max(applied_lsn)
            .max(durable_lsn);
        let result = self.prune_primary_replica_wal_segments_at(current_lsn)?;
        if repl.spool_prune_candidate() {
            let fork_lsns = self.primary_replica_fork_lsns()?;
            if let Err(error) = repl.maybe_prune_logical_wal_spool(&fork_lsns) {
                tracing::warn!(%error, "failed to prune logical WAL spool after replica ACK");
            }
        }
        Ok(result)
    }

    /// Hot-path gRPC replica ACK handler: wakes synchronous commit waiters
    /// immediately, amortizes slot-catalog persistence, and runs segment /
    /// spool pruning only when a segment or retention stride boundary is
    /// crossed.
    pub(crate) fn ack_primary_replica_lsn_from_rpc(
        &self,
        replica_id: &str,
        applied_lsn: u64,
        durable_lsn: u64,
        apply_errors_total: u64,
        divergence_total: u64,
    ) -> RedDBResult<()> {
        let Some(repl) = self.primary_replication() else {
            return Ok(());
        };
        repl.ack_replica_lsn_from_rpc(
            replica_id,
            applied_lsn,
            durable_lsn,
            apply_errors_total,
            divergence_total,
        );
        self.refresh_replication_flow_control();
        let current_lsn = self
            .primary_logical_head_lsn()
            .max(self.replication_commit_lsn())
            .max(applied_lsn)
            .max(durable_lsn);
        if let Some(plan) = self.primary_replica_file_plan_result()? {
            if repl.should_check_wal_segment_prune(current_lsn, plan.segment_bytes) {
                let _ = self.prune_primary_replica_wal_segments_at(current_lsn)?;
            }
        }
        if repl.spool_prune_candidate() {
            let fork_lsns = self.primary_replica_fork_lsns()?;
            if let Err(error) = repl.maybe_prune_logical_wal_spool(&fork_lsns) {
                tracing::warn!(%error, "failed to prune logical WAL spool after gRPC replica ACK");
            }
        }
        Ok(())
    }

    pub fn record_failover_timeline_promotion(
        &self,
        replica_id: &str,
        applied_lsn: u64,
    ) -> RedDBResult<reddb_file::TimelineHistory> {
        let _relay = self.inner.replica_relay_materialization.lock();
        let recovered_lsn = self.recover_replica_stage_wal(replica_id)?;
        let store = self.inner.db.snapshot().store();
        let _publication = store.vault_publication_lock.lock();
        self.validate_replica_relay_history(replica_id)?;
        self.record_verified_failover_timeline_promotion(replica_id, applied_lsn.max(recovered_lsn))
    }

    /// The HTTP promotion path checks the immutable relay before acquiring the writer lease.
    pub(crate) fn record_verified_failover_timeline_promotion(
        &self,
        replica_id: &str,
        applied_lsn: u64,
    ) -> RedDBResult<reddb_file::TimelineHistory> {
        let _relay = self.inner.replica_relay_materialization.lock();
        let store = self.inner.db.snapshot().store();
        let _publication = store.vault_publication_lock.lock();
        // Replay may have published another WAL-backed segment since validation.
        if let Some(pending) = self.pending_replica_relay(replica_id)? {
            pending.materialize()?;
        }
        let Some(history) = self.primary_replica_timeline_history()? else {
            return Ok(reddb_file::TimelineHistory::new(
                crate::utils::now_unix_millis(),
            ));
        };
        let now_ms = crate::utils::now_unix_millis();
        let parent = history
            .current()
            .unwrap_or_else(reddb_file::TimelineId::initial);
        let candidate = reddb_file::PromotionCandidate {
            replica_id: replica_id.to_string(),
            timeline: parent,
            received_lsn: applied_lsn,
            flushed_lsn: applied_lsn,
            applied_lsn,
        };
        let promoted = history
            .promotion_history(&candidate, parent.next(), now_ms)
            .map_err(|err| RedDBError::Internal(err.to_string()))?;
        if let Some(mut catalog) = self.primary_replica_slot_catalog()? {
            if !history
                .entries
                .iter()
                .any(|entry| entry.timeline == catalog.timeline)
            {
                return Err(RedDBError::Internal(format!(
                    "slot catalog timeline {} is outside the promotion history",
                    catalog.timeline.0
                )));
            }
            let previous_count = catalog.slots.len();
            catalog.slots.retain(|slot| slot.replica_id != replica_id);
            if catalog.slots.len() != previous_count {
                // The candidate is becoming the writer, not a downstream
                // consumer of itself. Retire its old slot durably before
                // publishing the timeline so a crash cannot resurrect the pin.
                crate::replication::metadata::write(
                    &store,
                    crate::replication::metadata::SLOTS,
                    &catalog
                        .encode()
                        .map_err(|err| RedDBError::Internal(err.to_string()))?,
                )
                .map_err(|err| RedDBError::Internal(err.to_string()))?;
            }
        }
        crate::replication::metadata::write(
            &self.inner.db.snapshot().store(),
            crate::replication::metadata::TIMELINE,
            &promoted.encode(),
        )
        .map_err(|err| RedDBError::Internal(err.to_string()))?;
        if let Some(path) = self.primary_replica_timeline_history_path() {
            crate::replication::metadata::retire_legacy(&path)
                .map_err(|err| RedDBError::Internal(err.to_string()))?;
        }
        Ok(promoted)
    }

    pub fn record_replica_relay_batch<T: AsRef<[u8]>>(
        &self,
        replica_id: &str,
        records: &[(u64, T)],
        applied_lsn: u64,
    ) -> RedDBResult<()> {
        self.record_replica_relay_batch_with_cursor(
            replica_id,
            records,
            applied_lsn,
            None,
            crate::storage::unified::DeferredStoreWalActions::default(),
            false,
        )
        .map(|_| ())
    }

    pub(super) fn record_replica_relay_batch_with_cursor<T: AsRef<[u8]>>(
        &self,
        replica_id: &str,
        records: &[(u64, T)],
        applied_lsn: u64,
        cursor: Option<&crate::serde_json::Value>,
        replay_wal: crate::storage::unified::DeferredStoreWalActions,
        defer_segment: bool,
    ) -> RedDBResult<RelayDeferral> {
        assert!(cursor.is_some() || replay_wal.is_empty());
        assert!(!defer_segment || !replay_wal.is_empty());
        let store = self.inner.db.snapshot().store();
        let _publication = store.vault_publication_lock.lock();
        let Some(plan) = self.primary_replica_file_plan_result()? else {
            if let Some(cursor) = cursor {
                store.publish_replica_control_with_wal(&[], cursor, replay_wal)?;
            }
            return Ok(RelayDeferral::Synced);
        };
        let path = plan.relay_manifest_path(replica_id);
        let Some((first_lsn, _)) = records.first() else {
            assert!(replay_wal.is_empty());
            return Ok(RelayDeferral::Synced);
        };
        let end_lsn = records
            .iter()
            .map(|(lsn, _)| *lsn)
            .max()
            .unwrap_or(*first_lsn);
        let mut manifest = self.current_replica_relay_manifest(replica_id, plan.timeline)?;
        let mut pending: Option<reddb_types::Value> = None;
        let mut deferral = RelayDeferral::Synced;

        if end_lsn > manifest.flushed_lsn {
            let new_records = records
                .iter()
                .filter(|(lsn, _)| *lsn > manifest.flushed_lsn)
                .map(|(lsn, payload)| {
                    reddb_file::ReplicaRelayLogRecord::new(*lsn, payload.as_ref().to_vec())
                })
                .collect::<Vec<_>>();
            let force_seal = super::impl_replica_loop::replica_loop_has_relay_crash_injection();
            if defer_segment {
                let prev_pending = self.pending_replica_relay(replica_id)?;
                let mut coalesced = false;
                if let Some(prev) = prev_pending {
                    let prev_checksum = crc32fast::hash(&prev.bytes);
                    let matches_tail = manifest.segments.last().is_some_and(|last| {
                        last.start_lsn == prev.segment.start_lsn
                            && last.end_lsn == prev.segment.end_lsn
                            && last.checksum == prev_checksum
                    });
                    let combined_records_len =
                        prev.segment.records.len().saturating_add(new_records.len());
                    let new_bytes_est: usize = new_records
                        .iter()
                        .map(|r| r.payload.len().saturating_add(12))
                        .sum();
                    if !force_seal
                        && matches_tail
                        && !prev.path.exists()
                        && combined_records_len <= COALESCED_RELAY_MAX_RECORDS
                        && prev.bytes.len().saturating_add(new_bytes_est)
                            <= COALESCED_RELAY_MAX_BYTES
                    {
                        let mut merged_records = prev.segment.records;
                        merged_records.extend(new_records.iter().cloned());
                        let merged = reddb_file::ReplicaRelayLogSegment::from_records(
                            plan.timeline,
                            merged_records,
                        )
                        .map_err(|err| RedDBError::Internal(err.to_string()))?;
                        let bytes = merged
                            .encode()
                            .map_err(|err| RedDBError::Internal(err.to_string()))?;
                        let checksum = crc32fast::hash(&bytes);
                        let rel = reddb_file::layout::relay_segment_relative_path(
                            merged.start_lsn,
                            merged.end_lsn,
                        );
                        let updated_ref = reddb_file::RelayLogSegmentRef::new(
                            rel,
                            merged.start_lsn,
                            merged.end_lsn,
                            checksum,
                        )
                        .map_err(|err| RedDBError::Internal(err.to_string()))?;
                        if let Some(last) = manifest.segments.last_mut() {
                            *last = updated_ref;
                        }
                        manifest.received_lsn = manifest.received_lsn.max(merged.end_lsn);
                        manifest.flushed_lsn = manifest.flushed_lsn.max(merged.end_lsn);
                        let ready = merged.records.len() >= COALESCED_RELAY_MAX_RECORDS
                            || bytes.len() >= COALESCED_RELAY_MAX_BYTES;
                        pending = Some(reddb_types::Value::Blob(bytes));
                        deferral = if ready {
                            RelayDeferral::SealReady
                        } else {
                            RelayDeferral::Buffered
                        };
                        coalesced = true;
                    } else if matches_tail {
                        // Seal the previous WAL-backed segment to disk before
                        // replacing `replication.relay.pending.<id>`.
                        prev.materialize()?;
                    }
                }
                if !coalesced {
                    let segment = reddb_file::ReplicaRelayLogSegment::from_records(
                        plan.timeline,
                        new_records,
                    )
                    .map_err(|err| RedDBError::Internal(err.to_string()))?;
                    let start_lsn = segment.start_lsn;
                    let end_lsn = segment.end_lsn;
                    let relative_path =
                        reddb_file::layout::relay_segment_relative_path(start_lsn, end_lsn);
                    let bytes = segment
                        .encode()
                        .map_err(|err| RedDBError::Internal(err.to_string()))?;
                    let checksum = crc32fast::hash(&bytes);
                    let ready = force_seal
                        || segment.records.len() >= COALESCED_RELAY_MAX_RECORDS
                        || bytes.len() >= COALESCED_RELAY_MAX_BYTES;
                    pending = Some(reddb_types::Value::Blob(bytes));
                    let segment_ref = reddb_file::RelayLogSegmentRef::new(
                        relative_path,
                        start_lsn,
                        end_lsn,
                        checksum,
                    )
                    .map_err(|err| RedDBError::Internal(err.to_string()))?;
                    manifest
                        .push_segment(segment_ref)
                        .map_err(|err| RedDBError::Internal(err.to_string()))?;
                    deferral = if ready {
                        RelayDeferral::SealReady
                    } else {
                        RelayDeferral::Buffered
                    };
                }
            } else {
                // Materialize any prior WAL-backed pending tail before appending
                // a synchronous file-backed segment so retained history stays contiguous.
                if let Some(prev) = self.pending_replica_relay(replica_id)? {
                    prev.materialize()?;
                }
                let segment =
                    reddb_file::ReplicaRelayLogSegment::from_records(plan.timeline, new_records)
                        .map_err(|err| RedDBError::Internal(err.to_string()))?;
                let start_lsn = segment.start_lsn;
                let end_lsn = segment.end_lsn;
                let relative_path =
                    reddb_file::layout::relay_segment_relative_path(start_lsn, end_lsn);
                let checksum = segment
                    .write_verified_to_path(&plan.relay_dir(replica_id).join(&relative_path))
                    .map_err(|err| RedDBError::Internal(err.to_string()))?;
                let segment_ref = reddb_file::RelayLogSegmentRef::new(
                    relative_path,
                    start_lsn,
                    end_lsn,
                    checksum,
                )
                .map_err(|err| RedDBError::Internal(err.to_string()))?;
                manifest
                    .push_segment(segment_ref)
                    .map_err(|err| RedDBError::Internal(err.to_string()))?;
            }
        }
        manifest
            .mark_applied(applied_lsn.min(manifest.flushed_lsn))
            .map_err(|err| RedDBError::Internal(err.to_string()))?;
        // Prune oldest already-applied relay segments above the cap so the
        // manifest stays bounded and disk usage does not grow without bound.
        // Files are removed ONLY AFTER the pruned manifest commits durably.
        let max_segments = replica_relay_max_segments();
        let relay_dir = plan.relay_dir(replica_id);
        let mut pruned_segment_paths = Vec::new();
        while manifest.segments.len() > max_segments
            && manifest
                .segments
                .first()
                .is_some_and(|seg| seg.end_lsn < manifest.applied_lsn)
        {
            let removed = manifest.segments.remove(0);
            pruned_segment_paths.push(relay_dir.join(removed.relative_path));
        }
        let bytes = manifest
            .encode()
            .map_err(|err| RedDBError::Internal(err.to_string()))?;
        let key = format!("replication.relay.{}", hex::encode(replica_id));
        if let Some(cursor) = cursor {
            super::impl_replica_loop::maybe_crash_replica_loop(
                super::impl_replica_loop::REPLICA_LOOP_BEFORE_PROGRESS_COMMIT,
                applied_lsn,
            );
            let pending_key = replica_relay_wal_key(replica_id);
            let mut metadata = Vec::with_capacity(if pending.is_some() { 2 } else { 1 });
            metadata.push((key.as_str(), reddb_types::Value::Blob(bytes)));
            if let Some(value) = pending {
                metadata.push((pending_key.as_str(), value));
            }
            store.publish_replica_control_values_with_wal(&metadata, cursor, replay_wal)?;
            remove_pruned_relay_segments(&pruned_segment_paths);
            // Recovery prefers the committed native manifest. A failed cleanup
            // cannot make the already committed cursor pending again.
            if let Err(error) = crate::replication::metadata::retire_legacy(&path) {
                tracing::warn!(%error, "failed to retire legacy replica relay manifest");
            }
            return Ok(deferral);
        }
        crate::replication::metadata::write(&store, &key, &bytes)
            .map_err(|err| RedDBError::Internal(err.to_string()))?;
        remove_pruned_relay_segments(&pruned_segment_paths);
        crate::replication::metadata::retire_legacy(&path)
            .map_err(|err| RedDBError::Internal(err.to_string()))?;
        Ok(RelayDeferral::Synced)
    }
}

#[cfg(test)]
#[test]
fn pending_replica_relay_distinguishes_pruned_and_missing_segments() {
    let dir = tempfile::tempdir().unwrap();
    let runtime =
        RedDBRuntime::with_options(RedDBOptions::persistent(dir.path().join("relay.rdb"))).unwrap();
    let replica = "replica-pending";
    let plan = runtime.primary_replica_file_plan().unwrap();
    runtime
        .record_replica_relay_batch(replica, &[(2, b"retained".to_vec())], 2)
        .unwrap();
    let store = runtime.db().store();
    let set_pending = |lsn, data: &[u8]| {
        let segment = reddb_file::ReplicaRelayLogSegment::from_records(
            plan.timeline,
            vec![reddb_file::ReplicaRelayLogRecord::new(lsn, data)],
        )
        .unwrap();
        crate::replication::metadata::write(
            &store,
            &replica_relay_wal_key(replica),
            &segment.encode().unwrap(),
        )
        .unwrap();
    };
    set_pending(1, b"retired");
    runtime.validate_replica_relay_history(replica).unwrap();
    assert!(!plan
        .relay_dir(replica)
        .join(reddb_file::layout::relay_segment_relative_path(1, 1))
        .exists());
    set_pending(2, b"wrong bytes");
    assert!(runtime.validate_replica_relay_history(replica).is_err());
    set_pending(3, b"not published");
    assert!(runtime.validate_replica_relay_history(replica).is_err());
    set_pending(2, b"retained");
    let path = plan
        .relay_dir(replica)
        .join(reddb_file::layout::relay_segment_relative_path(2, 2));
    std::fs::remove_file(&path).unwrap();
    runtime.validate_replica_relay_history(replica).unwrap();
    assert!(path.is_file());
}

#[cfg(test)]
#[test]
fn coalesced_wal_backed_relay_batches_and_recovers_via_validate_history() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = RedDBRuntime::with_options(RedDBOptions::persistent(
        dir.path().join("coalesced_relay.rdb"),
    ))
    .unwrap();
    let replica = "replica-coalesced";
    let plan = runtime.primary_replica_file_plan().unwrap();

    // Two consecutive deferred multi-record batches coalesce into a single
    // WAL-backed pending segment without creating per-chunk files on disk.
    let dummy_action = || {
        let mut actions = crate::storage::unified::DeferredStoreWalActions::default();
        let row = UnifiedEntity::table_row(
            EntityId::new(1),
            "test_coalesced",
            1,
            vec![Value::Integer(1)],
        );
        actions.push(
            crate::storage::unified::store::StoreWalAction::upsert_entity(
                "test_coalesced",
                &row,
                None,
                runtime.db().store().format_version(),
            ),
        );
        actions
    };
    let cursor1 = crate::json!({ "last_applied_lsn": 2 });
    let d1 = runtime
        .record_replica_relay_batch_with_cursor(
            replica,
            &[(1, b"r1".as_slice()), (2, b"r2".as_slice())],
            2,
            Some(&cursor1),
            dummy_action(),
            true,
        )
        .expect("first deferred batch");
    assert_eq!(d1, RelayDeferral::Buffered);

    let cursor2 = crate::json!({ "last_applied_lsn": 4 });
    let d2 = runtime
        .record_replica_relay_batch_with_cursor(
            replica,
            &[(3, b"r3".as_slice()), (4, b"r4".as_slice())],
            4,
            Some(&cursor2),
            dummy_action(),
            true,
        )
        .expect("second deferred batch");
    assert_eq!(d2, RelayDeferral::Buffered);

    let manifest = runtime
        .replica_relay_manifest(replica)
        .expect("manifest read")
        .expect("manifest present");
    assert_eq!(manifest.segments.len(), 1);
    assert_eq!(manifest.segments[0].start_lsn, 1);
    assert_eq!(manifest.segments[0].end_lsn, 4);
    let seg_path = plan
        .relay_dir(replica)
        .join(&manifest.segments[0].relative_path);
    assert!(
        !seg_path.exists(),
        "buffered WAL-backed relay segment should not create a file before sealing"
    );

    // Crash recovery / promotion validation must materialize and verify the
    // coalesced multi-record WAL-backed segment cleanly.
    runtime
        .validate_replica_relay_history(replica)
        .expect("validate_replica_relay_history materializes coalesced tail");
    assert!(seg_path.is_file());
    let decoded = reddb_file::ReplicaRelayLogSegment::read_from_path(&seg_path)
        .expect("read materialized coalesced segment");
    assert_eq!(decoded.records.len(), 4);
    assert_eq!(decoded.start_lsn, 1);
    assert_eq!(decoded.end_lsn, 4);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::{AuthConfig, AuthStore};
    use crate::replication::ReplicationConfig;
    use crate::storage::StorageDeployPreset;
    use crate::{GrpcServerOptions, RedDBGrpcServer, RedDBOptions};
    use std::time::Duration;

    #[test]
    fn basebackup_preserves_existing_v11_primary_across_reopen() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("primary.rdb");
        let store = UnifiedStore::open(&path).expect("legacy store");
        let row = UnifiedEntity::table_row(EntityId::new(1), "items", 1, vec![Value::Integer(7)]);
        let id = store.insert_auto("items", row).expect("seed row");
        store.persist().expect("persist legacy data");
        let legacy = reddb_file::STORE_VERSION_V11;
        assert_eq!(store.format_version(), legacy);
        drop(store);

        let options = RedDBOptions::persistent(&path)
            .with_storage_profile(StorageDeployPreset::PrimaryReplicaProductionHa.selection())
            .expect("primary/replica profile")
            .with_replication(ReplicationConfig::primary());
        let primary = RedDBRuntime::with_options(options.clone()).expect("primary");
        assert_eq!(primary.db().store().format_version(), legacy);
        let backup = primary
            .create_primary_replica_basebackup(64 * 1024)
            .expect("basebackup")
            .expect("manifest");
        let plan = primary.primary_replica_file_plan().expect("plan");
        let bytes = backup
            .read_snapshot_parts(plan.basebackup_dir())
            .expect("dump");
        let restored = UnifiedStore::load_from_bytes(&bytes).expect("load dump");
        assert_eq!(restored.format_version(), reddb_file::STORE_VERSION_CURRENT);
        assert!(restored.get("items", id).is_some());
        assert_eq!(primary.db().store().format_version(), legacy);
        primary.checkpoint().expect("checkpoint");
        drop(primary);

        let reopened = RedDBRuntime::with_options(options).expect("reopen");
        assert_eq!(reopened.db().store().format_version(), legacy);
        assert!(reopened.db().store().get("items", id).is_some());
    }

    #[test]
    fn paged_basebackup_restore_preserves_timeseries_fields() {
        let dir = tempfile::tempdir().unwrap();
        let options = |name: &str| {
            RedDBOptions::persistent(dir.path().join(name))
                .with_storage_profile(StorageDeployPreset::PrimaryReplicaProductionHa.selection())
                .unwrap()
        };
        let primary = RedDBRuntime::with_options(
            options("primary.rdb").with_replication(ReplicationConfig::primary()),
        )
        .unwrap();
        primary.execute_query("CREATE TIMESERIES latency").unwrap();
        let id = primary
            .insert_timeseries_point(
                "latency",
                vec![
                    ("metric".into(), Value::text("sale_ms")),
                    ("value".into(), Value::Integer(21)),
                    ("region".into(), Value::text("south")),
                ],
                vec![],
            )
            .unwrap();
        let backup = primary
            .create_primary_replica_basebackup(64 * 1024)
            .unwrap()
            .unwrap();
        let plan = primary.primary_replica_file_plan().unwrap();
        primary
            .materialize_primary_replica_basebackup_snapshot(
                &backup,
                plan.basebackup_dir(),
                dir.path().join("restored.rdb"),
            )
            .unwrap();
        let restored = RedDBRuntime::with_options(
            options("restored.rdb")
                .with_replication(ReplicationConfig::replica("http://127.0.0.1:1"))
                .with_replica_loop_enabled(false),
        )
        .unwrap();
        let point = restored.db().store().get("latency", id).unwrap();
        let EntityData::TimeSeries(data) = &point.data else {
            panic!("expected a time-series point");
        };
        assert_eq!(data.fields.get("region"), Some(&Value::text("south")));
        assert_eq!(
            restored.db().store().format_version(),
            primary.db().store().format_version()
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn paged_replica_bootstrap_preserves_timeseries_fields_on_both_followers() {
        let dir = tempfile::tempdir().expect("tempdir");
        let options = |name: &str| {
            RedDBOptions::persistent(dir.path().join(name))
                .with_storage_profile(StorageDeployPreset::PrimaryReplicaProductionHa.selection())
                .expect("primary/replica profile")
        };
        let primary = RedDBRuntime::with_options(
            options("primary.rdb").with_replication(ReplicationConfig::primary()),
        )
        .expect("primary");
        primary
            .execute_query("CREATE TIMESERIES latency")
            .expect("series");
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
        let address = listener.local_addr().expect("address");
        let server = RedDBGrpcServer::with_options(
            primary.clone(),
            GrpcServerOptions {
                bind_addr: address.to_string(),
                tls: None,
            },
            Arc::new(AuthStore::new(AuthConfig {
                enabled: false,
                require_auth: false,
                ..AuthConfig::default()
            })),
        );
        let task = tokio::spawn(async move {
            server.serve_on(listener).await.expect("gRPC server");
        });
        // The first snapshot creates a basebackup. The second reuses its manifest.
        let mut replicas = Vec::new();
        for name in ["first.rdb", "second.rdb"] {
            let config = ReplicationConfig::replica(format!("http://{address}"));
            let opts = options(name).with_replication(config);
            let replica = tokio::task::spawn_blocking(move || {
                RedDBRuntime::with_options(opts).expect("bootstrap replica")
            })
            .await
            .expect("bootstrap task");
            replicas.push(replica);
        }
        let id = primary
            .insert_timeseries_point(
                "latency",
                vec![
                    ("metric".into(), Value::text("sale_ms")),
                    ("value".into(), Value::Integer(21)),
                    ("region".into(), Value::text("south")),
                ],
                vec![],
            )
            .expect("insert point");
        let head = primary.primary_logical_head_lsn();
        assert!(head > 0);
        for replica in &replicas {
            let ready = tokio::time::timeout(Duration::from_secs(10), async {
                while replica.config_u64("replication.last_applied_lsn", 0) < head {
                    if replica.config_string("replication.state", "") == "apply_error" {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await;
            assert!(
                ready.is_ok() && replica.config_u64("replication.last_applied_lsn", 0) == head,
                "primary v{}, replica v{}: {}",
                primary.db().store().format_version(),
                replica.db().store().format_version(),
                replica.config_string("replication.last_error", "")
            );
            let point = replica.db().store().get("latency", id).expect("point");
            let EntityData::TimeSeries(data) = &point.data else {
                panic!("expected a time-series point");
            };
            assert_eq!(data.fields.get("region"), Some(&Value::text("south")));
        }
        task.abort();
    }

    #[test]
    fn replica_relay_control_records_store_raw_blob_and_read_legacy_hex() {
        let dir = tempfile::tempdir().expect("tempdir");
        let runtime =
            RedDBRuntime::with_options(RedDBOptions::persistent(dir.path().join("blob_relay.rdb")))
                .expect("open runtime");
        let store = runtime.db().store();

        // Legacy `Value::Text` hex record must remain readable for upgrades.
        let legacy_key = "replication.test.legacy_hex";
        let payload = b"legacy-hex-payload-bytes";
        store
            .try_set_storage_metadata(
                legacy_key,
                &crate::serde_json::Value::String(hex::encode(payload)),
            )
            .expect("write legacy hex");
        assert_eq!(
            crate::replication::metadata::read(&store, legacy_key).expect("read legacy"),
            Some(payload.to_vec())
        );

        // New `metadata::write` stores raw `Value::Blob` (no hex expansion).
        let blob_key = "replication.test.raw_blob";
        crate::replication::metadata::write(&store, blob_key, payload).expect("write blob");
        assert_eq!(
            store
                .try_get_storage_metadata(blob_key)
                .expect("raw storage value"),
            Some(Value::Blob(payload.to_vec()))
        );
        assert_eq!(
            crate::replication::metadata::read(&store, blob_key).expect("read blob"),
            Some(payload.to_vec())
        );

        // Coalesced WAL-backed relay commit stores both manifest and pending
        // segment as raw `Value::Blob`, never hex strings.
        let replica = "replica-blob";
        let cursor = crate::json!({ "last_applied_lsn": 1u64 });
        let mut replay_wal = crate::storage::unified::DeferredStoreWalActions::default();
        replay_wal.push(
            crate::storage::unified::store::StoreWalAction::DeleteEntityRecord {
                collection: "dummy".into(),
                entity_id: 999999,
            },
        );
        runtime
            .record_replica_relay_batch_with_cursor(
                replica,
                &[(1, b"row-payload".to_vec())],
                1,
                Some(&cursor),
                replay_wal,
                true,
            )
            .expect("record coalesced blob relay");
        let manifest_key = format!("replication.relay.{}", hex::encode(replica));
        let pending_key = replica_relay_wal_key(replica);
        assert!(
            matches!(
                store
                    .try_get_storage_metadata(&manifest_key)
                    .expect("manifest value"),
                Some(Value::Blob(_))
            ),
            "relay manifest must be stored as Value::Blob"
        );
        assert!(
            matches!(
                store
                    .try_get_storage_metadata(&pending_key)
                    .expect("pending value"),
                Some(Value::Blob(_))
            ),
            "pending relay tail must be stored as Value::Blob"
        );
        assert!(runtime.replica_relay_manifest(replica).unwrap().is_some());
        runtime.validate_replica_relay_history(replica).unwrap();
    }

    #[test]
    fn replica_stage_wal_recovers_torn_tail_and_replays_unapplied_records_on_validate() {
        use std::io::Write;

        let dir = tempfile::tempdir().expect("tempdir");
        let primary_path = dir.path().join("primary.rdb");
        let replica_path = dir.path().join("replica.rdb");

        let primary = RedDBRuntime::with_options(
            RedDBOptions::persistent(&primary_path)
                .with_replication(crate::replication::ReplicationConfig::primary()),
        )
        .expect("primary");
        primary
            .execute_query("CREATE TABLE stage_t (id INTEGER PRIMARY KEY, v TEXT)")
            .expect("create table");
        for i in 1..=4i64 {
            primary
                .execute_query(&format!("INSERT INTO stage_t (id, v) VALUES ({i}, 'v{i}')"))
                .expect("insert");
        }
        let repl = primary.primary_replication().expect("primary repl");
        repl.sync_durable_projections()
            .expect("sync primary projections");
        let head = primary.primary_logical_head_lsn();
        assert!(head >= 5);
        assert!(repl.durable_projection_lsn() >= head);
        let records = repl.wal_buffer.read_since(0, 64);
        assert_eq!(records.len() as u64, head);

        let replica = RedDBRuntime::with_options(
            RedDBOptions::persistent(&replica_path)
                .with_replication(crate::replication::ReplicationConfig::replica(
                    "http://127.0.0.1:1",
                ))
                .with_replica_loop_enabled(false),
        )
        .expect("replica");
        let replica_id = replica.resolve_replica_id();
        let stage_path = replica
            .replica_stage_wal_path(&replica_id)
            .expect("stage wal path");

        // Stage all records into wal_stage.bin (simulating Stage-1 durable_lsn ACK
        // completed right before a crash prior to Stage-2 apply), then append a
        // corrupt torn tail frame.
        {
            let mut stage_wal = ReplicaStageWal::open(&stage_path, 0).expect("open stage wal");
            let refs: Vec<(u64, u64, &[u8])> = records
                .iter()
                .map(|(lsn, raw)| (*lsn, 1u64, raw.as_slice()))
                .collect();
            let staged = stage_wal
                .append_batch_and_sync(&refs)
                .expect("stage records");
            assert_eq!(staged, head);
        }
        {
            let mut f = std::fs::OpenOptions::new()
                .append(true)
                .open(&stage_path)
                .expect("open stage wal for torn tail");
            f.write_all(b"RRW1\x99\x00\x00\x00\x00\x00\x00\x00truncated-tail")
                .expect("write torn tail");
        }
        let decoded_staged =
            read_staged_wal_records_after(&stage_path, 0).expect("read staged wal");
        assert_eq!(
            decoded_staged.len(),
            records.len(),
            "torn tail must be ignored while all valid CRC frames recover"
        );

        // Calling `validate_replica_relay_history` (exact boot & promotion hook)
        // must replay all staged records into `.rdb`, materialize relay history,
        // and truncate `wal_stage.bin`.
        replica
            .validate_replica_relay_history(&replica_id)
            .expect("validate + recover staged WAL");
        assert_eq!(replica.config_u64("replication.last_applied_lsn", 0), head);
        let count_res = replica
            .execute_query("SELECT COUNT(*) AS cnt FROM stage_t")
            .expect("count recovered rows");
        assert_eq!(
            count_res.result.records[0].get("cnt"),
            Some(&Value::Integer(4))
        );
        assert_eq!(
            std::fs::metadata(&stage_path)
                .expect("stage metadata")
                .len(),
            0,
            "stage WAL must be truncated after durable recovery"
        );
    }
}
