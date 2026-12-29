use super::*;

impl RedDBRuntime {
    pub fn backup_status(&self) -> crate::replication::scheduler::BackupStatus {
        self.inner.backup_scheduler.status()
    }

    pub fn result_blob_cache(&self) -> &crate::storage::cache::BlobCache {
        &self.inner.result_blob_cache
    }

    pub fn wal_archive_progress(&self) -> (u64, u64) {
        let current_lsn = self
            .primary_replication()
            .map(|repl| repl.current_logical_lsn())
            .unwrap_or_else(|| self.inner.cdc.current_lsn());
        let last_archived_lsn = self.config_u64("timeline.last_archived_lsn", 0);
        (current_lsn, last_archived_lsn)
    }

    pub fn trigger_backup(&self) -> RedDBResult<crate::replication::scheduler::BackupResult> {
        self.run_backup(false)
    }

    pub(super) fn run_backup(
        &self,
        scheduled: bool,
    ) -> RedDBResult<crate::replication::scheduler::BackupResult> {
        let result = (|| {
            self.check_write(crate::runtime::write_gate::WriteKind::Backup)?;
            self.assert_remote_write_allowed("admin/backup")?;
            if let Some(problem) = self.online_backup_problem() {
                return Err(RedDBError::InvalidOperation(format!(
                    "no backup was made: {problem}"
                )));
            }
            let started = std::time::Instant::now();
            if let Some(primary) = self.primary_replication() {
                primary
                    .complete_logical_spool()
                    .map_err(|error| RedDBError::Internal(error.to_string()))?;
            }
            let (snapshot, snapshot_payload, current_lsn, _log_hold) = {
                let store = self.inner.db.snapshot().store();
                let _publication = store.vault_publication_lock.lock();
                let snapshot = self.create_snapshot()?;
                let payload = if self.inner.db.snapshot().remote_backend.is_some()
                    && self.inner.db.snapshot().path().is_some()
                {
                    Some(self.capture_serverless_snapshot()?)
                } else {
                    None
                };
                let current_lsn = self
                    .primary_replication()
                    .map(|repl| {
                        repl.logical_wal_spool
                            .as_ref()
                            .map(|spool| spool.current_lsn())
                            .unwrap_or_else(|| repl.wal_buffer.current_lsn())
                    })
                    .unwrap_or_else(|| self.inner.cdc.current_lsn());
                let log_hold = self
                    .primary_replication()
                    .map(|repl| repl.hold_log_for_backup(current_lsn));
                (snapshot, payload, current_lsn, log_hold)
            };
            let mut uploaded_to = None;

            if let (Some(backend), Some(path)) = (
                &self.inner.db.snapshot().remote_backend,
                self.inner.db.snapshot().path(),
            ) {
                let snapshot_path = snapshot_payload
                    .as_ref()
                    .map(|payload| payload.path())
                    .unwrap_or(path);
                let default_snapshot_prefix =
                    self.inner.db.snapshot().options().default_snapshot_prefix();
                let default_head_key = self.inner.db.snapshot().options().default_backup_head_key();
                let snapshot_prefix =
                    self.config_string("backup.snapshot_prefix", &default_snapshot_prefix);
                let wal_prefix = self.wal_archive_prefix();
                let head_key = self.config_string("backup.head_key", &default_head_key);
                let timeline_id = self.config_string("timeline.id", "main");
                let snapshot_key = crate::storage::wal::archive_snapshot(
                    backend.as_ref(),
                    snapshot_path,
                    snapshot.snapshot_id,
                    &snapshot_prefix,
                )
                .map_err(|err| RedDBError::Internal(err.to_string()))?;
                let snapshot_place = backend.local_path(&snapshot_key).map_or_else(
                    || format!("{}: {snapshot_key}", backend.name()),
                    |path| path.display().to_string(),
                );
                let last_archived_lsn = self.config_u64("timeline.last_archived_lsn", 0);
                let snapshot_sha256 =
                    reddb_file::SnapshotManifest::compute_snapshot_sha256(snapshot_path)
                        .map_err(|err| {
                            tracing::warn!(
                                target: "reddb::backup",
                                error = %err,
                                snapshot_id = snapshot.snapshot_id,
                                "snapshot hash failed; manifest will lack checksum"
                            );
                        })
                        .ok();
                let manifest = reddb_file::SnapshotManifest {
                    timeline_id: timeline_id.clone(),
                    snapshot_key: snapshot_key.clone(),
                    snapshot_id: snapshot.snapshot_id,
                    snapshot_time: snapshot.created_at_unix_ms as u64,
                    base_lsn: current_lsn,
                    schema_version: crate::api::REDDB_FORMAT_VERSION,
                    format_version: crate::api::REDDB_FORMAT_VERSION,
                    snapshot_sha256,
                };
                let may_be_removed = scheduled && {
                    use crate::storage::wal::{
                        load_scheduled_snapshot_manifest, load_snapshot_manifest,
                    };
                    let backend = backend.as_ref();
                    matches!(load_snapshot_manifest(backend, &snapshot_key), Ok(None))
                        || matches!(
                            load_scheduled_snapshot_manifest(backend, &snapshot_key),
                            Ok(Some(_))
                        )
                };
                if may_be_removed {
                    crate::storage::wal::publish_scheduled_snapshot_manifest(
                        backend.as_ref(),
                        &manifest,
                    )
                } else {
                    crate::storage::wal::publish_snapshot_manifest(backend.as_ref(), &manifest)
                        .map(|_| ())
                }
                .map_err(|err| RedDBError::Internal(err.to_string()))?;

                let prev_segment_hash = self.config_string("timeline.last_segment_hash", "");
                let prev_hash_arg = if prev_segment_hash.is_empty() {
                    None
                } else {
                    Some(prev_segment_hash)
                };

                let archived_lsn = if let Some(primary) = self.primary_replication() {
                    let oldest = primary
                        .logical_wal_spool
                        .as_ref()
                        .and_then(|spool| spool.oldest_lsn().ok().flatten())
                        .or_else(|| primary.wal_buffer.oldest_lsn())
                        .unwrap_or(last_archived_lsn);
                    if last_archived_lsn > 0 && last_archived_lsn < oldest.saturating_sub(1) {
                        return Err(RedDBError::Internal(format!(
                            "logical WAL gap detected: last_archived_lsn={last_archived_lsn}, oldest_available_lsn={oldest}"
                        )));
                    }
                    let mut records = if let Some(spool) = &primary.logical_wal_spool {
                        spool
                            .read_since(last_archived_lsn, usize::MAX)
                            .map_err(|err| RedDBError::Internal(err.to_string()))?
                    } else {
                        primary.wal_buffer.read_since(last_archived_lsn, usize::MAX)
                    };
                    records.retain(|(lsn, _)| *lsn <= current_lsn);
                    for (_, data) in &mut records {
                        if let Some(completed) = self.completed_logical_record_bytes(data) {
                            *data = completed;
                        }
                    }
                    if let Some(meta) = crate::storage::wal::archive_change_records(
                        backend.as_ref(),
                        &wal_prefix,
                        &records,
                        prev_hash_arg,
                    )
                    .map_err(|err| RedDBError::Internal(err.to_string()))?
                    {
                        if let Err(error) = self.prune_archived_replication_log(meta.lsn_end) {
                            tracing::warn!(%error, "failed to clean up the replication log after a backup");
                        }
                        if let Err(err) = self.prune_primary_replica_wal_segments() {
                            tracing::warn!(
                                error = %err,
                                "failed to prune primary-replica WAL segments"
                            );
                        }
                        if let Some(sha) = &meta.sha256 {
                            self.inner.db.snapshot().store().set_config_tree(
                                "timeline",
                                &crate::json!({ "last_segment_hash": sha }),
                            );
                        }
                        meta.lsn_end
                    } else {
                        last_archived_lsn
                    }
                } else {
                    last_archived_lsn
                };

                let head = reddb_file::BackupHead {
                    timeline_id,
                    snapshot_key,
                    snapshot_id: snapshot.snapshot_id,
                    snapshot_time: snapshot.created_at_unix_ms as u64,
                    current_lsn,
                    last_archived_lsn: archived_lsn,
                    wal_prefix,
                };
                crate::storage::wal::publish_backup_head(backend.as_ref(), &head_key, &head)
                    .map_err(|err| RedDBError::Internal(err.to_string()))?;
                self.inner.db.snapshot().store().set_config_tree(
                    "timeline",
                    &crate::json!({
                        "last_archived_lsn": archived_lsn,
                        "id": head.timeline_id
                    }),
                );

                if let Err(err) = crate::storage::wal::publish_unified_manifest_for_prefix(
                    backend.as_ref(),
                    &snapshot_prefix,
                ) {
                    tracing::warn!(
                        target: "reddb::backup",
                        error = %err,
                        snapshot_prefix = %snapshot_prefix,
                        "unified MANIFEST.json refresh failed; per-artifact sidecars unaffected"
                    );
                }

                match self.commit_policy() {
                    crate::replication::CommitPolicy::AckN(n) if n > 0 => {
                        let timeout = self.inner.commit_settings.ack_timeout;
                        let outcome = self.await_replica_acks(archived_lsn, n, timeout);
                        match outcome {
                            crate::replication::AwaitOutcome::Reached(count) => {
                                tracing::debug!(
                                    target: "reddb::backup",
                                    archived_lsn,
                                    n,
                                    count,
                                    "ack_n: replicas synced before backup return"
                                );
                            }
                            crate::replication::AwaitOutcome::TimedOut { observed, required } => {
                                tracing::warn!(
                                    target: "reddb::backup",
                                    archived_lsn,
                                    observed,
                                    required,
                                    timeout_ms = timeout.as_millis() as u64,
                                    "ack_n: timed out waiting for replicas; backup uploaded but DR posture degraded"
                                );
                            }
                            crate::replication::AwaitOutcome::NotRequired => {}
                        }
                    }
                    _ => {}
                }

                if self.config_bool("backup.include_blob_cache", false) {
                    let blob_cache_prefix = self.config_string(
                        "backup.blob_cache_prefix",
                        &format!("{snapshot_prefix}blob_cache/"),
                    );
                    if let Some(l2_path) = self.inner.result_blob_cache.l2_path() {
                        match crate::storage::cache::archive_blob_cache_l2(
                            backend.as_ref(),
                            l2_path,
                            &blob_cache_prefix,
                        ) {
                            Ok(count) => {
                                tracing::info!(
                                    target: "reddb::backup",
                                    files_uploaded = count,
                                    blob_cache_prefix = %blob_cache_prefix,
                                    "include_blob_cache: archived L2 directory"
                                );
                            }
                            Err(err) => {
                                tracing::warn!(
                                    target: "reddb::backup",
                                    error = %err,
                                    blob_cache_prefix = %blob_cache_prefix,
                                    "include_blob_cache: L2 archive failed; backup proceeding (cache is derived state)"
                                );
                            }
                        }
                    } else {
                        tracing::debug!(
                            target: "reddb::backup",
                            "include_blob_cache=true but no legacy standalone L2 path is configured"
                        );
                    }
                }

                uploaded_to = Some(snapshot_place);
            }

            Ok(crate::replication::scheduler::BackupResult {
                snapshot_id: snapshot.snapshot_id,
                uploaded: uploaded_to.is_some(),
                uploaded_to,
                duration_ms: started.elapsed().as_millis() as u64,
                timestamp: snapshot.created_at_unix_ms as u64,
            })
        })();

        use crate::runtime::control_events::{EventKind, Outcome, Sensitivity};
        let (current_lsn, last_archived_lsn) = self.wal_archive_progress();
        let mut fields = vec![
            (
                "current_lsn".to_string(),
                Sensitivity::raw(current_lsn.to_string()),
            ),
            (
                "last_archived_lsn".to_string(),
                Sensitivity::raw(last_archived_lsn.to_string()),
            ),
        ];
        if let Ok(backup) = &result {
            fields.push((
                "snapshot_id".to_string(),
                Sensitivity::raw(backup.snapshot_id.to_string()),
            ));
            fields.push((
                "uploaded".to_string(),
                Sensitivity::raw(backup.uploaded.to_string()),
            ));
            fields.push((
                "duration_ms".to_string(),
                Sensitivity::raw(backup.duration_ms.to_string()),
            ));
            fields.push((
                "snapshot_time".to_string(),
                Sensitivity::raw(backup.timestamp.to_string()),
            ));
        }
        let outcome = match &result {
            Ok(_) => Outcome::Allowed,
            Err(err) => crate::runtime::impl_core::control_event_outcome_for_error(err),
        };
        let reason = result.as_ref().err().map(|err| err.to_string());
        self.emit_control_event(
            EventKind::BackupRun,
            outcome,
            "backup_trigger",
            Some("backup:trigger".to_string()),
            reason,
            fields,
        )?;
        result
    }
}
