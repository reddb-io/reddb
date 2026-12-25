//! Runtime catalog / stats / maintenance accessors.
//!
//! Extracted verbatim from `impl_core.rs` (impl_core slice 8/10, issue #1629).
//! Houses connection `acquire`, `checkpoint`, the remote-write assertion,
//! `run_maintenance`, `scan_collection`, and the catalog /
//! attention-summary / `stats` readers.
use super::*;

fn runtime_pool_lock(runtime: &RedDBRuntime) -> std::sync::MutexGuard<'_, PoolState> {
    runtime
        .inner
        .pool
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn checkpoint_phase(started: std::time::Instant, phase: &'static str) {
    tracing::debug!(
        target: "reddb::checkpoint",
        phase,
        elapsed_ms = started.elapsed().as_millis() as u64,
        "checkpoint progress"
    );
}

/// How long a checkpoint waits for scans before it holds writers, when the
/// store sets no limit on how long a read may run. A scan that outlasts the
/// wait is waited for three more seconds with the writers held, and then its
/// table is published again. A checkpoint that may defer a table a scan
/// holds waits at most `DEFERRING_READER_PATIENCE` (see
/// `checkpoint_deferring_read_collections`).
const CHECKPOINT_READER_PATIENCE: std::time::Duration = std::time::Duration::from_secs(20);
/// The same for the last checkpoint of a planned stop, which has a deadline.
const STOP_READER_PATIENCE: std::time::Duration = std::time::Duration::from_secs(10);
/// What a checkpoint that may defer waits for scans, before it holds writers,
/// once the WAL has stayed uncut for long enough: well inside the 30 s an HTTP
/// handler gets by default.
const DEFERRING_READER_PATIENCE_DUE: std::time::Duration = std::time::Duration::from_secs(20);
/// A checkpoint that waited for scans for longer than this looks again which
/// tables it has to copy.
const PREPARED_AGAIN_AFTER: std::time::Duration = std::time::Duration::from_millis(250);
/// The longest pause between two attempts of a client's checkpoint to write a
/// table that an open cursor keeps from being written.
const CLIENT_CHECKPOINT_PAUSE_MAX: std::time::Duration = std::time::Duration::from_secs(5);

/// What a client is told whose checkpoint could not write every table.
pub(crate) fn checkpoint_incomplete(left_out: &[String]) -> String {
    format!(
        "checkpoint incomplete: statements still read {}. Every other collection is written, and the changes of these are safe in the log. Try again when the statements have ended",
        left_out.join(", ")
    )
}

/// The wait never exceeds this, whatever the read limit is.
const CHECKPOINT_READER_PATIENCE_MAX: std::time::Duration = std::time::Duration::from_secs(60);

impl RedDBRuntime {
    pub fn acquire(&self) -> RedDBResult<RuntimeConnection> {
        self.acquire_connection(true)
    }

    // Transport admission already bounds wire sessions. Share connection IDs
    // and rollback cleanup without imposing the embedded pool's separate cap.
    pub(crate) fn acquire_wire_connection(&self) -> RedDBResult<RuntimeConnection> {
        self.acquire_connection(false)
    }

    fn acquire_connection(&self, uses_pool_slot: bool) -> RedDBResult<RuntimeConnection> {
        let mut pool = self
            .inner
            .pool
            .lock()
            .map_err(|e| RedDBError::Internal(format!("connection pool lock poisoned: {e}")))?;
        if uses_pool_slot && pool.pooled_active >= self.inner.pool_config.max_connections {
            return Err(RedDBError::Internal(
                "connection pool exhausted".to_string(),
            ));
        }

        let id = if let Some(id) = pool.idle.pop() {
            id
        } else {
            let id = pool.next_id;
            pool.next_id += 1;
            id
        };
        pool.active += 1;
        if uses_pool_slot {
            pool.pooled_active += 1;
        }
        pool.total_checkouts += 1;
        drop(pool);

        // Issue #1245 — record the connection acquisition after releasing
        // the pool lock so the lock hold time is unchanged.
        self.inner.node_load_telemetry.record_connect();

        Ok(RuntimeConnection {
            background_tasks: self.background_tasks.clone(),
            id,
            uses_pool_slot,
            inner: Arc::clone(&self.inner),
        })
    }

    /// Publishes every change in the data file, whoever reads: what a
    /// snapshot, a backup or an export needs before the file is copied. Beside
    /// a scan that outlasts the patience, the writers wait until it ends.
    pub fn checkpoint(&self) -> RedDBResult<()> {
        self.checkpoint_projected(Default::default())
    }

    /// The checkpoint an operator or a client asks for: every change is to be
    /// in the data file, but no writer waits for a long scan (B-1063). It
    /// writes every table no scan holds, waits for the scans of the others
    /// beside the writers, and writes those once the scans end.
    ///
    /// Returns the tables that were still read when the time a request may
    /// take was nearly over. Their changes are in the WAL.
    pub(crate) fn checkpoint_for_client(&self) -> RedDBResult<Vec<String>> {
        if !self.reader_deferral_available() {
            return self.checkpoint().map(|()| Vec::new());
        }
        // Past its limit a request is answered without the names, and the
        // store counts as not ready until its work ends.
        let patience = self.execution_queue_timeout() / 6 * 5;
        let started = std::time::Instant::now();
        let mut pause = std::time::Duration::from_millis(100);
        loop {
            self.checkpoint_projected(crate::storage::unified::store::ReaderDeferral::Allowed)?;
            let store = self.inner.db.snapshot().store();
            let left_out = store.checkpoint_deferred_collections();
            if left_out.is_empty() {
                return Ok(left_out);
            }
            let waiting = std::time::Instant::now();
            store.await_scans_of(&left_out, patience.saturating_sub(started.elapsed()));
            // An open cursor keeps a table from being written too, and isn't
            // waited for above. Don't ask again without a pause.
            if waiting.elapsed() < pause {
                std::thread::sleep(pause.min(patience.saturating_sub(started.elapsed())));
                pause = (pause * 2).min(CLIENT_CHECKPOINT_PAUSE_MAX);
            }
            if started.elapsed() >= patience {
                return Ok(left_out);
            }
        }
    }

    /// `checkpoint_for_client`, with an error if a table was left out.
    pub(crate) fn checkpoint_for_client_or_error(&self) -> RedDBResult<()> {
        let left_out = self.checkpoint_for_client()?;
        if left_out.is_empty() {
            return Ok(());
        }
        Err(RedDBError::Engine(checkpoint_incomplete(&left_out)))
    }

    fn checkpoint_projected(
        &self,
        deferral: crate::storage::unified::store::ReaderDeferral,
    ) -> RedDBResult<()> {
        let started = std::time::Instant::now();
        self.checkpoint_and_publish_with(deferral, None)?;
        // A pressure flush may run synchronously inside INSERT. Never
        // rescan the growing table on every such flush.
        checkpoint_phase(started, "project_sql_tables");
        let store = self.inner.db.snapshot().store();
        let metadata_rev_before = store
            .get_collection("red.storage.metadata")
            .map(|manager| manager.checkpoint_revisions());
        self.project_sql_tables();
        checkpoint_phase(started, "sql_tables_complete");
        // `project_sql_tables()` persists disposable RDCC manifests into
        // `red.storage.metadata` after the data cut so it can bind the newly
        // sealed primary image. Flush that tiny metadata delta immediately so
        // `checkpoint()` returns with a clean, truncated WAL and catalog-owned
        // projection extents (`B-120`).
        let metadata_rev_after = store
            .get_collection("red.storage.metadata")
            .map(|manager| manager.checkpoint_revisions());
        if metadata_rev_after != metadata_rev_before {
            checkpoint_phase(started, "publish_sql_table_projections");
            // The readers were waited for above.
            self.checkpoint_local_metadata_cut(deferral.after_waiting())?;
        }
        Ok(())
    }

    /// Rewrite a paged append-only SQL collection as native compressed blocks.
    /// A hypertable additionally groups rows by its declared event-time chunk.
    pub fn compact_append_only_history(&self, collection: &str) -> RedDBResult<()> {
        self.check_write(super::write_gate::WriteKind::Maintenance)?;
        let contract = self
            .inner
            .db
            .snapshot()
            .collection_contract_arc(collection)
            .ok_or_else(|| RedDBError::NotFound(format!("collection '{collection}'")))?;
        if !contract.append_only
            || contract.declared_model != crate::catalog::CollectionModel::TABLE
            || crate::runtime::is_system_schema_name(&contract.name)
            || self.db().store().pager().is_none()
        {
            return Err(RedDBError::InvalidOperation(
                "row compaction requires a paged append-only SQL collection".into(),
            ));
        }
        self.checkpoint_and_publish(Some(&contract.name))
    }

    pub(super) fn checkpoint_and_publish(
        &self,
        repack_collection: Option<&str>,
    ) -> RedDBResult<()> {
        self.checkpoint_and_publish_with(Default::default(), repack_collection)
    }

    fn checkpoint_and_publish_with(
        &self,
        deferral: crate::storage::unified::store::ReaderDeferral,
        repack_collection: Option<&str>,
    ) -> RedDBResult<()> {
        // Local fsync always allowed — losing the lease shouldn't
        // prevent us from durably persisting what's already in memory.
        // The remote upload is the side-effect that risks clobbering a
        // peer's state, so it's behind the lease gate.
        self.checkpoint_local_with(deferral, repack_collection)?;
        if let Err(err) = self.assert_remote_write_allowed("checkpoint") {
            tracing::warn!(
                target: "reddb::serverless::lease",
                error = %err,
                "checkpoint: skipping remote upload — lease not held"
            );
            return Ok(());
        }
        self.publish_remote_snapshot()
    }

    /// A periodic maintenance checkpoint, as a scheduler asks for one
    /// (`POST /checkpoint` with `{"defer_read_collections": true}`). Unlike
    /// `checkpoint`, it may leave a large table a scan is reading where the
    /// previous checkpoint published it, instead of copying the whole table
    /// with every writer waiting: the table's changes stay in the WAL, which
    /// it then does not cut, and a later checkpoint writes them as a delta
    /// (bounds in `checkpoint_delta`). Returns the collections it deferred.
    ///
    /// Only a store nothing copies the data file of right after a checkpoint
    /// may do that: with a remote backend, a serverless WAL archive or a
    /// writer lease, the checkpoint is followed by a snapshot of that file,
    /// and this is the ordinary `checkpoint`: the answer is then `None`.
    pub fn checkpoint_deferring_read_collections(&self) -> RedDBResult<Option<Vec<String>>> {
        if !self.reader_deferral_available() {
            self.checkpoint()?;
            return Ok(None);
        }
        self.checkpoint_local_with(
            crate::storage::unified::store::ReaderDeferral::Allowed,
            None,
        )?;
        Ok(Some(
            self.inner
                .db
                .snapshot()
                .store()
                .checkpoint_deferred_collections(),
        ))
    }

    /// The WAL kept for tables left out is at its bound: this checkpoint
    /// writes every table, and the writers wait for the scans that hold one.
    /// Says so before they wait, and which tables and statements are to blame.
    fn report_scans_at_the_wal_bound(&self, store: &crate::storage::UnifiedStore) {
        let held = store.changed_collections_read_for(std::time::Duration::ZERO);
        if held.is_empty() {
            return;
        }
        let mut held: Vec<String> = held.into_iter().collect();
        held.sort();
        tracing::warn!(
            collections = ?held,
            wal_bytes = store.wal_bytes(),
            wal_bytes_max = store.reader_deferral_wal_bytes_max(),
            late_statements = ?self.execution_watchdog().overdue_statements(),
            "writers wait until the statements that read these collections end: the WAL kept for them is at its bound"
        );
    }

    /// Whether this store's checkpoints may ever defer a collection a reader
    /// holds: not when a snapshot of the data file follows them.
    pub(super) fn reader_deferral_available(&self) -> bool {
        self.inner.db.snapshot().remote_backend.is_none()
            && self.inner.db.snapshot().remote_backend_atomic.is_none()
            && self.serverless_wal_archive().is_none()
            && self.lease_lifecycle().is_none()
    }

    /// The last checkpoint of a planned stop. Clients are still connected, so
    /// a statement can hold a large table. The stop waits for it for a moment,
    /// before it holds the writers. A table that is still read then stays where
    /// the previous checkpoint published it, with its changes in the WAL, and
    /// the next start replays them. Copying the whole table instead kept a stop
    /// waiting for minutes (B-810). With a snapshot of the data file to follow,
    /// every change must be in that file, and the table is copied as before.
    pub(super) fn flush_local_for_shutdown(&self) -> Result<(), Box<dyn std::error::Error>> {
        let (deferral, patience) = if self.reader_deferral_available() {
            (
                crate::storage::unified::store::ReaderDeferral::Allowed,
                crate::storage::unified::store::DEFERRING_READER_PATIENCE,
            )
        } else {
            (Default::default(), STOP_READER_PATIENCE)
        };
        let db = self.db();
        db.store()
            .await_readers_of_changed_collections(patience, None)?;
        let _admission = self.index_store_ref().admit_checkpoint();
        db.flush_local_only_with(deferral)?;
        let deferred = db.store().checkpoint_deferred_collections();
        if !deferred.is_empty() {
            tracing::info!(
                target: "reddb::lifecycle",
                collections = ?deferred,
                "the stop left the changes of tables that are still read in the WAL; the next start replays them"
            );
        }
        Ok(())
    }

    pub(super) fn checkpoint_local(&self) -> RedDBResult<()> {
        self.checkpoint_local_with(Default::default(), None)
    }

    fn checkpoint_local_metadata_cut(
        &self,
        deferral: crate::storage::unified::store::ReaderDeferral,
    ) -> RedDBResult<()> {
        fn noop() {}
        self.checkpoint_local_with_options(deferral, None, true, noop as fn())
    }

    pub(super) fn checkpoint_local_with(
        &self,
        deferral: crate::storage::unified::store::ReaderDeferral,
        repack_collection: Option<&str>,
    ) -> RedDBResult<()> {
        fn noop() {}
        self.checkpoint_local_with_options(deferral, repack_collection, false, noop as fn())
    }

    /// How long a checkpoint waits for the scans of the tables it will write,
    /// before it holds the writers.
    fn reader_patience(
        &self,
        store: &crate::storage::UnifiedStore,
        deferral: crate::storage::unified::store::ReaderDeferral,
    ) -> std::time::Duration {
        // A read is stopped at the store's limit on its duration: a wait
        // a little longer than that outlasts every scan there is.
        let patience = self
            .resource_limits()
            .max_query_duration
            .filter(|limit| !limit.is_zero())
            .map_or(CHECKPOINT_READER_PATIENCE, |limit| {
                (limit + std::time::Duration::from_secs(2))
                    .clamp(CHECKPOINT_READER_PATIENCE, CHECKPOINT_READER_PATIENCE_MAX)
            });
        // A checkpoint that can leave a scanned table for later waits for
        // a short scan, which costs nothing, and defers a long one, until
        // the WAL has stayed uncut for long enough.
        if store.checkpoint_may_defer_without_waiting(deferral) {
            patience.min(crate::storage::unified::store::DEFERRING_READER_PATIENCE)
        } else if deferral != crate::storage::unified::store::ReaderDeferral::Never {
            // Asked for over HTTP, whose handlers are cut at 30 s by
            // default: past that the request answers 503 and the store
            // reports itself not ready until the checkpoint ends.
            patience.min(DEFERRING_READER_PATIENCE_DUE)
        } else {
            patience
        }
    }

    /// `deferral`: see `checkpoint_deferring_read_collections`.
    ///
    /// When `is_volume_delta` is `true` (a background or inline volume-only
    /// delta checkpoint), skip eager hypertable columnar chunk sealing and
    /// whole-table sealed-projection revalidation: unsealed chunks remain exact
    /// via the row store, and `SqlProjection` already fails closed whenever
    /// `backing_revision` / `checkpoint_revisions` advance (`B-78d`).
    ///
    /// `on_cut_complete` runs immediately inside `finish_cut()` right after the
    /// paged snapshot cut commits and `vault_publication_lock` is released —
    /// BEFORE post-cut cleanup (`drop(retired_btrees)`, revalidation, memory
    /// accounting refresh, allocator trim) — so writers waiting on an in-flight
    /// volume-delta handoff unblock without stalling behind post-cut work.
    pub(super) fn checkpoint_local_with_options(
        &self,
        deferral: crate::storage::unified::store::ReaderDeferral,
        repack_collection: Option<&str>,
        is_volume_delta: bool,
        on_cut_complete: impl FnOnce(),
    ) -> RedDBResult<()> {
        let started = std::time::Instant::now();
        if !is_volume_delta {
            checkpoint_phase(started, "seal_hypertable_chunks");
            self.seal_hypertable_chunks_for_checkpoint(
                self.inner.checkpoint_columnar_emission_budget_chunks,
            )?;
        }
        let store = self.inner.db.snapshot().store();
        let accounting = self.memory_accounting();
        let staging_budget = accounting
            .working_set_target((accounting.budget().resolved_bytes / 16).min(32 * 1024 * 1024))
            as usize;
        // A copy is staged in durable batches so that other statements commit
        // between them. A caller that already holds the publication lock (a
        // checkpoint taken at the start of a statement) leaves them no gap:
        // the staged copy of a 362,000-row table then held every reader and
        // writer of the store for minutes, at about nine fsyncs per 512 rows,
        // and began again after each restart. The checkpoint's own copy is
        // the same wait and many times shorter.
        let mut waited_for_readers = std::time::Duration::ZERO;
        let mut read_all_along = std::collections::HashSet::new();
        let staged = if repack_collection.is_some()
            || store.vault_publication_lock.is_owned_by_current_thread()
        {
            None
        } else {
            // A checkpoint that may leave a scanned table for later does not
            // copy it either. One that may not has to write the table in any
            // case, and does it beside the writers whoever reads (B-1044).
            if store.may_defer_for_reader(deferral) {
                checkpoint_phase(started, "wait_for_readers_to_copy");
                let waiting = std::time::Instant::now();
                read_all_along =
                    store.changed_collections_read_for(self.reader_patience(&store, deferral));
                waited_for_readers = waiting.elapsed();
            }
            let staged = self.try_reserve_query_buffer(staging_budget);
            if staged.is_none() {
                let limit = accounting.budget().resolved_bytes;
                tracing::info!(
                    asked_bytes = staging_budget,
                    free_bytes = limit.saturating_sub(accounting.total_used_bytes()),
                    limit_bytes = limit,
                    "checkpoint copies no collection beside the writers: not enough free memory"
                );
            }
            staged
        };
        checkpoint_phase(started, "prepare_primary");
        let (mut prepared, mut reservation) = match staged {
            Some(guard) => (
                store.prepare_paced_primary(staging_budget, &read_all_along)?,
                Some(guard),
            ),
            None => (None, None),
        };
        // Scans of the tables this checkpoint will write are waited for here,
        // while nobody waits on the checkpoint. A caller that already holds
        // the publication lock has others waiting on it and does not wait.
        if !store.vault_publication_lock.is_owned_by_current_thread() {
            let patience = self.reader_patience(&store, deferral);
            loop {
                checkpoint_phase(started, "wait_for_readers");
                let waiting = std::time::Instant::now();
                store.await_readers_of_changed_collections(
                    patience.saturating_sub(waited_for_readers),
                    prepared.as_mut(),
                )?;
                let waited = waiting.elapsed();
                waited_for_readers += waited;
                // The changes to a table fitted a delta before this wait and
                // may not any more. Its copy is made here then, not with the
                // writers waiting. An existing copy was kept up to date.
                if waited < PREPARED_AGAIN_AFTER
                    || reservation.is_none()
                    || prepared
                        .as_ref()
                        .is_some_and(|prepared| prepared.has_copies())
                {
                    break;
                }
                checkpoint_phase(started, "prepare_primary_again");
                // No copy of a table that this checkpoint will leave out.
                let read_all_along = if store.may_defer_for_reader(deferral.after_waiting()) {
                    store.changed_collections_read_for(std::time::Duration::ZERO)
                } else {
                    Default::default()
                };
                prepared = store.prepare_paced_primary(staging_budget, &read_all_along)?;
            }
        }
        if prepared.is_none() {
            drop(reservation.take());
        }
        // The readers had their time. From here on the writers wait, and a
        // scan that goes on, or one that begins now, must not decide for how
        // long.
        let deferral = deferral.after_waiting();
        if deferral == crate::storage::unified::store::ReaderDeferral::Allowed
            && !store.may_defer_for_reader(deferral)
        {
            self.report_scans_at_the_wal_bound(&store);
        }
        // Statements that would change rows wait outside from here on: one
        // that waited inside, on the fence, kept its table's readers scanning.
        checkpoint_phase(started, "wait_for_admission");
        let _admission = self.index_store_ref().admit_checkpoint();
        checkpoint_phase(started, "wait_for_publication");
        let already_owned = store.vault_publication_lock.is_owned_by_current_thread();
        let lock_wait_started = std::time::Instant::now();
        let publication = store.vault_publication_lock.lock();
        let lock_wait_us = lock_wait_started.elapsed().as_micros() as u64;
        let lock_hold_started = std::time::Instant::now();
        checkpoint_phase(started, "snapshot_indexes");
        let btree_checkpoint = self.index_store_ref().paged_btree_checkpoint();
        // Collections created since startup need the compact visibility
        // inventory before their first resident-to-disk publication too.
        checkpoint_phase(started, "prepare_paged_counts");
        self.prepare_paged_counts()?;
        checkpoint_phase(started, "persist_probabilistic_snapshots");
        self.persist_probabilistic_snapshots()?;
        let checkpoint_lsn = self.replication_commit_lsn();
        checkpoint_phase(started, "persist_data");
        let mut on_cut_complete = Some(on_cut_complete);
        self.inner
            .db
            .snapshot()
            .flush_local_after_runtime_snapshots(
                prepared.as_ref(),
                deferral,
                repack_collection,
                || {
                    // Rows the checkpoint deferred keep their resident index
                    // entries: their postings were not published.
                    let deferred = self.inner.db.snapshot().store().checkpoint_deferred_rows();
                    let retired_btrees = btree_checkpoint.publish(&deferred);
                    self.index_store_ref().hash.clear_paged_retired(&deferred);
                    self.inner.probabilistic.replayed_names.lock().clear();
                    publication.unlock_fair();
                    if !already_owned {
                        store.record_publication_lock_timings(
                            lock_wait_us,
                            lock_hold_started.elapsed().as_micros() as u64,
                        );
                    }
                    if let Some(callback) = on_cut_complete.take() {
                        callback();
                    }
                    drop(retired_btrees);
                    checkpoint_phase(started, "publish_catalog");
                    #[cfg(test)]
                    checkpoint_cut_test::after_data_cut();
                },
            )
            .map_err(|err| {
                // Issue #205 — local flush failure is a CheckpointFailed
                // operator-grade event. The local-flush path also covers
                // the WAL fsync we depend on, so a failure here doubles as
                // the WalFsyncFailed signal for the runtime entry point.
                let msg = err.to_string();
                crate::telemetry::operator_event::OperatorEvent::CheckpointFailed {
                    lsn: 0,
                    error: msg.clone(),
                }
                .emit_global();
                crate::telemetry::operator_event::OperatorEvent::WalFsyncFailed {
                    path: "<flush_local_only>".to_string(),
                    error: msg.clone(),
                }
                .emit_global();
                RedDBError::Engine(msg)
            })?;
        self.inner
            .checkpoint_projection_stats
            .record_checkpoint(checkpoint_lsn, started.elapsed().as_millis() as u64);
        // Under bounded disk residency, once a collection has paged backing its
        // authoritative KV tags live in persisted entity metadata on disk; shed
        // its resident `kv_tag_index` mirror so tagged >RAM KV loads stay
        // strictly bounded (`B-46`).
        if store.config().resident_memory_bytes_max.is_some() && !self.inner.kv_tag_index.is_empty()
        {
            for name in store.list_collections() {
                if store
                    .get_collection(&name)
                    .is_some_and(|manager| manager.has_backing())
                {
                    self.inner.kv_tag_index.clear_collection(&name);
                }
            }
        }
        // The primary digest is available only after the data cut. Publish
        // newly verified seals once on explicit/periodic/pressure checkpoints,
        // never during open, on a cache hit, or on a hot-path volume delta
        // (where `SqlProjection` already fails closed on `backing_revision`
        // drift, avoiding O(N^2) whole-table scans under streaming writes).
        if !is_volume_delta && self.revalidate_sealed_projections() {
            if self.inner.db.snapshot().is_paged()
                && store.checkpoint_deferred_collections().is_empty()
            {
                // Flush the updated physical metadata in one clean paged cut
                // so `checkpoint()` never leaves a trailing metadata WAL record
                // behind after truncating the WAL (`B-120`).
                self.checkpoint_local_metadata_cut(deferral)?;
            } else {
                self.db()
                    .persist_metadata()
                    .map_err(|err| RedDBError::Engine(err.to_string()))?;
            }
        }
        checkpoint_phase(started, "complete");
        Ok(())
    }

    /// Guard remote mutations on replication role and writer lease.
    /// With a backend configured, replicas cannot publish and other nodes
    /// require a `NotRequired` or `Held` lease state. Local checkpoints can
    /// still finish when this guard returns `RedDBError::ReadOnly`.
    pub(crate) fn assert_remote_write_allowed(&self, action: &str) -> RedDBResult<()> {
        if self.inner.db.snapshot().remote_backend.is_none() {
            return Ok(());
        }
        if matches!(
            self.inner.write_gate.role(),
            crate::replication::ReplicationRole::Replica { .. }
        ) {
            return Err(RedDBError::ReadOnly(format!(
                "replica cannot publish remote data — {action} blocked"
            )));
        }
        match self.inner.write_gate.lease_state() {
            crate::runtime::write_gate::LeaseGateState::NotHeld => {
                self.inner.audit_log.record(
                    action,
                    "system",
                    "remote_backend",
                    "err: writer lease not held",
                    crate::json::Value::Null,
                );
                Err(RedDBError::ReadOnly(format!(
                    "writer lease not held — {action} blocked (serverless fence)"
                )))
            }
            _ => Ok(()),
        }
    }

    pub(super) fn publish_remote_snapshot(&self) -> RedDBResult<()> {
        self.assert_remote_write_allowed("snapshot publication")?;
        if let Some(archive) = self.serverless_wal_archive() {
            return archive.publish_generation(self);
        }
        if let Some(lifecycle) = self.lease_lifecycle() {
            let store = self.inner.db.snapshot().store();
            // Other snapshot entrypoints already hold this reentrant lock.
            // Keep a consistent publication -> lease transition lock order.
            let _publication = store.vault_publication_lock.lock();
            if lifecycle.publish_snapshot(|| self.capture_serverless_snapshot())? {
                return Ok(());
            }
        }
        if self.inner.db.snapshot().is_paged()
            && self.inner.db.snapshot().remote_backend.is_some()
            && self.inner.db.snapshot().remote_key.is_some()
        {
            // Native writers hold a lifetime file lock. Copy through the
            // pager's own handle before handing the checkpoint to a backend.
            let snapshot = self.capture_serverless_snapshot()?;
            self.assert_remote_write_allowed("checkpoint upload")?;
            return self
                .inner
                .db
                .snapshot()
                .upload_checkpoint_to_remote_backend(snapshot.path())
                .map_err(|err| RedDBError::Engine(err.to_string()));
        }
        self.inner
            .db
            .snapshot()
            .upload_to_remote_backend()
            .map_err(|err| RedDBError::Engine(err.to_string()))
    }

    pub(crate) fn capture_serverless_snapshot(
        &self,
    ) -> RedDBResult<reddb_file::ServerlessWriterLeaseTempFile> {
        use reddb_file::VfsFile;
        use std::io::Write;
        let store = self.inner.db.snapshot().store();
        let _publication = store.vault_publication_lock.lock();
        self.checkpoint_local()?;
        let snapshot = reddb_file::ServerlessWriterLeaseTempFile::new("snapshot-payload");
        if let Some(pager) = store.pager() {
            // Use the pager's own handle: Windows excludes reads through any
            // second handle while the native writer owns the file lock.
            pager
                .with_file(|source| -> std::io::Result<()> {
                    let mut output = std::fs::File::create(snapshot.path())?;
                    source.seek(std::io::SeekFrom::Start(0))?;
                    let mut buffer = [0u8; 65536];
                    loop {
                        let count = source.read(&mut buffer)?;
                        if count == 0 {
                            break;
                        }
                        output.write_all(&buffer[..count])?;
                    }
                    output.sync_all()
                })
                .map_err(|err| RedDBError::Internal(err.to_string()))?
                .map_err(|err| RedDBError::Internal(err.to_string()))?;
        } else {
            let db = self.db();
            let path = db.path().ok_or_else(|| {
                RedDBError::InvalidOperation(
                    "serverless snapshots require persistent local storage".into(),
                )
            })?;
            std::fs::copy(path, snapshot.path())
                .map_err(|err| RedDBError::Internal(err.to_string()))?;
        }
        Ok(snapshot)
    }

    pub fn run_maintenance(&self) -> RedDBResult<()> {
        self.inner
            .db
            .snapshot()
            .run_maintenance()
            .map_err(|err| RedDBError::Internal(err.to_string()))
    }

    pub fn scan_collection(
        &self,
        collection: &str,
        cursor: Option<ScanCursor>,
        limit: usize,
    ) -> RedDBResult<ScanPage> {
        use reddb_rql::ast::PolicyAction;

        self.check_collection_privilege(PolicyAction::Select, collection)?;
        let denied = self.check_whole_rows(collection)?;
        let _masking_guard = super::masking::ActiveMaskingGuard::enter(self);
        let store = self.inner.db.snapshot().store();
        let manager = store
            .get_collection(collection)
            .ok_or_else(|| RedDBError::NotFound(collection.to_string()))?;

        let offset = cursor.map(|cursor| cursor.offset).unwrap_or(0);
        let limit = limit.max(1);
        let read_bytes = usize::try_from(self.memory_budget().resolved_bytes / 16)
            .unwrap_or(usize::MAX)
            .clamp(1, 16 * 1024 * 1024);
        let (snapshot, _retention) = self.native_read_snapshot()?;
        let _snapshot_guard = super::impl_core::CurrentSnapshotGuard::install(snapshot.clone());
        let _row_policies = self.prepare_entity_policies(collection, &[PolicyAction::Select])?;
        let (total, items) = manager.try_page_in_id_order_where_at_snapshot(
            Some(&snapshot),
            offset,
            limit,
            read_bytes,
            |entity| {
                crate::runtime::rls_injection::admitted(
                    crate::runtime::rls_injection::entity_passes_rls_action(
                        self,
                        collection,
                        PolicyAction::Select,
                        entity,
                    ),
                )
            },
        )?;
        let end = total.min(offset.saturating_add(limit));
        let next = (end < total).then_some(ScanCursor { offset: end });
        let schema = manager.column_schema();
        if let Some(denied) = &denied {
            for entity in &items {
                denied.check_entity(entity, schema.as_deref().map(Vec::as_slice))?;
            }
        }
        let items = items
            .into_iter()
            .map(|entity| {
                super::masking::mask_entity_owned(
                    collection,
                    entity,
                    schema.as_deref().map(Vec::as_slice),
                )
            })
            .collect();

        Ok(ScanPage {
            collection: collection.to_string(),
            items,
            next,
            total,
        })
    }

    pub fn get_collection_entity(
        &self,
        collection: &str,
        id: crate::storage::EntityId,
    ) -> RedDBResult<Option<crate::storage::UnifiedEntity>> {
        self.get_collection_entity_for_action(collection, id, reddb_rql::ast::PolicyAction::Select)
    }

    pub(crate) fn get_collection_entity_for_action(
        &self,
        collection: &str,
        id: crate::storage::EntityId,
        action: reddb_rql::ast::PolicyAction,
    ) -> RedDBResult<Option<crate::storage::UnifiedEntity>> {
        self.check_collection_privilege(action, collection)?;
        let mask_output = action == reddb_rql::ast::PolicyAction::Select;
        // Only a read hands out the row. A write looks at it to change it.
        let denied = match mask_output {
            true => self.check_whole_rows(collection)?,
            false => None,
        };
        let _masking_guard = mask_output.then(|| super::masking::ActiveMaskingGuard::enter(self));
        let store = self.inner.db.snapshot().store();
        let Some(manager) = store.get_collection(collection) else {
            return Ok(None);
        };
        let (snapshot, _retention) = self.native_read_snapshot()?;
        let _snapshot_guard = super::impl_core::CurrentSnapshotGuard::install(snapshot.clone());
        let read_bytes = usize::try_from(self.memory_budget().resolved_bytes / 16)
            .unwrap_or(usize::MAX)
            .clamp(1, 16 * 1024 * 1024);
        let mut entity = manager.try_get(id, read_bytes)?.filter(|candidate| {
            candidate.logical_id() == id
                && super::impl_core::entity_visible_with_context(Some(&snapshot), candidate)
        });
        // Public IDs are logical identities. A direct physical lookup can
        // return a superseded version or miss the version visible to a reader.
        if entity.is_none() {
            manager.try_for_each_entity(read_bytes, |candidate| {
                if candidate.logical_id() == id
                    && super::impl_core::entity_visible_with_context(Some(&snapshot), candidate)
                    && entity.as_ref().is_none_or(|selected: &UnifiedEntity| {
                        (candidate.xmin, candidate.id) > (selected.xmin, selected.id)
                    })
                {
                    entity = Some(candidate.clone());
                }
                true
            })?;
        }
        manager.restore_owned_row_schemas(entity.iter_mut());
        let entity = match entity {
            Some(entity)
                if crate::runtime::rls_injection::entity_passes_rls_action(
                    self, collection, action, &entity,
                )? =>
            {
                Some(entity)
            }
            _ => None,
        };
        let schema = manager.column_schema();
        if let (Some(denied), Some(entity)) = (&denied, &entity) {
            denied.check_entity(entity, schema.as_deref().map(Vec::as_slice))?;
        }
        Ok(entity.map(|entity| {
            if mask_output {
                super::masking::mask_entity_owned(
                    collection,
                    entity,
                    schema.as_deref().map(Vec::as_slice),
                )
            } else {
                entity
            }
        }))
    }

    pub(crate) fn native_read_snapshot(
        &self,
    ) -> RedDBResult<(
        super::impl_core::SnapshotContext,
        crate::storage::transaction::snapshot::SnapshotRetentionGuard,
    )> {
        let state = &self.inner.transaction_state;
        let manager = state.snapshot_manager();
        if let Some(context) = super::impl_core::capture_current_snapshot()
            .filter(|context| Arc::ptr_eq(&context.manager, &manager))
        {
            let (_, retention) = manager.retain_snapshot(context.snapshot.clone());
            return Ok((context, retention));
        }
        let connection_id = super::impl_core::current_connection_id();
        let store = self.inner.db.snapshot().store();
        let uses_vcs = self.vcs_has_versioned_collections()?;
        let _publication = uses_vcs.then(|| store.vault_publication_lock.lock());
        let (snapshot, retention) = state.retained_current_snapshot(connection_id);
        let branch = if uses_vcs {
            self.vcs_branch_read_view(&snapshot, None)?
        } else {
            None
        };
        let context = state.context(connection_id);
        Ok((
            super::impl_core::SnapshotContext {
                branch,
                snapshot,
                manager,
                own_xids: self.own_transaction_xids(),
                requires_index_fallback: true,
                hidden_writers_only: false,
                serializable_reader: context
                    .filter(|context| {
                        context.isolation
                            == crate::storage::transaction::IsolationLevel::Serializable
                    })
                    .map(|context| context.xid),
            },
            retention,
        ))
    }

    /// Whether a listing may name `collection` to the current caller: only if
    /// that caller could read it, the rule `red.collections` follows.
    pub(crate) fn caller_may_list_collection(&self, collection: &str) -> bool {
        super::red_schema::catalog_collection_visible(
            self,
            super::execution_context::current_tenant().as_deref(),
            collection,
        )
    }

    /// Drop the entries of collections the current caller may not read.
    /// Entries without a collection describe the database and stay.
    pub(crate) fn retain_listable<T>(
        &self,
        items: &mut Vec<T>,
        collection: impl Fn(&T) -> Option<&str>,
    ) {
        items.retain(|item| {
            collection(item).is_none_or(|collection| self.caller_may_list_collection(collection))
        });
    }

    /// Whether the current caller may see how the whole database is laid out
    /// on disk: the server itself or an administrator outside any tenant.
    pub(crate) fn caller_is_platform_admin(&self) -> bool {
        super::authz::privilege::caller_is_platform_admin()
    }

    /// Drop the counts of collections of which the caller reads only a part of
    /// the rows, and the totals that hold them.
    pub(crate) fn leave_out_row_counts(&self, catalog: &mut CatalogModelSnapshot) {
        use crate::catalog::COUNT_LEFT_OUT;
        for item in &mut catalog.collections {
            if !super::rls_injection::caller_reads_a_part(self, &item.name) {
                continue;
            }
            item.entities = COUNT_LEFT_OUT;
            item.cross_refs = COUNT_LEFT_OUT;
            if let Some(stats) = catalog.summary.stats_by_collection.get_mut(&item.name) {
                stats.entities = COUNT_LEFT_OUT;
                stats.cross_refs = COUNT_LEFT_OUT;
            }
            catalog.summary.total_entities = COUNT_LEFT_OUT;
        }
        self.leave_out_index_counts(&mut catalog.declared_indexes);
        self.leave_out_index_counts(&mut catalog.operational_indexes);
    }

    /// The same for the entries of indexes.
    pub(crate) fn leave_out_index_counts(&self, indexes: &mut [crate::PhysicalIndexState]) {
        for index in indexes {
            if index
                .collection
                .as_deref()
                .is_some_and(|name| super::rls_injection::caller_reads_a_part(self, name))
            {
                index.entries = crate::catalog::COUNT_LEFT_OUT;
            }
        }
    }

    /// [`Self::catalog`] limited to what the current caller may read, with the
    /// totals of that part.
    pub(crate) fn catalog_for_caller(&self) -> CatalogModelSnapshot {
        let mut catalog = self.catalog();
        if self.caller_is_platform_admin() {
            return catalog;
        }
        let total = catalog.collections.len();
        self.retain_listable(&mut catalog.collections, |item| Some(item.name.as_str()));
        if catalog.collections.len() == total {
            self.leave_out_row_counts(&mut catalog);
            return catalog;
        }
        let visible = catalog
            .collections
            .iter()
            .map(|item| item.name.clone())
            .collect::<std::collections::HashSet<_>>();
        let shown =
            |collection: Option<&str>| collection.is_some_and(|name| visible.contains(name));

        catalog
            .summary
            .stats_by_collection
            .retain(|name, _| visible.contains(name));
        catalog.summary.total_collections = visible.len();
        catalog.summary.total_entities = catalog
            .summary
            .stats_by_collection
            .values()
            .map(|stats| stats.entities)
            .sum();
        catalog.indices = Default::default();
        for indexes in [
            &mut catalog.declared_indexes,
            &mut catalog.operational_indexes,
        ] {
            indexes.retain(|index| shown(index.collection.as_deref()));
        }
        catalog
            .index_statuses
            .retain(|status| shown(status.collection.as_deref()));

        // A projection reads its source and a job reads its projection.
        catalog
            .graph_projection_statuses
            .retain(|status| shown(status.source.as_deref()));
        for projections in [
            &mut catalog.declared_graph_projections,
            &mut catalog.operational_graph_projections,
        ] {
            projections.retain(|projection| shown(Some(projection.source.as_str())));
        }
        let projections = catalog
            .graph_projection_statuses
            .iter()
            .map(|status| status.name.clone())
            .collect::<std::collections::HashSet<_>>();
        let runs_on_shown =
            |projection: Option<&str>| projection.is_some_and(|name| projections.contains(name));
        for jobs in [
            &mut catalog.declared_analytics_jobs,
            &mut catalog.operational_analytics_jobs,
        ] {
            jobs.retain(|job| runs_on_shown(job.projection.as_deref()));
        }
        catalog
            .analytics_job_statuses
            .retain(|status| runs_on_shown(status.projection.as_deref()));

        let indexes = &catalog.index_statuses;
        catalog.queryable_index_count = indexes.iter().filter(|item| item.queryable).count();
        catalog.indexes_requiring_rebuild_count =
            indexes.iter().filter(|item| item.requires_rebuild).count();
        let projections = &catalog.graph_projection_statuses;
        catalog.queryable_graph_projection_count =
            projections.iter().filter(|item| item.queryable).count();
        catalog.graph_projections_requiring_rematerialization_count = projections
            .iter()
            .filter(|item| item.requires_rematerialization)
            .count();
        let jobs = &catalog.analytics_job_statuses;
        catalog.executable_analytics_job_count = jobs.iter().filter(|item| item.executable).count();
        catalog.analytics_jobs_requiring_rerun_count =
            jobs.iter().filter(|item| item.requires_rerun).count();
        self.leave_out_row_counts(&mut catalog);
        catalog
    }

    pub fn catalog(&self) -> CatalogModelSnapshot {
        let db = self.inner.db.snapshot();
        db.stored_catalog_model_snapshot().unwrap_or_else(|error| {
            tracing::warn!(%error, "the settings of the queues cannot be read");
            db.catalog_model_snapshot()
        })
    }

    /// Fallible catalog for disk-resident databases. The decode workspace shares
    /// query admission with concurrent reads and is released on every error.
    pub fn try_catalog(&self) -> RedDBResult<CatalogModelSnapshot> {
        if self
            .inner
            .db
            .snapshot()
            .store()
            .config()
            .resident_memory_bytes_max
            .is_none()
        {
            return Ok(self.inner.db.snapshot().stored_catalog_model_snapshot()?);
        }
        let read_bytes = usize::try_from(self.memory_budget().resolved_bytes / 16)
            .unwrap_or(usize::MAX)
            .clamp(1, 16 * 1024 * 1024);
        let _scratch = self
            .try_reserve_query_buffer(read_bytes * 2)
            .ok_or_else(|| {
                self.memory_accounting().record_admission_denied();
                RedDBError::MaterializationLimitExceeded {
                    executor: "catalog",
                    limit: usize::try_from(self.memory_budget().resolved_bytes)
                        .unwrap_or(usize::MAX),
                    current: usize::try_from(self.memory_accounting().total_used_bytes())
                        .unwrap_or(usize::MAX)
                        .saturating_add(1),
                }
            })?;
        Ok(self
            .inner
            .db
            .snapshot()
            .try_catalog_model_snapshot(read_bytes)?)
    }

    /// Fallible catalog inventory, optionally scoped to known collection
    /// names. This keeps `red.collections` queries from decoding collection
    /// payloads they do not project, and filtered ones from touching
    /// unrelated collections at all.
    pub(crate) fn try_catalog_for_collections(
        &self,
        collection_names: Option<&std::collections::HashSet<String>>,
        observe_legacy_payloads: bool,
    ) -> RedDBResult<CatalogModelSnapshot> {
        if self
            .inner
            .db
            .snapshot()
            .store()
            .config()
            .resident_memory_bytes_max
            .is_none()
        {
            return Ok(self
                .inner
                .db
                .snapshot()
                .try_catalog_model_snapshot_for_collections(
                    collection_names,
                    observe_legacy_payloads,
                    usize::MAX,
                )?);
        }
        let read_bytes = usize::try_from(self.memory_budget().resolved_bytes / 16)
            .unwrap_or(usize::MAX)
            .clamp(1, 16 * 1024 * 1024);
        let _scratch = self
            .try_reserve_query_buffer(read_bytes * 2)
            .ok_or_else(|| {
                self.memory_accounting().record_admission_denied();
                RedDBError::MaterializationLimitExceeded {
                    executor: "catalog",
                    limit: usize::try_from(self.memory_budget().resolved_bytes)
                        .unwrap_or(usize::MAX),
                    current: usize::try_from(self.memory_accounting().total_used_bytes())
                        .unwrap_or(usize::MAX)
                        .saturating_add(1),
                }
            })?;
        Ok(self
            .inner
            .db
            .snapshot()
            .try_catalog_model_snapshot_for_collections(
                collection_names,
                observe_legacy_payloads,
                read_bytes,
            )?)
    }

    pub fn catalog_consistency_report(&self) -> crate::catalog::CatalogConsistencyReport {
        crate::catalog::consistency_report(&self.catalog_for_caller())
    }

    pub fn catalog_attention_summary(&self) -> CatalogAttentionSummary {
        crate::catalog::attention_summary(&self.catalog_for_caller())
    }

    pub fn collection_attention(&self) -> Vec<CollectionDescriptor> {
        crate::catalog::collection_attention(&self.catalog_for_caller())
    }

    pub fn index_attention(&self) -> Vec<CatalogIndexStatus> {
        crate::catalog::index_attention(&self.catalog_for_caller())
    }

    pub fn graph_projection_attention(&self) -> Vec<CatalogGraphProjectionStatus> {
        crate::catalog::graph_projection_attention(&self.catalog_for_caller())
    }

    pub fn analytics_job_attention(&self) -> Vec<CatalogAnalyticsJobStatus> {
        crate::catalog::analytics_job_attention(&self.catalog_for_caller())
    }

    /// [`Self::stats`] for the current caller: the totals of all tenants are
    /// left out for a caller who belongs to one.
    pub(crate) fn stats_for_caller(&self) -> RuntimeStats {
        let mut stats = self.stats();
        if super::authz::privilege::caller_has_tenant() {
            stats.store.total_entities = crate::catalog::COUNT_LEFT_OUT;
            stats.store.cross_ref_count = crate::catalog::COUNT_LEFT_OUT;
        }
        stats
    }

    pub fn stats(&self) -> RuntimeStats {
        let pool = runtime_pool_lock(self);
        RuntimeStats {
            active_connections: pool.active,
            idle_connections: pool.idle.len(),
            total_checkouts: pool.total_checkouts,
            paged_mode: self.inner.db.snapshot().is_paged(),
            started_at_unix_ms: self.inner.started_at_unix_ms,
            store: self.inner.db.snapshot().stats(),
            system: SystemInfo::collect(),
            result_blob_cache: self.inner.result_blob_cache.stats(),
            kv: self.inner.kv_stats.snapshot(),
            metrics_ingest: self.inner.metrics_ingest_stats.snapshot(),
        }
    }
}

#[cfg(test)]
mod security_boundary_tests {
    use super::*;
    use crate::application::entity::{DeleteEntityInput, PatchEntityInput};
    use crate::application::ports::RuntimeEntityPort;
    use crate::auth::Role;
    use crate::runtime::execution_context::{with_snapshot_bundle, SnapshotBundle};
    use crate::storage::{EntityData, UnifiedEntity};
    use reddb_types::Value;

    fn text_field<'a>(entity: &'a UnifiedEntity, name: &str) -> Option<&'a str> {
        let EntityData::Row(row) = &entity.data else {
            return None;
        };
        let value = row
            .named
            .as_ref()
            .and_then(|named| named.get(name))
            .or_else(|| {
                row.schema.as_ref().and_then(|schema| {
                    schema
                        .iter()
                        .position(|column| column == name)
                        .and_then(|index| row.columns.get(index))
                })
            })?;
        match value {
            Value::Text(value) => Some(value.as_ref()),
            _ => None,
        }
    }

    #[test]
    fn typed_entity_boundary_filters_before_pagination_and_hides_foreign_ids() {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        runtime
            .execute_query(
                "CREATE TABLE docs (id INT, tenant_id TEXT, body TEXT) TENANT BY (tenant_id)",
            )
            .expect("tenant table");
        runtime
            .execute_query(
                "INSERT INTO docs (id, tenant_id, body) VALUES \
                 (1, 'acme', 'first'), (2, 'globex', 'hidden'), (3, 'acme', 'second')",
            )
            .expect("seed platform rows");

        let unfiltered = runtime
            .scan_collection("docs", None, 10)
            .expect("platform scan");
        let foreign_id = unfiltered
            .items
            .iter()
            .find(|entity| text_field(entity, "tenant_id") == Some("globex"))
            .map(|entity| entity.id)
            .expect("foreign row");

        let bundle = SnapshotBundle {
            anonymous: false,
            peer: Default::default(),
            snapshot: None,
            auth: Some(("alice".to_string(), Role::Write)),
            auth_principal: Some(crate::auth::UserId::scoped("acme", "alice")),
            tenant: Some("acme".to_string()),
        };
        with_snapshot_bundle(&bundle, || {
            let first = runtime
                .scan_collection("docs", None, 1)
                .expect("first visible page");
            assert_eq!(first.total, 2);
            assert_eq!(first.items.len(), 1);
            assert_eq!(text_field(&first.items[0], "tenant_id"), Some("acme"));
            assert_eq!(first.next, Some(ScanCursor { offset: 1 }));

            let second = runtime
                .scan_collection("docs", first.next, 1)
                .expect("second visible page");
            assert_eq!(second.total, 2);
            assert_eq!(second.items.len(), 1);
            assert_eq!(text_field(&second.items[0], "tenant_id"), Some("acme"));
            assert_eq!(second.next, None);

            assert!(runtime
                .get_collection_entity("docs", foreign_id)
                .expect("typed get")
                .is_none());
            assert!(matches!(
                runtime.patch_entity(PatchEntityInput {
                    collection: "docs".to_string(),
                    id: foreign_id,
                    payload: crate::json::Value::Object(Default::default()),
                    operations: Vec::new(),
                }),
                Err(crate::RedDBError::NotFound(_))
            ));
            let deleted = runtime
                .delete_entity(DeleteEntityInput {
                    collection: "docs".to_string(),
                    id: foreign_id,
                })
                .expect("typed delete");
            assert!(!deleted.deleted);
        });

        assert!(runtime.db().store().get("docs", foreign_id).is_some());
    }

    #[test]
    fn scan_collection_pages_the_mvcc_view_across_rollback() {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        runtime
            .execute_query("CREATE TABLE docs (id INT, body TEXT)")
            .expect("table");
        runtime
            .execute_query("INSERT INTO docs (id, body) VALUES (1, 'kept')")
            .expect("seed row");

        runtime.execute_query("BEGIN").expect("begin");
        runtime
            .execute_query("DELETE FROM docs WHERE id = 1")
            .expect("delete in transaction");
        let deleted = runtime
            .scan_collection("docs", None, 1)
            .expect("scan own transaction");
        assert_eq!(deleted.total, 0);
        assert!(deleted.items.is_empty());

        runtime.execute_query("ROLLBACK").expect("rollback");
        let restored = runtime
            .scan_collection("docs", None, 1)
            .expect("scan after rollback");
        assert_eq!(restored.total, 1);
        assert_eq!(restored.items.len(), 1);
        assert_eq!(text_field(&restored.items[0], "body"), Some("kept"));
        assert_eq!(restored.next, None);
    }

    #[test]
    fn typed_entity_boundary_uses_model_specific_rls_policies() {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        for query in [
            "CREATE GRAPH links",
            "INSERT INTO links NODE (label,node_type,visible) VALUES ('shown','Item',true)",
            "INSERT INTO links NODE (label,node_type,visible) VALUES ('hidden','Item',false)",
            "CREATE POLICY visible_nodes ON NODES OF links FOR SELECT USING (properties.visible=true)",
            "ALTER TABLE links ENABLE ROW LEVEL SECURITY",
            "CREATE DOCUMENT papers",
            "INSERT INTO papers DOCUMENT VALUES ({name:'shown',visible:true})",
            "INSERT INTO papers DOCUMENT VALUES ({name:'hidden',visible:false})",
            "CREATE POLICY visible_documents ON DOCUMENTS OF papers FOR SELECT USING (visible=true)",
            "ALTER TABLE papers ENABLE ROW LEVEL SECURITY",
        ] {
            runtime.execute_query(query).expect(query);
        }

        let bundle = SnapshotBundle {
            anonymous: false,
            peer: Default::default(),
            snapshot: None,
            auth: Some(("alice".to_string(), Role::Read)),
            auth_principal: Some(crate::auth::UserId::platform("alice")),
            tenant: None,
        };
        with_snapshot_bundle(&bundle, || {
            let nodes = runtime
                .scan_collection("links", None, 10)
                .expect("typed graph scan");
            assert_eq!(nodes.total, 1);
            assert_eq!(nodes.items.len(), 1);

            let documents = runtime
                .scan_collection("papers", None, 10)
                .expect("typed document scan");
            assert_eq!(documents.total, 1);
            assert_eq!(documents.items.len(), 1);
        });
    }

    #[test]
    fn b128_http_collection_reads_mask_fields_and_honor_unmask() {
        use crate::auth::{AuthConfig, AuthStore};
        use crate::server::RedDBServer;
        use std::io::{Read, Write};
        use std::net::{TcpListener, TcpStream};
        use std::sync::Arc;

        fn request(server: &RedDBServer, token: &str, path: &str) -> String {
            let listener = TcpListener::bind("127.0.0.1:0").expect("bind HTTP test listener");
            let address = listener.local_addr().expect("HTTP test address");
            let server = server.clone();
            let task = std::thread::spawn(move || server.serve_one_on(listener));
            let mut client = TcpStream::connect(address).expect("connect to HTTP test listener");
            let wire = format!(
                "GET {path} HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer {token}\r\nConnection: close\r\n\r\n"
            );
            client
                .write_all(wire.as_bytes())
                .expect("send HTTP request");
            let mut response = String::new();
            client
                .read_to_string(&mut response)
                .expect("read HTTP response");
            task.join()
                .expect("HTTP server join")
                .expect("serve HTTP request");
            assert!(
                response.starts_with("HTTP/1.1 200"),
                "collection read should succeed: {response}"
            );
            response
                .split_once("\r\n\r\n")
                .expect("HTTP response body")
                .1
                .to_string()
        }

        std::thread::Builder::new()
            .stack_size(16 * 1024 * 1024)
            .spawn(|| {
                let runtime = RedDBRuntime::in_memory().expect("runtime");
                runtime
                    .execute_query(
                        "CREATE TABLE b128_masked (id INTEGER PRIMARY KEY, secret TEXT MASKED WITH DEFAULT)",
                    )
                    .expect("masked table");
                runtime
                    .execute_query(
                        "INSERT INTO b128_masked (id, secret) VALUES (1, 'b128_secret_canary')",
                    )
                    .expect("seed secret");
                let id = runtime
                    .scan_collection("b128_masked", None, 1)
                    .expect("seeded row")
                    .items[0]
                    .id
                    .raw();
                let auth = Arc::new(AuthStore::new(AuthConfig {
                    enabled: true,
                    require_auth: true,
                    ..AuthConfig::default()
                }));
                let tokens: Vec<String> = [
                    ("b128_reader", Role::Read),
                    ("b128_writer", Role::Write),
                    ("b128_admin", Role::Admin),
                ]
                .into_iter()
                .map(|(name, role)| {
                    auth.create_user(name, "pw", role).expect("create user");
                    auth.create_api_key(name, "b128", role)
                        .expect("create API key")
                        .key
                })
                .collect();
                let server = RedDBServer::new(runtime.clone()).with_auth(auth);
                let paths = [
                    "/collections/b128_masked/scan".to_string(),
                    format!("/collections/b128_masked/entities/{id}"),
                ];

                for path in &paths {
                    for token in &tokens[..2] {
                        let body = request(&server, token, path);
                        assert!(!body.contains("b128_secret_canary"), "masked value leaked from {path}: {body}");
                        assert!(body.contains("****"), "masked value missing from {path}: {body}");
                    }
                    let admin = request(&server, &tokens[2], path);
                    assert!(admin.contains("b128_secret_canary"), "admin should see unmasked value: {admin}");
                }

                let admin_scope = SnapshotBundle {
                    anonymous: false,
                    peer: Default::default(),
                    snapshot: None,
                    auth: Some(("b128_admin".to_string(), Role::Admin)),
                    auth_principal: Some(crate::auth::UserId::platform("b128_admin")),
                    tenant: None,
                };
                with_snapshot_bundle(&admin_scope, || {
                    runtime
                        .execute_query("GRANT UNMASK ON TABLE b128_masked TO b128_reader")
                        .expect("grant unmask");
                });
                for path in &paths {
                    let body = request(&server, &tokens[0], path);
                    assert!(body.contains("b128_secret_canary"), "UNMASK grant should expose original value: {body}");
                }
                with_snapshot_bundle(&admin_scope, || {
                    runtime
                        .execute_query("REVOKE UNMASK ON TABLE b128_masked FROM b128_reader")
                        .expect("revoke unmask");
                });
                for path in &paths {
                    let body = request(&server, &tokens[0], path);
                    assert!(!body.contains("b128_secret_canary"), "revoked UNMASK should restore masking: {body}");
                }
            })
            .expect("spawn B-128 test")
            .join()
            .expect("B-128 test thread");
    }
}

#[cfg(test)]
pub(super) mod checkpoint_cut_test {
    use crate::{api::DurabilityMode, RedDBOptions, RedDBRuntime};
    use std::{cell::RefCell, path::Path, sync::mpsc, sync::Arc, thread, time::Duration};

    thread_local! {
        static CUT: RefCell<Option<(mpsc::Sender<()>, mpsc::Receiver<()>)>> = const { RefCell::new(None) };
    }

    pub(super) fn after_data_cut() {
        if let Some((ready, resume)) = CUT.take() {
            ready.send(()).unwrap();
            resume
                .recv_timeout(Duration::from_secs(30))
                .expect("resume metadata publication");
        }
    }

    pub(in crate::runtime) fn install_cut_barrier(
        ready: mpsc::Sender<()>,
        resume: mpsc::Receiver<()>,
    ) {
        CUT.with(|slot| *slot.borrow_mut() = Some((ready, resume)));
    }

    fn open(path: &Path) -> RedDBRuntime {
        RedDBRuntime::with_options(
            RedDBOptions::persistent(path)
                .with_memory_budget(64 * 1024 * 1024)
                .with_bounded_disk_residency(true)
                .with_durability_mode(DurabilityMode::Strict),
        )
        .unwrap()
    }

    #[test]
    fn cluster_delta_checkpoint_recovers_the_cut_and_a_later_commit() {
        use crate::runtime::memory_admission::CLUSTER_DELTA_ROWS;
        use crate::storage::unified::store::take_republished_collections;
        const CHILD: &str = "REDDB_TEST_CLUSTER_DELTA_PATH";
        let options = |path: &Path| {
            RedDBOptions::persistent(path)
                .with_storage_profile(crate::StorageDeployPreset::Cluster.selection())
                .unwrap()
                .with_durability_mode(DurabilityMode::WalDurableGrouped)
        };
        if let Some(path) = std::env::var_os(CHILD) {
            let db = RedDBRuntime::with_options(options(Path::new(&path))).unwrap();
            assert!(db.db().is_paged());
            db.execute_query("CREATE TABLE changes (id INTEGER PRIMARY KEY)")
                .unwrap();
            db.execute_query("INSERT INTO changes (id) VALUES (0)")
                .unwrap();
            db.checkpoint().unwrap();
            for start in (1..CLUSTER_DELTA_ROWS).step_by(512) {
                let values = (start..(start + 512).min(CLUSTER_DELTA_ROWS))
                    .map(|id| format!("({id})"))
                    .collect::<Vec<_>>()
                    .join(",");
                db.execute_query(&format!("INSERT INTO changes (id) VALUES {values}"))
                    .unwrap();
            }
            assert!(!db
                .checkpoint_cluster_delta(CLUSTER_DELTA_ROWS, &mut None, || None)
                .unwrap());
            db.execute_query(&format!(
                "INSERT INTO changes (id) VALUES ({CLUSTER_DELTA_ROWS})"
            ))
            .unwrap();
            let (ready, cut) = mpsc::channel();
            let (resume, proceed) = mpsc::channel();
            let worker = db.clone();
            let handle = thread::Builder::new()
                .stack_size(8 * 1024 * 1024)
                .spawn(move || {
                    CUT.set(Some((ready, proceed)));
                    let mut pending = None;
                    assert!(!worker
                        .checkpoint_cluster_delta(CLUSTER_DELTA_ROWS, &mut pending, || None)
                        .unwrap());
                    // Pressure must still publish at the original threshold.
                    assert!(worker.checkpoint_pending_delta(CLUSTER_DELTA_ROWS).unwrap());
                    let copies = take_republished_collections();
                    assert!(
                        !copies.iter().any(|s| s.starts_with("changes:")),
                        "{copies:?}"
                    );
                })
                .unwrap();
            cut.recv_timeout(Duration::from_secs(60))
                .expect("published delta");
            db.execute_query("INSERT INTO changes (id) VALUES (-1)")
                .unwrap();
            resume.send(()).unwrap();
            handle.join().unwrap();
            assert!(!db
                .checkpoint_cluster_delta(CLUSTER_DELTA_ROWS, &mut None, || None)
                .unwrap());
            std::process::exit(72);
        }
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("cluster-delta.rdb");
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "runtime::impl_catalog_accessors::checkpoint_cut_test::cluster_delta_checkpoint_recovers_the_cut_and_a_later_commit", "--nocapture"])
            .env(CHILD, &path)
            .output().unwrap();
        assert_eq!(
            output.status.code(),
            Some(72),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let db = RedDBRuntime::with_options(options(&path)).unwrap();
        let mut ids: Vec<_> = db
            .execute_query("SELECT id FROM changes")
            .unwrap()
            .result
            .records
            .into_iter()
            .map(|r| {
                r.get("id")
                    .unwrap()
                    .display_string()
                    .parse::<i64>()
                    .unwrap()
            })
            .collect();
        ids.sort_unstable();
        assert_eq!(ids, (-1..=CLUSTER_DELTA_ROWS as i64).collect::<Vec<_>>());
    }

    #[test]
    fn completed_metadata_pass_preserves_post_snapshot_sql_and_sketch() {
        const CHILD: &str = "REDDB_TEST_POST_SNAPSHOT_SQL_AND_SKETCH";
        const INTERRUPT: &str = "REDDB_TEST_INTERRUPT_METADATA_PASS";
        if let Some(path) = std::env::var_os(CHILD) {
            let db = Arc::new(open(Path::new(&path)));
            for sql in [
                "CREATE TABLE late_rows (v INTEGER)",
                "CREATE SKETCH late_counts",
                "SKETCH ADD late_counts 'red' 3",
            ] {
                db.execute_query(sql).unwrap();
            }
            // An interrupted publication: the rows and the sketch were
            // committed before the checkpoint, which publishes data and
            // metadata together and dies before or after its catalog root.
            if let Ok(point) = std::env::var(INTERRUPT) {
                assert_eq!(
                    db.execute_query("INSERT INTO late_rows (v) VALUES (42)")
                        .unwrap()
                        .affected_rows,
                    1
                );
                db.execute_query("SKETCH ADD late_counts 'red' 4").unwrap();
                std::env::set_var(point, "1");
                db.checkpoint().unwrap();
                std::process::exit(72);
            }
            // A completed checkpoint: what commits after its cut stays in
            // the WAL and recovers from it.
            let (ready, cut) = mpsc::channel();
            let (resume, proceed) = mpsc::channel();
            let checkpoint = Arc::clone(&db);
            let builder = thread::spawn(move || {
                CUT.set(Some((ready, proceed)));
                checkpoint.checkpoint().unwrap();
            });
            cut.recv_timeout(Duration::from_secs(60))
                .expect("durable data cut");
            assert_eq!(
                db.execute_query("INSERT INTO late_rows (v) VALUES (42)")
                    .unwrap()
                    .affected_rows,
                1
            );
            db.execute_query("SKETCH ADD late_counts 'red' 4").unwrap();
            resume.send(()).unwrap();
            builder.join().unwrap();
            std::process::exit(72);
        }
        for (interrupt, exit_code) in [
            (None, 72),
            (Some("REDDB_TEST_EXIT_BEFORE_CATALOG_ROOT_PUBLICATION"), 197),
            (Some("REDDB_TEST_EXIT_AFTER_CATALOG_ROOT_PUBLICATION"), 198),
        ] {
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("cut.rdb");
            let mut child = std::process::Command::new(std::env::current_exe().unwrap());
            child
                .args(["--exact", "runtime::impl_catalog_accessors::checkpoint_cut_test::completed_metadata_pass_preserves_post_snapshot_sql_and_sketch", "--nocapture"])
                .env(CHILD, &path).env_remove(INTERRUPT);
            if let Some(point) = interrupt {
                child.env(INTERRUPT, point);
            }
            let child = child.output().unwrap();
            assert_eq!(
                child.status.code(),
                Some(exit_code),
                "{}",
                String::from_utf8_lossy(&child.stderr)
            );
            let db = open(&path);
            let physical = db
                .db()
                .physical_metadata()
                .expect("recover physical metadata");
            assert!(physical
                .superblock
                .collection_roots
                .contains_key("late_rows"));
            if interrupt.is_none() {
                let header = db
                    .db()
                    .store()
                    .physical_file_header()
                    .expect("physical header");
                assert_eq!(header.sequence, physical.superblock.sequence);
            }
            let rows = db
                .execute_query("SELECT v FROM late_rows")
                .unwrap()
                .result
                .records;
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].get("v"), Some(&reddb_types::Value::Integer(42)));
            let counts = db.execute_query("SKETCH COUNT late_counts 'red'").unwrap();
            assert_eq!(
                counts.result.records[0]
                    .get("estimate")
                    .unwrap()
                    .display_string(),
                "7"
            );
        }
    }

    #[test]
    fn b120_checkpoint_after_sql_table_projection_leaves_clean_wal_for_scrub() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("b120_projected.rdb");
        let open = |p: &std::path::Path| {
            let mut rt = RedDBRuntime::with_options(
                RedDBOptions::persistent(p.to_owned())
                    .with_bounded_disk_residency(true)
                    .with_memory_budget(256 * 1024 * 1024)
                    .with_durability_mode(crate::api::DurabilityMode::Strict)
                    .with_auto_checkpoint(0),
            )
            .expect("open runtime");
            rt.stop_background_tasks_for_test();
            rt
        };
        let query =
            "SELECT COUNT(*) AS n, SUM(total) AS s FROM b120_sales WHERE grp BETWEEN 1 AND 5";
        let explain = format!("EXPLAIN ANALYZE {query}");
        let expected_n = (0i64..5_000)
            .filter(|i| (1..=5).contains(&(i % 16)))
            .count() as i64;
        let expected_s: i64 = (0i64..5_000)
            .filter(|i| (1..=5).contains(&(i % 16)))
            .map(|i| i % 1009)
            .sum();

        {
            let rt = open(&path);
            rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
                .expect("disable result cache");
            rt.execute_query(
                "CREATE TABLE b120_sales (id BIGINT PRIMARY KEY, grp INTEGER, total BIGINT, val TEXT)",
            )
            .expect("create table");
            for base in (0i64..5_000).step_by(500) {
                let values = (base..(base + 500).min(5_000))
                    .map(|i| format!("({i}, {}, {}, 'row-{i}')", i % 16, i % 1009))
                    .collect::<Vec<_>>()
                    .join(",");
                rt.execute_query(&format!(
                    "INSERT INTO b120_sales (id, grp, total, val) VALUES {values}"
                ))
                .expect("insert rows");
            }
            // Single `checkpoint()` (no `graceful_shutdown`!) must build the
            // RDCC projection AND flush `red.storage.metadata` so the WAL is
            // completely clean immediately on return.
            rt.checkpoint().expect("checkpoint projected table");
            // A consecutive unchanged `checkpoint()` in the same session must
            // NOT trigger a redundant follow-up metadata cut.
            let before_noop = rt.db().store().volume_delta_telemetry().checkpoints_total;
            rt.checkpoint().expect("unchanged follow-up checkpoint");
            let after_noop = rt.db().store().volume_delta_telemetry().checkpoints_total;
            assert_eq!(
                after_noop,
                before_noop + 1,
                "already-projected table must not run a redundant follow-up cut"
            );

            let plan_row = rt
                .execute_query(&explain)
                .expect("explain before drop")
                .result;
            assert_eq!(
                plan_row.records[0].get("table_scan"),
                Some(&reddb_types::Value::text("columnar")),
                "expected columnar projection to remain active after checkpoint"
            );
            let agg = rt.execute_query(query).expect("agg before drop").result;
            assert_eq!(
                agg.records[0].get("n"),
                Some(&reddb_types::Value::Integer(expected_n))
            );
            assert_eq!(
                agg.records[0].get("s"),
                Some(&reddb_types::Value::Integer(expected_s))
            );
        }

        // Immediate offline scrub right after `checkpoint(); drop(rt);` must
        // pass with 0 pending WAL records and 0 unclassified pages.
        let scrub = crate::storage::compact::scrub_paged(&path)
            .expect("scrub_paged immediately after checkpoint()");
        assert!(
            scrub.trees.findings.is_empty(),
            "unexpected scrub findings: {:?}",
            scrub.trees.findings
        );
        assert!(scrub.assets_verified);
        assert_eq!(scrub.unclassified_pages, 0);

        // Cold reopen must preserve the columnar projection and exact results,
        // and a post-reopen `checkpoint()` must likewise leave a clean WAL for
        // immediate offline `scrub_paged`.
        {
            let rt = open(&path);
            rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
                .expect("disable result cache");
            let plan_row = rt
                .execute_query(&explain)
                .expect("explain after reopen")
                .result;
            assert_eq!(
                plan_row.records[0].get("table_scan"),
                Some(&reddb_types::Value::text("columnar")),
                "expected columnar projection to survive reopen"
            );
            let agg = rt.execute_query(query).expect("agg after reopen").result;
            assert_eq!(
                agg.records[0].get("n"),
                Some(&reddb_types::Value::Integer(expected_n))
            );
            assert_eq!(
                agg.records[0].get("s"),
                Some(&reddb_types::Value::Integer(expected_s))
            );
            rt.checkpoint().expect("post-reopen checkpoint");
            let before_cp = rt.db().store().volume_delta_telemetry().checkpoints_total;
            rt.checkpoint()
                .expect("second post-reopen no-op checkpoint");
            let after_cp = rt.db().store().volume_delta_telemetry().checkpoints_total;
            assert_eq!(
                after_cp,
                before_cp + 1,
                "unchanged post-reopen table must not run a redundant follow-up cut"
            );
        }

        let scrub_after =
            crate::storage::compact::scrub_paged(&path).expect("scrub after reopen checkpoint");
        assert!(scrub_after.trees.findings.is_empty());
        assert!(scrub_after.assets_verified);
        assert_eq!(scrub_after.unclassified_pages, 0);
    }

    #[test]
    fn b120_small_table_checkpoint_skips_extra_projection_cut_and_scrubs_clean() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("b120_small.rdb");
        {
            let mut rt = RedDBRuntime::with_options(
                RedDBOptions::persistent(path.clone())
                    .with_bounded_disk_residency(true)
                    .with_memory_budget(64 * 1024 * 1024)
                    .with_durability_mode(crate::api::DurabilityMode::Strict)
                    .with_auto_checkpoint(0),
            )
            .expect("open runtime");
            rt.stop_background_tasks_for_test();
            rt.execute_query("CREATE TABLE b120_tiny (id BIGINT PRIMARY KEY, val INTEGER)")
                .expect("create tiny table");
            for i in 0..100 {
                rt.execute_query(&format!(
                    "INSERT INTO b120_tiny (id, val) VALUES ({i}, {i})"
                ))
                .expect("insert tiny");
            }
            let before_cp = rt.db().store().volume_delta_telemetry().checkpoints_total;
            rt.checkpoint().expect("checkpoint tiny table");
            let after_cp = rt.db().store().volume_delta_telemetry().checkpoints_total;
            assert_eq!(
                after_cp,
                before_cp + 1,
                "unprojected <4096-row table must perform exactly one checkpoint cut"
            );
        }
        let scrub = crate::storage::compact::scrub_paged(&path).expect("scrub tiny table");
        assert!(scrub.trees.findings.is_empty());
        assert!(scrub.assets_verified);
        assert_eq!(scrub.unclassified_pages, 0);
    }
}
