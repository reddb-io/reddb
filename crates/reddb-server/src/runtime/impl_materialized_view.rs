//! Runtime materialized-view refresh and retention sweep.
//!
//! Extracted verbatim from `impl_core.rs` (impl_core slice 6/10, issue #1627).
//! Houses the background-tick surface for scheduled view refresh and retention
//! sweeps:
//!
//! - `materialized_view_metadata` — snapshot of every registered view's
//!   runtime state (feeds `red.materialized_views`).
//! - `retention_sweeper_snapshot` — snapshot of every sweeper's state
//!   (feeds `red.retention`).
//! - `sweep_retention_tick` — one tick of the retention sweeper.
//! - `refresh_due_materialized_views` — claim and refresh views due for
//!   a scheduled refresh.
use super::continuous_materialized_view::MaterializedViewOwner;
use super::execution_context::{
    anonymous_request_active, caller_account, capture_current_snapshot, current_auth_identity,
    with_snapshot_bundle, ScopeOverrideGuard, SnapshotBundle, UncachedResults,
};
use super::within_clause::{FieldOverride, ScopeOverride};
use super::*;

impl RedDBRuntime {
    /// Snapshot of every registered materialized view's runtime
    /// state — feeds the `red.materialized_views` virtual table.
    /// Issue #583 slice 10.
    pub fn materialized_view_metadata(
        &self,
    ) -> Vec<crate::storage::cache::result::MaterializedViewMetadata> {
        // Issue #595 slice 9c — `current_row_count` is now scraped
        // live from the backing collection rather than read from the
        // cache slot. Mirrors the slice-10 invariant on
        // `queue_pending_gauge` in #527: the live store is the source
        // of truth, the cache slot only carries last-refresh telemetry
        // (timing, error, refresh cadence).
        let store = self.inner.db.snapshot().store();
        let mut entries = self.inner.materialized_views.read().metadata();
        for entry in &mut entries {
            if let Some(manager) = store.get_collection(&entry.name) {
                entry.current_row_count = manager.count() as u64;
            }
        }
        entries
    }

    /// Drive scheduled refreshes for materialized views with a
    /// `REFRESH EVERY <duration>` clause. Called from the background
    /// scheduler thread (and from unit tests with a fake clock via
    /// `claim_due_at`). Each invocation atomically claims the set of
    /// due views (so two concurrent ticks never double-fire the same
    /// view) and runs each refresh through the standard execution
    /// path — failures are captured in `last_error` and the prior
    /// content stays intact. Issue #583 slice 10.
    /// Snapshot of every tracked retention sweeper state — feeds the
    /// sweeper observability columns on `red.retention`.
    pub(crate) fn retention_sweeper_snapshot(
        &self,
    ) -> Vec<(String, crate::runtime::retention_sweeper::SweeperState)> {
        self.inner.retention_sweeper.read().snapshot()
    }

    /// Drive one tick of the retention sweeper. Mutable and append-only
    /// collections physically delete at most `batch_size` expired rows across
    /// collections through the regular WAL path. Records the counters that
    /// `red.retention` exposes.
    /// Called from the background sweeper thread; safe to invoke directly
    /// from tests with a small batch size to drain rows deterministically.
    /// Issue #584 slice 12.
    ///
    /// Deletes are issued as `DELETE FROM <collection> WHERE
    /// <ts_column> < <cutoff>` through the standard `execute_query`
    /// chokepoint so WAL participation and snapshot guards apply
    /// exactly as for a user-issued DELETE — replicas replay the
    /// sweeper's deletes via the same WAL stream with no special
    /// handling on the replication side.
    ///
    /// Scans inspect at most `batch_size` physical positions across
    /// collections and resume from their previous position on the next tick.
    pub fn sweep_retention_tick(&self, batch_size: usize) {
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);
        self.sweep_retention_tick_at(batch_size, now_ms);
    }

    #[cfg(not(target_family = "wasm"))]
    fn owns_collection_range_for_sweep(&self, collection: &str) -> bool {
        self.cluster_coordinator()
            .as_ref()
            .is_none_or(|c| c.local_node_owns_collection_range(collection, None))
    }

    #[cfg(target_family = "wasm")]
    fn owns_collection_range_for_sweep(&self, _collection: &str) -> bool {
        true
    }

    #[cfg(not(target_family = "wasm"))]
    fn cluster_placed_shard_column(
        &self,
        collection: &str,
    ) -> Option<(Arc<crate::cluster::LiveClusterCoordinator>, String)> {
        let coord = self.cluster_coordinator()?;
        let coll_id = crate::cluster::CollectionId::new(collection).ok()?;
        let placed = coord
            .catalog_snapshot()
            .ranges_for(&coll_id)
            .next()
            .is_some();
        placed.then(|| {
            let shard_col = coord.shard_column_for(collection);
            (coord, shard_col)
        })
    }

    #[cfg(not(target_family = "wasm"))]
    fn execute_replicated_retention_deletes(
        &self,
        store: &crate::storage::unified::UnifiedStore,
        collection: &str,
        candidates: Vec<crate::storage::EntityId>,
        explicit_retention: bool,
        ts_column: &str,
        cutoff: i64,
        now_ms: u64,
    ) -> RedDBResult<u64> {
        let table = quote_maintenance_identifier(collection);
        let run_local = |ids: Vec<crate::storage::EntityId>| -> RedDBResult<u64> {
            let res = if explicit_retention {
                super::retention_sweeper::with_explicit_retention_delete_candidates(
                    ids,
                    collection,
                    now_ms,
                    || self.execute_query(&format!("DELETE FROM {table} WHERE rid IS NOT NULL")),
                )?
            } else {
                let stmt = format!("DELETE FROM {table} WHERE {ts_column} < {cutoff}");
                super::retention_sweeper::with_delete_candidates(
                    ids,
                    collection,
                    ts_column,
                    || self.execute_query(&stmt),
                )?
            };
            Ok(res.affected_rows)
        };
        let Some((coord, shard_col)) = self.cluster_placed_shard_column(collection) else {
            return run_local(candidates);
        };
        let (grouped, fallback) =
            partition_sweep_candidates_by_shard_value(store, collection, &shard_col, candidates);
        let shard_col_q = quote_maintenance_identifier(&shard_col);
        let mut total_deleted = 0u64;
        for (_, (shard_val, group_ids)) in grouped {
            let stmt = if explicit_retention {
                format!("DELETE FROM {table} WHERE {shard_col_q} = $1 AND rid IS NOT NULL")
            } else {
                format!("DELETE FROM {table} WHERE {shard_col_q} = $1 AND {ts_column} < {cutoff}")
            };
            let step = if explicit_retention {
                super::retention_sweeper::with_explicit_retention_delete_candidates(
                    group_ids,
                    collection,
                    now_ms,
                    || {
                        coord.intercept_query(
                            &stmt,
                            std::slice::from_ref(&shard_val),
                            Some(crate::replication::CommitPolicy::Local),
                            0,
                            true,
                        )
                    },
                )
            } else {
                super::retention_sweeper::with_delete_candidates(
                    group_ids,
                    collection,
                    ts_column,
                    || {
                        coord.intercept_query(
                            &stmt,
                            std::slice::from_ref(&shard_val),
                            Some(crate::replication::CommitPolicy::Local),
                            0,
                            true,
                        )
                    },
                )
            };
            match step {
                Ok(Some(res)) => total_deleted = total_deleted.saturating_add(res.affected_rows),
                Ok(None) | Err(RedDBError::MovedRedirect(_)) => {}
                Err(err) => return Err(err),
            }
        }
        if !fallback.is_empty() {
            total_deleted = total_deleted.saturating_add(run_local(fallback)?);
        }
        Ok(total_deleted)
    }

    #[cfg(not(target_family = "wasm"))]
    fn execute_replicated_ttl_deletes(
        &self,
        store: &crate::storage::unified::UnifiedStore,
        collection: &str,
        candidates: Vec<crate::storage::EntityId>,
        cascade_ids: std::collections::HashSet<crate::storage::EntityId>,
        now_ms: u64,
    ) -> RedDBResult<u64> {
        let table = quote_maintenance_identifier(collection);
        let run_local = |ids: Vec<crate::storage::EntityId>,
                         cascades: std::collections::HashSet<crate::storage::EntityId>|
         -> RedDBResult<u64> {
            let statement = format!("DELETE FROM {table} WHERE rid >= 0");
            let res = super::retention_sweeper::with_ttl_delete_candidates_and_cascades(
                ids,
                cascades,
                collection,
                now_ms,
                || self.execute_query(&statement),
            )?;
            Ok(res.affected_rows)
        };
        let Some((coord, shard_col)) = self.cluster_placed_shard_column(collection) else {
            return run_local(candidates, cascade_ids);
        };
        // Finish all routing reads before sending the first shard delete.
        // An unreadable row must never fall back to an unsharded delete.
        let schema = store
            .get_collection(collection)
            .and_then(|m| m.column_schema());
        let mut groups = GroupedShardCandidates::default();
        for id in candidates {
            let Some(entity) = store.try_get(collection, id, usize::MAX)? else {
                continue;
            };
            let value =
                extract_sql_shard_value(&entity, &shard_col, schema.as_deref().map(Vec::as_slice));
            group_sweep_candidate(&mut groups, id, value);
        }
        let (grouped, fallback) = groups;
        let shard_col_q = quote_maintenance_identifier(&shard_col);
        let stmt = format!("DELETE FROM {table} WHERE {shard_col_q} = $1");
        let mut total_deleted = 0u64;
        for (_, (shard_val, group_ids)) in grouped {
            let group_cascades = if cascade_ids.is_empty() {
                std::collections::HashSet::new()
            } else {
                group_ids
                    .iter()
                    .copied()
                    .filter(|id| cascade_ids.contains(id))
                    .collect()
            };
            let step = super::retention_sweeper::with_ttl_delete_candidates_and_cascades(
                group_ids,
                group_cascades,
                collection,
                now_ms,
                || {
                    coord.intercept_query(
                        &stmt,
                        std::slice::from_ref(&shard_val),
                        Some(crate::replication::CommitPolicy::Local),
                        0,
                        true,
                    )
                },
            );
            match step {
                Ok(Some(res)) => total_deleted = total_deleted.saturating_add(res.affected_rows),
                Ok(None) | Err(RedDBError::MovedRedirect(_)) => {}
                Err(err) => return Err(err),
            }
        }
        if !fallback.is_empty() {
            let fallback_cascades = if cascade_ids.is_empty() {
                std::collections::HashSet::new()
            } else {
                fallback
                    .iter()
                    .copied()
                    .filter(|id| cascade_ids.contains(id))
                    .collect()
            };
            total_deleted = total_deleted.saturating_add(run_local(fallback, fallback_cascades)?);
        }
        Ok(total_deleted)
    }

    #[cfg(not(target_family = "wasm"))]
    fn retain_owned_sweep_candidates(
        &self,
        store: &crate::storage::unified::UnifiedStore,
        collection: &str,
        candidates: &mut Vec<crate::storage::EntityId>,
    ) {
        if let Some(coord) = self.cluster_coordinator() {
            candidates.retain(|id| {
                store
                    .try_get(collection, *id, usize::MAX)
                    .ok()
                    .flatten()
                    .is_some_and(|entity| coord.local_node_owns_entity(collection, &entity))
            });
        }
    }

    #[cfg(target_family = "wasm")]
    fn retain_owned_sweep_candidates(
        &self,
        _store: &crate::storage::unified::UnifiedStore,
        _collection: &str,
        _candidates: &mut Vec<crate::storage::EntityId>,
    ) {
    }

    pub(crate) fn sweep_retention_tick_at(&self, batch_size: usize, now_ms: u64) {
        if batch_size == 0 || self.inner.db.snapshot().is_replica_role() {
            return;
        }

        let db = self.inner.db.snapshot();
        let store = db.store();
        let mut collections = store.list_collections();
        collections.sort();
        if let Some(next) = self.inner.retention_sweeper.read().next_collection() {
            if let Some(start) = collections.iter().position(|name| name == next) {
                collections.rotate_left(start);
            }
        }
        let mut remaining = batch_size;
        for (index, name) in collections.iter().enumerate() {
            let Some(contract) = db.collection_contract(name) else {
                continue;
            };
            // ADR 0087: Ledger collections forbid retention deletes because
            // removing a block breaks the cryptographic hash chain.
            if contract.is_ledger() {
                continue;
            }
            let Some(retention_ms) = contract.retention_duration_ms else {
                // Even without a declarative retention policy, hypertables
                // with `HYPERTABLE_SET_TTL` expire sealed chunks in O(1) on
                // the range owner (never on hot mirrors).
                if db.hypertables().get(name).is_some()
                    && self.owns_collection_range_for_sweep(name)
                {
                    let now_ns = now_ms.saturating_mul(1_000_000);
                    let dropped = db.hypertables().sweep_expired(name, now_ns).len() as u64;
                    if dropped > 0 {
                        self.inner
                            .retention_sweeper
                            .write()
                            .record_segments_retired(name, dropped, now_ms);
                    }
                }
                continue;
            };
            let Some(ts_column) =
                crate::runtime::retention_filter::resolve_timestamp_column(&contract)
            else {
                continue;
            };
            if store.get_collection(name).is_none() {
                continue;
            }
            let cutoff = super::retention_sweeper::cutoff_ms(now_ms, retention_ms);

            // ADR 0087: TimeSeries / Hypertable collections drop expired sealed
            // chunks in O(1) instead of issuing row-by-row WAL deletes. In
            // cluster mode, only the range owner executes chunk drops.
            if db.hypertables().get(name).is_some() && self.owns_collection_range_for_sweep(name) {
                let cutoff_ns = u64::try_from(cutoff.max(0))
                    .unwrap_or(0)
                    .saturating_mul(1_000_000);
                let dropped = db.hypertables().drop_chunks_before(name, cutoff_ns).len() as u64;
                if dropped > 0 {
                    self.inner
                        .retention_sweeper
                        .write()
                        .record_segments_retired(name, dropped, now_ms);
                }
            }

            if remaining == 0 {
                continue;
            }
            if !self.owns_collection_range_for_sweep(name) {
                continue;
            }
            // Marking a row removed changes it. The collection takes a share
            // of the next checkpoint's delta and the rest waits for the
            // checkpoint: see `maintenance_allowance`.
            let allowance = store.maintenance_allowance(name);
            if allowance == 0 {
                continue;
            }

            // Control-event ledger and `Stream` collections are append-only and
            // ordered by creation time, so their rows expire in id order (O(1)
            // head-offset advance rather than scanning the live tail).
            let ledger_expired = |entity: &crate::storage::UnifiedEntity| {
                super::control_events_retention::is_expired(entity, cutoff)
            };
            let stream_expired = |entity: &crate::storage::UnifiedEntity| {
                super::retention_filter::explicit_policy_expired(&contract, entity, now_ms)
            };
            let ordered: Option<&dyn Fn(&crate::storage::UnifiedEntity) -> bool> = if (name
                == super::control_events::CONTROL_EVENTS_COLLECTION
                || contract.declared_model == crate::catalog::CollectionModel::Stream)
                && ts_column == "created_at"
            {
                Some(&ledger_expired)
            } else if contract.declared_model == crate::catalog::CollectionModel::Stream
                && contract.retention_column.is_some()
            {
                Some(&stream_expired)
            } else {
                None
            };
            let candidates = self.inner.retention_sweeper.write().scan_tick(
                &store,
                name,
                remaining.min(allowance),
                ordered,
            );
            let (mut candidates, scanned, all_expired) = match candidates {
                Ok(result) => result,
                Err(_) => {
                    self.inner
                        .retention_sweeper
                        .write()
                        .record_tick(name, 0, 1, now_ms);
                    // The failed scan may already have consumed its budget.
                    // Retry other collections on a later tick.
                    remaining = 0;
                    self.inner
                        .retention_sweeper
                        .write()
                        .resume_at(collections[(index + 1) % collections.len()].clone());
                    continue;
                }
            };
            // ADR 0087 Cluster Invariant #2: in cluster mode, only the current
            // range owner sweeps expired rows; hot mirrors wait for replicated
            // deletes so clock skew never causes mirror_digest divergence.
            self.retain_owned_sweep_candidates(&store, name, &mut candidates);
            remaining -= scanned;
            if remaining == 0 && !collections.is_empty() {
                self.inner
                    .retention_sweeper
                    .write()
                    .resume_at(collections[(index + 1) % collections.len()].clone());
            }
            if candidates.is_empty() {
                self.inner
                    .retention_sweeper
                    .write()
                    .record_tick(name, 0, 1, now_ms);
                continue;
            }

            // When the scan read every candidate as expired, a statement that
            // removes none of them is a fault. It used to go unseen: the
            // ledger of a store kept every event.
            let submitted = candidates.len();
            let first = candidates.first().copied();
            let mutations_before = store.mutations_since_checkpoint(name);
            #[cfg(not(target_family = "wasm"))]
            let result = self.execute_replicated_retention_deletes(
                &store,
                name,
                candidates,
                contract.retention_column.is_some(),
                &ts_column,
                cutoff,
                now_ms,
            );
            #[cfg(target_family = "wasm")]
            let result = {
                // Quoted like the TTL sweep so system collections such as
                // `red.control_events` bypass the virtual `red.*` rewrite.
                let table = quote_maintenance_identifier(name);
                if contract.retention_column.is_some() {
                    super::retention_sweeper::with_explicit_retention_delete_candidates(
                        candidates,
                        name,
                        now_ms,
                        || {
                            self.execute_query(&format!(
                                "DELETE FROM {table} WHERE rid IS NOT NULL"
                            ))
                        },
                    )
                    .map(|r| r.affected_rows)
                } else {
                    let stmt = format!("DELETE FROM {table} WHERE {ts_column} < {cutoff}");
                    super::retention_sweeper::with_delete_candidates(
                        candidates,
                        name,
                        &ts_column,
                        || self.execute_query(&stmt),
                    )
                    .map(|r| r.affected_rows)
                }
            };
            let unremoved = match &result {
                Ok(0) if all_expired => Some(None),
                Ok(_) => None,
                Err(err) => Some(Some(err.to_string())),
            };
            if let Some(error) = unremoved {
                if self.inner.retention_sweeper.write().report_unremoved(name) {
                    let sample = first.map(|id| {
                        super::retention_sweeper::describe_unremoved(
                            &store, name, &ts_column, id, now_ms,
                        )
                    });
                    tracing::warn!(
                        target: "reddb::retention",
                        collection = %name,
                        candidates = submitted,
                        error = error.as_deref().unwrap_or("none"),
                        first_candidate = sample.as_deref().unwrap_or("none"),
                        "retention removed none of the rows it submitted"
                    );
                }
            }
            let (deleted, pending) = match result {
                Ok(affected_rows) => (affected_rows, u64::from(scanned > 0)),
                Err(_) => (0, 1),
            };
            store.charge_maintenance(
                name,
                usize::try_from(deleted).unwrap_or(usize::MAX),
                mutations_before,
            );
            // What the sweeper costs and achieves was only visible through a
            // view that scans. One line every ten minutes while it works.
            let activity = self.inner.retention_sweeper.write().note_activity(
                name,
                scanned,
                submitted,
                deleted,
                all_expired,
            );
            if let Some(activity) = activity {
                tracing::info!(
                    target: "reddb::retention",
                    collection = %name,
                    ticks = activity.ticks,
                    positions = activity.positions,
                    candidates = activity.candidates,
                    removed = activity.removed,
                    ordered_ticks = activity.ordered_ticks,
                    "retention sweep activity"
                );
            }

            self.inner
                .retention_sweeper
                .write()
                .record_tick(name, deleted, pending, now_ms);
        }
    }

    /// Reclaim per-entity `WITH TTL` / `WITH EXPIRES AT` deadlines without a
    /// metadata or collection scan. Current paged files restore the deadline
    /// index from the resume trailer; legacy files build it in bounded ticks.
    /// Only the primary materializes deletes, and every batch uses the regular
    /// DELETE/WAL path.
    pub fn sweep_individual_ttl_tick(&self, batch_size: usize) -> u64 {
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|duration| duration.as_millis().min(u128::from(u64::MAX)) as u64)
            .unwrap_or(0);
        self.sweep_individual_ttl_tick_at(batch_size, now_ms)
    }

    pub(crate) fn sweep_individual_ttl_tick_at(&self, batch_size: usize, now_ms: u64) -> u64 {
        if batch_size == 0 || self.inner.db.snapshot().is_replica_role() {
            return 0;
        }
        if self
            .check_write(crate::runtime::write_gate::WriteKind::Maintenance)
            .is_err()
        {
            return 0;
        }

        let db = self.inner.db.snapshot();
        let store = db.store();
        let batch_size = if store.config().resident_memory_bytes_max.is_some() {
            batch_size.min(super::retention_sweeper::DISK_RESIDENT_SWEEPER_BATCH)
        } else {
            batch_size
        };
        let mut collections = store.list_collections();
        collections.sort();
        if collections.is_empty() {
            return 0;
        }
        if let Some(next) = self.inner.retention_sweeper.read().next_ttl_collection() {
            if let Some(start) = collections.iter().position(|name| name == next) {
                collections.rotate_left(start);
            }
        }

        let mut remaining = batch_size;
        let mut swept_total = 0u64;
        for (index, collection) in collections.iter().enumerate() {
            if remaining == 0 {
                break;
            }
            // Blob Cache owns this collection's byte counter and must delete
            // the cache row plus its counter update in one WAL publication.
            // The dedicated cache sweeper consumes the same persisted
            // deadline projection without routing through SQL DELETE.
            if collection == crate::storage::cache::blob::INTERNAL_L2_COLLECTION {
                continue;
            }
            let contract = db.collection_contract(collection);
            // ADR 0087: Ledger collections forbid per-row TTL deletion.
            if contract.as_ref().is_some_and(|c| c.is_ledger()) {
                continue;
            }
            let Some(manager) = store.get_collection(collection) else {
                continue;
            };
            let started = std::time::Instant::now();
            if !manager.metadata_expiry_projection_ready() {
                let complete = self
                    .inner
                    .retention_sweeper
                    .write()
                    .rebuild_ttl_projection_tick(&store, collection, batch_size)
                    .map(|(_, complete)| complete)
                    .unwrap_or(false);
                if !complete {
                    let duration_ms =
                        started.elapsed().as_millis().min(u128::from(u64::MAX)) as u64;
                    let mut state = self.inner.retention_sweeper.write();
                    state.record_ttl_tick(collection, 0, 1, duration_ms, now_ms, None);
                    state.resume_ttl_at(collections[(index + 1) % collections.len()].clone());
                    break;
                }
            }
            // A stale entry is only a position in the expiry index. Never erase
            // it on a miss: a writer may already have replaced its deadline.
            let prior = self.inner.retention_sweeper.read().get(collection);
            let after = prior.ttl_after;
            #[cfg(target_family = "wasm")]
            let scan_limit = remaining;
            #[cfg(not(target_family = "wasm"))]
            let coord = self.cluster_coordinator();
            #[cfg(not(target_family = "wasm"))]
            let scan_limit = if let Some(coord) = &coord {
                if !coord.local_node_owns_collection_range(collection, None) {
                    continue;
                }
                // B-67: allow a bounded prefix of mirrors before owned rows.
                // Longer prefixes resume on the next tick.
                remaining.max(512)
            } else {
                remaining
            };
            let page =
                manager.expired_metadata_entries_after(now_ms, after, scan_limit.saturating_add(1));
            if page.is_empty() && after.is_none() && prior.ttl_pending_estimate == 0 {
                continue;
            }
            let mut resume = None;
            let sweep = || -> RedDBResult<u64> {
                let mut candidates = Vec::with_capacity(remaining.min(page.len()));
                let mut cascade_ids = std::collections::HashSet::new();
                let mut expired_node_refs = std::collections::HashSet::new();
                let mut previous = None;
                for (index, (deadline, id)) in page.into_iter().enumerate() {
                    if index == scan_limit || remaining == 0 {
                        resume = previous;
                        break;
                    }
                    previous = Some((deadline, id));
                    // Resolve ownership and graph references from the same read.
                    // An error before publication invalidates the entire batch.
                    let Some(entity) = store.try_get(collection, id, usize::MAX)? else {
                        // A missing ID still consumes a position in this tick.
                        remaining -= 1;
                        continue;
                    };
                    #[cfg(not(target_family = "wasm"))]
                    if coord
                        .as_ref()
                        .is_some_and(|c| !c.local_node_owns_entity(collection, &entity))
                    {
                        continue;
                    }
                    remaining -= 1;
                    if let crate::storage::EntityKind::GraphNode(node) = &entity.kind {
                        // A renewed node is ineligible for cascades too.
                        if !db.try_entity_expired_at(collection, &entity, now_ms)? {
                            continue;
                        }
                        expired_node_refs.insert(entity.id.raw().to_string());
                        if !node.label.is_empty() {
                            expired_node_refs.insert(node.label.clone());
                        }
                    }
                    candidates.push(id);
                }
                if candidates.is_empty() {
                    return Ok(0);
                }
                if !expired_node_refs.is_empty() {
                    let existing_set: std::collections::HashSet<_> =
                        candidates.iter().copied().collect();
                    manager
                        .rows(crate::storage::Versions::Latest)
                        .each(|entity| {
                            if let crate::storage::EntityKind::GraphEdge(edge) = &entity.kind {
                                if (expired_node_refs.contains(&edge.from_node)
                                    || expired_node_refs.contains(&edge.to_node))
                                    && !existing_set.contains(&entity.id)
                                {
                                    cascade_ids.insert(entity.id);
                                }
                            }
                            true
                        })?;
                    candidates.extend(cascade_ids.iter().copied());
                }

                #[cfg(not(target_family = "wasm"))]
                {
                    self.execute_replicated_ttl_deletes(
                        &store,
                        collection,
                        candidates,
                        cascade_ids,
                        now_ms,
                    )
                }
                #[cfg(target_family = "wasm")]
                {
                    let statement = format!(
                        "DELETE FROM {} WHERE rid >= 0",
                        quote_maintenance_identifier(collection)
                    );
                    super::retention_sweeper::with_ttl_delete_candidates_and_cascades(
                        candidates,
                        cascade_ids,
                        collection,
                        now_ms,
                        || self.execute_query(&statement),
                    )
                    .map(|result| result.affected_rows)
                }
            };
            let result = sweep();
            let (swept, pending_estimate) = match result {
                Ok(affected_rows) => (affected_rows, u64::from(resume.is_some())),
                Err(_) => {
                    resume = after;
                    (0, 1)
                }
            };
            swept_total = swept_total.saturating_add(swept);
            let duration_ms = started.elapsed().as_millis().min(u128::from(u64::MAX)) as u64;
            self.inner.retention_sweeper.write().record_ttl_tick(
                collection,
                swept,
                pending_estimate,
                duration_ms,
                now_ms,
                resume,
            );
            if remaining == 0 {
                self.inner
                    .retention_sweeper
                    .write()
                    .resume_ttl_at(collections[(index + 1) % collections.len()].clone());
            }
        }
        swept_total
    }

    pub(in crate::runtime) fn authentication_enabled(
        &self,
    ) -> Option<Arc<crate::auth::store::AuthStore>> {
        self.inner
            .auth_store
            .read()
            .clone()
            .filter(|store| store.is_enabled())
    }

    /// The owner to record for a materialized view the current caller creates.
    pub(super) fn materialized_view_owner(&self) -> RedDBResult<Option<MaterializedViewOwner>> {
        let Some(auth_store) = self.authentication_enabled() else {
            return Ok(None);
        };
        let Some((username, role)) = current_auth_identity() else {
            return Ok(Some(if anonymous_request_active() {
                MaterializedViewOwner::Anonymous
            } else {
                MaterializedViewOwner::System
            }));
        };
        let owner = caller_account(&username);
        // Its refreshes look the user up again: an identity this server does
        // not store could never be refreshed.
        if !auth_store
            .get_user(owner.tenant.as_deref(), &owner.username)
            .is_some_and(|user| user.enabled)
        {
            return Err(RedDBError::Query(format!(
                "permission denied: a materialized view needs an owner among this server's users, and `{owner}` is not one"
            )));
        }
        Ok(Some(MaterializedViewOwner::User(owner, role)))
    }

    /// A view and a collection cannot share a name: `name` would mean one when
    /// it is read and the other when it is written or dropped.
    pub(super) fn refuse_taken_view_name(&self, name: &str) -> RedDBResult<()> {
        if self
            .inner
            .db
            .snapshot()
            .store()
            .get_collection(name)
            .is_some()
        {
            return Err(RedDBError::Query(format!(
                "collection {name} already exists; a view needs a name of its own"
            )));
        }
        Ok(())
    }

    /// The other direction, for a collection that is about to be created.
    pub(crate) fn refuse_name_of_a_view(&self, name: &str) -> RedDBResult<()> {
        if self.inner.views.read().contains_key(name) {
            return Err(RedDBError::Query(format!(
                "view {name} already exists; a collection needs a name of its own"
            )));
        }
        Ok(())
    }

    /// A write to a view would land in a collection that `SELECT` never shows,
    /// or in rows that the next refresh replaces.
    ///
    /// An older version could store a materialized view over a table that
    /// existed first. `SELECT` reads that table, so it stays writable.
    pub(crate) fn refuse_write_to_a_view(&self, name: &str) -> RedDBResult<()> {
        let materialized = match self.inner.views.read().get(name) {
            Some(view) => view.materialized,
            None => return Ok(()),
        };
        if super::retention_sweeper::is_retention_delete(name) {
            return Ok(());
        }
        self.restore_contract_of_a_view(name)?;
        if materialized
            && self
                .inner
                .db
                .snapshot()
                .collection_contract_arc(name)
                .is_some_and(|contract| !may_be_made_for_a_view(&contract))
        {
            return Ok(());
        }
        Err(RedDBError::InvalidOperation(format!(
            "{name} is a view and takes no writes; write to the collections it reads"
        )))
    }

    /// Whether the collection `name` was made for a materialized view, so that
    /// a refresh may replace its rows and `DROP` may delete it.
    ///
    /// The definition of a view can name a collection that was not made for
    /// it. That one keeps the contract it had, while one made for a view
    /// has the contract of `ensure_materialized_view_backing`. A collection
    /// without a contract got that one too, but it has rows from before the
    /// contract. In doubt it is a table: a view that is not refreshed is
    /// better than lost rows.
    pub(super) fn holds_rows_of_a_view(&self, name: &str) -> RedDBResult<bool> {
        use crate::runtime::continuous_materialized_view::view_ownership;

        let db = self.inner.db.snapshot();
        let store = db.store();
        if view_ownership(store.as_ref(), Some(&[name]))?.is_empty() {
            return Ok(false);
        }
        self.restore_contract_of_a_view(name)?;
        let contract = db.collection_contract_arc(name);
        if contract
            .as_ref()
            .is_some_and(|contract| !may_be_made_for_a_view(contract))
        {
            return Ok(false);
        }
        let Some(manager) = store.get_collection(name) else {
            return Ok(true);
        };
        // Rows record the second they were created in.
        let made_at = contract.map_or(u64::MAX, |contract| {
            u64::try_from(contract.created_at_unix_ms / 1_000).unwrap_or(u64::MAX)
        });
        let mut older_row = false;
        manager
            .rows(crate::storage::Versions::All)
            .each(|entity| {
                older_row |= entity.created_at < made_at;
                !older_row
            })
            .map_err(|err| RedDBError::Internal(format!("read the rows of view {name}: {err}")))?;
        Ok(!older_row)
    }

    /// Whether the collection `name` still has the contract it got when it was
    /// made for a materialized view. `ALTER TABLE` has to keep it that way.
    pub(super) fn has_contract_of_a_view(&self, name: &str) -> RedDBResult<bool> {
        use crate::runtime::continuous_materialized_view::view_ownership;

        let db = self.inner.db.snapshot();
        Ok(db
            .collection_contract_arc(name)
            .is_some_and(|contract| may_be_made_for_a_view(&contract))
            && !view_ownership(db.store().as_ref(), Some(&[name]))?.is_empty())
    }

    /// Make the collection of `view` again if somebody dropped it as a table.
    pub(super) fn restore_backing_of_a_view(
        &self,
        name: &str,
        view: &Arc<reddb_rql::ast::CreateViewQuery>,
    ) -> RedDBResult<()> {
        let db = self.inner.db.snapshot();
        if db.store().get_collection(name).is_some() && db.collection_contract_arc(name).is_some() {
            return Ok(());
        }
        // `DROP MATERIALIZED VIEW` removes the view first and the collection
        // after that. One made for a view that is gone would keep its name.
        self.with_locks_of(name, || -> RedDBResult<()> {
            let views = self.inner.views.read();
            let current = views.get(name);
            if current.is_some_and(|current| Arc::ptr_eq(current, view)) {
                self.ensure_materialized_view_backing(name)?;
            }
            Ok(())
        })
    }

    /// When a view is loaded: note whether [`Self::restore_contract_of_a_view`]
    /// has to look at it.
    pub(super) fn note_altered_view(&self, name: &str) {
        let db = self.inner.db.snapshot();
        // Version 1 was never altered.
        let altered = !db.options().read_only
            && db.collection_contract(name).is_some_and(|mut contract| {
                contract.table_def.take().is_some()
                    && contract.version > 1
                    && may_be_made_for_a_view(&contract)
            });
        if altered {
            self.inner.altered_views.lock().insert(name.to_string());
        }
    }

    /// In older versions any `ALTER TABLE` on a materialized view gave its
    /// collection the contract of a table made by its first `INSERT`, and the
    /// view was never refreshed again. Give it back the contract of a view.
    ///
    /// This reads the rows, so it waits for the first refresh, write or `DROP`
    /// after a start, and does it once.
    ///
    /// `CREATE MATERIALIZED VIEW` saves the definition and makes the contract
    /// right after it, so a contract from any other time is the one of a
    /// table. The rows must be those of a refresh as well: stored without a
    /// transaction and newer than the definition. A bulk insert can store such
    /// rows too, so they are not enough. In doubt it stays a table.
    fn restore_contract_of_a_view(&self, name: &str) -> RedDBResult<()> {
        if self.inner.altered_views.lock().contains(name) {
            self.restore_contract_by_rows(name)?;
            self.inner.altered_views.lock().remove(name);
        }
        Ok(())
    }

    fn restore_contract_by_rows(&self, name: &str) -> RedDBResult<()> {
        use crate::runtime::continuous_materialized_view::definition_saved_at;

        let db = self.inner.db.snapshot();
        let Some(mut contract) = db.collection_contract(name) else {
            return Ok(());
        };
        // It can have changed since the start.
        if contract.table_def.take().is_none() || !may_be_made_for_a_view(&contract) {
            return Ok(());
        }
        let store = db.store();
        let Some((definition, saved_at)) = definition_saved_at(store.as_ref(), name)? else {
            return Ok(());
        };
        let made_at = contract.created_at_unix_ms / 1_000;
        let saved_at = u128::from(saved_at);
        if made_at != saved_at && made_at != saved_at + 1 {
            return Ok(());
        }
        let mut other_row = false;
        if let Some(manager) = store.get_collection(name) {
            manager
                .rows(crate::storage::Versions::All)
                .each(|entity| {
                    other_row = entity.xmin != 0
                        || entity.xmax != 0
                        || entity.logical_id().raw() <= definition.raw();
                    !other_row
                })
                .map_err(|err| {
                    RedDBError::Internal(format!("read the rows of view {name}: {err}"))
                })?;
        }
        if other_row {
            return Ok(());
        }
        contract.version = contract.version.saturating_add(1);
        db.save_collection_contract(contract)
            .map(|_| ())
            .map_err(|err| RedDBError::Internal(err.to_string()))
    }

    /// Called under the view lock, before a definition is stored. The rows a
    /// view holds are those one definition gave one owner, so they go when
    /// either changes.
    pub(super) fn prepare_materialized_view_backing(
        &self,
        name: &str,
        source_sql: &str,
        owner: Option<&MaterializedViewOwner>,
    ) -> RedDBResult<()> {
        use crate::runtime::continuous_materialized_view::load_all;

        let store = self.inner.db.snapshot().store();
        if store.get_collection(name).is_none() {
            return Ok(());
        }
        if !self.holds_rows_of_a_view(name)? {
            return self.refuse_taken_view_name(name);
        }
        let unchanged = load_all(store.as_ref())?.into_iter().any(|previous| {
            previous.name == name
                && previous.source_sql == source_sql
                && previous.owner.as_ref() == owner
        });
        if !unchanged {
            store
                .refresh_collection(name, Vec::new())
                .map_err(|err| RedDBError::Internal(err.to_string()))?;
        }
        Ok(())
    }

    /// The definition a refresh runs and its owner, read together: a body
    /// must never run with the rights of the owner of another one.
    pub(super) fn materialized_view_to_refresh(
        &self,
        name: &str,
    ) -> RedDBResult<(
        Option<Arc<reddb_rql::ast::CreateViewQuery>>,
        Option<MaterializedViewOwner>,
    )> {
        // `CREATE MATERIALIZED VIEW` writes both under this lock.
        let views = self.inner.views.hold();
        let view = views.get(name).cloned();
        let owner = if view.as_ref().is_some_and(|view| view.materialized)
            && self.authentication_enabled().is_some()
        {
            let store = self.inner.db.snapshot().store();
            crate::runtime::continuous_materialized_view::load_all(store.as_ref())?
                .into_iter()
                .find(|descriptor| descriptor.name == name)
                .and_then(|descriptor| descriptor.owner)
        } else {
            None
        };
        Ok((view, owner))
    }

    /// Run the body of a materialized view for a refresh. Its rows are stored
    /// for every reader, so they are the ones its owner may read now, whoever
    /// asks for the refresh. The scheduler has no caller at all.
    pub(super) fn run_materialized_view_body(
        &self,
        name: &str,
        body: &QueryExpr,
        owner: Option<MaterializedViewOwner>,
    ) -> RedDBResult<RuntimeQueryResult> {
        let Some(auth_store) = self.authentication_enabled() else {
            return self.execute_query_expr(body.clone());
        };
        let mut bundle = SnapshotBundle {
            snapshot: capture_current_snapshot(),
            auth: None,
            auth_principal: None,
            tenant: None,
            anonymous: false,
            peer: crate::runtime::execution_context::RequestPeer::Unknown,
        };
        match owner {
            Some(MaterializedViewOwner::User(owner, role)) => {
                let user = auth_store
                    .get_user(owner.tenant.as_deref(), &owner.username)
                    .filter(|user| user.enabled)
                    .ok_or_else(|| {
                        RedDBError::Query(format!(
                            "permission denied: the owner of materialized view {name}, `{owner}`, is no longer an enabled user; recreate it with CREATE OR REPLACE MATERIALIZED VIEW"
                        ))
                    })?;
                bundle.auth = Some((owner.username.clone(), user.role.min(role)));
                bundle.tenant = owner.tenant.clone();
                bundle.auth_principal = Some(owner);
            }
            Some(MaterializedViewOwner::System) => {}
            Some(MaterializedViewOwner::Anonymous) => bundle.anonymous = true,
            None => {
                return Err(RedDBError::Query(format!(
                    "permission denied: materialized view {name} has no recorded owner, so it is not refreshed while authentication is enabled; recreate it with CREATE OR REPLACE MATERIALIZED VIEW"
                )))
            }
        }
        // The refreshing session's `WITHIN` and `SET LOCAL TENANT` are not
        // the owner's.
        let scope = ScopeOverride {
            tenant: bundle
                .tenant
                .clone()
                .map_or(FieldOverride::Clear, FieldOverride::Set),
            ..ScopeOverride::default()
        };
        with_snapshot_bundle(&bundle, || {
            let _scope = ScopeOverrideGuard::install(scope);
            // A cached result would not see a grant revoked since.
            let _live = UncachedResults::enter();
            self.execute_query_expr(body.clone())
        })
    }

    fn materialized_view_last_error(&self, name: &str) -> Option<String> {
        self.inner
            .materialized_views
            .read()
            .metadata()
            .into_iter()
            .find(|view| view.name == name)
            .and_then(|view| view.last_error)
    }

    pub fn refresh_due_materialized_views(&self) {
        // A replica gets the rows of each refresh from its primary. A server
        // that takes no writes now refreshes the views later.
        if self.write_gate().is_read_only() {
            return;
        }
        let due = {
            let mut cache = self.inner.materialized_views.write();
            cache.claim_due_at(std::time::Instant::now())
        };
        for name in due {
            // Round-trip through `execute_query` (rather than the
            // expression-only `execute_query_expr` entry, which
            // explicitly rejects DDL/maintenance statements). Failures
            // are captured inside the RefreshMaterializedView handler
            // via `record_refresh_failure`; the scheduler ignores the
            // Result so one bad view doesn't halt the loop.
            let stmt = format!("REFRESH MATERIALIZED VIEW {}", name);
            let previous = self.materialized_view_last_error(&name);
            if let Err(error) = self.execute_query(&stmt) {
                // Once per cause, not once per tick.
                let error = error.to_string();
                if previous.as_deref() != Some(error.as_str()) {
                    tracing::warn!(view = %name, %error, "scheduled materialized view refresh failed");
                }
            }
        }
    }
}

/// Whether `contract` is like the one of `ensure_materialized_view_backing`.
fn may_be_made_for_a_view(contract: &crate::physical::CollectionContract) -> bool {
    contract.origin == crate::physical::ContractOrigin::Implicit
        && contract.declared_model == crate::catalog::CollectionModel::TABLE
        && contract.table_def.is_none()
}

/// Why a view over a table that existed first is not refreshed.
pub(super) fn rows_of_a_table(name: &str) -> String {
    format!(
        "materialized view {name} has the name of a collection that existed first or got rows of its own, and a refresh would replace its rows; DROP MATERIALIZED VIEW {name} removes the view and keeps the collection; to delete those rows and have the view, use DROP TABLE {name} after that and create the view again"
    )
}

fn quote_maintenance_identifier(identifier: &str) -> String {
    format!("\"{}\"", identifier.replace('"', "\"\""))
}

#[cfg(not(target_family = "wasm"))]
fn extract_sql_shard_value(
    entity: &crate::storage::UnifiedEntity,
    shard_col: &str,
    collection_schema: Option<&[String]>,
) -> Option<reddb_types::Value> {
    if shard_col == "__reddb_document_id" {
        return None;
    }
    let crate::storage::EntityData::Row(row) = &entity.data else {
        return None;
    };
    let value = row
        .named
        .as_ref()
        .and_then(|named| {
            named
                .iter()
                .find(|(k, _)| k.eq_ignore_ascii_case(shard_col))
                .map(|(_, v)| v)
        })
        .or_else(|| {
            let schema = row
                .schema
                .as_deref()
                .map(Vec::as_slice)
                .or(collection_schema)?;
            schema
                .iter()
                .position(|name| name.eq_ignore_ascii_case(shard_col))
                .and_then(|idx| row.columns.get(idx))
        })?;
    match value {
        reddb_types::Value::Text(_)
        | reddb_types::Value::Integer(_)
        | reddb_types::Value::BigInt(_)
        | reddb_types::Value::UnsignedInteger(_)
        | reddb_types::Value::Float(_)
        | reddb_types::Value::Boolean(_)
        | reddb_types::Value::Timestamp(_)
        | reddb_types::Value::TimestampMs(_)
        | reddb_types::Value::Date(_)
        | reddb_types::Value::Duration(_) => Some(value.clone()),
        _ => None,
    }
}

#[cfg(not(target_family = "wasm"))]
type GroupedShardCandidates = (
    std::collections::BTreeMap<Vec<u8>, (reddb_types::Value, Vec<crate::storage::EntityId>)>,
    Vec<crate::storage::EntityId>,
);

#[cfg(not(target_family = "wasm"))]
fn partition_sweep_candidates_by_shard_value(
    store: &crate::storage::unified::UnifiedStore,
    collection: &str,
    shard_col: &str,
    candidates: Vec<crate::storage::EntityId>,
) -> GroupedShardCandidates {
    let collection_schema = store
        .get_collection(collection)
        .and_then(|manager| manager.column_schema());
    let mut groups = GroupedShardCandidates::default();
    for id in candidates {
        let shard_val = store
            .try_get(collection, id, usize::MAX)
            .ok()
            .flatten()
            .and_then(|entity| {
                extract_sql_shard_value(
                    &entity,
                    shard_col,
                    collection_schema.as_deref().map(Vec::as_slice),
                )
            });
        group_sweep_candidate(&mut groups, id, shard_val);
    }
    groups
}

#[cfg(not(target_family = "wasm"))]
fn group_sweep_candidate(
    (grouped, fallback): &mut GroupedShardCandidates,
    id: crate::storage::EntityId,
    shard_val: Option<reddb_types::Value>,
) {
    if let Some(val) = shard_val {
        let key_bytes = crate::cluster::live_coordinator::value_to_shard_key_bytes(&val);
        grouped
            .entry(key_bytes)
            .or_insert_with(|| (val, Vec::new()))
            .1
            .push(id);
    } else {
        fallback.push(id);
    }
}

#[cfg(test)]
mod universal_ttl_tests {
    use super::*;

    #[test]
    fn ledger_rejects_per_row_ttl_and_retention_policies() {
        let rt = RedDBRuntime::in_memory().expect("runtime");
        rt.execute_query("CREATE COLLECTION audit KIND blockchain")
            .expect("create ledger");

        let ttl_err = rt
            .execute_query("INSERT INTO audit (action) VALUES ('login') WITH TTL 60s")
            .expect_err("ledger must reject WITH TTL");
        assert!(
            format!("{ttl_err:?}").contains("hash chain"),
            "unexpected error: {ttl_err:?}"
        );

        let exp_err = rt
            .execute_query(
                "INSERT INTO audit (action) VALUES ('login') WITH EXPIRES AT 9999999999000",
            )
            .expect_err("ledger must reject WITH EXPIRES AT");
        assert!(
            format!("{exp_err:?}").contains("hash chain"),
            "unexpected error: {exp_err:?}"
        );

        let ret_err = rt
            .execute_query("ALTER COLLECTION audit SET RETENTION 7d")
            .expect_err("ledger must reject SET RETENTION");
        assert!(
            format!("{ret_err:?}").contains("hash chain"),
            "unexpected error: {ret_err:?}"
        );

        // Normal inserts without TTL still succeed.
        rt.execute_query("INSERT INTO audit (action) VALUES ('login')")
            .expect("ledger insert without TTL");
    }

    #[test]
    fn graph_node_ttl_expiry_cascades_incident_edges() {
        let rt = RedDBRuntime::in_memory().expect("runtime");
        rt.execute_query("CREATE GRAPH social")
            .expect("create graph");

        // Node 'alice' expires at t=1_000_000 ms; 'bob' and 'carol' do not expire.
        rt.execute_query(
            "INSERT INTO social NODE (label, node_type) VALUES ('alice', 'Person') WITH EXPIRES AT 1000000",
        )
        .expect("insert expiring alice");
        rt.execute_query("INSERT INTO social NODE (label, node_type) VALUES ('bob', 'Person')")
            .expect("insert bob");
        rt.execute_query("INSERT INTO social NODE (label, node_type) VALUES ('carol', 'Person')")
            .expect("insert carol");

        // Edges: alice -> bob (must cascade), bob -> carol (must survive).
        rt.execute_query(
            "INSERT INTO social EDGE (from, to, label) VALUES ('alice', 'bob', 'KNOWS')",
        )
        .expect("insert edge alice->bob");
        rt.execute_query(
            "INSERT INTO social EDGE (from, to, label) VALUES ('bob', 'carol', 'KNOWS')",
        )
        .expect("insert edge bob->carol");

        // Sweep after alice's deadline.
        let swept = rt.sweep_individual_ttl_tick_at(64, 2_000_000);
        assert_eq!(
            swept, 2,
            "expected expired node alice + incident edge alice->bob to be swept"
        );

        let store = rt.db().store();
        let manager = store.get_collection("social").expect("social graph");
        let mut remaining_nodes = Vec::new();
        let mut remaining_edges = Vec::new();
        for entity in manager.query_all(|_| true) {
            match &entity.kind {
                crate::storage::EntityKind::GraphNode(node) => {
                    remaining_nodes.push(node.label.clone());
                }
                crate::storage::EntityKind::GraphEdge(edge) => {
                    remaining_edges.push((edge.from_node.clone(), edge.to_node.clone()));
                }
                _ => {}
            }
        }
        remaining_nodes.sort();
        assert_eq!(remaining_nodes, vec!["bob", "carol"]);
        assert_eq!(
            remaining_edges.len(),
            1,
            "only bob->carol edge should remain, got {remaining_edges:?}"
        );
    }

    #[test]
    fn graph_ttl_candidate_read_error_keeps_the_batch_pending() {
        check_graph_ttl_retry(GraphFault::Candidate);
    }

    #[cfg(not(target_family = "wasm"))]
    #[test]
    fn graph_ttl_ownership_read_error_keeps_the_batch_pending() {
        check_graph_ttl_retry(GraphFault::Ownership);
    }

    #[test]
    fn graph_ttl_partial_edge_scan_keeps_the_batch_pending() {
        check_graph_ttl_retry(GraphFault::EdgeScan);
    }

    #[cfg(not(target_family = "wasm"))]
    #[test]
    fn graph_ttl_two_owners_retry_routing_without_expiring_the_mirror() {
        check_graph_ttl_retry(GraphFault::EdgeRouting);
    }

    #[derive(Clone, Copy, Debug)]
    enum GraphFault {
        Candidate,
        Ownership,
        EdgeScan,
        EdgeRouting,
    }

    #[cfg(not(target_family = "wasm"))]
    fn place_graph_ranges(
        coordinator: &crate::cluster::LiveClusterCoordinator,
        path: &std::path::Path,
        mirror: crate::storage::EntityId,
    ) {
        use crate::cluster::{
            hash_shard_key_to_slot, ClusterCatalogEvent, WireRangeOwnership,
            PRODUCTION_HASH_SLOT_COUNT,
        };
        use reddb_file::{DurableControlPlaneKind, FileControlPlaneLog};

        let slot = hash_shard_key_to_slot(&mirror.raw().to_be_bytes()).value();
        let ranges = [
            (0, slot, "n1", "n2"),
            (slot, slot + 1, "n2", "n1"),
            (slot + 1, PRODUCTION_HASH_SLOT_COUNT, "n1", "n2"),
        ]
        .into_iter()
        .filter(|(start, end, _, _)| start < end)
        .enumerate()
        .map(
            |(i, (slot_start, slot_end, owner, peer))| WireRangeOwnership {
                collection: "social".into(),
                range_id: i as u64 + 1,
                slot_start,
                slot_end,
                owner_id: owner.into(),
                hot_mirror_replicas: vec![peer.into()],
                replication_factor: 2,
                ownership_epoch: 1,
                catalog_version: 1,
                shard_key_mode: "hash".into(),
            },
        )
        .collect();
        let event = ClusterCatalogEvent::EstablishCollection {
            collection: "social".into(),
            shard_column: "rid".into(),
            shard_key_mode: "hash".into(),
            ranges,
            time_bucket_ns: None,
        };
        let log = FileControlPlaneLog::new(path);
        let entry = log
            .append(
                1,
                DurableControlPlaneKind::OwnershipTransition,
                serde_json::to_vec(&event).unwrap(),
            )
            .unwrap();
        log.commit_entry(&entry).unwrap();
        coordinator.sync_from_control_log(&log);
    }

    fn check_graph_ttl_retry(fault: GraphFault) {
        use crate::storage::{engine::BTree, EntityId, EntityKind, StoreError, Versions};
        use reddb_engine::storage::collection_read::{
            CollectionCursor, CollectionRead, EncodedRecord, PagedCollection,
        };
        use reddb_engine::storage::metadata_codec::serialize_entity_record;
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::sync::Arc;

        // A persistent bad candidate could fail again in the edge walk or
        // DELETE and mask an ignored error in the candidate loop.
        struct FailPointOnce {
            source: Arc<dyn CollectionRead + Send + Sync>,
            id: EntityId,
            armed: AtomicBool,
        }
        impl CollectionRead for FailPointOnce {
            fn get_record(
                &self,
                id: EntityId,
                limit: usize,
            ) -> Result<Option<EncodedRecord>, StoreError> {
                if id == self.id && self.armed.swap(false, Ordering::SeqCst) {
                    return Err(StoreError::Io(std::io::Error::other("TTL candidate read")));
                }
                self.source.get_record(id, limit)
            }
            fn cursor(&self) -> Result<Box<dyn CollectionCursor + '_>, StoreError> {
                self.source.cursor()
            }
            fn owned_cursor(&self) -> Result<Box<dyn CollectionCursor>, StoreError> {
                self.source.owned_cursor()
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let options = crate::RedDBOptions::persistent(dir.path().join("social.rdb"))
            .with_storage_profile(
                crate::storage::profile::StorageDeployPreset::PrimaryReplicaDev.selection(),
            )
            .expect("profile")
            .with_background_work(false)
            .with_auto_checkpoint(0);
        let rt = RedDBRuntime::with_options(options).expect("open");
        let deadline = 9_000_000_000_000u64;
        for sql in [
            "CREATE GRAPH social",
            "INSERT INTO social NODE (label, node_type) VALUES ('dave', 'Person') WITH EXPIRES AT 9000000000000",
            "INSERT INTO social NODE (label, node_type) VALUES ('alice', 'Person') WITH EXPIRES AT 9000000000000",
            "INSERT INTO social NODE (label, node_type) VALUES ('bob', 'Person')",
            "INSERT INTO social NODE (label, node_type) VALUES ('carol', 'Person')",
            "INSERT INTO social EDGE (from, to, label) VALUES ('alice', 'bob', 'KNOWS')",
            "INSERT INTO social EDGE (from, to, label) VALUES ('bob', 'carol', 'KNOWS')",
            "INSERT INTO social EDGE (from, to, label) VALUES ('alice', 'carol', 'KNOWS')",
        ] {
            rt.execute_query(sql).expect(sql);
        }
        let store = rt.db().store();
        let manager = store.get_collection("social").unwrap();
        let scheduled = manager.metadata_expiry_entries();
        assert_eq!(scheduled.len(), 2);
        let tree = Arc::new(BTree::new(Arc::clone(store.pager().expect("pager"))));
        let mut before = Vec::new();
        manager
            .rows(Versions::Latest)
            .in_id_order()
            .each_with_metadata(|row, metadata| {
                let data = serialize_entity_record(row, metadata, store.format_version());
                tree.insert(&row.id.raw().to_be_bytes(), &data).unwrap();
                before.push((row.id, row.kind.clone(), row.data.clone()));
                true
            })
            .unwrap();
        assert_eq!(before.len(), 7);
        for (index, name) in ["dave", "alice", "bob", "carol"].iter().enumerate() {
            assert!(matches!(&before[index].1, EntityKind::GraphNode(node) if node.label == *name));
        }
        for (index, from, to) in [(4usize, 1usize, 2usize), (5, 2, 3), (6, 1, 3)] {
            let EntityKind::GraphEdge(edge) = &before[index].1 else {
                panic!("missing edge")
            };
            assert_eq!(edge.from_node, before[from].0.raw().to_string());
            assert_eq!(edge.to_node, before[to].0.raw().to_string());
            assert_eq!(edge.label, "KNOWS");
        }
        let placed = matches!(fault, GraphFault::EdgeRouting);
        let slot = match fault {
            GraphFault::Candidate | GraphFault::Ownership => 1,
            GraphFault::EdgeScan | GraphFault::EdgeRouting => 6,
        };
        let key = before[slot].0.raw().to_be_bytes();
        let intact = tree.get(&key).unwrap().unwrap();
        #[cfg(not(target_family = "wasm"))]
        let clustered = placed || matches!(fault, GraphFault::Ownership);
        #[cfg(not(target_family = "wasm"))]
        let _cluster_runtime = clustered.then(|| {
            use crate::cluster::{ClusterConfig, LiveClusterCoordinator};
            use crate::replication::supervisor::{
                SupervisorConfig, SupervisorMode, SupervisorNode, SupervisorPeer,
            };
            let addr = "http://127.0.0.1:19991";
            let config = SupervisorConfig::from_failover_profile(
                "n1",
                addr,
                vec![SupervisorPeer::data("n1", addr)],
                crate::replication::FailoverProfile::AGGRESSIVE,
            )
            .with_mode(SupervisorMode::ShardedCluster);
            let supervisor = SupervisorNode::new_data(rt.clone(), config);
            let coordinator = LiveClusterCoordinator::new(
                ClusterConfig::new("ttl-test", "n1", addr, "", "", vec![]),
                supervisor,
            );
            let executor = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            coordinator
                .attach_runtime(rt.clone(), executor.handle().clone())
                .unwrap();
            assert!(rt.cluster_coordinator().is_some());
            if placed {
                place_graph_ranges(&coordinator, &dir.path().join("control.log"), before[0].0);
                assert_eq!(coordinator.shard_column_for("social"), "rid");
                for (i, (id, _, _)) in before.iter().enumerate() {
                    let row = store.try_get("social", *id, usize::MAX).unwrap().unwrap();
                    assert_eq!(coordinator.local_node_owns_entity("social", &row), i != 0);
                }
            }
            executor
        });
        let point_failure = !matches!(fault, GraphFault::EdgeScan);
        if !point_failure {
            tree.upsert(&key, b"bad").unwrap();
        }
        let source = Arc::new(FailPointOnce {
            source: Arc::new(PagedCollection::new(Arc::clone(&tree))),
            id: before[slot].0,
            armed: AtomicBool::new(false),
        });
        manager.install_backing(
            source.clone(),
            tree.root_page_id(),
            store.format_version(),
            65536,
            before.len() as u64,
        );
        manager.restore_metadata_expiry_projection(&scheduled, true);
        assert_eq!(
            scheduled,
            vec![(deadline, before[0].0), (deadline, before[1].0)]
        );
        if point_failure {
            source.armed.store(true, Ordering::SeqCst);
        } else {
            let mut prefix = Vec::new();
            assert!(manager
                .rows(Versions::Latest)
                .each(|row| {
                    prefix.push((row.id, row.kind.clone(), row.data.clone()));
                    true
                })
                .is_err());
            assert_eq!(
                prefix,
                before[..slot],
                "first incident edge must be readable"
            );
        }

        let wal = store.durable_commit_seq();
        let cdc = rt.cdc_current_lsn();
        assert_eq!(
            rt.sweep_individual_ttl_tick_at(16, deadline),
            0,
            "{fault:?}"
        );
        assert!(
            !source.armed.load(Ordering::SeqCst),
            "candidate was never read"
        );
        assert_eq!(store.durable_commit_seq(), wal, "{fault:?}");
        assert_eq!(rt.cdc_current_lsn(), cdc, "{fault:?}");
        assert_eq!(manager.backing_removed_count(), 0, "{fault:?}");
        assert_eq!(manager.metadata_expiry_entries(), scheduled, "{fault:?}");
        let pending = rt.inner.retention_sweeper.read().get("social");
        assert_eq!(pending.ttl_rows_swept_total, 0, "{fault:?}");
        assert_eq!(pending.ttl_pending_estimate, 1, "{fault:?}");
        assert_eq!(pending.ttl_after, None, "{fault:?}");

        // Repair only the unreadable record. Reinstalling the base would hide deletions.
        if !point_failure {
            tree.upsert(&key, &intact).unwrap();
        }
        let graph = || {
            manager
                .rows(Versions::Latest)
                .in_id_order()
                .collect(|_| true)
                .unwrap()
                .into_iter()
                .map(|row| (row.id, row.kind, row.data))
                .collect::<Vec<_>>()
        };
        assert_eq!(graph(), before, "{fault:?}");
        // A stale entry must neither block the valid deletes nor cause a
        // second publication when only the missing candidate remains.
        let missing = crate::storage::EntityId::new(before.last().unwrap().0.raw() + 1);
        assert!(store
            .try_get("social", missing, usize::MAX)
            .unwrap()
            .is_none());
        let mut stale = scheduled.clone();
        stale.push((deadline, missing));
        manager.restore_metadata_expiry_projection(&stale, true);
        let expected = if placed { 3 } else { 4 };
        assert_eq!(
            rt.sweep_individual_ttl_tick_at(16, deadline),
            expected,
            "{fault:?}"
        );
        let mut survivors = vec![before[2].clone(), before[3].clone(), before[5].clone()];
        if placed {
            survivors.insert(0, before[0].clone());
            assert!(manager.metadata_expiry_entries().contains(&scheduled[0]));
        }
        assert_eq!(graph(), survivors, "{fault:?}");
        let retried = rt.inner.retention_sweeper.read().get("social");
        assert_eq!(retried.ttl_pending_estimate, 0, "{fault:?}");
        assert_eq!(retried.ttl_rows_swept_total, expected, "{fault:?}");
        let wal = store.durable_commit_seq();
        let cdc = rt.cdc_current_lsn();
        assert_eq!(
            rt.sweep_individual_ttl_tick_at(16, deadline),
            0,
            "{fault:?}"
        );
        assert_eq!(store.durable_commit_seq(), wal, "{fault:?}");
        assert_eq!(rt.cdc_current_lsn(), cdc, "{fault:?}");
        assert_eq!(graph(), survivors, "{fault:?}");
        let repeated = rt.inner.retention_sweeper.read().get("social");
        assert_eq!(repeated.ttl_pending_estimate, 0, "{fault:?}");
        assert_eq!(repeated.ttl_rows_swept_total, expected, "{fault:?}");
        #[cfg(not(target_family = "wasm"))]
        if clustered {
            rt.detach_cluster_coordinator();
        }
    }

    #[test]
    fn ttl_one_slot_advances_past_a_missing_id_without_erasing_its_replacement() {
        use crate::storage::unified::{Metadata, MetadataValue};
        use crate::storage::{UnifiedEntity, Versions};

        let rt = RedDBRuntime::with_options(
            crate::RedDBOptions::in_memory().with_background_work(false),
        )
        .unwrap();
        rt.execute_query("CREATE GRAPH deadlines").unwrap();
        rt.execute_query(
            "INSERT INTO deadlines NODE (label, node_type) VALUES ('due', 'Person') WITH EXPIRES AT 9000000000000",
        ).unwrap();
        rt.execute_query(
            "INSERT INTO deadlines NODE (label, node_type) VALUES ('also-due', 'Person') WITH EXPIRES AT 9000000000000",
        ).unwrap();
        let store = rt.db().store();
        let manager = store.get_collection("deadlines").unwrap();
        let deadline = 9_000_000_000_000u64;
        let entries = manager.metadata_expiry_entries();
        assert_eq!(entries.len(), 2);
        let missing = store.next_entity_id();
        let stale = (deadline - 1, missing);
        let page = [stale, entries[0], entries[1]];
        manager.restore_metadata_expiry_projection(&page, true);
        let state = || rt.inner.retention_sweeper.read().get("deadlines");
        let visible = || {
            manager
                .rows(Versions::Latest)
                .in_id_order()
                .collect(|_| true)
                .unwrap()
        };
        let before = visible();
        assert_eq!(before.len(), 2);
        assert_eq!((deadline, before[0].id), entries[0]);
        assert_eq!((deadline, before[1].id), entries[1]);
        let wal = store.durable_commit_seq();
        let cdc = rt.cdc_current_lsn();
        assert_eq!(rt.sweep_individual_ttl_tick_at(1, deadline), 0);
        assert_eq!(state().ttl_after, Some(stale));
        assert_eq!(state().ttl_pending_estimate, 1);
        assert_eq!(visible(), before);
        assert_eq!(store.durable_commit_seq(), wal);
        assert_eq!(rt.cdc_current_lsn(), cdc);
        assert_eq!(manager.metadata_expiry_entries(), page);

        // The stale entry is still first. The next tick must nevertheless
        // reach the first live ID and stop before the equal-deadline peer.
        assert_eq!(rt.sweep_individual_ttl_tick_at(1, deadline), 1);
        assert_eq!(state().ttl_after, Some(entries[0]));
        assert_eq!(visible(), before[1..]);
        assert_eq!(manager.metadata_expiry_entries(), [stale, entries[1]]);

        // A writer fills the previously missing position between ticks.
        manager
            .insert(UnifiedEntity::graph_node(
                missing,
                "replacement",
                "Person",
                Default::default(),
            ))
            .unwrap();
        let mut meta = Metadata::new();
        meta.set("_expires_at", MetadataValue::Timestamp(deadline + 1));
        store.set_metadata("deadlines", missing, meta).unwrap();
        let replacement = store
            .try_get("deadlines", missing, usize::MAX)
            .unwrap()
            .unwrap();
        assert_eq!(rt.sweep_individual_ttl_tick_at(1, deadline), 1);
        assert_eq!(visible(), [replacement.clone()]);
        assert_eq!(manager.metadata_expiry_entries(), [(deadline + 1, missing)]);
        assert_eq!(state().ttl_after, None);
        assert_eq!(state().ttl_pending_estimate, 0);
        assert_eq!(state().ttl_rows_swept_total, 2);
        assert_eq!(rt.sweep_individual_ttl_tick_at(1, deadline), 0);
        assert_eq!(visible(), [replacement]);
        assert_eq!(rt.sweep_individual_ttl_tick_at(1, deadline + 1), 1);
        assert!(visible().is_empty());
        assert_eq!(state().ttl_rows_swept_total, 3);
    }

    #[test]
    fn hypertable_retention_sweep_drops_expired_chunks_in_o1() {
        let rt = RedDBRuntime::in_memory().expect("runtime");
        rt.execute_query("CREATE HYPERTABLE telemetry TIME_COLUMN ts CHUNK_INTERVAL '1s' TTL '5s'")
            .expect("create hypertable");

        // Seed an old chunk (t = 1_000 ms) and a fresh chunk (t = 100_000 ms).
        let db = rt.db();
        let ht = db.hypertables();
        ht.route("telemetry", 1_000 * 1_000_000).expect("old chunk");
        ht.route("telemetry", 100_000 * 1_000_000)
            .expect("fresh chunk");
        assert_eq!(ht.show_chunks("telemetry").len(), 2);

        // Sweep at t = 100_000 ms (cutoff = 95_000 ms): old chunk drops in O(1).
        rt.sweep_retention_tick_at(64, 100_000);
        assert_eq!(ht.show_chunks("telemetry").len(), 1);
        let state = rt.inner.retention_sweeper.read().get("telemetry");
        assert!(
            state.segments_retired_total >= 1,
            "expected at least 1 retired chunk, got {}",
            state.segments_retired_total
        );
    }

    #[test]
    fn stream_retention_sweep_expires_old_entries_in_order() {
        let rt = RedDBRuntime::in_memory().expect("runtime");
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;
        let old_ms = now_ms - 60_000;
        rt.execute_query("CREATE COLLECTION events KIND stream")
            .expect("create stream");
        rt.execute_query(&format!(
            "INSERT INTO events (created_at, payload) VALUES ({old_ms}, 'old')"
        ))
        .expect("insert old event");
        rt.execute_query(&format!(
            "INSERT INTO events (created_at, payload) VALUES ({now_ms}, 'fresh')"
        ))
        .expect("insert fresh event");
        rt.execute_query("ALTER COLLECTION events SET RETENTION 5 s")
            .expect("set retention on stream");

        rt.sweep_retention_tick_at(64, now_ms);
        let state = rt.inner.retention_sweeper.read().get("events");
        assert_eq!(
            state.rows_swept_total, 1,
            "expected 1 expired stream row swept"
        );
        let rows = rt
            .execute_query("SELECT payload FROM events")
            .expect("select remaining events")
            .result
            .records;
        assert_eq!(rows.len(), 1, "only fresh event should remain: {rows:?}");
        assert_eq!(
            rows[0].get("payload"),
            Some(&reddb_types::Value::text("fresh"))
        );
    }

    #[test]
    fn b67_sql_with_ttl_anchors_exact_ms_deadline_across_second_boundary() {
        let rt = RedDBRuntime::in_memory().expect("runtime");
        rt.execute_query("CREATE TABLE ttl_exact (id INT, note TEXT)")
            .expect("create table");
        let before_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;
        rt.execute_query("INSERT INTO ttl_exact (id, note) VALUES (1, 'ephemeral') WITH TTL 1 s")
            .expect("insert with 1s ttl");
        let after_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;

        let db = rt.db();
        let manager = db.store().get_collection("ttl_exact").expect("manager");
        let entries = manager.metadata_expiry_entries();
        assert_eq!(entries.len(), 1);
        let (deadline, id) = entries[0];
        assert!(
            deadline >= before_ms.saturating_add(1_000)
                && deadline <= after_ms.saturating_add(1_000),
            "1s TTL deadline {deadline} must stay within exact-ms [{}, {}]",
            before_ms.saturating_add(1_000),
            after_ms.saturating_add(1_000)
        );
        let entity = manager.get(id).expect("entity");
        assert!(
            !db.try_entity_expired_at("ttl_exact", &entity, before_ms.saturating_add(500))
                .expect("check 500ms"),
            "1s TTL must never expire at 500 ms"
        );
        assert!(
            db.try_entity_expired_at("ttl_exact", &entity, after_ms.saturating_add(1_000))
                .expect("check 1000ms"),
            "1s TTL must be expired once 1000 ms has elapsed"
        );
    }

    #[cfg(not(target_family = "wasm"))]
    #[test]
    fn b67_owned_ttl_sweep_is_not_starved_by_earlier_mirror_deadlines() {
        use crate::application::ports::RuntimeEntityPort;
        use crate::cluster::{
            ClusterCatalogEvent, ClusterConfig, ClusterPeerInfo, LiveClusterCoordinator,
            WireRangeOwnership, PRODUCTION_HASH_SLOT_COUNT,
        };
        use crate::replication::supervisor::{SupervisorConfig, SupervisorMode, SupervisorNode};
        use crate::replication::FailoverProfile;
        use reddb_file::{DurableControlPlaneKind, FileControlPlaneLog};

        let dir = tempfile::tempdir().expect("tempdir");
        let db_path = dir.path().join("starvation.rdb");
        let cp_path = dir.path().join("control_plane.log");
        let tokio_rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("tokio");
        let rt = RedDBRuntime::with_options(crate::RedDBOptions::persistent(&db_path))
            .expect("open runtime");
        let peers = vec![
            ClusterPeerInfo::data(
                "node-1",
                "http://127.0.0.1:19401",
                "http://127.0.0.1:19501",
                "",
            ),
            ClusterPeerInfo::data(
                "node-2",
                "http://127.0.0.1:19402",
                "http://127.0.0.1:19502",
                "",
            ),
        ];
        let sup_peers: Vec<_> = peers
            .iter()
            .map(ClusterPeerInfo::to_supervisor_peer)
            .collect();
        let sup_cfg = SupervisorConfig::from_failover_profile(
            "node-1",
            "http://127.0.0.1:19401",
            sup_peers,
            FailoverProfile::AGGRESSIVE,
        )
        .with_mode(SupervisorMode::ShardedCluster);
        let supervisor = SupervisorNode::new_data(rt.clone(), sup_cfg);
        let cluster_cfg = ClusterConfig::new(
            "b67-starvation-cluster",
            "node-1",
            "http://127.0.0.1:19401",
            "http://127.0.0.1:19501",
            "",
            peers,
        )
        .with_replication_factor(2)
        .with_ranges_per_collection(2);
        let coordinator = LiveClusterCoordinator::new(cluster_cfg, Arc::clone(&supervisor));
        coordinator
            .attach_runtime(rt.clone(), tokio_rt.handle().clone())
            .expect("attach coordinator");

        rt.execute_query("CREATE KV starve_kv").expect("create kv");
        let split = PRODUCTION_HASH_SLOT_COUNT / 2;
        let cp_log = FileControlPlaneLog::new(&cp_path);
        let payload = serde_json::to_vec(&ClusterCatalogEvent::EstablishCollection {
            collection: "starve_kv".to_string(),
            shard_column: "key".to_string(),
            shard_key_mode: "hash".to_string(),
            ranges: vec![
                // Range 1: owned by node-2, node-1 is hot mirror.
                WireRangeOwnership {
                    collection: "starve_kv".to_string(),
                    range_id: 1,
                    slot_start: 0,
                    slot_end: split,
                    owner_id: "node-2".to_string(),
                    hot_mirror_replicas: vec!["node-1".to_string()],
                    replication_factor: 2,
                    ownership_epoch: 1,
                    catalog_version: 1,
                    shard_key_mode: "hash".to_string(),
                },
                // Range 2: owned by node-1, node-2 is hot mirror.
                WireRangeOwnership {
                    collection: "starve_kv".to_string(),
                    range_id: 2,
                    slot_start: split,
                    slot_end: PRODUCTION_HASH_SLOT_COUNT,
                    owner_id: "node-1".to_string(),
                    hot_mirror_replicas: vec!["node-2".to_string()],
                    replication_factor: 2,
                    ownership_epoch: 1,
                    catalog_version: 1,
                    shard_key_mode: "hash".to_string(),
                },
            ],
            time_bucket_ns: None,
        })
        .expect("serialize event");
        let entry = cp_log
            .append(1, DurableControlPlaneKind::OwnershipTransition, payload)
            .expect("append");
        cp_log.commit_entry(&entry).expect("commit");
        coordinator.sync_from_control_log(&cp_log);

        // Seed 80 mirror-owned keys with earlier deadlines (t=1_000..1_080) and
        // 5 locally-owned keys with later deadlines (t=2_000..2_005).
        let mut mirror_keys = Vec::new();
        let mut owned_keys = Vec::new();
        for idx in 0..400 {
            let key = format!("k_{idx:04}");
            let slot = crate::cluster::hash_shard_key_to_slot(key.as_bytes()).value();
            if slot < split && mirror_keys.len() < 80 {
                mirror_keys.push(key);
            } else if slot >= split && owned_keys.len() < 5 {
                owned_keys.push(key);
            }
            if mirror_keys.len() == 80 && owned_keys.len() == 5 {
                break;
            }
        }
        assert_eq!(mirror_keys.len(), 80);
        assert_eq!(owned_keys.len(), 5);

        let store = rt.db().store();
        for (i, key) in mirror_keys.iter().enumerate() {
            rt.execute_query(&format!("KV PUT starve_kv.{key} = 'm'"))
                .expect("seed mirror key");
            let (_, id) = rt
                .get_kv("starve_kv", key)
                .expect("get mirror key")
                .expect("mirror key exists");
            let mut meta = crate::storage::unified::Metadata::new();
            meta.set(
                "_expires_at",
                crate::storage::unified::MetadataValue::Timestamp(1_000 + i as u64),
            );
            store.set_metadata("starve_kv", id, meta).expect("set meta");
        }
        for (i, key) in owned_keys.iter().enumerate() {
            rt.execute_query(&format!("KV PUT starve_kv.{key} = 'o'"))
                .expect("seed owned key");
            let (_, id) = rt
                .get_kv("starve_kv", key)
                .expect("get owned key")
                .expect("owned key exists");
            let mut meta = crate::storage::unified::Metadata::new();
            meta.set(
                "_expires_at",
                crate::storage::unified::MetadataValue::Timestamp(2_000 + i as u64),
            );
            store.set_metadata("starve_kv", id, meta).expect("set meta");
        }

        // Single tick with batch_size = 8 (far smaller than the 80 preceding mirror rows)
        // must sweep all 5 owned rows without being starved by mirror deadlines, while
        // leaving all 80 mirror rows physically untouched.
        let swept = rt.sweep_individual_ttl_tick_at(8, 5_000);
        assert_eq!(swept, 5, "all 5 owned rows must be swept in one tick");
        let manager = store.get_collection("starve_kv").expect("manager");
        let visible_remaining = manager.scan(None, |_| true).len();
        assert_eq!(
            visible_remaining, 80,
            "all 80 hot-mirror rows must remain untouched until their owner replicates deletes"
        );
        supervisor.stop();
    }

    #[cfg(not(target_family = "wasm"))]
    #[test]
    fn b67_three_node_cluster_replicated_ttl_sweep_clears_all_mirrors_and_persists_across_restart()
    {
        use crate::application::ports::RuntimeEntityPort;
        use crate::auth::{AuthConfig, AuthStore};
        use crate::cluster::{
            ClusterCatalogEvent, ClusterConfig, ClusterPeerInfo, LiveClusterCoordinator,
            WireRangeOwnership, PRODUCTION_HASH_SLOT_COUNT,
        };
        use crate::grpc::{GrpcServerOptions, RedDBGrpcServer};
        use crate::replication::supervisor::{
            SupervisorConfig, SupervisorMode, SupervisorNode, SupervisorPeer,
        };
        use crate::replication::{CommitPolicy, FailoverProfile};
        use reddb_file::{DurableControlPlaneKind, FileControlPlaneLog};

        let dir = tempfile::tempdir().expect("tempdir");
        let node_ids = ["n1", "n2", "n3"];
        let db_paths: Vec<_> = (0..3)
            .map(|i| dir.path().join(format!("{}.rdb", node_ids[i])))
            .collect();

        // Run the live 3-node gRPC cluster in a dedicated Tokio runtime so
        // `shutdown_timeout` terminates every detached Tonic HTTP/2 connection
        // and mirror-shipper task cleanly before cold `.rdb` reopen on Windows.
        let cluster_rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build()
            .expect("cluster tokio runtime");
        cluster_rt.block_on(async {
            let mut listeners = Vec::new();
            let mut addrs = Vec::new();
            for _ in 0..3 {
                let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
                addrs.push(listener.local_addr().expect("addr").to_string());
                listeners.push(listener);
            }
            let urls: Vec<String> = addrs.iter().map(|a| format!("http://{a}")).collect();
            let all_cluster_peers: Vec<ClusterPeerInfo> = (0..3)
                .map(|i| ClusterPeerInfo::data(node_ids[i], &urls[i], "", ""))
                .collect();
            let all_sup_peers: Vec<SupervisorPeer> = (0..3)
                .map(|i| SupervisorPeer::data(node_ids[i], &urls[i]))
                .collect();

            let cp_path = dir.path().join("control_plane.log");
            let n_ranges: u16 = 6;
            let stride = PRODUCTION_HASH_SLOT_COUNT / n_ranges;
            let mut ranges = Vec::new();
            for idx in 0..n_ranges {
                let slot_start = idx * stride;
                let slot_end = if idx + 1 == n_ranges {
                    PRODUCTION_HASH_SLOT_COUNT
                } else {
                    (idx + 1) * stride
                };
                let owner_idx = (idx as usize) % 3;
                let r1 = (owner_idx + 1) % 3;
                let r2 = (owner_idx + 2) % 3;
                ranges.push(WireRangeOwnership {
                    collection: "bench_kv".to_string(),
                    range_id: u64::from(idx) + 1,
                    slot_start,
                    slot_end,
                    owner_id: node_ids[owner_idx].to_string(),
                    hot_mirror_replicas: vec![node_ids[r1].to_string(), node_ids[r2].to_string()],
                    replication_factor: 3,
                    ownership_epoch: 1,
                    catalog_version: 1,
                    shard_key_mode: "hash".to_string(),
                });
            }
            let cp_log = FileControlPlaneLog::new(&cp_path);
            let payload = serde_json::to_vec(&ClusterCatalogEvent::EstablishCollection {
                collection: "bench_kv".to_string(),
                shard_column: "key".to_string(),
                shard_key_mode: "hash".to_string(),
                ranges,
                time_bucket_ns: None,
            })
            .expect("serialize catalog");
            let cp_entry = cp_log
                .append(1, DurableControlPlaneKind::OwnershipTransition, payload)
                .expect("append catalog");
            cp_log.commit_entry(&cp_entry).expect("commit catalog");

            let mut runtimes = Vec::new();
            let mut coords = Vec::new();
            let mut supervisors = Vec::new();
            let mut servers = Vec::new();

            for (i, listener) in listeners.into_iter().enumerate() {
                let mut rt = RedDBRuntime::with_options(
                    crate::RedDBOptions::persistent(&db_paths[i])
                        .with_storage_profile(crate::StorageDeployPreset::Cluster.selection())
                        .expect("cluster preset"),
                )
                .expect("persistent runtime");
                // Keep background sweepers off so this test controls exact sweep timing.
                rt.stop_background_tasks_for_test();
                let sup_cfg = SupervisorConfig::from_failover_profile(
                    node_ids[i],
                    &urls[i],
                    all_sup_peers.clone(),
                    FailoverProfile::AGGRESSIVE,
                )
                .with_mode(SupervisorMode::ShardedCluster);
                let sup = SupervisorNode::new_data(rt.clone(), sup_cfg);
                let mut cfg = ClusterConfig::new(
                    "b67-3n-ttl-cluster",
                    node_ids[i],
                    &urls[i],
                    "",
                    "",
                    all_cluster_peers.clone(),
                );
                cfg.default_commit_policy = CommitPolicy::Quorum;
                let coord = LiveClusterCoordinator::new(cfg, Arc::clone(&sup));
                coord
                    .attach_runtime(rt.clone(), tokio::runtime::Handle::current())
                    .expect("attach coordinator");
                coord.sync_from_control_log(&cp_log);
                rt.execute_query("CREATE KV bench_kv").expect("create kv");

                let server = RedDBGrpcServer::with_options(
                    rt.clone(),
                    GrpcServerOptions {
                        bind_addr: addrs[i].clone(),
                        tls: None,
                    },
                    Arc::new(AuthStore::new(AuthConfig {
                        require_auth: false,
                        ..AuthConfig::default()
                    })),
                )
                .with_supervisor(Arc::clone(&sup));
                let task = tokio::spawn(async move {
                    let _ = server.serve_on(listener).await;
                });
                runtimes.push(rt);
                coords.push(coord);
                supervisors.push(sup);
                servers.push(task);
            }

            // Write 30 TTL keys (EXPIRE 2s) + 1 permanent key (`ttl_z`) via cluster ingress
            // under CommitPolicy::Quorum across all 3 owners / 6 RF=3 ranges.
            let coord0 = Arc::clone(&coords[0]);
            tokio::task::spawn_blocking(move || {
                for i in 0..30usize {
                    let sql = format!("KV PUT bench_kv.ttl_{i:02} = 'v_{i}' EXPIRE 2s");
                    coord0
                        .intercept_query(&sql, &[], Some(CommitPolicy::Quorum), 0, false)
                        .expect("quorum ttl put");
                }
                coord0
                    .intercept_query(
                        "KV PUT bench_kv.ttl_z = 'keep'",
                        &[],
                        Some(CommitPolicy::Quorum),
                        0,
                        false,
                    )
                    .expect("quorum permanent put");
            })
            .await
            .expect("seed cluster ttl");

            // Wait briefly for all 3 RF=3 replicas to hold all 31 rows.
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
            loop {
                let counts: Vec<usize> = runtimes
                    .iter()
                    .map(|rt| {
                        rt.db()
                            .store()
                            .get_collection("bench_kv")
                            .map_or(0, |m| m.count())
                    })
                    .collect();
                if counts == vec![31, 31, 31] {
                    break;
                }
                assert!(
                    std::time::Instant::now() < deadline,
                    "expected 31 replicated rows on all 3 nodes before sweep, got {counts:?}"
                );
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }

            // Sweep at future clock (now + 10s) on each node. Each owner sweeps ONLY its
            // owned ranges and replicates ChangeOperation::Delete to both hot mirrors!
            let future_ms = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis() as u64
                + 10_000;
            let mut total_swept = 0u64;
            for rt in &runtimes {
                let rt_clone = rt.clone();
                let swept = tokio::task::spawn_blocking(move || {
                    rt_clone.sweep_individual_ttl_tick_at(256, future_ms)
                })
                .await
                .expect("sweep join");
                total_swept += swept;
            }
            assert_eq!(
                total_swept, 30,
                "exactly 30 owned expired rows must be swept across the 3 range owners"
            );

            // Wait for hot-mirror shippers to deliver all replicated deletes to every node.
            let converge_deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
            loop {
                let visible_counts: Vec<usize> = runtimes
                    .iter()
                    .map(|rt| {
                        rt.db()
                            .store()
                            .get_collection("bench_kv")
                            .map_or(0, |m| m.scan(None, |_| true).len())
                    })
                    .collect();
                if visible_counts == vec![1, 1, 1] {
                    break;
                }
                assert!(
                    std::time::Instant::now() < converge_deadline,
                    "hot mirrors must reclaim all 30 expired rows via replicated deletes; remaining visible counts={visible_counts:?}"
                );
                tokio::time::sleep(std::time::Duration::from_millis(25)).await;
            }

            for task in servers {
                task.abort();
                let _ = task.await;
            }
            for sup in &supervisors {
                sup.stop();
            }
            for rt in &runtimes {
                rt.checkpoint().expect("checkpoint");
                rt.graceful_shutdown(true).expect("shutdown");
                rt.detach_cluster_coordinator();
            }
            drop(coords);
            drop(supervisors);
            drop(runtimes);
        });
        cluster_rt.shutdown_timeout(std::time::Duration::from_secs(2));

        // Reopen all 3 `.rdb` files directly from disk and prove 0 expired rows
        // survive across restart on every node and every read surface.
        for (i, path) in db_paths.iter().enumerate() {
            let reopened = RedDBRuntime::with_options(
                crate::RedDBOptions::persistent(path)
                    .with_storage_profile(crate::StorageDeployPreset::Cluster.selection())
                    .expect("reopen cluster preset"),
            )
            .unwrap_or_else(|err| panic!("reopen runtime {}: {err}", node_ids[i]));
            let manager = reopened
                .db()
                .store()
                .get_collection("bench_kv")
                .expect("bench_kv exists");
            let visible_count = manager.scan(None, |_| true).len();
            assert_eq!(
                visible_count, 1,
                "node {} must have exactly 1 live row (`ttl_z`) after restart, got {visible_count}",
                node_ids[i]
            );
            assert_eq!(
                manager.scheduled_metadata_expiry_count(),
                0,
                "node {} must have 0 scheduled TTL expiries after restart",
                node_ids[i]
            );
            let list = reopened
                .execute_query("KV LIST bench_kv PREFIX ttl_")
                .expect("post-restart kv list")
                .result
                .records;
            assert_eq!(
                list.len(),
                1,
                "node {} post-restart KV LIST must return only ttl_z",
                node_ids[i]
            );
            assert_eq!(list[0].get("key"), Some(&reddb_types::Value::text("ttl_z")));
            let sql_rows = reopened
                .execute_query("SELECT key, value FROM bench_kv ORDER BY key")
                .expect("post-restart sql select")
                .result
                .records;
            assert_eq!(
                sql_rows.len(),
                1,
                "node {} post-restart SQL SELECT must return only ttl_z",
                node_ids[i]
            );
            assert_eq!(
                sql_rows[0].get("key"),
                Some(&reddb_types::Value::text("ttl_z"))
            );
            assert_eq!(
                reopened
                    .get_kv("bench_kv", "ttl_00")
                    .expect("post-restart kv get"),
                None
            );
            reopened.graceful_shutdown(true).expect("reopen shutdown");
        }
    }
}
