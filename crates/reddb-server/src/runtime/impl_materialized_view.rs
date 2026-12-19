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
            if db.hypertables().get(name).is_some() {
                if self.owns_collection_range_for_sweep(name) {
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
            }

            if remaining == 0 {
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

            // Quoted like the TTL sweep so system collections such as
            // `red.control_events` bypass the virtual `red.*` rewrite.
            let table = quote_maintenance_identifier(name);
            // When the scan read every candidate as expired, a statement that
            // removes none of them is a fault. It used to go unseen: the
            // ledger of a store kept every event.
            let submitted = candidates.len();
            let first = candidates.first().copied();
            let result = if contract.retention_column.is_some() {
                super::retention_sweeper::with_explicit_retention_delete_candidates(
                    candidates,
                    name,
                    now_ms,
                    || self.execute_query(&format!("DELETE FROM {table} WHERE rid IS NOT NULL")),
                )
            } else {
                let stmt = format!("DELETE FROM {table} WHERE {ts_column} < {cutoff}");
                super::retention_sweeper::with_delete_candidates(
                    candidates,
                    name,
                    &ts_column,
                    || self.execute_query(&stmt),
                )
            };
            let unremoved = match &result {
                Ok(r) if r.affected_rows == 0 && all_expired => Some(None),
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
                Ok(r) => (r.affected_rows, u64::from(scanned > 0)),
                Err(_) => (0, 1),
            };
            store.charge_maintenance(name, usize::try_from(deleted).unwrap_or(usize::MAX));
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
                    state.record_ttl_tick(collection, 0, 1, duration_ms, now_ms);
                    state.resume_ttl_at(collections[(index + 1) % collections.len()].clone());
                    break;
                }
            }
            let mut candidates = manager.expired_metadata_ids(now_ms, remaining.saturating_add(1));
            let has_more = candidates.len() > remaining;
            candidates.truncate(remaining);
            // ADR 0087 Cluster Invariant #2: only the current range owner
            // sweeps expired entities in cluster mode; hot mirrors wait for
            // replicated deletes.
            self.retain_owned_sweep_candidates(&store, collection, &mut candidates);
            if candidates.is_empty() {
                continue;
            }
            remaining = remaining.saturating_sub(candidates.len());

            // ADR 0087: expiring a `GraphNode` cascades deletion to incident
            // `GraphEdge`s in the same collection so dangling edges never
            // accumulate.
            let mut cascade_ids = std::collections::HashSet::new();
            let is_graph = contract
                .as_ref()
                .is_some_and(|c| c.declared_model.is_graph());
            let mut expired_node_refs = std::collections::HashSet::new();
            for id in &candidates {
                if let Ok(Some(entity)) = store.try_get(collection, *id, usize::MAX) {
                    if let crate::storage::EntityKind::GraphNode(node) = &entity.kind {
                        expired_node_refs.insert(entity.id.raw().to_string());
                        if !node.label.is_empty() {
                            expired_node_refs.insert(node.label.clone());
                        }
                    }
                }
            }
            if !expired_node_refs.is_empty() || is_graph && !expired_node_refs.is_empty() {
                let existing_set: std::collections::HashSet<_> =
                    candidates.iter().copied().collect();
                let _ = manager.try_for_each_entity(usize::MAX, |entity| {
                    if !crate::storage::SegmentManager::scan_entity_visible(None, entity) {
                        return true;
                    }
                    if let crate::storage::EntityKind::GraphEdge(edge) = &entity.kind {
                        if (expired_node_refs.contains(&edge.from_node)
                            || expired_node_refs.contains(&edge.to_node))
                            && !existing_set.contains(&entity.id)
                        {
                            cascade_ids.insert(entity.id);
                        }
                    }
                    true
                });
                candidates.extend(cascade_ids.iter().copied());
            }

            let statement = format!(
                "DELETE FROM {} WHERE rid >= 0",
                quote_maintenance_identifier(collection)
            );
            let result = super::retention_sweeper::with_ttl_delete_candidates_and_cascades(
                candidates,
                cascade_ids,
                collection,
                now_ms,
                || self.execute_query(&statement),
            );
            let (swept, pending_estimate) = match result {
                Ok(result) => (result.affected_rows, u64::from(has_more)),
                Err(_) => (0, 1),
            };
            swept_total = swept_total.saturating_add(swept);
            let duration_ms = started.elapsed().as_millis().min(u128::from(u64::MAX)) as u64;
            self.inner.retention_sweeper.write().record_ttl_tick(
                collection,
                swept,
                pending_estimate,
                duration_ms,
                now_ms,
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

    pub fn refresh_due_materialized_views(&self) {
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
            let _ = self.execute_query(&stmt);
        }
    }
}

fn quote_maintenance_identifier(identifier: &str) -> String {
    format!("\"{}\"", identifier.replace('"', "\"\""))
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
}
