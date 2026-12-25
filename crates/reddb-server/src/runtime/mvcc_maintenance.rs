//! Paced table-history maintenance for standalone embedded runtimes.
use std::time::{Duration, Instant};

use super::RedDBRuntime;
use crate::storage::profile::DeployProfile;
use crate::storage::unified::store::MvccReclaimCursor;
use crate::storage::StoreError;

#[derive(Default)]
pub(super) struct MvccMaintenance {
    current: Option<MvccReclaimCursor>,
    after_collection: Option<String>,
    retry_after: Option<Instant>,
    last_warning: Option<Instant>,
    /// A collection whose reclaim used up its share of the next checkpoint.
    waiting: Option<String>,
    next_checkpoint: Option<Instant>,
}

/// The shortest time between two checkpoints taken for reclaim alone. After a
/// long one it is ten times what that took, so they hold back statements for
/// a small part of the time at most.
const RECLAIM_CHECKPOINT_EVERY: Duration = Duration::from_secs(5);

impl RedDBRuntime {
    /// Foreground pressure and the periodic worker share one paced cursor.
    /// Never wait behind another collector while a mutation holds row locks.
    pub(super) fn try_reclaim_history_tick(&self) -> bool {
        let Some(mut state) = self.inner.mvcc_maintenance.try_lock() else {
            return false;
        };
        self.reclaim_history_tick_count(&mut state, usize::MAX)
            .is_some()
    }

    /// Background maintenance burst: advances past clean collections and drains
    /// active dead-version backlogs (e.g. high-churn `ON CONFLICT DO UPDATE`
    /// tables in Cluster/Serverless/Embedded deployments) within a strict
    /// wall-clock and tick cap while honoring `maintenance_allowance` so
    /// checkpoints remain sparse deltas (B-33).
    ///
    /// Each tick holds the publication fence once, for about two
    /// milliseconds. Several in a row held a statement for all of them; the
    /// pause lets it through after one (B-516).
    ///
    /// On a busy machine it does little, but goes on: a server busy with its
    /// own updates stayed busy, reclaimed nothing and only got slower.
    pub(super) fn try_reclaim_history_burst(&self) -> usize {
        const MAX_PRODUCTIVE_TICKS: usize = 16;
        const MAX_EMPTY_SCANS: usize = 16;
        const MAX_BURST_WALL: Duration = Duration::from_millis(150);
        const PAUSE: Duration = Duration::from_millis(10);
        // A tick shorter than this found next to nothing to read or remove.
        const PAUSE_AFTER: Duration = Duration::from_millis(1);
        const BUSY_TICKS: usize = 4;
        const BUSY_PAUSE: Duration = Duration::from_millis(50);

        let busy = self.hardware_governor().should_shed_background();
        let (ticks_max, pause) = if busy {
            (BUSY_TICKS, BUSY_PAUSE)
        } else {
            (MAX_PRODUCTIVE_TICKS, PAUSE)
        };
        let started = Instant::now();
        let mut total_reclaimed = 0usize;
        let mut productive_ticks = 0usize;
        let mut empty_scans = 0usize;
        loop {
            let tick_started = Instant::now();
            // Not held during the pause: statements under memory pressure
            // share the cursor.
            let Some(reclaimed) = self
                .inner
                .mvcc_maintenance
                .try_lock()
                .and_then(|mut state| self.reclaim_history_tick_count(&mut state, 1))
            else {
                break;
            };
            total_reclaimed = total_reclaimed.saturating_add(reclaimed);
            let worked = tick_started.elapsed() >= PAUSE_AFTER || (busy && reclaimed > 0);
            if reclaimed > 0 || (busy && worked) {
                productive_ticks += 1;
                if productive_ticks >= ticks_max {
                    break;
                }
            } else {
                empty_scans += 1;
                if empty_scans >= MAX_EMPTY_SCANS {
                    break;
                }
            }
            if (!busy && started.elapsed() >= MAX_BURST_WALL)
                || self.hardware_governor().should_shed_background() != busy
            {
                break;
            }
            if worked {
                std::thread::sleep(pause);
            }
        }
        total_reclaimed
    }

    /// Takes the checkpoint that reclaim of a large table waits for.
    ///
    /// Statements ask for one once they changed enough rows. A table that got
    /// few or no statements after a burst of updates never did, and kept the
    /// old versions of the burst (B-516).
    pub(super) fn checkpoint_for_waiting_reclaim(&self) {
        let Some(mut state) = self.inner.mvcc_maintenance.try_lock() else {
            return;
        };
        let Some(collection) = state.waiting.as_deref() else {
            return;
        };
        let db = self.db();
        if state.next_checkpoint.is_some_and(|at| Instant::now() < at)
            || self.inner.lifecycle.phase() != super::lifecycle::Phase::Ready
            || db.options().auto_checkpoint_pages == 0
            || !self.reader_deferral_available()
        {
            return;
        }
        // The members of a cluster take turns: see `checkpoint_cluster_delta`.
        #[cfg(not(target_family = "wasm"))]
        if self.cluster_coordinator().is_some() {
            return;
        }
        // A checkpoint came meanwhile, and reclaim goes on without this one.
        if db.store().maintenance_allowance_up_to(collection, 1) > 0 {
            state.waiting = None;
            return;
        }
        // A reader of the table, or a checkpoint for its statements, is in the
        // way: ask again at the next tick.
        let Some(mut handoff) = db.store().claim_delta_for_maintenance(collection) else {
            return;
        };
        state.waiting = None;
        drop(state);
        let started = Instant::now();
        let result = self.checkpoint_for_volume_delta(|| {
            handoff.mark_completed();
            drop(handoff);
        });
        let took = started.elapsed();
        if let Err(error) = result {
            tracing::warn!(target: "reddb::checkpoint", %error, "checkpoint for reclaim failed");
        }
        self.inner.mvcc_maintenance.lock().next_checkpoint =
            Some(Instant::now() + RECLAIM_CHECKPOINT_EVERY.max(took * 10));
    }

    fn may_reclaim_history(&self) -> bool {
        let db = self.db();
        let options = db.options();
        // PrimaryReplica needs a distributed replica low-water mark before
        // physical history can be reclaimed automatically. Embedded, Serverless,
        // and Cluster nodes replicate materialized logical changes and pin
        // live backfill/query snapshots in `SnapshotManager`, so local
        // `oldest_live_required_xid()` + VCS pins safely bound reclamation.
        !options.read_only
            && options.background_work
            && matches!(
                options.storage_profile.deploy_profile,
                DeployProfile::Embedded | DeployProfile::Serverless | DeployProfile::Cluster
            )
            && self.replication_role() == crate::replication::ReplicationRole::Standalone
            && self.inner.lifecycle.phase() == super::lifecycle::Phase::Ready
            && self.config_bool("runtime.mvcc.autovacuum.enabled", true)
    }

    /// Removes dead versions from the rows the next checkpoint writes. Called
    /// before it by the background worker, with no lock held.
    pub(super) fn remove_dead_versions_before_checkpoint(&self, collection: &str) {
        if !self.may_reclaim_history() {
            return;
        }
        let store = self.inner.db.snapshot().store();
        let started = Instant::now();
        match store.remove_dead_versions_before_checkpoint(
            collection,
            &self.snapshot_manager(),
            |collection| {
                self.mvcc_vacuum_cutoff_xid_for(collection)
                    .map_err(|error| StoreError::Serialization(error.to_string()))
            },
            |collection, rows| {
                self.index_store_ref()
                    .paged_btree_forget_rows(collection, rows)
            },
        ) {
            Ok(removed) => tracing::debug!(
                collection,
                removed,
                elapsed_ms = started.elapsed().as_millis() as u64,
                "dead versions removed before the checkpoint"
            ),
            // The checkpoint writes them with the mark of their end instead.
            Err(error) => {
                tracing::warn!(%error, collection, "dead versions stay for a later checkpoint");
            }
        }
    }

    fn reclaim_history_tick_count(
        &self,
        state: &mut MvccMaintenance,
        slices_max: usize,
    ) -> Option<usize> {
        if !self.may_reclaim_history() {
            state.current = None;
            return None;
        }
        // A collector must not append physical GC to an unrelated, possibly
        // aborted DML event capture. The periodic worker can resume this cursor.
        if crate::storage::UnifiedStore::deferred_store_wal_capture_active() {
            return None;
        }
        if state.retry_after.is_some_and(|at| Instant::now() < at) {
            return None;
        }
        let store = self.inner.db.snapshot().store();
        if state
            .current
            .as_ref()
            .is_some_and(|cursor| store.get_collection(&cursor.collection).is_none())
        {
            state.current = None;
        }
        if state.current.is_none() {
            let mut collections = store.list_collections();
            collections.sort_unstable();
            if collections.is_empty() {
                return None;
            }
            let index = state.after_collection.as_ref().map_or(0, |after| {
                collections.partition_point(|name| name <= after) % collections.len()
            });
            state.current = store.mvcc_reclaim_cursor(collections[index].clone());
        }
        let cursor = state.current.as_mut()?;
        // Native GC retains one leaf and decodes one current row at a time.
        // Charge encoded/decoded workspace before taking the publication fence.
        let _workspace = if store.config().resident_memory_bytes_max.is_some() {
            Some(self.try_reserve_query_buffer(store.mvcc_reclaim_read_limit().saturating_mul(2))?)
        } else {
            None
        };
        let scan_budget = self
            .config_u64("runtime.mvcc.autovacuum.scan_rows_per_tick", 8192)
            .clamp(1, 16384) as usize;
        let reclaim_budget = self
            .config_u64("runtime.mvcc.autovacuum.reclaim_rows_per_tick", 1024)
            .clamp(1, 4096) as usize;
        let result = store.reclaim_mvcc_tick_with(
            cursor,
            &self.snapshot_manager(),
            |collection| {
                self.mvcc_vacuum_cutoff_xid_for(collection)
                    .map_err(|error| StoreError::Serialization(error.to_string()))
            },
            |collection, rows| {
                self.index_store_ref()
                    .paged_btree_forget_rows(collection, rows)
            },
            scan_budget,
            reclaim_budget,
            slices_max,
        );
        match result {
            Ok(reclaimed) => {
                state.retry_after = None;
                if reclaimed > 0 {
                    tracing::debug!(collection = %cursor.collection, reclaimed_versions = reclaimed,
                        "paced MVCC history reclamation");
                }
                if cursor.finished() {
                    if cursor.waits_for_checkpoint() {
                        state.waiting = Some(cursor.collection.clone());
                    }
                    state.after_collection = Some(cursor.collection.clone());
                    state.current = None;
                }
                Some(reclaimed)
            }
            Err(error) => {
                state.retry_after = Some(Instant::now() + Duration::from_secs(5));
                if state
                    .last_warning
                    .is_none_or(|at| at.elapsed() >= Duration::from_secs(60))
                {
                    tracing::warn!(%error, "MVCC history reclamation deferred");
                    state.last_warning = Some(Instant::now());
                }
                // An unsuccessful WAL-backed batch is not recorded as progress.
                state.current = None;
                None
            }
        }
    }
}

#[cfg(test)]
#[path = "saves_at_the_log_limit_test.rs"]
mod saves_at_the_log_limit_tests;

#[cfg(test)]
mod tests {
    use crate::{RedDBOptions, RedDBRuntime};

    /// Reclaim took 512 rows a second. Over a large backlog it changed more
    /// rows between two checkpoints than a delta takes, and every checkpoint
    /// copied the collection again with the writers waiting.
    #[test]
    fn reclaim_takes_a_share_of_each_checkpoint_and_the_checkpoint_stays_a_delta() {
        use crate::storage::unified::store::{
            take_republished_collections, MAINTENANCE_PACED_FROM_ROWS,
            MAINTENANCE_ROWS_PER_CHECKPOINT,
        };
        let directory = tempfile::tempdir().unwrap();
        let mut runtime = RedDBRuntime::with_options(
            RedDBOptions::persistent(directory.path().join("paced.rdb"))
                .with_memory_budget(64 * 1024 * 1024)
                .with_bounded_disk_residency(true),
        )
        .unwrap();
        drop(runtime.background_tasks.take());
        runtime
            .execute_query("CREATE TABLE paced_rows (id INTEGER PRIMARY KEY, payload TEXT)")
            .unwrap();
        // A large table whose every row is dead: two shares above the size
        // from which a table is paced.
        let rows = MAINTENANCE_PACED_FROM_ROWS as usize + 2 * MAINTENANCE_ROWS_PER_CHECKPOINT + 500;
        for start in (0..rows).step_by(512) {
            let values = (start..(start + 512).min(rows))
                .map(|id| format!("({id}, 'payload-{id}')"))
                .collect::<Vec<_>>()
                .join(",");
            runtime
                .execute_query(&format!(
                    "INSERT INTO paced_rows (id, payload) VALUES {values}"
                ))
                .unwrap();
        }
        runtime.checkpoint().unwrap();
        runtime
            .execute_query("DELETE FROM paced_rows WHERE id >= 0")
            .unwrap();
        // The statement changed every row; this checkpoint is the baseline.
        runtime.checkpoint().unwrap();

        let store = runtime.db().store();
        let manager = store.get_collection("paced_rows").unwrap();
        let mut total = 0;
        let mut paced_periods = 0;
        for period in 1.. {
            assert!(period <= 12, "reclaim stopped at {total} of {rows} rows");
            // Large for the whole period: a table that shrinks below the
            // size from which it is paced is reclaimed at once from there.
            let large = manager.count() as u64
                > MAINTENANCE_PACED_FROM_ROWS + MAINTENANCE_ROWS_PER_CHECKPOINT as u64;
            let mut cursor = store.mvcc_reclaim_cursor("paced_rows".into()).unwrap();
            let mut reclaimed = 0;
            for _ in 0..1_000 {
                reclaimed += store
                    .reclaim_mvcc_tick(
                        &mut cursor,
                        &runtime.snapshot_manager(),
                        runtime.mvcc_vacuum_cutoff_xid(),
                        4096,
                        256,
                    )
                    .unwrap();
                if cursor.finished() {
                    break;
                }
            }
            assert!(cursor.finished(), "the pass over the table did not end");
            drop(cursor);
            total += reclaimed;
            take_republished_collections();
            runtime.checkpoint().unwrap();
            if large {
                paced_periods += 1;
                assert_eq!(
                    reclaimed, MAINTENANCE_ROWS_PER_CHECKPOINT,
                    "rows reclaimed from the large table before one checkpoint"
                );
                let copied: Vec<_> = take_republished_collections()
                    .into_iter()
                    .filter(|collection| collection.starts_with("paced_rows:"))
                    .collect();
                assert!(
                    copied.is_empty(),
                    "after {reclaimed} reclaimed rows the checkpoint copied {copied:?}"
                );
            }
            if total == rows {
                break;
            }
        }
        assert!(paced_periods >= 2, "{paced_periods} paced periods");
        let result = runtime
            .execute_query("SELECT COUNT(*) AS n FROM paced_rows")
            .unwrap();
        assert_eq!(
            result.result.records[0].get("n").unwrap().display_string(),
            "0"
        );
    }

    /// A checkpoint wrote the version an `UPDATE` replaced with the mark of its
    /// end, and a later one rewrote the same pages to remove it.
    #[test]
    fn a_checkpoint_writes_no_version_that_no_read_can_reach() {
        use std::sync::atomic::AtomicBool;
        // More than the size from which a table is saved row by row.
        const ROWS: usize = 40_000;
        const UPDATED: usize = 1_000;
        let directory = tempfile::tempdir().unwrap();
        let options = RedDBOptions::persistent(directory.path().join("versions.rdb"))
            .with_memory_budget(256 * 1024 * 1024)
            .with_bounded_disk_residency(true);
        let mut runtime = RedDBRuntime::with_options(options.clone()).unwrap();
        // Only this test removes versions and saves.
        drop(runtime.background_tasks.take());
        runtime
            .execute_query("CREATE TABLE versions (id INTEGER PRIMARY KEY, n INTEGER)")
            .unwrap();
        for start in (0..ROWS).step_by(1_000) {
            let values = (start..start + 1_000)
                .map(|id| format!("({id}, 0)"))
                .collect::<Vec<_>>()
                .join(",");
            runtime
                .execute_query(&format!("INSERT INTO versions (id, n) VALUES {values}"))
                .unwrap();
        }
        runtime.checkpoint().unwrap();
        let store = runtime.db().store();
        let manager = store.get_collection("versions").unwrap();
        let update = || {
            for id in 0..UPDATED {
                runtime
                    .execute_query(&format!("UPDATE versions SET n = n + 1 WHERE id = {id}"))
                    .unwrap();
            }
        };
        let save = || {
            let handoff = store
                .claim_volume_delta_handoff_for_test("versions")
                .expect("no other checkpoint runs");
            runtime.execute_off_lock_volume_delta(vec![handoff], &AtomicBool::new(false));
        };

        // A transaction that began before the updates still reads what they
        // replaced, so nothing may go.
        let reader = runtime.snapshot_manager().begin();
        update();
        save();
        assert_eq!(manager.count(), ROWS + UPDATED);
        runtime.snapshot_manager().commit(reader);

        // The next updates replace the versions of the first ones. All of
        // those go with this checkpoint; what it saved before stays for the
        // ordinary reclaim.
        update();
        assert_eq!(manager.count(), ROWS + 2 * UPDATED);
        save();
        assert_eq!(manager.count(), ROWS + UPDATED);

        drop((manager, store));
        drop(runtime);
        let reopened = RedDBRuntime::with_options(options).unwrap();
        let answer = reopened
            .execute_query("SELECT COUNT(*) AS c, SUM(n) AS s FROM versions")
            .unwrap();
        let shown = |name: &str| answer.result.records[0].get(name).unwrap().display_string();
        assert_eq!(shown("c"), ROWS.to_string());
        assert_eq!(shown("s").parse::<f64>().unwrap(), 2.0 * UPDATED as f64);
    }

    /// Reclaim stopped for as long as the machine was busy. A server busy with
    /// its own updates kept every old version (B-516).
    #[test]
    fn reclaim_goes_on_while_the_machine_stays_busy() {
        use std::time::{Duration, Instant};
        const ROWS: usize = 2_000;
        const PER_STATEMENT: usize = 500;
        const STATEMENTS: usize = 8;
        let directory = tempfile::tempdir().unwrap();
        // With its background worker, which is what stopped.
        let runtime = RedDBRuntime::with_options(
            RedDBOptions::persistent(directory.path().join("busy.rdb"))
                .with_memory_budget(256 * 1024 * 1024)
                .with_bounded_disk_residency(true),
        )
        .unwrap();
        runtime.hardware_governor().stay_busy_for_test();
        runtime
            .execute_query("CREATE TABLE busy (id INTEGER PRIMARY KEY, n INTEGER)")
            .unwrap();
        for start in (0..ROWS).step_by(500) {
            let values = (start..start + 500)
                .map(|id| format!("({id}, 0)"))
                .collect::<Vec<_>>()
                .join(",");
            runtime
                .execute_query(&format!("INSERT INTO busy (id, n) VALUES {values}"))
                .unwrap();
        }
        let store = runtime.db().store();
        let manager = store.get_collection("busy").unwrap();
        for statement in 0..STATEMENTS {
            let from = statement * PER_STATEMENT % ROWS;
            runtime
                .execute_query(&format!(
                    "UPDATE busy SET n = n + 1 WHERE id >= {from} AND id < {}",
                    from + PER_STATEMENT
                ))
                .unwrap();
            let deadline = Instant::now() + Duration::from_secs(30);
            while manager.count() - ROWS > PER_STATEMENT {
                assert!(
                    Instant::now() < deadline,
                    "{} old versions left after {} updates",
                    manager.count() - ROWS,
                    (statement + 1) * PER_STATEMENT
                );
                std::thread::sleep(Duration::from_millis(20));
            }
        }
        assert!(runtime.hardware_governor().should_shed_background());
        let result = runtime
            .execute_query("SELECT COUNT(*) AS c, SUM(n) AS s FROM busy")
            .unwrap();
        let record = &result.result.records[0];
        assert_eq!(record.get("c").unwrap().display_string(), ROWS.to_string());
        assert_eq!(
            record.get("s").unwrap().display_string(),
            (STATEMENTS * PER_STATEMENT).to_string()
        );
    }

    /// Reclaim took a fixed share of each checkpoint. Statements that changed
    /// more rows than that between two checkpoints left old versions behind
    /// for good, and every scan of the table read them (B-516).
    #[test]
    fn reclaim_keeps_pace_with_steady_updates_of_a_large_table() {
        use crate::storage::unified::store::{
            take_republished_collections, MAINTENANCE_PACED_FROM_ROWS,
        };
        const PER_STATEMENT: usize = 2_500;
        const STATEMENTS: usize = 8;
        let directory = tempfile::tempdir().unwrap();
        let mut runtime = RedDBRuntime::with_options(
            RedDBOptions::persistent(directory.path().join("steady.rdb"))
                .with_memory_budget(256 * 1024 * 1024)
                .with_bounded_disk_residency(true),
        )
        .unwrap();
        drop(runtime.background_tasks.take());
        runtime
            .execute_query("CREATE TABLE steady (id INTEGER PRIMARY KEY, n INTEGER)")
            .unwrap();
        let rows = MAINTENANCE_PACED_FROM_ROWS as usize + 7_232;
        for start in (0..rows).step_by(500) {
            let values = (start..start + 500)
                .map(|id| format!("({id}, 0)"))
                .collect::<Vec<_>>()
                .join(",");
            runtime
                .execute_query(&format!("INSERT INTO steady (id, n) VALUES {values}"))
                .unwrap();
        }
        runtime.checkpoint().unwrap();
        take_republished_collections();

        let store = runtime.db().store();
        let manager = store.get_collection("steady").unwrap();
        assert_eq!(manager.count(), rows);
        for statement in 0..STATEMENTS {
            let from = statement * PER_STATEMENT % rows;
            runtime
                .execute_query(&format!(
                    "UPDATE steady SET n = n + 1 WHERE id >= {from} AND id < {}",
                    from + PER_STATEMENT
                ))
                .unwrap();
            // What the periodic worker does between two statements.
            let mut cursor = store.mvcc_reclaim_cursor("steady".into()).unwrap();
            for _ in 0..10_000 {
                store
                    .reclaim_mvcc_tick(
                        &mut cursor,
                        &runtime.snapshot_manager(),
                        runtime.mvcc_vacuum_cutoff_xid(),
                        4096,
                        1024,
                    )
                    .unwrap();
                if cursor.finished() {
                    break;
                }
            }
            assert!(cursor.finished(), "the pass over the table did not end");
        }
        let left = manager.count() - rows;
        assert!(
            left <= 2 * PER_STATEMENT,
            "{left} old versions left after {} updates",
            STATEMENTS * PER_STATEMENT
        );
        let copied: Vec<_> = take_republished_collections()
            .into_iter()
            .filter(|collection| collection.starts_with("steady:"))
            .collect();
        assert!(copied.is_empty(), "a checkpoint copied {copied:?}");
        let result = runtime
            .execute_query("SELECT COUNT(*) AS c, SUM(n) AS s FROM steady")
            .unwrap();
        let record = &result.result.records[0];
        assert_eq!(record.get("c").unwrap().display_string(), rows.to_string());
        assert_eq!(
            record.get("s").unwrap().display_string(),
            (STATEMENTS * PER_STATEMENT).to_string()
        );
    }

    /// Reclaim of a large table waits for a checkpoint once it used up its
    /// share. Without statements none came, and the old versions of a burst of
    /// updates stayed (B-516).
    #[test]
    fn reclaim_after_a_burst_of_updates_takes_the_checkpoints_it_waits_for() {
        use crate::storage::unified::store::{
            take_republished_collections, MAINTENANCE_PACED_FROM_ROWS,
            MAINTENANCE_ROWS_PER_CHECKPOINT,
        };
        const UPDATED: usize = 3 * MAINTENANCE_ROWS_PER_CHECKPOINT;
        let directory = tempfile::tempdir().unwrap();
        let mut runtime = RedDBRuntime::with_options(
            RedDBOptions::persistent(directory.path().join("burst.rdb"))
                .with_memory_budget(256 * 1024 * 1024)
                .with_bounded_disk_residency(true),
        )
        .unwrap();
        drop(runtime.background_tasks.take());
        runtime
            .execute_query("CREATE TABLE burst (id INTEGER PRIMARY KEY, n INTEGER)")
            .unwrap();
        let rows = MAINTENANCE_PACED_FROM_ROWS as usize + 1_232;
        for start in (0..rows).step_by(500) {
            let values = (start..start + 500)
                .map(|id| format!("({id}, 0)"))
                .collect::<Vec<_>>()
                .join(",");
            runtime
                .execute_query(&format!("INSERT INTO burst (id, n) VALUES {values}"))
                .unwrap();
        }
        runtime.checkpoint().unwrap();
        for from in (0..UPDATED).step_by(1_024) {
            runtime
                .execute_query(&format!(
                    "UPDATE burst SET n = n + 1 WHERE id >= {from} AND id < {}",
                    from + 1_024
                ))
                .unwrap();
        }
        runtime.checkpoint().unwrap();
        take_republished_collections();

        let store = runtime.db().store();
        let manager = store.get_collection("burst").unwrap();
        assert_eq!(manager.count(), rows + UPDATED);
        // The periodic worker from here on, and no statement.
        let mut checkpoints = 0;
        while manager.count() > rows {
            assert!(
                checkpoints <= 8,
                "{} old versions left after {checkpoints} checkpoints",
                manager.count() - rows
            );
            for _ in 0..1_000 {
                runtime.try_reclaim_history_tick();
                if manager.count() == rows
                    || runtime.inner.mvcc_maintenance.lock().waiting.is_some()
                {
                    break;
                }
            }
            runtime.inner.mvcc_maintenance.lock().next_checkpoint = None;
            store.expire_heavy_sorted_cooldown_for_test();
            runtime.checkpoint_for_waiting_reclaim();
            checkpoints += 1;
            let mut state = runtime.inner.mvcc_maintenance.lock();
            if state.next_checkpoint.is_some() {
                // One was taken. The next has to wait, whoever asks for it.
                state.waiting = Some("burst".into());
                drop(state);
                runtime.checkpoint_for_waiting_reclaim();
                let mut state = runtime.inner.mvcc_maintenance.lock();
                assert!(state.waiting.take().is_some(), "two checkpoints in a row");
            }
        }
        let copied: Vec<_> = take_republished_collections()
            .into_iter()
            .filter(|collection| collection.starts_with("burst:"))
            .collect();
        assert!(copied.is_empty(), "a checkpoint copied {copied:?}");
        let result = runtime
            .execute_query("SELECT COUNT(*) AS c, SUM(n) AS s FROM burst")
            .unwrap();
        let record = &result.result.records[0];
        assert_eq!(record.get("c").unwrap().display_string(), rows.to_string());
        assert_eq!(
            record.get("s").unwrap().display_string(),
            UPDATED.to_string()
        );
    }

    /// Statements look only at tables above `MAINTENANCE_PACED_FROM_ROWS`
    /// rows. A table whose last checkpoint came before that size, and that
    /// changed more rows than the list holds on the way to it, was never due
    /// again: its log grew until memory ended it.
    #[test]
    fn a_table_that_grew_past_the_list_of_changed_rows_is_saved_again() {
        one_save_at_the_limit_of_the_log(12_500);
    }

    /// Its changes fit in deltas, and one came every ten thousand rows.
    #[test]
    fn a_table_is_saved_once_when_the_log_is_at_its_limit() {
        one_save_at_the_limit_of_the_log(40_000);
    }

    fn one_save_at_the_limit_of_the_log(first: usize) {
        use crate::storage::unified::segment::CHECKPOINT_MUTATIONS_MAX;
        use crate::storage::unified::store::{
            set_reader_deferral_wal_bytes_max_for_test, MAINTENANCE_PACED_FROM_ROWS,
        };
        let directory = tempfile::tempdir().unwrap();
        let runtime = RedDBRuntime::with_options(
            RedDBOptions::persistent(directory.path().join("grown.rdb"))
                .with_memory_budget(1024 * 1024 * 1024)
                .with_bounded_disk_residency(true),
        )
        .unwrap();
        runtime
            .execute_query("CREATE TABLE grown (id INTEGER PRIMARY KEY, n INTEGER)")
            .unwrap();
        let store = runtime.db().store();
        let mut total = 0;
        let mut longest = std::time::Duration::ZERO;
        let mut insert = |rows: usize| {
            let values = (total..total + rows)
                .map(|id| format!("({id}, 1)"))
                .collect::<Vec<_>>()
                .join(",");
            store.reset_delta_sample_clock_for_test();
            let started = std::time::Instant::now();
            runtime
                .execute_query(&format!("INSERT INTO grown (id, n) VALUES {values}"))
                .unwrap();
            longest = longest.max(started.elapsed());
            total += rows;
            total
        };
        insert(first);
        runtime.checkpoint().unwrap();
        let copies = store.paced_primary_telemetry().cut_accepted;
        const LOG: u64 = 4 * 1024 * 1024;
        set_reader_deferral_wal_bytes_max_for_test(LOG);

        let past = (MAINTENANCE_PACED_FROM_ROWS as usize).max(first + CHECKPOINT_MUTATIONS_MAX);
        let mut log = 0;
        let mut saved_at = None;
        let mut large_since = None;
        while saved_at.is_none() {
            let rows = insert(if log < LOG { 500 } else { 10 });
            let now = store.wal_bytes();
            if now < log / 2 {
                saved_at = Some(rows);
            }
            log = log.max(now);
            if rows > past && log >= LOG {
                let since = *large_since.get_or_insert_with(std::time::Instant::now);
                assert!(
                    since.elapsed() < std::time::Duration::from_secs(60),
                    "no checkpoint in 60 seconds: {rows} rows, {log} bytes of log"
                );
                std::thread::sleep(std::time::Duration::from_millis(20));
            }
        }
        set_reader_deferral_wal_bytes_max_for_test(0);
        eprintln!("saved at {saved_at:?} rows, {log} bytes of log, longest statement {longest:?}");
        assert!(log >= LOG, "copied with {log} bytes of log");
        let paced = store.paced_primary_telemetry();
        assert!(
            paced.cut_accepted > copies,
            "not beside the writers: {paced:?}"
        );
        let result = runtime
            .execute_query("SELECT COUNT(*) AS n FROM grown")
            .unwrap();
        assert_eq!(
            result.result.records[0].get("n").unwrap().display_string(),
            saved_at.unwrap().to_string()
        );
    }

    /// A load passes the rows a delta takes long before a checkpoint is due
    /// by time or memory, and that checkpoint then copied the whole table with
    /// every writer waiting.
    #[test]
    fn a_load_into_a_large_table_checkpoints_by_volume_and_never_copies_it() {
        use crate::storage::unified::segment::CHECKPOINT_ROWS_PLANNED;
        use crate::storage::unified::store::{
            take_republished_collections, DELTA_CHECKPOINT_ROWS, MAINTENANCE_PACED_FROM_ROWS,
        };
        let directory = tempfile::tempdir().unwrap();
        let mut runtime = RedDBRuntime::with_options(
            RedDBOptions::persistent(directory.path().join("loaded.rdb"))
                .with_memory_budget(64 * 1024 * 1024)
                .with_bounded_disk_residency(true),
        )
        .unwrap();
        drop(runtime.background_tasks.take());
        runtime.db().store().save_by_deltas_only_for_test();
        runtime
            .execute_query("CREATE TABLE loaded (id INTEGER PRIMARY KEY, payload TEXT)")
            .unwrap();
        let load = |from: usize, to: usize| {
            // Statements smaller than the trigger's margin, as a client sends them.
            for start in (from..to).step_by(DELTA_CHECKPOINT_ROWS / 8) {
                let values = (start..(start + DELTA_CHECKPOINT_ROWS / 8).min(to))
                    .map(|id| format!("({id}, 'payload-{id}')"))
                    .collect::<Vec<_>>()
                    .join(",");
                runtime
                    .execute_query(&format!("INSERT INTO loaded (id, payload) VALUES {values}"))
                    .unwrap();
            }
        };
        let large = MAINTENANCE_PACED_FROM_ROWS as usize + 1_000;
        load(0, large);
        runtime.checkpoint().unwrap();
        take_republished_collections();

        // Three deltas' worth of new rows.
        let total = large + 3 * CHECKPOINT_ROWS_PLANNED;
        load(large, total);
        runtime.checkpoint().unwrap();
        let copied: Vec<_> = take_republished_collections()
            .into_iter()
            .filter(|collection| collection.starts_with("loaded:"))
            .collect();
        assert!(copied.is_empty(), "the load copied the table: {copied:?}");
        let result = runtime
            .execute_query("SELECT COUNT(*) AS n FROM loaded")
            .unwrap();
        assert_eq!(
            result.result.records[0].get("n").unwrap().display_string(),
            total.to_string()
        );
    }

    /// Two statements of 9,000 rows are more than a checkpoint is planned for.
    /// The list of changed rows then had a hole, and every checkpoint of a load
    /// copied the whole table with all its indexes.
    #[test]
    fn statements_larger_than_the_plan_do_not_copy_the_table() {
        use crate::storage::unified::segment::CHECKPOINT_ROWS_PLANNED;
        use crate::storage::unified::store::{
            take_republished_collections, MAINTENANCE_PACED_FROM_ROWS,
        };
        let directory = tempfile::tempdir().unwrap();
        let mut runtime = RedDBRuntime::with_options(
            RedDBOptions::persistent(directory.path().join("wide.rdb"))
                .with_memory_budget(256 * 1024 * 1024)
                .with_bounded_disk_residency(true),
        )
        .unwrap();
        drop(runtime.background_tasks.take());
        runtime
            .execute_query("CREATE TABLE wide (id INTEGER PRIMARY KEY, payload TEXT)")
            .unwrap();
        let insert = |from: usize, rows: usize| {
            let values = (from..from + rows)
                .map(|id| format!("({id}, 'payload-{id}')"))
                .collect::<Vec<_>>()
                .join(",");
            runtime
                .execute_query(&format!("INSERT INTO wide (id, payload) VALUES {values}"))
                .unwrap();
            from + rows
        };
        let mut total = 0;
        while total <= MAINTENANCE_PACED_FROM_ROWS as usize {
            total = insert(total, 4_000);
        }
        runtime.checkpoint().unwrap();
        for statements in [&[9_000, 9_000][..], &[CHECKPOINT_ROWS_PLANNED + 4_000]] {
            take_republished_collections();
            for &rows in statements {
                total = insert(total, rows);
            }
            runtime.checkpoint().unwrap();
            let copied: Vec<_> = take_republished_collections()
                .into_iter()
                .filter(|collection| collection.starts_with("wide:"))
                .collect();
            assert!(copied.is_empty(), "{statements:?} rows copied {copied:?}");
        }
        let result = runtime
            .execute_query("SELECT COUNT(*) AS n FROM wide")
            .unwrap();
        assert_eq!(
            result.result.records[0].get("n").unwrap().display_string(),
            total.to_string()
        );
    }

    /// After a statement larger than the list of changed rows nobody knew how
    /// many rows had changed, and no later statement asked for a checkpoint:
    /// the log grew without end and the next start replayed all of it.
    #[test]
    fn a_statement_larger_than_the_list_does_not_stop_checkpoints() {
        use crate::storage::unified::segment::CHECKPOINT_MUTATIONS_MAX;
        use crate::storage::unified::store::MAINTENANCE_PACED_FROM_ROWS;
        let directory = tempfile::tempdir().unwrap();
        let runtime = RedDBRuntime::with_options(
            RedDBOptions::persistent(directory.path().join("huge.rdb"))
                .with_memory_budget(1024 * 1024 * 1024)
                .with_bounded_disk_residency(true),
        )
        .unwrap();
        runtime
            .execute_query("CREATE TABLE huge (id INTEGER PRIMARY KEY, n INTEGER)")
            .unwrap();
        let store = runtime.db().store();
        let mut total = 0;
        let mut insert = |rows: usize| {
            let values = (total..total + rows)
                .map(|id| format!("({id}, 1)"))
                .collect::<Vec<_>>()
                .join(",");
            store.reset_delta_sample_clock_for_test();
            runtime
                .execute_query(&format!("INSERT INTO huge (id, n) VALUES {values}"))
                .unwrap();
            total += rows;
        };
        insert(MAINTENANCE_PACED_FROM_ROWS as usize + 1_000);
        runtime.checkpoint().unwrap();
        insert(CHECKPOINT_MUTATIONS_MAX + 1_000);
        let uncut = store.wal_bytes();
        // The first small statement asks the worker for the checkpoint that
        // is due: a copy taken by the statement would hold every writer.
        insert(10);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(120);
        while store.wal_bytes() >= uncut / 10 {
            assert!(
                std::time::Instant::now() < deadline,
                "the log had {uncut} bytes and has {}",
                store.wal_bytes()
            );
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
        // From here on the list is complete again.
        let before = store.mutations_since_checkpoint("huge");
        assert!(before <= 10, "{before} rows");
        insert(10);
        assert_eq!(store.mutations_since_checkpoint("huge"), before + 10);
        let result = runtime
            .execute_query("SELECT COUNT(*) AS n FROM huge")
            .unwrap();
        assert_eq!(
            result.result.records[0].get("n").unwrap().display_string(),
            total.to_string()
        );
    }

    /// Only tables above `MAINTENANCE_PACED_FROM_ROWS` rows asked for a
    /// checkpoint by volume. With small tables only, nothing ever cut the log.
    #[test]
    fn small_tables_alone_do_not_let_the_log_grow_without_end() {
        use crate::storage::unified::store::set_reader_deferral_wal_bytes_max_for_test;
        const LOG_MAX: u64 = 256 * 1024;
        let directory = tempfile::tempdir().unwrap();
        let options = RedDBOptions::persistent(directory.path().join("small.rdb"))
            .with_memory_budget(1024 * 1024 * 1024)
            .with_bounded_disk_residency(true);
        let mut runtime = RedDBRuntime::with_options(options.clone()).unwrap();
        drop(runtime.background_tasks.take());
        let store = runtime.db().store();
        let run = |sql: &str| {
            store.reset_delta_sample_clock_for_test();
            runtime.execute_query(sql).unwrap()
        };
        run("CREATE TABLE small_rows (id INTEGER PRIMARY KEY, n INTEGER)");
        run("CREATE TABLE small_sums (id INTEGER PRIMARY KEY, n INTEGER)");
        run("INSERT INTO small_sums (id, n) VALUES (1, 0)");
        let mut rows = 0;
        let mut write = || {
            let values = (rows..rows + 50)
                .map(|id| format!("({id}, 1)"))
                .collect::<Vec<_>>()
                .join(",");
            run(&format!("INSERT INTO small_rows (id, n) VALUES {values}"));
            run("UPDATE small_sums SET n = n + 50 WHERE id = 1");
            rows += 50;
        };

        // A checkpoint that leaves the log uncut is not asked for again at
        // every statement.
        while store.wal_bytes() < LOG_MAX * 3 / 4 {
            write();
        }
        assert_eq!(store.volume_delta_telemetry().trigger_log_limit, 0);
        set_reader_deferral_wal_bytes_max_for_test(LOG_MAX);
        store.reset_delta_sample_clock_for_test();
        assert!(store.collection_outgrowing_its_delta().is_some());
        store.reset_delta_sample_clock_for_test();
        assert!(store.collection_outgrowing_its_delta().is_none());

        let mut longest = 0;
        for _ in 0..200 {
            write();
            longest = longest.max(store.wal_bytes());
        }
        set_reader_deferral_wal_bytes_max_for_test(0);
        let asked = store.volume_delta_telemetry().trigger_log_limit;
        assert!(asked >= 3, "{asked} checkpoints for the log");
        assert!(longest < LOG_MAX * 3 / 2, "the log grew to {longest} bytes");
        assert!(store.wal_bytes() < LOG_MAX);

        let answers = |runtime: &RedDBRuntime| {
            for sql in [
                "SELECT COUNT(*) AS n FROM small_rows",
                "SELECT n FROM small_sums WHERE id = 1",
            ] {
                let result = runtime.execute_query(sql).unwrap();
                assert_eq!(
                    result.result.records[0].get("n").unwrap().display_string(),
                    rows.to_string(),
                    "{sql}"
                );
            }
        };
        answers(&runtime);
        drop(store);
        drop(runtime);
        answers(&RedDBRuntime::with_options(options).unwrap());
    }

    /// Only table rows had a proof in the log, so every checkpoint copied a
    /// collection of vectors, nodes or edges again, whatever its size (B-772).
    /// Points still are: only a whole copy packs them into blocks.
    #[test]
    fn a_checkpoint_writes_only_the_changed_vectors_nodes_and_edges() {
        use crate::storage::unified::store::take_republished_collections;
        // More than the rows below which a checkpoint always copies.
        const BATCH: usize = 700;
        const FIRST: usize = 3 * BATCH;
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("kinds.rdb");
        let open = || {
            let mut runtime = RedDBRuntime::with_options(
                RedDBOptions::persistent(&path)
                    .with_memory_budget(64 * 1024 * 1024)
                    .with_bounded_disk_residency(true),
            )
            .unwrap();
            drop(runtime.background_tasks.take());
            runtime
        };
        let mut runtime = open();
        let run = |runtime: &RedDBRuntime, sql: &str| {
            runtime
                .execute_query(sql)
                .unwrap_or_else(|error| panic!("{}: {error}", &sql[..sql.len().min(120)]))
        };
        for sql in [
            "CREATE VECTOR points DIM 4 METRIC cosine",
            "CREATE COLLECTION quick KIND vector.turbo DIM 4",
            "CREATE GRAPH people",
            "CREATE GRAPH roads",
            "CREATE TIMESERIES samples",
        ] {
            run(&runtime, sql);
        }
        // Reuse the same endpoints across checkpoints and restarts without
        // depending on the in-memory graph label index.
        let town = |name: &str| {
            let inserted = run(
                &runtime,
                &format!(
                    "INSERT INTO roads NODE (label, name) VALUES ('town-{name}', '{name}') RETURNING rid"
                ),
            );
            inserted.result.records[0]
                .get("rid")
                .unwrap()
                .display_string()
        };
        let (from_rid, to_rid) = (town("a"), town("b"));
        assert_ne!(from_rid, to_rid);
        let vector = |id: usize| format!("([{},{},1,0.5],'v-{id}')", id % 97 + 1, id % 89 + 1);
        let load = |runtime: &RedDBRuntime, from: usize, to: usize| {
            let values =
                |one: &dyn Fn(usize) -> String| (from..to).map(one).collect::<Vec<_>>().join(",");
            for name in ["points", "quick"] {
                let values = values(&vector);
                let sql = format!("INSERT INTO {name} VECTOR (dense, content) VALUES {values}");
                run(runtime, &sql);
            }
            let nodes = values(&|id| format!("('n-{id}', {id})"));
            run(
                runtime,
                &format!("INSERT INTO people NODE (label, n) VALUES {nodes}"),
            );
            let edges = values(&|id| format!("('e-{id}', {from_rid}, {to_rid}, 1.0)"));
            run(
                runtime,
                &format!("INSERT INTO roads EDGE (label, from_rid, to_rid, weight) VALUES {edges}"),
            );
            let points = values(&|id| format!("('idle', {id}, {})", 1_000 + id));
            run(
                runtime,
                &format!("INSERT INTO samples (metric, value, timestamp) VALUES {points}"),
            );
        };
        let count = |runtime: &RedDBRuntime, sql: &str| {
            run(runtime, sql).result.records[0]
                .get("n")
                .unwrap()
                .display_string()
        };
        let copied = || -> Vec<String> {
            take_republished_collections()
                .into_iter()
                .filter(|entry| {
                    ["points:", "quick:", "people:", "roads:", "samples:"]
                        .iter()
                        .any(|name| entry.starts_with(name))
                })
                .map(|entry| entry.split(':').next().unwrap().to_string())
                .collect()
        };
        let check = |runtime: &RedDBRuntime, total: usize, when: &str| {
            // One vector, one node and one edge of the first load are deleted.
            for (name, extra) in [("points", 0), ("quick", 0), ("people", 0), ("roads", 2)] {
                assert_eq!(
                    count(runtime, &format!("SELECT COUNT(*) AS n FROM {name}")),
                    (total - 1 + extra).to_string(),
                    "{name} {when}"
                );
            }
            assert_eq!(
                count(runtime, "SELECT COUNT(*) AS n FROM samples"),
                total.to_string(),
                "samples {when}"
            );
            assert_eq!(
                count(
                    runtime,
                    "SELECT COUNT(*) AS n FROM samples WHERE value >= 100 AND value < 200"
                ),
                "100",
                "values of samples {when}"
            );
            assert_eq!(
                count(runtime, "SELECT COUNT(*) AS n FROM people WHERE n = 777777"),
                "1",
                "the changed node {when}"
            );
            for name in ["points", "quick"] {
                let missing = (0..total)
                    .filter(|id| {
                        *id != 5
                            && (*id < 20 || *id + 20 > total)
                            && count(
                                runtime,
                                &format!(
                                    "SELECT COUNT(*) AS n FROM {name} WHERE content = 'v-{id}'"
                                ),
                            ) != "1"
                    })
                    .collect::<Vec<_>>();
                assert!(missing.is_empty(), "{name} {when}: {missing:?}");
            }
        };
        // A statement holds a limited number of words.
        let load = |runtime: &RedDBRuntime, from: usize, to: usize| {
            for start in (from..to).step_by(BATCH / 7) {
                load(runtime, start, start + BATCH / 7);
            }
        };
        load(&runtime, 0, FIRST);
        runtime.checkpoint().unwrap();
        copied();

        let mut total = FIRST;
        for round in 0..3 {
            load(&runtime, total, total + BATCH);
            total += BATCH;
            if round == 0 {
                run(&runtime, "DELETE FROM points WHERE content = 'v-5'");
                run(&runtime, "DELETE FROM quick WHERE content = 'v-5'");
                run(&runtime, "DELETE FROM people WHERE label = 'n-5'");
                run(&runtime, "DELETE FROM roads WHERE label = 'e-5'");
                run(
                    &runtime,
                    "UPDATE people NODES SET n = 777777 WHERE label = 'n-6'",
                );
            }
            runtime.checkpoint().unwrap();
            let copied = copied();
            assert_eq!(copied, ["samples"], "round {round}");
            check(&runtime, total, "before a restart");
        }
        drop(runtime);
        runtime = open();
        check(&runtime, total, "after a restart");
        // A rollback leaves nothing behind in the next checkpoint.
        run(&runtime, "BEGIN");
        run(
            &runtime,
            "INSERT INTO points VECTOR (dense, content) VALUES ([1,0,0,0], 'undone')",
        );
        run(&runtime, "ROLLBACK");
        load(&runtime, total, total + BATCH);
        total += BATCH;
        copied();
        runtime.checkpoint().unwrap();
        let copied = copied();
        assert_eq!(copied, ["samples"], "after a restart");
        drop(runtime);
        check(&open(), total, "after the second restart");
    }

    /// A checkpoint is due by volume at half a delta so that a statement of a
    /// few thousand rows still fits behind it. On a small page cache the WAL
    /// references such a delta is proven from did not: they were kept within
    /// a byte budget of about 4,300 rows, the collection's were dropped past
    /// it, and the next checkpoint copied the whole table.
    /// ALTER TABLE ADD COLUMN moves the identity of every index of the
    /// table, and after a restart the published trees still carry the old
    /// one. Every row keeps its key under the new identity: the next
    /// checkpoint applies its delta to those trees and publishes them under
    /// it, instead of copying the table inside the writers' wait.
    #[test]
    fn a_checkpoint_after_add_column_and_a_restart_leaves_a_delta() {
        use crate::storage::unified::store::{
            take_republished_collections, MAINTENANCE_PACED_FROM_ROWS,
        };
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("altered.rdb");
        let open = || {
            let mut runtime = RedDBRuntime::with_options(
                RedDBOptions::persistent(&path)
                    .with_memory_budget(64 * 1024 * 1024)
                    .with_bounded_disk_residency(true),
            )
            .unwrap();
            drop(runtime.background_tasks.take());
            runtime
        };
        let count = |runtime: &RedDBRuntime, filter: &str| {
            runtime
                .execute_query(&format!("SELECT COUNT(*) AS n FROM altered WHERE {filter}"))
                .unwrap()
                .result
                .records[0]
                .get("n")
                .unwrap()
                .display_string()
        };
        let rows = MAINTENANCE_PACED_FROM_ROWS as usize + 1_000;
        {
            let runtime = open();
            runtime
                .execute_query(
                    "CREATE TABLE altered (id INTEGER PRIMARY KEY, org TEXT, payload TEXT)",
                )
                .unwrap();
            runtime
                .execute_query("CREATE INDEX altered_org ON altered (org) USING BTREE")
                .unwrap();
            for start in (0..rows).step_by(500) {
                let values = (start..(start + 500).min(rows))
                    .map(|id| format!("({id}, 'org-{}', 'payload-{id}')", id % 50))
                    .collect::<Vec<_>>()
                    .join(",");
                runtime
                    .execute_query(&format!(
                        "INSERT INTO altered (id, org, payload) VALUES {values}"
                    ))
                    .unwrap();
            }
            runtime.checkpoint().unwrap();
            runtime
                .execute_query("ALTER TABLE altered ADD COLUMN extra TEXT")
                .unwrap();
            runtime
                .execute_query("UPDATE altered SET payload = 'before' WHERE id < 10")
                .unwrap();
            runtime.checkpoint().unwrap();
        }
        let runtime = open();
        take_republished_collections();
        runtime
            .execute_query(
                "UPDATE altered SET payload = 'after', extra = 'x', org = 'moved' WHERE id < 20",
            )
            .unwrap();
        runtime.checkpoint().unwrap();
        let copied: Vec<_> = take_republished_collections()
            .into_iter()
            .filter(|collection| collection.starts_with("altered:"))
            .collect();
        assert!(
            copied.is_empty(),
            "the checkpoint copied the table: {copied:?}"
        );
        assert_eq!(count(&runtime, "org = 'moved'"), "20");
        assert_eq!(
            count(&runtime, "org = 'org-7'"),
            ((0..rows).filter(|id| id % 50 == 7 && *id >= 20).count()).to_string()
        );
        // The trees are published under the current identity: another
        // checkpoint and another restart keep them, still as deltas.
        runtime
            .execute_query("UPDATE altered SET org = 'again' WHERE id < 5")
            .unwrap();
        runtime.checkpoint().unwrap();
        drop(runtime);
        let runtime = open();
        take_republished_collections();
        runtime
            .execute_query("UPDATE altered SET payload = 'later' WHERE id < 3")
            .unwrap();
        runtime.checkpoint().unwrap();
        let copied: Vec<_> = take_republished_collections()
            .into_iter()
            .filter(|collection| collection.starts_with("altered:"))
            .collect();
        assert!(copied.is_empty(), "after another restart: {copied:?}");
        assert_eq!(count(&runtime, "org = 'again'"), "5");
        assert_eq!(count(&runtime, "org = 'moved'"), "15");
    }

    #[test]
    fn a_statement_of_a_few_thousand_rows_still_leaves_a_delta() {
        use crate::storage::unified::segment::CHECKPOINT_ROWS_PLANNED;
        use crate::storage::unified::store::{
            take_republished_collections, MAINTENANCE_PACED_FROM_ROWS,
        };
        let directory = tempfile::tempdir().unwrap();
        let mut runtime = RedDBRuntime::with_options(
            RedDBOptions::persistent(directory.path().join("trailing.rdb"))
                .with_memory_budget(64 * 1024 * 1024)
                .with_bounded_disk_residency(true),
        )
        .unwrap();
        drop(runtime.background_tasks.take());
        runtime
            .execute_query("CREATE TABLE trailing (id INTEGER PRIMARY KEY, payload TEXT)")
            .unwrap();
        let insert = |from: usize, to: usize| {
            let values = (from..to)
                .map(|id| format!("({id}, 'payload-{id}')"))
                .collect::<Vec<_>>()
                .join(",");
            runtime
                .execute_query(&format!(
                    "INSERT INTO trailing (id, payload) VALUES {values}"
                ))
                .unwrap();
        };
        let large = MAINTENANCE_PACED_FROM_ROWS as usize + 1_000;
        for start in (0..large).step_by(500) {
            insert(start, (start + 500).min(large));
        }
        runtime.checkpoint().unwrap();
        take_republished_collections();

        // One statement, so no checkpoint by volume comes before its rows.
        // An update journals the version it replaces and the one it writes.
        let statement = CHECKPOINT_ROWS_PLANNED * 3 / 8;
        runtime
            .execute_query(&format!(
                "UPDATE trailing SET payload = 'changed' WHERE id < {statement}"
            ))
            .unwrap();
        runtime.checkpoint().unwrap();
        let copied: Vec<_> = take_republished_collections()
            .into_iter()
            .filter(|collection| collection.starts_with("trailing:"))
            .collect();
        assert!(
            copied.is_empty(),
            "the statement copied the table: {copied:?}"
        );
        let result = runtime
            .execute_query("SELECT COUNT(*) AS n FROM trailing WHERE payload = 'changed'")
            .unwrap();
        assert_eq!(
            result.result.records[0].get("n").unwrap().display_string(),
            statement.to_string()
        );
    }

    /// A copy is staged in durable batches so that other statements commit
    /// between them. A checkpoint taken by a caller that holds the publication
    /// lock, as one taken at the start of a statement does, leaves them no
    /// gap: it copies the collection itself, which is the same wait and many
    /// times shorter.
    #[test]
    fn a_checkpoint_under_the_publication_lock_does_not_stage_a_copy() {
        use crate::storage::unified::segment::CHECKPOINT_ROWS_PLANNED;
        use crate::storage::unified::store::{
            take_republished_collections, MAINTENANCE_PACED_FROM_ROWS,
        };
        let directory = tempfile::tempdir().unwrap();
        let mut runtime = RedDBRuntime::with_options(
            RedDBOptions::persistent(directory.path().join("held.rdb"))
                .with_memory_budget(256 * 1024 * 1024)
                .with_bounded_disk_residency(true),
        )
        .unwrap();
        drop(runtime.background_tasks.take());
        runtime
            .execute_query("CREATE TABLE held (id INTEGER PRIMARY KEY, payload TEXT)")
            .unwrap();
        let large = MAINTENANCE_PACED_FROM_ROWS as usize + 1_000;
        for start in (0..large).step_by(500) {
            let values = (start..(start + 500).min(large))
                .map(|id| format!("({id}, 'payload-{id}')"))
                .collect::<Vec<_>>()
                .join(",");
            runtime
                .execute_query(&format!("INSERT INTO held (id, payload) VALUES {values}"))
                .unwrap();
        }
        runtime.checkpoint().unwrap();
        // More changes than the journal holds: a copy either way.
        let rows = CHECKPOINT_ROWS_PLANNED / 2 + 256;
        let outgrow = |payload: &str| {
            take_republished_collections();
            runtime
                .execute_query(&format!(
                    "UPDATE held SET payload = '{payload}' WHERE id < {rows}"
                ))
                .unwrap();
            let store = runtime.inner.db.snapshot().store();
            let manager = store.get_collection("held").unwrap();
            manager.forget_checkpoint_mutations();
        };
        let copies = || -> Vec<String> {
            take_republished_collections()
                .into_iter()
                .filter(|collection| collection.starts_with("held:"))
                .collect()
        };

        outgrow("first");
        runtime.checkpoint().unwrap();
        assert_eq!(copies(), ["held: copied in staged batches"]);

        outgrow("second");
        {
            let store = runtime.inner.db.snapshot().store();
            let _publication = store.vault_publication_lock.lock();
            runtime.checkpoint_local().unwrap();
        }
        assert_eq!(
            copies(),
            ["held: the mutation journal no longer reaches the previous checkpoint"]
        );
        let result = runtime
            .execute_query("SELECT COUNT(*) AS n FROM held WHERE payload = 'second'")
            .unwrap();
        assert_eq!(
            result.result.records[0].get("n").unwrap().display_string(),
            rows.to_string()
        );
    }

    /// A table no checkpoint has seen is written whole by its first one, with
    /// every writer waiting, however much was loaded into it meanwhile.
    #[test]
    fn a_new_table_is_first_published_by_volume_once_it_is_large() {
        use crate::storage::unified::store::{
            take_republished_collections, MAINTENANCE_PACED_FROM_ROWS,
        };
        let directory = tempfile::tempdir().unwrap();
        let mut runtime = RedDBRuntime::with_options(
            RedDBOptions::persistent(directory.path().join("fresh.rdb"))
                .with_memory_budget(256 * 1024 * 1024)
                .with_bounded_disk_residency(true),
        )
        .unwrap();
        drop(runtime.background_tasks.take());
        runtime
            .execute_query("CREATE TABLE fresh (id INTEGER PRIMARY KEY, payload TEXT)")
            .unwrap();
        let load = |from: usize, to: usize| {
            for start in (from..to).step_by(500) {
                let values = (start..(start + 500).min(to))
                    .map(|id| format!("({id}, 'payload-{id}')"))
                    .collect::<Vec<_>>()
                    .join(",");
                runtime
                    .execute_query(&format!("INSERT INTO fresh (id, payload) VALUES {values}"))
                    .unwrap();
            }
        };
        let on_disk = || {
            runtime
                .db()
                .store()
                .get_collection("fresh")
                .unwrap()
                .backing_root_page()
                .unwrap_or(0)
                != 0
        };
        let large = MAINTENANCE_PACED_FROM_ROWS as usize;
        load(0, large - 1_000);
        assert!(!on_disk(), "a small table waits for the schedule");
        load(large - 1_000, large + 2_000);
        assert!(
            on_disk(),
            "no checkpoint published the table once it was large"
        );

        // From here on it is a table with a base: the rest of the load goes
        // out in deltas.
        runtime.db().store().save_by_deltas_only_for_test();
        take_republished_collections();
        load(large + 2_000, 2 * large);
        runtime.checkpoint().unwrap();
        let copied: Vec<_> = take_republished_collections()
            .into_iter()
            .filter(|collection| collection.starts_with("fresh:"))
            .collect();
        assert!(copied.is_empty(), "the load copied the table: {copied:?}");
        let result = runtime
            .execute_query("SELECT COUNT(*) AS n FROM fresh")
            .unwrap();
        assert_eq!(
            result.result.records[0].get("n").unwrap().display_string(),
            (2 * large).to_string()
        );
    }

    /// A checkpoint is due by volume before a statement, not between the
    /// chunks of one: an UPDATE of 24,000 rows took 24 s instead of 10.6,
    /// with every other writer waiting through six checkpoints inside it.
    #[test]
    fn a_statement_does_not_checkpoint_by_volume_between_its_own_chunks() {
        use crate::storage::unified::store::MAINTENANCE_PACED_FROM_ROWS;
        let directory = tempfile::tempdir().unwrap();
        let mut runtime = RedDBRuntime::with_options(
            RedDBOptions::persistent(directory.path().join("swept.rdb"))
                .with_memory_budget(256 * 1024 * 1024)
                .with_bounded_disk_residency(true),
        )
        .unwrap();
        drop(runtime.background_tasks.take());
        runtime
            .execute_query("CREATE TABLE swept (id INTEGER PRIMARY KEY, grp INTEGER)")
            .unwrap();
        let rows = MAINTENANCE_PACED_FROM_ROWS as usize + 2_000;
        for start in (0..rows).step_by(500) {
            let values = (start..(start + 500).min(rows))
                .map(|id| format!("({id}, 0)"))
                .collect::<Vec<_>>()
                .join(",");
            runtime
                .execute_query(&format!("INSERT INTO swept (id, grp) VALUES {values}"))
                .unwrap();
        }
        runtime.checkpoint().unwrap();
        let checkpoints = || {
            runtime
                .inner
                .checkpoint_projection_stats
                .snapshot(0)
                .checkpoints_completed
        };
        let before = checkpoints();
        let changed = runtime
            .execute_query("UPDATE swept SET grp = 1 WHERE id < 12000")
            .unwrap()
            .affected_rows;
        assert_eq!(changed, 12_000);
        assert_eq!(
            checkpoints() - before,
            0,
            "the statement took checkpoints between its own chunks"
        );
        let result = runtime
            .execute_query("SELECT COUNT(*) AS n FROM swept WHERE grp = 1")
            .unwrap();
        assert_eq!(
            result.result.records[0].get("n").unwrap().display_string(),
            "12000"
        );
    }

    /// A checkpoint by volume is one the store can take at a later statement.
    /// Taken while a scan held the table it could not write a delta, and
    /// copied the table with every writer waiting.
    #[test]
    fn a_checkpoint_by_volume_is_not_taken_while_a_reader_holds_the_table() {
        use crate::storage::unified::store::{
            take_republished_collections, DELTA_CHECKPOINT_ROWS, MAINTENANCE_PACED_FROM_ROWS,
        };
        let directory = tempfile::tempdir().unwrap();
        let mut runtime = RedDBRuntime::with_options(
            RedDBOptions::persistent(directory.path().join("scanned.rdb"))
                .with_memory_budget(256 * 1024 * 1024)
                .with_bounded_disk_residency(true),
        )
        .unwrap();
        drop(runtime.background_tasks.take());
        runtime.db().store().save_by_deltas_only_for_test();
        runtime
            .execute_query("CREATE TABLE scanned (id INTEGER PRIMARY KEY, payload TEXT)")
            .unwrap();
        let load = |from: usize, to: usize| {
            for start in (from..to).step_by(500) {
                let values = (start..(start + 500).min(to))
                    .map(|id| format!("({id}, 'payload-{id}')"))
                    .collect::<Vec<_>>()
                    .join(",");
                runtime
                    .execute_query(&format!(
                        "INSERT INTO scanned (id, payload) VALUES {values}"
                    ))
                    .unwrap();
            }
        };
        let large = MAINTENANCE_PACED_FROM_ROWS as usize + 1_000;
        load(0, large);
        runtime.checkpoint().unwrap();
        take_republished_collections();
        let checkpoints = || {
            runtime
                .inner
                .checkpoint_projection_stats
                .snapshot(0)
                .checkpoints_completed
        };
        let copies = || -> Vec<String> {
            take_republished_collections()
                .into_iter()
                .filter(|collection| collection.starts_with("scanned:"))
                .collect()
        };

        // What a scan holds for as long as it runs.
        let reader = runtime
            .inner
            .db
            .snapshot()
            .store()
            .get_collection("scanned")
            .unwrap()
            .checkpoint_backing_view(usize::MAX)
            .expect("the table has rows on disk");
        let before = checkpoints();
        let more = large + DELTA_CHECKPOINT_ROWS + 1_000;
        load(large, more);
        assert_eq!(
            checkpoints() - before,
            0,
            "a checkpoint was taken under the scan"
        );
        assert_eq!(copies(), Vec::<String>::new());

        drop(reader);
        // Volume is looked at every few milliseconds, and this is one statement.
        runtime
            .inner
            .db
            .snapshot()
            .store()
            .reset_delta_sample_clock_for_test();
        load(more, more + 500);
        assert!(
            checkpoints() - before >= 1,
            "no checkpoint once the scan ended"
        );
        assert_eq!(copies(), Vec::<String>::new());
        let result = runtime
            .execute_query("SELECT COUNT(*) AS n FROM scanned")
            .unwrap();
        assert_eq!(
            result.result.records[0].get("n").unwrap().display_string(),
            (more + 500).to_string()
        );
    }

    /// On a table too large to copy in a delta's time the same statement takes
    /// no checkpoint between its chunks either: until it ends, no log record
    /// covers its rows. The journal still reaches back after this many changes,
    /// so the next checkpoint writes them and doesn't copy the table.
    #[test]
    fn a_statement_on_a_table_too_large_to_copy_leaves_its_rows_to_one_checkpoint() {
        use crate::storage::unified::store::{
            take_republished_collections, MAINTENANCE_PACED_FROM_ROWS,
        };
        let directory = tempfile::tempdir().unwrap();
        let mut runtime = RedDBRuntime::with_options(
            RedDBOptions::persistent(directory.path().join("wide.rdb"))
                .with_memory_budget(256 * 1024 * 1024)
                .with_bounded_disk_residency(true),
        )
        .unwrap();
        drop(runtime.background_tasks.take());
        runtime.db().store().save_by_deltas_only_for_test();
        runtime
            .execute_query("CREATE TABLE wide (id INTEGER PRIMARY KEY, grp INTEGER)")
            .unwrap();
        let rows = 2 * MAINTENANCE_PACED_FROM_ROWS as usize + 500;
        for start in (0..rows).step_by(500) {
            let values = (start..(start + 500).min(rows))
                .map(|id| format!("({id}, 0)"))
                .collect::<Vec<_>>()
                .join(",");
            runtime
                .execute_query(&format!("INSERT INTO wide (id, grp) VALUES {values}"))
                .unwrap();
        }
        runtime.checkpoint().unwrap();
        take_republished_collections();
        let checkpoints = || {
            runtime
                .inner
                .checkpoint_projection_stats
                .snapshot(0)
                .checkpoints_completed
        };
        let before = checkpoints();
        // More rows than one delta takes: an update journals two versions a row.
        runtime
            .db()
            .store()
            .limit_delta_rows_for_test("wide", 8_192);
        let changed = runtime
            .execute_query("UPDATE wide SET grp = 1 WHERE id < 7000")
            .unwrap()
            .affected_rows;
        assert_eq!(changed, 7_000);
        assert_eq!(
            checkpoints() - before,
            0,
            "a checkpoint ran between the chunks of one statement"
        );
        runtime.checkpoint().unwrap();
        let copied: Vec<_> = take_republished_collections()
            .into_iter()
            .filter(|collection| collection.starts_with("wide:"))
            .collect();
        assert!(
            copied.is_empty(),
            "the statement copied the table: {copied:?}"
        );
        let result = runtime
            .execute_query("SELECT COUNT(*) AS n FROM wide WHERE grp = 1")
            .unwrap();
        assert_eq!(
            result.result.records[0].get("n").unwrap().display_string(),
            "7000"
        );
    }

    /// The same statement holds the locks of its table, and one delta has room
    /// for all of its rows: it leaves the checkpoint to the worker.
    #[test]
    fn a_statement_whose_rows_fit_a_delta_takes_no_checkpoint_itself() {
        use crate::storage::unified::store::{
            take_republished_collections, MAINTENANCE_PACED_FROM_ROWS,
        };
        let directory = tempfile::tempdir().unwrap();
        let mut runtime = RedDBRuntime::with_options(
            RedDBOptions::persistent(directory.path().join("fits.rdb"))
                .with_memory_budget(256 * 1024 * 1024)
                .with_bounded_disk_residency(true),
        )
        .unwrap();
        drop(runtime.background_tasks.take());
        runtime
            .execute_query("CREATE TABLE wide (id INTEGER PRIMARY KEY, grp INTEGER)")
            .unwrap();
        let rows = 2 * MAINTENANCE_PACED_FROM_ROWS as usize + 500;
        for start in (0..rows).step_by(500) {
            let values = (start..(start + 500).min(rows))
                .map(|id| format!("({id}, 0)"))
                .collect::<Vec<_>>()
                .join(",");
            runtime
                .execute_query(&format!("INSERT INTO wide (id, grp) VALUES {values}"))
                .unwrap();
        }
        runtime.checkpoint().unwrap();
        take_republished_collections();
        let checkpoints = || {
            runtime
                .inner
                .checkpoint_projection_stats
                .snapshot(0)
                .checkpoints_completed
        };
        let before = checkpoints();
        // Enough for a checkpoint to be due before the last chunk.
        runtime.db().store().plan_near_checkpoints_for_test();
        let changed = runtime
            .execute_query("UPDATE wide SET grp = 1 WHERE id < 7000")
            .unwrap()
            .affected_rows;
        assert_eq!(changed, 7_000);
        assert_eq!(
            checkpoints() - before,
            0,
            "the statement took a checkpoint with its locks held"
        );
        assert!(runtime
            .db()
            .store()
            .next_checkpoint_is_a_delta_for_test("wide"));
        runtime.checkpoint().unwrap();
        let copied: Vec<_> = take_republished_collections()
            .into_iter()
            .filter(|collection| collection.starts_with("wide:"))
            .collect();
        assert!(
            copied.is_empty(),
            "the statement copied the table: {copied:?}"
        );
        let result = runtime
            .execute_query("SELECT COUNT(*) AS n FROM wide WHERE grp = 1")
            .unwrap();
        assert_eq!(
            result.result.records[0].get("n").unwrap().display_string(),
            "7000"
        );
    }

    /// A checkpoint waits for a scan of a large table it is about to write
    /// before it holds any writer. It used to wait only with the writers
    /// held, for 25 microseconds a row, and then copied the table.
    #[test]
    fn a_commit_walks_each_collection_it_wrote_once() {
        use crate::runtime::mvcc::set_current_connection_id;
        use crate::runtime::mvcc_lifecycle::COMMIT_CONFLICT_WALKS;
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
        for table in ["ledger", "audit"] {
            runtime
                .execute_query(&format!(
                    "CREATE TABLE {table} (id INTEGER PRIMARY KEY, grp INTEGER)"
                ))
                .unwrap();
            let values = (0..600)
                .map(|id| format!("({id}, 0)"))
                .collect::<Vec<_>>()
                .join(",");
            runtime
                .execute_query(&format!("INSERT INTO {table} (id, grp) VALUES {values}"))
                .unwrap();
        }
        let walks = || COMMIT_CONFLICT_WALKS.with(|walks| walks.get());
        let count = |query: &str| {
            let result = runtime.execute_query(query).unwrap();
            result.result.records[0].get("n").unwrap().display_string()
        };

        // Four hundred rows of one table and a hundred of another, updated
        // and deleted. Meanwhile somebody else changes other rows of one of
        // them, and an index is built on the other, which counts as a change
        // that nobody listed: the commit looks for other versions of its rows
        // with one walk of that table, not one for each row, and with none of
        // the first.
        set_current_connection_id(41);
        runtime.execute_query("BEGIN").unwrap();
        runtime
            .execute_query("UPDATE ledger SET grp = 1 WHERE id < 300")
            .unwrap();
        runtime
            .execute_query("DELETE FROM ledger WHERE id >= 500")
            .unwrap();
        runtime
            .execute_query("UPDATE audit SET grp = 1 WHERE id < 100")
            .unwrap();
        set_current_connection_id(42);
        for change in [
            "UPDATE ledger SET grp = 0 WHERE id = 400",
            "UPDATE ledger SET grp = 0 WHERE id > 400 AND id < 420",
            "DELETE FROM ledger WHERE id = 499",
            "INSERT INTO ledger (id, grp) VALUES (600, 0)",
        ] {
            runtime.execute_query(change).unwrap();
        }
        runtime.snapshot_manager().index_built("audit");
        set_current_connection_id(41);
        let before = walks();
        runtime.execute_query("COMMIT").unwrap();
        assert_eq!(walks() - before, 1, "one walk of `audit`");
        set_current_connection_id(42);
        assert_eq!(
            count("SELECT COUNT(*) AS n FROM ledger WHERE grp = 1"),
            "300"
        );
        assert_eq!(count("SELECT COUNT(*) AS n FROM ledger"), "500");
        assert_eq!(
            count("SELECT COUNT(*) AS n FROM audit WHERE grp = 1"),
            "100"
        );

        // A row another transaction changed and committed after this one
        // began still fails the commit, whichever of the two wrote it first.
        set_current_connection_id(43);
        runtime.execute_query("BEGIN").unwrap();
        runtime
            .execute_query("UPDATE ledger SET grp = 7 WHERE id = 10")
            .unwrap();
        set_current_connection_id(44);
        runtime.execute_query("BEGIN").unwrap();
        let second = runtime.execute_query("UPDATE ledger SET grp = 8 WHERE id = 10");
        set_current_connection_id(43);
        runtime.execute_query("COMMIT").unwrap();
        set_current_connection_id(44);
        let lost = match second {
            Err(error) => Some(error.to_string()),
            Ok(_) => runtime
                .execute_query("COMMIT")
                .err()
                .map(|error| error.to_string()),
        };
        let _ = runtime.execute_query("ROLLBACK");
        assert!(
            lost.as_deref()
                .is_some_and(|error| error.contains("conflict")),
            "the second writer of a row was not refused: {lost:?}"
        );
        set_current_connection_id(42);
        assert_eq!(count("SELECT COUNT(*) AS n FROM ledger WHERE grp = 7"), "1");
        assert_eq!(count("SELECT COUNT(*) AS n FROM ledger WHERE grp = 8"), "0");
    }

    /// Two transactions change the same row, each finding it in another way.
    /// The second one is refused, whether or not the list of closed versions
    /// can tell its commit about the first and whether or not the versions are
    /// still in memory.
    #[test]
    fn the_second_writer_of_a_row_is_refused_whatever_way_it_found_it() {
        use crate::runtime::mvcc::set_current_connection_id;
        use crate::runtime::mvcc_lifecycle::COMMIT_CONFLICT_WALKS;
        const FIRST: u64 = 51;
        const SECOND: u64 = 52;
        const OTHER: u64 = 53;
        let dir = tempfile::tempdir().unwrap();
        let mut runtime = RedDBRuntime::with_options(
            RedDBOptions::persistent(dir.path().join("writers.rdb"))
                .with_bounded_disk_residency(true),
        )
        .unwrap();
        runtime.stop_background_tasks_for_test();
        let on = |connection: u64, query: &str| {
            set_current_connection_id(connection);
            runtime.execute_query(query)
        };
        on(
            OTHER,
            "CREATE TABLE pairs (id INTEGER PRIMARY KEY, code INTEGER, name TEXT, n INTEGER)",
        )
        .unwrap();
        on(OTHER, "CREATE INDEX pairs_code ON pairs (code) USING BTREE").unwrap();
        let values = (0..600)
            .map(|id| format!("({id}, {id}, 'row {id}', 0)"))
            .collect::<Vec<_>>()
            .join(",");
        on(
            OTHER,
            &format!("INSERT INTO pairs (id, code, name, n) VALUES {values}"),
        )
        .unwrap();

        #[derive(Clone, Copy, Debug, PartialEq)]
        enum Between {
            Nothing,
            /// Counts as a change that nobody listed.
            IndexBuilt,
            Checkpoint,
        }
        // The primary key, another index, and a read of the whole table.
        let ways = |row: usize| {
            [
                format!("id = {row}"),
                format!("code = {row}"),
                format!("name = 'row {row}'"),
            ]
        };
        let walks = || COMMIT_CONFLICT_WALKS.with(|walks| walks.get());
        let (mut row, mut commits) = (0, 0);
        for between in [Between::Nothing, Between::IndexBuilt, Between::Checkpoint] {
            for first_way in 0..3 {
                for second_way in 0..3 {
                    // The first writer is a statement without a transaction, a
                    // transaction that ends before the second one writes, or
                    // one that ends after it.
                    for first in ["statement", "delete", "ended", "open"] {
                        row += 1;
                        let case = format!(
                            "row {row}, {between:?}, first {first} by way {first_way}, \
                             second by way {second_way}"
                        );
                        let mut change =
                            format!("UPDATE pairs SET n = 1 WHERE {}", ways(row)[first_way]);
                        if first == "delete" {
                            change = format!("DELETE FROM pairs WHERE {}", ways(row)[first_way]);
                        }
                        on(SECOND, "BEGIN").unwrap();
                        let in_transaction = matches!(first, "ended" | "open");
                        if in_transaction {
                            on(FIRST, "BEGIN").unwrap();
                        }
                        on(FIRST, &change).unwrap_or_else(|error| panic!("{case}: {error}"));
                        if first == "ended" {
                            on(FIRST, "COMMIT").unwrap();
                        }
                        match between {
                            Between::Nothing => {}
                            Between::IndexBuilt => runtime.snapshot_manager().index_built("pairs"),
                            Between::Checkpoint => {
                                set_current_connection_id(OTHER);
                                runtime.checkpoint().unwrap();
                            }
                        }
                        let second = on(
                            SECOND,
                            &format!("UPDATE pairs SET n = 2 WHERE {}", ways(row)[second_way]),
                        );
                        if first == "open" {
                            on(FIRST, "COMMIT").unwrap();
                        }
                        let refused = match second {
                            Err(error) => error.to_string(),
                            Ok(_) => {
                                let before = walks();
                                let end = on(SECOND, "COMMIT");
                                commits += 1;
                                assert_eq!(walks() - before, 1, "{case}: no walk");
                                match end {
                                    Err(error) => error.to_string(),
                                    Ok(_) => panic!("{case}: both changes were stored"),
                                }
                            }
                        };
                        assert!(refused.contains("conflict"), "{case}: {refused}");
                        let _ = on(SECOND, "ROLLBACK");
                        for way in ways(row) {
                            let found = on(OTHER, &format!("SELECT n FROM pairs WHERE {way}"))
                                .unwrap()
                                .result
                                .records
                                .iter()
                                .map(|record| record.get("n").unwrap().display_string())
                                .collect::<Vec<_>>();
                            let expected: &[&str] = if first == "delete" { &[] } else { &["1"] };
                            assert_eq!(found, expected, "{case}, read by {way}");
                        }
                    }
                }
            }
        }
        assert_eq!(row, 108);
        assert!(commits > 0, "no second writer came as far as its COMMIT");
    }

    /// On a server with a memory limit, a checkpoint writes the old versions of
    /// changed rows to the disk and gives their memory back. A COMMIT that has
    /// to find out whether one of them was a version of its own rows used to
    /// walk the table for that, once for each COMMIT.
    #[test]
    fn a_commit_needs_no_walk_when_old_versions_left_the_memory() {
        use crate::runtime::mvcc::set_current_connection_id;
        use crate::runtime::mvcc_lifecycle::COMMIT_CONFLICT_WALKS;
        let dir = tempfile::tempdir().unwrap();
        let mut runtime = RedDBRuntime::with_options(
            RedDBOptions::persistent(dir.path().join("left.rdb")).with_bounded_disk_residency(true),
        )
        .unwrap();
        runtime.stop_background_tasks_for_test();
        let on = |connection: u64, query: &str| {
            set_current_connection_id(connection);
            runtime
                .execute_query(query)
                .unwrap_or_else(|error| panic!("{query}: {error}"))
        };
        on(63, "CREATE TABLE pairs (id INTEGER PRIMARY KEY, n INTEGER)");
        let values = (0..600)
            .map(|id| format!("({id}, 0)"))
            .collect::<Vec<_>>()
            .join(",");
        on(63, &format!("INSERT INTO pairs (id, n) VALUES {values}"));
        runtime.checkpoint().unwrap();

        let before = runtime.snapshot_manager().fresh_read_snapshot();
        on(61, "BEGIN");
        // Every way in which somebody else closes versions. The transaction has
        // not written yet: a checkpoint keeps the changed rows of a table in
        // memory while one of its writers is open.
        for change in [
            "UPDATE pairs SET n = 2 WHERE id = 100",
            "UPDATE pairs SET n = 2 WHERE id > 100 AND id < 120",
            "DELETE FROM pairs WHERE id = 200",
            "DELETE FROM pairs WHERE id > 200 AND id < 220",
        ] {
            on(62, change);
        }
        on(62, "BEGIN");
        on(62, "UPDATE pairs SET n = 2 WHERE id = 300");
        on(62, "DELETE FROM pairs WHERE id = 301");
        on(62, "COMMIT");
        set_current_connection_id(63);
        runtime.checkpoint().unwrap();
        let manager = runtime.db().store().get_collection("pairs").unwrap();
        let closed = runtime
            .snapshot_manager()
            .closed_since(&before, &Default::default(), "pairs", 1_000)
            .expect("the list");
        let left = |version: &&crate::storage::transaction::snapshot::ClosedVersion| {
            manager.get_with(version.id, |_| ()).is_none()
        };
        let left = closed.iter().filter(left).count();
        println!("{left} of {} old versions left the memory", closed.len());
        assert!(left > 0, "this test needs one that left the memory");
        assert!(closed.iter().all(|version| version.row.is_some()));

        on(61, "UPDATE pairs SET n = 1 WHERE id = 1");
        on(61, "UPDATE pairs SET n = 1 WHERE id = 2");
        let walks = || COMMIT_CONFLICT_WALKS.with(|walks| walks.get());
        let walked = walks();
        on(61, "COMMIT");
        assert_eq!(walks() - walked, 0, "the COMMIT walked the table");
        for (condition, rows) in [("n = 1", 2), ("n = 2", 21), ("n = 0", 556)] {
            let found = on(63, &format!("SELECT id FROM pairs WHERE {condition}"));
            assert_eq!(found.result.records.len(), rows, "{condition}");
        }
    }

    #[test]
    fn an_open_transaction_does_not_make_the_checkpoint_copy_its_table() {
        use crate::runtime::mvcc::set_current_connection_id;
        use crate::storage::unified::store::take_republished_collections;
        use std::collections::BTreeMap;
        let directory = tempfile::tempdir().unwrap();
        let open = || {
            let mut runtime = RedDBRuntime::with_options(
                RedDBOptions::persistent(directory.path().join("pending.rdb"))
                    .with_memory_budget(256 * 1024 * 1024)
                    .with_bounded_disk_residency(true),
            )
            .unwrap();
            drop(runtime.background_tasks.take());
            runtime
        };
        let runtime = open();
        for query in [
            "CREATE TABLE wide (id INTEGER PRIMARY KEY, grp INTEGER, tag TEXT)",
            "CREATE INDEX wide_grp ON wide (grp)",
        ] {
            runtime.execute_query(query).unwrap();
        }
        let rows = 4_000;
        for start in (0..rows).step_by(500) {
            let values = (start..start + 500)
                .map(|id| format!("({id}, {}, 't{}')", id % 5, id % 3))
                .collect::<Vec<_>>()
                .join(",");
            runtime
                .execute_query(&format!("INSERT INTO wide (id, grp, tag) VALUES {values}"))
                .unwrap();
        }
        runtime.checkpoint().unwrap();
        take_republished_collections();
        let mut model: BTreeMap<i64, i64> = (0..rows as i64).map(|id| (id, id % 5)).collect();
        let copies = || {
            take_republished_collections()
                .into_iter()
                .filter(|collection| collection.starts_with("wide:"))
                .collect::<Vec<_>>()
        };
        // Every row by a walk of the table, and every group by its index.
        let check = |runtime: &RedDBRuntime, model: &BTreeMap<i64, i64>, phase: &str| {
            let integer = |value: Option<&reddb_types::Value>| match value {
                Some(reddb_types::Value::Integer(n)) => *n,
                Some(reddb_types::Value::UnsignedInteger(n)) => *n as i64,
                other => panic!("{phase}: expected an integer, got {other:?}"),
            };
            let walked = runtime
                .execute_query("SELECT id, grp FROM wide")
                .unwrap()
                .result
                .records
                .iter()
                .map(|record| (integer(record.get("id")), integer(record.get("grp"))))
                .collect::<BTreeMap<_, _>>();
            assert_eq!(&walked, model, "{phase}: the rows");
            for grp in [0, 1, 2, 3, 4, 7, 9] {
                let mut indexed = runtime
                    .execute_query(&format!("SELECT id FROM wide WHERE grp = {grp}"))
                    .unwrap()
                    .result
                    .records
                    .iter()
                    .map(|record| integer(record.get("id")))
                    .collect::<Vec<_>>();
                indexed.sort_unstable();
                let expected = model
                    .iter()
                    .filter(|(_, g)| **g == grp)
                    .map(|(id, _)| *id)
                    .collect::<Vec<_>>();
                assert_eq!(
                    indexed, expected,
                    "{phase}: the rows of group {grp} by index"
                );
            }
            for id in [5, 105, 205, 305, 405] {
                let found = runtime
                    .execute_query(&format!("SELECT grp FROM wide WHERE id = {id}"))
                    .unwrap()
                    .result
                    .records
                    .first()
                    .map(|record| integer(record.get("grp")));
                assert_eq!(found, model.get(&id).copied(), "{phase}: row {id} by key");
            }
        };

        // A transaction updates and deletes rows and stays open across two
        // checkpoints, while another connection changes other rows.
        set_current_connection_id(51);
        runtime.execute_query("BEGIN").unwrap();
        runtime
            .execute_query("UPDATE wide SET grp = 7 WHERE id < 50")
            .unwrap();
        runtime
            .execute_query("DELETE FROM wide WHERE id >= 100 AND id < 110")
            .unwrap();
        set_current_connection_id(52);
        runtime
            .execute_query("UPDATE wide SET grp = 3 WHERE id >= 200 AND id < 220")
            .unwrap();
        for id in 200..220 {
            model.insert(id, 3);
        }
        runtime.checkpoint().unwrap();
        assert_eq!(
            copies(),
            Vec::<String>::new(),
            "first checkpoint beside the transaction"
        );
        check(&runtime, &model, "transaction open");
        runtime
            .execute_query("UPDATE wide SET grp = 4 WHERE id = 300")
            .unwrap();
        model.insert(300, 4);
        runtime.checkpoint().unwrap();
        assert_eq!(
            copies(),
            Vec::<String>::new(),
            "second checkpoint beside the transaction"
        );
        check(&runtime, &model, "transaction still open");

        set_current_connection_id(51);
        runtime.execute_query("COMMIT").unwrap();
        for id in 0..50 {
            model.insert(id, 7);
        }
        for id in 100..110 {
            model.remove(&id);
        }
        set_current_connection_id(52);
        check(&runtime, &model, "committed, before the checkpoint");
        runtime.checkpoint().unwrap();
        assert_eq!(
            copies(),
            Vec::<String>::new(),
            "checkpoint after the commit"
        );
        check(&runtime, &model, "committed");

        // The same with a transaction that rolls back.
        set_current_connection_id(53);
        runtime.execute_query("BEGIN").unwrap();
        runtime
            .execute_query("UPDATE wide SET grp = 9 WHERE id >= 400 AND id < 440")
            .unwrap();
        runtime
            .execute_query("DELETE FROM wide WHERE id >= 500 AND id < 505")
            .unwrap();
        set_current_connection_id(52);
        runtime.checkpoint().unwrap();
        assert_eq!(
            copies(),
            Vec::<String>::new(),
            "checkpoint beside the second transaction"
        );
        set_current_connection_id(53);
        runtime.execute_query("ROLLBACK").unwrap();
        set_current_connection_id(52);
        runtime.checkpoint().unwrap();
        assert_eq!(
            copies(),
            Vec::<String>::new(),
            "checkpoint after the rollback"
        );
        check(&runtime, &model, "rolled back");

        drop(runtime);
        let runtime = open();
        check(&runtime, &model, "after a restart");
    }

    fn deferral_runtime(directory: &tempfile::TempDir) -> RedDBRuntime {
        let mut runtime = RedDBRuntime::with_options(
            RedDBOptions::persistent(directory.path().join("deferral.rdb"))
                .with_memory_budget(256 * 1024 * 1024)
                .with_bounded_disk_residency(true),
        )
        .unwrap();
        drop(runtime.background_tasks.take());
        for query in [
            "CREATE TABLE wide (id INTEGER PRIMARY KEY, grp INTEGER)",
            "CREATE INDEX wide_grp ON wide (grp)",
        ] {
            runtime.execute_query(query).unwrap();
        }
        for start in (0..6_000).step_by(500) {
            let values = (start..start + 500)
                .map(|id| format!("({id}, {})", id % 5))
                .collect::<Vec<_>>()
                .join(",");
            runtime
                .execute_query(&format!("INSERT INTO wide (id, grp) VALUES {values}"))
                .unwrap();
        }
        runtime
    }

    /// The rows of group `grp` by a walk of the table, by its index, and the
    /// group of row `id` by its key.
    fn groups_by_walk_index_and_key(
        runtime: &RedDBRuntime,
        grp: i64,
        id: i64,
    ) -> (usize, usize, Option<String>) {
        let walked = runtime
            .execute_query("SELECT id, grp FROM wide")
            .unwrap()
            .result
            .records
            .iter()
            .filter(|record| {
                record.get("grp").map(|value| value.display_string()) == Some(grp.to_string())
            })
            .count();
        let indexed = runtime
            .execute_query(&format!("SELECT id FROM wide WHERE grp = {grp}"))
            .unwrap()
            .result
            .records
            .len();
        let by_key = runtime
            .execute_query(&format!("SELECT grp FROM wide WHERE id = {id}"))
            .unwrap()
            .result
            .records
            .first()
            .and_then(|record| record.get("grp").map(|value| value.display_string()));
        (walked, indexed, by_key)
    }

    #[test]
    fn a_table_whose_first_checkpoint_meets_an_open_transaction_keeps_its_indexes() {
        use crate::runtime::mvcc::set_current_connection_id;
        let directory = tempfile::tempdir().unwrap();
        let runtime = deferral_runtime(&directory);
        // The table's first checkpoints run while a transaction has rows of
        // it open: it gets no base until they are published. Its 800
        // deferred versions are few enough for the checkpoint to list them.
        set_current_connection_id(81);
        runtime.execute_query("BEGIN").unwrap();
        runtime
            .execute_query("UPDATE wide SET grp = 7 WHERE id < 400")
            .unwrap();
        set_current_connection_id(82);
        runtime.checkpoint().unwrap();
        runtime
            .execute_query("UPDATE wide SET grp = 3 WHERE id = 5000")
            .unwrap();
        runtime.checkpoint().unwrap();
        set_current_connection_id(81);
        runtime.execute_query("COMMIT").unwrap();
        set_current_connection_id(82);
        assert_eq!(
            groups_by_walk_index_and_key(&runtime, 7, 10),
            (400, 400, Some("7".to_string())),
            "committed, before the checkpoint"
        );
        runtime.checkpoint().unwrap();
        assert_eq!(
            groups_by_walk_index_and_key(&runtime, 7, 10),
            (400, 400, Some("7".to_string())),
            "after the checkpoint that publishes them"
        );
        runtime.checkpoint().unwrap();
        assert_eq!(
            groups_by_walk_index_and_key(&runtime, 3, 5000),
            // 1,200 rows of group 3, less the 80 the transaction moved to 7,
            // and row 5000.
            (1121, 1121, Some("3".to_string())),
            "the other connection's rows"
        );
    }

    /// A process killed while it writes the WAL during a checkpoint leaves the
    /// file ending inside a frame: an ownership record, a page image the
    /// checkpoint captured before overwriting a page, or a commit batch. The
    /// store must open with every committed row, the checkpoint undone.
    #[test]
    fn a_checkpoint_whose_wal_write_is_torn_leaves_a_store_that_opens() {
        const CHILD_PATH: &str = "REDDB_TEST_TORN_CHECKPOINT_WAL_PATH";
        const CHILD_BYTES: &str = "REDDB_TEST_TORN_CHECKPOINT_WAL_BYTES";
        let open = |path: &std::path::Path| {
            let mut runtime = RedDBRuntime::with_options(
                RedDBOptions::persistent(path)
                    .with_memory_budget(256 * 1024 * 1024)
                    .with_bounded_disk_residency(true),
            )
            .expect("runtime");
            drop(runtime.background_tasks.take());
            runtime
        };
        let count = |runtime: &RedDBRuntime| {
            runtime
                .execute_query("SELECT COUNT(*) AS n FROM torn")
                .expect("count")
                .result
                .records[0]
                .get("n")
                .expect("n")
                .display_string()
        };
        let rows = |from: usize, to: usize| {
            (from..to)
                .map(|id| format!("({id}, 'row-{id}-{}')", "x".repeat(400)))
                .collect::<Vec<_>>()
                .join(",")
        };
        if let Some(path) = std::env::var_os(CHILD_PATH) {
            let runtime = open(std::path::Path::new(&path));
            runtime
                .execute_query("CREATE TABLE torn (id INTEGER PRIMARY KEY, v TEXT)")
                .unwrap();
            runtime
                .execute_query("CREATE INDEX torn_v ON torn (v) USING BTREE")
                .unwrap();
            for chunk in 0..4 {
                runtime
                    .execute_query(&format!(
                        "INSERT INTO torn (id, v) VALUES {}",
                        rows(chunk * 500, chunk * 500 + 500)
                    ))
                    .unwrap();
            }
            runtime.checkpoint().unwrap();
            // Changes spread over the published pages, so the next checkpoint
            // captures their images before it overwrites them.
            runtime
                .execute_query("UPDATE torn SET v = 'changed' WHERE id % 7 = 0")
                .unwrap();
            runtime
                .execute_query(&format!(
                    "INSERT INTO torn (id, v) VALUES {}",
                    rows(2000, 2050)
                ))
                .unwrap();
            let bytes = std::env::var(CHILD_BYTES).unwrap().parse().unwrap();
            // The checkpoint's WAL writes stop `bytes` into it, as a process
            // killed in the middle of a write would leave the file.
            runtime.db().store().test_fail_wal_flush_after(bytes);
            let outcome = runtime.checkpoint();
            eprintln!("TORN checkpoint after {bytes} bytes: {outcome:?}");
            std::process::exit(73);
        }
        let mut torn_kinds = std::collections::BTreeSet::new();
        for bytes in [
            0usize, 17, 200, 3_000, 12_000, 30_000, 60_000, 120_000, 250_000,
        ] {
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("torn.rdb");
            let child = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "runtime::mvcc_maintenance::tests::a_checkpoint_whose_wal_write_is_torn_leaves_a_store_that_opens",
                    "--nocapture",
                ])
                .env(CHILD_PATH, &path)
                .env(CHILD_BYTES, bytes.to_string())
                .output()
                .unwrap();
            assert_eq!(
                child.status.code(),
                Some(73),
                "{}",
                String::from_utf8_lossy(&child.stderr)
            );
            // The kind of frame the file ends inside.
            let wal = reddb_file::layout::unified_wal_path(&path);
            let mut records = crate::storage::wal::WalReader::open(&wal).unwrap().iter();
            for record in records.by_ref() {
                if record.is_err() {
                    break;
                }
            }
            let file = std::fs::read(&wal).unwrap();
            let at = records.next_record_lsn() as usize;
            if at < file.len() {
                torn_kinds.insert(file[at]);
            }
            let recovered = RedDBRuntime::with_options(
                RedDBOptions::persistent(&path)
                    .with_memory_budget(256 * 1024 * 1024)
                    .with_bounded_disk_residency(true),
            )
            .unwrap_or_else(|error| {
                panic!(
                    "a WAL torn after {bytes} bytes (frame type {:?}): {error}; child: {}",
                    file.get(at),
                    String::from_utf8_lossy(&child.stderr)
                        .lines()
                        .filter(|line| line.contains("TORN"))
                        .collect::<Vec<_>>()
                        .join(" ")
                )
            });
            assert_eq!(count(&recovered), "2050", "torn after {bytes} bytes");
            let changed = recovered
                .execute_query("SELECT COUNT(*) AS n FROM torn WHERE v = 'changed'")
                .unwrap()
                .result
                .records[0]
                .get("n")
                .unwrap()
                .display_string();
            assert_eq!(changed, "286", "torn after {bytes} bytes");
            recovered.checkpoint().unwrap();
            drop(recovered);
            let reopened = open(&path);
            assert_eq!(count(&reopened), "2050", "reopened after {bytes} bytes");
        }
        // The offsets reach into the page images of the checkpoint.
        assert!(
            torn_kinds.contains(&(reddb_file::MainWalRecordType::FullPageImage as u8)),
            "no tear landed in a page image: {torn_kinds:?}"
        );
    }

    #[test]
    fn a_checkpoint_waits_for_a_scan_before_it_holds_writers() {
        use crate::storage::unified::store::{
            take_republished_collections, MAINTENANCE_PACED_FROM_ROWS,
        };
        let directory = tempfile::tempdir().unwrap();
        let mut runtime = RedDBRuntime::with_options(
            RedDBOptions::persistent(directory.path().join("awaited.rdb"))
                .with_memory_budget(256 * 1024 * 1024)
                .with_bounded_disk_residency(true),
        )
        .unwrap();
        drop(runtime.background_tasks.take());
        runtime
            .execute_query("CREATE TABLE awaited (id INTEGER PRIMARY KEY, payload TEXT)")
            .unwrap();
        let load = |from: usize, to: usize| {
            for start in (from..to).step_by(500) {
                let values = (start..(start + 500).min(to))
                    .map(|id| format!("({id}, 'payload-{id}')"))
                    .collect::<Vec<_>>()
                    .join(",");
                runtime
                    .execute_query(&format!(
                        "INSERT INTO awaited (id, payload) VALUES {values}"
                    ))
                    .unwrap();
            }
        };
        let large = MAINTENANCE_PACED_FROM_ROWS as usize + 1_000;
        load(0, large);
        runtime.checkpoint().unwrap();
        take_republished_collections();
        load(large, large + 500);

        // What a scan holds, for longer than a delta waits with writers held.
        let reader = runtime
            .inner
            .db
            .snapshot()
            .store()
            .get_collection("awaited")
            .unwrap()
            .checkpoint_backing_view(usize::MAX)
            .expect("the table has rows on disk");
        let scan = std::time::Duration::from_millis(1_500);
        let scanning = std::thread::spawn(move || {
            std::thread::sleep(scan);
            drop(reader);
        });
        let started = std::time::Instant::now();
        runtime.checkpoint().unwrap();
        let waited = started.elapsed();
        scanning.join().unwrap();
        assert!(
            waited >= scan,
            "the checkpoint did not wait for the scan: {waited:?}"
        );
        let copied: Vec<_> = take_republished_collections()
            .into_iter()
            .filter(|collection| collection.starts_with("awaited:"))
            .collect();
        assert!(
            copied.is_empty(),
            "the checkpoint copied the table: {copied:?}"
        );
        let result = runtime
            .execute_query("SELECT COUNT(*) AS n FROM awaited")
            .unwrap();
        assert_eq!(
            result.result.records[0].get("n").unwrap().display_string(),
            (large + 500).to_string()
        );
    }

    const CRASH_CHILD: &str = "REDDB_CRASH_BEFORE_CHECKPOINT_PATH";
    const CRASH_TEST: &str = "runtime::mvcc_maintenance::tests::the_first_checkpoint_after_a_crash_writes_the_replayed_rows_not_the_table";

    /// Recovery kept the image of at most 1,024 replayed rows of a table, and
    /// a delta needs every changed row's WAL record: past that the first
    /// checkpoint after a crash copied the whole table, 17 seconds for
    /// 110,000 rows with the statement that asked for it waiting.
    #[test]
    fn the_first_checkpoint_after_a_crash_writes_the_replayed_rows_not_the_table() {
        use crate::storage::unified::store::take_republished_collections;
        let open = |path: &std::path::Path| {
            let mut runtime = RedDBRuntime::with_options(
                RedDBOptions::persistent(path)
                    .with_memory_budget(256 * 1024 * 1024)
                    .with_bounded_disk_residency(true),
            )
            .unwrap();
            drop(runtime.background_tasks.take());
            runtime
        };
        let insert = |runtime: &RedDBRuntime, from: usize, to: usize| {
            for start in (from..to).step_by(500) {
                let values = (start..(start + 500).min(to))
                    .map(|id| format!("({id}, 'payload-{id}')"))
                    .collect::<Vec<_>>()
                    .join(",");
                runtime
                    .execute_query(&format!(
                        "INSERT INTO crashed (id, payload) VALUES {values}"
                    ))
                    .unwrap();
            }
        };
        let count = |runtime: &RedDBRuntime| {
            runtime
                .execute_query("SELECT COUNT(*) AS n FROM crashed")
                .unwrap()
                .result
                .records[0]
                .get("n")
                .unwrap()
                .display_string()
        };
        if let Some(path) = std::env::var_os(CRASH_CHILD) {
            // The process dies with these rows in the WAL only.
            let runtime = open(std::path::Path::new(&path));
            insert(&runtime, 6_000, 8_000);
            std::process::exit(0);
        }
        // The second crash also tears the last frame, as a kill in the middle
        // of an append does: recovery cuts it off, which starts a new WAL
        // generation, and the rows replayed before the cut are still proven.
        for torn in [false, true] {
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("crashed.rdb");
            {
                let runtime = open(&path);
                runtime
                    .execute_query("CREATE TABLE crashed (id INTEGER PRIMARY KEY, payload TEXT)")
                    .unwrap();
                insert(&runtime, 0, 6_000);
                runtime.checkpoint().unwrap();
            }
            let status = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", CRASH_TEST, "--nocapture"])
                .env(CRASH_CHILD, &path)
                .status()
                .unwrap();
            assert!(status.success(), "writer child failed: {status}");
            if torn {
                let wal = reddb_file::layout::unified_wal_path(&path);
                let end = crate::storage::wal::WalReader::open(&wal)
                    .unwrap()
                    .append_offset_for_test()
                    .unwrap();
                let file = std::fs::OpenOptions::new().write(true).open(&wal).unwrap();
                file.set_len(end - 7).unwrap();
            }

            let rows = {
                let runtime = open(&path);
                let rows = count(&runtime);
                // The torn frame is the last statement, 500 rows.
                assert_eq!(rows, if torn { "7500" } else { "8000" });
                take_republished_collections();
                runtime.checkpoint().unwrap();
                let copied: Vec<_> = take_republished_collections()
                    .into_iter()
                    .filter(|collection| collection.starts_with("crashed:"))
                    .collect();
                assert!(
                    copied.is_empty(),
                    "the checkpoint after the crash copied the table (torn={torn}): {copied:?}"
                );
                assert_eq!(count(&runtime), rows);
                rows
            };
            assert_eq!(count(&open(&path)), rows);
        }
    }

    #[cfg(unix)]
    #[test]
    fn constant_live_data_churn_reuses_pages_after_cold_gc() {
        use reddb_types::Value;
        use std::os::unix::fs::MetadataExt;
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("churn.rdb");
        let mut runtime = RedDBRuntime::with_options(
            RedDBOptions::persistent(&path)
                .with_memory_budget(32 * 1024 * 1024)
                .with_bounded_disk_residency(true),
        )
        .unwrap();
        // Scheduling is part of this fixture: no sleeps or races against the
        // periodic worker. Every cycle drives the same bounded production GC.
        drop(runtime.background_tasks.take());
        runtime
            .execute_query("CREATE TABLE churn_rows (id INTEGER PRIMARY KEY, payload TEXT)")
            .unwrap();
        let payload = |generation: usize, id: usize| {
            let mut state = (generation * 32 + id) as u64 + 1;
            // Exercise small inline, near-inline and overflow values in every
            // fixed cycle without making CI depend on bulk-throughput speed.
            let bytes = [180, 4 * 1024, 64 * 1024][id % 3];
            (0..bytes)
                .map(|_| {
                    state ^= state << 13;
                    state ^= state >> 7;
                    state ^= state << 17;
                    (b'a' + (state % 26) as u8) as char
                })
                .collect::<String>()
        };
        let allocated = || {
            [&path, &reddb_file::layout::unified_wal_path(&path)]
                .iter()
                .map(|p| std::fs::metadata(p).map_or(0, |m| m.blocks() * 512))
                .sum::<u64>()
        };
        let mut warmup_allocated = 0;
        let mut peak_after_warmup = 0;
        for generation in 0..120 {
            for start in (0..32).step_by(8) {
                runtime
                    .execute_query(&format!(
                        "DELETE FROM churn_rows WHERE id >= {start} AND id < {}",
                        start + 8,
                    ))
                    .unwrap();
            }
            for start in (0..32).step_by(8) {
                let values = (start..start + 8)
                    .map(|id| format!("({id}, '{}')", payload(generation, id)))
                    .collect::<Vec<_>>()
                    .join(",");
                runtime
                    .execute_query(&format!(
                        "INSERT INTO churn_rows (id, payload) VALUES {values}"
                    ))
                    .unwrap();
            }
            // Force the regression's hard case: obsolete versions are cold,
            // and the cleanup must find them without a resident-only scan.
            runtime.checkpoint().unwrap();
            let store = runtime.db().store();
            let mut cursor = store.mvcc_reclaim_cursor("churn_rows".into()).unwrap();
            let mut reclaimed = 0;
            for _ in 0..128 {
                let count = store
                    .reclaim_mvcc_tick(
                        &mut cursor,
                        &runtime.snapshot_manager(),
                        runtime.mvcc_vacuum_cutoff_xid(),
                        64,
                        8,
                    )
                    .unwrap();
                assert!(count <= 8, "bounded deletion work");
                reclaimed += count;
                if cursor.finished() {
                    break;
                }
            }
            assert!(
                cursor.finished(),
                "bounded sweep must converge at cycle {generation}"
            );
            assert_eq!(
                reclaimed,
                if generation == 0 { 0 } else { 32 },
                "cycle {generation}"
            );
            drop(cursor);
            runtime.checkpoint().unwrap();
            let result = runtime
                .execute_query("SELECT COUNT(*) AS n FROM churn_rows")
                .unwrap();
            assert_eq!(
                result.result.records[0].get("n").unwrap().display_string(),
                "32"
            );
            if generation == 19 {
                warmup_allocated = allocated();
            }
            if generation >= 20 {
                peak_after_warmup = peak_after_warmup.max(allocated());
            }
            if generation % 20 == 19 {
                eprintln!(
                    "churn_cycles={} allocated_bytes={} reclaimed_versions={reclaimed}",
                    generation + 1,
                    allocated()
                );
            }
        }
        let growth = peak_after_warmup.saturating_sub(warmup_allocated);
        eprintln!("churn_cycles=120 warmup_allocated={warmup_allocated} peak_after_warmup={peak_after_warmup} growth_bytes={growth}");
        assert!(
            growth <= 64 * 1024 * 1024,
            "storage grew {growth} bytes with constant live data"
        );
        drop(runtime);
        let runtime = RedDBRuntime::with_options(
            RedDBOptions::persistent(&path)
                .with_memory_budget(32 * 1024 * 1024)
                .with_bounded_disk_residency(true),
        )
        .unwrap();
        for id in 0..32 {
            let result = runtime
                .execute_query(&format!("SELECT payload FROM churn_rows WHERE id = {id}"))
                .unwrap();
            assert_eq!(result.result.records.len(), 1);
            assert_eq!(
                result.result.records[0].get("payload"),
                Some(&Value::text(payload(119, id).as_str()))
            );
        }
    }

    /// #2895: heartbeat-style `UPDATE ... WHERE id = $1` on a TEXT primary
    /// key must not retain every superseded version, and the primary-key
    /// lookup and a full scan must agree on exactly one live row.
    #[test]
    fn repeated_pk_updates_reclaim_superseded_versions() {
        use reddb_types::Value;
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("heartbeat.rdb");
        let open = || {
            let mut runtime = RedDBRuntime::with_options(
                RedDBOptions::persistent(&path)
                    .with_memory_budget(32 * 1024 * 1024)
                    .with_bounded_disk_residency(true),
            )
            .unwrap();
            drop(runtime.background_tasks.take());
            runtime
        };
        let mut runtime = open();
        // Control stores create their schema through applied migrations,
        // and every applied migration records a VCS commit.
        runtime
            .execute_query(
                "CREATE MIGRATION heartbeats_v1 AS CREATE TABLE heartbeats \
                 (id TEXT PRIMARY KEY, observed_at INTEGER, owner TEXT)",
            )
            .unwrap();
        runtime
            .execute_query("APPLY MIGRATION heartbeats_v1")
            .unwrap();
        runtime
            .execute_query(
                "INSERT INTO heartbeats (id, observed_at, owner) VALUES ('node-a', 0, 'w0')",
            )
            .unwrap();
        let physical = |runtime: &RedDBRuntime| {
            runtime
                .db()
                .store()
                .get_collection("heartbeats")
                .unwrap()
                .count()
        };
        let reported_entities = |runtime: &RedDBRuntime| {
            let result = runtime
                .execute_query("SELECT entities FROM red.collections WHERE name = 'heartbeats'")
                .unwrap();
            result.result.records[0]
                .get("entities")
                .unwrap()
                .display_string()
                .parse::<usize>()
                .unwrap()
        };
        // Drive the same paced collector the maintenance thread runs.
        let collect = |runtime: &RedDBRuntime| {
            for _ in 0..16 {
                runtime.try_reclaim_history_tick();
            }
        };
        const UPDATES: usize = 2000;
        let mut peak = 0;
        for generation in 1..=UPDATES {
            runtime
                .execute_query_with_params(
                    "UPDATE heartbeats SET observed_at = $1, owner = $2 WHERE id = $3",
                    &[
                        Value::Integer(generation as i64),
                        Value::text(format!("w{generation}")),
                        Value::text("node-a"),
                    ],
                )
                .unwrap();
            collect(&runtime);
            if generation % 500 == 0 {
                runtime.checkpoint().unwrap();
                collect(&runtime);
            }
            if generation == UPDATES / 2 {
                // Restarts rehydrate persisted commit horizons.
                drop(runtime);
                runtime = open();
            }
            peak = peak.max(physical(&runtime));
            assert!(
                peak <= 64,
                "superseded versions accumulated after {generation} updates: \
                 {peak} physical versions for one live row"
            );
        }
        runtime.checkpoint().unwrap();
        collect(&runtime);
        let count = runtime
            .execute_query("SELECT COUNT(*) AS n FROM heartbeats")
            .unwrap();
        assert_eq!(
            count.result.records[0].get("n").unwrap().display_string(),
            "1"
        );
        let retained = reported_entities(&runtime);
        eprintln!(
            "updates={UPDATES} peak_physical={peak} retained_physical={} reported_entities={retained}",
            physical(&runtime)
        );
        assert!(
            retained <= 4,
            "SHOW COLLECTIONS reports {retained} entities for one live row"
        );
        let point = runtime
            .execute_query_with_params(
                "SELECT id, observed_at FROM heartbeats WHERE id = $1",
                &[Value::text("node-a")],
            )
            .unwrap();
        assert_eq!(point.result.records.len(), 1, "PK lookup");
        assert_eq!(
            point.result.records[0].get("observed_at"),
            Some(&Value::Integer(UPDATES as i64))
        );
        let scan = runtime
            .execute_query("SELECT id, observed_at FROM heartbeats")
            .unwrap();
        assert_eq!(scan.result.records.len(), 1, "full scan");
        drop(runtime);
        let runtime = open();
        let point = runtime
            .execute_query("SELECT id, observed_at FROM heartbeats WHERE id = 'node-a'")
            .unwrap();
        assert_eq!(point.result.records.len(), 1, "PK lookup after reopen");
        let scan = runtime
            .execute_query("SELECT id, observed_at FROM heartbeats")
            .unwrap();
        assert_eq!(scan.result.records.len(), 1, "full scan after reopen");
    }

    /// #2895: a VCS commit pin protects only history that `AS OF` can read.
    /// Open snapshots still protect every collection.
    /// #2895: after heavy churn of one key, an indexed `WHERE id = $1` reads
    /// O(1) entries instead of every retained version, and EXPLAIN does not
    /// estimate the whole collection for the seek.
    #[test]
    fn indexed_pk_lookup_stays_bounded_under_update_churn() {
        use crate::storage::{EntityId, StoreError};
        use reddb_engine::storage::collection_read::{
            CollectionCursor, CollectionRead, EncodedRecord,
        };
        use reddb_types::Value;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Arc;
        struct CountReads {
            inner: Arc<dyn CollectionRead + Send + Sync>,
            scans: Arc<AtomicUsize>,
            gets: Arc<AtomicUsize>,
        }
        impl CollectionRead for CountReads {
            fn get_record(
                &self,
                id: EntityId,
                bytes: usize,
            ) -> Result<Option<EncodedRecord>, StoreError> {
                self.gets.fetch_add(1, Ordering::Relaxed);
                self.inner.get_record(id, bytes)
            }
            fn cursor(&self) -> Result<Box<dyn CollectionCursor + '_>, StoreError> {
                self.scans.fetch_add(1, Ordering::Relaxed);
                self.inner.cursor()
            }
            fn owned_cursor(&self) -> Result<Box<dyn CollectionCursor>, StoreError> {
                self.scans.fetch_add(1, Ordering::Relaxed);
                self.inner.owned_cursor()
            }
        }
        const LIVE_ROWS: usize = 50;
        const UPDATES: i64 = 300;
        let directory = tempfile::tempdir().unwrap();
        let mut runtime = RedDBRuntime::with_options(
            RedDBOptions::persistent(directory.path().join("lookup.rdb"))
                .with_memory_budget(32 * 1024 * 1024)
                .with_bounded_disk_residency(true),
        )
        .unwrap();
        drop(runtime.background_tasks.take());
        runtime
            .execute_query(
                "CREATE MIGRATION windows_v1 AS CREATE TABLE windows \
                 (id TEXT PRIMARY KEY, observed_at INTEGER)",
            )
            .unwrap();
        runtime.execute_query("APPLY MIGRATION windows_v1").unwrap();
        let values = (0..LIVE_ROWS)
            .map(|key| format!("('k{key}', 0)"))
            .collect::<Vec<_>>()
            .join(",");
        runtime
            .execute_query(&format!(
                "INSERT INTO windows (id, observed_at) VALUES {values}"
            ))
            .unwrap();
        runtime.checkpoint().unwrap();
        let collect = |runtime: &RedDBRuntime| {
            for _ in 0..16 {
                runtime.try_reclaim_history_tick();
            }
        };
        for generation in 1..=UPDATES {
            runtime
                .execute_query_with_params(
                    "UPDATE windows SET observed_at = $1 WHERE id = $2",
                    &[Value::Integer(generation), Value::text("k0")],
                )
                .unwrap();
            collect(&runtime);
        }
        runtime.checkpoint().unwrap();
        collect(&runtime);
        let store = runtime.db().store();
        let manager = store.get_collection("windows").unwrap();
        assert!(
            manager.count() <= LIVE_ROWS + 2,
            "{} physical entities for {LIVE_ROWS} live rows",
            manager.count()
        );
        let mut resident = 0;
        manager.for_each_entity(|_| {
            resident += 1;
            true
        });
        assert!(
            resident <= 4,
            "{resident} resident versions after reclamation"
        );
        let root = manager.backing_root_page().unwrap();
        let count = manager.count() as u64;
        let (source, _) = manager.current_backing_overlay().unwrap();
        let scans = Arc::new(AtomicUsize::new(0));
        let gets = Arc::new(AtomicUsize::new(0));
        manager.install_backing(
            Arc::new(CountReads {
                inner: Arc::clone(&source),
                scans: Arc::clone(&scans),
                gets: Arc::clone(&gets),
            }),
            root,
            store.format_version(),
            1024 * 1024,
            count,
        );
        let point = runtime
            .execute_query_with_params(
                "SELECT observed_at FROM windows WHERE id = $1",
                &[Value::text("k0")],
            )
            .unwrap();
        assert_eq!(point.result.records.len(), 1);
        assert_eq!(
            point.result.records[0].get("observed_at"),
            Some(&Value::Integer(UPDATES))
        );
        assert_eq!(
            scans.load(Ordering::Relaxed),
            0,
            "an indexed point lookup must not scan the collection"
        );
        assert!(
            gets.load(Ordering::Relaxed) <= 4,
            "point lookup read {} stored records",
            gets.load(Ordering::Relaxed)
        );
        manager.install_backing(source, root, store.format_version(), 1024 * 1024, count);
        let explain = runtime
            .execute_query("EXPLAIN SELECT observed_at FROM windows WHERE id = 'k0'")
            .unwrap();
        let seek = explain
            .result
            .records
            .iter()
            .find(|record| {
                matches!(record.get("op"), Some(Value::Text(op)) if op.as_ref() == "index_seek")
            })
            .expect("indexed point lookup plans an index seek");
        let estimated = match seek.get("estimated_rows") {
            Some(Value::Float(rows)) => *rows,
            other => panic!("estimated_rows: {other:?}"),
        };
        assert!(
            estimated < LIVE_ROWS as f64,
            "index seek estimated {estimated} rows, the whole collection"
        );
    }

    #[test]
    fn commit_pins_protect_only_versioned_history() {
        use crate::application::vcs::{Author, CreateCommitInput};
        use reddb_types::Value;
        let directory = tempfile::tempdir().unwrap();
        let mut runtime = RedDBRuntime::with_options(
            RedDBOptions::persistent(directory.path().join("pins.rdb"))
                .with_memory_budget(32 * 1024 * 1024)
                .with_bounded_disk_residency(true),
        )
        .unwrap();
        drop(runtime.background_tasks.take());
        for table in ["plain", "tracked"] {
            runtime
                .execute_query(&format!(
                    "CREATE TABLE {table} (id TEXT PRIMARY KEY, v INTEGER)"
                ))
                .unwrap();
        }
        runtime.vcs_set_versioned("tracked", true).unwrap();
        for table in ["plain", "tracked"] {
            runtime
                .execute_query(&format!("INSERT INTO {table} (id, v) VALUES ('a', 1)"))
                .unwrap();
        }
        let commit = runtime
            .vcs_commit(CreateCommitInput {
                connection_id: 0,
                message: "before update".into(),
                author: Author {
                    name: "test".into(),
                    email: "test@reddb.io".into(),
                },
                committer: None,
                amend: false,
                allow_empty: true,
            })
            .unwrap();
        let (_, reader) = runtime.snapshot_manager().fresh_retained_snapshot();
        for table in ["plain", "tracked"] {
            runtime
                .execute_query(&format!("UPDATE {table} SET v = 2 WHERE id = 'a'"))
                .unwrap();
        }
        let physical = |table: &str| runtime.db().store().get_collection(table).unwrap().count();
        let collect = || {
            for _ in 0..256 {
                runtime.try_reclaim_history_tick();
            }
        };
        collect();
        assert_eq!(physical("plain"), 2, "an open reader keeps the preimage");
        assert_eq!(physical("tracked"), 2);
        drop(reader);
        collect();
        assert_eq!(
            physical("plain"),
            1,
            "no AS OF read can address this history"
        );
        assert_eq!(physical("tracked"), 2, "the commit still reads its version");
        let historical = runtime
            .execute_query(&format!(
                "SELECT v FROM tracked AS OF COMMIT '{}' WHERE id = 'a'",
                commit.hash
            ))
            .unwrap();
        assert_eq!(historical.result.records.len(), 1);
        assert_eq!(
            historical.result.records[0].get("v"),
            Some(&Value::Integer(1))
        );
        let current = runtime
            .execute_query("SELECT v FROM plain WHERE id = 'a'")
            .unwrap();
        assert_eq!(current.result.records.len(), 1);
        assert_eq!(current.result.records[0].get("v"), Some(&Value::Integer(2)));
    }

    #[test]
    fn cold_history_reclamation_waits_for_a_retained_reader() {
        let directory = tempfile::tempdir().unwrap();
        let mut runtime = RedDBRuntime::with_options(
            RedDBOptions::persistent(directory.path().join("reader.rdb"))
                .with_memory_budget(32 * 1024 * 1024)
                .with_bounded_disk_residency(true),
        )
        .unwrap();
        drop(runtime.background_tasks.take());
        runtime
            .execute_query("CREATE TABLE cold_history (id INTEGER)")
            .unwrap();
        runtime
            .execute_query("INSERT INTO cold_history (id) VALUES (1)")
            .unwrap();
        let (_, retention) = runtime.snapshot_manager().fresh_retained_snapshot();
        runtime
            .execute_query("DELETE FROM cold_history WHERE id = 1")
            .unwrap();
        runtime.checkpoint().unwrap();
        let store = runtime.db().store();
        let manager = store.get_collection("cold_history").unwrap();
        assert!(manager.has_backing());
        let sweep = || {
            let mut cursor = store.mvcc_reclaim_cursor("cold_history".into()).unwrap();
            let mut reclaimed = 0;
            for _ in 0..8 {
                reclaimed += store
                    .reclaim_mvcc_tick(
                        &mut cursor,
                        &runtime.snapshot_manager(),
                        runtime.mvcc_vacuum_cutoff_xid(),
                        1,
                        1,
                    )
                    .unwrap();
                if cursor.finished() {
                    break;
                }
            }
            assert!(cursor.finished());
            reclaimed
        };
        assert_eq!(sweep(), 0);
        assert_eq!(
            manager.count(),
            1,
            "old reader still needs the cold preimage"
        );
        drop(retention);
        assert_eq!(sweep(), 1);
        assert_eq!(manager.count(), 0);
    }

    #[test]
    fn cold_gc_skips_live_payloads_using_the_visibility_projection() {
        use crate::storage::{EntityId, StoreError};
        use reddb_engine::storage::collection_read::{
            CollectionCursor, CollectionRead, EncodedRecord,
        };
        use std::sync::Arc;
        struct RefusePayload;
        impl CollectionRead for RefusePayload {
            fn get_record(
                &self,
                _: EntityId,
                _: usize,
            ) -> Result<Option<EncodedRecord>, StoreError> {
                Err(StoreError::Serialization(
                    "GC read an unneeded live payload".into(),
                ))
            }
            fn cursor(&self) -> Result<Box<dyn CollectionCursor + '_>, StoreError> {
                Err(StoreError::Serialization("GC scanned live payloads".into()))
            }
            fn owned_cursor(&self) -> Result<Box<dyn CollectionCursor>, StoreError> {
                Err(StoreError::Serialization(
                    "GC retained live payloads".into(),
                ))
            }
        }
        let directory = tempfile::tempdir().unwrap();
        let mut runtime = RedDBRuntime::with_options(
            RedDBOptions::persistent(directory.path().join("inventory.rdb"))
                .with_memory_budget(32 * 1024 * 1024)
                .with_bounded_disk_residency(true),
        )
        .unwrap();
        drop(runtime.background_tasks.take());
        runtime
            .execute_query("CREATE TABLE live_rows (id INTEGER, payload TEXT)")
            .unwrap();
        runtime
            .execute_query("INSERT INTO live_rows (id, payload) VALUES (1, 'retained')")
            .unwrap();
        runtime.checkpoint().unwrap();
        let store = runtime.db().store();
        assert_eq!(
            store.try_count_from_index("live_rows", None).unwrap(),
            Some(1)
        );
        let manager = store.get_collection("live_rows").unwrap();
        let root = manager.backing_root_page().unwrap();
        let count = manager.count() as u64;
        let (source, _) = manager.current_backing_overlay().unwrap();
        manager.install_backing(
            Arc::new(RefusePayload),
            root,
            store.format_version(),
            1024,
            count,
        );
        let mut cursor = store.mvcc_reclaim_cursor("live_rows".into()).unwrap();
        for _ in 0..8 {
            assert_eq!(
                store
                    .reclaim_mvcc_tick(
                        &mut cursor,
                        &runtime.snapshot_manager(),
                        runtime.mvcc_vacuum_cutoff_xid(),
                        1,
                        1
                    )
                    .unwrap(),
                0
            );
            if cursor.finished() {
                break;
            }
        }
        assert!(cursor.finished());
        assert_eq!(manager.count(), 1);
        manager.install_backing(source, root, store.format_version(), 1024, count);
    }

    #[test]
    fn paused_cold_gc_does_not_force_a_checkpoint_to_copy_live_history() {
        use crate::storage::{EntityId, StoreError};
        use reddb_engine::storage::collection_read::{
            CollectionCursor, CollectionRead, EncodedRecord,
        };
        use std::sync::{
            atomic::{AtomicUsize, Ordering},
            Arc,
        };
        struct CountScans {
            inner: Arc<dyn CollectionRead + Send + Sync>,
            scans: Arc<AtomicUsize>,
        }
        impl CollectionRead for CountScans {
            fn get_record(
                &self,
                id: EntityId,
                bytes: usize,
            ) -> Result<Option<EncodedRecord>, StoreError> {
                self.inner.get_record(id, bytes)
            }
            fn cursor(&self) -> Result<Box<dyn CollectionCursor + '_>, StoreError> {
                self.scans.fetch_add(1, Ordering::Relaxed);
                self.inner.cursor()
            }
            fn owned_cursor(&self) -> Result<Box<dyn CollectionCursor>, StoreError> {
                self.scans.fetch_add(1, Ordering::Relaxed);
                self.inner.owned_cursor()
            }
        }
        let directory = tempfile::tempdir().unwrap();
        let mut runtime = RedDBRuntime::with_options(
            RedDBOptions::persistent(directory.path().join("pins.rdb"))
                .with_memory_budget(32 * 1024 * 1024)
                .with_bounded_disk_residency(true),
        )
        .unwrap();
        drop(runtime.background_tasks.take());
        runtime
            .execute_query("CREATE TABLE append_rows (id INTEGER, payload TEXT)")
            .unwrap();
        runtime
            .execute_query(
                "INSERT INTO append_rows (id, payload) VALUES (1, 'old one'), (2, 'old two')",
            )
            .unwrap();
        runtime.checkpoint().unwrap();
        let store = runtime.db().store();
        let manager = store.get_collection("append_rows").unwrap();
        let root = manager.backing_root_page().unwrap();
        let count = manager.count() as u64;
        let (source, _) = manager.current_backing_overlay().unwrap();
        let scans = Arc::new(AtomicUsize::new(0));
        manager.install_backing(
            Arc::new(CountScans {
                inner: source,
                scans: Arc::clone(&scans),
            }),
            root,
            store.format_version(),
            1024 * 1024,
            count,
        );
        let mut cursor = store.mvcc_reclaim_cursor("append_rows".into()).unwrap();
        assert_eq!(
            store
                .reclaim_mvcc_tick(
                    &mut cursor,
                    &runtime.snapshot_manager(),
                    runtime.mvcc_vacuum_cutoff_xid(),
                    1,
                    1
                )
                .unwrap(),
            0
        );
        assert!(
            !cursor.finished(),
            "maintenance is deliberately paused mid-inventory"
        );
        runtime
            .execute_query("INSERT INTO append_rows (id, payload) VALUES (3, 'new')")
            .unwrap();
        runtime.checkpoint().unwrap();
        assert_eq!(
            scans.load(Ordering::Relaxed),
            0,
            "a paused GC tick must not force live history through full replacement"
        );
        for _ in 0..8 {
            assert_eq!(
                store
                    .reclaim_mvcc_tick(
                        &mut cursor,
                        &runtime.snapshot_manager(),
                        runtime.mvcc_vacuum_cutoff_xid(),
                        1,
                        1
                    )
                    .unwrap(),
                0
            );
            if cursor.finished() {
                break;
            }
        }
        assert!(
            cursor.finished(),
            "resume from the current generation after checkpoint"
        );
        assert_eq!(manager.count(), 3);
        drop(cursor);
    }

    fn fixture() -> RedDBRuntime {
        let mut runtime = RedDBRuntime::with_options(
            RedDBOptions::in_memory().with_memory_budget(2 * 1024 * 1024),
        )
        .expect("bounded runtime");
        drop(runtime.background_tasks.take());
        runtime
            .execute_query("CREATE TABLE pressure_history (id INTEGER)")
            .expect("table");
        runtime
            .vcs_set_versioned("pressure_history", false)
            .expect("no VCS history");
        runtime
            .execute_query("INSERT INTO pressure_history (id) VALUES (1)")
            .expect("seed row");
        runtime
    }

    fn physical_count(runtime: &RedDBRuntime) -> usize {
        runtime
            .db()
            .store()
            .get_collection("pressure_history")
            .expect("manager")
            .count()
    }

    fn collect(runtime: &RedDBRuntime) {
        for _ in 0..64 {
            runtime.try_reclaim_history_tick();
        }
    }

    #[test]
    fn foreground_history_reclamation_waits_for_a_retained_reader() {
        let runtime = fixture();
        let (_snapshot, retention) = runtime.snapshot_manager().fresh_retained_snapshot();
        runtime
            .execute_query("DELETE FROM pressure_history WHERE id = 1")
            .expect("delete");
        collect(&runtime);
        assert_eq!(
            physical_count(&runtime),
            1,
            "old reader still needs the preimage"
        );
        drop(retention);
        collect(&runtime);
        assert_eq!(
            physical_count(&runtime),
            0,
            "released reader permits reclamation"
        );
    }

    #[test]
    fn foreground_history_reclamation_does_not_join_a_deferred_wal_capture() {
        use crate::storage::UnifiedStore;
        struct CaptureGuard;
        impl Drop for CaptureGuard {
            fn drop(&mut self) {
                if UnifiedStore::deferred_store_wal_capture_active() {
                    drop(UnifiedStore::take_deferred_store_wal_capture());
                }
            }
        }
        let runtime = fixture();
        runtime
            .execute_query("DELETE FROM pressure_history WHERE id = 1")
            .expect("delete");
        UnifiedStore::begin_deferred_store_wal_capture();
        let guard = CaptureGuard;
        for _ in 0..64 {
            assert!(!runtime.try_reclaim_history_tick());
        }
        assert_eq!(physical_count(&runtime), 1);
        let actions = UnifiedStore::take_deferred_store_wal_capture();
        assert!(
            actions.is_empty(),
            "physical GC cannot join a caller's rollback journal"
        );
        drop(guard);
        collect(&runtime);
        assert_eq!(physical_count(&runtime), 0);
    }

    #[test]
    fn foreground_history_reclamation_respects_autovacuum_disable() {
        let runtime = fixture();
        runtime
            .execute_query("SET CONFIG runtime.mvcc.autovacuum.enabled = false")
            .expect("disable automatic GC");
        runtime
            .execute_query("DELETE FROM pressure_history WHERE id = 1")
            .expect("delete");
        for _ in 0..64 {
            assert!(!runtime.try_reclaim_history_tick());
        }
        assert_eq!(physical_count(&runtime), 1);
    }

    #[test]
    fn b33_cluster_profile_on_conflict_updates_prune_dead_mvcc_and_keep_sparse_checkpoints() {
        std::thread::Builder::new()
            .name("b33-cluster-mvcc-sparse".into())
            .stack_size(8 * 1024 * 1024)
            .spawn(|| {
                use crate::api::DurabilityMode;
                use crate::storage::profile::StorageDeployPreset;
                use crate::storage::unified::store::{
                    take_republished_collections, RangeCursor, StoreWalCaptureGuard,
                };

                let directory = tempfile::tempdir().expect("tempdir");
                let path = directory.path().join("b33-cluster.rdb");
                let options = RedDBOptions::persistent(&path)
                    .with_memory_budget(64 * 1024 * 1024)
                    .with_durability_mode(DurabilityMode::WalDurableGrouped)
                    .with_storage_profile(StorageDeployPreset::Cluster.selection())
                    .expect("cluster storage profile");

                let mut runtime = RedDBRuntime::with_options(options.clone()).expect("runtime");
                drop(runtime.background_tasks.take());
                runtime
                    .execute_query(
                        "CREATE TABLE kpi_registers (reg_id INTEGER PRIMARY KEY, val BIGINT, note TEXT)",
                    )
                    .expect("create kpi_registers");

                for reg in 1..=12i64 {
                    runtime
                        .execute_query(&format!(
                            "INSERT INTO kpi_registers (reg_id, val, note) VALUES ({reg}, 0, 'init')"
                        ))
                        .expect("seed register");
                }
                // Seed a range cursor row via deferred WAL capture + enqueue_deferred_store_wal_actions.
                let store = runtime.db().store();
                {
                    let _pub = store.vault_publication_lock.lock();
                    let capture = StoreWalCaptureGuard::begin(None);
                    store
                        .stage_range_cursor(
                            "kpi_registers",
                            0,
                            Some(RangeCursor {
                                epoch: 1,
                                term: 1,
                                lsn: 1,
                                tail: None,
                            }),
                        )
                        .expect("seed range cursor");
                    let actions = capture.finish();
                    if let Some((mut pending, raw)) = store
                        .enqueue_deferred_store_wal_actions(actions)
                        .expect("enqueue initial cursor")
                    {
                        drop(_pub);
                        store
                            .complete_grouped_actions(&mut pending, &raw)
                            .expect("complete initial cursor");
                    }
                }
                runtime.checkpoint().expect("baseline checkpoint");
                let _ = take_republished_collections();

                // Hammer 12 registers with 1,200 ON CONFLICT DO UPDATEs + interleaved
                // in-place `stage_range_cursor` updates.
                for round in 1..=100i64 {
                    for reg in 1..=12i64 {
                        runtime
                            .execute_query(&format!(
                                "INSERT INTO kpi_registers (reg_id, val, note) \
                                 VALUES ({reg}, 1, 'r{round}') \
                                 ON CONFLICT (reg_id) DO UPDATE SET val = val + 1, note = EXCLUDED.note"
                            ))
                            .expect("upsert register");
                    }
                    let _pub = store.vault_publication_lock.lock();
                    let capture = StoreWalCaptureGuard::begin(None);
                    store
                        .stage_range_cursor(
                            "kpi_registers",
                            0,
                            Some(RangeCursor {
                                epoch: 1,
                                term: 1,
                                lsn: (round as u64) + 1,
                                tail: None,
                            }),
                        )
                        .expect("update range cursor");
                    let actions = capture.finish();
                    if let Some((mut pending, raw)) = store
                        .enqueue_deferred_store_wal_actions(actions)
                        .expect("enqueue cursor update")
                    {
                        drop(_pub);
                        store
                            .complete_grouped_actions(&mut pending, &raw)
                            .expect("complete cursor update");
                    }
                }

                // Reclaim burst in Cluster profile must shrink dead MVCC history
                // down to the 12 live registers while preserving any active snapshot.
                let (pinned_snap, pinned_guard) =
                    runtime.snapshot_manager().fresh_retained_snapshot();
                let _ = pinned_snap;
                for reg in 1..=12i64 {
                    runtime
                        .execute_query(&format!(
                            "INSERT INTO kpi_registers (reg_id, val, note) \
                             VALUES ({reg}, 1, 'pinned') \
                             ON CONFLICT (reg_id) DO UPDATE SET val = val + 1, note = EXCLUDED.note"
                        ))
                        .expect("upsert while snapshot pinned");
                }
                for _ in 0..8 {
                    runtime.try_reclaim_history_burst();
                }
                let count_while_pinned = store
                    .get_collection("kpi_registers")
                    .expect("kpi_registers")
                    .count();
                assert!(
                    count_while_pinned >= 24 && count_while_pinned <= 64,
                    "expected pre-pin dead versions reclaimed while keeping 24 pinned+live rows, got {count_while_pinned}"
                );

                // Drop the pinned snapshot: remaining 12 superseded versions reclaim cleanly.
                drop(pinned_guard);
                for _ in 0..8 {
                    runtime.try_reclaim_history_burst();
                }
                let count_after_reclaim = store
                    .get_collection("kpi_registers")
                    .expect("kpi_registers")
                    .count();
                assert_eq!(
                    count_after_reclaim, 12,
                    "dead MVCC versions must be pruned down to the 12 live keys in Cluster profile"
                );

                let _ = take_republished_collections();
                runtime.checkpoint().expect("post-upsert checkpoint");
                let republished = take_republished_collections();
                assert!(
                    !republished.iter().any(|entry| {
                        entry.contains("differs from its WAL record")
                            && (entry.starts_with("kpi_registers:")
                                || entry.starts_with("red.cluster.range_cursor:"))
                    }),
                    "B-33 regression: sparse checkpoint fell back due to WAL record mismatch: {republished:?}"
                );
                drop(store);
                drop(runtime);

                // Verify durability after cold reopen.
                let mut reopened = RedDBRuntime::with_options(options).expect("reopen");
                drop(reopened.background_tasks.take());
                let res = reopened
                    .execute_query("SELECT COUNT(*) AS cnt, SUM(val) AS total FROM kpi_registers")
                    .expect("select reopened");
                assert_eq!(res.result.records.len(), 1);
                let row = &res.result.records[0];
                let cnt = row.get("cnt").expect("cnt");
                let total = row.get("total").expect("total");
                assert!(
                    matches!(
                        cnt,
                        reddb_types::Value::Integer(12) | reddb_types::Value::BigInt(12)
                    ),
                    "expected 12 live rows after reopen, got {cnt:?}"
                );
                assert!(
                    matches!(
                        total,
                        reddb_types::Value::Integer(1212) | reddb_types::Value::BigInt(1212)
                    ),
                    "expected SUM(val)=1212 (12 * 101) after reopen, got {total:?}"
                );
            })
            .expect("spawn test thread")
            .join()
            .expect("test thread panicked");
    }

    #[test]
    fn b33_concurrent_grouped_updates_and_checkpoints_never_mismatch_wal_records() {
        std::thread::Builder::new()
            .name("b33-concurrent-wal-proof".into())
            .stack_size(8 * 1024 * 1024)
            .spawn(|| {
                use crate::api::DurabilityMode;
                use crate::storage::unified::store::take_republished_collections;
                use std::sync::atomic::{AtomicBool, Ordering};
                use std::sync::Arc;
                use std::time::Duration;

                let directory = tempfile::tempdir().expect("tempdir");
                let path = directory.path().join("b33-concurrent.rdb");
                let options = RedDBOptions::persistent(&path)
                    .with_memory_budget(64 * 1024 * 1024)
                    .with_bounded_disk_residency(true)
                    .with_durability_mode(DurabilityMode::WalDurableGrouped);

                let mut runtime = RedDBRuntime::with_options(options).expect("runtime");
                drop(runtime.background_tasks.take());
                runtime
                    .execute_query(
                        "CREATE TABLE kpi_hot (reg_id INTEGER PRIMARY KEY, val BIGINT)",
                    )
                    .expect("create kpi_hot");
                for reg in 1..=8i64 {
                    runtime
                        .execute_query(&format!(
                            "INSERT INTO kpi_hot (reg_id, val) VALUES ({reg}, 0)"
                        ))
                        .expect("seed");
                }
                runtime.checkpoint().expect("baseline checkpoint");
                let _ = take_republished_collections();

                let runtime = Arc::new(runtime);
                let stop = Arc::new(AtomicBool::new(false));
                let mut writers = Vec::new();
                for worker in 0..4usize {
                    let rt = Arc::clone(&runtime);
                    writers.push(
                        std::thread::Builder::new()
                            .name(format!("b33-writer-{worker}"))
                            .stack_size(8 * 1024 * 1024)
                            .spawn(move || {
                                for step in 0..40usize {
                                    let reg = ((worker * 2 + (step % 2)) % 8) + 1;
                                    rt.execute_query(&format!(
                                        "INSERT INTO kpi_hot (reg_id, val) VALUES ({reg}, 1) \
                                         ON CONFLICT (reg_id) DO UPDATE SET val = val + 1"
                                    ))
                                    .expect("concurrent upsert");
                                }
                            })
                            .expect("spawn writer"),
                    );
                }

                let ckpt_rt = Arc::clone(&runtime);
                let ckpt_stop = Arc::clone(&stop);
                let checkpointer = std::thread::Builder::new()
                    .name("b33-checkpointer".into())
                    .stack_size(8 * 1024 * 1024)
                    .spawn(move || {
                        let mut mismatches = Vec::new();
                        while !ckpt_stop.load(Ordering::Acquire) {
                            let _ = take_republished_collections();
                            ckpt_rt.checkpoint().expect("concurrent checkpoint");
                            for entry in take_republished_collections() {
                                if entry.contains("differs from its WAL record") {
                                    mismatches.push(entry);
                                }
                            }
                            std::thread::sleep(Duration::from_millis(2));
                        }
                        mismatches
                    })
                    .expect("spawn checkpointer");

                for w in writers {
                    w.join().expect("writer join");
                }
                stop.store(true, Ordering::Release);
                let mismatches = checkpointer.join().expect("checkpointer join");
                assert!(
                    mismatches.is_empty(),
                    "B-33 regression: concurrent grouped updates raced checkpoint WAL proofs: {mismatches:?}"
                );
            })
            .expect("spawn test thread")
            .join()
            .expect("test thread panicked");
    }
}
