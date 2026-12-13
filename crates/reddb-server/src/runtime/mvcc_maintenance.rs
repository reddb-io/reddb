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
}

impl RedDBRuntime {
    /// Foreground pressure and the periodic worker share one paced cursor.
    /// Never wait behind another collector while a mutation holds row locks.
    pub(super) fn try_reclaim_history_tick(&self) -> bool {
        let Some(mut state) = self.inner.mvcc_maintenance.try_lock() else {
            return false;
        };
        self.reclaim_history_tick(&mut state)
    }

    fn reclaim_history_tick(&self, state: &mut MvccMaintenance) -> bool {
        let db = self.db();
        let options = db.options();
        // Replicated profiles need a distributed reader/replica low-water
        // mark before local physical history can be reclaimed automatically.
        if options.read_only
            || options.storage_profile.deploy_profile != DeployProfile::Embedded
            || self.replication_role() != crate::replication::ReplicationRole::Standalone
            || self.inner.lifecycle.phase() != super::lifecycle::Phase::Ready
            || !self.config_bool("runtime.mvcc.autovacuum.enabled", true)
        {
            state.current = None;
            return false;
        }
        // A collector must not append physical GC to an unrelated, possibly
        // aborted DML event capture. The periodic worker can resume this cursor.
        if crate::storage::UnifiedStore::deferred_store_wal_capture_active() {
            return false;
        }
        if state.retry_after.is_some_and(|at| Instant::now() < at) {
            return false;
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
                return false;
            }
            let index = state.after_collection.as_ref().map_or(0, |after| {
                collections.partition_point(|name| name <= after) % collections.len()
            });
            state.current = store.mvcc_reclaim_cursor(collections[index].clone());
        }
        let Some(cursor) = state.current.as_mut() else {
            return false;
        };
        // Native GC retains one leaf and decodes one current row at a time.
        // Charge encoded/decoded workspace before taking the publication fence.
        let _workspace = if store.config().resident_memory_bytes_max.is_some() {
            let Some(reservation) =
                self.try_reserve_query_buffer(store.mvcc_reclaim_read_limit().saturating_mul(2))
            else {
                return false;
            };
            Some(reservation)
        } else {
            None
        };
        let scan_budget = self
            .config_u64("runtime.mvcc.autovacuum.scan_rows_per_tick", 4096)
            .clamp(1, 4096) as usize;
        let reclaim_budget = self
            .config_u64("runtime.mvcc.autovacuum.reclaim_rows_per_tick", 256)
            .clamp(1, 256) as usize;
        let result = store.reclaim_mvcc_tick_with(
            cursor,
            &self.snapshot_manager(),
            |collection| {
                self.mvcc_vacuum_cutoff_xid_for(collection)
                    .map_err(|error| StoreError::Serialization(error.to_string()))
            },
            scan_budget,
            reclaim_budget,
        );
        match result {
            Ok(reclaimed) => {
                state.retry_after = None;
                if reclaimed > 0 {
                    tracing::debug!(collection = %cursor.collection, reclaimed_versions = reclaimed,
                        "paced MVCC history reclamation");
                }
                if cursor.finished() {
                    state.after_collection = Some(cursor.collection.clone());
                    state.current = None;
                }
                true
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
                false
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::runtime::mvcc::set_current_connection_id;
    use crate::storage::unified::segment::CHECKPOINT_MUTATIONS_MAX;
    use crate::storage::unified::store::{
        take_republished_collections, DELTA_CHECKPOINT_ROWS, MAINTENANCE_PACED_FROM_ROWS,
        MAINTENANCE_ROWS_PER_CHECKPOINT,
    };
    use crate::storage::{EntityId, StoreError};
    use crate::{RedDBOptions, RedDBRuntime};
    use reddb_engine::storage::collection_read::{CollectionCursor, CollectionRead, EncodedRecord};
    use reddb_types::Value;
    use std::collections::BTreeMap;
    use std::ops::Range;
    use std::path::Path;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    const CRASH_CHILD: &str = "REDDB_CRASH_BEFORE_CHECKPOINT_PATH";
    const CRASH_TEST: &str = "runtime::mvcc_maintenance::tests::the_first_checkpoint_after_a_crash_writes_the_replayed_rows_not_the_table";

    struct CountBackingReads {
        inner: Arc<dyn CollectionRead + Send + Sync>,
        scans: Arc<AtomicUsize>,
        gets: Arc<AtomicUsize>,
    }

    impl CollectionRead for CountBackingReads {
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

    fn bounded_opts(path: &Path, mb: u64) -> RedDBOptions {
        RedDBOptions::persistent(path)
            .with_memory_budget(mb * 1024 * 1024)
            .with_bounded_disk_residency(true)
    }

    fn open_bounded(path: &Path, mb: u64) -> RedDBRuntime {
        let mut rt = RedDBRuntime::with_options(bounded_opts(path, mb)).expect("runtime");
        drop(rt.background_tasks.take());
        rt
    }

    fn temp_bounded(file: &str, mb: u64) -> (tempfile::TempDir, RedDBRuntime) {
        let dir = tempfile::tempdir().unwrap();
        let rt = open_bounded(&dir.path().join(file), mb);
        (dir, rt)
    }

    fn exec(rt: &RedDBRuntime, sql: &str) -> crate::runtime::RuntimeQueryResult {
        rt.execute_query(sql).unwrap()
    }

    fn count_n(rt: &RedDBRuntime, sql: &str) -> String {
        exec(rt, sql).result.records[0]
            .get("n")
            .unwrap()
            .display_string()
    }

    fn insert_batched(
        rt: &RedDBRuntime,
        table: &str,
        cols: &str,
        range: Range<usize>,
        step: usize,
        row: impl Fn(usize) -> String,
    ) {
        for start in range.clone().step_by(step) {
            let values = (start..(start + step).min(range.end))
                .map(&row)
                .collect::<Vec<_>>()
                .join(",");
            exec(rt, &format!("INSERT INTO {table} ({cols}) VALUES {values}"));
        }
    }

    fn insert_payloads(rt: &RedDBRuntime, table: &str, range: Range<usize>, step: usize) {
        insert_batched(rt, table, "id, payload", range, step, |id| {
            format!("({id}, 'payload-{id}')")
        });
    }

    fn copied_for(prefix: &str) -> Vec<String> {
        take_republished_collections()
            .into_iter()
            .filter(|c| c.starts_with(prefix))
            .collect()
    }

    fn checkpoints_done(rt: &RedDBRuntime) -> u64 {
        rt.inner
            .checkpoint_projection_stats
            .snapshot(0)
            .checkpoints_completed
    }

    fn physical_count(rt: &RedDBRuntime, table: &str) -> usize {
        rt.db()
            .store()
            .get_collection(table)
            .expect("manager")
            .count()
    }

    fn collect_ticks(rt: &RedDBRuntime, ticks: usize) {
        for _ in 0..ticks {
            rt.try_reclaim_history_tick();
        }
    }

    fn sweep_mvcc(
        rt: &RedDBRuntime,
        table: &str,
        max_iters: usize,
        scan: usize,
        reclaim: usize,
    ) -> usize {
        let store = rt.db().store();
        let mut cursor = store.mvcc_reclaim_cursor(table.into()).unwrap();
        let mut reclaimed = 0;
        for _ in 0..max_iters {
            reclaimed += store
                .reclaim_mvcc_tick(
                    &mut cursor,
                    &rt.snapshot_manager(),
                    rt.mvcc_vacuum_cutoff_xid(),
                    scan,
                    reclaim,
                )
                .unwrap();
            if cursor.finished() {
                break;
            }
        }
        assert!(cursor.finished(), "the pass over {table} did not end");
        reclaimed
    }

    /// Reclaim took 512 rows a second. Over a large backlog it changed more
    /// rows between two checkpoints than a delta takes, and every checkpoint
    /// copied the collection again with the writers waiting.
    #[test]
    fn reclaim_takes_a_share_of_each_checkpoint_and_the_checkpoint_stays_a_delta() {
        let (_dir, rt) = temp_bounded("paced.rdb", 64);
        exec(
            &rt,
            "CREATE TABLE paced_rows (id INTEGER PRIMARY KEY, payload TEXT)",
        );
        let rows = MAINTENANCE_PACED_FROM_ROWS as usize + 2 * MAINTENANCE_ROWS_PER_CHECKPOINT + 500;
        insert_payloads(&rt, "paced_rows", 0..rows, 512);
        rt.checkpoint().unwrap();
        exec(&rt, "DELETE FROM paced_rows WHERE id >= 0");
        // The statement changed every row; this checkpoint is the baseline.
        rt.checkpoint().unwrap();

        let manager = rt.db().store().get_collection("paced_rows").unwrap();
        let (mut total, mut paced_periods) = (0, 0);
        for period in 1.. {
            assert!(period <= 12, "reclaim stopped at {total} of {rows} rows");
            let large = manager.count() as u64
                > MAINTENANCE_PACED_FROM_ROWS + MAINTENANCE_ROWS_PER_CHECKPOINT as u64;
            let reclaimed = sweep_mvcc(&rt, "paced_rows", 1_000, 4096, 256);
            total += reclaimed;
            take_republished_collections();
            rt.checkpoint().unwrap();
            if large {
                paced_periods += 1;
                assert_eq!(
                    reclaimed, MAINTENANCE_ROWS_PER_CHECKPOINT,
                    "rows reclaimed from the large table before one checkpoint"
                );
                let copied = copied_for("paced_rows:");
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
        assert_eq!(count_n(&rt, "SELECT COUNT(*) AS n FROM paced_rows"), "0");
    }

    /// A load passes the rows a delta takes long before a checkpoint is due
    /// by time or memory, and that checkpoint then copied the whole table with
    /// every writer waiting.
    #[test]
    fn a_load_into_a_large_table_checkpoints_by_volume_and_never_copies_it() {
        let (_dir, rt) = temp_bounded("loaded.rdb", 64);
        exec(
            &rt,
            "CREATE TABLE loaded (id INTEGER PRIMARY KEY, payload TEXT)",
        );
        let large = MAINTENANCE_PACED_FROM_ROWS as usize + 1_000;
        let step = DELTA_CHECKPOINT_ROWS / 8;
        insert_payloads(&rt, "loaded", 0..large, step);
        rt.checkpoint().unwrap();
        take_republished_collections();

        let total = large + 3 * CHECKPOINT_MUTATIONS_MAX;
        insert_payloads(&rt, "loaded", large..total, step);
        rt.checkpoint().unwrap();
        let copied = copied_for("loaded:");
        assert!(copied.is_empty(), "the load copied the table: {copied:?}");
        assert_eq!(
            count_n(&rt, "SELECT COUNT(*) AS n FROM loaded"),
            total.to_string()
        );
    }

    /// ALTER TABLE ADD COLUMN moves the identity of every index of the
    /// table, and after a restart the published trees still carry the old
    /// one. Every row keeps its key under the new identity: the next
    /// checkpoint applies its delta to those trees and publishes them under
    /// it, instead of copying the table inside the writers' wait.
    #[test]
    fn a_checkpoint_after_add_column_and_a_restart_leaves_a_delta() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("altered.rdb");
        let rows = MAINTENANCE_PACED_FROM_ROWS as usize + 1_000;
        {
            let rt = open_bounded(&path, 64);
            exec(
                &rt,
                "CREATE TABLE altered (id INTEGER PRIMARY KEY, org TEXT, payload TEXT)",
            );
            exec(&rt, "CREATE INDEX altered_org ON altered (org) USING BTREE");
            insert_batched(&rt, "altered", "id, org, payload", 0..rows, 500, |id| {
                format!("({id}, 'org-{}', 'payload-{id}')", id % 50)
            });
            rt.checkpoint().unwrap();
            exec(&rt, "ALTER TABLE altered ADD COLUMN extra TEXT");
            exec(&rt, "UPDATE altered SET payload = 'before' WHERE id < 10");
            rt.checkpoint().unwrap();
        }
        let rt = open_bounded(&path, 64);
        take_republished_collections();
        exec(
            &rt,
            "UPDATE altered SET payload = 'after', extra = 'x', org = 'moved' WHERE id < 20",
        );
        rt.checkpoint().unwrap();
        let copied = copied_for("altered:");
        assert!(
            copied.is_empty(),
            "the checkpoint copied the table: {copied:?}"
        );
        assert_eq!(
            count_n(&rt, "SELECT COUNT(*) AS n FROM altered WHERE org = 'moved'"),
            "20"
        );
        assert_eq!(
            count_n(&rt, "SELECT COUNT(*) AS n FROM altered WHERE org = 'org-7'"),
            (0..rows)
                .filter(|id| id % 50 == 7 && *id >= 20)
                .count()
                .to_string()
        );
        // The trees are published under the current identity: another
        // checkpoint and another restart keep them, still as deltas.
        exec(&rt, "UPDATE altered SET org = 'again' WHERE id < 5");
        rt.checkpoint().unwrap();
        drop(rt);
        let rt = open_bounded(&path, 64);
        take_republished_collections();
        exec(&rt, "UPDATE altered SET payload = 'later' WHERE id < 3");
        rt.checkpoint().unwrap();
        let copied = copied_for("altered:");
        assert!(copied.is_empty(), "after another restart: {copied:?}");
        assert_eq!(
            count_n(&rt, "SELECT COUNT(*) AS n FROM altered WHERE org = 'again'"),
            "5"
        );
        assert_eq!(
            count_n(&rt, "SELECT COUNT(*) AS n FROM altered WHERE org = 'moved'"),
            "15"
        );
    }

    #[test]
    fn a_statement_of_a_few_thousand_rows_still_leaves_a_delta() {
        let (_dir, rt) = temp_bounded("trailing.rdb", 64);
        exec(
            &rt,
            "CREATE TABLE trailing (id INTEGER PRIMARY KEY, payload TEXT)",
        );
        let large = MAINTENANCE_PACED_FROM_ROWS as usize + 1_000;
        insert_payloads(&rt, "trailing", 0..large, 500);
        rt.checkpoint().unwrap();
        take_republished_collections();

        // One statement, so no checkpoint by volume comes before its rows.
        // An update journals the version it replaces and the one it writes.
        let statement = CHECKPOINT_MUTATIONS_MAX * 3 / 8;
        exec(
            &rt,
            &format!("UPDATE trailing SET payload = 'changed' WHERE id < {statement}"),
        );
        rt.checkpoint().unwrap();
        let copied = copied_for("trailing:");
        assert!(
            copied.is_empty(),
            "the statement copied the table: {copied:?}"
        );
        assert_eq!(
            count_n(
                &rt,
                "SELECT COUNT(*) AS n FROM trailing WHERE payload = 'changed'"
            ),
            statement.to_string()
        );
    }

    /// A copy is staged in durable batches so that other statements commit
    /// between them. A checkpoint taken by a caller that holds the publication
    /// lock copies the collection itself, which is the same wait and shorter.
    #[test]
    fn a_checkpoint_under_the_publication_lock_does_not_stage_a_copy() {
        let (_dir, rt) = temp_bounded("held.rdb", 256);
        exec(
            &rt,
            "CREATE TABLE held (id INTEGER PRIMARY KEY, payload TEXT)",
        );
        insert_payloads(
            &rt,
            "held",
            0..(MAINTENANCE_PACED_FROM_ROWS as usize + 1_000),
            500,
        );
        rt.checkpoint().unwrap();
        let rows = CHECKPOINT_MUTATIONS_MAX / 2 + 256;
        let outgrow = |payload: &str| {
            take_republished_collections();
            exec(
                &rt,
                &format!("UPDATE held SET payload = '{payload}' WHERE id < {rows}"),
            );
        };

        outgrow("first");
        rt.checkpoint().unwrap();
        assert_eq!(copied_for("held:"), ["held: copied in staged batches"]);

        outgrow("second");
        {
            let store = rt.inner.db.snapshot().store();
            let _publication = store.vault_publication_lock.lock();
            rt.checkpoint_local().unwrap();
        }
        assert_eq!(
            copied_for("held:"),
            ["held: the mutation journal no longer reaches the previous checkpoint"]
        );
        assert_eq!(
            count_n(
                &rt,
                "SELECT COUNT(*) AS n FROM held WHERE payload = 'second'"
            ),
            rows.to_string()
        );
    }

    /// A table no checkpoint has seen is written whole by its first one, with
    /// every writer waiting, however much was loaded into it meanwhile.
    #[test]
    fn a_new_table_is_first_published_by_volume_once_it_is_large() {
        let (_dir, rt) = temp_bounded("fresh.rdb", 256);
        exec(
            &rt,
            "CREATE TABLE fresh (id INTEGER PRIMARY KEY, payload TEXT)",
        );
        let on_disk = || {
            rt.db()
                .store()
                .get_collection("fresh")
                .unwrap()
                .backing_root_page()
                .unwrap_or(0)
                != 0
        };
        let large = MAINTENANCE_PACED_FROM_ROWS as usize;
        insert_payloads(&rt, "fresh", 0..(large - 1_000), 500);
        assert!(!on_disk(), "a small table waits for the schedule");
        insert_payloads(&rt, "fresh", (large - 1_000)..(large + 2_000), 500);
        assert!(
            on_disk(),
            "no checkpoint published the table once it was large"
        );

        take_republished_collections();
        insert_payloads(&rt, "fresh", (large + 2_000)..(2 * large), 500);
        rt.checkpoint().unwrap();
        let copied = copied_for("fresh:");
        assert!(copied.is_empty(), "the load copied the table: {copied:?}");
        assert_eq!(
            count_n(&rt, "SELECT COUNT(*) AS n FROM fresh"),
            (2 * large).to_string()
        );
    }

    /// A checkpoint is due by volume before a statement, not between its chunks.
    #[test]
    fn a_statement_does_not_checkpoint_by_volume_between_its_own_chunks() {
        let (_dir, rt) = temp_bounded("swept.rdb", 256);
        exec(
            &rt,
            "CREATE TABLE swept (id INTEGER PRIMARY KEY, grp INTEGER)",
        );
        let rows = MAINTENANCE_PACED_FROM_ROWS as usize + 2_000;
        insert_batched(&rt, "swept", "id, grp", 0..rows, 500, |id| {
            format!("({id}, 0)")
        });
        rt.checkpoint().unwrap();
        let before = checkpoints_done(&rt);
        let changed = exec(&rt, "UPDATE swept SET grp = 1 WHERE id < 12000").affected_rows;
        assert_eq!(changed, 12_000);
        assert_eq!(
            checkpoints_done(&rt) - before,
            0,
            "the statement took checkpoints between its own chunks"
        );
        assert_eq!(
            count_n(&rt, "SELECT COUNT(*) AS n FROM swept WHERE grp = 1"),
            "12000"
        );
    }

    /// A checkpoint by volume is deferred while a scan holds the table so it
    /// does not fall back to copying the table with writers waiting.
    #[test]
    fn a_checkpoint_by_volume_is_not_taken_while_a_reader_holds_the_table() {
        let (_dir, rt) = temp_bounded("scanned.rdb", 256);
        exec(
            &rt,
            "CREATE TABLE scanned (id INTEGER PRIMARY KEY, payload TEXT)",
        );
        let large = MAINTENANCE_PACED_FROM_ROWS as usize + 1_000;
        insert_payloads(&rt, "scanned", 0..large, 500);
        rt.checkpoint().unwrap();
        take_republished_collections();

        let reader = rt
            .inner
            .db
            .snapshot()
            .store()
            .get_collection("scanned")
            .unwrap()
            .checkpoint_backing_view(usize::MAX)
            .expect("the table has rows on disk");
        let before = checkpoints_done(&rt);
        let more = large + DELTA_CHECKPOINT_ROWS + 1_000;
        insert_payloads(&rt, "scanned", large..more, 500);
        assert_eq!(
            checkpoints_done(&rt) - before,
            0,
            "a checkpoint was taken under the scan"
        );
        assert_eq!(copied_for("scanned:"), Vec::<String>::new());

        drop(reader);
        insert_payloads(&rt, "scanned", more..(more + 500), 500);
        assert!(
            checkpoints_done(&rt) - before >= 1,
            "no checkpoint once the scan ended"
        );
        assert_eq!(copied_for("scanned:"), Vec::<String>::new());
        assert_eq!(
            count_n(&rt, "SELECT COUNT(*) AS n FROM scanned"),
            (more + 500).to_string()
        );
    }

    /// On a table too large to copy in a delta's time, a large statement takes
    /// deltas between its chunks instead of forcing a full copy later.
    #[test]
    fn a_statement_on_a_table_too_large_to_copy_checkpoints_between_its_chunks() {
        let (_dir, rt) = temp_bounded("wide.rdb", 256);
        exec(
            &rt,
            "CREATE TABLE wide (id INTEGER PRIMARY KEY, grp INTEGER)",
        );
        let rows = 2 * MAINTENANCE_PACED_FROM_ROWS as usize + 500;
        insert_batched(&rt, "wide", "id, grp", 0..rows, 500, |id| {
            format!("({id}, 0)")
        });
        rt.checkpoint().unwrap();
        take_republished_collections();
        let before = checkpoints_done(&rt);
        let changed = exec(&rt, "UPDATE wide SET grp = 1 WHERE id < 7000").affected_rows;
        assert_eq!(changed, 7_000);
        assert!(
            checkpoints_done(&rt) - before >= 1,
            "the statement took no checkpoint between its chunks"
        );
        rt.checkpoint().unwrap();
        let copied = copied_for("wide:");
        assert!(
            copied.is_empty(),
            "the statement copied the table: {copied:?}"
        );
        assert_eq!(
            count_n(&rt, "SELECT COUNT(*) AS n FROM wide WHERE grp = 1"),
            "7000"
        );
    }

    #[test]
    fn a_commit_walks_each_collection_it_wrote_once() {
        use crate::runtime::mvcc_lifecycle::COMMIT_CONFLICT_WALKS;
        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
        for table in ["ledger", "audit"] {
            exec(
                &rt,
                &format!("CREATE TABLE {table} (id INTEGER PRIMARY KEY, grp INTEGER)"),
            );
            insert_batched(&rt, table, "id, grp", 0..600, 600, |id| {
                format!("({id}, 0)")
            });
        }
        let walks = || COMMIT_CONFLICT_WALKS.with(|w| w.get());

        set_current_connection_id(41);
        exec(&rt, "BEGIN");
        exec(&rt, "UPDATE ledger SET grp = 1 WHERE id < 300");
        exec(&rt, "DELETE FROM ledger WHERE id >= 500");
        exec(&rt, "UPDATE audit SET grp = 1 WHERE id < 100");
        let before = walks();
        exec(&rt, "COMMIT");
        assert_eq!(walks() - before, 2, "one walk for each written table");
        set_current_connection_id(42);
        assert_eq!(
            count_n(&rt, "SELECT COUNT(*) AS n FROM ledger WHERE grp = 1"),
            "300"
        );
        assert_eq!(count_n(&rt, "SELECT COUNT(*) AS n FROM ledger"), "500");
        assert_eq!(
            count_n(&rt, "SELECT COUNT(*) AS n FROM audit WHERE grp = 1"),
            "100"
        );

        // Concurrent write conflict still fails commit whichever wrote first.
        set_current_connection_id(43);
        exec(&rt, "BEGIN");
        exec(&rt, "UPDATE ledger SET grp = 7 WHERE id = 10");
        set_current_connection_id(44);
        exec(&rt, "BEGIN");
        let second = rt.execute_query("UPDATE ledger SET grp = 8 WHERE id = 10");
        set_current_connection_id(43);
        exec(&rt, "COMMIT");
        set_current_connection_id(44);
        let lost = match second {
            Err(error) => Some(error.to_string()),
            Ok(_) => rt.execute_query("COMMIT").err().map(|e| e.to_string()),
        };
        let _ = rt.execute_query("ROLLBACK");
        assert!(
            lost.as_deref().is_some_and(|e| e.contains("conflict")),
            "the second writer of a row was not refused: {lost:?}"
        );
        set_current_connection_id(42);
        assert_eq!(
            count_n(&rt, "SELECT COUNT(*) AS n FROM ledger WHERE grp = 7"),
            "1"
        );
        assert_eq!(
            count_n(&rt, "SELECT COUNT(*) AS n FROM ledger WHERE grp = 8"),
            "0"
        );
    }

    #[test]
    fn an_open_transaction_does_not_make_the_checkpoint_copy_its_table() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("pending.rdb");
        let rt = open_bounded(&path, 256);
        exec(
            &rt,
            "CREATE TABLE wide (id INTEGER PRIMARY KEY, grp INTEGER, tag TEXT)",
        );
        exec(&rt, "CREATE INDEX wide_grp ON wide (grp)");
        let rows = 4_000;
        insert_batched(&rt, "wide", "id, grp, tag", 0..rows, 500, |id| {
            format!("({id}, {}, 't{}')", id % 5, id % 3)
        });
        rt.checkpoint().unwrap();
        take_republished_collections();
        let mut model: BTreeMap<i64, i64> = (0..rows as i64).map(|id| (id, id % 5)).collect();
        let check = |rt: &RedDBRuntime, model: &BTreeMap<i64, i64>, phase: &str| {
            let integer = |value: Option<&Value>| match value {
                Some(Value::Integer(n)) => *n,
                Some(Value::UnsignedInteger(n)) => *n as i64,
                other => panic!("{phase}: expected an integer, got {other:?}"),
            };
            let walked = exec(rt, "SELECT id, grp FROM wide")
                .result
                .records
                .iter()
                .map(|r| (integer(r.get("id")), integer(r.get("grp"))))
                .collect::<BTreeMap<_, _>>();
            assert_eq!(&walked, model, "{phase}: the rows");
            for grp in [0, 1, 2, 3, 4, 7, 9] {
                let mut indexed = exec(rt, &format!("SELECT id FROM wide WHERE grp = {grp}"))
                    .result
                    .records
                    .iter()
                    .map(|r| integer(r.get("id")))
                    .collect::<Vec<_>>();
                indexed.sort_unstable();
                let expected: Vec<_> = model
                    .iter()
                    .filter(|(_, g)| **g == grp)
                    .map(|(id, _)| *id)
                    .collect();
                assert_eq!(
                    indexed, expected,
                    "{phase}: the rows of group {grp} by index"
                );
            }
            for id in [5, 105, 205, 305, 405] {
                let found = exec(rt, &format!("SELECT grp FROM wide WHERE id = {id}"))
                    .result
                    .records
                    .first()
                    .map(|r| integer(r.get("grp")));
                assert_eq!(found, model.get(&id).copied(), "{phase}: row {id} by key");
            }
        };

        set_current_connection_id(51);
        exec(&rt, "BEGIN");
        exec(&rt, "UPDATE wide SET grp = 7 WHERE id < 50");
        exec(&rt, "DELETE FROM wide WHERE id >= 100 AND id < 110");
        set_current_connection_id(52);
        exec(&rt, "UPDATE wide SET grp = 3 WHERE id >= 200 AND id < 220");
        for id in 200..220 {
            model.insert(id, 3);
        }
        rt.checkpoint().unwrap();
        assert_eq!(
            copied_for("wide:"),
            Vec::<String>::new(),
            "first checkpoint beside the transaction"
        );
        check(&rt, &model, "transaction open");
        exec(&rt, "UPDATE wide SET grp = 4 WHERE id = 300");
        model.insert(300, 4);
        rt.checkpoint().unwrap();
        assert_eq!(
            copied_for("wide:"),
            Vec::<String>::new(),
            "second checkpoint beside the transaction"
        );
        check(&rt, &model, "transaction still open");

        set_current_connection_id(51);
        exec(&rt, "COMMIT");
        for id in 0..50 {
            model.insert(id, 7);
        }
        for id in 100..110 {
            model.remove(&id);
        }
        set_current_connection_id(52);
        check(&rt, &model, "committed, before the checkpoint");
        rt.checkpoint().unwrap();
        assert_eq!(
            copied_for("wide:"),
            Vec::<String>::new(),
            "checkpoint after the commit"
        );
        check(&rt, &model, "committed");

        set_current_connection_id(53);
        exec(&rt, "BEGIN");
        exec(&rt, "UPDATE wide SET grp = 9 WHERE id >= 400 AND id < 440");
        exec(&rt, "DELETE FROM wide WHERE id >= 500 AND id < 505");
        set_current_connection_id(52);
        rt.checkpoint().unwrap();
        assert_eq!(
            copied_for("wide:"),
            Vec::<String>::new(),
            "checkpoint beside the second transaction"
        );
        set_current_connection_id(53);
        exec(&rt, "ROLLBACK");
        set_current_connection_id(52);
        rt.checkpoint().unwrap();
        assert_eq!(
            copied_for("wide:"),
            Vec::<String>::new(),
            "checkpoint after the rollback"
        );
        check(&rt, &model, "rolled back");

        drop(rt);
        let rt = open_bounded(&path, 256);
        check(&rt, &model, "after a restart");
    }

    fn deferral_runtime(dir: &tempfile::TempDir) -> RedDBRuntime {
        let rt = open_bounded(&dir.path().join("deferral.rdb"), 256);
        exec(
            &rt,
            "CREATE TABLE wide (id INTEGER PRIMARY KEY, grp INTEGER)",
        );
        exec(&rt, "CREATE INDEX wide_grp ON wide (grp)");
        insert_batched(&rt, "wide", "id, grp", 0..6_000, 500, |id| {
            format!("({id}, {})", id % 5)
        });
        rt
    }

    /// The rows of group `grp` by a walk of the table, by its index, and the
    /// group of row `id` by its key.
    fn groups_by_walk_index_and_key(
        rt: &RedDBRuntime,
        grp: i64,
        id: i64,
    ) -> (usize, usize, Option<String>) {
        let walked = exec(rt, "SELECT id, grp FROM wide")
            .result
            .records
            .iter()
            .filter(|r| r.get("grp").map(|v| v.display_string()) == Some(grp.to_string()))
            .count();
        let indexed = exec(rt, &format!("SELECT id FROM wide WHERE grp = {grp}"))
            .result
            .records
            .len();
        let by_key = exec(rt, &format!("SELECT grp FROM wide WHERE id = {id}"))
            .result
            .records
            .first()
            .and_then(|r| r.get("grp").map(|v| v.display_string()));
        (walked, indexed, by_key)
    }

    #[test]
    fn a_table_whose_first_checkpoint_meets_an_open_transaction_keeps_its_indexes() {
        let dir = tempfile::tempdir().unwrap();
        let rt = deferral_runtime(&dir);
        set_current_connection_id(81);
        exec(&rt, "BEGIN");
        exec(&rt, "UPDATE wide SET grp = 7 WHERE id < 400");
        set_current_connection_id(82);
        rt.checkpoint().unwrap();
        exec(&rt, "UPDATE wide SET grp = 3 WHERE id = 5000");
        rt.checkpoint().unwrap();
        set_current_connection_id(81);
        exec(&rt, "COMMIT");
        set_current_connection_id(82);
        assert_eq!(
            groups_by_walk_index_and_key(&rt, 7, 10),
            (400, 400, Some("7".to_string())),
            "committed, before the checkpoint"
        );
        rt.checkpoint().unwrap();
        assert_eq!(
            groups_by_walk_index_and_key(&rt, 7, 10),
            (400, 400, Some("7".to_string())),
            "after the checkpoint that publishes them"
        );
        rt.checkpoint().unwrap();
        assert_eq!(
            groups_by_walk_index_and_key(&rt, 3, 5000),
            (1121, 1121, Some("3".to_string())),
            "the other connection's rows"
        );
    }

    /// A process killed while it writes the WAL during a checkpoint leaves the
    /// file ending inside a frame. The store must open with every committed row.
    #[test]
    fn a_checkpoint_whose_wal_write_is_torn_leaves_a_store_that_opens() {
        const CHILD_PATH: &str = "REDDB_TEST_TORN_CHECKPOINT_WAL_PATH";
        const CHILD_BYTES: &str = "REDDB_TEST_TORN_CHECKPOINT_WAL_BYTES";
        let pad = "x".repeat(400);
        if let Some(path) = std::env::var_os(CHILD_PATH) {
            let rt = open_bounded(Path::new(&path), 256);
            exec(&rt, "CREATE TABLE torn (id INTEGER PRIMARY KEY, v TEXT)");
            exec(&rt, "CREATE INDEX torn_v ON torn (v) USING BTREE");
            insert_batched(&rt, "torn", "id, v", 0..2_000, 500, |id| {
                format!("({id}, 'row-{id}-{pad}')")
            });
            rt.checkpoint().unwrap();
            exec(&rt, "UPDATE torn SET v = 'changed' WHERE id % 7 = 0");
            insert_batched(&rt, "torn", "id, v", 2_000..2_050, 50, |id| {
                format!("({id}, 'row-{id}-{pad}')")
            });
            let bytes = std::env::var(CHILD_BYTES).unwrap().parse().unwrap();
            rt.db().store().test_fail_wal_flush_after(bytes);
            let outcome = rt.checkpoint();
            eprintln!("TORN checkpoint after {bytes} bytes: {outcome:?}");
            std::process::exit(73);
        }
        let mut torn_kinds = std::collections::BTreeSet::new();
        for bytes in [
            0usize, 17, 200, 3_000, 12_000, 30_000, 60_000, 120_000, 250_000,
        ] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("torn.rdb");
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
            let recovered =
                RedDBRuntime::with_options(bounded_opts(&path, 256)).unwrap_or_else(|error| {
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
            assert_eq!(
                count_n(&recovered, "SELECT COUNT(*) AS n FROM torn"),
                "2050",
                "torn after {bytes} bytes"
            );
            assert_eq!(
                count_n(
                    &recovered,
                    "SELECT COUNT(*) AS n FROM torn WHERE v = 'changed'"
                ),
                "286",
                "torn after {bytes} bytes"
            );
            recovered.checkpoint().unwrap();
            drop(recovered);
            let reopened = open_bounded(&path, 256);
            assert_eq!(
                count_n(&reopened, "SELECT COUNT(*) AS n FROM torn"),
                "2050",
                "reopened after {bytes} bytes"
            );
        }
        assert!(
            torn_kinds.contains(&(reddb_file::MainWalRecordType::FullPageImage as u8)),
            "no tear landed in a page image: {torn_kinds:?}"
        );
    }

    #[test]
    fn a_checkpoint_waits_for_a_scan_before_it_holds_writers() {
        let (_dir, rt) = temp_bounded("awaited.rdb", 256);
        exec(
            &rt,
            "CREATE TABLE awaited (id INTEGER PRIMARY KEY, payload TEXT)",
        );
        let large = MAINTENANCE_PACED_FROM_ROWS as usize + 1_000;
        insert_payloads(&rt, "awaited", 0..large, 500);
        rt.checkpoint().unwrap();
        take_republished_collections();
        insert_payloads(&rt, "awaited", large..(large + 500), 500);

        let reader = rt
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
        rt.checkpoint().unwrap();
        let waited = started.elapsed();
        scanning.join().unwrap();
        assert!(
            waited >= scan,
            "the checkpoint did not wait for the scan: {waited:?}"
        );
        let copied = copied_for("awaited:");
        assert!(
            copied.is_empty(),
            "the checkpoint copied the table: {copied:?}"
        );
        assert_eq!(
            count_n(&rt, "SELECT COUNT(*) AS n FROM awaited"),
            (large + 500).to_string()
        );
    }

    /// Recovery retains WAL images for replayed rows so the first checkpoint
    /// after a crash writes a delta rather than copying the whole table.
    #[test]
    fn the_first_checkpoint_after_a_crash_writes_the_replayed_rows_not_the_table() {
        if let Some(path) = std::env::var_os(CRASH_CHILD) {
            let rt = open_bounded(Path::new(&path), 256);
            insert_payloads(&rt, "crashed", 6_000..8_000, 500);
            std::process::exit(0);
        }
        for torn in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("crashed.rdb");
            {
                let rt = open_bounded(&path, 256);
                exec(
                    &rt,
                    "CREATE TABLE crashed (id INTEGER PRIMARY KEY, payload TEXT)",
                );
                insert_payloads(&rt, "crashed", 0..6_000, 500);
                rt.checkpoint().unwrap();
            }
            let status = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", CRASH_TEST, "--nocapture"])
                .env(CRASH_CHILD, &path)
                .status()
                .unwrap();
            assert!(status.success(), "writer child failed: {status}");
            if torn {
                let wal = reddb_file::layout::unified_wal_path(&path);
                let mut records = crate::storage::wal::WalReader::open(&wal).unwrap().iter();
                for record in records.by_ref() {
                    record.expect("complete WAL before injecting a torn write");
                }
                // Cut the last frame, not the zero-filled reserve after the logical end.
                let end = records.next_record_lsn();
                drop(records);
                let file = std::fs::OpenOptions::new().write(true).open(&wal).unwrap();
                file.set_len(end - 7).unwrap();
            }
            let rows = {
                let rt = open_bounded(&path, 256);
                let rows = count_n(&rt, "SELECT COUNT(*) AS n FROM crashed");
                assert_eq!(rows, if torn { "7500" } else { "8000" });
                take_republished_collections();
                rt.checkpoint().unwrap();
                let copied = copied_for("crashed:");
                assert!(
                    copied.is_empty(),
                    "the checkpoint after the crash copied the table (torn={torn}): {copied:?}"
                );
                assert_eq!(count_n(&rt, "SELECT COUNT(*) AS n FROM crashed"), rows);
                rows
            };
            assert_eq!(
                count_n(
                    &open_bounded(&path, 256),
                    "SELECT COUNT(*) AS n FROM crashed"
                ),
                rows
            );
        }
    }

    #[cfg(unix)]
    #[test]
    fn constant_live_data_churn_reuses_pages_after_cold_gc() {
        use std::os::unix::fs::MetadataExt;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("churn.rdb");
        let rt = open_bounded(&path, 32);
        exec(
            &rt,
            "CREATE TABLE churn_rows (id INTEGER PRIMARY KEY, payload TEXT)",
        );
        let payload = |generation: usize, id: usize| {
            let mut state = (generation * 32 + id) as u64 + 1;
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
        let (mut warmup_allocated, mut peak_after_warmup) = (0, 0);
        for generation in 0..120 {
            for start in (0..32).step_by(8) {
                exec(
                    &rt,
                    &format!(
                        "DELETE FROM churn_rows WHERE id >= {start} AND id < {}",
                        start + 8
                    ),
                );
            }
            insert_batched(&rt, "churn_rows", "id, payload", 0..32, 8, |id| {
                format!("({id}, '{}')", payload(generation, id))
            });
            rt.checkpoint().unwrap();
            let store = rt.db().store();
            let mut cursor = store.mvcc_reclaim_cursor("churn_rows".into()).unwrap();
            let mut reclaimed = 0;
            for _ in 0..128 {
                let count = store
                    .reclaim_mvcc_tick(
                        &mut cursor,
                        &rt.snapshot_manager(),
                        rt.mvcc_vacuum_cutoff_xid(),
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
            rt.checkpoint().unwrap();
            assert_eq!(count_n(&rt, "SELECT COUNT(*) AS n FROM churn_rows"), "32");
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
        drop(rt);
        let rt = RedDBRuntime::with_options(bounded_opts(&path, 32)).unwrap();
        for id in 0..32 {
            let result = exec(
                &rt,
                &format!("SELECT payload FROM churn_rows WHERE id = {id}"),
            );
            assert_eq!(result.result.records.len(), 1);
            assert_eq!(
                result.result.records[0].get("payload"),
                Some(&Value::text(payload(119, id).as_str()))
            );
        }
    }

    /// #2895: heartbeat-style `UPDATE ... WHERE id = $1` on a TEXT primary
    /// key must not retain every superseded version.
    #[test]
    fn repeated_pk_updates_reclaim_superseded_versions() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("heartbeat.rdb");
        let mut rt = open_bounded(&path, 32);
        exec(
            &rt,
            "CREATE MIGRATION heartbeats_v1 AS CREATE TABLE heartbeats \
             (id TEXT PRIMARY KEY, observed_at INTEGER, owner TEXT)",
        );
        exec(&rt, "APPLY MIGRATION heartbeats_v1");
        exec(
            &rt,
            "INSERT INTO heartbeats (id, observed_at, owner) VALUES ('node-a', 0, 'w0')",
        );

        const UPDATES: usize = 2000;
        let mut peak = 0;
        for generation in 1..=UPDATES {
            rt.execute_query_with_params(
                "UPDATE heartbeats SET observed_at = $1, owner = $2 WHERE id = $3",
                &[
                    Value::Integer(generation as i64),
                    Value::text(format!("w{generation}")),
                    Value::text("node-a"),
                ],
            )
            .unwrap();
            collect_ticks(&rt, 16);
            if generation % 500 == 0 {
                rt.checkpoint().unwrap();
                collect_ticks(&rt, 16);
            }
            if generation == UPDATES / 2 {
                drop(rt);
                rt = open_bounded(&path, 32);
            }
            peak = peak.max(physical_count(&rt, "heartbeats"));
            assert!(
                peak <= 64,
                "superseded versions accumulated after {generation} updates: \
                 {peak} physical versions for one live row"
            );
        }
        rt.checkpoint().unwrap();
        collect_ticks(&rt, 16);
        assert_eq!(count_n(&rt, "SELECT COUNT(*) AS n FROM heartbeats"), "1");
        let retained: usize = exec(
            &rt,
            "SELECT entities FROM red.collections WHERE name = 'heartbeats'",
        )
        .result
        .records[0]
            .get("entities")
            .unwrap()
            .display_string()
            .parse()
            .unwrap();
        eprintln!(
            "updates={UPDATES} peak_physical={peak} retained_physical={} reported_entities={retained}",
            physical_count(&rt, "heartbeats")
        );
        assert!(
            retained <= 4,
            "SHOW COLLECTIONS reports {retained} entities for one live row"
        );
        let point = rt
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
        assert_eq!(
            exec(&rt, "SELECT id, observed_at FROM heartbeats")
                .result
                .records
                .len(),
            1,
            "full scan"
        );
        drop(rt);
        let rt = open_bounded(&path, 32);
        assert_eq!(
            exec(
                &rt,
                "SELECT id, observed_at FROM heartbeats WHERE id = 'node-a'"
            )
            .result
            .records
            .len(),
            1,
            "PK lookup after reopen"
        );
        assert_eq!(
            exec(&rt, "SELECT id, observed_at FROM heartbeats")
                .result
                .records
                .len(),
            1,
            "full scan after reopen"
        );
    }

    /// #2895: after heavy churn of one key, an indexed `WHERE id = $1` reads
    /// O(1) entries and EXPLAIN does not estimate the whole collection.
    #[test]
    fn indexed_pk_lookup_stays_bounded_under_update_churn() {
        const LIVE_ROWS: usize = 50;
        const UPDATES: i64 = 300;
        let (_dir, rt) = temp_bounded("lookup.rdb", 32);
        exec(
            &rt,
            "CREATE MIGRATION windows_v1 AS CREATE TABLE windows \
             (id TEXT PRIMARY KEY, observed_at INTEGER)",
        );
        exec(&rt, "APPLY MIGRATION windows_v1");
        insert_batched(
            &rt,
            "windows",
            "id, observed_at",
            0..LIVE_ROWS,
            LIVE_ROWS,
            |key| format!("('k{key}', 0)"),
        );
        rt.checkpoint().unwrap();
        for generation in 1..=UPDATES {
            rt.execute_query_with_params(
                "UPDATE windows SET observed_at = $1 WHERE id = $2",
                &[Value::Integer(generation), Value::text("k0")],
            )
            .unwrap();
            collect_ticks(&rt, 16);
        }
        rt.checkpoint().unwrap();
        collect_ticks(&rt, 16);
        let store = rt.db().store();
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
            Arc::new(CountBackingReads {
                inner: Arc::clone(&source),
                scans: Arc::clone(&scans),
                gets: Arc::clone(&gets),
            }),
            root,
            store.format_version(),
            1024 * 1024,
            count,
        );
        let point = rt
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
        let explain = exec(
            &rt,
            "EXPLAIN SELECT observed_at FROM windows WHERE id = 'k0'",
        );
        let seek = explain
            .result
            .records
            .iter()
            .find(|r| matches!(r.get("op"), Some(Value::Text(op)) if op.as_ref() == "index_seek"))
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
        let (_dir, rt) = temp_bounded("pins.rdb", 32);
        for table in ["plain", "tracked"] {
            exec(
                &rt,
                &format!("CREATE TABLE {table} (id TEXT PRIMARY KEY, v INTEGER)"),
            );
        }
        rt.vcs_set_versioned("tracked", true).unwrap();
        for table in ["plain", "tracked"] {
            exec(&rt, &format!("INSERT INTO {table} (id, v) VALUES ('a', 1)"));
        }
        let commit = rt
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
        let (_, reader) = rt.snapshot_manager().fresh_retained_snapshot();
        for table in ["plain", "tracked"] {
            exec(&rt, &format!("UPDATE {table} SET v = 2 WHERE id = 'a'"));
        }
        collect_ticks(&rt, 256);
        assert_eq!(
            physical_count(&rt, "plain"),
            2,
            "an open reader keeps the preimage"
        );
        assert_eq!(physical_count(&rt, "tracked"), 2);
        drop(reader);
        collect_ticks(&rt, 256);
        assert_eq!(
            physical_count(&rt, "plain"),
            1,
            "no AS OF read can address this history"
        );
        assert_eq!(
            physical_count(&rt, "tracked"),
            2,
            "the commit still reads its version"
        );
        let historical = exec(
            &rt,
            &format!(
                "SELECT v FROM tracked AS OF COMMIT '{}' WHERE id = 'a'",
                commit.hash
            ),
        );
        assert_eq!(historical.result.records.len(), 1);
        assert_eq!(
            historical.result.records[0].get("v"),
            Some(&Value::Integer(1))
        );
        let current = exec(&rt, "SELECT v FROM plain WHERE id = 'a'");
        assert_eq!(current.result.records.len(), 1);
        assert_eq!(current.result.records[0].get("v"), Some(&Value::Integer(2)));
    }

    #[test]
    fn cold_history_reclamation_waits_for_a_retained_reader() {
        let (_dir, rt) = temp_bounded("reader.rdb", 32);
        exec(&rt, "CREATE TABLE cold_history (id INTEGER)");
        exec(&rt, "INSERT INTO cold_history (id) VALUES (1)");
        let (_, retention) = rt.snapshot_manager().fresh_retained_snapshot();
        exec(&rt, "DELETE FROM cold_history WHERE id = 1");
        rt.checkpoint().unwrap();
        let manager = rt.db().store().get_collection("cold_history").unwrap();
        assert!(manager.has_backing());
        assert_eq!(sweep_mvcc(&rt, "cold_history", 8, 1, 1), 0);
        assert_eq!(
            manager.count(),
            1,
            "old reader still needs the cold preimage"
        );
        drop(retention);
        assert_eq!(sweep_mvcc(&rt, "cold_history", 8, 1, 1), 1);
        assert_eq!(manager.count(), 0);
    }

    #[test]
    fn cold_gc_skips_live_payloads_using_the_visibility_projection() {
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
        let (_dir, rt) = temp_bounded("inventory.rdb", 32);
        exec(&rt, "CREATE TABLE live_rows (id INTEGER, payload TEXT)");
        exec(
            &rt,
            "INSERT INTO live_rows (id, payload) VALUES (1, 'retained')",
        );
        rt.checkpoint().unwrap();
        let store = rt.db().store();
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
        assert_eq!(sweep_mvcc(&rt, "live_rows", 8, 1, 1), 0);
        assert_eq!(manager.count(), 1);
        manager.install_backing(source, root, store.format_version(), 1024, count);
    }

    #[test]
    fn paused_cold_gc_does_not_force_a_checkpoint_to_copy_live_history() {
        let (_dir, rt) = temp_bounded("pins.rdb", 32);
        exec(&rt, "CREATE TABLE append_rows (id INTEGER, payload TEXT)");
        exec(
            &rt,
            "INSERT INTO append_rows (id, payload) VALUES (1, 'old one'), (2, 'old two')",
        );
        rt.checkpoint().unwrap();
        let store = rt.db().store();
        let manager = store.get_collection("append_rows").unwrap();
        let root = manager.backing_root_page().unwrap();
        let count = manager.count() as u64;
        let (source, _) = manager.current_backing_overlay().unwrap();
        let scans = Arc::new(AtomicUsize::new(0));
        manager.install_backing(
            Arc::new(CountBackingReads {
                inner: source,
                scans: Arc::clone(&scans),
                gets: Arc::new(AtomicUsize::new(0)),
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
                    &rt.snapshot_manager(),
                    rt.mvcc_vacuum_cutoff_xid(),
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
        exec(
            &rt,
            "INSERT INTO append_rows (id, payload) VALUES (3, 'new')",
        );
        rt.checkpoint().unwrap();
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
                        &rt.snapshot_manager(),
                        rt.mvcc_vacuum_cutoff_xid(),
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
    }

    fn pressure_fixture() -> RedDBRuntime {
        let mut rt = RedDBRuntime::with_options(
            RedDBOptions::in_memory().with_memory_budget(2 * 1024 * 1024),
        )
        .expect("bounded runtime");
        drop(rt.background_tasks.take());
        exec(&rt, "CREATE TABLE pressure_history (id INTEGER)");
        rt.vcs_set_versioned("pressure_history", false)
            .expect("no VCS history");
        exec(&rt, "INSERT INTO pressure_history (id) VALUES (1)");
        rt
    }

    #[test]
    fn foreground_history_reclamation_waits_for_a_retained_reader() {
        let rt = pressure_fixture();
        let (_snapshot, retention) = rt.snapshot_manager().fresh_retained_snapshot();
        exec(&rt, "DELETE FROM pressure_history WHERE id = 1");
        collect_ticks(&rt, 64);
        assert_eq!(
            physical_count(&rt, "pressure_history"),
            1,
            "old reader still needs the preimage"
        );
        drop(retention);
        collect_ticks(&rt, 64);
        assert_eq!(
            physical_count(&rt, "pressure_history"),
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
        let rt = pressure_fixture();
        exec(&rt, "DELETE FROM pressure_history WHERE id = 1");
        UnifiedStore::begin_deferred_store_wal_capture();
        let guard = CaptureGuard;
        for _ in 0..64 {
            assert!(!rt.try_reclaim_history_tick());
        }
        assert_eq!(physical_count(&rt, "pressure_history"), 1);
        let actions = UnifiedStore::take_deferred_store_wal_capture();
        assert!(
            actions.is_empty(),
            "physical GC cannot join a caller's rollback journal"
        );
        drop(guard);
        collect_ticks(&rt, 64);
        assert_eq!(physical_count(&rt, "pressure_history"), 0);
    }

    #[test]
    fn foreground_history_reclamation_respects_autovacuum_disable() {
        let rt = pressure_fixture();
        exec(&rt, "SET CONFIG runtime.mvcc.autovacuum.enabled = false");
        exec(&rt, "DELETE FROM pressure_history WHERE id = 1");
        for _ in 0..64 {
            assert!(!rt.try_reclaim_history_tick());
        }
        assert_eq!(physical_count(&rt, "pressure_history"), 1);
    }
}
