//! Packs the finished time blocks of a hypertable.
//!
//! Checkpoints by write volume skip the packing, because a growing table would
//! then be read in full again and again. Without this worker, only a manual
//! checkpoint packed the blocks, and a count over a time range read every row
//! (B-733).
use std::collections::HashMap;
use std::time::{Duration, Instant};

use super::RedDBRuntime;

const LOOK_EVERY: Duration = Duration::from_secs(1);
/// A table without new rows for this long is packed at once.
const QUIET_FOR: Duration = Duration::from_secs(5);
/// A table that always gets rows is packed this long after a block was finished.
const WAIT_MAX: Duration = Duration::from_secs(60);
const PASS_EVERY: Duration = Duration::from_secs(30);
/// A reader of the table can keep a pass from finishing.
const ATTEMPTS: u8 = 3;

struct Table {
    rows: u64,
    blocks: usize,
    found: Instant,
    since: Instant,
    attempts: u8,
}

pub(super) struct TimeBlockMaintenance {
    tables: HashMap<String, Table>,
    look_every: Duration,
    quiet_for: Duration,
    next_look: Instant,
    next_pass: Instant,
}

impl Default for TimeBlockMaintenance {
    fn default() -> Self {
        Self::new(LOOK_EVERY, QUIET_FOR)
    }
}

impl TimeBlockMaintenance {
    fn new(look_every: Duration, quiet_for: Duration) -> Self {
        let now = Instant::now();
        Self {
            tables: HashMap::new(),
            look_every,
            quiet_for,
            next_look: now,
            next_pass: now,
        }
    }

    /// Returns whether it took a checkpoint.
    pub(super) fn tick(&mut self, rt: &RedDBRuntime) -> bool {
        let now = Instant::now();
        if now < self.next_look {
            return false;
        }
        self.next_look = now + self.look_every;
        if !rt.may_pack_time_blocks() {
            return false;
        }
        let waiting = rt.hypertables_with_finished_rows();
        self.tables.retain(|name, _| waiting.contains_key(name));
        let mut due = Vec::new();
        for (name, (rows, blocks)) in waiting {
            let table = self.tables.entry(name.clone()).or_insert(Table {
                rows,
                blocks,
                found: now,
                since: now,
                attempts: 0,
            });
            if table.blocks != blocks {
                table.blocks = blocks;
                table.attempts = 0;
            }
            if table.rows != rows {
                table.rows = rows;
                table.since = now;
            }
            if table.attempts < ATTEMPTS
                && (now - table.since >= self.quiet_for || now - table.found >= WAIT_MAX)
            {
                due.push(name);
            }
        }
        if due.is_empty() || now < self.next_pass {
            return false;
        }
        for name in &due {
            if let Some(table) = self.tables.get_mut(name) {
                table.attempts += 1;
            }
        }
        let started = Instant::now();
        if let Err(error) = rt.checkpoint_local_with(
            crate::storage::unified::store::ReaderDeferral::Allowed,
            None,
        ) {
            tracing::warn!(target: "reddb::checkpoint", %error, "checkpoint for finished time blocks failed");
        }
        let took = started.elapsed();
        tracing::debug!(
            target: "reddb::checkpoint",
            tables = due.len(),
            elapsed_ms = took.as_millis() as u64,
            "finished time blocks packed"
        );
        self.next_pass = Instant::now() + PASS_EVERY.max(took * 10);
        true
    }
}

impl RedDBRuntime {
    fn may_pack_time_blocks(&self) -> bool {
        let db = self.db();
        #[cfg(not(target_family = "wasm"))]
        if self.cluster_coordinator().is_some() {
            return false;
        }
        !db.options().read_only
            && db.options().auto_checkpoint_pages != 0
            && self.inner.lifecycle.phase() == super::lifecycle::Phase::Ready
            && self.reader_deferral_available()
            && !self.hardware_governor().should_shed_background()
    }

    /// Hypertables with finished blocks that a pass would pack, or whose packed
    /// blocks no query can use before a pass checks them, with their number of
    /// rows and blocks.
    fn hypertables_with_finished_rows(&self) -> HashMap<String, (u64, usize)> {
        let db = self.db();
        let registry = db.hypertables();
        let floor = self.inner.columnar_projection_size_floor_rows.max(1) as u64;
        let mut found = HashMap::new();
        for spec in registry.list() {
            if spec.default_ttl_ns.is_some()
                || !db
                    .collection_contract_arc(&spec.name)
                    .is_some_and(|contract| {
                        contract.append_only
                            && contract
                                .analytical_storage
                                .as_ref()
                                .is_some_and(|config| config.columnar)
                    })
            {
                continue;
            }
            let chunks = registry.show_chunks(&spec.name);
            let newest = chunks.iter().map(|chunk| chunk.id.start_ns).max();
            let unpacked = chunks.iter().any(|chunk| {
                !chunk.sealed && chunk.row_count >= floor && Some(chunk.id.start_ns) != newest
            });
            let unchecked = || {
                chunks
                    .iter()
                    .any(|chunk| chunk.sealed && chunk.columnar_page.is_some())
                    && db
                        .store()
                        .get_collection(&spec.name)
                        .is_some_and(|manager| {
                            super::impl_timeseries::current_projection(
                                registry, &spec.name, &manager, &chunks,
                            )
                            .is_none()
                        })
            };
            let rows: u64 = chunks.iter().map(|chunk| chunk.row_count).sum();
            // Checking the packed blocks against the rows needs this much
            // memory. Without it no query uses them, and the pass is in vain.
            if (unpacked || unchecked())
                && self
                    .try_reserve_query_buffer((rows as usize).saturating_mul(128))
                    .is_some()
            {
                found.insert(spec.name, (rows, chunks.len()));
            }
        }
        found
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
    use crate::storage::schema::Value;
    use crate::RedDBOptions;
    use reddb_engine::storage::scan_metrics;

    const SECOND: u64 = 1_000_000_000;
    /// Blocks of 100 seconds with one row a second. Three are finished.
    const FINISHED: &str = "ts >= 0 AND ts < 300000000000";

    fn open(path: &std::path::Path) -> RedDBRuntime {
        let options = RedDBOptions::persistent(path)
            .with_bounded_disk_residency(true)
            .with_background_work(false);
        let rt = RedDBRuntime::with_options(options).expect("open");
        run(&rt, "SET CONFIG runtime.result_cache.enabled = false");
        rt
    }

    fn filled(path: &std::path::Path) -> RedDBRuntime {
        let rt = open(path);
        run(
            &rt,
            "CREATE HYPERTABLE cpu TIME_COLUMN ts CHUNK_INTERVAL '100s'",
        );
        insert(&rt, 0..310);
        rt
    }

    fn run(rt: &RedDBRuntime, sql: &str) {
        rt.execute_query(sql).expect(sql);
    }

    fn insert(rt: &RedDBRuntime, seconds: std::ops::Range<u64>) {
        let rows: Vec<_> = seconds.map(|i| format!("({}, 1)", i * SECOND)).collect();
        run(
            rt,
            &format!("INSERT INTO cpu (ts, value) VALUES {}", rows.join(",")),
        );
    }

    /// Checks the count and returns the rows read in memory and on disk.
    fn count(rt: &RedDBRuntime, filter: &str, expected: i64) -> (u64, u64) {
        let sql = format!("SELECT COUNT(*) AS n FROM cpu WHERE {filter}");
        let (result, metrics) =
            scan_metrics::capture(|| rt.execute_query(&sql).expect(&sql).result);
        assert_eq!(
            result.records[0].get("n"),
            Some(&Value::Integer(expected)),
            "{sql}"
        );
        let scan = metrics.count_scan.expect("count scan");
        (scan.resident, scan.decoded)
    }

    fn sum(rt: &RedDBRuntime, filter: &str) -> f64 {
        let sql = format!("SELECT SUM(value) AS s FROM cpu WHERE {filter}");
        let result = rt.execute_query(&sql).expect(&sql).result;
        match result.records[0].get("s") {
            Some(Value::Integer(sum) | Value::BigInt(sum)) => *sum as f64,
            Some(Value::Float(sum)) => *sum,
            other => panic!("{sql}: {other:?}"),
        }
    }

    fn save_by_volume(rt: &RedDBRuntime) {
        rt.checkpoint_local_with_options(Default::default(), None, true, || {})
            .expect("checkpoint by write volume");
    }

    #[test]
    fn finished_blocks_stay_usable_while_the_open_block_changes() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("blocks.rdb");
        let rt = filled(&path);
        rt.checkpoint().expect("checkpoint");
        assert_eq!(rt.columnar_chunk_count("cpu"), 3);
        assert_eq!(count(&rt, FINISHED, 300), (0, 0));

        // Only the new rows are read, before and after they are saved.
        for second in 310..315 {
            insert(&rt, second..second + 1);
            assert_eq!(count(&rt, FINISHED, 300), (second - 309, 0));
        }
        assert_eq!(sum(&rt, FINISHED), 300.0);
        save_by_volume(&rt);
        assert_eq!(count(&rt, FINISHED, 300), (0, 0));
        insert(&rt, 315..320);
        save_by_volume(&rt);
        insert(&rt, 320..321);
        assert_eq!(count(&rt, FINISHED, 300), (1, 0));
        // A range in the open block reads the rows.
        count(&rt, "ts >= 300000000000", 21);
        count(&rt, "ts >= 0", 321);

        // A late row in a finished block counts too.
        insert(&rt, 50..51);
        assert_eq!(count(&rt, FINISHED, 301), (2, 0));
        assert_eq!(sum(&rt, FINISHED), 301.0);
        save_by_volume(&rt);
        count(&rt, FINISHED, 301);
        assert_eq!(sum(&rt, FINISHED), 301.0);
        assert_eq!(
            count(&rt, "ts >= 100000000000 AND ts < 300000000000", 200),
            (0, 0)
        );
        rt.checkpoint().expect("checkpoint");
        count(&rt, FINISHED, 301);
        drop(rt);
        let rt = open(&path);
        count(&rt, FINISHED, 301);
        count(&rt, "ts >= 0", 322);
    }

    #[test]
    fn transactions_get_exact_counts_from_finished_blocks() {
        let dir = tempfile::tempdir().expect("tempdir");
        let rt = filled(&dir.path().join("blocks.rdb"));
        rt.checkpoint().expect("checkpoint");
        let on = |connection: u64, sql: &str| {
            set_current_connection_id(connection);
            run(&rt, sql);
            clear_current_connection_id();
        };
        let seen = |connection: u64, expected: i64| {
            set_current_connection_id(connection);
            count(&rt, FINISHED, expected);
            assert_eq!(sum(&rt, FINISHED), expected as f64);
            clear_current_connection_id();
        };
        let late = "INSERT INTO cpu (ts, value) VALUES (50000000000, 1)";

        on(1, "BEGIN ISOLATION LEVEL REPEATABLE READ");
        seen(1, 300);
        // Another connection adds rows, and a third one hasn't committed yet.
        on(2, late);
        on(3, "BEGIN");
        on(3, late);
        for saved in [false, true] {
            if saved {
                save_by_volume(&rt);
            }
            seen(1, 300);
            seen(2, 301);
            seen(3, 302);
        }
        on(3, "ROLLBACK");
        seen(1, 300);
        seen(2, 301);
        save_by_volume(&rt);
        on(1, "COMMIT");
        on(4, "BEGIN");
        on(4, late);
        save_by_volume(&rt);
        seen(2, 301);
        on(4, "COMMIT");
        seen(1, 302);
        seen(2, 302);
        rt.checkpoint().expect("checkpoint");
        seen(1, 302);
    }

    #[test]
    fn finished_blocks_are_packed_once_without_a_manual_checkpoint() {
        let dir = tempfile::tempdir().expect("tempdir");
        let rt = filled(&dir.path().join("blocks.rdb"));
        let mut worker = TimeBlockMaintenance::new(Duration::ZERO, Duration::ZERO);
        assert!(worker.tick(&rt));
        assert_eq!(rt.columnar_chunk_count("cpu"), 3);
        assert_eq!(count(&rt, FINISHED, 300), (0, 0));

        // Rows in the open block are no reason for another pass.
        let mut again = || {
            worker.next_pass = Instant::now();
            worker.tick(&rt)
        };
        assert!(!again());
        insert(&rt, 310..350);
        assert!(!again());
        insert(&rt, 400..410);
        assert!(again());
        assert_eq!(rt.columnar_chunk_count("cpu"), 4);
        assert_eq!(count(&rt, "ts >= 0 AND ts < 400000000000", 350), (0, 0));
        assert!(!again());
    }

    #[test]
    fn a_table_that_always_gets_rows_is_packed_after_the_longest_wait() {
        let dir = tempfile::tempdir().expect("tempdir");
        let rt = filled(&dir.path().join("blocks.rdb"));
        let mut worker = TimeBlockMaintenance::new(Duration::ZERO, Duration::from_secs(3600));
        assert!(!worker.tick(&rt));
        insert(&rt, 310..311);
        assert!(!worker.tick(&rt));
        let table = worker.tables.get_mut("cpu").expect("waiting table");
        table.found = table
            .found
            .checked_sub(WAIT_MAX)
            .expect("the machine is up for longer than the wait");
        insert(&rt, 311..312);
        assert!(worker.tick(&rt));
        assert_eq!(rt.columnar_chunk_count("cpu"), 3);
    }
}
