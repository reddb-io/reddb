//! Packs the finished time blocks of a hypertable.
//!
//! Checkpoints by write volume skip the packing, because it reads the whole
//! table. Without this worker, only a manual checkpoint packed the blocks, and
//! a count over a time range read every row (B-733).
//!
//! A pass reads only the rows that no block holds yet. The table's proof knows
//! them. A table without a proof is read once in full to begin with.
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::{Duration, Instant};

use super::impl_timeseries::{
    plain_row_time, plain_row_value, read_saved_rows, seal_time_block, usable_projection,
};
use super::{RedDBError, RedDBResult, RedDBRuntime};
use crate::storage::timeseries::chunk::SealedChunkStorage;
use crate::storage::timeseries::hypertable::id_ranges;
use crate::storage::timeseries::hypertable::{NewBlock, SealedColumnBlock, UnpackedRows};
use crate::storage::timeseries::{ChunkMeta, HypertableSpec};
use crate::storage::unified::{SegmentManager, UnifiedEntity};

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

/// A table that a pass can do something for.
struct Waiting {
    rows: u64,
    blocks: usize,
    /// A finished block isn't packed. Otherwise the table only has no proof.
    finished: bool,
}

pub(super) struct TimeBlockMaintenance {
    tables: HashMap<String, Table>,
    /// The number of rows at the last read in full. The next one waits until
    /// the table has twice as many, so all of them together stay in proportion
    /// to the rows that were written.
    full_reads: HashMap<String, u64>,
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
            full_reads: HashMap::new(),
            look_every,
            quiet_for,
            next_look: now,
            next_pass: now,
        }
    }

    /// Returns whether it made a pass.
    pub(super) fn tick(&mut self, rt: &RedDBRuntime) -> bool {
        let now = Instant::now();
        if now < self.next_look {
            return false;
        }
        self.next_look = now + self.look_every;
        if !rt.may_pack_time_blocks() {
            return false;
        }
        let waiting = rt.hypertables_waiting_for_blocks();
        self.tables.retain(|name, _| waiting.contains_key(name));
        let mut due = Vec::new();
        for (name, waiting) in waiting {
            let table = self.tables.entry(name.clone()).or_insert(Table {
                rows: waiting.rows,
                blocks: waiting.blocks,
                found: now,
                since: now,
                attempts: 0,
            });
            if table.blocks != waiting.blocks {
                table.blocks = waiting.blocks;
                table.attempts = 0;
            }
            if table.rows != waiting.rows {
                table.rows = waiting.rows;
                table.since = now;
            }
            // The first read in full is the shortest one. Don't wait for it.
            let ready = !waiting.finished
                || now - table.since >= self.quiet_for
                || now - table.found >= WAIT_MAX;
            if table.attempts < ATTEMPTS && ready {
                due.push((name, waiting.rows));
            }
        }
        if due.is_empty() || now < self.next_pass {
            return false;
        }
        for (name, _) in &due {
            if let Some(table) = self.tables.get_mut(name) {
                table.attempts += 1;
            }
        }
        let started = Instant::now();
        if let Err(error) = self.pass(rt, &due) {
            tracing::warn!(target: "reddb::checkpoint", %error, "packing finished time blocks failed");
        }
        let took = started.elapsed();
        tracing::debug!(
            target: "reddb::checkpoint",
            tables = due.len(),
            elapsed_ms = took.as_millis() as u64,
            "looked for finished time blocks"
        );
        self.next_pass = Instant::now() + PASS_EVERY.max(took * 10);
        true
    }

    fn pass(&mut self, rt: &RedDBRuntime, due: &[(String, u64)]) -> RedDBResult<()> {
        // Blocks are packed from saved rows only.
        if due.iter().any(|(name, _)| rt.finished_rows_in_memory(name)) {
            rt.checkpoint_local_with_options(
                crate::storage::unified::store::ReaderDeferral::Allowed,
                None,
                true,
                || {},
            )?;
        }
        let mut packed = 0;
        for (name, rows) in due {
            if !rt.may_pack_time_blocks() {
                break;
            }
            if !rt.has_row_list(name) {
                let last = self.full_reads.get(name).copied().unwrap_or(0);
                if *rows < last.saturating_mul(2) {
                    continue;
                }
                self.full_reads.insert(name.clone(), *rows);
                rt.read_time_blocks_in_full(name);
            }
            packed += rt.pack_finished_blocks(name)?;
        }
        if packed > 0 {
            rt.db()
                .persist_metadata()
                .map_err(|error| RedDBError::Internal(error.to_string()))?;
        }
        Ok(())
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
            && self
                .check_write(super::write_gate::WriteKind::Maintenance)
                .is_ok()
            && self.inner.lifecycle.phase() == super::lifecycle::Phase::Ready
            && self.reader_deferral_available()
            && !self.hardware_governor().should_shed_background()
    }

    /// The table and its blocks, if queries could use packed blocks of it.
    fn packable_hypertable(
        &self,
        name: &str,
    ) -> Option<(HypertableSpec, Arc<SegmentManager>, Vec<ChunkMeta>)> {
        let db = self.db();
        let registry = db.hypertables();
        let spec = registry.get(name)?;
        let contract = db.collection_contract_arc(name)?;
        let columnar = contract
            .analytical_storage
            .as_ref()
            .is_some_and(|config| config.columnar);
        if !contract.append_only || !columnar || spec.default_ttl_ns.is_some() {
            return None;
        }
        let chunks = registry.show_chunks(name);
        if chunks.iter().any(|chunk| chunk.ttl_override_ns.is_some())
            || !chunks
                .windows(2)
                .all(|pair| pair[0].end_ns_exclusive <= pair[1].id.start_ns)
            || self.vcs_is_versioned(name).unwrap_or(true)
        {
            return None;
        }
        let manager = db.store().get_collection(name)?;
        Some((spec, manager, chunks))
    }

    fn block_floor(&self) -> u64 {
        self.inner.columnar_projection_size_floor_rows.max(1) as u64
    }

    fn hypertables_waiting_for_blocks(&self) -> HashMap<String, Waiting> {
        let db = self.db();
        let registry = db.hypertables();
        let floor = self.block_floor();
        let mut found = HashMap::new();
        for name in registry.names() {
            let Some((_, manager, chunks)) = self.packable_hypertable(&name) else {
                continue;
            };
            let rows: u64 = chunks.iter().map(|chunk| chunk.row_count).sum();
            // `chunks` is sorted by time. The last one still gets rows.
            let finished = chunks
                .iter()
                .rev()
                .skip(1)
                .any(|chunk| !chunk.sealed && chunk.row_count >= floor);
            let without_proof = || {
                rows >= floor
                    && manager.has_backing()
                    && usable_projection(registry, &name, &manager).is_none()
            };
            if finished || without_proof() {
                let waiting = Waiting {
                    rows,
                    blocks: chunks.len(),
                    finished,
                };
                found.insert(name, waiting);
            }
        }
        found
    }

    fn finished_rows_in_memory(&self, name: &str) -> bool {
        let Some((spec, manager, chunks)) = self.packable_hypertable(name) else {
            return false;
        };
        let newest = chunks.last().map_or(0, |chunk| chunk.id.start_ns);
        let Some((revision, rows, _)) = manager.base_identity() else {
            return true;
        };
        !manager.visit_rows_beside_base(revision, rows, |entity| {
            plain_row_time(entity, &spec.time_column).is_some_and(|ts| ts >= newest)
        })
    }

    /// Whether the table's proof lists the rows that no block holds.
    fn has_row_list(&self, name: &str) -> bool {
        let db = self.db();
        db.store()
            .get_collection(name)
            .and_then(|manager| usable_projection(db.hypertables(), name, &manager))
            .is_some_and(|proof| proof.values.is_some())
    }

    fn read_time_blocks_in_full(&self, name: &str) {
        let Some((spec, manager, chunks)) = self.packable_hypertable(name) else {
            return;
        };
        if let Some(contract) = self.db().collection_contract_arc(name) {
            self.check_time_blocks(&spec, &chunks, &manager, &contract, true);
        }
    }

    /// Pack the finished blocks. Reads the saved rows between the first and the
    /// last unpacked row of these blocks, and no others.
    fn pack_finished_blocks(&self, name: &str) -> RedDBResult<usize> {
        let db = self.db();
        let registry = db.hypertables();
        let floor = self.block_floor();
        let mut packed = 0;
        while self.may_pack_time_blocks() {
            let Some((spec, manager, chunks)) = self.packable_hypertable(name) else {
                break;
            };
            let Some(proof) =
                usable_projection(registry, name, &manager).filter(|proof| proof.values.is_some())
            else {
                break;
            };
            let mut due: Vec<(&ChunkMeta, UnpackedRows)> = chunks
                .iter()
                .rev()
                .skip(1)
                .filter(|chunk| !chunk.sealed)
                .filter_map(|chunk| Some((chunk, *proof.unpacked.get(&chunk.id.start_ns)?)))
                .filter(|(_, rows)| rows.rows >= floor)
                .collect();
            due.sort_unstable_by_key(|(_, rows)| rows.ids);
            // A block that is too large for the free memory waits, the others don't.
            let (_memory, limit) = loop {
                let wanted = due.iter().map(|(_, rows)| rows.rows).sum();
                let largest = due.iter().map(|(_, rows)| rows.rows).max().unwrap_or(0);
                if largest == 0 {
                    return Ok(packed);
                }
                if let Some(found) = self.reserve_time_block_buffer(wanted, largest) {
                    break found;
                }
                due.retain(|(_, rows)| rows.rows <= largest / 2);
            };
            let mut points = 0;
            let fits = due
                .iter()
                .take_while(|(_, rows)| {
                    let first = points == 0;
                    points += rows.rows;
                    first || points <= limit
                })
                .count();
            due.truncate(fits);
            let Some(mut blocks) = read_blocks(&manager, &spec, &due) else {
                break;
            };
            let analytical = db
                .collection_contract_arc(name)
                .and_then(|contract| contract.analytical_storage.clone());
            let mut new = Vec::with_capacity(due.len());
            for (chunk, rows) in due {
                let mut points = blocks.remove(&chunk.id.start_ns).unwrap_or_default();
                // Equal times keep the order of the row IDs, as in a full check.
                points.sort_by_key(|(ts, _)| *ts);
                let (SealedChunkStorage::Columnar(bytes), clock_proof) =
                    seal_time_block(name, analytical.as_ref(), registry, chunk, &points)?
                else {
                    return Ok(packed);
                };
                let page = db.write_column_block_page(&bytes).map_err(|error| {
                    RedDBError::Internal(format!("columnar page write failed: {error}"))
                })?;
                new.push(NewBlock {
                    start_ns: chunk.id.start_ns,
                    rows,
                    page,
                    block: Arc::new(SealedColumnBlock::new(bytes, clock_proof)),
                });
            }
            let count = new.len();
            if !registry.publish_new_blocks(name, &proof, new) {
                break;
            }
            packed += count;
        }
        Ok(packed)
    }
}

/// The time and value of each unpacked row, by the start of its block. `None`
/// if the saved rows aren't the listed ones any more.
fn read_blocks(
    manager: &SegmentManager,
    spec: &HypertableSpec,
    due: &[(&ChunkMeta, UnpackedRows)],
) -> Option<BTreeMap<u64, Vec<(u64, f64)>>> {
    let mut blocks: BTreeMap<u64, Vec<(u64, f64)>> = due
        .iter()
        .map(|(chunk, rows)| (chunk.id.start_ns, Vec::with_capacity(rows.rows as usize)))
        .collect();
    for ids in id_ranges(due.iter().map(|(_, rows)| *rows)) {
        let visit = |blocks: &mut BTreeMap<u64, Vec<(u64, f64)>>, entity: &UnifiedEntity| {
            let Some(ts) = plain_row_time(entity, &spec.time_column) else {
                return false;
            };
            if let Some(points) = blocks.get_mut(&spec.chunk_start(ts)) {
                points.push((ts, plain_row_value(entity)));
            }
            true
        };
        if !read_saved_rows(manager, ids, &mut blocks, visit, |_| {}) {
            return None;
        }
    }
    due.iter()
        .all(|(chunk, rows)| blocks[&chunk.id.start_ns].len() as u64 == rows.rows)
        .then_some(blocks)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime::impl_timeseries::SMALL_TIME_BLOCK_BUFFER;
    use crate::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
    use crate::RedDBOptions;
    use reddb_engine::storage::scan_metrics;
    use reddb_types::Value;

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

    fn filled(path: &std::path::Path, seconds: u64) -> RedDBRuntime {
        let rt = open(path);
        run(
            &rt,
            "CREATE HYPERTABLE cpu TIME_COLUMN ts CHUNK_INTERVAL '100s'",
        );
        insert(&rt, 0..seconds);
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

    fn sum(rt: &RedDBRuntime, filter: &str) -> Value {
        let sql = format!("SELECT SUM(value) AS s FROM cpu WHERE {filter}");
        let result = rt.execute_query(&sql).expect(&sql).result;
        result.records[0].get("s").expect("sum").clone()
    }

    /// Checks `COUNT` and `SUM` of the finished blocks on another connection.
    fn seen(rt: &RedDBRuntime, connection: u64, rows: i64, total: i64) {
        set_current_connection_id(connection);
        count(rt, FINISHED, rows);
        assert_eq!(sum(rt, FINISHED), Value::Integer(total));
        clear_current_connection_id();
    }

    fn on(rt: &RedDBRuntime, connection: u64, sql: &str) {
        set_current_connection_id(connection);
        run(rt, sql);
        clear_current_connection_id();
    }

    fn save_by_volume(rt: &RedDBRuntime) {
        rt.checkpoint_local_with_options(Default::default(), None, true, || {})
            .expect("checkpoint by write volume");
    }

    fn worker() -> TimeBlockMaintenance {
        TimeBlockMaintenance::new(Duration::ZERO, Duration::ZERO)
    }

    /// Makes a pass now, if there is work. Returns the rows that it read.
    fn pass(worker: &mut TimeBlockMaintenance, rt: &RedDBRuntime) -> Option<u64> {
        worker.next_pass = Instant::now();
        let (done, metrics) = scan_metrics::capture(|| worker.tick(rt));
        done.then_some(metrics.projection_rows_checked)
    }

    #[test]
    fn finished_blocks_stay_usable_while_the_open_block_changes() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("blocks.rdb");
        let rt = filled(&path, 310);
        rt.checkpoint().expect("checkpoint");
        assert_eq!(rt.columnar_chunk_count("cpu"), 3);
        assert_eq!(count(&rt, FINISHED, 300), (0, 0));

        // Only the new rows are read, before and after they are saved.
        for second in 310..315 {
            insert(&rt, second..second + 1);
            assert_eq!(count(&rt, FINISHED, 300), (second - 309, 0));
        }
        assert_eq!(sum(&rt, FINISHED), Value::Integer(300));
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
        assert_eq!(sum(&rt, FINISHED), Value::Integer(301));
        save_by_volume(&rt);
        count(&rt, FINISHED, 301);
        assert_eq!(sum(&rt, FINISHED), Value::Integer(301));
        // Only ranges with the time of the late row can't use the blocks, also
        // after a full check and a restart.
        let others = "ts >= 100000000000 AND ts < 300000000000";
        assert_eq!(count(&rt, others, 200), (0, 0));
        rt.checkpoint().expect("checkpoint");
        count(&rt, FINISHED, 301);
        assert_eq!(count(&rt, others, 200), (0, 0));
        drop(rt);
        let rt = open(&path);
        count(&rt, FINISHED, 301);
        count(&rt, "ts >= 0", 322);
        assert_eq!(count(&rt, others, 200), (0, 0));
    }

    /// Each new row is also added to the list of time blocks. That must not end
    /// the use of the finished ones.
    #[test]
    fn a_row_in_a_new_block_keeps_the_finished_blocks_usable() {
        let dir = tempfile::tempdir().expect("tempdir");
        let rt = filled(&dir.path().join("blocks.rdb"), 310);
        rt.checkpoint().expect("checkpoint");
        assert_eq!(count(&rt, FINISHED, 300), (0, 0));
        for (saved, second) in [1000, 2000, 1500].into_iter().enumerate() {
            insert(&rt, second..second + 1);
            assert_eq!(count(&rt, FINISHED, 300), (1, 0), "{second}");
            save_by_volume(&rt);
            assert_eq!(count(&rt, FINISHED, 300), (0, 0), "{second}");
            count(&rt, "ts >= 0", 311 + saved as i64);
        }
    }

    /// The rows of a removed block stay in the table until they are deleted.
    #[test]
    fn a_sum_counts_the_rows_of_a_removed_block_after_restarts() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("blocks.rdb");
        let check = |rt: &RedDBRuntime, when: &str| {
            let ask = |filter: &str| {
                let sql = format!("SELECT SUM(value) AS s, COUNT(*) AS n FROM cpu{filter}");
                let result = rt.execute_query(&sql).expect(&sql).result;
                ["s", "n"].map(|name| result.records[0].get(name).cloned())
            };
            // The second question can't use the blocks.
            assert_eq!(ask(""), ask(" WHERE value >= 0"), "{when}");
        };
        let rt = filled(&path, 310);
        rt.checkpoint().expect("checkpoint");
        run(
            &rt,
            "SELECT HYPERTABLE_DROP_CHUNKS_BEFORE('cpu', 100000000000) AS n",
        );
        check(&rt, "removed");
        rt.checkpoint().expect("checkpoint");
        check(&rt, "saved");
        drop(rt);
        for start in 1..4 {
            let rt = open(&path);
            check(&rt, &format!("start {start}"));
            rt.checkpoint().expect("checkpoint");
            check(&rt, &format!("start {start}, saved"));
        }
    }

    #[test]
    fn transactions_get_exact_counts_from_finished_blocks() {
        let dir = tempfile::tempdir().expect("tempdir");
        let rt = filled(&dir.path().join("blocks.rdb"), 310);
        rt.checkpoint().expect("checkpoint");
        let late = "INSERT INTO cpu (ts, value) VALUES (50000000000, 1)";

        on(&rt, 1, "BEGIN ISOLATION LEVEL REPEATABLE READ");
        seen(&rt, 1, 300, 300);
        // Another connection adds rows, and a third one hasn't committed yet.
        on(&rt, 2, late);
        on(&rt, 3, "BEGIN");
        on(&rt, 3, late);
        for saved in [false, true] {
            if saved {
                save_by_volume(&rt);
            }
            seen(&rt, 1, 300, 300);
            seen(&rt, 2, 301, 301);
            seen(&rt, 3, 302, 302);
        }
        on(&rt, 3, "ROLLBACK");
        seen(&rt, 1, 300, 300);
        seen(&rt, 2, 301, 301);
        save_by_volume(&rt);
        on(&rt, 1, "COMMIT");
        // The row of an open transaction isn't saved. Later rows are.
        on(&rt, 4, "BEGIN");
        on(&rt, 4, late);
        insert(&rt, 310..312);
        save_by_volume(&rt);
        let others = "ts >= 100000000000 AND ts < 300000000000";
        assert_eq!(count(&rt, others, 200).1, 0);
        seen(&rt, 2, 301, 301);
        on(&rt, 4, "COMMIT");
        seen(&rt, 1, 302, 302);
        seen(&rt, 2, 302, 302);
        save_by_volume(&rt);
        seen(&rt, 1, 302, 302);
        rt.checkpoint().expect("checkpoint");
        seen(&rt, 1, 302, 302);
    }

    /// The blocks know who wrote their rows, not who deleted them.
    #[test]
    fn old_and_new_readers_agree_with_deletes_and_updates_in_finished_blocks() {
        let dir = tempfile::tempdir().expect("tempdir");
        let rt = filled(&dir.path().join("blocks.rdb"), 310);
        let mut worker = worker();
        assert!(pass(&mut worker, &rt).is_some());
        assert_eq!(count(&rt, FINISHED, 300), (0, 0));
        on(&rt, 1, "BEGIN ISOLATION LEVEL REPEATABLE READ");
        seen(&rt, 1, 300, 300);

        on(&rt, 2, "ALTER TABLE cpu SET APPEND_ONLY = false");
        on(&rt, 2, "DELETE FROM cpu WHERE ts = 50000000000");
        on(&rt, 2, "UPDATE cpu SET value = 5 WHERE ts = 150000000000");
        let check = |step: &str| {
            println!("{step}");
            seen(&rt, 1, 300, 300);
            seen(&rt, 2, 299, 303);
        };
        check("changed");
        save_by_volume(&rt);
        check("saved by volume");
        // Packing is allowed again.
        on(&rt, 2, "ALTER TABLE cpu SET APPEND_ONLY = true");
        insert(&rt, 310..410);
        pass(&mut worker, &rt);
        check("after a pass");
        rt.checkpoint().expect("checkpoint");
        check("after a manual checkpoint");
        insert(&rt, 410..1000);
        pass(&mut worker, &rt);
        check("after a pass over a larger table");

        on(&rt, 1, "COMMIT");
        seen(&rt, 1, 299, 303);
        rt.checkpoint().expect("checkpoint");
        insert(&rt, 1000..2100);
        pass(&mut worker, &rt);
        seen(&rt, 1, 299, 303);
        seen(&rt, 2, 299, 303);
    }

    #[test]
    fn a_pass_reads_only_the_rows_of_the_new_blocks() {
        for finished in [3u64, 30] {
            let dir = tempfile::tempdir().expect("tempdir");
            let path = dir.path().join("blocks.rdb");
            let rows = finished * 100 + 10;
            let rt = filled(&path, rows);
            let mut worker = worker();
            // The table is read in full once, to begin with.
            assert_eq!(pass(&mut worker, &rt), Some(rows + finished * 100));
            assert_eq!(rt.columnar_chunk_count("cpu"), finished as usize);
            assert_eq!(count(&rt, FINISHED, 300), (0, 0));
            // Rows in the open block are no reason for another pass.
            assert_eq!(pass(&mut worker, &rt), None);
            insert(&rt, rows..rows + 40);
            save_by_volume(&rt);
            assert_eq!(pass(&mut worker, &rt), None);

            // The block is finished, partly from memory.
            insert(&rt, rows + 40..rows + 100);
            assert_eq!(pass(&mut worker, &rt), Some(100));
            assert_eq!(rt.columnar_chunk_count("cpu"), finished as usize + 1);
            let packed = format!("ts >= 0 AND ts < {}", (finished + 1) * 100 * SECOND);
            let total = (finished as i64 + 1) * 100;
            assert_eq!(count(&rt, &packed, total), (0, 0));
            assert_eq!(sum(&rt, &packed), Value::Integer(total));
            assert_eq!(pass(&mut worker, &rt), None);

            drop(rt);
            let rt = open(&path);
            assert_eq!(count(&rt, &packed, total), (0, 0));
            assert_eq!(sum(&rt, &packed), Value::Integer(total));
        }
    }

    /// A range in the open block reads only the rows around its two ends.
    #[test]
    fn a_range_in_the_open_block_reads_few_rows() {
        const BLOCK: u64 = 100_000;
        let dir = tempfile::tempdir().expect("tempdir");
        let rt = open(&dir.path().join("blocks.rdb"));
        run(
            &rt,
            "CREATE HYPERTABLE cpu TIME_COLUMN ts CHUNK_INTERVAL '100000s'",
        );
        let add = |seconds: std::ops::Range<u64>| {
            for first in seconds.clone().step_by(2000) {
                let rows: Vec<_> = (first..(first + 2000).min(seconds.end))
                    .map(|i| format!("({}, {})", i * SECOND, i % 7))
                    .collect();
                run(
                    &rt,
                    &format!("INSERT INTO cpu (ts, value) VALUES {}", rows.join(",")),
                );
            }
        };
        // Checks both answers and returns the rows read in memory and on disk.
        let check = |from: u64, to: u64, late: &[(u64, u64)]| {
            let filter = format!("ts >= {} AND ts < {}", from * SECOND, to * SECOND);
            let on_time = (0..2)
                .flat_map(|block| (0..20_000).map(move |i| block * BLOCK + i))
                .map(|i| (i, i % 7));
            let values: Vec<u64> = on_time
                .chain(late.iter().copied())
                .filter(|(i, _)| (from..to).contains(i))
                .map(|(_, value)| value)
                .collect();
            let total = values.iter().sum::<u64>() as i64;
            assert_eq!(sum(&rt, &filter), Value::Integer(total), "{filter}");
            count(&rt, &filter, values.len() as i64)
        };
        add(0..20_000);
        add(BLOCK..BLOCK + 18_000);
        let mut worker = worker();
        let waiting = rt.hypertables_waiting_for_blocks().len();
        let (may, sealed) = (rt.may_pack_time_blocks(), rt.columnar_chunk_count("cpu"));
        assert!(
            pass(&mut worker, &rt).is_some(),
            "{waiting} waiting, allowed: {may}, {sealed} packed"
        );
        assert_eq!(rt.columnar_chunk_count("cpu"), 1);

        // The newest rows come in two ways: only in memory, and saved by volume.
        add(BLOCK + 18_000..BLOCK + 20_000);
        let last = (BLOCK + 14_400, BLOCK + 20_000);
        let run_rows = crate::storage::timeseries::hypertable::RowRun::ROWS;
        for saved in [false, true] {
            if saved {
                save_by_volume(&rt);
            }
            let in_memory = if saved { 0 } else { 2000 };
            let (resident, decoded) = check(last.0, last.1, &[]);
            assert_eq!(resident, in_memory);
            assert!(decoded > 0 && decoded <= run_rows, "{decoded} rows read");
            // Both blocks, up to the end: every run is complete.
            assert_eq!(check(0, 2 * BLOCK, &[]), (in_memory, 0));
            // From the packed block into the open one.
            let (_, decoded) = check(10_000, BLOCK + 6000, &[]);
            assert!(decoded > 0 && decoded <= run_rows, "{decoded} rows read");
        }

        // Rows that arrive late: in the open block, and in the packed one.
        let late = [(BLOCK + 5, 1), (50, 1)];
        for (second, _) in late {
            insert(&rt, second..second + 1);
        }
        for _ in 0..2 {
            for (from, to) in [
                (BLOCK, 2 * BLOCK),
                (BLOCK + 3, BLOCK + 4000),
                (0, 2 * BLOCK),
                (0, 100),
            ] {
                check(from, to, &late);
            }
            let (_, decoded) = check(last.0, last.1, &late);
            assert!(decoded <= 2 * run_rows, "{decoded} rows read");
            save_by_volume(&rt);
        }
    }

    /// The rows of all blocks arrive mixed, and the buffer has room for half a
    /// block. More reads must give the same result.
    #[test]
    fn a_small_buffer_finds_the_same_blocks_with_more_reads() {
        const BLOCKS: u64 = 4;
        const ROWS: u64 = 2500;
        let dir = tempfile::tempdir().expect("tempdir");
        let rt = open(&dir.path().join("blocks.rdb"));
        run(
            &rt,
            "CREATE HYPERTABLE cpu TIME_COLUMN ts CHUNK_INTERVAL '10000s'",
        );
        let time = |block: u64, row: u64| (block * 10_000 + row) * SECOND;
        for part in 0..5 {
            let rows: Vec<_> = (part * 500..(part + 1) * 500)
                .flat_map(|row| (0..BLOCKS).map(move |block| (block, row)))
                .map(|(block, row)| format!("({}, {})", time(block, row), row % 7))
                .collect();
            run(
                &rt,
                &format!("INSERT INTO cpu (ts, value) VALUES {}", rows.join(",")),
            );
        }
        // One row in the open block.
        insert(&rt, BLOCKS * 10_000..BLOCKS * 10_000 + 1);
        let saved = BLOCKS * ROWS + 1;
        let packed = format!("ts >= 0 AND ts < {}", time(BLOCKS, 0));
        let total = BLOCKS as i64 * (0..ROWS as i64).map(|row| row % 7).sum::<i64>();
        let mut worker = worker();
        assert!(pass(&mut worker, &rt).is_some());
        assert_eq!(rt.columnar_chunk_count("cpu"), BLOCKS as usize);
        assert_eq!(count(&rt, &packed, (BLOCKS * ROWS) as i64), (0, 0));
        assert_eq!(sum(&rt, &packed), Value::Integer(total));

        let check = |buffer: Option<u64>| {
            SMALL_TIME_BLOCK_BUFFER.with(|rows| rows.set(buffer));
            let ((), metrics) = scan_metrics::capture(|| rt.read_time_blocks_in_full("cpu"));
            SMALL_TIME_BLOCK_BUFFER.with(|rows| rows.set(None));
            metrics.projection_rows_checked
        };
        assert_eq!(check(None), saved);
        // The first read finds one block. Of the others, the buffer has room for
        // eight times 150 rows, so each one needs a read.
        let read = check(Some(150));
        assert!(read > saved * 3 && read <= saved * 4, "{read} rows read");
        assert_eq!(count(&rt, &packed, (BLOCKS * ROWS) as i64), (0, 0));
        assert_eq!(sum(&rt, &packed), Value::Integer(total));

        // The first block has a row more than it packed.
        insert(&rt, 5..6);
        save_by_volume(&rt);
        let others = format!("ts >= {} AND ts < {}", time(1, 0), time(BLOCKS, 0));
        for buffer in [None, Some(150)] {
            check(buffer);
            count(&rt, &packed, (BLOCKS * ROWS) as i64 + 1);
            let rows = (BLOCKS - 1) * ROWS;
            assert_eq!(count(&rt, &others, rows as i64), (0, 0));
        }
    }

    #[test]
    fn a_table_that_always_gets_rows_is_packed_after_the_longest_wait() {
        let dir = tempfile::tempdir().expect("tempdir");
        let rt = filled(&dir.path().join("blocks.rdb"), 310);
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
