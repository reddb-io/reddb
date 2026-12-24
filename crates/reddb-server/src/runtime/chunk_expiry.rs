//! Delete the rows of hypertable chunks that are past the `TTL`, or that
//! `HYPERTABLE_DROP_CHUNKS_BEFORE` and `HYPERTABLE_SWEEP_EXPIRED` marked.
//!
//! The rows of a chunk stand among the other rows, so they are deleted in
//! batches in the background. A chunk stays on the list until its last row is
//! gone, so all queries agree at every moment.
//!
//! In older versions a `TTL` deleted nothing. A table from such a version keeps
//! its rows until someone confirms the `TTL` with `HYPERTABLE_SET_TTL`.

use std::cell::RefCell;
use std::collections::{BTreeSet, HashMap};
use std::time::{Duration, Instant};

use super::busy_slot::Did;
use super::retention_filter::resolve_timestamp_column;
use super::RedDBRuntime;
use crate::storage::timeseries::hypertable::{HypertableSpec, RowTime};
use crate::storage::timeseries::retention::parse_duration_ns;
use crate::storage::unified::store::MvccReclaimCursor;
use crate::storage::unified::UnifiedStore;
use crate::storage::{EntityId, RedDB, UnifiedEntity};
use crate::{RedDBError, RedDBResult};
use reddb_types::Value;

const BATCH: usize = 1_000;

/// How long the deletion may work in one tick, for all tables together.
const TICK_TIME: Duration = Duration::from_millis(50);

/// On a busy machine the deletion works in slices this long, with a pause after
/// each (`BusySlot`), so that a statement never waits for a whole tick. It goes
/// on, or a server that is always busy would keep every expired row.
const BUSY_SLICE: Duration = Duration::from_micros(500);
const BUSY_SLICES: usize = 40;
/// More rows take longer than a slice.
const BUSY_BATCH: usize = 25;

/// A pass over every row finds late rows and empty chunks. The next one waits
/// this many times the work of the last one.
const FULL_PASS_PAUSE: u32 = 20;

/// The rows with a time before `before_ns` go. A row that was stored after
/// `last_row` stays: it came after the statement that set the limit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct ChunkLimit {
    before_ns: u64,
    last_row: u64,
}

impl ChunkLimit {
    fn covers(&self, time_ns: u64, row: EntityId) -> bool {
        time_ns < self.before_ns && row.raw() <= self.last_row
    }
}

thread_local! {
    static LIMITS: RefCell<Option<(HypertableSpec, Vec<ChunkLimit>)>> = const { RefCell::new(None) };
}

fn with_limits<T>(spec: &HypertableSpec, limits: &[ChunkLimit], delete: impl FnOnce() -> T) -> T {
    struct Restore(Option<(HypertableSpec, Vec<ChunkLimit>)>);
    impl Drop for Restore {
        fn drop(&mut self) {
            LIMITS.set(self.0.take());
        }
    }
    let _restore = Restore(LIMITS.replace(Some((spec.clone(), limits.to_vec()))));
    delete()
}

/// Whether the running deletion of expired chunks covers `row`. `None` when no
/// such deletion of this table runs on this thread.
pub(super) fn deletion_covers(db: &RedDB, collection: &str, row: &UnifiedEntity) -> Option<bool> {
    LIMITS.with_borrow(|running| {
        let (spec, limits) = running.as_ref()?;
        (spec.name == collection).then(|| {
            let schema = column_names(&db.store(), collection);
            matches!(
                spec.time_of(row, schema.as_ref().map(|names| names.as_slice())),
                RowTime::At(time) if limits.iter().any(|limit| limit.covers(time, row.id))
            )
        })
    })
}

fn column_names(store: &UnifiedStore, collection: &str) -> Option<std::sync::Arc<Vec<String>>> {
    store.get_collection(collection)?.column_schema()
}

fn confirmed_key(table: &str) -> String {
    format!("hypertable.{table}.ttl_deletes")
}

fn marks_key(table: &str) -> String {
    format!("hypertable.{table}.dropped")
}

/// Whether the `TTL` of `table` deletes rows.
pub(super) fn is_confirmed(db: &RedDB, table: &str) -> RedDBResult<bool> {
    let stored = db.store().try_get_config(&confirmed_key(table))?;
    Ok(stored == Some(Value::Boolean(true)))
}

pub(super) fn confirm(db: &RedDB, table: &str) -> RedDBResult<()> {
    save(db, &confirmed_key(table), &crate::json!(true))
}

fn save(db: &RedDB, key: &str, value: &crate::serde_json::Value) -> RedDBResult<()> {
    let saved = db.store().try_set_config_tree(key, value);
    db.hypertables().expiry_settings_changed();
    saved?;
    Ok(())
}

/// About how many rows are past the `TTL`.
pub(super) fn expired_rows(db: &RedDB, table: &str, now_ns: u64, ttl_ns: u64) -> u64 {
    let registry = db.hypertables();
    now_ns.checked_sub(ttl_ns).map_or(0, |cutoff_ns| {
        let before_ns = registry.expired_before(table, cutoff_ns);
        registry.chunks_before(table, before_ns).1
    })
}

/// Forget a dropped table, so that a later one with its name starts anew.
pub(super) fn forget(db: &RedDB, table: &str) -> RedDBResult<()> {
    for key in [confirmed_key(table), marks_key(table)] {
        if !matches!(db.store().try_get_config(&key)?, None | Some(Value::Null)) {
            save(db, &key, &crate::json!(null))?;
        }
    }
    Ok(())
}

/// What `HYPERTABLE_DROP_CHUNKS_BEFORE` marked and the background has not
/// deleted yet.
fn marks(db: &RedDB, table: &str) -> RedDBResult<Vec<ChunkLimit>> {
    let Some(Value::Text(text)) = db.store().try_get_config(&marks_key(table))? else {
        return Ok(Vec::new());
    };
    let mark = |text: &str| {
        let (before_ns, last_row) = text.split_once(':')?;
        Some(ChunkLimit {
            before_ns: before_ns.parse().ok()?,
            last_row: last_row.parse().ok()?,
        })
    };
    Ok(text.split_whitespace().filter_map(mark).collect())
}

fn save_marks(db: &RedDB, table: &str, marks: &[ChunkLimit]) -> RedDBResult<()> {
    let marks: Vec<String> = marks
        .iter()
        .map(|mark| format!("{}:{}", mark.before_ns, mark.last_row))
        .collect();
    // An empty list and not NULL: the replicas get values, not removals.
    save(db, &marks_key(table), &crate::json!(marks.join(" ")))
}

/// Mark the chunks whose last row is not after `cutoff_ns`. Returns how many
/// chunks these are.
fn mark_chunks(db: &RedDB, table: &str, cutoff_ns: u64) -> RedDBResult<u64> {
    let registry = db.hypertables();
    let Some(spec) = registry.get(table) else {
        return Ok(0);
    };
    let before_ns = registry.expired_before(table, cutoff_ns);
    let chunks = registry.chunks_before(table, before_ns).0;
    if chunks == 0 && spec.chunks_complete {
        return Ok(0);
    }
    let mut marks = marks(db, table)?;
    marks.retain(|mark| mark.before_ns > before_ns);
    marks.push(ChunkLimit {
        before_ns,
        last_row: db.store().next_entity_id().raw(),
    });
    save_marks(db, table, &marks)?;
    publish(table);
    Ok(chunks)
}

/// The replicas need the marks and the confirmation when one takes over.
fn publish(table: &str) {
    if let Some(runtime) = super::execution_context::statement_runtime() {
        runtime.definition_changed(table);
    }
}

fn unconfirmed(table: &str) -> RedDBError {
    RedDBError::Query(format!(
        "the TTL of `{table}` deletes no rows yet, because an earlier version stored it. \
         To delete expired rows from now on, run SELECT HYPERTABLE_SET_TTL('{table}', '<duration>')"
    ))
}

fn server_time_ns() -> u64 {
    u64::try_from(crate::utils::now_unix_nanos()).unwrap_or(u64::MAX)
}

/// A point in time or a duration in nanoseconds.
fn nanoseconds(function: &str, value: &Value) -> RedDBResult<u64> {
    let nanoseconds = match value {
        Value::Integer(value) | Value::BigInt(value) => u64::try_from(*value).ok(),
        Value::UnsignedInteger(value) => Some(*value),
        _ => None,
    };
    nanoseconds.ok_or_else(|| {
        RedDBError::Query(format!(
            "{function} needs a time in nanoseconds since 1970, not {value}"
        ))
    })
}

/// The time that a sweep takes as the current one.
fn sweep_time(function: &str, value: Option<&Value>) -> RedDBResult<u64> {
    let now = server_time_ns();
    let given = match value {
        None | Some(Value::Null) => now,
        Some(value) => nanoseconds(function, value)?,
    };
    if given > now {
        return Err(RedDBError::Query(format!(
            "{function} got a time in the future, which would delete rows that have not expired"
        )));
    }
    Ok(given)
}

/// Run one of the functions that delete chunks. `check_function_access` comes
/// before it.
pub(super) fn call(db: &RedDB, function: &str, args: &[Value]) -> RedDBResult<Option<Value>> {
    let count = |count: u64| {
        Ok(Some(Value::Integer(
            i64::try_from(count).unwrap_or(i64::MAX),
        )))
    };
    if function == "HYPERTABLE_SWEEP_ALL_EXPIRED" {
        let now_ns = sweep_time(function, args.first())?;
        if db.is_replica_role() {
            return count(0);
        }
        let mut chunks = 0;
        for spec in db.hypertables().list() {
            let Some(cutoff_ns) = spec.default_ttl_ns.and_then(|ttl| now_ns.checked_sub(ttl))
            else {
                continue;
            };
            if is_confirmed(db, &spec.name)? {
                chunks += mark_chunks(db, &spec.name, cutoff_ns)?;
            } else {
                tracing::warn!(collection = %spec.name, "{}", unconfirmed(&spec.name));
            }
        }
        return count(chunks);
    }
    let Some(Value::Text(table)) = args.first() else {
        return Ok(Some(Value::Null));
    };
    match function {
        "HYPERTABLE_DROP_CHUNKS_BEFORE" => {
            let Some(cutoff) = args.get(1) else {
                return Ok(None);
            };
            if *cutoff == Value::Null {
                return Ok(Some(Value::Null));
            }
            let cutoff_ns = nanoseconds(function, cutoff)?;
            if db.is_replica_role() {
                return count(0);
            }
            count(mark_chunks(db, table, cutoff_ns)?)
        }
        "HYPERTABLE_SWEEP_EXPIRED" => {
            let now_ns = sweep_time(function, args.get(1))?;
            let ttl = db
                .hypertables()
                .get(table)
                .and_then(|spec| spec.default_ttl_ns);
            let Some(ttl) = ttl.filter(|_| !db.is_replica_role()) else {
                return count(0);
            };
            if !is_confirmed(db, table)? {
                return Err(unconfirmed(table));
            }
            match now_ns.checked_sub(ttl) {
                Some(cutoff_ns) => count(mark_chunks(db, table, cutoff_ns)?),
                None => count(0),
            }
        }
        "HYPERTABLE_SET_TTL" => {
            let ttl_ns = match args.get(1) {
                None => return Ok(None),
                Some(Value::Null) => None,
                Some(Value::Text(text)) => match parse_duration_ns(text) {
                    Some(ttl_ns) => Some(ttl_ns),
                    None => {
                        return Err(RedDBError::Query(format!(
                            "HYPERTABLE_SET_TTL doesn't know the duration '{text}'; \
                             write it like '90d' or '12h'"
                        )))
                    }
                },
                Some(value) => Some(nanoseconds(function, value)?),
            };
            if ttl_ns == Some(0) {
                return Err(RedDBError::Query(
                    "a TTL of 0 would delete every row; use NULL to remove the TTL".into(),
                ));
            }
            if db.is_replica_role() || !db.hypertables().set_default_ttl_ns(table, ttl_ns) {
                return Ok(Some(Value::Boolean(false)));
            }
            // The stored TTL can be a shorter one, so the new one comes first.
            db.persist_metadata()
                .map_err(|error| RedDBError::Internal(error.to_string()))?;
            if ttl_ns.is_some() {
                confirm(db, table)?;
            }
            publish(table);
            Ok(Some(Value::Boolean(true)))
        }
        _ => Ok(None),
    }
}

struct ChunkPass {
    cursor: MvccReclaimCursor,
    /// Over every row. The others stop at the first row that has to stay.
    full: bool,
    /// The limits when it began. A later one doesn't cover the rows before.
    limits: Vec<ChunkLimit>,
    work: Duration,
    /// The chunks that still have a row.
    occupied: BTreeSet<u64>,
    /// No row was left that a limit covers.
    clean: bool,
}

#[derive(Default)]
struct TablePasses {
    running: Option<ChunkPass>,
    next_full: Option<Instant>,
    /// Where the last pass in order stopped.
    resume_after: Option<Vec<u8>>,
    settings: Option<Settings>,
    warned: bool,
    /// Where the marks since the last full pass ended. The primary clears a
    /// mark once the rows are gone, perhaps before the pass of a replica.
    marked_before: u64,
}

/// What is stored about the expiry of a table.
struct Settings {
    version: u64,
    confirmed: bool,
    marks: Vec<ChunkLimit>,
}

#[derive(Default)]
pub(crate) struct ChunkExpiry {
    tables: HashMap<String, TablePasses>,
    /// On a busy machine, the table with the next slice.
    next: usize,
}

/// A table with expired chunks, and up to where a chunk without rows can leave
/// the list.
struct DueTable {
    spec: HypertableSpec,
    limits: Vec<ChunkLimit>,
    before_ns: u64,
}

impl RedDBRuntime {
    /// Work on the expired chunks for a moment. A replica, and a server that
    /// doesn't own the table, delete nothing: they only take the chunks off
    /// their list whose rows are gone.
    pub(crate) fn expire_chunks_tick_at(&self, now_ms: u64) {
        let db = self.db();
        let mut expiry = self.inner.chunk_expiry.lock();
        let specs = db.hypertables().list();
        expiry
            .tables
            .retain(|table, _| specs.iter().any(|spec| spec.name == *table));
        let now_ns = now_ms.saturating_mul(1_000_000);
        let mut due = Vec::new();
        for spec in specs {
            let state = expiry.tables.entry(spec.name.clone()).or_default();
            match self.due_chunks(&db, &spec, now_ns, state) {
                Ok(Some((limits, before_ns))) => due.push(DueTable {
                    spec,
                    limits,
                    before_ns,
                }),
                Ok(None) => state.running = None,
                Err(error) => self.report_failed_expiry(&spec.name, &error),
            }
        }
        let busy = || self.hardware_governor().should_shed_background();
        if !busy() {
            let time = TICK_TIME / u32::try_from(due.len()).unwrap_or(u32::MAX).max(1);
            for table in &due {
                let state = expiry.tables.entry(table.spec.name.clone()).or_default();
                self.expire_chunks_for(&db, table, now_ms, state, BATCH, time);
            }
            return;
        }
        let mut slices = 0;
        while !due.is_empty() {
            let next = expiry.next % due.len();
            let table = &due[next];
            let state = expiry.tables.entry(table.spec.name.clone()).or_default();
            let more = self.inner.busy_slot.run(|| {
                let started = Instant::now();
                let more =
                    self.expire_chunks_for(&db, table, now_ms, state, BUSY_BATCH, BUSY_SLICE);
                let did = if more { Did::AllItCould } else { Did::Work };
                (more, did, started.elapsed())
            });
            if more {
                expiry.next = next + 1;
                slices += 1;
            } else {
                due.remove(next);
                expiry.next = next;
            }
            if slices == BUSY_SLICES || !busy() {
                break;
            }
        }
    }

    /// Work on one table for this long. `false` when it can wait for the next
    /// tick.
    fn expire_chunks_for(
        &self,
        db: &RedDB,
        due: &DueTable,
        now_ms: u64,
        state: &mut TablePasses,
        batch: usize,
        time: Duration,
    ) -> bool {
        let started = Instant::now();
        loop {
            match self.expire_chunks_step(db, due, now_ms, state, batch) {
                Ok(true) if started.elapsed() < time => {}
                Ok(more) => return more,
                Err(error) => {
                    state.running = None;
                    self.report_failed_expiry(&due.spec.name, &error);
                    return false;
                }
            }
        }
    }

    fn report_failed_expiry(&self, table: &str, error: &RedDBError) {
        if self.inner.retention_sweeper.write().report_unremoved(table) {
            tracing::warn!(collection = %table, %error, "could not delete expired chunks");
        }
    }

    /// What to delete in this table, and up to where a chunk without rows can
    /// leave the list. `None` when there is nothing to do.
    fn due_chunks(
        &self,
        db: &RedDB,
        spec: &HypertableSpec,
        now_ns: u64,
        state: &mut TablePasses,
    ) -> RedDBResult<Option<(Vec<ChunkLimit>, u64)>> {
        let registry = db.hypertables();
        let Some(contract) = db.collection_contract_arc(&spec.name) else {
            return Ok(None);
        };
        // The points of a time series carry their own lifetime.
        let is_table = contract.declared_model == crate::catalog::CollectionModel::TABLE;
        let version = registry.expiry_settings_version();
        if state.settings.as_ref().map(|settings| settings.version) != Some(version) {
            state.settings = Some(Settings {
                version,
                confirmed: is_confirmed(db, &spec.name)?,
                marks: marks(db, &spec.name)?,
            });
        }
        let Some(settings) = &state.settings else {
            return Ok(None);
        };
        let mut limits = settings.marks.clone();
        let marked = !limits.is_empty();
        for mark in &limits {
            state.marked_before = state.marked_before.max(mark.before_ns);
        }
        let expired = |lifetime_ns: Option<u64>| {
            let cutoff_ns = now_ns.checked_sub(lifetime_ns?)?;
            Some(registry.expired_before(&spec.name, cutoff_ns))
        };
        if let Some(before_ns) = expired(spec.default_ttl_ns) {
            if settings.confirmed {
                limits.push(ChunkLimit {
                    before_ns,
                    last_row: u64::MAX,
                });
            } else if !is_table {
                if !db.is_replica_role() && self.owns_collection_range_for_sweep(&spec.name) {
                    let gone = registry.sweep_expired(&spec.name, now_ns).len() as u64;
                    if gone > 0 {
                        let mut sweeper = self.inner.retention_sweeper.write();
                        sweeper.record_segments_retired(&spec.name, gone, now_ns / 1_000_000);
                    }
                }
            } else if !state.warned {
                let (chunks, rows) = registry.chunks_before(&spec.name, before_ns);
                if chunks > 0 {
                    state.warned = true;
                    tracing::warn!(collection = %spec.name, chunks, rows, "{}", unconfirmed(&spec.name));
                }
            }
        }
        let mut before_ns = limits
            .iter()
            .map(|limit| limit.before_ns)
            .max()
            .unwrap_or(0)
            .max(state.marked_before);
        let retention_column = resolve_timestamp_column(&contract);
        if is_table && retention_column.as_ref() == Some(&spec.time_column) {
            // Another task deletes the rows that `SET RETENTION` lets expire.
            let retention_ns = contract
                .retention_duration_ms
                .map(|lifetime| lifetime.saturating_mul(1_000_000));
            before_ns = before_ns.max(expired(retention_ns).unwrap_or(0));
        }
        let due = marked || registry.chunks_before(&spec.name, before_ns).0 > 0;
        Ok(due.then_some((limits, before_ns)))
    }

    /// One batch. `false` when this table can wait for the next tick.
    fn expire_chunks_step(
        &self,
        db: &RedDB,
        due: &DueTable,
        now_ms: u64,
        state: &mut TablePasses,
        batch: usize,
    ) -> RedDBResult<bool> {
        let started = Instant::now();
        let (spec, limits, before_ns) = (&due.spec, due.limits.as_slice(), due.before_ns);
        let registry = db.hypertables();
        let store = db.store();
        let table = spec.name.as_str();
        let can_delete = !db.is_replica_role()
            && !self.write_gate().is_read_only()
            && self.owns_collection_range_for_sweep(table);
        let allowance = if can_delete {
            store.maintenance_allowance(table)
        } else {
            batch
        };
        if allowance == 0 {
            self.deletion_waits_for_checkpoint(table);
            return Ok(false);
        }

        let mut pass = match state.running.take() {
            Some(pass) => pass,
            None => {
                let full = state.next_full.is_none_or(|next| started >= next);
                if !full && (!can_delete || limits.is_empty()) {
                    return Ok(false);
                }
                let Some(mut cursor) = store.mvcc_reclaim_cursor(table.to_string()) else {
                    return Ok(false);
                };
                if full {
                    registry.watch_listings(table);
                } else if let Some(row) = &state.resume_after {
                    cursor.resume_after(row.clone());
                }
                if !full && !cursor.reads_the_base_in_order() {
                    // It would read every row, as the next full pass does.
                    return Ok(false);
                }
                ChunkPass {
                    cursor,
                    full,
                    limits: limits.to_vec(),
                    work: Duration::ZERO,
                    occupied: BTreeSet::new(),
                    clean: true,
                }
            }
        };

        let schema = column_names(&store, table);
        let schema = schema.as_ref().map(|names| names.as_slice());
        let covered = |row: &UnifiedEntity| {
            matches!(
                spec.time_of(row, schema),
                RowTime::At(time) if limits.iter().any(|limit| limit.covers(time, row.id))
            )
        };
        let budget = batch.min(allowance);
        let (rows, scanned) = if pass.full {
            store.retention_scan_tick(&mut pass.cursor, budget)?
        } else {
            store.retention_scan_ordered_tick(&mut pass.cursor, budget, &covered)?
        };
        let snapshots = self.snapshot_manager();
        let oldest_reader = self.mvcc_vacuum_cutoff_xid_for(table)?;
        let mut expired = Vec::new();
        for id in rows {
            let Some(row) = store.try_get(table, id, usize::MAX)? else {
                continue;
            };
            let removed = row.xmax != 0 && !snapshots.is_aborted(row.xmax);
            if removed && row.xmax < oldest_reader {
                continue;
            }
            if let RowTime::At(time) = spec.time_of(&row, schema) {
                pass.occupied.insert(spec.chunk_start(time));
            }
            if covered(&row) {
                pass.clean = false;
                if !removed {
                    expired.push(id);
                }
            }
        }
        if can_delete && !expired.is_empty() {
            let changes = store.mutations_since_checkpoint(table);
            let deleted = with_limits(spec, limits, || {
                self.delete_rows_of_chunks(&store, table, expired, now_ms)
            });
            match deleted {
                Ok(rows) => {
                    let count = usize::try_from(rows).unwrap_or(usize::MAX);
                    store.charge_maintenance(table, count, changes);
                    let mut sweeper = self.inner.retention_sweeper.write();
                    sweeper.record_tick(table, rows, 1, now_ms);
                }
                Err(error) => self.report_failed_expiry(table, &error),
            }
        }
        pass.work += started.elapsed();
        if !pass.cursor.finished() {
            state.running = Some(pass);
            // Nothing was read when the checkpoint holds the lock.
            return Ok(scanned > 0);
        }
        if let Some(row) = pass.cursor.ordered_position() {
            state.resume_after = Some(row);
        }
        if !pass.full {
            return Ok(false);
        }
        if pass.cursor.visited_every_position() {
            state.next_full = Some(Instant::now() + pass.work * FULL_PASS_PAUSE);
            let gone = registry.remove_empty_chunks(table, before_ns, &pass.occupied);
            if pass.limits.iter().all(|limit| limit.last_row == u64::MAX) {
                state.marked_before = 0;
            }
            if gone > 0 {
                let mut sweeper = self.inner.retention_sweeper.write();
                sweeper.record_segments_retired(table, gone, now_ms);
            }
            if pass.clean && !db.is_replica_role() && !self.write_gate().is_read_only() {
                self.clear_marks(db, table, &pass.limits)?;
            }
        }
        Ok(false)
    }

    /// The marks that a pass over every row found done.
    fn clear_marks(&self, db: &RedDB, table: &str, done: &[ChunkLimit]) -> RedDBResult<()> {
        let mut left = marks(db, table)?;
        let before = left.len();
        left.retain(|mark| !done.contains(mark));
        if left.len() < before {
            save_marks(db, table, &left)?;
            self.definition_changed(table);
        }
        Ok(())
    }

    #[cfg(not(target_family = "wasm"))]
    fn delete_rows_of_chunks(
        &self,
        store: &UnifiedStore,
        table: &str,
        mut rows: Vec<EntityId>,
        now_ms: u64,
    ) -> RedDBResult<u64> {
        self.retain_owned_sweep_candidates(store, table, &mut rows);
        if rows.is_empty() {
            return Ok(0);
        }
        self.execute_replicated_retention_deletes(store, table, rows, true, "rid", 0, now_ms)
    }

    #[cfg(target_family = "wasm")]
    fn delete_rows_of_chunks(
        &self,
        _store: &UnifiedStore,
        table: &str,
        rows: Vec<EntityId>,
        now_ms: u64,
    ) -> RedDBResult<u64> {
        let name = super::impl_materialized_view::quote_maintenance_identifier(table);
        let delete = format!("DELETE FROM {name} WHERE rid IS NOT NULL");
        super::retention_sweeper::with_explicit_retention_delete_candidates(
            rows,
            table,
            now_ms,
            || self.execute_query(&delete),
        )
        .map(|result| result.affected_rows)
    }
}

#[cfg(test)]
mod tests {
    use super::super::busy_slot::BusySlot;
    use super::*;
    use crate::RedDBOptions;

    const MINUTE: u64 = 60_000_000_000;
    const HOUR: u64 = 60 * MINUTE;
    const CREATE: &str = "CREATE HYPERTABLE t TIME_COLUMN ts CHUNK_INTERVAL '1h'";

    fn run(runtime: &RedDBRuntime, sql: &str) {
        runtime.execute_query(sql).expect(sql);
    }

    fn refused(runtime: &RedDBRuntime, sql: &str) -> String {
        let error = runtime.execute_query(sql).err().expect(sql);
        error.to_string()
    }

    fn number(runtime: &RedDBRuntime, call: &str) -> i64 {
        let sql = format!("SELECT {call} AS n");
        let answer = runtime.execute_query(&sql).expect(&sql);
        match answer.result.records[0].get("n") {
            Some(Value::Integer(number)) => *number,
            other => panic!("{sql}: {other:?}"),
        }
    }

    fn insert(runtime: &RedDBRuntime, time: u64, v: u64) {
        run(
            runtime,
            &format!("INSERT INTO t (ts, v) VALUES ({time}, {v})"),
        );
    }

    /// The rows as every kind of query sees them.
    fn rows(runtime: &RedDBRuntime) -> Vec<i64> {
        let read = |filter: &str| {
            let sql = format!("SELECT v FROM t{filter}");
            let answer = runtime.execute_query(&sql).expect(&sql);
            let values = answer.result.records.iter().map(|row| match row.get("v") {
                Some(Value::Integer(v)) => *v,
                other => panic!("{other:?}"),
            });
            let mut values: Vec<i64> = values.collect();
            values.sort_unstable();
            values
        };
        let all = read("");
        assert_eq!(read(" WHERE ts >= 0"), all, "a time range");
        let counted = runtime.execute_query("SELECT COUNT(*) AS n FROM t");
        let counted = counted.expect("count").result.records[0].get("n").cloned();
        assert_eq!(counted, Some(Value::Integer(all.len() as i64)), "a count");
        all
    }

    fn chunks(runtime: &RedDBRuntime) -> usize {
        runtime.db().hypertables().show_chunks("t").len()
    }

    /// Let the background work until `done`.
    fn work(runtime: &RedDBRuntime, now_ns: u64, done: impl Fn() -> bool) {
        let started = Instant::now();
        while !done() {
            assert!(started.elapsed() < Duration::from_secs(20), "never done");
            runtime.expire_chunks_tick_at(now_ns / 1_000_000);
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    /// Several passes over the table.
    fn work_in_vain(runtime: &RedDBRuntime, now_ns: u64) {
        for _ in 0..50 {
            runtime.expire_chunks_tick_at(now_ns / 1_000_000);
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    fn now() -> u64 {
        server_time_ns()
    }

    /// The start of a chunk that the real clock doesn't reach.
    fn later() -> u64 {
        (now() / HOUR + 24) * HOUR
    }

    #[test]
    fn chunks_leave_the_list_after_their_mark_was_cleared() {
        let mut runtime = RedDBRuntime::in_memory().expect("runtime");
        drop(runtime.background_tasks.take());
        run(&runtime, CREATE);
        let start = (now() / HOUR - 9) * HOUR;
        insert(&runtime, start, 1);
        insert(&runtime, start + 5 * HOUR, 2);
        let before = start + 2 * HOUR;
        let call = format!("HYPERTABLE_DROP_CHUNKS_BEFORE('t', {before})");
        assert_eq!(number(&runtime, &call), 1);
        let db = runtime.db();
        let spec = db.hypertables().get("t").expect("t");
        let due = || {
            let mut expiry = runtime.inner.chunk_expiry.lock();
            let state = expiry.tables.entry("t".into()).or_default();
            let due = runtime.due_chunks(&db, &spec, now(), state);
            due.expect("due").map(|(limits, _)| limits)
        };
        let limits = due().expect("a marked chunk");
        // As the changes of the primary arrive on a replica.
        let store = db.store();
        let mut old = Vec::new();
        let manager = store.get_collection("t").expect("collection");
        manager
            .try_for_each_entity(usize::MAX, |row| {
                let v = row.data.as_row().and_then(|row| row.get_field("v"));
                if v == Some(&Value::Integer(1)) {
                    old.push(row.id);
                }
                true
            })
            .expect("rows");
        assert_eq!(old.len(), 1);
        let deleted = with_limits(&spec, &limits, || {
            runtime.delete_rows_of_chunks(&store, "t", old, now() / 1_000_000)
        });
        assert_eq!(deleted.expect("delete"), 1);
        save_marks(&db, "t", &[]).expect("clear");
        work(&runtime, now(), || chunks(&runtime) == 1);
        assert!(due().is_none());
        // A later row with an old time is not covered.
        insert(&runtime, start, 3);
        work_in_vain(&runtime, now());
        assert_eq!(rows(&runtime), [2, 3]);
        assert_eq!(chunks(&runtime), 2);
    }

    fn file(directory: &tempfile::TempDir) -> RedDBRuntime {
        let path = directory.path().join("data.rdb");
        RedDBRuntime::with_options(RedDBOptions::persistent(path)).expect("runtime")
    }

    #[test]
    fn a_chunk_is_deleted_when_its_last_row_is_past_the_ttl() {
        let directory = tempfile::tempdir().expect("directory");
        for on_disk in [false, true] {
            let runtime = if on_disk {
                file(&directory)
            } else {
                RedDBRuntime::in_memory().expect("runtime")
            };
            run(&runtime, &format!("{CREATE} TTL '2h'"));
            let start = later();
            insert(&runtime, start, 1);
            insert(&runtime, start + 10 * MINUTE, 2);
            insert(&runtime, start + HOUR, 3);
            insert(&runtime, start + HOUR + 50 * MINUTE, 4);
            if on_disk {
                runtime.checkpoint().expect("checkpoint");
            }

            let expiry = start + 10 * MINUTE + 2 * HOUR;
            work_in_vain(&runtime, expiry - 1_000_000);
            assert_eq!(rows(&runtime), [1, 2, 3, 4]);
            work(&runtime, expiry, || chunks(&runtime) == 1);
            assert_eq!(rows(&runtime), [3, 4]);

            // Row 3 is past the TTL, but not the last row of its chunk.
            work_in_vain(&runtime, start + 3 * HOUR + 30 * MINUTE);
            assert_eq!(rows(&runtime), [3, 4]);

            // A row that comes late goes too.
            insert(&runtime, start + 5 * MINUTE, 5);
            assert_eq!(rows(&runtime), [3, 4, 5]);
            work(&runtime, expiry, || chunks(&runtime) == 1);
            assert_eq!(rows(&runtime), [3, 4]);
        }
    }

    /// On a busy machine the deletion works in short slices, on every table in
    /// turn, and still removes every expired row.
    #[test]
    fn a_busy_machine_deletes_in_slices_until_every_row_is_gone() {
        const ROWS: usize = 1_000;
        let mut runtime = RedDBRuntime::in_memory().expect("runtime");
        drop(runtime.background_tasks.take());
        runtime.hardware_governor().stay_busy_for_test();
        let start = (now() / HOUR - 9) * HOUR;
        for table in ["t", "u"] {
            let create = CREATE.replace(" t ", &format!(" {table} "));
            run(&runtime, &format!("{create} TTL '2h'"));
            let values: Vec<_> = (0..ROWS).map(|v| format!("({start}, {v})")).collect();
            for part in values.chunks(500) {
                let values = part.join(", ");
                run(
                    &runtime,
                    &format!("INSERT INTO {table} (ts, v) VALUES {values}"),
                );
            }
            run(
                &runtime,
                &format!("INSERT INTO {table} (ts, v) VALUES ({}, 9999)", now()),
            );
        }
        let left = |table: &str| {
            let answer = runtime
                .execute_query(&format!("SELECT COUNT(*) AS n FROM {table}"))
                .expect("count");
            match answer.result.records[0].get("n") {
                Some(Value::Integer(n)) => usize::try_from(*n).expect("count"),
                other => panic!("{other:?}"),
            }
        };
        let db = runtime.db();
        let spec = db.hypertables().get("t").expect("t");
        {
            // One step takes no more rows than its batch.
            let mut expiry = runtime.inner.chunk_expiry.lock();
            let state = expiry.tables.entry("t".into()).or_default();
            let (limits, before_ns) = runtime
                .due_chunks(&db, &spec, now(), state)
                .expect("due")
                .expect("an expired chunk");
            let due = DueTable {
                spec,
                limits,
                before_ns,
            };
            let more = runtime
                .expire_chunks_step(&db, &due, now() / 1_000_000, state, BUSY_BATCH)
                .expect("step");
            assert!(more);
        }
        let after_step = left("t");
        assert!(after_step > ROWS - BUSY_BATCH, "{after_step} rows left");
        let started = Instant::now();
        runtime.expire_chunks_tick_at(now() / 1_000_000);
        assert!(
            started.elapsed() >= BusySlot::PAUSE / 4,
            "no pause between slices"
        );
        assert!(left("t") < after_step && left("u") <= ROWS, "both go on");
        work(&runtime, now(), || {
            chunks(&runtime) == 1 && db.hypertables().show_chunks("u").len() == 1
        });
        assert_eq!(rows(&runtime), [9999]);
        assert_eq!(left("u"), 1);
    }

    #[test]
    fn a_ttl_of_an_older_version_deletes_nothing_until_it_is_set_again() {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        run(&runtime, &format!("{CREATE} TTL '2h'"));
        forget(&runtime.db(), "t").expect("forget");
        insert(&runtime, now() - 9 * HOUR, 1);
        insert(&runtime, now(), 2);
        let retention = |runtime: &RedDBRuntime| {
            let sql = "SELECT retention_status, expired_row_count_estimate FROM red.retention WHERE name = 't'";
            let answer = runtime.execute_query(sql).expect(sql);
            let row = &answer.result.records[0];
            format!(
                "{:?} {:?}",
                row.get("retention_status"),
                row.get("expired_row_count_estimate")
            )
        };
        work_in_vain(&runtime, now());
        assert_eq!(rows(&runtime), [1, 2]);
        let status = retention(&runtime);
        assert!(
            status.contains("stored") && status.contains('1'),
            "{status}"
        );
        let error = refused(&runtime, "SELECT HYPERTABLE_SWEEP_EXPIRED('t') AS n");
        assert!(error.contains("HYPERTABLE_SET_TTL"), "{error}");
        assert_eq!(number(&runtime, "HYPERTABLE_SWEEP_ALL_EXPIRED()"), 0);
        run(
            &runtime,
            "CREATE HYPERTABLE IF NOT EXISTS t TIME_COLUMN ts CHUNK_INTERVAL '1h' TTL '2h'",
        );
        run(&runtime, "SELECT HYPERTABLE_SET_TTL('t', NULL) AS ok");
        work_in_vain(&runtime, now());
        assert_eq!(rows(&runtime), [1, 2]);

        run(&runtime, "SELECT HYPERTABLE_SET_TTL('t', '2h') AS ok");
        work(&runtime, now(), || chunks(&runtime) == 1);
        assert_eq!(rows(&runtime), [2]);
        let status = retention(&runtime);
        assert!(status.contains("active"), "{status}");

        // A new table with this name starts anew.
        run(&runtime, "DROP TABLE t");
        run(&runtime, CREATE);
        assert!(!is_confirmed(&runtime.db(), "t").expect("setting"));
    }

    #[test]
    fn dropped_chunks_stay_dropped_after_a_restart() {
        let directory = tempfile::tempdir().expect("directory");
        let runtime = file(&directory);
        run(&runtime, CREATE);
        let start = later();
        for hour in 0..4 {
            insert(&runtime, start + hour * HOUR, hour);
        }
        runtime.checkpoint().expect("checkpoint");
        // The last row of the second chunk is exactly on the limit.
        let call = format!("HYPERTABLE_DROP_CHUNKS_BEFORE('t', {})", start + HOUR);
        assert_eq!(number(&runtime, &call), 2);
        insert(&runtime, start + MINUTE, 7);
        drop(runtime);

        let runtime = file(&directory);
        work(&runtime, now(), || {
            marks(&runtime.db(), "t").expect("marks").is_empty()
        });
        // Row 7 came after the statement.
        assert_eq!(rows(&runtime), [2, 3, 7]);
        assert_eq!(chunks(&runtime), 3);
        drop(runtime);
        assert_eq!(rows(&file(&directory)), [2, 3, 7]);
    }

    #[test]
    fn a_wrong_time_deletes_nothing() {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        run(&runtime, &format!("{CREATE} TTL '2h'"));
        insert(&runtime, now(), 1);
        let future = now() + 10 * HOUR;
        for call in [
            format!("HYPERTABLE_SWEEP_EXPIRED('t', {future})"),
            format!("HYPERTABLE_SWEEP_ALL_EXPIRED({future})"),
            "HYPERTABLE_SWEEP_EXPIRED('t', -1)".to_string(),
            "HYPERTABLE_DROP_CHUNKS_BEFORE('t', -1)".to_string(),
            "HYPERTABLE_DROP_CHUNKS_BEFORE('t', 'yesterday')".to_string(),
            "HYPERTABLE_SET_TTL('t', 0)".to_string(),
            "HYPERTABLE_SET_TTL('t', '0h')".to_string(),
            "HYPERTABLE_SET_TTL('t', 'soon')".to_string(),
        ] {
            refused(&runtime, &format!("SELECT {call} AS n"));
        }
        assert_eq!(number(&runtime, "HYPERTABLE_GET_TTL('t')") as u64, 2 * HOUR);
        work_in_vain(&runtime, now());
        assert_eq!(rows(&runtime), [1]);
    }

    #[test]
    fn a_chunk_stays_on_the_list_while_its_rows_are_stored() {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        run(&runtime, CREATE);
        insert(&runtime, HOUR, 1);
        let db = runtime.db();
        let row = db.store().get_collection("t").expect("table");
        let row = row.query_all(|_| true).pop().expect("row");
        let registry = db.hypertables();
        let remove = || {
            registry.watch_listings("t");
            registry.remove_empty_chunks("t", u64::MAX, &BTreeSet::new())
        };
        assert_eq!(remove(), 1);

        // Listed before the pass, stored after it.
        let listed = super::super::chunk_list::list_chunks_of_new_rows(&db, "t", [&row]);
        assert_eq!(chunks(&runtime), 1);
        assert_eq!(remove(), 1);
        drop(listed);
        assert_eq!(chunks(&runtime), 1);

        // Listed during the pass.
        registry.watch_listings("t");
        registry.route("t", HOUR);
        let gone = registry.remove_empty_chunks("t", u64::MAX, &BTreeSet::new());
        assert_eq!((gone, chunks(&runtime)), (0, 1));

        // The pass saw a row.
        registry.watch_listings("t");
        let gone = registry.remove_empty_chunks("t", u64::MAX, &BTreeSet::from([HOUR]));
        assert_eq!((gone, chunks(&runtime)), (0, 1));
    }
}
