//! Issue #584 — DeclarativeRetention slice 12.
//!
//! Background sweeper that physically removes rows whose timestamp column has fallen beyond the collection's
//! retention window. The
//! lazy-on-scan filter from slice 11 (`retention_filter`) hides
//! expired rows from reads the moment a policy is set; this slice
//! complements that filter with a low-priority background task that
//! reclaims storage in bounded batches.
//!
//! Mutable and append-only collection sweeps execute deletes through the standard
//! `RedDBRuntime::execute_query` chokepoint (`DELETE FROM <collection>
//! WHERE <timestamp> < <cutoff>`) so that WAL participation, snapshot guards and
//! event emission ride on the same single code path as user-issued
//! DELETEs — replicas replay sweeper deletes deterministically with
//! no special handling on the replication side. The scoped maintenance
//! context permits retention deletes on append-only collections while manual
//! DELETE remains prohibited. No external segment manifest is published.
//!
//! Per-collection runtime state (`last_sweep_at_ms`, `rows_swept_total`,
//! `segments_retired_total`, `last_pending_estimate`) lives on
//! `RuntimeInner::retention_sweeper` and is surfaced via the sweeper
//! columns on `red.retention`.
//! State is in-memory only — counters reset across restart, mirroring
//! the existing materialized-view scheduler state.

use std::cell::Cell;
use std::cell::RefCell;
use std::collections::HashMap;

thread_local! {
    static DELETE_LIMIT: Cell<Option<usize>> = const { Cell::new(None) };
    static TTL_EXPIRY_NOW_MS: Cell<Option<u64>> = const { Cell::new(None) };
    static TTL_CASCADE_IDS: RefCell<Option<std::collections::HashSet<crate::storage::EntityId>>> = const { RefCell::new(None) };
    static EXPLICIT_RETENTION_NOW_MS: Cell<Option<u64>> = const { Cell::new(None) };
    static TIMESTAMP_CONTEXT: RefCell<Option<(String, String)>> = const { RefCell::new(None) };
    static DELETE_CANDIDATES: RefCell<Option<Vec<crate::storage::EntityId>>> = const { RefCell::new(None) };
}

pub(crate) fn with_ttl_delete_candidates<T>(
    candidates: Vec<crate::storage::EntityId>,
    collection: &str,
    now_ms: u64,
    f: impl FnOnce() -> T,
) -> T {
    with_ttl_delete_candidates_and_cascades(
        candidates,
        std::collections::HashSet::new(),
        collection,
        now_ms,
        f,
    )
}

pub(crate) fn with_ttl_delete_candidates_and_cascades<T>(
    candidates: Vec<crate::storage::EntityId>,
    cascade_ids: std::collections::HashSet<crate::storage::EntityId>,
    collection: &str,
    now_ms: u64,
    f: impl FnOnce() -> T,
) -> T {
    struct Restore(
        Option<u64>,
        Option<std::collections::HashSet<crate::storage::EntityId>>,
    );
    impl Drop for Restore {
        fn drop(&mut self) {
            TTL_EXPIRY_NOW_MS.with(|slot| slot.set(self.0));
            TTL_CASCADE_IDS.with(|slot| *slot.borrow_mut() = self.1.take());
        }
    }
    let previous = TTL_EXPIRY_NOW_MS.with(|slot| slot.replace(Some(now_ms)));
    let previous_cascades =
        TTL_CASCADE_IDS.with(|slot| slot.replace((!cascade_ids.is_empty()).then_some(cascade_ids)));
    let _restore = Restore(previous, previous_cascades);
    with_delete_candidates(candidates, collection, "rid", f)
}

pub(crate) fn is_ttl_cascade_entity(collection: &str, id: crate::storage::EntityId) -> bool {
    let same_collection = TIMESTAMP_CONTEXT.with(|slot| {
        slot.borrow()
            .as_ref()
            .is_some_and(|(name, _)| name == collection)
    });
    same_collection
        && TTL_CASCADE_IDS.with(|slot| slot.borrow().as_ref().is_some_and(|set| set.contains(&id)))
}

pub(crate) fn ttl_expiry_now_ms() -> Option<u64> {
    TTL_EXPIRY_NOW_MS.with(Cell::get)
}

pub(crate) fn with_explicit_retention_delete_candidates<T>(
    candidates: Vec<crate::storage::EntityId>,
    collection: &str,
    now_ms: u64,
    f: impl FnOnce() -> T,
) -> T {
    struct Restore(Option<u64>);
    impl Drop for Restore {
        fn drop(&mut self) {
            EXPLICIT_RETENTION_NOW_MS.with(|slot| slot.set(self.0));
        }
    }
    let previous = EXPLICIT_RETENTION_NOW_MS.with(|slot| slot.replace(Some(now_ms)));
    let _restore = Restore(previous);
    with_delete_candidates(candidates, collection, "rid", f)
}

pub(crate) fn explicit_retention_now_ms(collection: &str) -> Option<u64> {
    let same_collection = TIMESTAMP_CONTEXT.with(|slot| {
        slot.borrow()
            .as_ref()
            .is_some_and(|(name, _)| name == collection)
    });
    same_collection
        .then(|| EXPLICIT_RETENTION_NOW_MS.with(Cell::get))
        .flatten()
}

pub(crate) fn with_delete_candidates<T>(
    candidates: Vec<crate::storage::EntityId>,
    collection: &str,
    column: &str,
    f: impl FnOnce() -> T,
) -> T {
    struct Restore(Option<Vec<crate::storage::EntityId>>);
    impl Drop for Restore {
        fn drop(&mut self) {
            DELETE_CANDIDATES.with(|slot| *slot.borrow_mut() = self.0.take());
        }
    }
    let limit = candidates.len();
    let previous = DELETE_CANDIDATES.with(|slot| slot.replace(Some(candidates)));
    let _restore = Restore(previous);
    with_delete_limit(limit, collection, column, f)
}

/// Only the engine's scoped retention statement may delete append-only rows.
/// The collection identity prevents the exemption leaking into trigger writes.
pub(crate) fn is_retention_delete(collection: &str) -> bool {
    DELETE_CANDIDATES.with(|slot| slot.borrow().is_some())
        && TIMESTAMP_CONTEXT.with(|slot| {
            slot.borrow()
                .as_ref()
                .is_some_and(|(name, _)| name == collection)
        })
}

pub(crate) fn take_delete_candidates() -> Option<Vec<crate::storage::EntityId>> {
    DELETE_CANDIDATES.with(|slot| slot.borrow_mut().take())
}

/// Scope the limit to the synchronous maintenance statement and restore it on
/// every exit, including unwinding. The DELETE consumes it before publication.
pub(crate) fn with_delete_limit<T>(
    limit: usize,
    collection: &str,
    column: &str,
    f: impl FnOnce() -> T,
) -> T {
    struct Restore(Option<usize>, Option<(String, String)>);
    impl Drop for Restore {
        fn drop(&mut self) {
            DELETE_LIMIT.with(|slot| slot.set(self.0));
            TIMESTAMP_CONTEXT.with(|slot| *slot.borrow_mut() = self.1.take());
        }
    }
    let previous = DELETE_LIMIT.with(|slot| slot.replace(Some(limit)));
    let previous_context = TIMESTAMP_CONTEXT
        .with(|slot| slot.replace(Some((collection.to_owned(), column.to_owned()))));
    let _restore = Restore(previous, previous_context);
    f()
}

/// Whether this thread runs the server's own cleanup of old rows.
pub(crate) fn is_cleaning() -> bool {
    TIMESTAMP_CONTEXT.with(|slot| slot.borrow().is_some())
}

pub(crate) fn take_delete_limit() -> Option<usize> {
    DELETE_LIMIT.with(Cell::take)
}

pub(crate) fn cutoff_ms(now_ms: u64, retention_ms: u64) -> i64 {
    let cutoff = i128::from(now_ms) - i128::from(retention_ms);
    cutoff.clamp(i128::from(i64::MIN), i128::from(i64::MAX)) as i64
}

/// Resolve automatic timestamps in milliseconds only within the scoped
/// maintenance DELETE. Missing legacy values use the conservative end of the
/// stored second; malformed values do not qualify for deletion.
pub(crate) fn maintenance_timestamp(
    entity: &crate::storage::UnifiedEntity,
    field: &str,
) -> Option<reddb_types::Value> {
    let active = TIMESTAMP_CONTEXT.with(|slot| {
        slot.borrow().as_ref().is_some_and(|(collection, column)| {
            collection == entity.kind.collection()
                && column == field
                && matches!(field, "created_at" | "updated_at")
        })
    });
    if !active {
        return None;
    }
    let value = entity.data.as_row().and_then(|row| row.get_field(field));
    let millis = match value {
        Some(reddb_types::Value::TimestampMs(value))
        | Some(reddb_types::Value::BigInt(value))
        | Some(reddb_types::Value::Integer(value)) => Some(*value),
        Some(reddb_types::Value::Timestamp(value)) => value.checked_mul(1_000),
        Some(reddb_types::Value::UnsignedInteger(value)) => i64::try_from(*value).ok(),
        Some(_) => None,
        None => {
            let seconds = if field == "created_at" {
                entity.created_at
            } else {
                entity.updated_at
            };
            i64::try_from(seconds)
                .ok()
                .and_then(|seconds| seconds.checked_mul(1_000))
                .and_then(|millis| millis.checked_add(999))
        }
    };
    Some(
        millis
            .map(reddb_types::Value::Integer)
            .unwrap_or(reddb_types::Value::Null),
    )
}

/// Default per-tick batch size for the background sweeper. Acceptance
/// criterion: `default batch size red.retention.sweeper_batch (e.g.
/// 1000)`. Kept low enough that one tick is bounded work — the
/// sweeper never holds locks long enough to block the write path.
pub(crate) const DEFAULT_SWEEPER_BATCH: usize = 1_000;

/// A cold delete materializes each row before publishing its tombstone. Keep
/// one disk-resident tick small enough that foreground reads can run between
/// maintenance batches. The hot resident path retains the 1,000-row default.
/// Qualification bound: 32 cold rows x about 30 ms/row is about one second.
pub(crate) const DISK_RESIDENT_SWEEPER_BATCH: usize = 32;

/// Per-collection sweeper state surfaced on `red.retention`.
#[derive(Debug, Clone, Default)]
pub(crate) struct SweeperState {
    /// Wall-clock millis of the last sweep attempt — `0` until the
    /// sweeper first ticked the collection.
    pub last_sweep_at_ms: u64,
    /// Cumulative rows reclaimed since boot.
    pub rows_swept_total: u64,
    /// Cumulative append-only segments retired since boot.
    pub segments_retired_total: u64,
    /// Conservative signal that a full batch or an error may have left
    /// work for the next tick. This is not an exact backlog count.
    pub last_pending_estimate: u64,
    /// Cumulative individual-TTL rows reclaimed since boot.
    pub ttl_rows_swept_total: u64,
    /// Conservative remaining due rows after the latest bounded TTL tick.
    pub ttl_pending_estimate: u64,
    /// Duration of the latest individual-TTL tick for this collection.
    pub ttl_last_sweep_duration_ms: u64,
    /// Exclusive expiry-index position for the next bounded TTL page.
    pub(super) ttl_after: Option<(u64, crate::storage::EntityId)>,
}

/// Per-runtime sweeper state map. Keyed by collection name.
/// What the sweeper did to one collection over a reporting interval.
#[derive(Debug, Clone)]
pub(crate) struct SweepActivity {
    since: std::time::Instant,
    pub(crate) ticks: u64,
    /// Positions inspected.
    pub(crate) positions: u64,
    /// Rows handed to the removing statement.
    pub(crate) candidates: u64,
    pub(crate) removed: u64,
    /// Ticks whose every candidate was read as expired.
    pub(crate) ordered_ticks: u64,
}

impl SweepActivity {
    fn starting(since: std::time::Instant) -> Self {
        Self {
            since,
            ticks: 0,
            positions: 0,
            candidates: 0,
            removed: 0,
            ordered_ticks: 0,
        }
    }
}

/// How often a retention sweep that removes nothing is reported.
const UNREMOVED_REPORT_INTERVAL: std::time::Duration = std::time::Duration::from_secs(600);

/// What stands between an expired row and its removal, for the log: whether
/// the row can be read by id, whether it is already deleted, what kind of
/// value its timestamp column holds, and its age. No row content.
pub(crate) fn describe_unremoved(
    store: &crate::storage::unified::store::UnifiedStore,
    collection: &str,
    column: &str,
    id: crate::storage::EntityId,
    now_ms: u64,
) -> String {
    let entity = match store.try_get(collection, id, usize::MAX) {
        Ok(Some(entity)) => entity,
        Ok(None) => return "row not found by id".to_string(),
        Err(err) => return format!("row unreadable by id: {err}"),
    };
    let field = match entity.data.as_row().and_then(|row| row.get_field(column)) {
        None => "absent",
        Some(reddb_types::Value::TimestampMs(_)) => "TimestampMs",
        Some(reddb_types::Value::Timestamp(_)) => "Timestamp",
        Some(reddb_types::Value::BigInt(_)) => "BigInt",
        Some(reddb_types::Value::Integer(_)) => "Integer",
        Some(reddb_types::Value::UnsignedInteger(_)) => "UnsignedInteger",
        Some(reddb_types::Value::Null) => "Null",
        Some(_) => "other",
    };
    let age_days = (now_ms / 1_000).saturating_sub(entity.created_at) / 86_400;
    format!(
        "stored_in={} deleted={} {column}_field={field} age_days={age_days}",
        entity.kind.collection(),
        entity.xmax != 0,
    )
}

/// How often the pass over a collection swept in id order visits every
/// position instead, as the first pass after a start does. An event stamped
/// ahead of time stops every ordered pass in front of it, and one stamped by
/// a clock that later stepped back sits behind newer ids; this pass reaches
/// the expired rows behind both.
const ORDERED_FULL_PASS_INTERVAL: std::time::Duration = std::time::Duration::from_secs(6 * 3600);

#[derive(Default)]
pub(crate) struct RetentionSweeperState {
    states: HashMap<String, SweeperState>,
    cursors: HashMap<String, crate::storage::unified::store::MvccReclaimCursor>,
    /// Collections swept in id order: when their last pass over every
    /// position ended, or `None` while one is under way.
    full_passes: HashMap<String, Option<std::time::Instant>>,
    /// When a sweep that removed nothing was last reported, per collection.
    reported: HashMap<String, std::time::Instant>,
    /// Where the last ordered pass over a collection ended. Everything before
    /// it was expired then, so the next ordered pass starts there.
    ordered_from: HashMap<String, Vec<u8>>,
    /// What the sweeper did to each collection since its last summary.
    activity: HashMap<String, SweepActivity>,
    ttl_projection_cursors: HashMap<String, crate::storage::unified::store::MvccReclaimCursor>,
    next_collection: Option<String>,
    next_ttl_collection: Option<String>,
}

impl RetentionSweeperState {
    pub(crate) fn new() -> Self {
        Self {
            states: HashMap::new(),
            cursors: HashMap::new(),
            full_passes: HashMap::new(),
            reported: HashMap::new(),
            ordered_from: HashMap::new(),
            activity: HashMap::new(),
            ttl_projection_cursors: HashMap::new(),
            next_collection: None,
            next_ttl_collection: None,
        }
    }

    /// `ordered` is the expiry test of a collection whose rows expire in the
    /// order of their ids; its pass ends at the first row inside the window.
    /// The last value says whether every candidate was read as expired, which
    /// only an ordered pass can say: the others list every position.
    pub(crate) fn scan_tick(
        &mut self,
        store: &crate::storage::unified::store::UnifiedStore,
        collection: &str,
        budget: usize,
        ordered: Option<&dyn Fn(&crate::storage::UnifiedEntity) -> bool>,
    ) -> Result<(Vec<crate::storage::EntityId>, usize, bool), crate::storage::StoreError> {
        if !self.cursors.contains_key(collection) {
            let Some(cursor) = store.mvcc_reclaim_cursor(collection.to_owned()) else {
                return Ok((Vec::new(), 0, false));
            };
            self.cursors.insert(collection.to_owned(), cursor);
            let due = ordered.is_some()
                && self
                    .full_passes
                    .get(collection)
                    .copied()
                    .flatten()
                    .is_none_or(|ended| ended.elapsed() >= ORDERED_FULL_PASS_INTERVAL);
            if due {
                self.full_passes.insert(collection.to_owned(), None);
            } else if ordered.is_some() {
                // Rows before this point were read as expired by an earlier
                // pass. Walking them again on every pass re-read every
                // removed event still waiting for its version to be reclaimed.
                if let Some(from) = self.ordered_from.get(collection) {
                    self.cursors
                        .get_mut(collection)
                        .expect("cursor was inserted")
                        .resume_after(from.clone());
                }
            }
        }
        let cursor = self
            .cursors
            .get_mut(collection)
            .expect("cursor was inserted");
        let full = self.full_passes.get(collection) == Some(&None);
        // An ordered tick on a collection with nothing on disk also lists
        // every resident position.
        let in_order = ordered.is_some() && !full && cursor.reads_the_base_in_order();
        let (ids, scanned) = match ordered {
            Some(expired) if !full => store.retention_scan_ordered_tick(cursor, budget, expired)?,
            _ => store.retention_scan_tick(cursor, budget)?,
        };
        let result = (
            ids,
            scanned,
            in_order && !cursor.followed_into_resident_rows(),
        );
        if let Some(position) = cursor.ordered_position() {
            self.ordered_from.insert(collection.to_owned(), position);
        }
        if cursor.finished() {
            if ordered.is_some() && full && cursor.visited_every_position() {
                self.full_passes
                    .insert(collection.to_owned(), Some(std::time::Instant::now()));
            }
            self.cursors.remove(collection);
        }
        Ok(result)
    }

    pub(crate) fn next_collection(&self) -> Option<&str> {
        self.next_collection.as_deref()
    }

    /// Adds one tick to the collection's running summary and returns the
    /// summary once [`UNREMOVED_REPORT_INTERVAL`] has passed, if the sweeper
    /// submitted anything in it. An idle sweeper stays silent.
    pub(crate) fn note_activity(
        &mut self,
        collection: &str,
        positions: usize,
        candidates: usize,
        removed: u64,
        in_order: bool,
    ) -> Option<SweepActivity> {
        let now = std::time::Instant::now();
        let activity = self
            .activity
            .entry(collection.to_owned())
            .or_insert_with(|| SweepActivity::starting(now));
        activity.ticks += 1;
        activity.positions += positions as u64;
        activity.candidates += candidates as u64;
        activity.removed += removed;
        activity.ordered_ticks += u64::from(in_order);
        if now.duration_since(activity.since) < UNREMOVED_REPORT_INTERVAL {
            return None;
        }
        let summary = std::mem::replace(activity, SweepActivity::starting(now));
        (summary.candidates != 0).then_some(summary)
    }

    /// Whether a sweep of `collection` that removed nothing is due a log line.
    /// The sweeper ticks twice a second; a standing fault says so once every
    /// [`UNREMOVED_REPORT_INTERVAL`].
    pub(crate) fn report_unremoved(&mut self, collection: &str) -> bool {
        let now = std::time::Instant::now();
        match self.reported.get(collection) {
            Some(last) if now.duration_since(*last) < UNREMOVED_REPORT_INTERVAL => false,
            _ => {
                self.reported.insert(collection.to_owned(), now);
                true
            }
        }
    }

    /// Whether a pass over the collection is under way.
    #[cfg(test)]
    pub(crate) fn pass_in_progress(&self, collection: &str) -> bool {
        self.cursors.contains_key(collection)
    }

    /// Whether a sweep of the collection was ever reported as removing none
    /// of the rows it read as expired.
    #[cfg(test)]
    pub(crate) fn unremoved_reported(&self, collection: &str) -> bool {
        self.reported.contains_key(collection)
    }

    pub(crate) fn rebuild_ttl_projection_tick(
        &mut self,
        store: &crate::storage::unified::store::UnifiedStore,
        collection: &str,
        budget: usize,
    ) -> Result<(usize, bool), crate::storage::StoreError> {
        if !self.ttl_projection_cursors.contains_key(collection) {
            let Some(cursor) = store.mvcc_reclaim_cursor(collection.to_owned()) else {
                return Ok((0, true));
            };
            self.ttl_projection_cursors
                .insert(collection.to_owned(), cursor);
        }
        let cursor = self
            .ttl_projection_cursors
            .get_mut(collection)
            .expect("TTL projection cursor was inserted");
        let (ids, scanned) = store.retention_scan_tick(cursor, budget)?;
        let manager = store
            .get_collection(collection)
            .ok_or_else(|| crate::storage::StoreError::CollectionNotFound(collection.into()))?;
        for id in ids {
            manager.rebuild_metadata_expiry(id)?;
        }
        let complete = cursor.finished();
        if complete {
            self.ttl_projection_cursors.remove(collection);
            manager.mark_metadata_expiry_projection_ready();
        }
        Ok((scanned, complete))
    }

    pub(crate) fn resume_at(&mut self, collection: String) {
        self.next_collection = Some(collection);
    }

    pub(crate) fn next_ttl_collection(&self) -> Option<&str> {
        self.next_ttl_collection.as_deref()
    }

    pub(crate) fn resume_ttl_at(&mut self, collection: String) {
        self.next_ttl_collection = Some(collection);
    }

    /// Snapshot of every tracked collection's sweeper state.
    pub(crate) fn snapshot(&self) -> Vec<(String, SweeperState)> {
        self.states
            .iter()
            .map(|(name, state)| (name.clone(), state.clone()))
            .collect()
    }

    /// Lookup the sweeper state for `collection`. Returns a fresh
    /// `SweeperState::default()` when the collection has never been
    /// ticked — keeps the call-site free of `Option` plumbing.
    pub(crate) fn get(&self, collection: &str) -> SweeperState {
        self.states.get(collection).cloned().unwrap_or_default()
    }

    /// Record the outcome of a sweeper tick.
    pub(crate) fn record_tick(
        &mut self,
        collection: &str,
        rows_swept: u64,
        pending_estimate: u64,
        at_unix_ms: u64,
    ) {
        let entry = self.states.entry(collection.to_string()).or_default();
        entry.last_sweep_at_ms = at_unix_ms;
        entry.rows_swept_total = entry.rows_swept_total.saturating_add(rows_swept);
        entry.last_pending_estimate = pending_estimate;
    }

    pub(crate) fn record_ttl_tick(
        &mut self,
        collection: &str,
        rows_swept: u64,
        pending_estimate: u64,
        duration_ms: u64,
        at_unix_ms: u64,
        after: Option<(u64, crate::storage::EntityId)>,
    ) {
        let entry = self.states.entry(collection.to_string()).or_default();
        entry.ttl_after = after;
        entry.last_sweep_at_ms = at_unix_ms;
        entry.ttl_rows_swept_total = entry.ttl_rows_swept_total.saturating_add(rows_swept);
        entry.ttl_pending_estimate = pending_estimate;
        entry.ttl_last_sweep_duration_ms = duration_ms;
    }

    pub(crate) fn record_segments_retired(
        &mut self,
        collection: &str,
        segments_retired: u64,
        at_unix_ms: u64,
    ) {
        let entry = self.states.entry(collection.to_string()).or_default();
        entry.last_sweep_at_ms = at_unix_ms;
        entry.segments_retired_total = entry
            .segments_retired_total
            .saturating_add(segments_retired);
    }

    /// Drop bookkeeping for a collection (DROP TABLE / DROP COLLECTION).
    pub(crate) fn forget(&mut self, collection: &str) {
        self.states.remove(collection);
        self.cursors.remove(collection);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{RedDBOptions, RedDBRuntime};
    use reddb_types::Value;

    fn row_count(runtime: &RedDBRuntime, table: &str) -> u64 {
        let result = runtime
            .execute_query(&format!("SELECT COUNT(*) AS n FROM {table}"))
            .expect("count TTL rows");
        match result.result.records[0].get("n").expect("count") {
            Value::UnsignedInteger(value) => *value,
            Value::Integer(value) => u64::try_from(*value).expect("non-negative count"),
            value => panic!("unexpected count {value:?}"),
        }
    }

    #[test]
    fn maintenance_delete_limit_is_consumed_and_restored_on_unwind() {
        assert_eq!(take_delete_limit(), None);
        with_delete_limit(2, "events", "created_at", || {
            assert_eq!(take_delete_limit(), Some(2));
            assert_eq!(take_delete_limit(), None);
            let _ = std::panic::catch_unwind(|| {
                with_delete_limit(3, "events", "created_at", || panic!("test unwind"))
            });
            assert_eq!(take_delete_limit(), None);
        });
        assert_eq!(take_delete_limit(), None);
    }

    #[test]
    fn retention_cutoff_never_wraps_long_durations() {
        assert_eq!(cutoff_ms(10, 3), 7);
        assert_eq!(cutoff_ms(10, u64::MAX), i64::MIN);
        assert_eq!(cutoff_ms(u64::MAX, 0), i64::MAX);
    }

    #[test]
    fn individual_ttl_sweep_is_bounded_without_policy_call() {
        let mut runtime = RedDBRuntime::in_memory().expect("runtime");
        drop(runtime.background_tasks.take());
        runtime
            .execute_query("CREATE TABLE ttl_rows (id INTEGER)")
            .expect("table");
        for id in 0..5 {
            runtime
                .execute_query(&format!(
                    "INSERT INTO ttl_rows (id) VALUES ({id}) WITH EXPIRES AT 1"
                ))
                .expect("expired row");
        }
        runtime
            .execute_query("INSERT INTO ttl_rows (id) VALUES (99) WITH EXPIRES AT 9999999999999")
            .expect("future row");
        let manager = runtime
            .db()
            .store()
            .get_collection("ttl_rows")
            .expect("TTL manager");
        assert_eq!(manager.scheduled_metadata_expiry_count(), 6);
        assert_eq!(manager.expired_metadata_ids(2, 10).len(), 5);

        assert_eq!(runtime.sweep_individual_ttl_tick_at(2, 2), 2);
        assert_eq!(manager.scheduled_metadata_expiry_count(), 4);
        assert_eq!(runtime.sweep_individual_ttl_tick_at(2, 2), 2);
        assert_eq!(manager.scheduled_metadata_expiry_count(), 2);
        assert_eq!(runtime.sweep_individual_ttl_tick_at(2, 2), 1);
        assert_eq!(manager.scheduled_metadata_expiry_count(), 1);

        let metrics = runtime
            .execute_query(
                "SELECT ttl_rows_swept_total, ttl_pending_sweep_estimate, \
                 ttl_last_sweep_duration_ms FROM red.retention WHERE name = 'ttl_rows'",
            )
            .expect("TTL retention metrics");
        let row = &metrics.result.records[0];
        assert_eq!(
            row.get("ttl_rows_swept_total"),
            Some(&Value::UnsignedInteger(5))
        );
        assert_eq!(
            row.get("ttl_pending_sweep_estimate"),
            Some(&Value::UnsignedInteger(0))
        );
        assert!(matches!(
            row.get("ttl_last_sweep_duration_ms"),
            Some(Value::UnsignedInteger(_))
        ));
    }

    #[test]
    fn background_sweeper_expires_individual_ttl_without_policy_call() {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        runtime
            .execute_query("CREATE TABLE ttl_background (id INTEGER)")
            .expect("table");
        runtime
            .execute_query("INSERT INTO ttl_background (id) VALUES (1) WITH EXPIRES AT 1")
            .expect("expired row");
        let manager = runtime
            .db()
            .store()
            .get_collection("ttl_background")
            .expect("TTL manager");

        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(3);
        while manager.scheduled_metadata_expiry_count() != 0 && std::time::Instant::now() < deadline
        {
            std::thread::sleep(std::time::Duration::from_millis(20));
        }

        assert_eq!(manager.scheduled_metadata_expiry_count(), 0);
        assert_eq!(row_count(&runtime, "ttl_background"), 0);
    }

    #[test]
    fn expired_rows_are_invisible_on_the_primary_before_the_sweeper_deletes_them() {
        let mut runtime = RedDBRuntime::in_memory().expect("runtime");
        drop(runtime.background_tasks.take());
        runtime
            .execute_query("CREATE TABLE ttl_primary_visibility (id INTEGER)")
            .expect("table");
        runtime
            .execute_query("INSERT INTO ttl_primary_visibility (id) VALUES (1) WITH EXPIRES AT 1")
            .expect("expired row");

        let result = runtime
            .execute_query("SELECT id FROM ttl_primary_visibility")
            .expect("select expired row");

        assert!(
            result.result.records.is_empty(),
            "primary reads must not expose logically expired rows before bounded physical cleanup"
        );
    }

    #[test]
    fn grouped_aggregates_exclude_expired_rows_before_the_sweeper_deletes_them() {
        let mut runtime = RedDBRuntime::in_memory().expect("runtime");
        drop(runtime.background_tasks.take());
        runtime
            .execute_query("CREATE TABLE ttl_grouped_visibility (bucket TEXT, id INTEGER)")
            .expect("table");
        runtime
            .execute_query("INSERT INTO ttl_grouped_visibility (bucket, id) VALUES ('live', 1)")
            .expect("live row");
        runtime
            .execute_query(
                "INSERT INTO ttl_grouped_visibility (bucket, id) VALUES ('expired', 2) \
                 WITH EXPIRES AT 1",
            )
            .expect("expired row");

        let result = runtime
            .execute_query(
                "SELECT bucket, COUNT(*) AS n FROM ttl_grouped_visibility GROUP BY bucket",
            )
            .expect("grouped count");

        assert_eq!(result.result.records.len(), 1);
        assert_eq!(
            result.result.records[0].get("bucket"),
            Some(&Value::text("live"))
        );
    }

    #[test]
    fn bounded_ttl_sweeps_allow_concurrent_reads_and_writes() {
        let mut runtime = RedDBRuntime::in_memory().expect("runtime");
        drop(runtime.background_tasks.take());
        runtime
            .execute_query("CREATE TABLE ttl_concurrent (id INTEGER)")
            .expect("table");
        for id in 0..16 {
            runtime
                .execute_query(&format!(
                    "INSERT INTO ttl_concurrent (id) VALUES ({id}) WITH EXPIRES AT 1"
                ))
                .expect("expired row");
        }

        let reader_runtime = runtime.clone();
        let reader = std::thread::spawn(move || {
            for _ in 0..32 {
                let result = reader_runtime
                    .execute_query("SELECT 1")
                    .expect("scalar read");
                assert_eq!(result.result.records.len(), 1);
            }
        });
        let writer_runtime = runtime.clone();
        let writer = std::thread::spawn(move || {
            for id in 100..116 {
                writer_runtime
                    .execute_query(&format!(
                        "INSERT INTO ttl_concurrent (id) VALUES ({id}) \
                         WITH EXPIRES AT 9999999999999"
                    ))
                    .expect("concurrent future row");
            }
        });

        let mut swept = 0;
        while swept < 16 {
            let batch = runtime.sweep_individual_ttl_tick_at(4, 2);
            assert!(batch <= 4);
            swept += batch;
        }
        reader.join().expect("reader thread");
        writer.join().expect("writer thread");
        assert_eq!(swept, 16);
        assert_eq!(row_count(&runtime, "ttl_concurrent"), 16);
    }

    #[test]
    fn ttl_reclamation_returns_pages_for_reuse() {
        let directory = tempfile::tempdir().expect("TTL reuse fixture");
        let path = directory.path().join("ttl-reuse.rdb");
        let mut runtime = RedDBRuntime::with_options(
            RedDBOptions::persistent(&path)
                .with_memory_budget(32 * 1024 * 1024)
                .with_bounded_disk_residency(true),
        )
        .expect("runtime");
        drop(runtime.background_tasks.take());
        runtime
            .execute_query("CREATE TABLE ttl_reuse (id INTEGER, payload TEXT)")
            .expect("table");
        let payload = "x".repeat(64 * 1024);
        for id in 0..8 {
            runtime
                .execute_query_with_params(
                    "INSERT INTO ttl_reuse (id, payload) VALUES ($1, $2) WITH EXPIRES AT 1",
                    &[Value::Integer(id), Value::text(payload.clone())],
                )
                .expect("TTL payload");
        }
        runtime.checkpoint().expect("initial checkpoint");
        let (initial_page_count, initial_in_use) = {
            let db = runtime.db();
            let store = db.store();
            let pager = store.pager().expect("pager");
            let pages = pager.page_count().expect("initial page count");
            (
                pages,
                pages - pager.free_page_count().expect("initial free pages"),
            )
        };
        let mut swept = 0;
        while swept < 8 {
            swept += runtime.sweep_individual_ttl_tick_at(2, 2);
        }
        runtime.checkpoint().expect("tombstone checkpoint");

        let store = runtime.db().store();
        let mut cursor = store
            .mvcc_reclaim_cursor("ttl_reuse".into())
            .expect("TTL GC cursor");
        let mut reclaimed = 0;
        for _ in 0..64 {
            reclaimed += store
                .reclaim_mvcc_tick(
                    &mut cursor,
                    &runtime.snapshot_manager(),
                    runtime.mvcc_vacuum_cutoff_xid(),
                    32,
                    8,
                )
                .expect("TTL MVCC reclaim");
            if cursor.finished() {
                break;
            }
        }
        assert!(cursor.finished());
        assert_eq!(reclaimed, 8);
        drop(cursor);
        for _ in 0..3 {
            runtime.checkpoint().expect("publish free pages");
        }
        let pager = store.pager().expect("pager");
        let total_before_reuse = pager.page_count().expect("page count");
        let free_before_reuse = pager.free_page_count().expect("free pages");

        for id in 100..108 {
            runtime
                .execute_query_with_params(
                    "INSERT INTO ttl_reuse (id, payload) VALUES ($1, $2) \
                     WITH EXPIRES AT 9999999999999",
                    &[Value::Integer(id), Value::text(payload.clone())],
                )
                .expect("replacement payload");
        }
        runtime.checkpoint().expect("reuse checkpoint");
        let total_after_reuse = pager.page_count().expect("page count after reuse");
        let in_use_after_reuse =
            total_after_reuse - pager.free_page_count().expect("free pages after reuse");
        // Pages a checkpoint retires are free from the next publication, so
        // the file may grow by one checkpoint's rewrite after the sweep. The
        // replacement payloads must fit in the pages the reclaim returned,
        // and no reclaimed page may stay in use.
        assert!(
            total_after_reuse <= total_before_reuse.saturating_add(16)
                && in_use_after_reuse <= initial_in_use.saturating_add(16),
            "replacement TTL payloads failed to reuse the initial allocation: \
             initial={initial_page_count} (in use {initial_in_use}), before reuse={total_before_reuse} \
             (free {free_before_reuse}), after reuse={total_after_reuse} (in use {in_use_after_reuse})"
        );
    }

    #[test]
    fn persisted_ttl_deadlines_rebuild_without_materializing_the_collection() {
        let directory = tempfile::tempdir().expect("TTL fixture");
        let options = RedDBOptions::persistent(directory.path().join("ttl.rdb"))
            .with_memory_budget(64 * 1024 * 1024)
            .with_storage_profile(
                crate::storage::profile::StorageDeployPreset::PrimaryReplicaDev.selection(),
            )
            .expect("profile");
        let deadline = 9_000_000_000_000u64;
        let mut runtime = RedDBRuntime::with_options(options.clone()).expect("seed runtime");
        drop(runtime.background_tasks.take());
        runtime
            .execute_query("CREATE TABLE ttl_restart (id INTEGER)")
            .expect("table");
        for id in 0..3 {
            runtime
                .execute_query(&format!(
                    "INSERT INTO ttl_restart (id) VALUES ({id}) WITH EXPIRES AT {deadline}"
                ))
                .expect("future row");
        }
        assert_eq!(runtime.sweep_individual_ttl_tick_at(2, deadline), 2);
        assert_eq!(row_count(&runtime, "ttl_restart"), 1);
        assert_eq!(
            runtime
                .db()
                .store()
                .get_collection("ttl_restart")
                .expect("TTL collection before checkpoint")
                .scheduled_metadata_expiry_count(),
            1
        );
        runtime
            .flush()
            .expect("checkpoint during bounded sweep backlog");
        drop(runtime);

        let mut runtime = crate::storage::RedDB::with_disk_residency_for_qualification(|| {
            RedDBRuntime::with_options(options)
        })
        .expect("reopen disk-resident runtime");
        drop(runtime.background_tasks.take());
        let manager = runtime
            .db()
            .store()
            .get_collection("ttl_restart")
            .expect("TTL collection");
        assert_eq!(manager.scheduled_metadata_expiry_count(), 1);
        assert_eq!(runtime.sweep_individual_ttl_tick_at(2, deadline), 1);
        assert_eq!(row_count(&runtime, "ttl_restart"), 0);
        drop(manager);
        drop(runtime);
    }

    #[test]
    fn disk_resident_ttl_tick_caps_cold_delete_work() {
        let directory = tempfile::tempdir().expect("TTL cold-delete fixture");
        let options = RedDBOptions::persistent(directory.path().join("ttl-cold.rdb"))
            .with_memory_budget(64 * 1024 * 1024)
            .with_bounded_disk_residency(true);
        {
            let mut runtime = RedDBRuntime::with_options(options.clone()).expect("seed runtime");
            drop(runtime.background_tasks.take());
            runtime
                .execute_query("CREATE TABLE ttl_cold (id INTEGER)")
                .expect("table");
            let values = (0..64)
                .map(|id| format!("({id})"))
                .collect::<Vec<_>>()
                .join(",");
            runtime
                .execute_query(&format!(
                    "INSERT INTO ttl_cold (id) VALUES {values} WITH EXPIRES AT 1"
                ))
                .expect("expired rows");
            runtime.flush().expect("persist cold TTL fixture");
        }

        let mut runtime = crate::storage::RedDB::with_disk_residency_for_qualification(|| {
            RedDBRuntime::with_options(options)
        })
        .expect("reopen disk-resident runtime");
        drop(runtime.background_tasks.take());

        let swept = runtime.sweep_individual_ttl_tick_at(DEFAULT_SWEEPER_BATCH, 2);
        assert_eq!(
            swept, 32,
            "one disk-resident maintenance tick must cap cold row materialization"
        );
        assert_eq!(
            runtime
                .db()
                .store()
                .get_collection("ttl_cold")
                .expect("cold TTL collection")
                .scheduled_metadata_expiry_count(),
            32,
            "logical expiry must remain queued for later physical ticks"
        );
        assert_eq!(row_count(&runtime, "ttl_cold"), 0);
    }

    #[test]
    fn legacy_timestamp_fallback_is_conservative_and_scoped() {
        use crate::storage::{EntityId, UnifiedEntity};
        let mut entity = UnifiedEntity::table_row(EntityId::new(1), "events", 1, vec![]);
        entity.created_at = 10;
        assert_eq!(maintenance_timestamp(&entity, "created_at"), None);
        with_delete_limit(1, "events", "created_at", || {
            assert_eq!(
                maintenance_timestamp(&entity, "created_at"),
                Some(reddb_types::Value::Integer(10_999))
            );
            assert_eq!(maintenance_timestamp(&entity, "updated_at"), None);
        });
        assert_eq!(maintenance_timestamp(&entity, "created_at"), None);
    }

    #[test]
    fn record_tick_accumulates_rows_swept_total() {
        let mut state = RetentionSweeperState::new();
        state.record_tick("events", 100, 50, 1_000);
        state.record_tick("events", 50, 0, 2_000);
        let s = state.get("events");
        assert_eq!(s.rows_swept_total, 150);
        assert_eq!(s.segments_retired_total, 0);
        assert_eq!(s.last_pending_estimate, 0);
        assert_eq!(s.last_sweep_at_ms, 2_000);
    }

    #[test]
    fn record_segments_retired_accumulates_without_rows() {
        let mut state = RetentionSweeperState::new();
        state.record_segments_retired("events", 1, 1_000);
        state.record_segments_retired("events", 2, 2_000);
        let s = state.get("events");
        assert_eq!(s.rows_swept_total, 0);
        assert_eq!(s.segments_retired_total, 3);
        assert_eq!(s.last_sweep_at_ms, 2_000);
    }

    #[test]
    fn get_unknown_collection_returns_zeroed_state() {
        let state = RetentionSweeperState::new();
        let s = state.get("missing");
        assert_eq!(s.last_sweep_at_ms, 0);
        assert_eq!(s.rows_swept_total, 0);
        assert_eq!(s.last_pending_estimate, 0);
    }

    #[test]
    fn b95_table_and_hypertable_snapshot_never_resurrects_swept_ttl_across_resident_paged_overlay()
    {
        use crate::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
        use reddb_types::Value;

        #[derive(Clone, Copy, Debug)]
        enum StorageLayout {
            Resident,
            Paged,
            PagedOverlay,
        }

        let single_int = |rt: &RedDBRuntime, sql: &str, col: &str| -> i64 {
            let res = rt
                .execute_query(sql)
                .unwrap_or_else(|e| panic!("`{sql}`: {e}"));
            match res.result.records.first().and_then(|r| r.get(col)) {
                Some(Value::Integer(n)) => *n,
                Some(Value::BigInt(n)) => *n,
                Some(Value::UnsignedInteger(n)) => *n as i64,
                other => panic!("unexpected `{col}` for `{sql}`: {other:?}"),
            }
        };

        for is_hypertable in [false, true] {
            for layout in [
                StorageLayout::Resident,
                StorageLayout::Paged,
                StorageLayout::PagedOverlay,
            ] {
                for begin_sql in ["BEGIN", "BEGIN ISOLATION LEVEL REPEATABLE READ"] {
                    let dir = tempfile::tempdir().expect("tempdir");
                    let path = dir.path().join("b95_ttl.rdb");
                    let opts = match layout {
                        StorageLayout::Resident => crate::api::RedDBOptions::persistent(&path)
                            .with_bounded_disk_residency(false),
                        StorageLayout::Paged | StorageLayout::PagedOverlay => {
                            crate::api::RedDBOptions::persistent(&path)
                                .with_bounded_disk_residency(true)
                        }
                    };
                    let mut rt = RedDBRuntime::with_options(opts).expect("open rt");
                    drop(rt.background_tasks.take());
                    rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
                        .expect("disable cache");

                    let coll = "b95_items";
                    if is_hypertable {
                        rt.execute_query(&format!(
                            "CREATE HYPERTABLE {coll} TIME_COLUMN ts CHUNK_INTERVAL '10s'"
                        ))
                        .expect("create hypertable");
                    } else {
                        rt.execute_query(&format!(
                            "CREATE TABLE {coll} (id INTEGER PRIMARY KEY, ts BIGINT NOT NULL, grp INTEGER NOT NULL, val INTEGER NOT NULL)"
                        ))
                        .expect("create table");
                    }

                    // Seed 4,096 live rows (val = 0..4095) in chunks so resident,
                    // paged B-tree leaves, and paged+overlay paths are all exercised.
                    for chunk in 0..16i64 {
                        let base = chunk * 256;
                        let vals: Vec<String> = (0..256i64)
                            .map(|off| {
                                let id = base + off;
                                let ts = 1_700_000_000_000_000_000i64 + id * 1_000_000;
                                format!("({id}, {ts}, {}, {id})", id % 8)
                            })
                            .collect();
                        rt.execute_query(&format!(
                            "INSERT INTO {coll} (id, ts, grp, val) VALUES {}",
                            vals.join(",")
                        ))
                        .expect("insert live batch");
                    }

                    // For PagedOverlay: checkpoint the 4,096 base rows first, then
                    // insert the expired sentinel into the dirty resident overlay.
                    if matches!(layout, StorageLayout::PagedOverlay) {
                        rt.checkpoint().expect("checkpoint base before overlay");
                    }

                    // Insert 1 already-expired sentinel row (val = 999999, WITH EXPIRES AT 1000).
                    rt.execute_query(&format!(
                        "INSERT INTO {coll} (id, ts, grp, val) VALUES (999999, 1700000099999000000, 0, 999999) WITH EXPIRES AT 1000"
                    ))
                    .expect("insert expired sentinel");

                    // For pure Paged: checkpoint AFTER inserting the expired sentinel so
                    // the sentinel itself lives on a cold paged B-tree leaf.
                    if matches!(layout, StorageLayout::Paged) {
                        rt.checkpoint().expect("checkpoint paged with sentinel");
                    }

                    let check_snapshot_reads = |phase: &str| {
                        // 1. GROUP BY SUM(cnt) == 4096 and MAX(val) == 4095 (NEVER 999999!)
                        let gb = rt
                            .execute_query(&format!(
                                "SELECT grp, COUNT(*) AS n, MAX(val) AS mx FROM {coll} GROUP BY grp ORDER BY grp ASC"
                            ))
                            .expect("group by");
                        let mut total_n = 0i64;
                        let mut global_mx = i64::MIN;
                        for rec in &gb.result.records {
                            let n = match rec.get("n") {
                                Some(Value::Integer(v)) => *v,
                                other => panic!("{phase} unexpected n={other:?}"),
                            };
                            let mx = match rec.get("mx") {
                                Some(Value::Integer(v)) => *v,
                                other => panic!("{phase} unexpected mx={other:?}"),
                            };
                            total_n += n;
                            global_mx = global_mx.max(mx);
                        }
                        assert_eq!(
                            total_n, 4_096,
                            "{phase} is_ht={is_hypertable} layout={layout:?} tx=`{begin_sql}` GROUP BY count resurrected sentinel"
                        );
                        assert_eq!(
                            global_mx, 4_095,
                            "{phase} is_ht={is_hypertable} layout={layout:?} tx=`{begin_sql}` GROUP BY max resurrected 999999"
                        );

                        // 2. Top-10 ORDER BY val DESC LIMIT 10 starts at 4095 (NEVER 999999!)
                        let top10 = rt
                            .execute_query(&format!(
                                "SELECT val FROM {coll} ORDER BY val DESC LIMIT 10"
                            ))
                            .expect("top 10");
                        assert_eq!(top10.result.records.len(), 10);
                        assert_eq!(
                            top10.result.records[0].get("val"),
                            Some(&Value::Integer(4_095)),
                            "{phase} is_ht={is_hypertable} layout={layout:?} tx=`{begin_sql}` Top-10 resurrected sentinel"
                        );

                        // 3. Sentinel point SELECT is strictly empty
                        let sent = rt
                            .execute_query(&format!("SELECT id, val FROM {coll} WHERE id = 999999"))
                            .expect("sentinel select");
                        assert!(
                            sent.result.records.is_empty(),
                            "{phase} is_ht={is_hypertable} layout={layout:?} tx=`{begin_sql}` sentinel SELECT resurrected row"
                        );

                        // 4. COUNT(*) == 4096
                        assert_eq!(
                            single_int(&rt, &format!("SELECT COUNT(*) AS n FROM {coll}"), "n"),
                            4_096,
                            "{phase} is_ht={is_hypertable} layout={layout:?} tx=`{begin_sql}` COUNT(*) resurrected sentinel"
                        );
                    };

                    // Session A opens snapshot BEFORE sweep.
                    set_current_connection_id(101);
                    rt.execute_query(begin_sql).expect("begin session A");
                    check_snapshot_reads("pre-sweep");

                    // Session B sweeps the expired sentinel (drops scheduled_metadata_expiry_count 1 -> 0).
                    set_current_connection_id(202);
                    let swept1 = rt.sweep_individual_ttl_tick_at(DEFAULT_SWEEPER_BATCH, 1_000);
                    assert_eq!(swept1, 1, "first sweep must sweep the 1 expired sentinel");
                    let mgr = rt
                        .db()
                        .store()
                        .get_collection(coll)
                        .expect("collection manager");
                    assert_eq!(
                        mgr.scheduled_metadata_expiry_count(),
                        0,
                        "swept row must leave live sweep schedule"
                    );
                    assert!(
                        mgr.has_any_metadata_expiry_versions(),
                        "historical TTL guard must remain armed after sweep"
                    );
                    // Negative control: second sweep MUST NOT re-sweep the same row!
                    let swept2 = rt.sweep_individual_ttl_tick_at(DEFAULT_SWEEPER_BATCH, 1_000);
                    assert_eq!(
                        swept2, 0,
                        "sweeper must NOT re-sweep already-swept row twice"
                    );

                    // Session A re-reads inside the EXACT SAME snapshot: ZERO resurrection!
                    set_current_connection_id(101);
                    check_snapshot_reads("post-sweep-same-snapshot");
                    rt.execute_query("COMMIT").expect("commit session A");
                    clear_current_connection_id();
                }
            }
        }
    }

    #[test]
    fn b95_cold_reopen_retains_historical_ttl_guard_and_kv_list_snapshot_parity() {
        use crate::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};

        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("b95_reopen_kv.rdb");
        let opts = crate::api::RedDBOptions::persistent(&path).with_bounded_disk_residency(true);

        {
            let mut rt = RedDBRuntime::with_options(opts.clone()).expect("open rt");
            drop(rt.background_tasks.take());
            rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
                .expect("disable cache");
            rt.execute_query("CREATE KV b95_kv").expect("create kv");
            rt.execute_query("KV PUT b95_kv.live = 'ok'")
                .expect("put live");
            rt.execute_query("KV PUT b95_kv.expired = 'ghost' EXPIRE 1ms")
                .expect("put expired");
            std::thread::sleep(std::time::Duration::from_millis(15));

            // Session A starts snapshot before sweep; KV LIST must hide `expired`.
            set_current_connection_id(301);
            rt.execute_query("BEGIN").expect("begin kv session A");
            let pre = rt.execute_query("KV LIST b95_kv").expect("kv list pre");
            assert_eq!(pre.result.records.len(), 1);

            // Session B sweeps expired KV key (`scheduled_metadata_expiry_count` 1 -> 0).
            set_current_connection_id(302);
            let now_ms = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis() as u64
                + 10_000;
            let swept = rt.sweep_individual_ttl_tick_at(DEFAULT_SWEEPER_BATCH, now_ms);
            assert_eq!(swept, 1, "sweep must remove expired kv row");
            assert_eq!(
                rt.sweep_individual_ttl_tick_at(DEFAULT_SWEEPER_BATCH, now_ms),
                0,
                "sweeper must not re-sweep kv row"
            );

            // Session A re-reads KV LIST inside the SAME snapshot: `expired` MUST NOT resurrect!
            set_current_connection_id(301);
            let post = rt.execute_query("KV LIST b95_kv").expect("kv list post");
            assert_eq!(
                post.result.records.len(),
                1,
                "KV LIST inside open snapshot must not resurrect swept TTL key"
            );
            rt.execute_query("COMMIT").expect("commit kv session A");
            clear_current_connection_id();

            // Persist a paged table with 256 live rows + 1 unswept expired TTL row,
            // checkpoint, cold reopen, and verify post-reopen REPEATABLE READ + sweep
            // never resurrects the sentinel.
            rt.execute_query("CREATE TABLE b95_reopen_tbl (id INTEGER PRIMARY KEY, val INTEGER)")
                .expect("create reopen tbl");
            let mut batch = String::from("INSERT INTO b95_reopen_tbl (id, val) VALUES ");
            for i in 1..=256 {
                if i > 1 {
                    batch.push_str(", ");
                }
                batch.push_str(&format!("({i}, {i})"));
            }
            rt.execute_query(&batch).expect("seed reopen live rows");
            rt.execute_query(
                "INSERT INTO b95_reopen_tbl (id, val) VALUES (999999, 999999) WITH EXPIRES AT 1000",
            )
            .expect("insert expired sentinel row");
            rt.checkpoint().expect("checkpoint paged table");
        }

        let mut reopened = RedDBRuntime::with_options(opts).expect("cold paged reopen");
        drop(reopened.background_tasks.take());
        reopened
            .execute_query("SET CONFIG runtime.result_cache.enabled = false")
            .expect("disable cache after reopen");
        let mgr = reopened
            .db()
            .store()
            .get_collection("b95_reopen_tbl")
            .expect("reopened paged table");
        assert_eq!(mgr.scheduled_metadata_expiry_count(), 1);
        assert!(mgr.has_any_metadata_expiry_versions());

        set_current_connection_id(303);
        reopened
            .execute_query("BEGIN ISOLATION LEVEL REPEATABLE READ")
            .expect("begin post-reopen repeatable read");
        assert_eq!(row_count(&reopened, "b95_reopen_tbl"), 256);
        let pre_sentinel = reopened
            .execute_query("SELECT id FROM b95_reopen_tbl WHERE val = 999999")
            .expect("pre sentinel");
        assert!(pre_sentinel.result.records.is_empty());

        set_current_connection_id(304);
        assert_eq!(
            reopened.sweep_individual_ttl_tick_at(DEFAULT_SWEEPER_BATCH, 1_000),
            1
        );
        assert_eq!(
            reopened.sweep_individual_ttl_tick_at(DEFAULT_SWEEPER_BATCH, 1_000),
            0
        );
        assert_eq!(mgr.scheduled_metadata_expiry_count(), 0);
        assert!(
            mgr.has_any_metadata_expiry_versions(),
            "post-reopen sweep must retain historical TTL guard"
        );

        set_current_connection_id(303);
        assert_eq!(row_count(&reopened, "b95_reopen_tbl"), 256);
        let post_sentinel = reopened
            .execute_query("SELECT id FROM b95_reopen_tbl WHERE val = 999999")
            .expect("post sentinel");
        assert!(
            post_sentinel.result.records.is_empty(),
            "cold-reopened REPEATABLE READ snapshot must not resurrect swept TTL sentinel"
        );
        reopened
            .execute_query("COMMIT")
            .expect("commit post-reopen");
        clear_current_connection_id();
        drop(reopened);

        // Resident snapshot cold reopen with an already-swept (`xmax != 0`) TTL row must
        // also preserve `has_any_metadata_expiry_versions() == true` while `scheduled == 0`.
        let resident_path = dir.path().join("b95_reopen_resident.rdb");
        let resident_opts =
            crate::api::RedDBOptions::persistent(&resident_path).with_bounded_disk_residency(false);
        {
            let mut rt = RedDBRuntime::with_options(resident_opts.clone()).expect("open resident");
            drop(rt.background_tasks.take());
            rt.execute_query("CREATE TABLE b95_res_tbl (id INTEGER PRIMARY KEY)")
                .expect("create res tbl");
            rt.execute_query("INSERT INTO b95_res_tbl (id) VALUES (1) WITH EXPIRES AT 1000")
                .expect("insert res expired");
            assert_eq!(
                rt.sweep_individual_ttl_tick_at(DEFAULT_SWEEPER_BATCH, 1_000),
                1
            );
            rt.checkpoint().expect("checkpoint resident swept row");
        }
        let resident_reopened =
            RedDBRuntime::with_options(resident_opts).expect("cold resident reopen");
        let res_mgr = resident_reopened
            .db()
            .store()
            .get_collection("b95_res_tbl")
            .expect("reopened resident table");
        assert_eq!(res_mgr.scheduled_metadata_expiry_count(), 0);
        assert!(
            res_mgr.has_any_metadata_expiry_versions(),
            "resident cold reopen with persisted dead TTL row must retain historical TTL guard"
        );
        assert_eq!(row_count(&resident_reopened, "b95_res_tbl"), 0);
    }

    #[test]
    fn forget_removes_bookkeeping() {
        let mut state = RetentionSweeperState::new();
        state.record_tick("events", 10, 0, 1);
        state.forget("events");
        assert_eq!(state.get("events").rows_swept_total, 0);
    }
}
