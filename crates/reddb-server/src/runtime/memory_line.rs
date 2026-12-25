//! Refuse growth that stays in memory before the kernel ends the process.
//!
//! A server with replicas keeps every row in memory (B-880). The budget counts
//! the bytes of rows and indexes, and that is less than the memory the process
//! takes, so the kernel ends the server before the budget refuses anything.
//! This line looks at the real memory. Only new rows, updates, messages and
//! index builds ask for it: reads, DELETE and VACUUM keep the whole budget.
use super::allocator_pressure::{memory_in_use, release_unused_pages_now};
use super::RedDBRuntime;
use crate::{RedDBError, RedDBResult};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

/// Writes stop here, in percent of the limit.
const LINE_PERCENT: u64 = 85;
/// Writes start again here, so that the server doesn't switch on and off.
const RESUME_PERCENT: u64 = 83;
/// Memory that a start can need, in percent of the memory of the running
/// server. Measured with a million rows of 100 bytes, after a stop and after
/// `kill -9`: the start failed with 100 percent and worked with 110.
const RESTART_PERCENT: u64 = 115;
/// A large DELETE may use memory above the line, up to here.
const DELETE_PERCENT: u64 = 95;
/// What the log records of a deleted row take until the DELETE ends, without
/// its long values. Measured: 300 MiB for 500,000 rows of 100 bytes.
const DELETED_ROW_BYTES: u64 = 700;
/// Counted memory of such a row. What a row has above it are long values.
const SHORT_ROW_BYTES: u64 = 400;
/// Copies of the long values until the DELETE ends. Measured: 94 MiB for 25,000
/// rows of 1 KB.
const DELETED_VALUE_COPIES: u64 = 3;
/// A DELETE that needs no more than this is never refused.
const SMALL_DELETE_BYTES: u64 = 10_000 * DELETED_ROW_BYTES;
/// So few rows are not looked at.
const FEW_ROWS: u64 = 100;
/// Memory of one row of a large UPDATE from its preparation until it is stored,
/// without its long values. Measured with 400,000 rows of three short columns:
/// 1,500 bytes.
const PREPARED_ROW_BYTES: u64 = 1_600;
/// What storing such a row takes on top until the UPDATE ends: the new version,
/// the log record, the list for the indexes. Measured with the same rows: 940
/// bytes.
const STORED_ROW_BYTES: u64 = 1_000;
/// Copies of the long values, each time. Measured with 60,000 rows of 4 KB:
/// 2.2 copies in all.
const PREPARED_VALUE_COPIES: u64 = 2;
const STORED_VALUE_COPIES: u64 = 1;
/// An UPDATE may use memory up to here.
const UPDATE_PERCENT: u64 = 95;
/// A DELETE that would fit at the line waits so often and so long for memory.
const DELETE_TRIES: u32 = 10;
const DELETE_WAIT: Duration = Duration::from_millis(200);
/// A statement can need more than the bytes that are counted for it: the
/// request, its log records, and the space between allocations.
const REAL_PER_COUNTED_BYTE: u64 = 2;
const MEASURE_EVERY: Duration = Duration::from_secs(1);
/// How long a refusal holds without a new measurement.
const REFUSAL_HOLDS: Duration = Duration::from_millis(100);
const TRIM_EVERY: Duration = Duration::from_secs(2);

/// Start of the message, also read by the HTTP layer.
pub(crate) const AT_MEMORY_LIMIT: &str = "the server is at its memory limit";

#[derive(Default)]
pub(crate) struct MemoryLine {
    /// Growth is accepted without a measurement until this many bytes are
    /// counted. This is the only thing that a write reads.
    accepted_until: AtomicU64,
    refused: AtomicU64,
    state: parking_lot::Mutex<State>,
}

#[derive(Default)]
struct State {
    /// Memory in use and its limit.
    usage: Option<(u64, u64)>,
    measured: Option<Instant>,
    trimmed: Option<Instant>,
    /// Writes are refused.
    full: bool,
    restart_warned: bool,
    #[cfg(test)]
    pretended: Option<(u64, u64)>,
}

/// For `/metrics`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct MemoryLineSnapshot {
    pub(crate) used: u64,
    pub(crate) limit: u64,
    pub(crate) line: u64,
    pub(crate) restart_may_need: u64,
    pub(crate) refuses: bool,
    pub(crate) refused_total: u64,
}

fn percent_of(limit: u64, percent: u64) -> u64 {
    limit / 100 * percent
}

/// Memory that the deletion of one row takes until its statement ends, from the
/// average memory of a row.
fn deleted_row_needs(average: u64) -> u64 {
    let long_values = average.saturating_sub(SHORT_ROW_BYTES);
    DELETED_ROW_BYTES.saturating_add(long_values.saturating_mul(DELETED_VALUE_COPIES))
}

fn mib(bytes: u64) -> u64 {
    bytes / (1024 * 1024)
}

impl State {
    fn measure(&mut self, now: Instant) -> Option<(u64, u64)> {
        self.measured = Some(now);
        #[cfg(test)]
        if self.pretended.is_some() {
            self.usage = self.pretended;
            return self.usage;
        }
        self.usage = memory_in_use();
        self.usage
    }

    fn line(&self, limit: u64) -> u64 {
        percent_of(
            limit,
            if self.full {
                RESUME_PERCENT
            } else {
                LINE_PERCENT
            },
        )
    }

    /// Bytes until the line. Less than half a percent counts as none.
    fn room(&self, used: u64, limit: u64) -> u64 {
        let room = self.line(limit).saturating_sub(used);
        if room < limit / 200 {
            0
        } else {
            room
        }
    }
}

impl MemoryLine {
    pub(crate) fn snapshot(&self) -> Option<MemoryLineSnapshot> {
        let state = self.state.lock();
        let (used, limit) = state.usage?;
        Some(MemoryLineSnapshot {
            used,
            limit,
            line: percent_of(limit, LINE_PERCENT),
            restart_may_need: percent_of(used, RESTART_PERCENT),
            refuses: state.full,
            refused_total: self.refused.load(Ordering::Relaxed),
        })
    }

    #[cfg(test)]
    pub(crate) fn pretend(&self, usage: (u64, u64)) {
        let mut state = self.state.lock();
        state.pretended = Some(usage);
        state.measured = None;
        self.accepted_until.store(0, Ordering::Release);
    }
}

impl RedDBRuntime {
    /// `None` before the first measurement, or if the system doesn't tell.
    pub(crate) fn memory_line(&self) -> Option<MemoryLineSnapshot> {
        self.inner.memory_line.snapshot()
    }

    /// Whether the rows of this server can't leave its memory.
    pub(super) fn keeps_rows_in_memory(&self) -> bool {
        let store = self.db().store();
        store.config().resident_memory_bytes_max.is_none()
    }

    /// A replica must follow its primary, and the members of a cluster must
    /// follow the owner of a range. They only warn.
    fn may_refuse_growth(&self) -> bool {
        #[cfg(not(target_family = "wasm"))]
        if self.cluster_coordinator().is_some() {
            return false;
        }
        !self.is_replica()
    }

    /// Ask before `growth` bytes of `collection` are added that stay in memory.
    #[inline]
    pub(crate) fn check_memory_line(&self, collection: &str, growth: u64) -> RedDBResult<()> {
        let line = &self.inner.memory_line;
        let counted = self.memory_accounting().admission_committed_bytes();
        if counted.saturating_add(growth) <= line.accepted_until.load(Ordering::Acquire) {
            return Ok(());
        }
        self.check_memory_line_slowly(collection, growth)
    }

    /// The same question from a short way, which leaves the refusal and its
    /// message to the full executor.
    pub(super) fn is_below_memory_line(&self, collection: &str, growth: u64) -> bool {
        let counted = self.memory_accounting().admission_committed_bytes();
        let accepted_until = self
            .inner
            .memory_line
            .accepted_until
            .load(Ordering::Acquire);
        counted.saturating_add(growth) <= accepted_until
            || super::impl_ddl::is_system_schema_name(collection)
            || self.measure_memory_line(growth, false)
    }

    #[cold]
    fn check_memory_line_slowly(&self, collection: &str, growth: u64) -> RedDBResult<()> {
        // The server's own records are small, and it needs them to work.
        if super::impl_ddl::is_system_schema_name(collection) {
            return Ok(());
        }
        let line = &self.inner.memory_line;
        let accepted = self.measure_memory_line(growth, false);
        if accepted {
            return Ok(());
        }
        line.refused.fetch_add(1, Ordering::Relaxed);
        let (used, limit, full) = {
            let state = line.state.lock();
            let (used, limit) = state.usage.unwrap_or_default();
            (used, limit, state.full)
        };
        if !full {
            return Err(RedDBError::InvalidOperation(format!(
                "{AT_MEMORY_LIMIT} with this statement: it needs about {} MiB, and {} of {} MiB \
                 are in use. Use smaller statements, or raise the limit",
                mib(growth.saturating_mul(REAL_PER_COUNTED_BYTE)),
                mib(used),
                mib(limit)
            )));
        }
        Err(RedDBError::InvalidOperation(format!(
            "{AT_MEMORY_LIMIT} ({} of {} MiB): new rows, updates and indexes are refused; reads, \
             DELETE and VACUUM still work. Delete rows and run VACUUM, or raise the limit",
            mib(used),
            mib(limit)
        )))
    }

    /// Ask before a primary deletes `rows` rows of `table` in one statement. It
    /// keeps a log record of each of them in memory until the DELETE ends.
    pub(super) fn check_memory_for_delete(&self, table: &str, rows: usize) -> RedDBResult<()> {
        let rows = rows as u64;
        if rows <= FEW_ROWS
            || self.primary_replication().is_none()
            || !self.keeps_rows_in_memory()
            || !self.may_refuse_growth()
        {
            return Ok(());
        }
        let average = self
            .db()
            .store()
            .get_collection(table)
            .map_or(0, |manager| {
                manager.memory_bytes() / (manager.count() as u64).max(1)
            });
        let row_needs = deleted_row_needs(average);
        let needs = rows.saturating_mul(row_needs);
        if needs <= SMALL_DELETE_BYTES {
            return Ok(());
        }
        let line = &self.inner.memory_line;
        let mut tries = 0;
        let (used, limit, room) = loop {
            let Some((used, limit)) = line.state.lock().measure(Instant::now()) else {
                return Ok(());
            };
            let room = percent_of(limit, DELETE_PERCENT).saturating_sub(used);
            if needs <= room {
                return Ok(());
            }
            // What the DELETE before this one used comes back after a moment.
            if tries == DELETE_TRIES || needs > percent_of(limit, DELETE_PERCENT - LINE_PERCENT) {
                break (used, limit, room);
            }
            tries += 1;
            release_unused_pages_now(used, limit);
            std::thread::sleep(DELETE_WAIT);
        };
        line.refused.fetch_add(1, Ordering::Relaxed);
        Err(RedDBError::InvalidOperation(format!(
            "{AT_MEMORY_LIMIT} with this DELETE: its {rows} rows need about {} MiB, and {} of {} \
             MiB are in use. Run VACUUM first, delete at most {} rows in one statement, remove \
             all rows with TRUNCATE, or raise the limit",
            mib(needs),
            mib(used),
            mib(limit),
            room.max(SMALL_DELETE_BYTES) / row_needs
        )))
    }

    /// Ask before a large UPDATE of `table` goes on. `prepared` rows are in
    /// memory and `left` are not yet, none is stored. `row_bytes` tells how much
    /// one copy of the prepared ones takes. The budget counts a long value more
    /// than once, for the indexes and for the smallest and largest of a segment.
    ///
    /// A refusal here changes nothing, and it comes before the kernel ends the
    /// server. The budget can't decide it: it counts one of the copies of a
    /// row. Others wait for the locks of the UPDATE, so it doesn't wait.
    pub(super) fn check_memory_for_update(
        &self,
        table: &str,
        prepared: usize,
        left: usize,
        row_bytes: impl FnOnce() -> u64,
    ) -> RedDBResult<()> {
        // One block is small, and must not pay for this.
        if prepared + left <= super::impl_dml::UPDATE_APPLY_CHUNK_SIZE
            || !self.may_refuse_growth()
            || super::impl_ddl::is_system_schema_name(table)
        {
            return Ok(());
        }
        let (prepared, left) = (prepared as u64, left as u64);
        let long_values = (row_bytes() / prepared.max(1)).saturating_sub(SHORT_ROW_BYTES);
        let to_prepare =
            PREPARED_ROW_BYTES.saturating_add(long_values.saturating_mul(PREPARED_VALUE_COPIES));
        let to_store =
            STORED_ROW_BYTES.saturating_add(long_values.saturating_mul(STORED_VALUE_COPIES));
        let needs = left
            .saturating_mul(to_prepare)
            .saturating_add((prepared + left).saturating_mul(to_store));
        let line = &self.inner.memory_line;
        let measure = || {
            let (used, limit) = line.state.lock().measure(Instant::now())?;
            let room = percent_of(limit, UPDATE_PERCENT).saturating_sub(used);
            Some((used, limit, room))
        };
        let Some((used, limit, room)) = measure() else {
            return Ok(());
        };
        if needs <= room {
            return Ok(());
        }
        release_unused_pages_now(used, limit);
        let (mut used, mut limit, mut room) = measure().unwrap_or((used, limit, room));
        // Only what is missing, and only if that is enough: other clients still
        // read from the page cache.
        let missing = needs.saturating_sub(room);
        let store = self.db().store();
        if missing > 0 && missing <= store.page_cache_bytes_in_use() {
            store.shrink_page_cache(missing);
            release_unused_pages_now(used, limit);
            (used, limit, room) = measure().unwrap_or((used, limit, room));
        }
        if needs <= room {
            return Ok(());
        }
        line.refused.fetch_add(1, Ordering::Relaxed);
        let fit = room.saturating_add(prepared.saturating_mul(to_prepare))
            / to_prepare.saturating_add(to_store);
        Err(RedDBError::InvalidOperation(format!(
            "{AT_MEMORY_LIMIT} with this UPDATE: its {} rows need about {} MiB more, and {} of {} \
             MiB are in use. No row was changed. Change at most {} rows in one statement, or raise \
             the limit",
            prepared + left,
            mib(needs),
            mib(used),
            mib(limit),
            fit.max(super::impl_dml::UPDATE_APPLY_CHUNK_SIZE as u64)
        )))
    }

    /// Look at the real memory and set how much may be added until the next
    /// look. Returns whether `growth` fits. `scheduled` measures in any case.
    fn measure_memory_line(&self, growth: u64, scheduled: bool) -> bool {
        let line = &self.inner.memory_line;
        if !self.keeps_rows_in_memory() {
            line.accepted_until.store(u64::MAX, Ordering::Release);
            return true;
        }
        let now = Instant::now();
        let recent = |at: Option<Instant>, time| at.is_some_and(|at| now.duration_since(at) < time);
        let mut state = line.state.lock();
        let counted = self.memory_accounting().admission_committed_bytes();
        if !scheduled {
            // Another writer can have measured while this one waited.
            if counted.saturating_add(growth) <= line.accepted_until.load(Ordering::Acquire) {
                return true;
            }
            if state.full && recent(state.measured, REFUSAL_HOLDS) {
                return false;
            }
        }
        let Some((mut used, mut limit)) = state.measure(now) else {
            // This system doesn't tell. The budget still counts.
            line.accepted_until.store(u64::MAX, Ordering::Release);
            return true;
        };
        let needed = growth.saturating_mul(REAL_PER_COUNTED_BYTE);
        let fits = |state: &State, used, limit| {
            let room = state.room(used, limit);
            room > 0 && needed <= room
        };
        if !fits(&state, used, limit) && !recent(state.trimmed, TRIM_EVERY) {
            release_unused_pages_now(used, limit);
            state.trimmed = Some(now);
            (used, limit) = state.measure(now).unwrap_or((used, limit));
        }
        let fits = fits(&state, used, limit);
        let room = state.room(used, limit);
        self.warn_about_memory(&mut state, used, limit, room == 0);
        let accepted_until = if !self.may_refuse_growth() {
            u64::MAX
        } else if room == 0 {
            0
        } else {
            // A part of the room, because the count is lower than the memory.
            counted.saturating_add(room / 4)
        };
        line.accepted_until.store(accepted_until, Ordering::Release);
        fits || accepted_until == u64::MAX
    }

    fn warn_about_memory(&self, state: &mut State, used: u64, limit: u64, full: bool) {
        let refuses = self.may_refuse_growth();
        if full && !state.full {
            tracing::warn!(
                used_mib = mib(used),
                limit_mib = mib(limit),
                "{AT_MEMORY_LIMIT}: {}",
                if refuses {
                    "new rows, updates and indexes are refused until rows are deleted and VACUUM \
                     ran, or the limit is raised"
                } else {
                    "it takes more rows only to follow the other servers; raise the limit"
                }
            );
        } else if !full && state.full {
            tracing::info!(
                used_mib = mib(used),
                limit_mib = mib(limit),
                "the server has memory again and accepts new rows"
            );
        }
        state.full = full;
        let needs = percent_of(used, RESTART_PERCENT);
        if needs > limit && !state.restart_warned {
            tracing::warn!(
                "a restart may need about {} MiB, the limit is {} MiB: raise the limit before the \
                 next start",
                mib(needs),
                mib(limit)
            );
            state.restart_warned = true;
        } else if needs < percent_of(limit, 90) {
            state.restart_warned = false;
        }
    }

    /// From the maintenance thread. Memory also grows without a write, and it
    /// falls after VACUUM.
    pub(super) fn tick_memory_line(&self) {
        let line = &self.inner.memory_line;
        let measured = line.state.lock().measured;
        if measured.is_none_or(|at| at.elapsed() >= MEASURE_EVERY) {
            self.measure_memory_line(0, true);
        }
    }
}

#[cfg(test)]
#[path = "memory_line_tests.rs"]
mod tests;
