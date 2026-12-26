//! Bounded checkpoint projection of rows whose exact image is already in the WAL.
use super::commit::StoreWalAction;
use super::*;

enum SparseCheckpointValue {
    Cached,
    Wal(super::checkpoint_wal::WalRowReference),
    Verified(Vec<u8>),
    VerifiedPrekeyed {
        key: Vec<u8>,
        value: Vec<u8>,
    },
    VerifiedPreencoded {
        key: Vec<u8>,
        cell: Vec<u8>,
        overflow_proofs: Vec<(u32, [u8; 32])>,
    },
    Projected(Vec<u8>),
}

/// Pre-encoded B-tree leaf cell produced off-lock by
/// `value_layout::prewrite_overflow_batch` (`B-114b-2`), paired with the exact
/// `(page_id, image_digest)` entries of its overflow chain (empty if the
/// encoded cell fit inline).
pub(super) struct PreencodedSparseCell {
    pub(super) cell: Vec<u8>,
    pub(super) overflow_proofs: Vec<(u32, [u8; 32])>,
}

pub(super) enum PreverifiedRowPayload {
    Raw(Vec<u8>),
    Preencoded(PreencodedSparseCell),
}

/// Pre-validated, pre-serialized row produced off-lock by
/// `prepare_sparse_cold_delta` for consumption inside
/// `apply_sparse_checkpoint_tree_with` without re-reading segments or WAL.
pub(super) struct PreverifiedSparseRow {
    pub(super) key: Vec<u8>,
    pub(super) payload: PreverifiedRowPayload,
    pub(super) is_insert: bool,
}

/// Why the incremental checkpoint of a collection gave up, and whether a
/// reader of the collection, and nothing else, was in its way: a scan holding
/// its base, a cursor or lookup holding one of its trees. Such a delta can be
/// written once the reader has gone.
#[derive(Clone, Copy, Debug)]
pub(super) struct Declined {
    pub(super) reason: &'static str,
    pub(super) reader: bool,
}

thread_local! {
    /// Why the incremental checkpoint of the collection at hand gave up.
    static DECLINED: std::cell::Cell<Option<Declined>> = const { std::cell::Cell::new(None) };
    #[cfg(test)]
    pub(super) static BATCH_PAGE_READS: std::cell::Cell<Option<u64>> = const { std::cell::Cell::new(None) };
}

/// The incremental checkpoint gives up in many places and the collection is
/// then republished in full, which is what makes a checkpoint long. Keep the
/// first reason so the publication can say which bound a workload outgrew.
/// How long a delta waits for a lookup in progress to let go of a tree. A
/// lookup does not wait for the checkpoint, so it ends well inside this. A
/// scan does not, and its tree is published again.
pub(super) const READER_PIN_WAIT: std::time::Duration = std::time::Duration::from_millis(50);

/// Whether the readers `pinned` reports have left within `wait`.
pub(super) fn readers_leave(wait: std::time::Duration, mut pinned: impl FnMut() -> bool) -> bool {
    let deadline = std::time::Instant::now() + wait;
    while pinned() {
        if std::time::Instant::now() >= deadline {
            return false;
        }
        #[cfg(windows)]
        std::thread::yield_now();
        #[cfg(not(windows))]
        std::thread::sleep(std::time::Duration::from_micros(200));
    }
    // Counting owners orders nothing. What the last reader read of the tree is
    // read before anything is written to it: pairs with the release of its
    // `Arc` in `drop`.
    std::sync::atomic::fence(std::sync::atomic::Ordering::Acquire);
    true
}

pub(super) fn declined<T>(reason: &'static str) -> Result<Option<T>, StoreError> {
    refused(reason);
    Ok(None)
}

/// A delta a reader of the collection kept from its trees; see `Declined`.
pub(super) fn declined_by_reader<T>(reason: &'static str) -> Result<Option<T>, StoreError> {
    refuse(Declined {
        reason,
        reader: true,
    });
    Ok(None)
}

pub(super) fn refused(reason: &'static str) -> bool {
    refuse(Declined {
        reason,
        reader: false,
    })
}

pub(super) fn refuse(declined: Declined) -> bool {
    DECLINED.with(|slot| slot.set(slot.get().or(Some(declined))));
    false
}

pub(super) fn take_declined() -> Option<Declined> {
    DECLINED.with(std::cell::Cell::take)
}

/// Checkpoints in a row, from the first that defers a collection for a reader
/// to the last that does, that may each defer one as soon as they find a
/// reader in its way. Every one of them leaves the WAL uncut, whichever
/// collections it defers. Later ones wait for the readers first: up to
/// `DEFERRING_READER_PATIENCE` before they hold the writers, and up to
/// `DUE_READER_WAIT` with them held, during which new readers of the
/// collection queue behind them.
const UNCUT_CHECKPOINTS_MAX: u32 = 3;
/// However often checkpoints come, the WAL stays uncut without those waits
/// for no longer than this.
const UNCUT_AGE_MAX: std::time::Duration = std::time::Duration::from_secs(15 * 60);
/// A deferral keeps the whole WAL, every collection's records, until the
/// collection is published. Past this size, or a quarter of the store's
/// resident memory, a checkpoint waits longer for the readers before it holds
/// the writers, and warns when it defers all the same. The size never makes a
/// checkpoint hold the writers until a reader ends: one read that ran for
/// hours stopped every write for as long.
const READER_DEFERRAL_WAL_BYTES_MAX: u64 = 256 * 1024 * 1024;
/// No WAL grows past this, or a quarter of the store's resident memory,
/// because of a collection that has to be copied: the next start reads all of
/// it.
const WAL_BYTES_BEFORE_COPY_MAX: u64 = 500 * 1024 * 1024;
/// With the memory for it used up, but a shorter WAL, a collection is copied
/// when at least one row in this many has changed.
const COPY_WORTH_ONE_CHANGE_IN: u64 = 16;
/// Changes wait for that size, and the collections are then copied, while a
/// copy of all of them writes at most this many rows for each change the WAL
/// holds by then. Deltas have to come every ten thousand changes, each with
/// the writers waiting: 51 of them in a minute of one-row INSERTs, and a third
/// fewer INSERTs. In 16 tables of 260,000 rows they left the writers a fifth of
/// their speed, and copies with two rows for a change four fifths of it.
const COPIED_ROWS_FOR_A_CHANGE_MAX: u64 = 4;
/// Rows a checkpoint copies with the writers waiting, all its collections
/// together: about 80 milliseconds. Past that the background worker copies
/// them ahead. Each of 16 collections of 32,700 rows was short enough by
/// itself, and one hold copied all of them: 2.4 seconds.
pub(super) const ROWS_COPIED_IN_HOLD_MAX: u64 = 16_384;
/// What a deferring checkpoint waits, before it holds the writers, for the
/// scans of the large collections it is about to write: a short scan is
/// cheaper to wait for than to keep a WAL for. Longer ones are deferred.
pub(crate) const DEFERRING_READER_PATIENCE: std::time::Duration = std::time::Duration::from_secs(5);
/// What a delta that may be deferred waits, with the writers held, for a
/// reader of its collection to let go: what a lookup takes, not a scan.
const DEFERRABLE_READER_WAIT: std::time::Duration = READER_PIN_WAIT;
/// What a delta waits with the writers held for the readers of a collection
/// once the WAL has stayed uncut for `UNCUT_CHECKPOINTS_MAX` checkpoints,
/// before deferring it once more.
const DUE_READER_WAIT: std::time::Duration = std::time::Duration::from_secs(1);

#[cfg(test)]
thread_local! {
    /// Statements of this thread let the WAL grow past its limit.
    static LOG_LIMIT_IGNORED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

#[cfg(test)]
thread_local! {
    static READER_DEFERRAL_WAL_BYTES_MAX_OVERRIDE: std::cell::Cell<u64> =
        const { std::cell::Cell::new(0) };
}

/// For the checkpoints of this thread; zero restores the default. Also the
/// size at which a collection is copied.
#[cfg(test)]
pub(crate) fn set_reader_deferral_wal_bytes_max_for_test(bytes: u64) {
    READER_DEFERRAL_WAL_BYTES_MAX_OVERRIDE.with(|max| max.set(bytes));
}

/// Whether a checkpoint may leave a collection a reader holds where the
/// previous one published it, keeping the WAL for its changes. Only one that
/// nothing copies the data file after: not a snapshot, a backup, a fork or an
/// operator's checkpoint, which need every change in that file, and not one
/// for memory pressure, which must make resident rows evictable. One that may
/// defer never holds the writers for as long as a reader runs.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum ReaderDeferral {
    #[default]
    Never,
    Allowed,
}

/// How long the collection has been left where an earlier checkpoint
/// published it.
#[derive(Clone, Debug)]
pub(in crate::storage::unified) struct PublicationDeferral {
    pub(super) checkpoints: u32,
    pub(super) since: std::time::Instant,
    /// When the last checkpoint deferred it.
    pub(super) last: std::time::Instant,
}

impl PublicationDeferral {
    pub(super) fn first() -> Self {
        let now = std::time::Instant::now();
        Self {
            checkpoints: 1,
            since: now,
            last: now,
        }
    }

    pub(super) fn again(&self) -> Self {
        Self {
            checkpoints: self.checkpoints.saturating_add(1),
            since: self.since,
            last: std::time::Instant::now(),
        }
    }
}

/// How long a collection a checkpoint deferred is not the reason for a
/// checkpoint by volume. The reader that held it is likely still there; asked
/// again at the next statement, the checkpoint deferred it again, before
/// every statement, while a cursor stayed open.
const VOLUME_CHECKPOINT_DEFERRAL_BACKOFF: std::time::Duration = std::time::Duration::from_secs(30);

/// Whether a checkpoint by volume may defer a collection a reader holds. On
/// unless `RED_CHECKPOINT_DEFER_BY_VOLUME=false` (or `REDDB_...`): one that may
/// not waits for the reader with every writer held.
pub(crate) fn volume_checkpoint_deferral_enabled() -> bool {
    let value = std::env::var("RED_CHECKPOINT_DEFER_BY_VOLUME")
        .or_else(|_| std::env::var("REDDB_CHECKPOINT_DEFER_BY_VOLUME"))
        .ok();
    volume_deferral_setting(value.as_deref())
}

pub(crate) fn volume_deferral_setting(value: Option<&str>) -> bool {
    !matches!(
        value.map(str::trim).map(str::to_ascii_lowercase).as_deref(),
        Some("0" | "false" | "off" | "no")
    )
}

/// Checkpoints in a row that left the WAL uncut, and since when.
#[derive(Clone, Copy)]
struct UncutStreak {
    checkpoints: u32,
    since: std::time::Instant,
}

/// What checkpoints deferred for readers, for the metrics endpoint.
#[derive(Default)]
pub(in crate::storage::unified) struct ReaderDeferrals {
    /// Collections a checkpoint left unpublished because a reader held them.
    deferrals_total: std::sync::atomic::AtomicU64,
    /// Collections the last checkpoint left unpublished.
    collections: std::sync::atomic::AtomicU64,
    /// Bytes of WAL the last checkpoint kept instead of cutting.
    wal_bytes: std::sync::atomic::AtomicU64,
    uncut: parking_lot::Mutex<Option<UncutStreak>>,
}

/// A copy of `ReaderDeferrals`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CheckpointDeferralStats {
    pub deferrals_total: u64,
    pub deferred_collections: u64,
    pub retained_wal_bytes: u64,
}

/// What a deferring checkpoint waits in all, with the writers held, for the
/// readers of the collections it writes. Each wait is cut to what is left of
/// it; once it is spent, a collection a reader still holds is deferred
/// without waiting. A checkpoint asked for over HTTP must answer within the
/// handler's 30 s, after up to 20 s of waiting for scans before it holds the
/// writers, however many collections readers hold.
const DEFERRABLE_READER_WAIT_TOTAL: std::time::Duration = std::time::Duration::from_millis(500);
const DUE_READER_WAIT_TOTAL: std::time::Duration = std::time::Duration::from_secs(1);

/// The waits for readers left to one deferring checkpoint.
#[derive(Clone, Copy, Debug)]
pub(super) struct ReaderWaits {
    step: std::time::Duration,
    until: std::time::Instant,
}

impl ReaderWaits {
    pub(super) fn new(due: bool) -> Self {
        let total = if due {
            DUE_READER_WAIT_TOTAL
        } else {
            DEFERRABLE_READER_WAIT_TOTAL
        };
        Self {
            step: deferrable_backing_wait(due),
            until: std::time::Instant::now() + total,
        }
    }

    /// The next wait: a step, or what is left of the total (zero: one try).
    pub(super) fn next(&self) -> std::time::Duration {
        let wait = self.step.min(
            self.until
                .saturating_duration_since(std::time::Instant::now()),
        );
        #[cfg(test)]
        reader_deferral_tests::record_reader_wait(*self, wait);
        wait
    }
}

/// How long a delta in progress may wait for the readers of its base: `None`
/// for as long as copying the collection would be worth (the engine's own
/// bound), otherwise a lookup's time, or `DUE_READER_WAIT` once the WAL has
/// stayed uncut for long enough.
pub(super) fn deferrable_backing_wait(due: bool) -> std::time::Duration {
    if due {
        DUE_READER_WAIT
    } else {
        DEFERRABLE_READER_WAIT
    }
}

/// Index entries one incremental checkpoint may change across a collection,
/// and the memory it may keep them in until it writes them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct PostingLimits {
    pub(super) entries: usize,
    pub(super) bytes: usize,
}

impl PostingLimits {
    /// What an entry is expected to take. One with long keys takes more.
    const ENTRY_BYTES: usize = 128;

    /// A 16th of the memory limit, from 32 MiB (up to 512 MiB of memory) to
    /// 128 MiB (from 2 GiB on). A checkpoint is planned for half of it: see
    /// `delta_room`.
    pub(super) fn for_memory(limit: Option<u64>) -> Self {
        const MIB: u64 = 1024 * 1024;
        let bytes = (limit.unwrap_or(0) / 16).clamp(32 * MIB, 128 * MIB) as usize;
        Self {
            entries: bytes / Self::ENTRY_BYTES,
            bytes,
        }
    }

    /// Changed rows of a collection with `trees` index trees that fit, if an
    /// entry takes `entry_bytes`.
    fn rows(self, trees: usize, entry_bytes: usize) -> usize {
        self.entries.min(self.bytes / entry_bytes.max(1)) / trees.max(1)
    }
}

/// Whether a delta of `changed` rows is one the incremental checkpoint takes:
/// within the mutation journal and within the index entries it may change.
/// Staging a replacement tree asks the same question, so it copies a
/// collection only when the delta would have been declined.
pub(super) fn delta_fits(changed: usize, indexes: usize, limits: PostingLimits) -> bool {
    changed <= crate::storage::unified::segment::CHECKPOINT_MUTATIONS_MAX
        && changed.saturating_mul(indexes) <= limits.entries
}

/// Changed rows of one collection a checkpoint by volume is planned for, on a
/// store with this memory budget.
///
/// A checkpoint costs the same few hundred milliseconds however few rows
/// changed, so on a busy table fewer and larger ones leave more time to the
/// writers. They also keep more pages and WAL in memory, about 5 KiB for each
/// row. One row per 16 KiB of the budget keeps that below a third of it: 16,384
/// rows up to 256 MiB of memory, `DELTA_ROWS_MOST` from 1 GiB on. A full copy,
/// which fewer rows lead to sooner, takes more. The writers do not wait longer
/// for more rows: these go into the base in slices.
fn delta_rows_planned(memory: Option<u64>) -> usize {
    const MEMORY_PER_ROW: u64 = 16 * 1024;
    let rows = memory.unwrap_or(0) / MEMORY_PER_ROW;
    usize::try_from(rows).unwrap_or(usize::MAX).clamp(
        crate::storage::unified::segment::CHECKPOINT_ROWS_PLANNED,
        DELTA_ROWS_MOST,
    )
}

/// What a planned row may take in the form it is published in, where that is
/// not the one of its WAL record.
const PROJECTED_BYTES_PER_ROW: usize = 512;
/// Half of the journal, because one `UPDATE` changes two rows of it: the new
/// version and the end of the old one.
const DELTA_ROWS_MOST: usize = crate::storage::unified::segment::CHECKPOINT_MUTATIONS_MAX / 2;

/// How far the changed rows of a collection may grow, as shares of the rows
/// its next delta is planned for. Those are fewer when the collection has many
/// indexes: with fixed numbers a checkpoint then began too late, and copied the
/// whole collection each time.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct DeltaRoom {
    /// A checkpoint beside the writers is due (`OFF_LOCK_DELTA_TRIGGER_ROWS`).
    early: usize,
    /// A checkpoint is due (`DELTA_CHECKPOINT_ROWS`).
    due: usize,
    /// A checkpoint is due even in the pause after a heavy one. Beginning
    /// only when writers already wait would make them wait for all of it.
    pause_ends: usize,
    /// Writers wait for the checkpoint (`DELTA_HANDOFF_HEADROOM_LIMIT`).
    writers_wait: usize,
    rows: usize,
}

impl DeltaRoom {
    fn of(rows: usize) -> Self {
        let share = |of_a_full_plan: usize| {
            rows * of_a_full_plan / crate::storage::unified::segment::CHECKPOINT_ROWS_PLANNED
        };
        let early = share(OFF_LOCK_DELTA_TRIGGER_ROWS);
        // Statements running when writers begin to wait change as many rows as
        // ever, however few the delta takes: they keep the same reserve.
        let reserve = crate::storage::unified::segment::CHECKPOINT_ROWS_PLANNED
            - DELTA_HANDOFF_HEADROOM_LIMIT;
        let writers_wait = rows.saturating_sub(reserve).max(early);
        let due = share(DELTA_CHECKPOINT_ROWS).min(writers_wait);
        Self {
            early,
            due,
            pause_ends: (due + reserve).min(writers_wait),
            writers_wait,
            rows,
        }
    }
}

/// Rows maintenance may always change in one large collection between two
/// checkpoints. Each of them costs the checkpoint about half a millisecond
/// with the writers waiting. Where statements change more rows than this, the
/// share follows them: see `maintenance_allowance`.
pub(crate) const MAINTENANCE_ROWS_PER_CHECKPOINT: usize = 2_048;
/// A collection up to this size is not paced: copying it whole costs a
/// checkpoint about what a full delta does.
pub(crate) const MAINTENANCE_PACED_FROM_ROWS: u64 = 32_768;
/// Part of a delta kept for the statements that arrive before the checkpoint.
const STATEMENT_ROWS_RESERVED: usize = 1_024;
/// An `INSERT` of up to this many rows does not announce them: those that run
/// at the same time fit into the part that is kept for statements.
pub(crate) const ROWS_NOT_ANNOUNCED: usize = 8;
/// What maintenance may do in a period however busy the collection is, so
/// retention never stops for good on a table that is always being written.
const MAINTENANCE_ROWS_FLOOR: usize = 256;
/// A period ends at a checkpoint, or after this long on a store that takes none.
const MAINTENANCE_PERIOD_MAX: std::time::Duration = std::time::Duration::from_secs(30 * 60);

/// Keep the ordinary trigger independent of the journal's burst capacity.
/// Set to 75% of `CHECKPOINT_MUTATIONS_MAX` (16,384) so bulk loads amortize
/// random-key SHA-256 secondary-index leaf rewrites and DWB flushes across 3x
/// as many rows (`B-35a`) while leaving 4,096 rows of headroom for in-flight
/// statements and staying well below `3/4 * ROW_REFERENCES_FLOOR_BYTES`.
pub(crate) const DELTA_CHECKPOINT_ROWS: usize = 12_288;
/// Earlier off-lock sparse delta trigger on dedicated server memory budgets
/// (`> 512 MiB` resident cap): starting off-lock WAL proof verification and
/// posting projection at `50%` of `CHECKPOINT_MUTATIONS_MAX` (`8,192` rows)
/// triples the non-blocking runway before `DELTA_HANDOFF_HEADROOM_LIMIT`
/// (`6,144` rows vs `2,048` rows) and shrinks each published delta lock hold
/// while keeping `<= 512 MiB` edge devices unchanged at `DELTA_CHECKPOINT_ROWS`.
pub(crate) const OFF_LOCK_DELTA_TRIGGER_ROWS: usize =
    crate::storage::unified::segment::CHECKPOINT_ROWS_PLANNED / 2;
/// Dirty-payload early off-lock trigger on dedicated server memory budgets
/// (`> 512 MiB` resident cap): large-row bulk loads (e.g. 8 KiB rows) accumulate
/// tens of MiB in just a few thousand rows — long before reaching
/// `OFF_LOCK_DELTA_TRIGGER_ROWS` (`8,192`). Firing off-lock prewrite at `32 MiB`
/// (with at least `OFF_LOCK_DELTA_BYTES_MIN_ROWS` mutated rows) keeps >10,000
/// rows of non-blocking runway before `DELTA_HANDOFF_HEADROOM_LIMIT` (`B-114c`).
pub(crate) const OFF_LOCK_DELTA_TRIGGER_BYTES: usize = 32 * 1024 * 1024;
pub(crate) const OFF_LOCK_DELTA_BYTES_MIN_ROWS: usize =
    super::impl_pages::CHECKPOINT_BATCH_ROWS * 4;
/// A collection up to this size is copied by a checkpoint in two or three
/// seconds (30 to 50 microseconds a row): about what its deltas would hold
/// writers for, and one stretch instead of several.
const SHORT_COPY_ROWS: u64 = 2 * MAINTENANCE_PACED_FROM_ROWS;
/// Rows a checkpoint copies in the time a delta takes to write one updated
/// row, both versions: about 0.3 milliseconds. Rounded up, towards the copy.
const COPIED_ROWS_PER_UPDATED_ROW: u64 = 12;
/// How often a statement looks for such a collection.
const DELTA_SAMPLE_MS: u64 = 5;
/// A wait for scans before a checkpoint is worth a log line from here.
const CHECKPOINT_READER_WAIT_REPORTED_FROM_MS: u64 = 100;
/// WAL references always kept, whatever the page cache: those of one full
/// delta, at a quarter of a kilobyte a row. The budget below it held about
/// 4,300 rows on a 256 MiB store, less than the delta they prove; a statement
/// that arrived just under the volume trigger went past it, the collection's
/// references were dropped and the next checkpoint copied the whole table.
const ROW_REFERENCES_FLOOR_BYTES: usize =
    crate::storage::unified::segment::CHECKPOINT_MUTATIONS_MAX * 256;
/// The part of them a checkpoint by volume is planned for, for each row.
const ROW_REFERENCES_PLANNED_BYTES_PER_ROW: usize = 256;
/// Checkpoints by volume closer together than this are worth a warning,
/// at most one a minute.
const VOLUME_CHECKPOINT_WARNING_MS: u64 = 30_000;
const VOLUME_WARNING_EVERY_MS: u64 = 60_000;
/// Non-tail secondary index posting threshold (`postings_ms`) above which a
/// sparse delta is considered heavy (rewriting scattered CoW B-tree leaves).
/// On `> 512 MiB` servers with ample WAL and `SegmentArena` headroom, suppress
/// redundant volume-only deltas for `VOLUME_DELTA_HEAVY_SORTED_COOLDOWN` so
/// streaming writes do not trigger repeated high-WAF index rewrites (`B-78d`).
const HEAVY_SORTED_DELTA_POSTINGS_MS: u64 = 200;
const VOLUME_DELTA_HEAVY_SORTED_COOLDOWN: std::time::Duration = std::time::Duration::from_secs(30);
/// Exponential retry backoff when a first-publication volume checkpoint misses
/// `vault_publication_lock.try_lock()`: starts at 50 ms and caps at 500 ms so
/// concurrent writers never spin hot yet never stay locked out for 30 s on a
/// single contended tick (`B-35c`).
const FIRST_PUBLICATION_BUSY_BACKOFF_BASE_MS: u64 = 50;
const FIRST_PUBLICATION_BUSY_BACKOFF_MAX_MS: u64 = 500;

/// Maximum pending rows allowed before foreground writers pace briefly behind
/// an in-flight off-lock volume delta checkpoint so concurrent multi-thread
/// bursts (up to ~20 in-flight 100-row batches) never overrun
/// `CHECKPOINT_MUTATIONS_MAX` into a whole-collection republish.
pub(crate) const DELTA_HANDOFF_HEADROOM_LIMIT: usize =
    crate::storage::unified::segment::CHECKPOINT_ROWS_PLANNED - 2_048;

/// Changed rows a copy may collect, at least. With more memory it is more: at
/// 8 bytes each, or twice that until the ones that came twice are sorted out.
const CHANGES_OF_A_COPY_MIN: usize = crate::storage::unified::segment::CHECKPOINT_ROWS_PLANNED * 8;
const MEMORY_FOR_A_CHANGE_OF_A_COPY: u64 = 512;

/// The longest a statement waits so that the copy of its table gets ahead.
pub(crate) const COPY_WAIT_MAX: std::time::Duration = std::time::Duration::from_millis(100);
/// One with many rows waits for each of them. Four clients that load 20,000
/// rows in a statement write 260,000 rows a second, more than a copy does, and
/// 100 milliseconds of each changed nothing: the memory was used up first, and
/// a checkpoint copied all with every writer waiting, for 57 seconds.
const COPY_WAIT_FOR_A_ROW: std::time::Duration = std::time::Duration::from_micros(50);
const COPY_WAIT_FOR_ROWS_MAX: std::time::Duration = std::time::Duration::from_secs(2);

/// The longest a statement with so many rows waits for a copy to get ahead.
pub(crate) fn copy_wait_for_rows(rows: usize) -> std::time::Duration {
    u32::try_from(rows)
        .ok()
        .and_then(|rows| COPY_WAIT_FOR_A_ROW.checked_mul(rows))
        .map_or(COPY_WAIT_FOR_ROWS_MAX, |wait| {
            wait.min(COPY_WAIT_FOR_ROWS_MAX)
        })
}

/// A collection that is being copied beside its writers.
struct RunningCopy {
    thread: std::thread::ThreadId,
    collection: String,
    changes: Arc<crate::storage::unified::ChangeWatch>,
    changes_max: usize,
    stage: CopyStage,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum CopyStage {
    /// The rows are being written, or the changes since, or another collection
    /// of the same checkpoint.
    Writing,
    /// It waits for its checkpoint, which has room for so many changes.
    Ready(usize),
    /// Its checkpoint holds the writers and wants nobody to wait outside.
    Checkpoint,
}

impl RunningCopy {
    /// How long a statement that writes to the collection waits.
    fn wait(&self) -> std::time::Duration {
        let wait = match self.stage {
            CopyStage::Writing => self.changes.entries() >= self.changes_max / 2,
            CopyStage::Ready(room) => self.changes.entries() >= room,
            CopyStage::Checkpoint => false,
        };
        if wait {
            COPY_WAIT_MAX
        } else {
            std::time::Duration::ZERO
        }
    }
}

/// How fast statements go on with the collections that are being copied, all
/// of them together. Each takes its turn, the turns are at even distances, and
/// so all wait a little instead of some for long.
#[derive(Debug, Clone, Copy)]
struct Pace {
    /// From the turn of one row to the next.
    apart: std::time::Duration,
    next: std::time::Instant,
    /// Nobody waits after that, if the copy forgets to say so.
    until: std::time::Instant,
}

/// How long a pace counts after the copy last asked for it.
const PACE_KEPT: std::time::Duration = std::time::Duration::from_secs(2);

impl Pace {
    /// How long a statement with so many rows waits for its turn.
    fn turn(&mut self, rows: usize, now: std::time::Instant) -> std::time::Duration {
        if now >= self.until {
            return std::time::Duration::ZERO;
        }
        // It alone may be faster than the copy, and waits for each of its rows.
        if rows > ROWS_NOT_ANNOUNCED {
            return copy_wait_for_rows(rows);
        }
        let turn = self.next.max(now);
        let wait = turn - now;
        if wait >= COPY_WAIT_MAX {
            return COPY_WAIT_MAX;
        }
        self.next = turn + self.apart * rows.max(1) as u32;
        wait
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum VolumeTriggerReason {
    RowsEarly,
    RowsStandard,
    DirtyBytes,
    RefsHandoff,
    RefsCritical,
    LogLimit,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct VolumeDeltaTelemetry {
    /// Statements that waited for the copy of their table, and how long.
    pub copy_waits: u64,
    pub copy_wait_us_max: u64,
    pub copy_wait_us_total: u64,
    pub handoff_enqueued: u64,
    pub handoff_coalesced: u64,
    pub handoff_inline_fallback: u64,
    pub handoff_headroom_waits: u64,
    pub handoff_headroom_wait_ms_max: u64,
    pub handoff_headroom_wait_ms_total: u64,
    pub pace_skipped_unrelated: u64,
    pub trigger_rows_early: u64,
    pub trigger_rows_standard: u64,
    pub trigger_dirty_bytes: u64,
    pub trigger_refs_handoff: u64,
    pub trigger_refs_critical: u64,
    pub trigger_log_limit: u64,
    pub trigger_headroom_critical: u64,
    pub completed: u64,
    pub off_lock_prepared: u64,
    pub off_lock_consumed: u64,
    pub off_lock_catchup_passes: u64,
    pub off_lock_catchup_rows: u64,
    pub off_lock_tail_rows: u64,
    pub off_lock_aborted: u64,
    pub off_lock_overflow_pages_prewritten: u64,
    pub off_lock_overflow_pages_attached: u64,
    pub off_lock_overflow_pages_reclaimed: u64,
    pub checkpoints_total: u64,
    pub lock_hold_ms_last: u64,
    pub lock_hold_ms_max: u64,
    pub lock_hold_ms_total: u64,
    pub wal_sync_ms_last: u64,
    pub collections_ms_last: u64,
    pub catalog_ms_last: u64,
    pub indexes_ms_last: u64,
    pub publication_ms_last: u64,
    pub wal_truncation_ms_last: u64,
    pub bases_ms_last: u64,
    pub sparse_deltas_applied: u64,
    pub sparse_validate_ms_last: u64,
    pub sparse_data_ms_last: u64,
    pub sparse_postings_ms_last: u64,
    pub sparse_posting_bulk_trees: u64,
    pub sparse_posting_sorted_trees: u64,
    pub pub_proofs_ms_last: u64,
    pub pub_catalog_switch_ms_last: u64,
    pub pub_release_ms_last: u64,
}

#[derive(Default)]
enum PrewriteEpochState {
    #[default]
    Idle,
    /// An off-lock `prepare_sparse_cold_delta` thread is actively streaming
    /// `prewrite_overflow_batch` and/or `sync_file_data()` WITHOUT holding
    /// `vault_publication_lock`. Because it never acquires
    /// `vault_publication_lock` while in `Streaming`, lock holders can safely
    /// request cancellation and wait on `changed`.
    Streaming { epoch: u64, cancel_requested: bool },
    /// Off-lock prewrite completed and registered every allocated overflow
    /// page ID here. Adopted by `persist_to_pages` or reclaimed cleanly by
    /// `flush_paged_registry_with`.
    Ready { epoch: u64, page_ids: Vec<u32> },
    /// Off-lock prewrite hit an I/O error and fenced ownership on the pager.
    Failed { epoch: u64 },
}

/// The delta that a checkpoint writes in slices at the moment. Writers fill
/// the next one meanwhile, and wait only when that one is full.
struct ListedForSlices {
    /// Another number for every pass.
    list: u64,
    behind: Arc<RowsBehindSlices>,
}

/// Counted under a lock of its own: that reads thousands of changes, and the
/// statements of other collections need the tracker meanwhile.
struct RowsBehindSlices {
    since: Vec<(u64, u64)>,
    /// Rows changed since, and the changes recorded when they were counted.
    counted: parking_lot::Mutex<(usize, u64)>,
}

/// Changes after which the rows behind the slices are counted again.
const COUNT_AGAIN_AFTER: u64 = 512;

#[derive(Default)]
pub(in crate::storage::unified) struct VolumeDeltaTracker {
    in_flight: std::collections::HashSet<String>,
    /// Those of them that are copied whole.
    copied: std::collections::HashSet<String>,
    /// Rows that running statements will add to a collection and that are not
    /// in its mutation journal yet.
    announced_rows: HashMap<String, usize>,
    /// Announced rows taken back so far, because they are in the journal now
    /// or will never be.
    announced_rows_ended: u64,
    slices: HashMap<String, ListedForSlices>,
    lists: u64,
    /// Keyed by monotonic unique `staging_id` (NEVER by collection name alone)
    /// so overlapping `prepare_paced_primary` calls on the same collection
    /// (e.g. background first publication + explicit `runtime.checkpoint()`)
    /// each have their own changed rows (`M-14` Stage 1B).
    next_staging_id: u64,
    staging_first_pubs: HashMap<u64, RunningCopy>,
    /// Rows of the statements that wrote to these collections since the first
    /// of them was registered, as far as the statements know them.
    rows_let_through: u64,
    pace: Option<Pace>,
    prewrite: PrewriteEpochState,
    cur_sparse_validate_ms: u64,
    cur_sparse_data_ms: u64,
    cur_sparse_postings_ms: u64,
    last_heavy_sorted_delta_at: Option<std::time::Instant>,
    /// Collections whose index entries took more than expected in their last
    /// delta, and how much.
    long_entries: HashMap<String, usize>,
    /// Checkpoints that copied a large collection, by the reason its delta
    /// was declined.
    whole_copies: std::collections::BTreeMap<&'static str, u64>,
    telemetry: VolumeDeltaTelemetry,
}

#[derive(Default)]
pub(in crate::storage::unified) struct VolumeDeltaCoordinator {
    in_flight_count: std::sync::atomic::AtomicUsize,
    slices_count: std::sync::atomic::AtomicUsize,
    staging_in_flight_count: std::sync::atomic::AtomicUsize,
    state: parking_lot::Mutex<VolumeDeltaTracker>,
    changed: parking_lot::Condvar,
    /// Held by the checkpoint that writes slices. Another one waits, and finds
    /// little left.
    pub(super) one_writes_slices: parking_lot::Mutex<()>,
    /// What statements that asked for room did, for a test that fails.
    #[cfg(test)]
    room_events: parking_lot::Mutex<Vec<String>>,
    /// Rows a checkpoint is planned for in a test, or zero.
    #[cfg(test)]
    planned_rows: std::sync::atomic::AtomicUsize,
    #[cfg(test)]
    deltas_only: std::sync::atomic::AtomicBool,
}

impl VolumeDeltaTelemetry {
    fn note_copy_wait(&mut self, waited: std::time::Duration) {
        let waited_us = waited.as_micros() as u64;
        self.copy_waits += 1;
        self.copy_wait_us_max = self.copy_wait_us_max.max(waited_us);
        self.copy_wait_us_total += waited_us;
    }

    fn note_headroom_wait(&mut self, waited: std::time::Duration) {
        let waited_ms = waited.as_millis() as u64;
        self.handoff_headroom_wait_ms_max = self.handoff_headroom_wait_ms_max.max(waited_ms);
        self.handoff_headroom_wait_ms_total = self
            .handoff_headroom_wait_ms_total
            .saturating_add(waited_ms);
    }
}

fn revisions_delta(current: &[(u64, u64)], before: &[(u64, u64)]) -> u64 {
    current
        .iter()
        .map(|&(segment, revision)| {
            let prev = before
                .iter()
                .find_map(|&(s, r)| (s == segment).then_some(r))
                .unwrap_or(0);
            revision.saturating_sub(prev)
        })
        .sum()
}

impl VolumeDeltaCoordinator {
    #[inline]
    pub(super) fn has_in_flight(&self) -> bool {
        self.in_flight_count
            .load(std::sync::atomic::Ordering::Acquire)
            != 0
    }

    #[inline]
    pub(super) fn has_in_flight_staging(&self) -> bool {
        self.staging_in_flight_count
            .load(std::sync::atomic::Ordering::Acquire)
            != 0
    }

    fn has_slices(&self) -> bool {
        self.slices_count.load(std::sync::atomic::Ordering::Acquire) != 0
    }

    fn is_in_slices(&self, collection: &str) -> bool {
        self.has_slices() && self.state.lock().slices.contains_key(collection)
    }

    /// Whether a checkpoint is on its way that makes room in a collection.
    fn is_being_written(&self, collection: &str) -> bool {
        self.is_in_flight(collection) || self.is_in_slices(collection)
    }

    /// Collections a checkpoint in progress writes: those handed to it, and
    /// those whose delta goes into the base in slices.
    fn paced_collections(&self) -> Vec<String> {
        let state = self.state.lock();
        let sliced = state.slices.keys();
        let others = sliced.filter(|name| !state.in_flight.contains(*name));
        state.in_flight.iter().chain(others).cloned().collect()
    }

    /// The slices take the rows changed before `since`. Writers count from
    /// here. Called with the writers stopped.
    pub(super) fn begin_list(&self, collection: &str, since: Vec<(u64, u64)>) {
        let mut state = self.state.lock();
        state.lists += 1;
        let list = ListedForSlices {
            list: state.lists,
            behind: Arc::new(RowsBehindSlices {
                since,
                counted: parking_lot::Mutex::new((0, 0)),
            }),
        };
        state.slices.insert(collection.to_owned(), list);
        self.slices_count
            .store(state.slices.len(), std::sync::atomic::Ordering::Release);
        self.changed.notify_all();
    }

    pub(super) fn end_slices(&self, collection: &str) {
        let mut state = self.state.lock();
        if state.slices.remove(collection).is_some() {
            self.slices_count
                .store(state.slices.len(), std::sync::atomic::Ordering::Release);
            self.changed.notify_all();
        }
    }

    /// The list whose slices are being written, and the rows changed since it
    /// was made: exact enough to tell whether they reach `limit`.
    pub(super) fn rows_behind_slices(
        &self,
        collection: &str,
        manager: &SegmentManager,
        limit: usize,
    ) -> Option<(u64, usize)> {
        if !self.has_slices() {
            return None;
        }
        let (list, listed) = {
            let state = self.state.lock();
            let listed = state.slices.get(collection)?;
            (listed.list, Arc::clone(&listed.behind))
        };
        let mut counted = listed.counted.lock();
        // A statement records two or three changes for a row.
        let changes = revisions_delta(&manager.checkpoint_revisions(), &listed.since);
        let later = changes.saturating_sub(counted.1);
        let behind = counted
            .0
            .saturating_add(usize::try_from(later).unwrap_or(usize::MAX));
        if behind < limit || later < COUNT_AGAIN_AFTER {
            return Some((list, behind));
        }
        let rows = manager
            .checkpoint_mutations_since(&listed.since)
            .map_or(usize::MAX, |rows| rows.len());
        *counted = (rows, changes);
        Some((list, rows))
    }

    /// Wait until the checkpoint of a collection ends or begins to write its
    /// delta in slices.
    fn wait_for_slices(&self, collection: &str, max_wait: std::time::Duration) {
        self.wait_while(max_wait, |state| {
            state.in_flight.contains(collection) && !state.slices.contains_key(collection)
        });
    }

    /// Wait until the slices of `list` are written.
    fn wait_for_list(&self, collection: &str, list: u64, max_wait: std::time::Duration) {
        self.wait_while(max_wait, |state| {
            state
                .slices
                .get(collection)
                .is_some_and(|listed| listed.list == list)
        });
    }

    /// Wait until rows of a collection are in its base: until its checkpoint
    /// ends, or one pass of its slices. A checkpoint that is about to begin
    /// its slices ends the wait too, and the caller looks again.
    fn wait_for_pass(&self, collection: &str, max_wait: std::time::Duration) {
        let list = {
            let state = self.state.lock();
            state.slices.get(collection).map(|listed| listed.list)
        };
        match list {
            Some(list) => self.wait_for_list(collection, list, max_wait),
            None => self.wait_for_slices(collection, max_wait),
        }
    }

    fn register_first_pub_staging(
        &self,
        collection: &str,
        changes: Arc<crate::storage::unified::ChangeWatch>,
        changes_max: usize,
    ) -> u64 {
        let mut state = self.state.lock();
        if state.staging_first_pubs.is_empty() {
            state.rows_let_through = 0;
            state.pace = None;
        }
        state.next_staging_id = state.next_staging_id.wrapping_add(1).max(1);
        let staging_id = state.next_staging_id;
        state.staging_first_pubs.insert(
            staging_id,
            RunningCopy {
                thread: std::thread::current().id(),
                collection: collection.to_owned(),
                changes,
                changes_max,
                stage: CopyStage::Writing,
            },
        );
        self.staging_in_flight_count.store(
            state.staging_first_pubs.len(),
            std::sync::atomic::Ordering::Release,
        );
        // See `may_be_copied`.
        self.changed.notify_all();
        staging_id
    }

    pub(super) fn unregister_first_pub_staging(&self, staging_id: u64) {
        let mut state = self.state.lock();
        if state.staging_first_pubs.remove(&staging_id).is_some() {
            self.staging_in_flight_count.store(
                state.staging_first_pubs.len(),
                std::sync::atomic::Ordering::Release,
            );
            self.changed.notify_all();
        }
    }

    fn set_copy_stage(&self, staging_id: u64, stage: CopyStage) {
        let mut state = self.state.lock();
        if let Some(copy) = state.staging_first_pubs.get_mut(&staging_id) {
            copy.stage = stage;
        }
        self.changed.notify_all();
    }

    pub(super) fn rows_let_through(&self) -> u64 {
        self.state.lock().rows_let_through
    }

    /// Let statements write to the copied collections with so many rows a
    /// second. `None`: as fast as they can. It counts for `PACE_KEPT`.
    pub(super) fn set_pace(&self, rows_per_second: Option<f64>) {
        let now = std::time::Instant::now();
        let mut state = self.state.lock();
        let next = state.pace.map_or(now, |pace| pace.next);
        state.pace = rows_per_second.map(|rows| Pace {
            apart: std::time::Duration::from_secs_f64(1.0 / rows.max(1.0)),
            next,
            until: now + PACE_KEPT,
        });
    }

    pub(super) fn keep_pace(&self) {
        let now = std::time::Instant::now();
        if let Some(pace) = self.state.lock().pace.as_mut() {
            if now < pace.until {
                pace.until = now + PACE_KEPT;
            }
        }
    }

    /// Let a statement that is about to write wait for the copy of its table,
    /// if that would not keep up otherwise. Call it with no lock held.
    fn wait_for_slow_copies(
        &self,
        touches: impl Fn(&str) -> bool,
        rows: usize,
        max_wait: std::time::Duration,
    ) {
        let thread = std::thread::current().id();
        let mut state = self.state.lock();
        let touched: Vec<(u64, std::time::Duration)> = state
            .staging_first_pubs
            .iter()
            .filter(|(_, copy)| copy.thread != thread && touches(&copy.collection))
            .map(|(id, copy)| (*id, copy.wait()))
            .collect();
        if touched.is_empty() {
            return;
        }
        state.rows_let_through += rows.max(1) as u64;
        let slow: Vec<(u64, std::time::Duration)> = touched
            .into_iter()
            .filter(|(_, wait)| !wait.is_zero())
            .collect();
        let Some(wait) = slow.iter().map(|(_, wait)| *wait).max() else {
            let now = std::time::Instant::now();
            let wait = state
                .pace
                .as_mut()
                .map_or(std::time::Duration::ZERO, |pace| pace.turn(rows, now))
                .min(max_wait);
            if !wait.is_zero() {
                state.telemetry.note_copy_wait(wait);
                drop(state);
                std::thread::sleep(wait);
            }
            return;
        };
        let wait = wait.max(copy_wait_for_rows(rows)).min(max_wait);
        let started = std::time::Instant::now();
        let deadline = started + wait;
        let asks = |state: &VolumeDeltaTracker| {
            slow.iter().any(|(id, _)| {
                state
                    .staging_first_pubs
                    .get(id)
                    .is_some_and(|copy| !copy.wait().is_zero())
            })
        };
        while asks(&state) && !self.changed.wait_until(&mut state, deadline).timed_out() {}
        state.telemetry.note_copy_wait(started.elapsed());
    }

    fn copies_elsewhere(state: &VolumeDeltaTracker) -> bool {
        let thread = std::thread::current().id();
        state
            .staging_first_pubs
            .values()
            .any(|copy| copy.thread != thread)
    }

    /// Whether another thread copies a collection, or publishes the copy.
    pub(super) fn copy_in_progress(&self) -> bool {
        self.has_in_flight_staging() && Self::copies_elsewhere(&self.state.lock())
    }

    fn expects_a_copy(state: &VolumeDeltaTracker) -> bool {
        !state.copied.is_empty() || Self::copies_elsewhere(state)
    }

    /// The same, or whether the background worker was asked for one.
    pub(super) fn copy_expected(&self) -> bool {
        (self.has_in_flight() || self.has_in_flight_staging())
            && Self::expects_a_copy(&self.state.lock())
    }

    /// Wait until no copy is expected any more. False if one still is after
    /// `max_wait`.
    pub(super) fn wait_for_expected_copies(&self, max_wait: std::time::Duration) -> bool {
        let started = std::time::Instant::now();
        let deadline = started + max_wait;
        let mut state = self.state.lock();
        while Self::expects_a_copy(&state)
            && !self.changed.wait_until(&mut state, deadline).timed_out()
        {}
        if !max_wait.is_zero() {
            state.telemetry.note_copy_wait(started.elapsed());
        }
        !Self::expects_a_copy(&state)
    }

    /// Wait until no other thread copies a collection. False if one still does
    /// after `max_wait`.
    pub(super) fn wait_for_copies(&self, max_wait: std::time::Duration) -> bool {
        let deadline = std::time::Instant::now() + max_wait;
        let mut state = self.state.lock();
        while Self::copies_elsewhere(&state) {
            if self.changed.wait_until(&mut state, deadline).timed_out() {
                return !Self::copies_elsewhere(&state);
            }
        }
        true
    }

    fn announced_rows_ended(&self) -> u64 {
        self.state.lock().announced_rows_ended
    }

    /// Announces rows if they fit into `room` next to those others announced.
    /// `room` was read when `ended` rows had been taken back: the ones since
    /// then may be in the journal without having been counted there.
    fn announce_rows(
        self: &Arc<Self>,
        collection: &str,
        rows: usize,
        room: usize,
        ended: u64,
    ) -> Result<AnnouncedRows, NoRoom> {
        let mut state = self.state.lock();
        let others = state.announced_rows.get(collection).copied().unwrap_or(0);
        let since = usize::try_from(state.announced_rows_ended - ended).unwrap_or(usize::MAX);
        if rows > room {
            return Err(NoRoom::ForChanges);
        }
        if others.saturating_add(since) > room - rows {
            return Err(if since > 0 {
                NoRoom::CountAgain
            } else {
                NoRoom::ForAnnounced
            });
        }
        if let Some(announced) = state.announced_rows.get_mut(collection) {
            *announced += rows;
        } else {
            state.announced_rows.insert(collection.to_owned(), rows);
        }
        Ok(AnnouncedRows {
            coordinator: Arc::clone(self),
            collection: collection.to_owned(),
            rows,
        })
    }

    fn take_back_announced_rows(&self, collection: &str, rows: usize) {
        let mut state = self.state.lock();
        if let Some(announced) = state.announced_rows.get_mut(collection) {
            *announced = announced.saturating_sub(rows);
            if *announced == 0 {
                state.announced_rows.remove(collection);
            }
        }
        state.announced_rows_ended += rows as u64;
        drop(state);
        self.changed.notify_all();
    }

    /// Waits until announced rows are taken back, or a checkpoint of the
    /// collection begins or ends.
    fn wait_for_announced_rows(&self, collection: &str, ended: u64, max_wait: std::time::Duration) {
        let mut state = self.state.lock();
        let in_flight = state.in_flight.contains(collection);
        state.telemetry.handoff_headroom_waits += 1;
        let started = std::time::Instant::now();
        let deadline = started + max_wait;
        while state.announced_rows_ended == ended
            && state.in_flight.contains(collection) == in_flight
            && !self.changed.wait_until(&mut state, deadline).timed_out()
        {}
        state.telemetry.note_headroom_wait(started.elapsed());
    }

    pub(super) fn try_claim(&self, collection: &str) -> bool {
        let mut state = self.state.lock();
        if state.in_flight.contains(collection) {
            state.telemetry.handoff_coalesced += 1;
            return false;
        }
        state.in_flight.insert(collection.to_owned());
        self.in_flight_count
            .store(state.in_flight.len(), std::sync::atomic::Ordering::Release);
        state.telemetry.handoff_enqueued += 1;
        true
    }

    pub(super) fn is_in_flight(&self, collection: &str) -> bool {
        if !self.has_in_flight() {
            return false;
        }
        self.state.lock().in_flight.contains(collection)
    }

    /// Which of these to copy next: one that a statement asked for, or else the
    /// first. The writers of that one have the least room left.
    pub(super) fn next_to_copy<'a>(&self, mut names: impl Iterator<Item = &'a str>) -> usize {
        if !self.has_in_flight() {
            return 0;
        }
        let state = self.state.lock();
        names
            .position(|name| state.in_flight.contains(name))
            .unwrap_or(0)
    }

    fn note_copied(&self, collection: &str) {
        self.state.lock().copied.insert(collection.to_owned());
    }

    fn is_copied(&self, collection: &str) -> bool {
        Self::may_be_copied(&self.state.lock(), collection)
    }

    /// Whether the checkpoint on its way copies the collection. Beside a copy
    /// of any other one it does that too, once there is no room for more
    /// changes: it looks again before it holds the writers. Nobody waits for
    /// room then: with 16 collections of 380,000 rows, 15 of them were copied
    /// for 28 seconds, and soon every connection waited for the last one.
    fn may_be_copied(state: &VolumeDeltaTracker, collection: &str) -> bool {
        state.copied.contains(collection)
            || (state.in_flight.contains(collection) && !state.staging_first_pubs.is_empty())
    }

    pub(super) fn note_entry_bytes(&self, collection: &str, entry_bytes: Option<usize>) {
        let Some(bytes) = entry_bytes else {
            return;
        };
        let mut state = self.state.lock();
        if bytes > PostingLimits::ENTRY_BYTES {
            state.long_entries.insert(collection.to_owned(), bytes);
        } else {
            state.long_entries.remove(collection);
        }
    }

    fn entry_bytes(&self, collection: &str) -> usize {
        let state = self.state.lock();
        let long = state.long_entries.get(collection).copied();
        long.unwrap_or(PostingLimits::ENTRY_BYTES)
    }

    pub(super) fn note_coalesced(&self) {
        self.state.lock().telemetry.handoff_coalesced += 1;
    }

    pub(super) fn note_inline_fallback(&self) {
        self.state.lock().telemetry.handoff_inline_fallback += 1;
    }

    pub(super) fn note_off_lock_prepared(&self) {
        self.state.lock().telemetry.off_lock_prepared += 1;
    }

    pub(super) fn note_off_lock_catchup(&self, added_rows: usize) {
        let mut state = self.state.lock();
        state.telemetry.off_lock_catchup_passes += 1;
        state.telemetry.off_lock_catchup_rows = state
            .telemetry
            .off_lock_catchup_rows
            .saturating_add(added_rows as u64);
    }

    pub(super) fn note_off_lock_consumed(&self, tail_rows: usize) {
        let mut state = self.state.lock();
        state.telemetry.off_lock_consumed += 1;
        state.telemetry.off_lock_tail_rows = state
            .telemetry
            .off_lock_tail_rows
            .saturating_add(tail_rows as u64);
    }

    pub(super) fn note_off_lock_aborted(&self) {
        self.state.lock().telemetry.off_lock_aborted += 1;
    }

    pub(super) fn note_off_lock_overflow_prewritten(&self, pages: usize) {
        let mut state = self.state.lock();
        state.telemetry.off_lock_overflow_pages_prewritten = state
            .telemetry
            .off_lock_overflow_pages_prewritten
            .saturating_add(pages as u64);
    }

    pub(super) fn note_off_lock_overflow_attached(&self, pages: usize) {
        let mut state = self.state.lock();
        state.telemetry.off_lock_overflow_pages_attached = state
            .telemetry
            .off_lock_overflow_pages_attached
            .saturating_add(pages as u64);
    }

    pub(super) fn note_off_lock_overflow_reclaimed(&self, pages: usize) {
        let mut state = self.state.lock();
        state.telemetry.off_lock_overflow_pages_reclaimed = state
            .telemetry
            .off_lock_overflow_pages_reclaimed
            .saturating_add(pages as u64);
    }

    pub(super) fn is_prewrite_idle(&self) -> bool {
        matches!(self.state.lock().prewrite, PrewriteEpochState::Idle)
    }

    pub(super) fn begin_prewrite_streaming(&self, epoch: u64) -> bool {
        let mut state = self.state.lock();
        if !matches!(state.prewrite, PrewriteEpochState::Idle) {
            return false;
        }
        state.prewrite = PrewriteEpochState::Streaming {
            epoch,
            cancel_requested: false,
        };
        true
    }

    /// Go on with the pages of the epoch that is `Ready`, without a lock.
    /// `None` if a checkpoint has taken it.
    pub(super) fn resume_prewrite_streaming(&self) -> Option<(u64, Vec<u32>)> {
        let mut state = self.state.lock();
        let PrewriteEpochState::Ready { epoch, page_ids } = &mut state.prewrite else {
            return None;
        };
        let (epoch, pages) = (*epoch, std::mem::take(page_ids));
        state.prewrite = PrewriteEpochState::Streaming {
            epoch,
            cancel_requested: false,
        };
        Some((epoch, pages))
    }

    /// Go on with an epoch that is open and has no pages for its checkpoint
    /// to adopt. Not with one that somebody else ended in the meantime.
    pub(super) fn resume_empty_prewrite_streaming(&self) -> Option<u64> {
        let mut state = self.state.lock();
        let epoch = match &state.prewrite {
            PrewriteEpochState::Ready { epoch, page_ids } if page_ids.is_empty() => *epoch,
            _ => return None,
        };
        state.prewrite = PrewriteEpochState::Streaming {
            epoch,
            cancel_requested: false,
        };
        Some(epoch)
    }

    pub(super) fn is_prewrite_cancel_requested(&self, epoch: u64) -> bool {
        !matches!(
            self.state.lock().prewrite,
            PrewriteEpochState::Streaming {
                epoch: active,
                cancel_requested: false,
            } if active == epoch
        )
    }

    pub(super) fn finish_prewrite_streaming(&self, epoch: u64, page_ids: Vec<u32>) {
        let mut state = self.state.lock();
        if matches!(state.prewrite, PrewriteEpochState::Streaming { epoch: active, .. } if active == epoch)
        {
            state.prewrite = PrewriteEpochState::Ready { epoch, page_ids };
            self.changed.notify_all();
        }
    }

    pub(super) fn fail_prewrite_streaming(&self, epoch: u64) {
        let mut state = self.state.lock();
        if matches!(state.prewrite, PrewriteEpochState::Streaming { epoch: active, .. } if active == epoch)
        {
            state.prewrite = PrewriteEpochState::Failed { epoch };
            self.changed.notify_all();
        }
    }

    /// Wait for any in-flight off-lock overflow prewrite (`Streaming`) to finish
    /// (requesting early cancellation of its off-lock `sync_file_data`), then
    /// take any `Ready` prewrite epoch and its full list of reserved page IDs.
    ///
    /// Safe to call while holding `vault_publication_lock`: `Streaming` never
    /// acquires `vault_publication_lock` before transitioning to `Ready`/`Failed`.
    /// It does take the pager's ownership lock: never call this holding that.
    pub(super) fn take_ready_prewrite_waiting(
        &self,
    ) -> Result<Option<(u64, Vec<u32>)>, StoreError> {
        let mut state = self.state.lock();
        loop {
            match &mut state.prewrite {
                PrewriteEpochState::Streaming {
                    cancel_requested, ..
                } => {
                    *cancel_requested = true;
                    self.changed.wait(&mut state);
                }
                PrewriteEpochState::Idle => return Ok(None),
                PrewriteEpochState::Ready { .. } => {
                    let PrewriteEpochState::Ready { epoch, page_ids } =
                        std::mem::replace(&mut state.prewrite, PrewriteEpochState::Idle)
                    else {
                        unreachable!();
                    };
                    return Ok(Some((epoch, page_ids)));
                }
                PrewriteEpochState::Failed { epoch } => {
                    return Err(StoreError::Io(std::io::Error::other(format!(
                        "off-lock overflow prewrite epoch {epoch} failed; recovery required"
                    ))));
                }
            }
        }
    }

    pub(super) fn begin_checkpoint_phase_accum(&self) {
        let mut state = self.state.lock();
        state.cur_sparse_validate_ms = 0;
        state.cur_sparse_data_ms = 0;
        state.cur_sparse_postings_ms = 0;
    }

    fn checkpoints(&self) -> u64 {
        self.state.lock().telemetry.checkpoints_total
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn record_checkpoint_phases(
        &self,
        held_ms: u64,
        wal_sync_ms: u64,
        collections_ms: u64,
        catalog_ms: u64,
        indexes_ms: u64,
        publication_ms: u64,
        wal_truncation_ms: u64,
        bases_ms: u64,
    ) {
        let mut state = self.state.lock();
        let sv = state.cur_sparse_validate_ms;
        let sd = state.cur_sparse_data_ms;
        let sp = state.cur_sparse_postings_ms;
        let t = &mut state.telemetry;
        t.checkpoints_total = t.checkpoints_total.saturating_add(1);
        t.lock_hold_ms_last = held_ms;
        t.lock_hold_ms_max = t.lock_hold_ms_max.max(held_ms);
        t.lock_hold_ms_total = t.lock_hold_ms_total.saturating_add(held_ms);
        t.wal_sync_ms_last = wal_sync_ms;
        t.collections_ms_last = collections_ms;
        t.catalog_ms_last = catalog_ms;
        t.indexes_ms_last = indexes_ms;
        t.publication_ms_last = publication_ms;
        t.wal_truncation_ms_last = wal_truncation_ms;
        t.bases_ms_last = bases_ms;
        t.sparse_validate_ms_last = sv;
        t.sparse_data_ms_last = sd;
        t.sparse_postings_ms_last = sp;
    }

    pub(super) fn record_publication_phases(
        &self,
        proofs_ms: u64,
        catalog_switch_ms: u64,
        release_ms: u64,
    ) {
        let mut state = self.state.lock();
        let t = &mut state.telemetry;
        t.pub_proofs_ms_last = proofs_ms;
        t.pub_catalog_switch_ms_last = catalog_switch_ms;
        t.pub_release_ms_last = release_ms;
    }

    pub(super) fn record_sparse_delta_phases(
        &self,
        validate_ms: u64,
        data_ms: u64,
        postings_ms: u64,
        bulk_trees: u64,
        sorted_trees: u64,
    ) {
        let mut state = self.state.lock();
        state.cur_sparse_validate_ms = state.cur_sparse_validate_ms.saturating_add(validate_ms);
        state.cur_sparse_data_ms = state.cur_sparse_data_ms.saturating_add(data_ms);
        state.cur_sparse_postings_ms = state.cur_sparse_postings_ms.saturating_add(postings_ms);
        let t = &mut state.telemetry;
        t.sparse_deltas_applied = t.sparse_deltas_applied.saturating_add(1);
        t.sparse_posting_bulk_trees = t.sparse_posting_bulk_trees.saturating_add(bulk_trees);
        t.sparse_posting_sorted_trees = t.sparse_posting_sorted_trees.saturating_add(sorted_trees);
        if sorted_trees > 0 && postings_ms >= HEAVY_SORTED_DELTA_POSTINGS_MS {
            state.last_heavy_sorted_delta_at = Some(std::time::Instant::now());
        }
    }

    pub(super) fn heavy_sorted_cooldown_active(&self) -> bool {
        self.state
            .lock()
            .last_heavy_sorted_delta_at
            .is_some_and(|at| at.elapsed() < VOLUME_DELTA_HEAVY_SORTED_COOLDOWN)
    }

    fn record_trigger_reason(&self, reason: VolumeTriggerReason, headroom_critical: bool) {
        let mut state = self.state.lock();
        let t = &mut state.telemetry;
        match reason {
            VolumeTriggerReason::RowsEarly => {
                t.trigger_rows_early = t.trigger_rows_early.saturating_add(1);
            }
            VolumeTriggerReason::RowsStandard => {
                t.trigger_rows_standard = t.trigger_rows_standard.saturating_add(1);
            }
            VolumeTriggerReason::DirtyBytes => {
                t.trigger_dirty_bytes = t.trigger_dirty_bytes.saturating_add(1);
            }
            VolumeTriggerReason::RefsHandoff => {
                t.trigger_refs_handoff = t.trigger_refs_handoff.saturating_add(1);
            }
            VolumeTriggerReason::RefsCritical => {
                t.trigger_refs_critical = t.trigger_refs_critical.saturating_add(1);
            }
            VolumeTriggerReason::LogLimit => {
                t.trigger_log_limit = t.trigger_log_limit.saturating_add(1);
            }
        }
        if headroom_critical {
            t.trigger_headroom_critical = t.trigger_headroom_critical.saturating_add(1);
        }
    }

    pub(super) fn note_pace_skipped_unrelated(&self) {
        let mut state = self.state.lock();
        state.telemetry.pace_skipped_unrelated =
            state.telemetry.pace_skipped_unrelated.saturating_add(1);
    }

    pub(super) fn release(&self, collection: &str, completed: bool) {
        let mut state = self.state.lock();
        state.in_flight.remove(collection);
        state.copied.remove(collection);
        self.in_flight_count
            .store(state.in_flight.len(), std::sync::atomic::Ordering::Release);
        if completed {
            state.telemetry.completed += 1;
        }
        self.changed.notify_all();
    }

    /// Briefly pace foreground writers when an off-lock volume delta is in
    /// flight and pending rows approach `CHECKPOINT_MUTATIONS_MAX`.
    #[cfg(test)]
    pub(crate) fn wait_while_in_flight(&self, collection: &str, max_wait: std::time::Duration) {
        self.wait_while(max_wait, |state| {
            state.in_flight.contains(collection) && !Self::may_be_copied(state, collection)
        });
    }

    fn wait_while(
        &self,
        max_wait: std::time::Duration,
        busy: impl Fn(&VolumeDeltaTracker) -> bool,
    ) {
        let mut state = self.state.lock();
        if !busy(&state) {
            return;
        }
        state.telemetry.handoff_headroom_waits += 1;
        let started = std::time::Instant::now();
        let deadline = started + max_wait;
        while busy(&state) {
            let Some(remaining) = deadline.checked_duration_since(std::time::Instant::now()) else {
                break;
            };
            if remaining.is_zero() {
                break;
            }
            if self.changed.wait_for(&mut state, remaining).timed_out() {
                break;
            }
        }
        state.telemetry.note_headroom_wait(started.elapsed());
    }

    pub(super) fn note_whole_copy(&self, reason: &'static str) {
        *self.state.lock().whole_copies.entry(reason).or_default() += 1;
    }

    pub(crate) fn telemetry(&self) -> VolumeDeltaTelemetry {
        self.state.lock().telemetry
    }
}

thread_local! {
    /// What the statement of this thread has announced.
    static ANNOUNCED_ROWS: std::cell::RefCell<Option<AnnouncedRows>> =
        const { std::cell::RefCell::new(None) };
}

/// The point the changes of a collection are counted from: the revisions of its
/// segments, and the rows left out there. After a checkpoint that left no row
/// in memory there is no segment, before the next one just as after it. Only
/// the list of rows, a new one each time, tells the two apart.
pub(crate) struct SavedPoint(Option<(Vec<(u64, u64)>, Option<Arc<Vec<EntityId>>>)>);

impl PartialEq for SavedPoint {
    fn eq(&self, other: &Self) -> bool {
        match (&self.0, &other.0) {
            (Some((segments, rows)), Some((others, other_rows))) => {
                segments == others
                    && match (rows, other_rows) {
                        (Some(rows), Some(others)) => Arc::ptr_eq(rows, others),
                        (rows, others) => rows.is_none() && others.is_none(),
                    }
            }
            (saved, other) => saved.is_none() && other.is_none(),
        }
    }
}

/// Why the rows of a statement cannot be announced.
enum NoRoom {
    /// The changed rows alone leave too little: a checkpoint has to write them.
    ForChanges,
    /// Other statements have announced theirs, and are writing them now.
    ForAnnounced,
    /// Rows were taken back while the changed ones were being counted.
    CountAgain,
}

/// Rows a statement is about to insert. Taken back when dropped: also after
/// an error or a panic.
struct AnnouncedRows {
    coordinator: Arc<VolumeDeltaCoordinator>,
    collection: String,
    rows: usize,
}

impl Drop for AnnouncedRows {
    fn drop(&mut self) {
        if self.rows > 0 {
            self.coordinator
                .take_back_announced_rows(&self.collection, self.rows);
        }
    }
}

/// While a statement writes to one collection: what it announces ends with it.
/// Holds what the statement around it had announced.
pub(crate) struct AnnouncedRowsScope(Option<AnnouncedRows>);

impl AnnouncedRowsScope {
    pub(crate) fn enter() -> Self {
        Self(ANNOUNCED_ROWS.with(|slot| slot.borrow_mut().take()))
    }

    /// The statement around this one has announced rows that are not written.
    pub(crate) fn inside_one_with_rows(&self) -> bool {
        self.0.as_ref().is_some_and(|announced| announced.rows > 0)
    }
}

impl Drop for AnnouncedRowsScope {
    fn drop(&mut self) {
        let ended =
            ANNOUNCED_ROWS.with(|slot| std::mem::replace(&mut *slot.borrow_mut(), self.0.take()));
        drop(ended);
    }
}

/// Owned single-flight lease for an off-lock post-publication volume delta
/// checkpoint handoff (`M-14` `c3`).
pub(crate) struct VolumeDeltaHandoff {
    store: Arc<UnifiedStore>,
    pub collection: String,
    completed: bool,
    /// Checkpoints completed when it was asked for.
    checkpoints: u64,
}

impl VolumeDeltaHandoff {
    /// Whether a checkpoint has ended since: it had every collection in it,
    /// and the writers of the rows this one was asked for had finished.
    pub(crate) fn is_saved(&self) -> bool {
        self.store.volume_deltas.checkpoints() > self.checkpoints
            && !self
                .store
                .checkpoint_deferred_collections()
                .contains(&self.collection)
    }

    pub(crate) fn mark_completed(&mut self) {
        self.completed = true;
    }
}

impl Drop for VolumeDeltaHandoff {
    fn drop(&mut self) {
        self.store
            .volume_deltas
            .release(&self.collection, self.completed);
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct FirstPublicationTelemetry {
    pub asked: u64,
    pub busy: u64,
    pub installed: u64,
    pub handoff_enqueued: u64,
    pub handoff_coalesced: u64,
    pub handoff_inline_fallback: u64,
    pub outer_lock_wait_us_max: u64,
    pub outer_lock_hold_us_max: u64,
    pub outer_lock_hold_us_total: u64,
}

#[derive(Debug, Default)]
struct FirstPublicationState {
    attempts: u8,
    last_attempt_ms: u64,
    busy_misses: u32,
    next_retry_after_ms: u64,
    in_flight_claims: u32,
}

#[derive(Debug, Default)]
pub(in crate::storage::unified) struct FirstPublicationTracker {
    collections: HashMap<String, FirstPublicationState>,
    telemetry: FirstPublicationTelemetry,
}

impl FirstPublicationTracker {
    fn busy_backoff_ms(busy_misses: u32) -> u64 {
        let shift = busy_misses.saturating_sub(1).min(4);
        FIRST_PUBLICATION_BUSY_BACKOFF_BASE_MS
            .saturating_mul(1u64 << shift)
            .min(FIRST_PUBLICATION_BUSY_BACKOFF_MAX_MS)
    }

    /// Claim a single-flight first-publication slot if the collection is
    /// eligible at `now_ms` (neither at its 2-attempt / 30 s cap, nor already
    /// in flight, nor inside a busy-lock hysteresis backoff window).
    fn try_claim(&mut self, collection: &str, now_ms: u64) -> Option<(u8, u32)> {
        let state = self.collections.entry(collection.to_owned()).or_default();
        if state.in_flight_claims > 0 {
            self.telemetry.handoff_coalesced += 1;
            return None;
        }
        if state.attempts >= 2
            || (state.attempts > 0
                && now_ms.saturating_sub(state.last_attempt_ms) < VOLUME_CHECKPOINT_WARNING_MS)
            || now_ms < state.next_retry_after_ms
        {
            return None;
        }
        state.in_flight_claims = 1;
        self.telemetry.asked += 1;
        Some((state.attempts, state.busy_misses))
    }

    /// Release an unstarted claim after `vault_publication_lock.try_lock()`
    /// returned `None`: does NOT consume one of the 2 real checkpoint attempts
    /// and schedules bounded exponential retry hysteresis.
    fn note_busy(&mut self, collection: &str, now_ms: u64) -> (u32, u64) {
        let state = self.collections.entry(collection.to_owned()).or_default();
        state.in_flight_claims = state.in_flight_claims.saturating_sub(1);
        state.busy_misses = state.busy_misses.saturating_add(1);
        let backoff_ms = Self::busy_backoff_ms(state.busy_misses);
        state.next_retry_after_ms = now_ms.saturating_add(backoff_ms);
        self.telemetry.busy += 1;
        (state.busy_misses, backoff_ms)
    }

    /// Record that `vault_publication_lock` was acquired and the real
    /// first-publication checkpoint attempt is now executing.
    fn note_started(&mut self, collection: &str, now_ms: u64) -> u8 {
        let state = self.collections.entry(collection.to_owned()).or_default();
        state.attempts = state.attempts.saturating_add(1);
        state.last_attempt_ms = now_ms;
        state.busy_misses = 0;
        state.next_retry_after_ms = 0;
        state.attempts
    }

    /// Release the in-flight claim after the checkpoint finishes (or unwinds).
    fn note_finished(&mut self, collection: &str, installed: bool) -> FirstPublicationTelemetry {
        if let Some(state) = self.collections.get_mut(collection) {
            state.in_flight_claims = state.in_flight_claims.saturating_sub(1);
        }
        if installed {
            self.telemetry.installed += 1;
        }
        self.telemetry
    }

    fn acquire_staging_claim(&mut self, collection: &str) {
        let state = self.collections.entry(collection.to_owned()).or_default();
        state.in_flight_claims = state.in_flight_claims.saturating_add(1);
    }

    fn release_staging_claim(&mut self, collection: &str) {
        if let Some(state) = self.collections.get_mut(collection) {
            state.in_flight_claims = state.in_flight_claims.saturating_sub(1);
        }
    }

    /// Whether this collection completed a first-publication attempt within
    /// `window_ms` of `now_ms`.
    fn recently_first_published(&self, collection: &str, now_ms: u64, window_ms: u64) -> bool {
        self.collections.get(collection).is_some_and(|state| {
            state.attempts > 0 && now_ms.saturating_sub(state.last_attempt_ms) < window_ms
        })
    }

    fn record_lock_timings(&mut self, wait_us: u64, hold_us: u64) {
        self.telemetry.outer_lock_wait_us_max = self.telemetry.outer_lock_wait_us_max.max(wait_us);
        self.telemetry.outer_lock_hold_us_max = self.telemetry.outer_lock_hold_us_max.max(hold_us);
        self.telemetry.outer_lock_hold_us_total = self
            .telemetry
            .outer_lock_hold_us_total
            .saturating_add(hold_us);
    }
}

/// While it lives no statement starts a copy of the collection.
pub(super) struct StagingClaim {
    tracker: Arc<parking_lot::Mutex<FirstPublicationTracker>>,
    collection: String,
}

impl Drop for StagingClaim {
    fn drop(&mut self) {
        self.tracker.lock().release_staging_claim(&self.collection);
    }
}

/// Held by `prepare_paced_primary` while it copies a collection and until the
/// checkpoint has published the copy: concurrent foreground statements then
/// launch no competing one (`M-14` Stage 1). It collects the rows that change
/// meanwhile, for as long as the memory allows.
pub(super) struct StagingFirstPublicationGuard {
    _claim: StagingClaim,
    coordinator: Arc<VolumeDeltaCoordinator>,
    staging_id: u64,
    pub(super) changes: Arc<crate::storage::unified::ChangeWatch>,
    pub(super) changes_max: usize,
}

impl StagingFirstPublicationGuard {
    pub(super) fn set_stage(&self, stage: CopyStage) {
        self.coordinator.set_copy_stage(self.staging_id, stage);
    }
}

impl Drop for StagingFirstPublicationGuard {
    fn drop(&mut self) {
        self.coordinator
            .unregister_first_pub_staging(self.staging_id);
    }
}

/// Owned single-flight lease transferred from a foreground statement to the
/// coalesced off-lock first-publication worker (`M-14` Stage 1).
///
/// Dropping before [`Self::mark_started`] releases the claim via bounded busy
/// backoff (e.g. if shutdown preempts the queued work); dropping after
/// [`Self::mark_started`] clears `in_flight` and records whether paged backing
/// was installed.
pub(crate) struct FirstPublicationHandoff {
    store: Arc<UnifiedStore>,
    pub collection: String,
    started: bool,
}

impl FirstPublicationHandoff {
    pub(crate) fn mark_started(&mut self) {
        if self.started {
            return;
        }
        self.started = true;
        let now = crate::utils::now_unix_millis();
        let attempt = self
            .store
            .first_publications
            .lock()
            .note_started(&self.collection, now);
        tracing::debug!(
            target: "reddb::checkpoint",
            collection = %self.collection,
            attempt,
            "first_publication_handoff_started: off-lock worker beginning initial paged backing"
        );
    }
}

impl Drop for FirstPublicationHandoff {
    fn drop(&mut self) {
        if !self.started {
            let now = crate::utils::now_unix_millis();
            let (busy_misses, retry_in_ms) = self
                .store
                .first_publications
                .lock()
                .note_busy(&self.collection, now);
            tracing::debug!(
                target: "reddb::checkpoint",
                collection = %self.collection,
                busy_misses,
                retry_in_ms,
                "first_publication_handoff_deferred: released unstarted off-lock claim"
            );
            return;
        }
        let installed = self
            .store
            .get_collection(&self.collection)
            .is_some_and(|manager| manager.backing_root_page().unwrap_or(0) != 0);
        let telemetry = self
            .store
            .first_publications
            .lock()
            .note_finished(&self.collection, installed);
        tracing::info!(
            target: "reddb::checkpoint",
            collection = %self.collection,
            installed,
            asked = telemetry.asked,
            busy = telemetry.busy,
            installed_total = telemetry.installed,
            handoff_enqueued = telemetry.handoff_enqueued,
            handoff_coalesced = telemetry.handoff_coalesced,
            handoff_inline_fallback = telemetry.handoff_inline_fallback,
            outer_lock_wait_us_max = telemetry.outer_lock_wait_us_max,
            outer_lock_hold_us_max = telemetry.outer_lock_hold_us_max,
            outer_lock_hold_us_total = telemetry.outer_lock_hold_us_total,
            "first_publication_handoff_finished"
        );
    }
}

/// RAII trigger returned by [`UnifiedStore::collection_outgrowing_its_delta`].
///
/// For first-publication triggers, ensures single-flight accounting cannot leak
/// on early returns or panics: dropping without [`Self::mark_started`] records
/// a `busy` backoff miss without consuming the 2-attempt / 30 s budget;
/// dropping after [`Self::mark_started`] clears `in_flight` and records whether
/// paged backing was installed; [`Self::into_handoff`] transfers ownership to
/// the off-lock background worker without releasing `in_flight`.
pub(crate) struct VolumeCheckpointTrigger<'a> {
    store: &'a UnifiedStore,
    pub collection: String,
    pub first_publication: bool,
    pub pending_rows: usize,
    pub headroom_critical: bool,
    /// The checkpoint copies this collection, or others, for too long to do it
    /// with the writers waiting.
    pub copies: bool,
    started: bool,
    handed_off: bool,
}

impl VolumeCheckpointTrigger<'_> {
    /// Only a copy of this collection saves its changes, and waiting for the
    /// background worker makes nothing worse.
    pub(crate) fn can_wait_for_worker(&self) -> bool {
        self.copies && self.pending_rows == 0
    }

    pub(crate) fn into_handoff(
        mut self,
        store: Arc<UnifiedStore>,
    ) -> Option<FirstPublicationHandoff> {
        if !self.first_publication || self.started || self.handed_off {
            return None;
        }
        self.handed_off = true;
        let collection = std::mem::take(&mut self.collection);
        Some(FirstPublicationHandoff {
            store,
            collection,
            started: false,
        })
    }

    pub(crate) fn try_into_volume_delta_handoff(
        mut self,
        store: Arc<UnifiedStore>,
    ) -> Result<VolumeDeltaHandoff, Self> {
        if self.first_publication || self.started || self.handed_off {
            return Err(self);
        }
        if !store.volume_deltas.try_claim(&self.collection) {
            return Err(self);
        }
        // Nobody else publishes the collection by volume from here on.
        if self.is_outdated() {
            store.volume_deltas.release(&self.collection, false);
            return Err(self);
        }
        if self.copies {
            store.volume_deltas.note_copied(&self.collection);
        }
        self.handed_off = true;
        let collection = std::mem::take(&mut self.collection);
        let checkpoints = store.volume_deltas.checkpoints();
        Ok(VolumeDeltaHandoff {
            store,
            collection,
            completed: false,
            checkpoints,
        })
    }

    /// Whether a checkpoint has published the rows this trigger counted.
    ///
    /// A statement counts them while a checkpoint runs, and can end the count
    /// after it. It then asked for a second checkpoint of next to no rows, and
    /// writers told to wait for the first one waited for both.
    ///
    /// Every row counted is at least one mutation, and only a publication makes
    /// the mutations fewer. Half leaves room for what was written since.
    pub(crate) fn is_outdated(&self) -> bool {
        !self.first_publication
            && self.store.mutations_since_checkpoint(&self.collection)
                < self.pending_rows as u64 / 2
    }

    pub(crate) fn mark_started(&mut self) {
        if !self.first_publication || self.started || self.handed_off {
            return;
        }
        self.started = true;
        let now = crate::utils::now_unix_millis();
        let attempt = self
            .store
            .first_publications
            .lock()
            .note_started(&self.collection, now);
        tracing::debug!(
            collection = %self.collection,
            attempt,
            "first_publication_started: acquired vault_publication_lock for initial paged backing"
        );
    }
}

impl Drop for VolumeCheckpointTrigger<'_> {
    fn drop(&mut self) {
        if !self.first_publication || self.handed_off {
            return;
        }
        if !self.started {
            let now = crate::utils::now_unix_millis();
            let (busy_misses, retry_in_ms) = self
                .store
                .first_publications
                .lock()
                .note_busy(&self.collection, now);
            tracing::debug!(
                collection = %self.collection,
                busy_misses,
                retry_in_ms,
                "first_publication_busy: vault_publication_lock held, backing off without 30s lockout"
            );
            return;
        }
        let installed = self
            .store
            .get_collection(&self.collection)
            .is_some_and(|manager| manager.backing_root_page().unwrap_or(0) != 0);
        let telemetry = self
            .store
            .first_publications
            .lock()
            .note_finished(&self.collection, installed);
        tracing::debug!(
            collection = %self.collection,
            installed,
            asked = telemetry.asked,
            busy = telemetry.busy,
            installed_total = telemetry.installed,
            handoff_enqueued = telemetry.handoff_enqueued,
            handoff_coalesced = telemetry.handoff_coalesced,
            handoff_inline_fallback = telemetry.handoff_inline_fallback,
            outer_lock_wait_us_max = telemetry.outer_lock_wait_us_max,
            outer_lock_hold_us_max = telemetry.outer_lock_hold_us_max,
            outer_lock_hold_us_total = telemetry.outer_lock_hold_us_total,
            "first_publication_finished"
        );
    }
}

pub(in crate::storage::unified) struct MaintenanceSpend {
    since: std::time::Instant,
    rows: usize,
    /// What the segments recorded for those rows: nothing for a row removed
    /// from the base, up to two mutations for one marked or in memory.
    mutations: u64,
    reported: bool,
    pending: Option<PendingRows>,
}

impl MaintenanceSpend {
    fn new() -> Self {
        Self {
            since: std::time::Instant::now(),
            rows: 0,
            mutations: 0,
            reported: false,
            pending: None,
        }
    }
}

#[cfg(test)]
thread_local! {
    /// How often this thread counted the rows of a delta one by one.
    static PENDING_ROW_COUNTS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
thread_local! {
    /// How often this thread counted the rows of a delta.
    static ROW_COUNTS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// The rows of a collection's next delta as counted last, and what the
/// segments had recorded by then. Counting reads every one of them, thousands
/// on a busy collection, and reclaim asks at each turn with the publication
/// fence held. What was recorded since bounds the rows that came since.
struct PendingRows {
    /// The checkpoint the count starts from.
    segments: Vec<(u64, u64)>,
    deferred: Arc<Vec<EntityId>>,
    mutations: u64,
    removed: usize,
    /// `None` when the next checkpoint cannot be a delta.
    rows: Option<usize>,
}

/// How many rows a log batch gives the next save to remember.
pub(super) fn rows_to_remember(actions: &[StoreWalAction]) -> usize {
    let rows = actions.iter().map(|action| match action {
        StoreWalAction::UpsertEntityRecord { .. } => 1,
        StoreWalAction::BulkUpsertEntityRecords { records, .. } => records.len(),
        _ => 0,
    });
    rows.sum()
}

impl UnifiedStore {
    pub(super) fn posting_limits(&self) -> PostingLimits {
        PostingLimits::for_memory(self.config.resident_memory_bytes_max)
    }

    fn index_trees(&self, collection: &str) -> usize {
        self.key_indices
            .read()
            .get(collection)
            .map_or(1, |keys| keys.secondary.len() + usize::from(keys.indexed))
    }

    /// How many changed rows of `collection` the next checkpoint can write
    /// without copying all of it.
    fn delta_rows_most(&self, collection: &str) -> usize {
        let trees = self.index_trees(collection);
        let entry_bytes = self.volume_deltas.entry_bytes(collection);
        self.posting_limits().rows(trees, entry_bytes).clamp(
            2 * super::impl_pages::CHECKPOINT_BATCH_ROWS,
            crate::storage::unified::segment::CHECKPOINT_MUTATIONS_MAX,
        )
    }

    /// How many changed rows of `collection` the next checkpoint is planned
    /// for, and when it has to begin for that. The other half of the rows it
    /// can write is for the statements that run when writers begin to wait.
    fn delta_room(&self, collection: &str) -> DeltaRoom {
        let rows = (self.delta_rows_most(collection) / 2).min(self.delta_rows_planned());
        DeltaRoom::of(rows)
    }

    /// Rows of `collection` that background maintenance (version reclaim,
    /// retention) may still remove or mark before the next checkpoint.
    ///
    /// A checkpoint writes a collection's changes as a delta only while they
    /// fit `delta_fits`; past that it copies the whole collection with every
    /// writer waiting. Version reclaim takes 512 rows a second: over an
    /// 800,000-row backlog it passed the bound in sixteen seconds, and each
    /// checkpoint then copied the collection again, two minutes at a time.
    /// Maintenance has no deadline, so on a large collection it takes a share
    /// of the next delta and leaves the rest for after the checkpoint.
    ///
    /// It is not held back where that buys nothing: on a small collection, and
    /// once statements alone have changed more rows than a delta takes.
    ///
    /// The share follows the statements. An `UPDATE` changes two rows, the old
    /// version and the new one, and leaves one to reclaim. With a fixed share
    /// the reclaim of a large collection fell behind steady updates for good:
    /// after 830,000 updates of 100,000 rows, 594,000 old versions were left
    /// (B-516). What maintenance changed counts towards the next checkpoint by
    /// volume (`collection_outgrowing_its_delta`), so a delta does not grow.
    pub(crate) fn maintenance_allowance(&self, collection: &str) -> usize {
        self.maintenance_allowance_up_to(collection, usize::MAX)
    }

    /// [`Self::maintenance_allowance`], or `wanted` where it is more. The less
    /// is wanted, the seldomer the rows of the next delta are counted.
    pub(crate) fn maintenance_allowance_up_to(&self, collection: &str, wanted: usize) -> usize {
        if self.pager.is_none() {
            return usize::MAX;
        }
        let collection = Self::canonical_collection(collection);
        let Some(manager) = self.get_collection(collection) else {
            return usize::MAX;
        };
        if manager.count() as u64 <= MAINTENANCE_PACED_FROM_ROWS {
            return usize::MAX;
        }
        // Writers wait once the rows changed behind a checkpoint in progress
        // come near what the next delta takes: that room is for statements.
        if self.volume_deltas.is_in_flight(collection) {
            return 0;
        }
        let mut all = self.maintenance_spent.lock();
        let period = all
            .entry(collection.to_string())
            .or_insert_with(MaintenanceSpend::new);
        // With no baseline, or one the journal no longer reaches, the next
        // checkpoint copies the collection whatever maintenance does now.
        // Maintenance stops at its share, so it is not what got it there.
        let Some(mut pending) =
            self.checkpoint_pending_rows_at_most(collection, &manager, &mut period.pending, false)
        else {
            return usize::MAX;
        };
        if period.since.elapsed() >= MAINTENANCE_PERIOD_MAX {
            // Its mutations stay: they are in the journal until a checkpoint.
            period.since = std::time::Instant::now();
            period.rows = 0;
            period.reported = false;
        }
        let spent = period.rows;
        // As many rows as statements changed: never fewer than the versions
        // they left. What maintenance changed itself does not count, or the
        // share would follow its own work. It stops where a checkpoint by
        // volume is due, well before writers wait for one.
        let by_statements = self
            .checkpoint_mutations(collection, &manager)
            .saturating_sub(period.mutations);
        let following = usize::try_from(by_statements)
            .unwrap_or(usize::MAX)
            .saturating_sub(spent);
        let room = self.delta_room(collection);
        let share = |pending: usize| {
            let delta = room
                .rows
                .saturating_sub(STATEMENT_ROWS_RESERVED)
                .saturating_sub(pending);
            MAINTENANCE_ROWS_PER_CHECKPOINT
                .saturating_sub(spent)
                .max(following.min(room.due.saturating_sub(pending)))
                .min(delta)
                .max(MAINTENANCE_ROWS_FLOOR.saturating_sub(spent))
        };
        if share(pending) < wanted.min(share(0)) {
            let Some(counted) = self.checkpoint_pending_rows_at_most(
                collection,
                &manager,
                &mut period.pending,
                true,
            ) else {
                return usize::MAX;
            };
            pending = counted;
        }
        let allowance = share(pending).min(wanted);
        if allowance == 0 && !period.reported {
            period.reported = true;
            tracing::info!(
                target: "reddb::maintenance",
                collection,
                rows = period.rows,
                "maintenance waits for the next checkpoint"
            );
        }
        allowance
    }

    /// A large collection whose changes since the last checkpoint are about to
    /// outgrow what a checkpoint writes as a delta.
    ///
    /// A checkpoint used to be due by time (the operator's schedule) and by
    /// memory pressure only. A load can exhaust the change journal before
    /// either, and the checkpoint that comes then copies the whole collection
    /// with every writer waiting: a 406,000-row table held its INSERT for 31
    /// seconds. A checkpoint is also due by volume, the way WAL size makes one
    /// due in PostgreSQL (`max_wal_size`): taken while the delta still fits,
    /// it costs the changed rows instead of the table. Smaller collections are
    /// left alone; copying one costs about what a full delta does.
    pub(crate) fn collection_outgrowing_its_delta(&self) -> Option<VolumeCheckpointTrigger<'_>> {
        self.outgrowing_collection(None)
    }

    /// The same for one collection, which has no room for the rows of a
    /// statement: a checkpoint is due however few rows changed.
    pub(crate) fn collection_without_room(
        &self,
        collection: &str,
    ) -> Option<VolumeCheckpointTrigger<'_>> {
        self.outgrowing_collection(Some(Self::canonical_collection(collection)))
    }

    fn outgrowing_collection(
        &self,
        without_room: Option<&str>,
    ) -> Option<VolumeCheckpointTrigger<'_>> {
        use std::sync::atomic::Ordering;
        self.pager.as_ref()?;
        let now = crate::utils::now_unix_millis();
        let last = self.delta_sampled_ms.load(Ordering::Relaxed);
        if without_room.is_none()
            && (now.saturating_sub(last) < DELTA_SAMPLE_MS
                || self
                    .delta_sampled_ms
                    .compare_exchange(last, now, Ordering::Relaxed, Ordering::Relaxed)
                    .is_err())
        {
            return None;
        }
        let large: Vec<(String, Arc<SegmentManager>)> = self
            .resident
            .collections
            .read()
            .iter()
            .filter(|(name, _)| without_room.is_none_or(|one| one == name.as_str()))
            .filter(|(_, manager)| manager.count() as u64 > MAINTENANCE_PACED_FROM_ROWS)
            .map(|(name, manager)| (name.clone(), Arc::clone(manager)))
            .collect();
        if large.is_empty() {
            return self.log_at_its_limit();
        }
        // With a 4 MiB budget and 198 bytes per distinct key, waiting for
        // 75% of the budget takes about 15,888 changes. Request background
        // preparation at 21/32 (~13,902 keys), before the 14,336-row limit.
        // Keep the existing 75% synchronous fallback for a missed handoff.
        let ref_bytes = self
            .checkpoint_durable_rows
            .read()
            .references
            .memory_bytes();
        let ref_limit = self.row_references_planned();
        let references_handoff_due = ref_bytes >= (ref_limit / 32) * 21;
        let references_critical = ref_bytes >= (ref_limit / 4) * 3;
        let wal_bytes = self.unsaved_wal_bytes();
        let wal_deferral_half = self.reader_deferral_wal_bytes_max() / 2;
        let segment_bytes = self.segment_memory_bytes();
        let heavy_sorted_cooldown = self.volume_deltas.heavy_sorted_cooldown_active();
        let recently_deferred: std::collections::HashSet<String> = self
            .checkpoint_versions
            .read()
            .iter()
            .filter(|(_, version)| {
                version
                    .publication_deferral
                    .as_ref()
                    .is_some_and(|deferral| {
                        deferral.last.elapsed() < VOLUME_CHECKPOINT_DEFERRAL_BACKOFF
                    })
            })
            .map(|(name, _)| name.clone())
            .collect();
        let outgrowing = large.into_iter().find_map(|(name, manager)| {
            // Writers of a table in slices are paced against the next delta.
            if recently_deferred.contains(name.as_str()) || self.volume_deltas.is_in_slices(&name) {
                return None;
            }
            // A table no checkpoint has published has no delta to
            // outgrow, and its first checkpoint writes all of it: 358,000
            // rows loaded in 19 seconds held every writer for 13.6.
            if self.config.resident_memory_bytes_max.is_some()
                && manager.backing_root_page().unwrap_or(0) == 0
            {
                return self
                    .first_publication_due(&name, now)
                    .then(|| VolumeCheckpointTrigger {
                        store: self,
                        collection: name,
                        first_publication: true,
                        pending_rows: 0,
                        headroom_critical: false,
                        copies: false,
                        started: false,
                        handed_off: false,
                    });
            }
            // Mutations first: cheap, and an upper bound on the rows. The
            // journal does not have the rows maintenance removed from the base.
            let maintained = self
                .maintenance_spent
                .lock()
                .get(&name)
                .map_or(0, |period| period.rows);
            let mutations = self
                .checkpoint_mutations(&name, &manager)
                .saturating_add(maintained as u64);
            let resident_limit = self.config.resident_memory_bytes_max;
            let server_off_lock_headroom =
                resident_limit.is_some_and(|limit| limit > 512 * 1024 * 1024);
            let count = manager.count() as u64;
            let room = self.delta_room(&name);
            let dirty_bytes_handoff_due = server_off_lock_headroom
                && mutations >= OFF_LOCK_DELTA_BYTES_MIN_ROWS as u64
                && self
                    .checkpoint_durable_rows
                    .read()
                    .dirty_bytes_by_collection
                    .get(&name)
                    .is_some_and(|&bytes| bytes >= OFF_LOCK_DELTA_TRIGGER_BYTES as u64);
            let ample_server_headroom = server_off_lock_headroom
                && !references_handoff_due
                && !dirty_bytes_handoff_due
                && mutations < room.pause_ends as u64
                && wal_bytes < wal_deferral_half
                && resident_limit.is_some_and(|limit| segment_bytes < limit / 4);
            if ample_server_headroom && without_room.is_none() {
                // Suppress redundant volume-only deltas right after a heavy
                // non-tail secondary index delta (`sorted_trees > 0` with
                // `postings_ms >= 200 ms`) while WAL, resident memory, dirty
                // payload bytes, and WAL references have ample headroom,
                // preventing repeated high-WAF CoW index leaf rewrites under
                // streaming writes (`B-78d`).
                if heavy_sorted_cooldown {
                    return None;
                }
                // On `> 512 MiB` servers with ample RAM/WAL headroom, avoid
                // firing redundant volume deltas immediately after first
                // publication while a table is still within `SHORT_COPY_ROWS`,
                // unless WAL references (`>= 65.625%`) or dirty payload bytes
                // (`>= 32 MiB`) require an early off-lock handoff before
                // `DELTA_HANDOFF_HEADROOM_LIMIT` (`B-114c`).
                if count <= SHORT_COPY_ROWS
                    && self.first_publications.lock().recently_first_published(
                        &name,
                        now,
                        VOLUME_CHECKPOINT_WARNING_MS,
                    )
                {
                    return None;
                }
            }
            let (due, trigger_reason) = if references_critical {
                (
                    super::impl_pages::CHECKPOINT_BATCH_ROWS,
                    VolumeTriggerReason::RefsCritical,
                )
            } else if references_handoff_due {
                (
                    super::impl_pages::CHECKPOINT_BATCH_ROWS,
                    VolumeTriggerReason::RefsHandoff,
                )
            } else if dirty_bytes_handoff_due {
                (
                    OFF_LOCK_DELTA_BYTES_MIN_ROWS,
                    VolumeTriggerReason::DirtyBytes,
                )
            } else if server_off_lock_headroom && !heavy_sorted_cooldown {
                (room.early, VolumeTriggerReason::RowsEarly)
            } else {
                (room.due, VolumeTriggerReason::RowsStandard)
            };
            let due = if without_room.is_some() {
                due.min(super::impl_pages::CHECKPOINT_BATCH_ROWS)
            } else {
                due
            };
            if mutations < due as u64 {
                return None;
            }
            let copy_due = resident_limit.is_some_and(|limit| {
                wal_bytes >= self.wal_bytes_before_copy_max()
                    || (segment_bytes >= limit / 4
                        && mutations.saturating_mul(COPY_WORTH_ONE_CHANGE_IN) >= count)
            });
            if !copy_due && self.changes_wait_for_a_copy() {
                return None;
            }
            // Metadata can double the revision count. Avoid reconstructing the
            // whole journal on every sample while its bound is below the next
            // decision point. An unknown bound still takes the exact path.
            let in_flight = self.volume_deltas.is_in_flight(&name);
            let threshold = if in_flight && !references_critical {
                room.writers_wait
            } else {
                due
            };
            if (in_flight && mutations < room.writers_wait as u64)
                || self
                    .checkpoint_row_bound(&name, &manager)
                    .is_some_and(|rows| rows < threshold)
            {
                if in_flight {
                    self.volume_deltas.note_coalesced();
                }
                return None;
            }
            // A checkpoint by volume can be taken at a later statement.
            // Taken while a scan holds the collection it cannot write a
            // delta and copies every row instead, with the writers
            // waiting on it and the scan waiting too: after a restart, a
            // COUNT of 379,000 rows and the first checkpoint did that to
            // each other for more than thirty seconds.
            //
            // Unknown rows: more changed than the journal holds. Only a copy of
            // the collection saves them, and nothing else would ask for it: the
            // WAL grew until memory ended it. The background worker copies it
            // beside the writers, so it is never critical. It cannot do that
            // in a store that keeps all rows in memory.
            let known_rows = self.pending_rows_once_due(&name, &manager, due, room.writers_wait);
            let copies = known_rows.is_none();
            let is_due = match known_rows {
                Some(rows) => rows >= due,
                None => copy_due,
            };
            if !is_due || !manager.backing_is_free() {
                return None;
            }
            let pending_rows = known_rows.unwrap_or(0);
            let critical = references_critical || pending_rows >= room.writers_wait;
            // A statement that takes the checkpoint itself holds every writer
            // to its end, and copies what cannot be a delta meanwhile.
            let copies = copies
                || (critical
                    && resident_limit.is_some()
                    && (self.volume_deltas.is_copied(&name) || self.copies_much_in_hold()));
            let headroom_critical = critical && !copies;
            if self.volume_deltas.is_in_flight(&name) && !headroom_critical {
                self.volume_deltas.note_coalesced();
                return None;
            }
            self.volume_deltas
                .record_trigger_reason(trigger_reason, headroom_critical);
            Some(VolumeCheckpointTrigger {
                store: self,
                collection: name,
                first_publication: false,
                pending_rows,
                headroom_critical,
                copies,
                started: false,
                handed_off: false,
            })
        });
        outgrowing.or_else(|| self.log_at_its_limit())
    }

    /// A checkpoint that is due only because the WAL is long.
    ///
    /// Collections up to `MAINTENANCE_PACED_FROM_ROWS` rows never outgrow
    /// their delta, so a store with small tables only took no checkpoint by
    /// volume: its WAL grew without end, and the next start replayed all of
    /// it. Copying every such table costs less than that.
    ///
    /// A checkpoint may leave the WAL uncut, for a reader for example. The
    /// next one is then due when the WAL has grown by the same amount again.
    fn log_at_its_limit(&self) -> Option<VolumeCheckpointTrigger<'_>> {
        use std::sync::atomic::Ordering;
        #[cfg(test)]
        if LOG_LIMIT_IGNORED.with(std::cell::Cell::get) {
            return None;
        }
        // A store that keeps all rows in memory takes no checkpoint by volume.
        self.config.resident_memory_bytes_max?;
        let wal_bytes = self.unsaved_wal_bytes();
        let asked_at = self.log_checkpoint_wal_bytes.load(Ordering::Relaxed);
        // Shorter than when the last checkpoint was asked for: it was cut.
        let uncut = if wal_bytes < asked_at { 0 } else { asked_at };
        if uncut != asked_at {
            self.log_checkpoint_wal_bytes.store(0, Ordering::Relaxed);
        }
        if wal_bytes < uncut.saturating_add(self.reader_deferral_wal_bytes_max() / 2)
            || self.volume_deltas.has_in_flight()
        {
            return None;
        }
        let collections: Vec<(String, Arc<SegmentManager>)> = self
            .resident
            .collections
            .read()
            .iter()
            .map(|(name, manager)| (name.clone(), Arc::clone(manager)))
            .collect();
        // Not while a large collection is read or waits for its first
        // publication, as above: the checkpoint would keep the WAL for it, or
        // copy it with the writers waiting.
        if collections.iter().any(|(_, manager)| {
            manager.count() as u64 > MAINTENANCE_PACED_FROM_ROWS
                && (manager.backing_root_page().unwrap_or(0) == 0 || !manager.backing_is_free())
        }) {
            return None;
        }
        // The checkpoint writes every collection. It is asked for in the name
        // of the busiest one.
        let (_, collection) = collections
            .into_iter()
            .map(|(name, manager)| (self.checkpoint_mutations(&name, &manager), name))
            .max()?;
        self.log_checkpoint_wal_bytes
            .store(wal_bytes, Ordering::Relaxed);
        self.volume_deltas
            .record_trigger_reason(VolumeTriggerReason::LogLimit, false);
        Some(VolumeCheckpointTrigger {
            store: self,
            collection,
            first_publication: false,
            pending_rows: 0,
            headroom_critical: false,
            copies: false,
            started: false,
            handed_off: false,
        })
    }

    /// Whether the changed collections are so short, all of them together,
    /// that one copy at the WAL's limit saves them for less than the deltas
    /// until then. Not beside a long one: it needs its deltas, and each of
    /// those checkpoints would copy the others.
    fn changes_wait_for_a_copy(&self) -> bool {
        #[cfg(test)]
        if self
            .volume_deltas
            .deltas_only
            .load(std::sync::atomic::Ordering::Acquire)
        {
            return false;
        }
        if self.config.resident_memory_bytes_max.is_none() {
            return false;
        }
        let (mut rows, mut changes) = (0u64, 0u64);
        let collections: Vec<(String, Arc<SegmentManager>)> = self
            .resident
            .collections
            .read()
            .iter()
            .map(|(name, manager)| (name.clone(), Arc::clone(manager)))
            .collect();
        for (name, manager) in &collections {
            let changed = self.checkpoint_mutations(name, manager);
            if changed > 0 {
                changes = changes.saturating_add(changed);
                rows = rows.saturating_add(manager.count() as u64);
            }
        }
        // As many as the WAL holds at its limit, if they stay as they are.
        let at_the_limit = u128::from(changes) * u128::from(self.wal_bytes_before_copy_max())
            / u128::from(self.wal_bytes().max(1));
        u128::from(rows) <= at_the_limit * u128::from(COPIED_ROWS_FOR_A_CHANGE_MAX)
    }

    /// Rows of the changed collections that a checkpoint copies because their
    /// journals do not reach the last one. Not those that `prepared` knows, and
    /// not the short ones.
    pub(super) fn rows_past_their_journal(&self, prepared: impl Fn(&str) -> bool) -> u64 {
        let collections: Vec<(String, Arc<SegmentManager>)> = self
            .resident
            .collections
            .read()
            .iter()
            .map(|(name, manager)| (name.clone(), Arc::clone(manager)))
            .collect();
        collections
            .iter()
            .filter(|(name, manager)| {
                manager.count() > super::impl_pages::CHECKPOINT_BATCH_ROWS
                    && !manager.checkpoint_revisions().is_empty()
                    && manager.backing_is_free()
                    && !prepared(name)
                    && self.checkpoint_row_bound(name, manager).is_none_or(|rows| {
                        rows > crate::storage::unified::segment::CHECKPOINT_MUTATIONS_MAX
                    })
            })
            .map(|(_, manager)| manager.count() as u64)
            .sum()
    }

    /// Whether a checkpoint taken now, without anything prepared, would copy
    /// more than `ROWS_COPIED_IN_HOLD_MAX` rows of all collections together.
    pub(crate) fn copies_much_in_hold(&self) -> bool {
        let mut changed: Vec<(u64, String, Arc<SegmentManager>)> = self
            .resident
            .collections
            .read()
            .iter()
            .filter(|(name, manager)| self.checkpoint_mutations(name, manager) > 0)
            .map(|(name, manager)| (manager.count() as u64, name.clone(), Arc::clone(manager)))
            .collect();
        if changed.iter().map(|(rows, ..)| rows).sum::<u64>() <= ROWS_COPIED_IN_HOLD_MAX {
            return false;
        }
        // The largest first: they decide it with the fewest look-ups.
        changed.sort_unstable_by_key(|(rows, ..)| std::cmp::Reverse(*rows));
        let mut copied = 0;
        changed.iter().any(|(rows, name, manager)| {
            let ids = {
                let versions = self.checkpoint_versions.read();
                let previous = versions
                    .get(name)
                    .map_or(&[][..], |version| version.segments.as_slice());
                manager.checkpoint_mutations_since(previous)
            };
            if ids.is_none_or(|ids| self.delta_not_ready(name, manager, &ids).is_some()) {
                copied += rows;
            }
            copied > ROWS_COPIED_IN_HOLD_MAX
        })
    }

    /// With little memory left, the collection to ask the background worker
    /// for, if a checkpoint taken by a statement would copy many rows with
    /// every writer waiting.
    pub(crate) fn collection_to_copy_for_memory(&self) -> Option<VolumeCheckpointTrigger<'_>> {
        self.pager.as_ref()?;
        self.config.resident_memory_bytes_max?;
        if !self.copies_much_in_hold() {
            return None;
        }
        let collections: Vec<(String, Arc<SegmentManager>)> = self
            .resident
            .collections
            .read()
            .iter()
            .map(|(name, manager)| (name.clone(), Arc::clone(manager)))
            .collect();
        let (collection, _) = collections
            .into_iter()
            .filter(|(name, manager)| self.checkpoint_mutations(name, manager) > 0)
            .max_by_key(|(_, manager)| manager.count())?;
        Some(VolumeCheckpointTrigger {
            store: self,
            collection,
            first_publication: false,
            pending_rows: 0,
            headroom_critical: false,
            copies: true,
            started: false,
            handed_off: false,
        })
    }

    /// Wait, before a checkpoint holds any writer, for the scans of the large
    /// collections it is about to write to end, for at most `patience`.
    ///
    /// A delta needs its collection's backing to itself, and waits for a scan
    /// of it: up to three seconds, and then it publishes every row again. It
    /// waited with every writer already held: on a store whose usage reports
    /// scan a 146,000-row ledger a quarter of the time, a checkpoint that met
    /// one held writers twice as long as the others. The same wait costs
    /// nobody anything here, and a scan that ends in time is not followed by
    /// a copy of its table. Returns the collection still being read, if any.
    ///
    /// A checkpoint that may defer a collection a reader holds passes a
    /// shorter patience (`DEFERRING_READER_PATIENCE`), until the WAL has
    /// stayed uncut for long enough (`deferral_due`).
    pub(crate) fn await_readers_of_changed_collections(
        &self,
        patience: std::time::Duration,
    ) -> Option<String> {
        if self.pager.is_none() || self.config.resident_memory_bytes_max.is_none() {
            return None;
        }
        let changed: Vec<(String, Arc<SegmentManager>)> = self
            .resident
            .collections
            .read()
            .iter()
            .filter(|(name, manager)| {
                manager.count() as u64 > MAINTENANCE_PACED_FROM_ROWS
                    && self.checkpoint_mutations(name, manager) > 0
            })
            .map(|(name, manager)| (name.clone(), Arc::clone(manager)))
            .collect();
        let started = std::time::Instant::now();
        loop {
            let Some((read, _)) = changed
                .iter()
                .find(|(_, manager)| !manager.backing_is_free())
            else {
                let waited_ms = started.elapsed().as_millis() as u64;
                if waited_ms >= CHECKPOINT_READER_WAIT_REPORTED_FROM_MS {
                    tracing::info!(
                        waited_ms,
                        "checkpoint waited for scans to end before holding writers"
                    );
                }
                return None;
            };
            if started.elapsed() >= patience {
                tracing::info!(
                    collection = %read,
                    waited_ms = started.elapsed().as_millis() as u64,
                    "checkpoint begins while a scan still holds a collection"
                );
                return Some(read.clone());
            }
            std::thread::sleep(std::time::Duration::from_millis(2));
        }
    }

    /// Whether a statement about to change `rows` rows of `collection` in
    /// chunks should let a checkpoint by volume come between them.
    ///
    /// A statement that changes more rows than a delta takes leaves the next
    /// checkpoint to copy the whole collection. Deltas taken between its
    /// chunks avoid that, at the price of the statement, and every other
    /// writer, waiting through each of them: an UPDATE of 24,000 rows of a
    /// 60,000-row table took 24 seconds that way instead of 10.6, and the copy
    /// it avoided takes three. So they are taken only where the copy is the
    /// worse deal: a collection too large to copy in a delta's time, or one so
    /// much larger than the statement that the deltas cost less than the copy.
    /// An UPDATE of 12,800 rows of a 160,000-row table takes 7.9 seconds with
    /// them instead of 4.2, and saves a checkpoint that held every writer for
    /// 5.6 while it copied the table.
    ///
    /// Never for a statement whose rows the next delta has room for, up to about
    /// 60,000 of a table with few indexes (`announced_rows_limit`). It holds
    /// the locks of its table here, so nobody else writes to it until the
    /// checkpoint ends: beside UPDATEs of 10,000 rows, others waited for a
    /// third of the time. The worker takes that delta after the statement.
    pub(crate) fn chunks_checkpoint_by_volume(&self, collection: &str, rows: usize) -> bool {
        if self.pager.is_none() || self.config.resident_memory_bytes_max.is_none() {
            return false;
        }
        let Some(manager) = self.get_collection(collection) else {
            return false;
        };
        // An UPDATE changes two rows of the journal for each of its own.
        if rows.saturating_mul(2) <= self.announced_rows_limit(collection) {
            return false;
        }
        let stored = manager.count() as u64;
        stored > SHORT_COPY_ROWS
            || (stored > MAINTENANCE_PACED_FROM_ROWS
                && (rows as u64).saturating_mul(COPIED_ROWS_PER_UPDATED_ROW) <= stored)
    }

    /// Whether to ask for the first publication of a large collection with
    /// no rows on disk. Twice at most for actual executed checkpoints, half a
    /// minute apart; a `vault_publication_lock.try_lock()` miss backs off with
    /// bounded exponential hysteresis (`50..=500 ms`) instead of burning an
    /// attempt and suppressing publication for 30 s.
    fn first_publication_due(&self, collection: &str, now: u64) -> bool {
        let Some((prior_attempts, prior_busy)) =
            self.first_publications.lock().try_claim(collection, now)
        else {
            return false;
        };
        tracing::debug!(
            collection,
            prior_attempts,
            prior_busy,
            "first_publication_due: claiming initial paged backing publication"
        );
        true
    }

    pub(super) fn claim_staging(&self, collection: &str) -> StagingClaim {
        self.first_publications
            .lock()
            .acquire_staging_claim(collection);
        StagingClaim {
            tracker: Arc::clone(&self.first_publications),
            collection: collection.to_owned(),
        }
    }

    pub(super) fn claim_staging_first_publication(
        &self,
        collection: &str,
        manager: &Arc<SegmentManager>,
    ) -> StagingFirstPublicationGuard {
        let claim = self.claim_staging(collection);
        let changes_max = self
            .config
            .resident_memory_bytes_max
            .and_then(|limit| usize::try_from(limit / MEMORY_FOR_A_CHANGE_OF_A_COPY).ok())
            .unwrap_or(0)
            .max(CHANGES_OF_A_COPY_MIN);
        let changes = Arc::new(manager.watch_changes(changes_max));
        let staging_id = self.volume_deltas.register_first_pub_staging(
            collection,
            Arc::clone(&changes),
            changes_max,
        );
        StagingFirstPublicationGuard {
            _claim: claim,
            coordinator: Arc::clone(&self.volume_deltas),
            staging_id,
            changes,
            changes_max,
        }
    }

    /// Whether another thread copies a collection, or publishes the copy.
    pub(crate) fn copy_in_progress(&self) -> bool {
        self.volume_deltas.copy_in_progress()
    }

    /// See [`VolumeDeltaCoordinator::copy_expected`].
    pub(crate) fn copy_expected(&self) -> bool {
        self.volume_deltas.copy_expected()
    }

    /// See [`VolumeDeltaCoordinator::wait_for_expected_copies`].
    pub(crate) fn wait_for_expected_copies(&self, max_wait: std::time::Duration) -> bool {
        self.volume_deltas.wait_for_expected_copies(max_wait)
    }

    /// See [`VolumeDeltaCoordinator::wait_for_copies`].
    pub(crate) fn wait_for_copies(&self, max_wait: std::time::Duration) -> bool {
        self.volume_deltas.wait_for_copies(max_wait)
    }

    pub(crate) fn first_publication_telemetry(&self) -> FirstPublicationTelemetry {
        self.first_publications.lock().telemetry
    }

    pub(crate) fn note_first_publication_handoff_enqueued(&self) {
        self.first_publications.lock().telemetry.handoff_enqueued += 1;
    }

    pub(crate) fn note_first_publication_inline_fallback(&self) {
        self.first_publications
            .lock()
            .telemetry
            .handoff_inline_fallback += 1;
    }

    pub(crate) fn volume_delta_telemetry(&self) -> VolumeDeltaTelemetry {
        self.volume_deltas.telemetry()
    }

    /// How often a checkpoint copied a large collection, by reason.
    pub(crate) fn checkpoint_whole_copies(&self) -> std::collections::BTreeMap<&'static str, u64> {
        self.volume_deltas.state.lock().whole_copies.clone()
    }

    pub(crate) fn note_volume_delta_inline_fallback(&self) {
        self.volume_deltas.note_inline_fallback();
    }

    #[cfg(test)]
    pub(crate) fn wait_for_in_flight_volume_delta(
        &self,
        collection: &str,
        max_wait: std::time::Duration,
    ) {
        self.volume_deltas
            .wait_while_in_flight(collection, max_wait);
    }

    /// Wait until the checkpoint of a collection ends or its delta goes into
    /// the base in slices: from then on the next statement counts the rows
    /// behind them.
    pub(crate) fn wait_for_volume_delta_or_slices(
        &self,
        collection: &str,
        max_wait: std::time::Duration,
    ) {
        self.volume_deltas.wait_for_slices(collection, max_wait);
    }

    pub(crate) fn is_volume_delta_in_flight(&self, collection: &str) -> bool {
        self.volume_deltas.is_in_flight(collection)
    }

    /// The lease for a checkpoint that maintenance of `collection` waits for;
    /// `None` while it would copy the collection or repeat costly work.
    pub(crate) fn claim_delta_for_maintenance(
        self: &Arc<Self>,
        collection: &str,
    ) -> Option<VolumeDeltaHandoff> {
        let manager = self.get_collection(collection)?;
        let deferred = self
            .checkpoint_versions
            .read()
            .get(collection)
            .and_then(|version| version.publication_deferral.as_ref())
            .is_some_and(|deferral| deferral.last.elapsed() < VOLUME_CHECKPOINT_DEFERRAL_BACKOFF);
        if deferred
            || !manager.backing_is_free()
            || self.volume_deltas.heavy_sorted_cooldown_active()
            || !self.volume_deltas.try_claim(collection)
        {
            return None;
        }
        Some(VolumeDeltaHandoff {
            store: Arc::clone(self),
            collection: collection.to_owned(),
            completed: false,
            checkpoints: self.volume_deltas.checkpoints(),
        })
    }

    /// No table waits for a copy: small ones are saved as large ones are.
    #[cfg(test)]
    pub(crate) fn save_by_deltas_only_for_test(&self) {
        self.volume_deltas
            .deltas_only
            .store(true, std::sync::atomic::Ordering::Release);
    }

    #[cfg(test)]
    pub(crate) fn claim_volume_delta_handoff_for_test(
        self: &Arc<Self>,
        collection: &str,
    ) -> Option<VolumeDeltaHandoff> {
        if !self.volume_deltas.try_claim(collection) {
            return None;
        }
        Some(VolumeDeltaHandoff {
            store: Arc::clone(self),
            collection: collection.to_owned(),
            completed: false,
            checkpoints: self.volume_deltas.checkpoints(),
        })
    }

    #[cfg(test)]
    pub(crate) fn record_sparse_delta_phases_for_test(
        &self,
        validate_ms: u64,
        data_ms: u64,
        postings_ms: u64,
        bulk_trees: u64,
        sorted_trees: u64,
    ) {
        self.volume_deltas.record_sparse_delta_phases(
            validate_ms,
            data_ms,
            postings_ms,
            bulk_trees,
            sorted_trees,
        );
    }

    #[cfg(test)]
    pub(crate) fn reset_delta_sample_clock_for_test(&self) {
        self.delta_sampled_ms
            .store(0, std::sync::atomic::Ordering::Relaxed);
    }

    #[cfg(test)]
    pub(crate) fn record_recent_first_publication_for_test(&self, collection: &str) {
        let now = crate::utils::now_unix_millis();
        self.first_publications.lock().note_started(collection, now);
    }

    #[cfg(test)]
    pub(crate) fn expire_heavy_sorted_cooldown_for_test(&self) {
        self.volume_deltas.state.lock().last_heavy_sorted_delta_at =
            std::time::Instant::now().checked_sub(VOLUME_DELTA_HEAVY_SORTED_COOLDOWN);
    }

    #[cfg(test)]
    pub(crate) fn heavy_sorted_cooldown_active_for_test(&self) -> bool {
        self.volume_deltas.heavy_sorted_cooldown_active()
    }

    pub(crate) fn note_volume_delta_pace_skipped_unrelated(&self) {
        self.volume_deltas.note_pace_skipped_unrelated();
    }

    /// Announces the rows an `INSERT` is about to add to `collection`, as soon
    /// as the next checkpoint can still write all of them without copying the
    /// collection. Waits for a checkpoint that is on its way and for the rows
    /// other statements have announced, together for at most `max_wait`.
    /// Returns false if there is no room and nothing to wait for.
    ///
    /// A statement looks at the changed rows before it writes, so without this
    /// the rows of all statements that had looked already came on top. With
    /// enough of them that went past what a checkpoint can write, and each
    /// time one copied the whole table with its writers waiting.
    ///
    /// Checkpoints begin long before that, at half of it or less: see
    /// `delta_room`. So this only stops a statement when those that run have
    /// as many rows as a whole checkpoint is planned for.
    ///
    /// Call it with no lock held, and not in a transaction. The rows of the
    /// statement itself are never what it waits for.
    pub(crate) fn admit_rows(
        &self,
        collection: &str,
        rows: usize,
        max_wait: std::time::Duration,
    ) -> bool {
        if rows <= ROWS_NOT_ANNOUNCED || ANNOUNCED_ROWS.with(|slot| slot.borrow().is_some()) {
            return true;
        }
        let collection = Self::canonical_collection(collection);
        let Some(manager) = self.get_collection(collection) else {
            return true;
        };
        if manager.count() as u64 <= MAINTENANCE_PACED_FROM_ROWS || self.changes_wait_for_a_copy() {
            return true;
        }
        let started = std::time::Instant::now();
        loop {
            // Before the changed rows are counted: a row leaves the announced
            // ones after it is in the journal, so none is missed.
            let ended = self.volume_deltas.announced_rows_ended();
            let limit = self.announced_rows_limit(collection);
            // A copy collects the changes itself and needs no room for them.
            let room = self
                .rows_of_next_delta(collection, &manager)
                .filter(|_| !self.volume_deltas.is_copied(collection))
                .map(|changed| limit.saturating_sub(changed));
            // One that needs more than that would find no room in any journal.
            let rows = rows.min(limit / 2);
            let refused = match self.volume_deltas.announce_rows(
                collection,
                rows,
                room.unwrap_or(usize::MAX),
                ended,
            ) {
                Ok(announced) => {
                    ANNOUNCED_ROWS.with(|slot| *slot.borrow_mut() = Some(announced));
                    #[cfg(test)]
                    if let Some(room) = room {
                        self.note_room_event(collection, &format!("has room {room} for {rows}"));
                    }
                    return true;
                }
                Err(refused) => refused,
            };
            let left = max_wait.saturating_sub(started.elapsed());
            if left.is_zero() {
                return false;
            }
            match refused {
                NoRoom::CountAgain => {}
                NoRoom::ForAnnounced => {
                    self.volume_deltas
                        .wait_for_announced_rows(collection, ended, left);
                }
                NoRoom::ForChanges if self.volume_deltas.is_being_written(collection) => {
                    self.volume_deltas.wait_for_pass(collection, left);
                }
                NoRoom::ForChanges => return false,
            }
        }
    }

    /// For a statement that goes on although [`Self::admit_rows`] found no
    /// room: the next one still has to see its rows.
    pub(crate) fn announce_rows_without_room(&self, collection: &str, rows: usize) {
        if ANNOUNCED_ROWS.with(|slot| slot.borrow().is_some()) {
            return;
        }
        let collection = Self::canonical_collection(collection);
        let rows = rows.min(self.announced_rows_limit(collection) / 2);
        let ended = self.volume_deltas.announced_rows_ended();
        if let Ok(announced) = self
            .volume_deltas
            .announce_rows(collection, rows, usize::MAX, ended)
        {
            ANNOUNCED_ROWS.with(|slot| *slot.borrow_mut() = Some(announced));
        }
    }

    /// Changed and announced rows a collection may have together.
    pub(crate) fn announced_rows_limit(&self, collection: &str) -> usize {
        let most = self.delta_rows_most(collection);
        most.saturating_sub(STATEMENT_ROWS_RESERVED).max(most / 2)
    }

    /// Whether a checkpoint of the collection is on its way, or one has been
    /// published since `saved`.
    pub(crate) fn checkpoint_makes_room(&self, collection: &str, saved: &SavedPoint) -> bool {
        let collection = Self::canonical_collection(collection);
        self.volume_deltas.is_being_written(collection) || self.saved_point(collection) != *saved
    }

    /// Notes `what` a statement did, with the changes and the announced rows
    /// of the collection at that moment.
    #[cfg(test)]
    pub(crate) fn note_room_event(&self, collection: &str, what: &str) {
        let collection = Self::canonical_collection(collection);
        let manager = self.get_collection(collection).expect("collection");
        let event = format!(
            "{:?} {what}: {} mutations, bound {:?}, {} announced, checkpoint in flight {}, base free {}, saved {:?}, now {:?}",
            std::thread::current().id(),
            self.checkpoint_mutations(collection, &manager),
            self.checkpoint_row_bound(collection, &manager),
            self.announced_rows_for_test(collection),
            self.volume_deltas.is_in_flight(collection),
            manager.backing_is_free(),
            self.saved_point(collection)
                .0
                .map(|(segments, rows)| (segments, rows.map(|rows| Arc::as_ptr(&rows)))),
            manager.checkpoint_revisions(),
        );
        self.volume_deltas.room_events.lock().push(event);
    }

    #[cfg(test)]
    pub(crate) fn room_events_for_test(&self) -> Vec<String> {
        self.volume_deltas.room_events.lock().clone()
    }

    /// The point the changes of a collection are counted from.
    pub(crate) fn saved_point(&self, collection: &str) -> SavedPoint {
        let versions = self.checkpoint_versions.read();
        SavedPoint(
            versions
                .get(Self::canonical_collection(collection))
                .map(|saved| (saved.segments.clone(), saved.deferred_rows.clone())),
        )
    }

    /// Changed rows the next checkpoint of a collection has to write, or more
    /// than those. `None` if it copies the collection in any case.
    pub(super) fn rows_of_next_delta(
        &self,
        collection: &str,
        manager: &Arc<SegmentManager>,
    ) -> Option<usize> {
        if manager.backing_root_page().unwrap_or(0) == 0 {
            return None;
        }
        // The slices take the rows of their list. Those behind it are the next
        // delta. A statement may ask for half of the limit.
        let exact_from = self.announced_rows_limit(collection) / 2;
        if let Some((_, rows)) = self
            .volume_deltas
            .rows_behind_slices(collection, manager, exact_from)
        {
            return Some(rows);
        }
        if let Some(rows) = self.checkpoint_row_bound(collection, manager) {
            return Some(rows);
        }
        // A checkpoint holds the base at the moment, or the journal is past
        // its end. More changes than the journal takes say nothing about the
        // rows, and the journal still may.
        usize::try_from(self.checkpoint_mutations(collection, manager))
            .ok()
            .filter(|&rows| rows <= crate::storage::unified::segment::CHECKPOINT_MUTATIONS_MAX)
            .or_else(|| {
                self.checkpoint_row_bound_with(collection, manager, |segments| {
                    manager.checkpoint_row_bound_beside_base(segments)
                })
            })
    }

    /// Rows of this thread's statement are in the journal now, where the next
    /// one counts them.
    pub(super) fn announced_rows_arrived(&self, collection: &str, rows: usize) {
        ANNOUNCED_ROWS.with(|slot| {
            if let Some(announced) = slot.borrow_mut().as_mut().filter(|announced| {
                announced.rows > 0
                    && announced.collection == collection
                    && Arc::ptr_eq(&announced.coordinator, &self.volume_deltas)
            }) {
                let arrived = rows.min(announced.rows);
                announced.rows -= arrived;
                self.volume_deltas
                    .take_back_announced_rows(collection, arrived);
            }
        });
    }

    /// [`delta_rows_planned`] with the memory of this store.
    fn delta_rows_planned(&self) -> usize {
        #[cfg(test)]
        {
            let planned = &self.volume_deltas.planned_rows;
            let rows = planned.load(std::sync::atomic::Ordering::Relaxed);
            if rows > 0 {
                return rows;
            }
        }
        delta_rows_planned(self.config.memory_budget_bytes)
    }

    /// Checkpoints by volume are planned for as many rows as on a store with
    /// little memory, whatever this one has.
    #[cfg(test)]
    pub(crate) fn plan_near_checkpoints_for_test(&self) {
        self.volume_deltas.planned_rows.store(
            crate::storage::unified::segment::CHECKPOINT_ROWS_PLANNED,
            std::sync::atomic::Ordering::Relaxed,
        );
    }

    /// The next checkpoint of `collection` can write about this many rows, as
    /// if the entries of its indexes were long.
    #[cfg(test)]
    pub(crate) fn limit_delta_rows_for_test(&self, collection: &str, rows: usize) {
        let trees = self.index_trees(collection).max(1);
        let entry_bytes = self.posting_limits().bytes / trees / rows;
        self.volume_deltas
            .note_entry_bytes(collection, Some(entry_bytes));
        let most = self.delta_rows_most(collection);
        assert!(most.abs_diff(rows) < rows / 100, "{most} rows");
    }

    #[cfg(test)]
    pub(crate) fn announced_rows_for_test(&self, collection: &str) -> usize {
        let state = self.volume_deltas.state.lock();
        state.announced_rows.get(collection).copied().unwrap_or(0)
    }

    /// Whether the next checkpoint can write the changes of a collection
    /// without copying it.
    #[cfg(test)]
    pub(crate) fn next_checkpoint_is_a_delta_for_test(&self, collection: &str) -> bool {
        let manager = self.get_collection(collection).expect("collection");
        loop {
            let before = self.saved_point(collection);
            if self.checkpoint_pending_rows(collection, &manager).is_some() {
                return true;
            }
            // A checkpoint that ended in between has made room.
            if self.saved_point(collection) == before {
                return false;
            }
        }
    }

    /// Pace only writers targeting a collection whose delta is in flight.
    /// Also those writing to one that is copied and that would outrun the copy.
    pub(crate) fn pace_in_flight_volume_deltas(
        &self,
        touches: impl Fn(&str) -> bool,
        rows: usize,
        max_wait: std::time::Duration,
    ) {
        if self.volume_deltas.has_in_flight() || self.volume_deltas.has_slices() {
            for name in self.volume_deltas.paced_collections() {
                if !touches(&name) {
                    self.volume_deltas.note_pace_skipped_unrelated();
                    continue;
                }
                // A copy has no room that could run out: it collects the
                // changes itself, below.
                if self.volume_deltas.is_copied(&name) {
                    continue;
                }
                let Some(manager) = self.get_collection(&name) else {
                    continue;
                };
                self.wait_for_delta_room(&name, &manager, None, max_wait);
            }
        }
        if self.volume_deltas.has_in_flight_staging() {
            self.volume_deltas
                .wait_for_slow_copies(&touches, rows, max_wait);
        }
    }

    /// Wait until an `UPDATE` of `rows` rows leaves a quarter of the room beside
    /// a checkpoint to others. A few such statements used all of it, and then
    /// every `UPDATE` of one row waited for the checkpoint as well.
    pub(crate) fn wait_for_room_of_large(
        &self,
        collection: &str,
        rows: usize,
        max_wait: std::time::Duration,
    ) {
        if !self.volume_deltas.has_in_flight() && !self.volume_deltas.has_slices() {
            return;
        }
        let paced = self.volume_deltas.paced_collections();
        if !paced.iter().any(|name| name == collection) {
            return;
        }
        if let Some(manager) = self.get_collection(collection) {
            self.wait_for_delta_room(collection, &manager, Some(rows), max_wait);
        }
    }

    /// Wait while the changes of a collection that a checkpoint is writing
    /// have no room left; for a statement of `large` rows, no room for them in
    /// the first three quarters of it.
    fn wait_for_delta_room(
        &self,
        name: &str,
        manager: &Arc<SegmentManager>,
        large: Option<usize>,
        max_wait: std::time::Duration,
    ) {
        let deadline = std::time::Instant::now() + max_wait;
        let mut looked = false;
        loop {
            let left = deadline.saturating_duration_since(std::time::Instant::now());
            // Look once also without any time to wait.
            if looked && left.is_zero() {
                return;
            }
            looked = true;
            let writers_wait = self.delta_room(name).writers_wait;
            // Each updated row is two changed ones, the old version and the
            // new one. A statement that is larger than its share still gets
            // its turn after a list.
            let (writers_wait, eighths) = match large {
                Some(rows) => {
                    let most = writers_wait / 4 * 3;
                    (most - rows.saturating_mul(2).min(most / 2), 5)
                }
                None => (writers_wait, 6),
            };
            let references = || {
                self.checkpoint_durable_rows
                    .read()
                    .references
                    .memory_bytes()
            };
            if let Some((list, rows)) =
                self.volume_deltas
                    .rows_behind_slices(name, manager, writers_wait)
            {
                // The log references of both deltas are kept until the
                // checkpoint ends. Past their limit all of them are dropped.
                if rows < writers_wait && references() < (self.row_references_limit() / 8) * eighths
                {
                    return;
                }
                self.volume_deltas.wait_for_list(name, list, left);
                continue;
            }
            let full = self.checkpoint_mutations(name, manager) >= writers_wait as u64
                && (references() >= (self.row_references_planned() / 8) * eighths
                    || self
                        .checkpoint_row_bound_with(name, manager, |segments| {
                            manager.checkpoint_row_bound_beside_base(segments)
                        })
                        .is_none_or(|rows| rows >= writers_wait));
            if full {
                self.volume_deltas.wait_for_slices(name, left);
                // The slices take these rows: there is room behind them.
                if self.volume_deltas.is_in_slices(name) {
                    continue;
                }
            }
            return;
        }
    }

    /// Rows changed behind the slices of `name`, as a share of their room.
    pub(super) fn room_used_behind_slices(&self, name: &str, manager: &SegmentManager) -> f64 {
        let writers_wait = self.delta_room(name).writers_wait.max(1);
        self.volume_deltas
            .rows_behind_slices(name, manager, writers_wait)
            .map_or(0.0, |(_, rows)| {
                (rows as f64 / writers_wait as f64).min(1.0)
            })
    }

    pub(crate) fn record_publication_lock_timings(&self, wait_us: u64, hold_us: u64) {
        self.first_publications
            .lock()
            .record_lock_timings(wait_us, hold_us);
    }

    /// An insert and its metadata advance two revisions but need one journal
    /// slot. Release the version lock before sampling the backing and segments.
    fn checkpoint_row_bound(&self, name: &str, manager: &Arc<SegmentManager>) -> Option<usize> {
        self.checkpoint_row_bound_with(name, manager, |segments| {
            manager.checkpoint_row_bound(segments)
        })
    }

    fn checkpoint_row_bound_with(
        &self,
        name: &str,
        manager: &Arc<SegmentManager>,
        bound: impl Fn(&[(u64, u64)]) -> Option<usize>,
    ) -> Option<usize> {
        let (segments, deferred) = {
            let versions = self.checkpoint_versions.read();
            let previous = versions.get(name)?;
            if !previous.manager.ptr_eq(&Arc::downgrade(manager)) {
                return None;
            }
            (
                previous.segments.clone(),
                previous.deferred_rows.as_ref()?.len(),
            )
        };
        Some(bound(&segments)?.saturating_add(deferred))
    }

    /// Mutations a collection's segments recorded since its last checkpoint.
    pub(super) fn checkpoint_mutations(
        &self,
        collection: &str,
        manager: &Arc<SegmentManager>,
    ) -> u64 {
        let before: HashMap<u64, u64> = {
            let versions = self.checkpoint_versions.read();
            let Some(previous) = versions.get(collection) else {
                return 0;
            };
            previous.segments.iter().copied().collect()
        };
        manager
            .checkpoint_revisions()
            .into_iter()
            .map(|(segment, revision)| {
                revision.saturating_sub(before.get(&segment).copied().unwrap_or(0))
            })
            .sum()
    }

    /// [`Self::checkpoint_mutations`] of a collection by name.
    pub(crate) fn mutations_since_checkpoint(&self, collection: &str) -> u64 {
        let collection = Self::canonical_collection(collection);
        self.get_collection(collection)
            .map_or(0, |manager| self.checkpoint_mutations(collection, &manager))
    }

    /// Note a checkpoint taken for volume. Returns the seconds since the
    /// previous one when they are close together and no warning went out in
    /// the last minute.
    pub(crate) fn note_volume_checkpoint(&self) -> Option<u64> {
        use std::sync::atomic::Ordering;
        let now = crate::utils::now_unix_millis();
        let previous = self.volume_checkpoint_ms.swap(now, Ordering::Relaxed);
        let apart = now.saturating_sub(previous);
        if previous == 0 || apart >= VOLUME_CHECKPOINT_WARNING_MS {
            return None;
        }
        let warned = self.volume_warned_ms.load(Ordering::Relaxed);
        if now.saturating_sub(warned) < VOLUME_WARNING_EVERY_MS {
            return None;
        }
        self.volume_warned_ms.store(now, Ordering::Relaxed);
        Some(apart / 1_000)
    }

    /// Record `rows` changed by maintenance against the collection's period.
    /// `before` is `mutations_since_checkpoint` from before it changed them.
    pub(crate) fn charge_maintenance(&self, collection: &str, rows: usize, before: u64) {
        if rows == 0 || self.pager.is_none() {
            return;
        }
        let collection = Self::canonical_collection(collection);
        let mutations = self
            .mutations_since_checkpoint(collection)
            .saturating_sub(before);
        let mut all = self.maintenance_spent.lock();
        let period = all
            .entry(collection.to_string())
            .or_insert_with(MaintenanceSpend::new);
        period.rows = period.rows.saturating_add(rows);
        period.mutations = period.mutations.saturating_add(mutations);
    }

    /// At least [`Self::checkpoint_pending_rows`], from the count in `last`
    /// and what was recorded since. Counts again when that count started from
    /// another checkpoint, and with `exact` when anything was recorded since.
    fn checkpoint_pending_rows_at_most(
        &self,
        collection: &str,
        manager: &Arc<SegmentManager>,
        last: &mut Option<PendingRows>,
        exact: bool,
    ) -> Option<usize> {
        // Before the rows are read: one that changes meanwhile counts twice.
        let mutations = self.checkpoint_mutations(collection, manager);
        let removed = manager.backing_removed_count();
        let (segments, deferred) = {
            let versions = self.checkpoint_versions.read();
            let previous = versions.get(collection)?;
            let deferred = previous.deferred_rows.as_ref()?;
            if !previous.manager.ptr_eq(&Arc::downgrade(manager)) {
                return None;
            }
            if let Some(last) = last.as_ref().filter(|last| {
                last.segments == previous.segments && Arc::ptr_eq(&last.deferred, deferred)
            }) {
                // The journal does not reach further back again.
                let rows = last.rows?;
                let since = usize::try_from(mutations.saturating_sub(last.mutations))
                    .unwrap_or(usize::MAX)
                    .saturating_add(removed.saturating_sub(last.removed));
                if since == 0 || !exact {
                    return Some(rows.saturating_add(since));
                }
            }
            (previous.segments.clone(), Arc::clone(deferred))
        };
        let rows = self.checkpoint_pending_rows(collection, manager);
        *last = Some(PendingRows {
            segments,
            deferred,
            mutations,
            removed,
            rows,
        });
        rows
    }

    /// The rows of the next delta, or zero while they are not `due`. The
    /// number is exact as far as `due` and `critical` need it, and never below
    /// the rows. `None` when the journal does not reach the last checkpoint.
    ///
    /// Counting copies the journal, and writers did it every few milliseconds
    /// for as long as the mutations had reached `due` and no checkpoint had
    /// begun: the longer the journal, the more each statement cost. Until that
    /// checkpoint the rows only grow, by one a mutation at most. So the last
    /// count and the mutations since tell when another one can matter.
    fn pending_rows_once_due(
        &self,
        collection: &str,
        manager: &Arc<SegmentManager>,
        due: usize,
        critical: usize,
    ) -> Option<usize> {
        let mut all = self.maintenance_spent.lock();
        let last = &mut all
            .entry(collection.to_string())
            .or_insert_with(MaintenanceSpend::new)
            .pending;
        let at_most = self.checkpoint_pending_rows_at_most(collection, manager, last, false)?;
        if at_most < due {
            return Some(0);
        }
        let counted = last.as_ref()?.rows?;
        let settled = counted >= critical || (counted >= due && at_most < critical);
        // Past its limit the journal may no longer reach the last checkpoint.
        if settled && at_most <= crate::storage::unified::segment::CHECKPOINT_MUTATIONS_MAX {
            return Some(at_most);
        }
        self.checkpoint_pending_rows_at_most(collection, manager, last, true)
            .map(|rows| if rows >= due { rows } else { 0 })
    }

    /// Distinct rows the next checkpoint's delta already has to write for
    /// `collection`; `None` when it cannot be a delta.
    fn checkpoint_pending_rows(
        &self,
        collection: &str,
        manager: &Arc<SegmentManager>,
    ) -> Option<usize> {
        #[cfg(test)]
        ROW_COUNTS.with(|counts| counts.set(counts.get() + 1));
        let (segments, deferred) = {
            let versions = self.checkpoint_versions.read();
            let previous = versions.get(collection)?;
            if !previous.manager.ptr_eq(&Arc::downgrade(manager)) {
                return None;
            }
            (
                previous.segments.clone(),
                Arc::clone(previous.deferred_rows.as_ref()?),
            )
        };
        #[cfg(test)]
        PENDING_ROW_COUNTS.with(|counts| counts.set(counts.get() + 1));
        let mut rows: std::collections::HashSet<EntityId> = manager
            .checkpoint_mutations_since(&segments)?
            .into_iter()
            .collect();
        rows.extend(deferred.iter().copied());
        rows.extend(manager.backing_removed_rows());
        Some(rows.len())
    }
}

impl super::commit::DeferredStoreWalActions {
    /// Append every distinct user/system collection name touched by these
    /// deferred WAL actions so post-commit pacing scopes strictly to the
    /// collections modified by the committing transaction (`B-114c`).
    pub(crate) fn touched_collections(&self, out: &mut Vec<String>) {
        let mut push_unique = |name: &str| {
            if !out.iter().any(|existing| existing == name) {
                out.push(name.to_owned());
            }
        };
        for action in &self.actions {
            match action {
                StoreWalAction::CreateCollection { name }
                | StoreWalAction::DropCollection { name }
                | StoreWalAction::UpsertEntityRecord {
                    collection: name, ..
                }
                | StoreWalAction::DeleteEntityRecord {
                    collection: name, ..
                }
                | StoreWalAction::BulkUpsertEntityRecords {
                    collection: name, ..
                }
                | StoreWalAction::RefreshCollection {
                    collection: name, ..
                }
                | StoreWalAction::BulkStampXmax {
                    collection: name, ..
                }
                | StoreWalAction::BulkDeleteEntityRecords {
                    collection: name, ..
                } => push_unique(name),
                StoreWalAction::SetAuxMetadata { .. } => {}
            }
        }
    }
}

#[derive(Default)]
pub(super) struct DurableRows {
    rows: HashMap<(String, EntityId), Vec<u8>>,
    bytes: usize,
    collection_rows: HashMap<String, usize>,
    dirty_bytes_by_collection: HashMap<String, u64>,
    references: super::checkpoint_wal::WalRowReferences,
}

impl DurableRows {
    pub(super) fn record_dirty_bytes(&mut self, collection: &str, bytes: u64) {
        if bytes == 0 {
            return;
        }
        let entry = self
            .dirty_bytes_by_collection
            .entry(collection.to_owned())
            .or_insert(0);
        *entry = entry.saturating_add(bytes);
    }

    pub(super) fn has_cached_rows(&self) -> bool {
        !self.rows.is_empty()
    }

    pub(super) fn get_cached_row(&self, collection: &str, id: EntityId) -> Option<&Vec<u8>> {
        self.rows.get(&(collection.to_owned(), id))
    }

    pub(super) fn get_reference(
        &self,
        collection: &str,
        id: EntityId,
    ) -> Option<super::checkpoint_wal::WalRowReference> {
        self.references.get(collection, id)
    }

    pub(super) fn memory_bytes(&self) -> usize {
        self.bytes + self.references.memory_bytes()
    }

    fn bytes_after_insert(&self, key: &(String, EntityId), capacity: usize) -> usize {
        let previous = self.rows.get(key);
        self.bytes
            .saturating_sub(previous.map_or(0, Vec::capacity))
            .saturating_add(capacity)
            .saturating_add(if previous.is_none() {
                key.0.len() + 128
            } else {
                0
            })
            .saturating_add(if self.collection_rows.contains_key(&key.0) {
                0
            } else {
                key.0.len() + 128
            })
    }

    fn forget_collection(&mut self, collection: &str) {
        if self.collection_rows.remove(collection).is_none() {
            return;
        }
        let mut reclaimed = collection.len() + 128;
        self.rows.retain(|(name, _), record| {
            if name != collection {
                return true;
            }
            reclaimed += record.capacity() + name.len() + 128;
            false
        });
        self.rows.shrink_to_fit();
        self.collection_rows.shrink_to_fit();
        self.bytes = self.bytes.saturating_sub(reclaimed);
    }

    fn remember(&mut self, collection: &str, record: Vec<u8>, limit: usize) {
        let frame = match reddb_file::decode_native_entity_record_frame(&record) {
            Ok(frame) => frame,
            Err(_) => return,
        };
        let entity = frame.map_or(record.as_slice(), |frame| frame.entity);
        let Ok(Some(id)) = super::checkpoint_wal::table_row_id(entity) else {
            return;
        };
        let key = (collection.to_owned(), id);
        let standalone_bytes = record
            .capacity()
            .saturating_add(2 * (collection.len() + 128));
        if standalone_bytes > limit {
            return;
        }
        if !self.rows.contains_key(&key)
            && self.collection_rows.get(collection).copied().unwrap_or(0) == 1024
        {
            self.forget_collection(collection);
        }
        let mut bytes = self.bytes_after_insert(&key, record.capacity());
        if bytes > limit {
            // Pressure in one collection must not evict another collection's
            // exact WAL proof while the shared byte budget can retain it.
            self.forget_collection(collection);
            bytes = self.bytes_after_insert(&key, record.capacity());
            if bytes > limit {
                let references = std::mem::take(&mut self.references);
                let dirty_bytes_by_collection = std::mem::take(&mut self.dirty_bytes_by_collection);
                *self = Self {
                    dirty_bytes_by_collection,
                    references,
                    ..Self::default()
                };
                bytes = standalone_bytes;
            }
        }
        if self.rows.insert(key, record).is_none() {
            *self
                .collection_rows
                .entry(collection.to_owned())
                .or_default() += 1;
        }
        self.bytes = bytes;
    }

    /// Pre-parsed counterpart to [`Self::remember`] (`M-15` Slice 2) when the
    /// caller already knows `id` from off-lock flat serialization, avoiding
    /// per-row frame decoding and rejecting oversized records before cloning.
    fn remember_preparsed(&mut self, collection: &str, id: EntityId, record: &[u8], limit: usize) {
        let standalone_bytes = record.len().saturating_add(2 * (collection.len() + 128));
        if standalone_bytes > limit {
            return;
        }
        let key = (collection.to_owned(), id);
        if !self.rows.contains_key(&key)
            && self.collection_rows.get(collection).copied().unwrap_or(0) == 1024
        {
            self.forget_collection(collection);
        }
        let owned = record.to_vec();
        let cap = owned.capacity();
        let standalone_cap = cap.saturating_add(2 * (collection.len() + 128));
        if standalone_cap > limit {
            return;
        }
        let mut bytes = self.bytes_after_insert(&key, cap);
        if bytes > limit {
            self.forget_collection(collection);
            bytes = self.bytes_after_insert(&key, cap);
            if bytes > limit {
                let references = std::mem::take(&mut self.references);
                let dirty_bytes_by_collection = std::mem::take(&mut self.dirty_bytes_by_collection);
                *self = Self {
                    dirty_bytes_by_collection,
                    references,
                    ..Self::default()
                };
                bytes = standalone_cap;
            }
        }
        if self.rows.insert(key, owned).is_none() {
            *self
                .collection_rows
                .entry(collection.to_owned())
                .or_default() += 1;
        }
        self.bytes = bytes;
    }
}

/// The row without the deletions of transactions this checkpoint leaves out,
/// or `None` when it has none of them.
pub(super) fn without_excluded_deletions(
    entity: &UnifiedEntity,
    excluded: &std::collections::HashSet<u64>,
) -> Option<UnifiedEntity> {
    let on_branch = entity.branch_version().is_some_and(|branch| {
        branch
            .deletions
            .iter()
            .any(|(_, xid)| excluded.contains(xid))
    });
    let on_main = excluded.contains(&entity.xmax);
    (on_main || on_branch).then(|| {
        let mut normalized = entity.clone();
        if on_main {
            normalized.xmax = 0;
        }
        normalized.retain_branch_deletions(|xid| !excluded.contains(&xid));
        normalized
    })
}

impl UnifiedStore {
    /// Whether the incremental checkpoint is certain to have what it needs to
    /// apply these changes in place: a published tree to apply them to, a
    /// delta within its bounds, and a retained WAL image for every changed row
    /// that still exists, is not deferred by its creator's transaction and is
    /// not already published as it is.
    /// Publication can still decline the delta and rebuild the collection.
    ///
    /// Answers with what is missing, or `None` when nothing is.
    pub(super) fn delta_not_ready(
        &self,
        collection: &str,
        manager: &SegmentManager,
        changed: &[EntityId],
    ) -> Option<&'static str> {
        let indexes = self
            .key_indices
            .read()
            .get(collection)
            .map_or(0, |keys| keys.secondary.len());
        if !delta_fits(changed.len(), indexes, self.posting_limits()) {
            return Some("more changed rows than a delta takes");
        }
        if !self
            .btree_indices
            .read()
            .get(collection)
            .is_some_and(|tree| tree.has_page_proofs() && tree.root_page_id() != 0)
        {
            return Some("no published tree to apply a delta to");
        }
        // Most deltas have a proof for every resident row. Only consult MVCC
        // after a miss, without nesting its lock under a WAL or segment lock.
        let mut key = (collection.to_owned(), EntityId::new(0));
        let mut without_proof = |rows: &[EntityId], excluded: &std::collections::HashSet<u64>| {
            let retained = self.checkpoint_durable_rows.read();
            rows.iter()
                .copied()
                .filter(|&id| {
                    key.1 = id;
                    !retained.rows.contains_key(&key)
                        && retained.references.get(collection, id).is_none()
                        && manager
                            .get_with(id, |row| row.xmin == 0 || !excluded.contains(&row.xmin))
                            .unwrap_or(false)
                })
                .collect::<Vec<_>>()
        };
        let missing = without_proof(changed, &Default::default());
        if missing.is_empty() {
            return None;
        }

        // A commit can retain its WAL image between the first miss and the
        // visibility snapshot. Recheck under the proof lock. An excluded
        // creator defers the entire row. Publication checks visibility and
        // the exact WAL bytes again.
        let excluded = self
            .snapshot_manager
            .get()
            .map(|snapshots| snapshots.checkpoint_excluded_state().1)
            .unwrap_or_default();
        let missing = without_proof(&missing, &excluded);
        (!self.published_as_they_are(collection, manager, &missing, &excluded))
            .then_some("a changed row has no retained WAL record")
    }

    /// Whether the published tree already has these rows as this checkpoint
    /// would write them. Such a row counts as changed and has no WAL record:
    /// one that maintenance loaded from disk and then could not remove, or one
    /// that only an open transaction deleted or replaced. Publication skips it.
    ///
    /// Nothing is lost if such a row changes after this check: publication
    /// reads every changed row again under the publication lock, and writes it
    /// from its WAL record or refuses the delta.
    fn published_as_they_are(
        &self,
        collection: &str,
        manager: &SegmentManager,
        rows: &[EntityId],
        excluded: &std::collections::HashSet<u64>,
    ) -> bool {
        if rows.is_empty() {
            return true;
        }
        let Some(tree) = self.btree_indices.read().get(collection).cloned() else {
            return false;
        };
        let dense_rows = self.dense_checkpoint_rows(collection);
        let mut published = tree.sorted_probe();
        rows.iter().all(|&id| {
            let metadata = manager.get_metadata(id);
            let image = manager.get_with(id, |entity| {
                let normalized = without_excluded_deletions(entity, excluded);
                serialize_paged_entity_record_with_compression(
                    normalized.as_ref().unwrap_or(entity),
                    metadata.as_ref(),
                    self.format_version(),
                    dense_rows.as_ref().and_then(|select| select(entity)),
                )
            });
            // A row that is gone meanwhile needs no record.
            image.is_none_or(|image| {
                published
                    .get(&id.raw().to_be_bytes(), usize::MAX)
                    .is_ok_and(|existing| existing.as_ref() == Some(&image))
            })
        })
    }

    /// Cluster mirrors apply outside foreground statement admission. Count distinct
    /// WAL-backed rows across all ranges, including those applied by mirrors.
    /// This is only a scheduling hint. Publication still checks every WAL image.
    pub(crate) fn checkpoint_delta_progress(
        &self,
        threshold: usize,
        wal_limit: Option<u64>,
    ) -> Option<(usize, u64)> {
        let rows = self
            .checkpoint_durable_rows
            .try_read()?
            .references
            .row_count();
        // Retrying a mirror install can append the same few IDs many times.
        // Allocator-only checks still require their original row threshold.
        let required_bytes = if rows < threshold { wal_limit? } else { 0 };
        let wal = self.wal_bytes();
        if wal < required_bytes {
            return None;
        }
        // A deferred collection retains its references. Let the reader finish
        // instead of rescheduling the same work on every maintenance tick.
        if self.checkpoint_versions.read().values().any(|v| {
            v.publication_deferral
                .as_ref()
                .is_some_and(|d| d.last.elapsed() < VOLUME_CHECKPOINT_DEFERRAL_BACKOFF)
        }) {
            return None;
        }
        Some((rows, wal))
    }

    /// Bytes of WAL images and references kept for the next delta.
    fn checkpoint_rows_budget(&self) -> usize {
        // A store that does not size its page cache runs the pager's default
        // one. Budgeting this as if it had none kept a few hundred rows, and
        // every checkpoint of more than that republished its collection.
        let slots = self
            .config
            .page_cache_slots
            .unwrap_or_else(|| crate::storage::engine::PagerConfig::default().cache_size);
        (slots.saturating_mul(crate::storage::engine::PAGE_SIZE) / 32)
            .clamp(16 * 1024, 8 * 1024 * 1024)
    }

    /// Bytes of WAL references from which a checkpoint by volume is due.
    fn row_references_planned(&self) -> usize {
        (self.checkpoint_rows_budget() / 2)
            .max(self.delta_rows_planned() * ROW_REFERENCES_PLANNED_BYTES_PER_ROW)
    }

    /// Give back the WAL references of rows that are in the base.
    pub(super) fn forget_row_references(
        &self,
        collection: &str,
        rows: impl Iterator<Item = EntityId>,
    ) {
        self.checkpoint_durable_rows
            .write()
            .references
            .forget_rows(collection, rows);
    }

    #[cfg(test)]
    pub(super) fn row_references_for_test(&self) -> usize {
        self.checkpoint_durable_rows.read().references.row_count()
    }

    /// Bytes of WAL references kept for the next delta.
    fn row_references_limit(&self) -> usize {
        (self.checkpoint_rows_budget() / 2).max(ROW_REFERENCES_FLOOR_BYTES)
    }

    /// The WAL records of rows recovery replayed, kept like those of rows
    /// committed since: without them the first checkpoint after a crash
    /// copied every large table that had replayed rows.
    pub(super) fn remember_replayed_rows(
        &self,
        references: super::checkpoint_wal::CheckpointWalBatch,
    ) {
        if self.pager.is_none() || self.commit.is_none() {
            return;
        }
        let limit = self.row_references_limit();
        self.checkpoint_durable_rows
            .write()
            .references
            .remember(references, limit);
    }

    pub(super) fn carry_replayed_rows_past_tail_cut(&self, generation: u64) {
        self.checkpoint_durable_rows
            .write()
            .references
            .carry_past_tail_cut(generation);
    }

    /// [`Self::remember_checkpoint_rows`] for a batch whose rows can be freed
    /// already: `freed` has their bytes then.
    pub(super) fn remember_logged_batch(
        &self,
        actions: Vec<StoreWalAction>,
        references: super::checkpoint_wal::CheckpointWalBatch,
        freed: Option<super::log_batch::RowBytes>,
    ) {
        if self.pager.is_some() {
            if let Some(freed) = freed {
                let mut retained = self.checkpoint_durable_rows.write();
                for (collection, bytes) in freed {
                    retained.record_dirty_bytes(&collection, bytes);
                }
            }
        }
        self.remember_checkpoint_rows(actions, references);
    }

    /// Rows logged while a checkpoint wrote its pages stay provable after its
    /// cut moved their records.
    pub(super) fn follow_wal_cut(&self, kept: &super::checkpoint_wal::KeptWalFrames) {
        self.checkpoint_durable_rows
            .write()
            .references
            .follow_cut(kept);
    }

    /// Called only after the WAL append succeeds. The ordinary inline KV path
    /// does not retain records here. The checkpoint's existing force_sync is
    /// the durability fence before any sparse projection changes pager pages.
    pub(super) fn remember_checkpoint_rows(
        &self,
        actions: Vec<StoreWalAction>,
        references: super::checkpoint_wal::CheckpointWalBatch,
    ) {
        if self.pager.is_none() || self.commit.is_none() {
            return;
        }
        let limit = self.checkpoint_rows_budget();
        // Only these need the removals below. A primary keeps its rows in
        // memory, and TRUNCATE must not list all of them.
        let confirms_removals =
            self.config.resident_memory_bytes_max.is_some() && !self.is_read_only();
        let mut removed: Vec<(String, EntityId)> = Vec::new();
        let skip_row_retention =
            rows_to_remember(&actions) > crate::storage::unified::segment::CHECKPOINT_ROWS_PLANNED;
        {
            let mut retained = self.checkpoint_durable_rows.write();
            retained
                .references
                .remember(references, self.row_references_limit());
            let limit = limit / 2;
            for action in actions {
                match action {
                    StoreWalAction::UpsertEntityRecord { collection, record } => {
                        retained.record_dirty_bytes(&collection, record.len() as u64);
                        if !skip_row_retention {
                            retained.remember(&collection, record, limit);
                        }
                    }
                    StoreWalAction::BulkUpsertEntityRecords {
                        collection,
                        records,
                    } => {
                        let batch_bytes: u64 =
                            records.iter().map(|record| record.len() as u64).sum();
                        retained.record_dirty_bytes(&collection, batch_bytes);
                        if !skip_row_retention {
                            for record in records {
                                retained.remember(&collection, record, limit);
                            }
                        }
                    }
                    StoreWalAction::DeleteEntityRecord {
                        collection,
                        entity_id,
                    } if confirms_removals => removed.push((collection, EntityId::new(entity_id))),
                    StoreWalAction::BulkDeleteEntityRecords {
                        collection,
                        entity_ids,
                    } if confirms_removals => {
                        for entity_id in entity_ids {
                            removed.push((collection.clone(), EntityId::new(entity_id)));
                        }
                    }
                    _ => {}
                }
            }
        }
        // A delete staged under a WAL capture (a keyed replacement, a
        // transaction) removed its row before this append; nothing confirmed
        // it afterwards, and the next checkpoint published the collection
        // again for one replaced key.
        removed.sort_unstable_by(|left, right| left.0.cmp(&right.0));
        for removals in removed.chunk_by(|left, right| left.0 == right.0) {
            if let Some(manager) = self.get_collection(&removals[0].0) {
                let ids: Vec<EntityId> = removals.iter().map(|(_, id)| *id).collect();
                manager.confirm_logged_removals(&ids);
            }
        }
    }

    /// Record checkpoint WAL proofs for a preframed bulk-upsert batch without
    /// cloning `StoreWalAction` or re-decoding native record headers (`M-15` Slice 2).
    pub(super) fn remember_precomputed_checkpoint_rows(
        &self,
        collection: &str,
        action_bytes: &[u8],
        row_refs: &[super::checkpoint_wal::PrecomputedWalRowRef],
        references: super::checkpoint_wal::CheckpointWalBatch,
    ) {
        if self.pager.is_none() || self.commit.is_none() {
            return;
        }
        let limit = self.checkpoint_rows_budget() / 2;
        let skip_row_retention =
            row_refs.len() > crate::storage::unified::segment::CHECKPOINT_ROWS_PLANNED;
        let mut retained = self.checkpoint_durable_rows.write();
        retained.record_dirty_bytes(collection, action_bytes.len() as u64);
        let retained_all_refs = retained
            .references
            .remember(references, self.row_references_limit());
        if !skip_row_retention && !retained_all_refs {
            for row in row_refs {
                let end = row.offset + row.length as usize;
                if let Some(slice) = action_bytes.get(row.offset..end) {
                    retained.remember_preparsed(collection, row.entity_id, slice, limit);
                }
            }
        }
    }

    /// The rows the last checkpoint deferred, by collection: `None` for a
    /// collection that deferred more rows than it lists. Collections that
    /// deferred nothing are absent.
    pub(crate) fn checkpoint_deferred_rows(
        &self,
    ) -> crate::storage::unified::hash_index::DeferredRowsByCollection {
        self.checkpoint_versions
            .read()
            .iter()
            .filter(|(_, version)| {
                version.has_unprojected_rows || version.publication_deferral.is_some()
            })
            .map(|(name, version)| {
                // A collection left unpublished for a reader published none
                // of its changed rows: every index entry stays resident.
                let rows = if version.publication_deferral.is_some() {
                    None
                } else {
                    version
                        .deferred_rows
                        .as_ref()
                        .map(|rows| rows.iter().copied().collect())
                };
                (name.clone(), rows)
            })
            .collect()
    }

    /// Bytes in the WAL file now, the records not yet cut by a checkpoint.
    pub(crate) fn wal_bytes(&self) -> u64 {
        self.commit.as_ref().map_or(0, |commit| commit.wal_len())
    }

    /// Bytes in the WAL that no checkpoint has saved. One that writes its
    /// pages while writers run cuts the WAL last: until then a long WAL asked
    /// for a second checkpoint, which held every writer until the first ended.
    pub(crate) fn unsaved_wal_bytes(&self) -> u64 {
        let ahead = self
            .wal_cut_ahead
            .load(std::sync::atomic::Ordering::Acquire);
        self.wal_bytes().saturating_sub(ahead)
    }

    /// Whether a checkpoint has released the writers and not ended yet.
    pub(crate) fn checkpoint_ends_behind_writers(&self) -> bool {
        self.wal_cut_ahead
            .load(std::sync::atomic::Ordering::Acquire)
            != 0
    }

    /// The WAL size past which a checkpoint waits longer before it defers;
    /// see `READER_DEFERRAL_WAL_BYTES_MAX`.
    pub(crate) fn reader_deferral_wal_bytes_max(&self) -> u64 {
        #[cfg(test)]
        {
            let bytes = READER_DEFERRAL_WAL_BYTES_MAX_OVERRIDE.with(std::cell::Cell::get);
            if bytes != 0 {
                return bytes;
            }
        }
        self.config
            .resident_memory_bytes_max
            .map_or(READER_DEFERRAL_WAL_BYTES_MAX, |limit| {
                READER_DEFERRAL_WAL_BYTES_MAX.min(limit / 4)
            })
    }

    /// The WAL size at which a collection is copied however few rows changed;
    /// see `WAL_BYTES_BEFORE_COPY_MAX`.
    pub(crate) fn wal_bytes_before_copy_max(&self) -> u64 {
        #[cfg(test)]
        {
            let bytes = READER_DEFERRAL_WAL_BYTES_MAX_OVERRIDE.with(std::cell::Cell::get);
            if bytes != 0 {
                return bytes;
            }
        }
        self.config
            .resident_memory_bytes_max
            .map_or(WAL_BYTES_BEFORE_COPY_MAX, |limit| {
                WAL_BYTES_BEFORE_COPY_MAX.min(limit / 4)
            })
    }

    /// Whether the WAL may be kept for one more checkpoint for a collection
    /// a reader holds.
    pub(super) fn reader_wal_has_room(&self) -> bool {
        self.wal_bytes() < self.reader_deferral_wal_bytes_max()
    }

    /// Whether the WAL has stayed uncut for as many checkpoints, or as long,
    /// as a checkpoint may leave it without waiting for readers first.
    pub(super) fn deferral_due(&self) -> bool {
        self.reader_deferrals.uncut.lock().is_some_and(|streak| {
            streak.checkpoints >= UNCUT_CHECKPOINTS_MAX || streak.since.elapsed() >= UNCUT_AGE_MAX
        })
    }

    /// Whether a checkpoint `deferral` allows may leave a collection a reader
    /// holds unpublished: its changes must be in a WAL.
    pub(super) fn may_defer_for_reader(&self, deferral: ReaderDeferral) -> bool {
        deferral == ReaderDeferral::Allowed && self.commit.is_some()
    }

    /// Whether a checkpoint `deferral` allows may defer a collection a
    /// reader holds without first waiting long for the reader.
    pub(crate) fn checkpoint_may_defer_without_waiting(&self, deferral: ReaderDeferral) -> bool {
        self.may_defer_for_reader(deferral) && self.reader_wal_has_room() && !self.deferral_due()
    }

    /// The collections the last checkpoint left unpublished for a reader.
    pub(crate) fn checkpoint_deferred_collections(&self) -> Vec<String> {
        let mut deferred: Vec<String> = self
            .checkpoint_versions
            .read()
            .iter()
            .filter(|(_, version)| version.publication_deferral.is_some())
            .map(|(name, _)| name.clone())
            .collect();
        deferred.sort();
        deferred
    }

    pub(super) fn note_reader_deferral(&self) {
        self.reader_deferrals
            .deferrals_total
            .fetch_add(1, Ordering::Relaxed);
    }

    /// What the checkpoint just published left behind: `collections` left
    /// unpublished, and the WAL bytes kept for them (none when it was cut).
    pub(super) fn note_deferral_state(&self, collections: usize, wal_bytes: u64) {
        self.reader_deferrals
            .collections
            .store(collections as u64, Ordering::Relaxed);
        self.reader_deferrals
            .wal_bytes
            .store(wal_bytes, Ordering::Relaxed);
        let mut uncut = self.reader_deferrals.uncut.lock();
        *uncut = (collections > 0).then(|| match *uncut {
            Some(streak) => UncutStreak {
                checkpoints: streak.checkpoints.saturating_add(1),
                since: streak.since,
            },
            None => UncutStreak {
                checkpoints: 1,
                since: std::time::Instant::now(),
            },
        });
    }

    /// Checkpoint deferrals for readers, for the metrics endpoint.
    pub(crate) fn checkpoint_deferral_stats(&self) -> CheckpointDeferralStats {
        let deferrals = &self.reader_deferrals;
        CheckpointDeferralStats {
            deferrals_total: deferrals.deferrals_total.load(Ordering::Relaxed),
            deferred_collections: deferrals.collections.load(Ordering::Relaxed),
            retained_wal_bytes: deferrals.wal_bytes.load(Ordering::Relaxed),
        }
    }

    /// Drop the WAL proofs of every collection but `kept`: the others were
    /// published, and the proofs the deferred ones need must not be evicted
    /// by them from the shared budget while the WAL is kept.
    pub(super) fn keep_checkpoint_rows_of(&self, kept: &std::collections::HashSet<&str>) {
        let mut retained = self.checkpoint_durable_rows.write();
        let published: Vec<String> = retained
            .collection_rows
            .keys()
            .filter(|name| !kept.contains(name.as_str()))
            .cloned()
            .collect();
        for name in published {
            retained.forget_collection(&name);
        }
        retained.references.retain_collections(kept);
    }

    /// The publication lock for a read that can also be answered from the rows,
    /// or `None` when it is not free in time. A statement or a checkpoint can
    /// hold the lock for seconds. The rows give the same answer without it, in
    /// about 0.1 microseconds each, so waiting longer than that costs more than
    /// it can save.
    pub(crate) fn lock_for_saved_answer(
        &self,
        rows: usize,
    ) -> Option<super::publication_fence::PublicationFenceGuard<'_>> {
        let wait = std::time::Duration::from_micros((rows / 10).clamp(1_000, 100_000) as u64);
        // Tests check that a saved answer is used. On a busy machine a worker in
        // the background can hold the lock for longer than a small table is worth.
        let wait = if cfg!(debug_assertions) {
            wait.max(std::time::Duration::from_millis(200))
        } else {
            wait
        };
        self.vault_publication_lock.try_lock_for(wait)
    }

    /// The segments that the last checkpoint of a collection saved. The guard
    /// ends here, so a caller can look at the segments without holding it.
    pub(crate) fn published_segments(&self, collection: &str) -> Option<Vec<(u64, u64)>> {
        self.checkpoint_versions
            .read()
            .get(collection)
            .map(|version| version.segments.clone())
    }

    /// Resident operational stores have no cold backing on the manager.
    /// Only lend their sealed tree while the published version accounts for
    /// every resident segment. The caller holds the publication lock.
    pub(crate) fn projection_tree(
        &self,
        collection: &str,
        manager: &SegmentManager,
    ) -> Option<Arc<dyn reddb_engine::storage::collection_read::CollectionRead + Send + Sync>> {
        let trees = self.btree_indices.read();
        let versions = self.checkpoint_versions.read();
        let version = versions.get(collection)?;
        if !std::ptr::eq(version.manager.as_ptr(), manager)
            || version.format_version != self.format_version()
            || version.has_unprojected_rows
            || version.publication_deferral.is_some()
            || !version.pending_vault.is_empty()
            || !version
                .deferred_rows
                .as_ref()
                .is_some_and(|ids| ids.is_empty())
            || version.segments != manager.checkpoint_revisions()
        {
            return None;
        }
        let tree = trees.get(collection)?;
        Some(Arc::new(
            reddb_engine::storage::collection_read::PagedCollection::new(Arc::clone(tree)),
        ))
    }

    pub(crate) fn take_primary_changes(&self, collection: &str) -> Option<PrimaryChanges> {
        self.checkpoint_versions
            .write()
            .get_mut(collection)?
            .primary_changes
            .take()
    }

    /// Every changed ID must be accounted for by the bounded segment journal.
    /// An unchanged tree image needs no write; a different image requires an
    /// exact retained WAL record. Deferred MVCC rows are revisited when their
    /// transaction outcome changes, without inspecting unchanged payloads.
    /// Unknown edits, reader pins and exhausted journals retain the full path.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn sparse_checkpoint_tree(
        &self,
        collection: &str,
        manager: &Arc<SegmentManager>,
        tree: &Arc<BTree>,
        previous: &CheckpointVersion,
        current: &mut CheckpointVersion,
        backing_wait: Option<std::time::Duration>,
        prepared_delta: Option<&super::checkpoint_cold_append::PreparedSparseDelta>,
        adopted_prewrite: Option<(u64, &mut std::collections::HashSet<u32>)>,
    ) -> Result<Option<Arc<BTree>>, StoreError> {
        if manager.has_backing() {
            return self.sparse_cold_row_tree(
                collection,
                manager,
                tree,
                previous,
                current,
                backing_wait,
                prepared_delta,
                adopted_prewrite,
            );
        }
        // A collection with no base yet got one deferred by its previous
        // checkpoint. Its published key and secondary indexes are kept as long
        // as the data tree object is (checkpoint_key_indices), and this delta
        // changes that tree in place without them: the base installed after it
        // would carry indexes without the rows published here. Its copy
        // rebuilds them with the data.
        //
        // The same holds for a collection whose first base was published but
        // not installed (a checkpoint that may defer leaves it so when a
        // reader holds the collection): its indexes are published, and only
        // a copy keeps them in step with the data tree.
        if self.key_indices.read().contains_key(collection) {
            return declined("the collection has no base yet and its indexes are published");
        }
        if Arc::strong_count(tree) != 1 || tree.has_retirement_readers() {
            return declined_by_reader("a reader holds the data tree");
        }
        self.apply_sparse_checkpoint_tree(
            collection,
            manager,
            tree,
            previous,
            current,
            &Default::default(),
        )
    }

    pub(super) fn apply_sparse_checkpoint_tree(
        &self,
        collection: &str,
        manager: &Arc<SegmentManager>,
        tree: &Arc<BTree>,
        previous: &CheckpointVersion,
        current: &mut CheckpointVersion,
        logged_removals: &std::collections::HashSet<EntityId>,
    ) -> Result<Option<Arc<BTree>>, StoreError> {
        self.apply_sparse_checkpoint_tree_with(
            collection,
            manager,
            tree,
            previous,
            current,
            logged_removals,
            None,
            None,
            None,
            None,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn apply_sparse_checkpoint_tree_with(
        &self,
        collection: &str,
        manager: &Arc<SegmentManager>,
        tree: &Arc<BTree>,
        previous: &CheckpointVersion,
        current: &mut CheckpointVersion,
        logged_removals: &std::collections::HashSet<EntityId>,
        base_max_id: Option<u64>,
        precomputed_ids: Option<&std::collections::BTreeSet<EntityId>>,
        mut preverified_rows: Option<&mut HashMap<EntityId, PreverifiedSparseRow>>,
        mut remaining_prewritten_pages: Option<&mut std::collections::HashSet<u32>>,
    ) -> Result<Option<Arc<BTree>>, StoreError> {
        if previous.untracked_visibility_revision != current.untracked_visibility_revision {
            return declined("untracked visibility changed");
        }
        let Some(deferred) = previous.deferred_rows.as_ref() else {
            return declined("the previous checkpoint recorded no deferred rows");
        };
        let owned_ids;
        let ids: &std::collections::BTreeSet<EntityId> = if let Some(pre) = precomputed_ids {
            pre
        } else {
            let Some(ids) = manager.checkpoint_mutations_since(&previous.segments) else {
                return declined("the mutation journal no longer reaches the previous checkpoint");
            };
            let mut set: std::collections::BTreeSet<_> = ids.into_iter().collect();
            set.extend(deferred.iter().copied());
            set.extend(
                previous
                    .pending_vault
                    .symmetric_difference(&current.pending_vault)
                    .copied(),
            );
            owned_ids = set;
            &owned_ids
        };
        if ids.len() > crate::storage::unified::segment::CHECKPOINT_MUTATIONS_MAX {
            return declined("more changed rows than a delta takes");
        }
        let dense_rows = self.dense_checkpoint_rows(collection);
        let retained = self.checkpoint_durable_rows.read();
        let has_cached_rows = !retained.rows.is_empty();
        let mut wal_reader = super::checkpoint_wal::CheckpointWalReader::new(self, false);
        let verified_budget = self.checkpoint_rows_budget();
        // 8 MiB for the smallest plan.
        let projected_bytes_max = self.delta_rows_planned() * PROJECTED_BYTES_PER_ROW;
        let mut verified_bytes = 0_usize;
        let mut upserts = Vec::with_capacity(ids.len());
        let mut inserts_only = true;
        // Record only the validated physical writes. Cold deletes are applied
        // by the caller and may not appear in the segment journal.
        let mut changes = tree.sealed_primary_image().map(|before| PrimaryChanges {
            before,
            after: None,
            shifted_from: logged_removals.iter().map(EntityId::raw).min(),
            replacements: Vec::new(),
        });
        let mut projected_bytes = 0_usize;
        let mut deferred = Vec::new();
        // `ids` ascend, and so do their keys.
        let mut published = tree.sorted_probe();
        for &id in ids {
            // The cold path validates and applies these physical deletes with their postings.
            if logged_removals.contains(&id) {
                continue;
            }
            if let Some(pre) = preverified_rows.as_mut().and_then(|map| map.remove(&id)) {
                inserts_only &= pre.is_insert;
                if let Some(delta) = &mut changes {
                    if pre.is_insert {
                        delta.shifted_from =
                            Some(delta.shifted_from.map_or(id.raw(), |old| old.min(id.raw())));
                    } else {
                        delta.replacements.push(id.raw());
                    }
                }
                match pre.payload {
                    PreverifiedRowPayload::Raw(bytes) => {
                        upserts.push((
                            id,
                            SparseCheckpointValue::VerifiedPrekeyed {
                                key: pre.key,
                                value: bytes,
                            },
                        ));
                    }
                    PreverifiedRowPayload::Preencoded(cell) => {
                        let valid_prewritten = cell.overflow_proofs.is_empty()
                            || (self.ownership_active_epoch.load(Ordering::Acquire) != 0
                                && remaining_prewritten_pages.as_ref().is_some_and(|set| {
                                    cell.overflow_proofs
                                        .iter()
                                        .all(|(pid, _)| set.contains(pid))
                                }));
                        if !valid_prewritten || !pre.is_insert {
                            return declined(
                                "prewritten overflow pages are no longer active for this epoch",
                            );
                        }
                        upserts.push((
                            id,
                            SparseCheckpointValue::VerifiedPreencoded {
                                key: pre.key,
                                cell: cell.cell,
                                overflow_proofs: cell.overflow_proofs,
                            },
                        ));
                    }
                }
                continue;
            }
            let existing = if base_max_id.is_some_and(|max_id| id.raw() > max_id) {
                None
            } else {
                let key = id.raw().to_be_bytes();
                published
                    .get(&key, usize::MAX)
                    .map_err(|error| StoreError::Io(std::io::Error::other(error.to_string())))?
            };
            let metadata = manager.get_metadata(id);
            let cached = if has_cached_rows {
                retained.rows.get(&(collection.to_owned(), id))
            } else {
                None
            };
            let reference = retained.references.get(collection, id);
            // RER1 omits the reference vocabulary. Both plain and paged
            // writers can produce it, with different encodings of the body.
            let plain_record = reference.map_or_else(
                || {
                    cached.is_some_and(|bytes| {
                        reddb_file::NativeEntityRecordFrame::has_plain_header(bytes)
                    })
                },
                |proof| proof.plain_record,
            );
            let mut defer = false;
            let row = manager.get_with(id, |entity| {
                if current.pending_vault.contains(&id)
                    || current.excluded_xids.contains(&entity.xmin)
                {
                    defer = true;
                    return None;
                }
                let record = |entity: &UnifiedEntity| {
                    if plain_record {
                        reddb_engine::storage::metadata_codec::serialize_entity_record(
                            entity,
                            metadata.as_ref(),
                            self.format_version(),
                        )
                    } else {
                        Self::serialize_entity_record(
                            entity,
                            metadata.as_ref(),
                            self.format_version(),
                        )
                    }
                };
                let raw = record(entity);
                let normalized = without_excluded_deletions(entity, &current.excluded_xids);
                // An open transaction writes its deletions to the WAL when it
                // commits. Until then the last record of the row is the row
                // without them. Taken for a difference, one such row made the
                // checkpoint copy the whole table.
                let committed = normalized.as_ref().map(record);
                // WAL proofs compare the canonical bytes. Only the published
                // projection may use the replica's denser encoding.
                let compression = dense_rows.as_ref().and_then(|select| select(entity));
                let projected = if let Some(normalized) = normalized {
                    defer = true;
                    Some(serialize_paged_entity_record_with_compression(
                        &normalized,
                        metadata.as_ref(),
                        self.format_version(),
                        compression,
                    ))
                } else if plain_record || compression.is_some() {
                    let encoded = serialize_paged_entity_record_with_compression(
                        entity,
                        metadata.as_ref(),
                        self.format_version(),
                        compression,
                    );
                    (encoded != raw).then_some(encoded)
                } else {
                    None
                };
                // Only an uncompressed paged image may serve as an alternate
                // WAL proof. That of a normalized row is what was committed.
                let paged_proof = plain_record && compression.is_none();
                Some((raw, projected, paged_proof, committed))
            });
            if defer {
                deferred.push(id);
            }
            let Some(row) = row else {
                if existing.is_some() {
                    return declined("a removed row is still published");
                }
                continue;
            };
            let Some((raw, projected, paged_proof, committed)) = row else {
                if existing.is_some() {
                    return declined("a removed row is still published");
                }
                continue;
            };
            if existing.as_ref() == Some(projected.as_ref().unwrap_or(&raw)) {
                continue;
            }
            let alternatives = || {
                let paged = projected.as_ref().filter(|_| paged_proof);
                paged.into_iter().chain(committed.as_ref())
            };
            let source =
                if cached == Some(&raw) || alternatives().any(|bytes| cached == Some(bytes)) {
                    if projected.is_none()
                        && verified_bytes.saturating_add(raw.capacity()) <= verified_budget
                    {
                        verified_bytes = verified_bytes.saturating_add(raw.capacity());
                        SparseCheckpointValue::Verified(raw)
                    } else {
                        SparseCheckpointValue::Cached
                    }
                } else if let (Some(_), Some(reference)) = (&self.commit, reference) {
                    let mut proven = wal_reader.checkpoint_row_matches(reference, &raw)?;
                    for bytes in alternatives() {
                        proven = proven || wal_reader.checkpoint_row_matches(reference, bytes)?;
                    }
                    if !proven {
                        return declined("a changed row differs from its WAL record");
                    }
                    if projected.is_none()
                        && verified_bytes.saturating_add(raw.capacity()) <= verified_budget
                    {
                        verified_bytes = verified_bytes.saturating_add(raw.capacity());
                        SparseCheckpointValue::Verified(raw)
                    } else {
                        SparseCheckpointValue::Wal(reference)
                    }
                } else {
                    return declined("a changed row has no retained WAL record");
                };
            let source = if let Some(projected) = projected {
                projected_bytes = projected_bytes.saturating_add(projected.capacity());
                if projected_bytes > projected_bytes_max {
                    return declined("normalized rows exceed their memory");
                }
                SparseCheckpointValue::Projected(projected)
            } else {
                source
            };
            inserts_only &= existing.is_none();
            if let Some(delta) = &mut changes {
                if existing.is_none() {
                    delta.shifted_from =
                        Some(delta.shifted_from.map_or(id.raw(), |old| old.min(id.raw())));
                } else {
                    delta.replacements.push(id.raw());
                }
            }
            upserts.push((id, source));
        }
        drop(published);
        if manager.checkpoint_revisions() != current.segments {
            return declined("rows changed while the checkpoint read them");
        }
        #[cfg(test)]
        super::impl_pages::checkpoint_kill_point(&format!("compared:{collection}"));
        current.has_unprojected_rows = !deferred.is_empty();
        current.deferred_rows = Some(Arc::new(deferred));
        // Validate every source before changing the published tree. Afterwards
        // materialize only bounded batches from those exact durable images;
        // do not reread potentially changed manager payloads in a second pass.
        #[cfg(debug_assertions)]
        let root_before = tree.root_page_id();
        let protected = self.ownership_active_epoch.load(Ordering::Acquire) != 0;
        let tree = Arc::clone(tree);
        let apply = |items: &[(Vec<u8>, Vec<u8>)]| -> Result<(), StoreError> {
            // The ownership epoch records each old page before its first
            // overwrite. Recovery restores those images before reading
            // roots, then releases new pages and replays committed rows.
            // The sorted probe proved these distinct keys absent. Bulk
            // insertion encodes overflow chains once and shares a leaf
            // descent instead of retrying each spill as a single upsert.
            if protected && inserts_only && items.len() > 1 {
                tree.bulk_insert_sorted(items)
            } else {
                tree.upsert_batch_sorted(items)
            }
            .map_err(|error| StoreError::Io(std::io::Error::other(error.to_string())))?;
            #[cfg(debug_assertions)]
            if std::env::var_os("REDDB_TEST_EXIT_AFTER_SPARSE_BATCH").is_some() {
                self.pager
                    .as_ref()
                    .expect("paged checkpoint")
                    .sync()
                    .map_err(|error| StoreError::Io(std::io::Error::other(error.to_string())))?;
                std::process::exit(193);
            }
            Ok(())
        };
        #[cfg(test)]
        let apply = |items: &[(Vec<u8>, Vec<u8>)]| {
            BATCH_PAGE_READS.with(|reads| {
                let Some(before) = reads.get() else {
                    return apply(items);
                };
                let (result, work) = reddb_engine::storage::scan_metrics::capture(|| apply(items));
                reads.set(Some(before + work.logical_page_reads));
                result
            })
        };
        let apply_preencoded_raw = |items: &[(Vec<u8>, Vec<u8>)],
                                    proofs: &[(u32, [u8; 32])],
                                    remaining: Option<&mut std::collections::HashSet<u32>>|
         -> Result<(), StoreError> {
            if !proofs.is_empty() {
                tree.attach_prewritten_page_proofs(proofs)
                    .map_err(|error| StoreError::Io(std::io::Error::other(error.to_string())))?;
            }
            let refs: Vec<(&[u8], &[u8])> = items
                .iter()
                .map(|(k, v)| (k.as_slice(), v.as_slice()))
                .collect();
            tree.bulk_insert_preencoded_sorted(&refs)
                .map_err(|error| StoreError::Io(std::io::Error::other(error.to_string())))?;
            if !proofs.is_empty() {
                if let Some(set) = remaining {
                    for &(pid, _) in proofs {
                        set.remove(&pid);
                    }
                }
                self.volume_deltas
                    .note_off_lock_overflow_attached(proofs.len());
            }
            #[cfg(debug_assertions)]
            if std::env::var_os("REDDB_TEST_EXIT_AFTER_SPARSE_BATCH").is_some() {
                self.pager
                    .as_ref()
                    .expect("paged checkpoint")
                    .sync()
                    .map_err(|error| StoreError::Io(std::io::Error::other(error.to_string())))?;
                std::process::exit(193);
            }
            Ok(())
        };
        #[cfg(test)]
        let apply_preencoded =
            |items: &[(Vec<u8>, Vec<u8>)],
             proofs: &[(u32, [u8; 32])],
             remaining: Option<&mut std::collections::HashSet<u32>>| {
                BATCH_PAGE_READS.with(|reads| {
                    let Some(before) = reads.get() else {
                        return apply_preencoded_raw(items, proofs, remaining);
                    };
                    let (result, work) = reddb_engine::storage::scan_metrics::capture(|| {
                        apply_preencoded_raw(items, proofs, remaining)
                    });
                    reads.set(Some(before + work.logical_page_reads));
                    result
                })
            };
        #[cfg(not(test))]
        let apply_preencoded = apply_preencoded_raw;
        let (batch_rows_cap, batch_bytes_cap) = if verified_budget >= 8 * 1024 * 1024 {
            (
                crate::storage::unified::segment::CHECKPOINT_ROWS_PLANNED,
                8 * 1024 * 1024,
            )
        } else {
            (4_096, 4 * 1024 * 1024)
        };
        let mut batch = Vec::with_capacity(upserts.len().min(batch_rows_cap));
        let mut batch_bytes = 0_usize;
        let mut preencoded_batch: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
        let mut preencoded_proofs: Vec<(u32, [u8; 32])> = Vec::new();
        for (id, source) in upserts {
            if let SparseCheckpointValue::VerifiedPreencoded {
                key,
                cell,
                overflow_proofs,
            } = source
            {
                if !batch.is_empty() {
                    apply(&batch)?;
                    batch.clear();
                    batch_bytes = 0;
                }
                if !preencoded_batch.is_empty() && preencoded_batch.len() >= batch_rows_cap {
                    apply_preencoded(
                        &preencoded_batch,
                        &preencoded_proofs,
                        remaining_prewritten_pages.as_deref_mut(),
                    )?;
                    preencoded_batch.clear();
                    preencoded_proofs.clear();
                }
                preencoded_batch.push((key, cell));
                preencoded_proofs.extend(overflow_proofs);
                continue;
            }
            if !preencoded_batch.is_empty() {
                apply_preencoded(
                    &preencoded_batch,
                    &preencoded_proofs,
                    remaining_prewritten_pages.as_deref_mut(),
                )?;
                preencoded_batch.clear();
                preencoded_proofs.clear();
            }
            let (key, value) = match source {
                SparseCheckpointValue::Cached => (
                    id.raw().to_be_bytes().to_vec(),
                    retained
                        .rows
                        .get(&(collection.to_owned(), id))
                        .expect("validated retained image")
                        .clone(),
                ),
                SparseCheckpointValue::Wal(reference) => (
                    id.raw().to_be_bytes().to_vec(),
                    wal_reader
                        .checkpoint_row_bytes(reference)
                        .map_err(StoreError::Io)?,
                ),
                SparseCheckpointValue::Verified(value)
                | SparseCheckpointValue::Projected(value) => {
                    (id.raw().to_be_bytes().to_vec(), value)
                }
                SparseCheckpointValue::VerifiedPrekeyed { key, value } => (key, value),
                SparseCheckpointValue::VerifiedPreencoded { .. } => unreachable!(),
            };
            let bytes = key.len() + value.len();
            if !batch.is_empty()
                && (batch_bytes.saturating_add(bytes) > batch_bytes_cap
                    || batch.len() >= batch_rows_cap)
            {
                apply(&batch)?;
                batch.clear();
                batch_bytes = 0;
            }
            batch_bytes += bytes;
            batch.push((key, value));
        }
        if !preencoded_batch.is_empty() {
            apply_preencoded(
                &preencoded_batch,
                &preencoded_proofs,
                remaining_prewritten_pages,
            )?;
        }
        if !batch.is_empty() {
            apply(&batch)?;
        }
        drop(wal_reader);
        drop(retained);
        #[cfg(debug_assertions)]
        if tree.root_page_id() != root_before
            && std::env::var("REDDB_TEST_CHECKPOINT_EXIT_AFTER_SPARSE_ROOT_CHANGE")
                .is_ok_and(|target| target == collection)
        {
            self.pager
                .as_ref()
                .expect("paged projection")
                .sync()
                .map_err(|error| StoreError::Io(std::io::Error::other(error.to_string())))?;
            std::process::exit(176);
        }
        if let (Some(delta), Some(prior)) = (&mut changes, &previous.primary_changes) {
            delta.prepend(prior);
        }
        current.primary_changes = changes;
        Ok(Some(tree))
    }
}

#[cfg(test)]
#[path = "checkpoint_reader_deferral_test.rs"]
mod reader_deferral_tests;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn statements_take_turns_at_even_distances() {
        use std::time::{Duration, Instant};
        let now = Instant::now();
        let new = || Pace {
            apart: Duration::from_millis(1),
            next: now,
            until: now + PACE_KEPT,
        };
        let mut pace = new();
        let waits: Vec<u128> = (0..5).map(|_| pace.turn(1, now).as_millis()).collect();
        assert_eq!(waits, [0, 1, 2, 3, 4]);
        assert_eq!(pace.turn(0, now).as_millis(), 5, "rows it does not know");
        // Whoever comes later has not to wait for turns that went by.
        assert!(pace.turn(1, now + Duration::from_millis(50)).is_zero());
        // Nobody waits longer than that, however many are waiting.
        let mut pace = new();
        assert!((0..1_000).all(|_| pace.turn(1, now) <= COPY_WAIT_MAX));
        // One with many rows waits for all of them, and nobody waits for it.
        let mut pace = new();
        assert_eq!(pace.turn(20_000, now), copy_wait_for_rows(20_000));
        assert!(pace.turn(1, now).is_zero());
        // It ends by itself.
        assert!(new().turn(1, now + PACE_KEPT).is_zero());
    }

    /// A checkpoint copies some collections before it writes the changes of
    /// another. Statements on that one waited until all of it was done.
    #[test]
    fn nobody_waits_for_room_beside_a_copy() {
        use std::time::{Duration, Instant};
        let dir = tempfile::tempdir().unwrap();
        let mut rt = crate::RedDBRuntime::with_options(
            crate::RedDBOptions::persistent(dir.path().join("beside.rdb"))
                .with_bounded_disk_residency(true)
                .with_memory_budget(64 * 1024 * 1024),
        )
        .unwrap();
        rt.stop_background_tasks_for_test();
        for name in ["saved", "copied"] {
            rt.execute_query(&format!("CREATE TABLE {name} (id INTEGER PRIMARY KEY)"))
                .unwrap();
        }
        let store = rt.db().store();
        let waits = || store.volume_delta_telemetry().handoff_headroom_waits;
        let _checkpoint = store.claim_volume_delta_handoff_for_test("saved").unwrap();
        let (before, started) = (waits(), Instant::now());
        // Alone it is waited for.
        store.wait_for_in_flight_volume_delta("saved", Duration::from_millis(20));
        assert_eq!(waits(), before + 1);
        assert!(started.elapsed() >= Duration::from_millis(20));
        let manager = store.get_collection("copied").unwrap();
        std::thread::scope(|scope| {
            let statement = scope.spawn(|| {
                store.wait_for_in_flight_volume_delta("saved", Duration::from_secs(120));
            });
            while waits() < before + 2 {
                std::thread::yield_now();
            }
            let _copy = store.claim_staging_first_publication("copied", &manager);
            statement.join().unwrap();
            // Nor does one that comes later.
            store.wait_for_in_flight_volume_delta("saved", Duration::from_secs(120));
            assert_eq!(waits(), before + 2);
        });
        assert!(started.elapsed() < Duration::from_secs(60));
    }

    /// Reclaim is told its share from the bound while the bound allows it: one
    /// below the rows of the delta would let it outgrow the delta (B-516).
    #[test]
    fn the_bound_on_pending_rows_is_never_below_the_rows() {
        let dir = tempfile::tempdir().unwrap();
        let mut rt = crate::RedDBRuntime::with_options(
            crate::RedDBOptions::persistent(dir.path().join("pending.rdb"))
                .with_bounded_disk_residency(true)
                .with_memory_budget(64 * 1024 * 1024),
        )
        .unwrap();
        rt.stop_background_tasks_for_test();
        let run = |sql: &str| rt.execute_query(sql).map(|_| ()).unwrap();
        let store = rt.db().store();
        let last = std::cell::RefCell::new(None);
        let pending = || {
            let manager = store.get_collection("pending").unwrap();
            let rows = store.checkpoint_pending_rows("pending", &manager).unwrap();
            let mut last = last.borrow_mut();
            let mut at_most = |exact| {
                store
                    .checkpoint_pending_rows_at_most("pending", &manager, &mut last, exact)
                    .unwrap()
            };
            let bound = at_most(false);
            assert!(rows <= bound, "{rows} rows, bound {bound}");
            assert_eq!(at_most(true), rows);
            assert_eq!(at_most(false), rows);
            rows
        };
        run("CREATE TABLE pending (id INTEGER PRIMARY KEY, n INTEGER)");
        let values: Vec<_> = (0..400).map(|id| format!("({id}, 0)")).collect();
        run(&format!(
            "INSERT INTO pending (id, n) VALUES {}",
            values.join(",")
        ));
        rt.checkpoint().unwrap();
        assert_eq!(pending(), 0);
        for _ in 0..2 {
            run("UPDATE pending SET n = n + 1 WHERE id < 100");
            assert!(pending() >= 200);
        }
        run("DELETE FROM pending WHERE id >= 300");
        run("INSERT INTO pending (id, n) VALUES (400, 0)");
        pending();
        let mut cursor = store.mvcc_reclaim_cursor("pending".into()).unwrap();
        let mut reclaimed = 0;
        while !cursor.finished() {
            reclaimed += store
                .reclaim_mvcc_tick(
                    &mut cursor,
                    &rt.snapshot_manager(),
                    rt.mvcc_vacuum_cutoff_xid(),
                    64,
                    64,
                )
                .unwrap();
            pending();
        }
        assert_eq!(reclaimed, 300);
        rt.checkpoint().unwrap();
        assert_eq!(pending(), 0);
    }

    /// While a checkpoint is due and cannot begin, here for a reader of the
    /// table, writers copied the whole journal every few milliseconds.
    #[test]
    fn the_rows_of_a_waiting_checkpoint_are_seldom_counted() {
        let dir = tempfile::tempdir().unwrap();
        let mut rt = crate::RedDBRuntime::with_options(
            crate::RedDBOptions::persistent(dir.path().join("counted.rdb"))
                .with_bounded_disk_residency(true)
                .with_memory_budget(256 * 1024 * 1024)
                .with_auto_checkpoint(0),
        )
        .unwrap();
        rt.stop_background_tasks_for_test();
        rt.execute_query("CREATE TABLE counted (id INTEGER PRIMARY KEY, n INTEGER)")
            .unwrap();
        let load = |from: usize, to: usize, step: usize| {
            for start in (from..to).step_by(step) {
                let values: Vec<_> = (start..(start + step).min(to))
                    .map(|id| format!("({id}, 0)"))
                    .collect();
                rt.execute_query(&format!(
                    "INSERT INTO counted (id, n) VALUES {}",
                    values.join(", ")
                ))
                .unwrap();
                rt.db().store().reset_delta_sample_clock_for_test();
            }
        };
        let large = MAINTENANCE_PACED_FROM_ROWS as usize + 1_000;
        load(0, large, 500);
        rt.checkpoint().unwrap();

        let store = rt.db().store();
        let manager = store.get_collection("counted").unwrap();
        let reader = manager
            .checkpoint_backing_view(usize::MAX)
            .expect("the table has rows on disk");
        load(large, large + DELTA_CHECKPOINT_ROWS, 500);
        ROW_COUNTS.with(|counts| counts.set(0));
        let waiting = large + DELTA_CHECKPOINT_ROWS;
        load(waiting, waiting + 3_000, 20);
        let counts = ROW_COUNTS.with(|counts| counts.get());
        assert!(
            store.checkpoint_mutations("counted", &manager) >= DELTA_HANDOFF_HEADROOM_LIMIT as u64,
            "a checkpoint was taken under the reader"
        );
        assert!(counts <= 15, "{counts} counts in 150 statements");

        drop(reader);
        load(waiting + 3_000, waiting + 3_020, 20);
        assert!(
            store.checkpoint_mutations("counted", &manager) < 1_000,
            "no checkpoint once the reader had ended"
        );
    }

    #[test]
    fn the_rows_between_checkpoints_follow_the_memory_limit() {
        const MIB: u64 = 1024 * 1024;
        for (memory, rows) in [
            (None, 16_384),
            (Some(0), 16_384),
            (Some(256 * MIB), 16_384),
            (Some(512 * MIB), 32_768),
            (Some(768 * MIB), 49_152),
            (Some(1024 * MIB), 65_536),
            (Some(8192 * MIB), 65_536),
            (Some(256 * 1024 * MIB), 65_536),
            (Some(u64::MAX), 65_536),
        ] {
            assert_eq!(delta_rows_planned(memory), rows, "{memory:?}");
            let room = DeltaRoom::of(rows);
            assert_eq!(room.early, rows / 2);
            assert_eq!(room.due, rows * 3 / 4);
            assert_eq!(room.pause_ends, room.due + 2_048);
            // Statements running when writers begin to wait have the same
            // room whatever the distance, and still fit the journal.
            assert_eq!(rows - room.writers_wait, 2_048);
            assert!(
                room.writers_wait * 2 <= crate::storage::unified::segment::CHECKPOINT_MUTATIONS_MAX
            );
            // The index entries are limited by the segments' share of the
            // budget, on a server two fifths of it.
            let limits = PostingLimits::for_memory(memory.map(|bytes| bytes / 5 * 2));
            let planned = rows.min(limits.rows(5, PostingLimits::ENTRY_BYTES) / 2);
            assert!(planned >= 16_384, "{memory:?}: {planned}");
            assert!(delta_fits(planned, 5, limits));
        }
    }

    #[test]
    fn a_delta_takes_fewer_rows_with_more_indexes_and_never_none() {
        const MIB: u64 = 1024 * 1024;
        let full = crate::storage::unified::segment::CHECKPOINT_ROWS_PLANNED;
        assert_eq!(
            DeltaRoom::of(full),
            DeltaRoom {
                early: OFF_LOCK_DELTA_TRIGGER_ROWS,
                due: DELTA_CHECKPOINT_ROWS,
                pause_ends: DELTA_HANDOFF_HEADROOM_LIMIT,
                writers_wait: DELTA_HANDOFF_HEADROOM_LIMIT,
                rows: full,
            }
        );
        for memory in [None, Some(256 * MIB), Some(1024 * MIB), Some(4096 * MIB)] {
            let limits = PostingLimits::for_memory(memory);
            assert!((262_144..=1_048_576).contains(&limits.entries));
            let mut before = usize::MAX;
            for trees in 0..64 {
                let rows = limits.rows(trees, PostingLimits::ENTRY_BYTES);
                assert!(rows <= before);
                before = rows;
                assert!(delta_fits(rows.min(full), trees, limits));
                let room = DeltaRoom::of(rows.min(full));
                assert!(0 < room.early && room.early <= room.due);
                assert!(room.due <= room.writers_wait && room.writers_wait < room.rows);
                // What is due early leaves room for the statements that run
                // until the checkpoint has begun.
                assert!(room.rows - room.writers_wait >= room.rows.min(4_096) / 2);
            }
        }
    }

    /// Updates a table without a checkpoint of its own, as a server does, and
    /// returns how many checkpoints its volume caused and which of them copied
    /// the table.
    ///
    /// Each of `indexes` has an entry for every row in two trees. Each of
    /// `sparse` is one more tree, with entries for a few rows only.
    fn update_a_table_with_indexes(
        indexes: usize,
        sparse: usize,
        memory: u64,
        text_bytes: usize,
        updates: usize,
    ) -> (usize, Vec<String>) {
        use crate::storage::unified::store::take_republished_collections;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("indexed.rdb");
        let options = crate::RedDBOptions::persistent(&path)
            .with_bounded_disk_residency(true)
            .with_memory_budget(memory)
            .with_auto_checkpoint(0);
        let mut rt = crate::RedDBRuntime::with_options(options.clone()).unwrap();
        rt.stop_background_tasks_for_test();
        rt.db().store().save_by_deltas_only_for_test();
        let text = |id: usize| format!("{id:0>width$}", width = text_bytes);
        let columns: Vec<_> = (0..indexes).map(|n| format!("c{n}")).collect();
        let marks: Vec<_> = (0..sparse).map(|n| format!("m{n}")).collect();
        let all_columns = [columns.as_slice(), marks.as_slice()].concat();
        rt.execute_query(&format!(
            "CREATE TABLE indexed (id INTEGER PRIMARY KEY, n INTEGER, {} TEXT)",
            all_columns.join(" TEXT, ")
        ))
        .unwrap();
        // An index on two columns has no entry for a row without one of them.
        for mark in &marks {
            rt.execute_query(&format!(
                "CREATE INDEX with_{mark} ON indexed (c0, {mark}) USING HASH"
            ))
            .unwrap();
        }
        let marked = |id: usize| id % 100 == 0;
        let rows = MAINTENANCE_PACED_FROM_ROWS as usize + 1_000;
        for start in (0..rows).step_by(500) {
            let values: Vec<_> = (start..(start + 500).min(rows))
                .map(|id| {
                    let texts = format!(", '{}'", text(id)).repeat(indexes);
                    let mark = if marked(id) { ", 'x'" } else { ", NULL" };
                    format!("({id}, 0{texts}{})", mark.repeat(sparse))
                })
                .collect();
            rt.execute_query(&format!(
                "INSERT INTO indexed (id, n, {}) VALUES {}",
                all_columns.join(", "),
                values.join(", ")
            ))
            .unwrap();
        }
        for column in &columns {
            rt.execute_query(&format!(
                "CREATE INDEX by_{column} ON indexed ({column}) USING BTREE"
            ))
            .unwrap();
        }
        rt.checkpoint().unwrap();
        take_republished_collections();

        let store = rt.db().store();
        let manager = store.get_collection("indexed").unwrap();
        if sparse > 0 {
            // With fewer trees than this, a checkpoint that begins at a fixed
            // number of rows has room for all their entries.
            let trees = store.key_indices.read()["indexed"].secondary.len();
            assert!(trees >= 2 * indexes + sparse, "{trees} trees");
            let entries = store.posting_limits().entries;
            assert!(trees * DELTA_CHECKPOINT_ROWS > entries, "{trees} trees");
        }
        let mut checkpoints = 0;
        let mut pending = store.checkpoint_mutations("indexed", &manager);
        for start in (0..updates).step_by(100) {
            store.reset_delta_sample_clock_for_test();
            rt.execute_query(&format!(
                "UPDATE indexed SET n = n + 1 WHERE id >= {start} AND id < {}",
                start + 100
            ))
            .unwrap();
            let now = store.checkpoint_mutations("indexed", &manager);
            checkpoints += usize::from(now < pending);
            pending = now;
        }
        let copied: Vec<_> = take_republished_collections()
            .into_iter()
            .filter(|collection| collection.starts_with("indexed:"))
            .collect();

        let answers = |rt: &crate::RedDBRuntime| {
            let one = |sql: &str| {
                let answer = rt.execute_query(sql).unwrap();
                assert_eq!(answer.result.records.len(), 1, "{sql}");
                answer.result.records[0].get("n").unwrap().display_string()
            };
            assert_eq!(one("SELECT COUNT(*) AS n FROM indexed"), rows.to_string());
            assert_eq!(one("SELECT SUM(n) AS n FROM indexed"), updates.to_string());
            for column in &columns {
                for (id, n) in [(7, "1"), (updates - 1, "1"), (updates, "0")] {
                    let sql = format!("SELECT n FROM indexed WHERE {column} = '{}'", text(id));
                    assert_eq!(one(&sql), n);
                }
            }
            for mark in &marks {
                for (id, n) in [(0, "1"), (updates - 100, "1"), (updates, "0")] {
                    assert!(marked(id));
                    let sql = format!(
                        "SELECT n FROM indexed WHERE c0 = '{}' AND {mark} = 'x'",
                        text(id)
                    );
                    assert_eq!(one(&sql), n, "{sql}");
                }
            }
        };
        answers(&rt);
        assert!(rt.graceful_shutdown(false).unwrap().final_checkpoint);
        drop(manager);
        drop(store);
        drop(rt);
        let mut rt = crate::RedDBRuntime::with_options(options).unwrap();
        rt.stop_background_tasks_for_test();
        answers(&rt);
        assert!(rt.graceful_shutdown(false).unwrap().final_checkpoint);
        drop(rt);
        b114b2_assert_scrub_clean(&path);
        (checkpoints, copied)
    }

    /// A checkpoint became due at a fixed number of rows. With many indexes
    /// those rows changed more index entries than a delta took, so every
    /// checkpoint copied the whole table with its writers waiting.
    ///
    /// The limit counts a possible entry in every tree for each changed row.
    /// So most trees here have entries for a few rows only, and the test does
    /// not spend its time on writing them.
    #[test]
    fn updates_of_a_table_with_twenty_four_index_trees_never_copy_it() {
        updates_never_copy_it(22, 256);
    }

    #[test]
    fn updates_of_a_table_with_thirty_six_index_trees_and_more_memory_never_copy_it() {
        updates_never_copy_it(34, 2_048);
    }

    fn updates_never_copy_it(sparse: usize, mebibytes: u64) {
        let memory = mebibytes * 1024 * 1024;
        // Both versions of an updated row are changed rows: 16,000, enough for
        // the fixed numbers too (12,288, and 14,336 with more memory).
        let (checkpoints, copied) = update_a_table_with_indexes(1, sparse, memory, 8, 8_000);
        assert!(copied.is_empty(), "{copied:?}");
        assert!(checkpoints >= 1, "no checkpoint by volume");
    }

    /// How long the keys are is known after the first delta that was too
    /// large. The ones after it begin in time.
    #[test]
    fn long_index_keys_copy_a_table_once_at_most() {
        // Without that, a checkpoint comes every 6,144 updated rows and copies
        // the table each time: these are enough for two.
        let (checkpoints, copied) =
            update_a_table_with_indexes(2, 0, 256 * 1024 * 1024, 500, 13_000);
        assert!(checkpoints >= 2, "{checkpoints} checkpoints by volume");
        assert!(copied.len() <= 1, "{copied:?}");
    }

    /// A transaction records more changes than it has changed rows. Between
    /// the time that the changes could be enough for a checkpoint and the time
    /// that the rows are, every sample counted all the rows again.
    #[test]
    fn transactions_do_not_count_the_rows_of_a_delta_again_and_again() {
        let dir = tempfile::tempdir().unwrap();
        let options = crate::RedDBOptions::persistent(dir.path().join("counted.rdb"))
            .with_bounded_disk_residency(true)
            .with_memory_budget(256 * 1024 * 1024)
            .with_auto_checkpoint(0);
        let mut rt = crate::RedDBRuntime::with_options(options).unwrap();
        rt.stop_background_tasks_for_test();
        rt.db().store().save_by_deltas_only_for_test();
        let run = |sql: &str| rt.execute_query(sql).map(|_| ()).unwrap();
        run("CREATE TABLE counted (id INTEGER PRIMARY KEY, n INTEGER)");
        let rows = MAINTENANCE_PACED_FROM_ROWS as usize + 1_000;
        for start in (0..rows).step_by(500) {
            let values: Vec<_> = (start..(start + 500).min(rows))
                .map(|id| format!("({id}, 0)"))
                .collect();
            run(&format!(
                "INSERT INTO counted (id, n) VALUES {}",
                values.join(", ")
            ));
        }
        rt.checkpoint().unwrap();

        let store = rt.db().store();
        let manager = store.get_collection("counted").unwrap();
        let counts = || PENDING_ROW_COUNTS.with(|counts| counts.get());
        let before = counts();
        let (mut checkpoints, mut samples, mut updated) = (0, 0, 0);
        let mut pending = store.checkpoint_mutations("counted", &manager);
        while checkpoints == 0 && updated < 12_000 {
            run("BEGIN");
            run(&format!(
                "UPDATE counted SET n = n + 1 WHERE id >= {updated} AND id < {}",
                updated + 50
            ));
            store.reset_delta_sample_clock_for_test();
            run("COMMIT");
            updated += 50;
            let now = store.checkpoint_mutations("counted", &manager);
            checkpoints += usize::from(now < pending);
            samples += usize::from(now >= DELTA_CHECKPOINT_ROWS as u64);
            pending = now;
        }
        let counted = counts() - before;
        assert_eq!(checkpoints, 1, "no checkpoint after {updated} updates");
        assert!(samples >= 20, "{samples} samples could have counted");
        assert!(
            counted <= samples / 2,
            "{samples} samples counted the rows {counted} times"
        );
    }

    #[test]
    fn b129_vector_metadata_paces_at_distinct_row_limit() {
        let dir = tempfile::tempdir().unwrap();
        let name = "pacing_vectors";
        // Make the published base large enough for normal volume handoff.
        const BASE: usize = 80_000 - DELTA_HANDOFF_HEADROOM_LIMIT;
        for metadata in [false, true] {
            let path = dir.path().join(format!("vectors-{metadata}.rdb"));
            let options = crate::RedDBOptions::persistent(&path)
                .with_bounded_disk_residency(true)
                .with_memory_budget(2 * 1024 * 1024 * 1024)
                .with_auto_checkpoint(0);
            let mut rt = crate::RedDBRuntime::with_options(options.clone()).unwrap();
            rt.stop_background_tasks_for_test();
            let store = rt.db().store();
            store.plan_near_checkpoints_for_test();
            store.save_by_deltas_only_for_test();
            store.create_collection(name).unwrap();
            for start in (0..BASE).step_by(512) {
                let rows = (start..(start + 512).min(BASE))
                    .map(|n| {
                        UnifiedEntity::vector(store.next_entity_id(), name, vec![n as f32, 1.0])
                    })
                    .collect();
                store.bulk_insert(name, rows).unwrap();
            }
            rt.checkpoint().unwrap();
            let manager = store.get_collection(name).unwrap();
            let mut added = 0;
            let mut last = None;
            for pending in [
                OFF_LOCK_DELTA_TRIGGER_ROWS,
                DELTA_HANDOFF_HEADROOM_LIMIT - 1,
                DELTA_HANDOFF_HEADROOM_LIMIT,
            ] {
                // Group WAL syncs but exercise the real vector and metadata writes.
                while added < pending {
                    let _publication = store.vault_publication_lock.lock();
                    UnifiedStore::begin_deferred_store_wal_capture();
                    for _ in added..(added + 256).min(pending) {
                        let row = rt.db().vector(name).dense(vec![added as f32, 1.0]);
                        let row = if metadata {
                            row.metadata("kind", "sample")
                        } else {
                            row
                        };
                        last = Some(row.save().unwrap());
                        added += 1;
                    }
                    store
                        .append_deferred_store_wal_actions(
                            UnifiedStore::take_deferred_store_wal_capture(),
                        )
                        .unwrap();
                }
                let revisions = pending as u64 * if metadata { 2 } else { 1 };
                assert_eq!(store.checkpoint_mutations(name, &manager), revisions);
                store.reset_delta_sample_clock_for_test();
                let trigger = store
                    .collection_outgrowing_its_delta()
                    .expect("volume trigger");
                let critical = pending == DELTA_HANDOFF_HEADROOM_LIMIT;
                assert_eq!(trigger.pending_rows, pending);
                assert_eq!(trigger.headroom_critical, critical);
                let handoff = trigger
                    .try_into_volume_delta_handoff(store.clone())
                    .ok()
                    .unwrap();
                let waits = || store.volume_delta_telemetry().handoff_headroom_waits;
                let before = waits();
                // A zero timeout records entry into the real wait without relying on a clock.
                store.pace_in_flight_volume_deltas(
                    |n| n == "unrelated",
                    1,
                    std::time::Duration::ZERO,
                );
                assert_eq!(waits(), before);
                store.pace_in_flight_volume_deltas(|n| n == name, 1, std::time::Duration::ZERO);
                assert_eq!(
                    waits() - before,
                    u64::from(critical),
                    "metadata={metadata}, pending={pending}"
                );
                if metadata && pending == OFF_LOCK_DELTA_TRIGGER_ROWS {
                    // Missing deferred-row coverage must retain the raw-revision wait.
                    let saved = store
                        .checkpoint_versions
                        .write()
                        .get_mut(name)
                        .unwrap()
                        .deferred_rows
                        .take();
                    store.pace_in_flight_volume_deltas(|n| n == name, 1, std::time::Duration::ZERO);
                    assert_eq!(waits() - before, 1);
                    store
                        .checkpoint_versions
                        .write()
                        .get_mut(name)
                        .unwrap()
                        .deferred_rows = saved;
                }
                drop(handoff);
            }
            assert!(rt.graceful_shutdown(false).unwrap().final_checkpoint);
            drop(manager);
            drop(store);
            drop(rt);
            let mut rt = crate::RedDBRuntime::with_options(options).unwrap();
            rt.stop_background_tasks_for_test();
            let store = rt.db().store();
            assert_eq!(store.get_collection(name).unwrap().count(), 80_000);
            assert_eq!(
                store
                    .get_metadata(name, last.unwrap())
                    .is_some_and(|m| m.get("kind").is_some()),
                metadata
            );
            assert!(rt.graceful_shutdown(false).unwrap().final_checkpoint);
            drop(store);
            drop(rt);
            b114b2_assert_scrub_clean(&path);
        }
    }

    #[test]
    fn physical_changes_only_shift_groups_from_first_insert_or_removal() {
        let changes = PrimaryChanges {
            before: (1, [0; 32]),
            after: None,
            replacements: vec![0, 50, 90],
            shifted_from: Some(120),
        };
        assert!(!changes.unchanged(None, 10));
        assert!(changes.unchanged(Some(10), 49));
        assert!(!changes.unchanged(Some(49), 50));
        assert!(changes.unchanged(Some(50), 70));
        assert!(!changes.unchanged(Some(70), 100));
        assert!(changes.unchanged(Some(100), 119));
        assert!(!changes.unchanged(Some(119), 120));
        assert!(!changes.unchanged(Some(120), 160));
    }

    fn record(id: u64, payload_bytes: usize) -> Vec<u8> {
        let mut entity = UnifiedEntity::table_row(
            EntityId::new(id),
            "rows",
            id,
            vec![Value::text("p".repeat(payload_bytes))],
        );
        entity.created_at = 0;
        entity.updated_at = 0;
        UnifiedStore::serialize_entity_record(&entity, None, STORE_VERSION_V11)
    }

    #[test]
    fn row_capacity_eviction_keeps_accepting_exact_wal_images() {
        let mut retained = DurableRows::default();
        let limit = 8 * 1024 * 1024;
        for id in 1..=1025 {
            retained.remember("rows", record(id, 16), limit);
            assert!(retained.rows.len() <= 1024);
            assert!(retained.memory_bytes() <= limit);
        }
        assert!(!retained
            .rows
            .contains_key(&("rows".into(), EntityId::new(1))));
        assert_eq!(
            retained.rows.get(&("rows".into(), EntityId::new(1025))),
            Some(&record(1025, 16))
        );
    }

    #[test]
    fn byte_capacity_and_oversized_images_do_not_disable_later_retention() {
        let mut retained = DurableRows::default();
        let limit = 16 * 1024;
        for id in 1..=200 {
            retained.remember("rows", record(id, 256), limit);
            assert!(retained.memory_bytes() <= limit);
        }
        assert!(retained.rows.len() < 200, "byte pressure must evict images");
        assert_eq!(
            retained.rows.get(&("rows".into(), EntityId::new(200))),
            Some(&record(200, 256))
        );
        let mut oversized = record(201, limit);
        // The entity codec compresses repeated payloads. The retention budget
        // accounts for allocated capacity, so explicitly exceed that allowance.
        oversized.reserve_exact(limit + 1);
        assert!(oversized.capacity() > limit);
        retained.remember("rows", oversized, limit);
        assert!(retained.memory_bytes() <= limit);
        assert!(!retained
            .rows
            .contains_key(&("rows".into(), EntityId::new(201))));
        retained.remember("rows", record(202, 16), limit);
        assert_eq!(
            retained.rows.get(&("rows".into(), EntityId::new(202))),
            Some(&record(202, 16))
        );
    }

    #[test]
    fn unrelated_row_pressure_preserves_earlier_exact_images() {
        let mut retained = DurableRows::default();
        let limit = 8 * 1024 * 1024;
        let expected = record(1, 4096);
        retained.remember("payload", expected.clone(), limit);
        for id in 1..=1100 {
            retained.remember("noise", record(id, 16), limit);
            assert_eq!(
                retained.rows.get(&("payload".into(), EntityId::new(1))),
                Some(&expected),
                "unrelated row pressure discarded the earlier WAL proof"
            );
            assert!(retained.memory_bytes() <= limit);
        }
    }

    #[test]
    fn unrelated_byte_pressure_and_oversized_images_preserve_earlier_proofs() {
        let mut retained = DurableRows::default();
        let limit = 16 * 1024;
        let expected = record(1, 16);
        retained.remember("payload", expected.clone(), limit);
        for id in 1..=200 {
            retained.remember("noise", record(id, 256), limit);
            assert_eq!(
                retained.rows.get(&("payload".into(), EntityId::new(1))),
                Some(&expected)
            );
            assert!(retained.memory_bytes() <= limit);
        }
        let mut oversized = record(201, 16);
        oversized.reserve_exact(limit + 1);
        retained.remember("noise", oversized, limit);
        assert_eq!(
            retained.rows.get(&("payload".into(), EntityId::new(1))),
            Some(&expected)
        );
        assert!(retained.memory_bytes() <= limit);
    }

    #[test]
    fn first_publication_tracker_busy_backoff_hysteresis_and_attempt_cap() {
        let mut tracker = FirstPublicationTracker::default();
        let t0 = 1_000_000u64;

        // First claim succeeds and blocks concurrent callers while in_flight.
        assert_eq!(tracker.try_claim("accounts", t0), Some((0, 0)));
        assert_eq!(tracker.try_claim("accounts", t0), None);
        assert_eq!(tracker.telemetry.asked, 1);

        // Busy misses use bounded exponential backoff: 50, 100, 200, 400, 500, 500 ms
        // and NEVER consume the 2-attempt / 30 s checkpoint execution cap.
        let expected_backoffs = [50u64, 100, 200, 400, 500, 500];
        let mut now = t0;
        for (idx, &expected) in expected_backoffs.iter().enumerate() {
            let (misses, backoff) = tracker.note_busy("accounts", now);
            assert_eq!(misses, (idx + 1) as u32);
            assert_eq!(backoff, expected);
            // Inside the backoff window, no hot spin retries are permitted.
            assert_eq!(tracker.try_claim("accounts", now), None);
            assert_eq!(tracker.try_claim("accounts", now + expected - 1), None);
            // Once backoff expires, exactly one retry claim is granted.
            now += expected;
            assert_eq!(
                tracker.try_claim("accounts", now),
                Some((0, (idx + 1) as u32))
            );
        }
        assert_eq!(tracker.telemetry.busy, expected_backoffs.len() as u64);

        // Starting a real attempt consumes attempt #1 and clears busy backoff.
        assert_eq!(tracker.note_started("accounts", now), 1);
        let after_first = tracker.note_finished("accounts", false);
        assert_eq!(after_first.installed, 0);

        // If the real checkpoint left the table unbacked, the 30 s cooldown
        // still applies before attempt #2.
        assert_eq!(tracker.try_claim("accounts", now + 500), None);
        assert_eq!(
            tracker.try_claim("accounts", now + VOLUME_CHECKPOINT_WARNING_MS - 1),
            None
        );
        let t2 = now + VOLUME_CHECKPOINT_WARNING_MS;
        assert_eq!(tracker.try_claim("accounts", t2), Some((1, 0)));
        assert_eq!(tracker.note_started("accounts", t2), 2);
        let after_second = tracker.note_finished("accounts", true);
        assert_eq!(after_second.installed, 1);

        // After 2 completed attempts, never asks again even after 30 s.
        assert_eq!(
            tracker.try_claim("accounts", t2 + VOLUME_CHECKPOINT_WARNING_MS * 2),
            None
        );
    }

    #[test]
    fn overlapping_staging_first_publication_guards_keep_isolated_watermarks() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("overlapping_guards.rdb");
        let store = UnifiedStore::open_with_config(
            &path,
            UnifiedStoreConfig {
                resident_memory_bytes_max: Some(64 * 1024 * 1024),
                ..UnifiedStoreConfig::default()
            },
        )
        .expect("open store");
        let insert_range = |start: u64, end: u64| {
            let entities: Vec<_> = (start..end)
                .map(|id| {
                    UnifiedEntity::table_row(
                        EntityId::new(id),
                        "items",
                        id,
                        vec![Value::Integer(id as i64)],
                    )
                })
                .collect();
            store.bulk_insert("items", entities).expect("bulk insert");
        };

        insert_range(1, 501);
        let manager = store.get_collection("items").expect("items");
        let guard1 = store.claim_staging_first_publication("items", &manager);

        // Overlapping staging attempt starts after 1,000 more rows commit.
        insert_range(501, 1_501);
        let guard2 = store.claim_staging_first_publication("items", &manager);

        assert_eq!(guard2.changes.take(), Some(Vec::new()));
        let changed: Vec<_> = (501..1_501).map(EntityId::new).collect();
        assert_eq!(guard1.changes.take(), Some(changed));

        // Dropping guard2 must not unregister guard1. One statement may change
        // more rows than the journal holds.
        drop(guard2);
        let end = 1_501 + crate::storage::unified::segment::CHECKPOINT_MUTATIONS_MAX as u64 + 1;
        insert_range(1_501, end);
        assert_eq!(guard1.changes.rows() as u64, end - 1_501);

        drop(guard1);
        assert!(!store.volume_deltas.has_in_flight_staging());
    }

    fn b114b2_incompressible_body(seed: u64) -> String {
        // Deterministic 12 KiB Base64-alphabet payload from 9 KiB of BLAKE3
        // XOF entropy so neither zstd (`NATIVE_COMPRESS_THRESHOLD`) nor LZ4
        // can compress it below `OVERFLOW_THRESHOLD` (6,144 B) and every row
        // spills cleanly to dedicated overflow pages.
        let mut out = [0u8; 9_216];
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"b114b2-body-");
        hasher.update(&seed.to_le_bytes());
        hasher.finalize_xof().fill(&mut out);
        const B64: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
        let mut s = String::with_capacity((out.len() / 3) * 4);
        for tri in out.chunks_exact(3) {
            let n = (u32::from(tri[0]) << 16) | (u32::from(tri[1]) << 8) | u32::from(tri[2]);
            s.push(B64[((n >> 18) & 0x3f) as usize] as char);
            s.push(B64[((n >> 12) & 0x3f) as usize] as char);
            s.push(B64[((n >> 6) & 0x3f) as usize] as char);
            s.push(B64[(n & 0x3f) as usize] as char);
        }
        s
    }

    fn b114b2_open_runtime(path: &std::path::Path) -> crate::RedDBRuntime {
        let mut rt = crate::RedDBRuntime::with_options(
            crate::RedDBOptions::persistent(path.to_owned())
                .with_bounded_disk_residency(true)
                .with_memory_budget(256 * 1024 * 1024)
                .with_durability_mode(crate::api::DurabilityMode::WalDurableGrouped)
                .with_auto_checkpoint(0),
        )
        .expect("open disk runtime");
        rt.stop_background_tasks_for_test();
        rt
    }

    fn b114b2_insert_blobs(rt: &crate::RedDBRuntime, range: std::ops::Range<u64>) {
        let ids: Vec<u64> = range.collect();
        for chunk in ids.chunks(32) {
            let mut sql = String::from("INSERT INTO blobs (id, body) VALUES ");
            for (idx, &id) in chunk.iter().enumerate() {
                if idx > 0 {
                    sql.push_str(", ");
                }
                let body = b114b2_incompressible_body(id);
                sql.push_str(&format!("({id}, '{body}')"));
            }
            rt.execute_query(&sql).expect("insert blobs");
        }
    }

    fn b114b2_assert_scrub_clean(path: &std::path::Path) {
        let report = crate::storage::compact::scrub_paged(path).expect("scrub_paged");
        assert!(
            report.trees.findings.is_empty(),
            "expected 0 scrub tree findings, got {:?}",
            report.trees.findings
        );
        assert_eq!(
            report.unclassified_pages, 0,
            "expected 0 unclassified pages after off-lock overflow prewrite"
        );
    }

    #[test]
    fn b114b2_offlock_overflow_prewrite_attaches_and_reopens_clean() {
        let _whole = super::super::checkpoint_slices::without_slices();
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("b114b2_attach.rdb");

        {
            let rt = b114b2_open_runtime(&path);
            rt.execute_query("CREATE TABLE blobs (id INTEGER PRIMARY KEY, body TEXT)")
                .expect("create table");
            b114b2_insert_blobs(&rt, 1..41);
            rt.checkpoint().expect("seed checkpoint");

            // Insert 600 x 8 KiB incompressible rows (> CHECKPOINT_BATCH_ROWS
            // = 512 and > PREWRITE_MIN_TOTAL_BYTES) to trigger off-lock
            // overflow prewrite + off-lock sync_file_data() + under-lock proof
            // attach.
            b114b2_insert_blobs(&rt, 41..641);
            rt.checkpoint().expect("delta checkpoint");

            let telemetry = rt.db().store().volume_delta_telemetry();
            assert!(
                telemetry.off_lock_overflow_pages_prewritten >= 600,
                "expected >= 600 off-lock prewritten overflow pages, got {:?}",
                telemetry
            );
            assert_eq!(
                telemetry.off_lock_overflow_pages_attached,
                telemetry.off_lock_overflow_pages_prewritten,
                "every prewritten overflow page should attach cleanly when nothing is superseded: {:?}",
                telemetry
            );
            assert_eq!(
                telemetry.off_lock_overflow_pages_reclaimed, 0,
                "expected 0 reclaimed pages on clean attach: {:?}",
                telemetry
            );
            assert_eq!(
                rt.db()
                    .store()
                    .ownership_active_epoch
                    .load(Ordering::Acquire),
                0
            );
            rt.graceful_shutdown(false).expect("shutdown");
        }

        // Verify cold reopen exact data integrity + offline scrub parity.
        {
            let rt = b114b2_open_runtime(&path);
            let cnt = rt
                .execute_query("SELECT COUNT(*) AS c FROM blobs")
                .expect("count")
                .result
                .records[0]
                .get("c")
                .cloned();
            assert_eq!(cnt, Some(Value::Integer(640)));
            for id in [1u64, 40, 41, 320, 640] {
                let body = rt
                    .execute_query(&format!("SELECT body FROM blobs WHERE id = {id}"))
                    .expect("point select")
                    .result
                    .records[0]
                    .get("body")
                    .cloned();
                assert_eq!(body, Some(Value::text(b114b2_incompressible_body(id))));
            }
            rt.graceful_shutdown(false).expect("shutdown");
        }
        b114b2_assert_scrub_clean(&path);
    }

    #[test]
    fn b114b2_superseded_and_registry_reclaimed_prewritten_pages_stay_clean() {
        let _whole = super::super::checkpoint_slices::without_slices();
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("b114b2_reclaim.rdb");

        {
            let rt = b114b2_open_runtime(&path);
            rt.execute_query("CREATE TABLE blobs (id INTEGER PRIMARY KEY, body TEXT)")
                .expect("create table");
            b114b2_insert_blobs(&rt, 1..41);
            rt.checkpoint().expect("seed checkpoint");

            // Case A: prepare off-lock overflow prewrite on 600 rows, then
            // supersede 10 of those rows before flushing the prepared delta.
            b114b2_insert_blobs(&rt, 41..641);
            let store = rt.db().store();
            let prepared = store
                .prepare_paced_primary(16 * 1024 * 1024)
                .expect("prepare_paced_primary")
                .expect("expected prepared sparse delta");
            let prewritten_a = store
                .volume_delta_telemetry()
                .off_lock_overflow_pages_prewritten;
            assert!(prewritten_a >= 600, "prewritten_a={prewritten_a}");
            assert_ne!(store.ownership_active_epoch.load(Ordering::Acquire), 0);

            for id in 50u64..60 {
                let updated = b114b2_incompressible_body(10_000 + id);
                rt.execute_query(&format!(
                    "UPDATE blobs SET body = '{updated}' WHERE id = {id}"
                ))
                .expect("supersede row");
            }
            // Insert 5 extra tail rows after prepare as well.
            b114b2_insert_blobs(&rt, 641..646);

            store
                .persist_checkpoint(
                    false,
                    Some(&prepared),
                    ReaderDeferral::Never,
                    None,
                    &HashMap::new(),
                )
                .expect("flush superseded delta");

            let tel_a = store.volume_delta_telemetry();
            assert!(
                tel_a.off_lock_overflow_pages_attached >= 590,
                "expected >= 590 attached pages: {:?}",
                tel_a
            );
            assert!(
                tel_a.off_lock_overflow_pages_reclaimed >= 10,
                "expected >= 10 superseded prewritten pages reclaimed: {:?}",
                tel_a
            );
            assert_eq!(store.ownership_active_epoch.load(Ordering::Acquire), 0);

            // Case B: prepare off-lock prewrite on another 600 rows, then run
            // an intervening `flush_paged_registry()` (as concurrent DDL does)
            // BEFORE the checkpoint consumes `prepared_b`.
            b114b2_insert_blobs(&rt, 646..1246);
            let prepared_b = store
                .prepare_paced_primary(16 * 1024 * 1024)
                .expect("prepare_b")
                .expect("expected prepared_b");
            let prewritten_b_total = store
                .volume_delta_telemetry()
                .off_lock_overflow_pages_prewritten;
            assert!(prewritten_b_total >= prewritten_a + 600);

            // Intervening registry flush must cleanly reclaim all ready
            // prewritten pages and close the prewrite epoch.
            store.flush_paged_registry().expect("flush_paged_registry");
            let tel_after_ddl = store.volume_delta_telemetry();
            assert_eq!(store.ownership_active_epoch.load(Ordering::Acquire), 0);
            assert!(
                tel_after_ddl.off_lock_overflow_pages_reclaimed
                    >= tel_a.off_lock_overflow_pages_reclaimed + 600,
                "expected flush_paged_registry to reclaim >= 600 prewritten pages: {:?}",
                tel_after_ddl
            );

            // Passing the now-reclaimed `prepared_b` into checkpoint must fall
            // back cleanly without referencing any reclaimed page IDs.
            store
                .persist_checkpoint(
                    false,
                    Some(&prepared_b),
                    ReaderDeferral::Never,
                    None,
                    &HashMap::new(),
                )
                .expect("flush with invalidated prepared_b");
            // One clean follow-up checkpoint lets deferred-reclamation pages
            // return to the freelist with zero active readers.
            rt.checkpoint().expect("final clean checkpoint");
            rt.graceful_shutdown(false).expect("shutdown");
        }

        {
            let rt = b114b2_open_runtime(&path);
            let cnt = rt
                .execute_query("SELECT COUNT(*) AS c FROM blobs")
                .expect("count")
                .result
                .records[0]
                .get("c")
                .cloned();
            assert_eq!(cnt, Some(Value::Integer(1245)));
            for id in 50u64..60 {
                let body = rt
                    .execute_query(&format!("SELECT body FROM blobs WHERE id = {id}"))
                    .expect("verify superseded row")
                    .result
                    .records[0]
                    .get("body")
                    .cloned();
                assert_eq!(
                    body,
                    Some(Value::text(b114b2_incompressible_body(10_000 + id)))
                );
            }
            for id in [41u64, 645, 646, 1245] {
                let body = rt
                    .execute_query(&format!("SELECT body FROM blobs WHERE id = {id}"))
                    .expect("verify tail/fallback row")
                    .result
                    .records[0]
                    .get("body")
                    .cloned();
                assert_eq!(body, Some(Value::text(b114b2_incompressible_body(id))));
            }
            rt.graceful_shutdown(false).expect("shutdown");
        }
        b114b2_assert_scrub_clean(&path);
    }

    /// A new table and a checkpoint that was preparing large rows waited for
    /// each other, and every statement after them, until the server was killed.
    #[test]
    fn a_catalog_change_gets_past_a_checkpoint_that_prepares_large_rows() {
        use std::sync::mpsc;
        let dir = tempfile::tempdir().expect("tempdir");
        let rt = b114b2_open_runtime(&dir.path().join("prepare.rdb"));
        rt.execute_query("CREATE TABLE blobs (id INTEGER PRIMARY KEY, body TEXT)")
            .expect("create table");
        b114b2_insert_blobs(&rt, 1..41);
        rt.checkpoint().expect("first checkpoint");
        b114b2_insert_blobs(&rt, 41..641);
        let store = rt.db().store();
        let (writing, about_to_write) = mpsc::channel();
        let (done, finished) = mpsc::channel();
        // Not scoped: threads that wait for each other would never be joined.
        let (preparing, prepared) = (Arc::clone(&store), done.clone());
        let preparation = std::thread::spawn(move || {
            let _whole = super::super::checkpoint_slices::without_slices();
            let waiting = Arc::clone(&preparing);
            super::super::checkpoint_cold_append::BEFORE_OVERFLOW_PAGES.set(Some(Box::new(
                move || {
                    writing.send(()).unwrap();
                    let epoch = waiting.ownership_active_epoch.load(Ordering::Acquire);
                    while !waiting.volume_deltas.is_prewrite_cancel_requested(epoch) {
                        std::thread::yield_now();
                    }
                },
            )));
            preparing
                .prepare_paced_primary(16 * 1024 * 1024)
                .expect("preparation");
            prepared.send(()).unwrap();
        });
        about_to_write
            .recv_timeout(std::time::Duration::from_secs(60))
            .expect("the checkpoint prepares its large rows");
        let change = std::thread::spawn(move || {
            store.flush_paged_registry().expect("catalog change");
            done.send(()).unwrap();
        });
        for _ in 0..2 {
            finished
                .recv_timeout(std::time::Duration::from_secs(30))
                .expect("the checkpoint and the catalog change wait for each other");
        }
        preparation.join().unwrap();
        change.join().unwrap();
        assert_eq!(
            rt.db()
                .store()
                .ownership_active_epoch
                .load(Ordering::Acquire),
            0
        );
        rt.checkpoint().expect("next checkpoint");
        rt.graceful_shutdown(false).expect("shutdown");
        drop(rt);
        b114b2_assert_scrub_clean(&dir.path().join("prepare.rdb"));
    }

    /// `blobs` with 640 large rows, 600 of them prepared for a checkpoint that
    /// has not begun, and an empty table `fresh`.
    fn with_prepared_large_rows(
        path: &std::path::Path,
    ) -> (crate::RedDBRuntime, Option<super::super::PreparedPrimary>) {
        let rt = b114b2_open_runtime(path);
        rt.execute_query("CREATE TABLE blobs (id INTEGER PRIMARY KEY, body TEXT)")
            .expect("create table");
        rt.execute_query("CREATE TABLE fresh (id INTEGER PRIMARY KEY, n INTEGER)")
            .expect("create table");
        b114b2_insert_blobs(&rt, 1..41);
        rt.checkpoint().expect("first checkpoint");
        b114b2_insert_blobs(&rt, 41..641);
        let store = rt.db().store();
        let prepared = store
            .prepare_paced_primary(16 * 1024 * 1024)
            .expect("preparation");
        assert_ne!(store.ownership_active_epoch.load(Ordering::Acquire), 0);
        (rt, prepared)
    }

    fn assert_saves_and_keeps(rt: crate::RedDBRuntime, path: &std::path::Path, fresh: usize) {
        rt.checkpoint().expect("last checkpoint");
        for (table, rows) in [("blobs", 640), ("fresh", fresh)] {
            let found = rt
                .execute_query(&format!("SELECT id FROM {table}"))
                .expect("read back");
            assert_eq!(found.result.records.len(), rows, "{table}");
        }
        assert_eq!(
            rt.db()
                .store()
                .ownership_active_epoch
                .load(Ordering::Acquire),
            0
        );
        rt.graceful_shutdown(false).expect("shutdown");
        drop(rt);
        b114b2_assert_scrub_clean(path);
    }

    /// It failed with "invalid page ownership epoch".
    #[test]
    fn a_table_is_copied_while_another_checkpoint_has_large_rows_prepared() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("copy.rdb");
        let (rt, prepared) = with_prepared_large_rows(&path);
        let rows: Vec<String> = (0..2_000).map(|id| format!("({id}, {id})")).collect();
        rt.execute_query(&format!(
            "INSERT INTO fresh (id, n) VALUES {}",
            rows.join(", ")
        ))
        .expect("fill the other table");
        let store = rt.db().store();
        let copied = store.paced_primary_telemetry.lock().staged_collections;
        rt.checkpoint().expect("a checkpoint that copies a table");
        assert_eq!(
            store.paced_primary_telemetry.lock().staged_collections,
            copied + 1
        );
        drop((prepared, store));
        assert_saves_and_keeps(rt, &path, 2_000);
    }

    /// It failed with "invalid page ownership epoch" and began again.
    #[test]
    fn a_count_is_built_while_a_checkpoint_has_large_rows_prepared() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("count.rdb");
        let (rt, prepared) = with_prepared_large_rows(&path);
        let store = rt.db().store();
        store.unregister_secondary_index("blobs", "\0reddb/visibility-count-v1");
        store
            .register_count_index_deferred("blobs")
            .expect("ask for a new count");
        let mut build = store
            .start_count_build("blobs")
            .expect("count build")
            .expect("the table has no count");
        while !build.step(&store).expect("count batch") {}
        drop((build, prepared, store));
        assert_saves_and_keeps(rt, &path, 0);
    }

    #[test]
    fn b114b2_crash_recovery_reclaims_unfinished_prewritten_overflow_epoch() {
        let _whole = super::super::checkpoint_slices::without_slices();
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("b114b2_crash.rdb");

        {
            let rt = b114b2_open_runtime(&path);
            rt.execute_query("CREATE TABLE blobs (id INTEGER PRIMARY KEY, body TEXT)")
                .expect("create table");
            b114b2_insert_blobs(&rt, 1..41);
            rt.checkpoint().expect("seed checkpoint");

            b114b2_insert_blobs(&rt, 41..641);
            let store = rt.db().store();
            let _prepared = store
                .prepare_paced_primary(16 * 1024 * 1024)
                .expect("prepare_paced_primary")
                .expect("expected prepared sparse delta");

            let tel = store.volume_delta_telemetry();
            assert!(
                tel.off_lock_overflow_pages_prewritten >= 600,
                "expected >= 600 prewritten overflow pages: {:?}",
                tel
            );
            assert_ne!(
                store.ownership_active_epoch.load(Ordering::Acquire),
                0,
                "prewrite ownership epoch must be active before simulated crash"
            );
            // Drop runtime + prepared WITHOUT calling checkpoint() so the
            // ownership epoch remains unfinished in the WAL (simulated crash
            // right after off-lock prewrite + sync_file_data, before catalog
            // publication).
        }

        // Reopen from disk: recovery must reclaim all uncommitted prewritten
        // overflow reservations and replay all 600 WAL-committed rows cleanly.
        {
            let rt = b114b2_open_runtime(&path);
            let cnt = rt
                .execute_query("SELECT COUNT(*) AS c FROM blobs")
                .expect("count after recovery")
                .result
                .records[0]
                .get("c")
                .cloned();
            assert_eq!(cnt, Some(Value::Integer(640)));
            for id in [1u64, 40, 41, 320, 640] {
                let body = rt
                    .execute_query(&format!("SELECT body FROM blobs WHERE id = {id}"))
                    .expect("verify recovered row")
                    .result
                    .records[0]
                    .get("body")
                    .cloned();
                assert_eq!(body, Some(Value::text(b114b2_incompressible_body(id))));
            }
            rt.checkpoint().expect("post-recovery checkpoint");
            rt.graceful_shutdown(false).expect("shutdown");
        }
        b114b2_assert_scrub_clean(&path);
    }
}
