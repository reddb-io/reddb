//! Bounded physical table-history and aborted-queue reclamation.
use super::*;
use crate::storage::engine::BTreeCursor;
use crate::storage::transaction::SnapshotManager;
use crate::storage::unified::manager::PhysicalScanCursor;
use reddb_engine::storage::secondary_index_read::{SecondaryRangeCursor, SECONDARY_KEY_BYTES_MAX};

/// How many of a checkpoint's rows one hold of the publication fence looks at
/// for versions to remove. About half of them are, after updates.
const CHECKPOINT_ROWS_PER_SLICE: usize = 256;

/// How often the removal before a checkpoint meets a lock that is not free in
/// time, before it leaves the rest to the checkpoint.
const CHECKPOINT_WAITS_MAX: usize = 8;

/// What the removal before a checkpoint did, in row versions. One that met a
/// lock twice counts twice.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct RemovedBeforeCheckpoint {
    pub(crate) removed: usize,
    /// In slices that did not get the publication fence.
    pub(crate) no_fence: usize,
    /// Dead, but a reader walked the disk base.
    pub(crate) walked: usize,
    /// Ended, but a snapshot can still read them.
    pub(crate) still_read: usize,
}

// These generation pins exist only within one fenced tick.
enum ColdInventory {
    Payloads(BTreeCursor),
    Visibility(SecondaryRangeCursor<Pager>),
}

pub(crate) struct MvccReclaimCursor {
    pub(crate) collection: String,
    manager: Arc<SegmentManager>,
    scan: PhysicalScanCursor,
    cold_after: Option<Vec<u8>>,
    cold_is_visibility: Option<bool>,
    cold_finished: bool,
    /// An ordered pass met a row still inside the window: nothing after it
    /// has expired.
    ordered_done: bool,
    /// The collection has used its share of the next checkpoint's delta.
    waits_for_checkpoint: bool,
    invalidated: bool,
    /// What the collection looked like before the pass read any position.
    started_at: CollectionState,
    /// The pass met a version to remove, or one whose creator had not ended.
    unsettled: bool,
    /// The oldest end among the versions the pass had to keep for a reader.
    oldest_kept_end: Option<u64>,
    /// How long the pass held writers back: from the first stripe of the
    /// publication fence that it took. The wait for that one costs them
    /// nothing.
    pub(crate) held: std::time::Duration,
    /// The last tick did not get the fence in time.
    pub(crate) gave_up: bool,
    #[cfg(test)]
    pub(crate) positions: usize,
}

/// Moves with every change of a resident row and with every new disk base.
#[derive(PartialEq, Eq)]
struct CollectionState {
    segments: Vec<(u64, u64)>,
    backing: u64,
}

impl CollectionState {
    fn of(manager: &SegmentManager) -> Self {
        Self {
            segments: manager.checkpoint_revisions(),
            backing: manager.backing_revision(),
        }
    }
}

/// A complete pass that found no version to remove (B-800).
pub(crate) struct CleanPass {
    manager: std::sync::Weak<SegmentManager>,
    state: CollectionState,
    oldest_kept_end: Option<u64>,
}

impl CleanPass {
    /// Whether another pass would find nothing either: the collection is the
    /// same, and every version kept for a reader is still kept for one.
    pub(crate) fn still_holds(
        &self,
        manager: &Arc<SegmentManager>,
        cutoff: impl FnOnce() -> Option<u64>,
    ) -> bool {
        std::ptr::eq(self.manager.as_ptr(), Arc::as_ptr(manager))
            && self.state == CollectionState::of(manager)
            && self
                .oldest_kept_end
                .is_none_or(|end| cutoff().is_some_and(|cutoff| end >= cutoff))
    }
}

impl MvccReclaimCursor {
    /// What the next pass may rely on, if this one ended with nothing to do.
    pub(crate) fn clean_pass(self) -> Option<CleanPass> {
        (self.visited_every_position() && !self.unsettled).then(|| CleanPass {
            manager: Arc::downgrade(&self.manager),
            state: self.started_at,
            oldest_kept_end: self.oldest_kept_end,
        })
    }

    /// Whether this version can go now. If not, notes when that can change
    /// without a change of the collection.
    fn inspect(&mut self, snapshots: &SnapshotManager, cutoff: u64, xmin: u64, xmax: u64) -> bool {
        // Asked first: a creator that rolls back in between is then seen as
        // open or as aborted, never as neither.
        let creator_open = xmin != 0 && snapshots.is_active(xmin);
        if reclaimable(snapshots, cutoff, xmin, xmax) {
            return true;
        }
        self.unsettled |= creator_open;
        if xmax != 0 && xmax >= cutoff {
            self.oldest_kept_end = Some(self.oldest_kept_end.map_or(xmax, |end| end.min(xmax)));
        }
        false
    }

    pub(crate) fn finished(&self) -> bool {
        self.invalidated
            || self.ordered_done
            || self.waits_for_checkpoint
            || (self.scan.finished() && self.cold_finished)
    }

    /// Whether the pass ended because the collection used up its share.
    pub(crate) fn waits_for_checkpoint(&self) -> bool {
        self.waits_for_checkpoint
    }

    /// Whether the pass ended because nothing was left to visit.
    pub(crate) fn visited_every_position(&self) -> bool {
        !self.invalidated && self.scan.finished() && self.cold_finished
    }

    /// Whether an ordered tick will read the disk base: only then is every
    /// candidate it returns a row it read as expired.
    pub(crate) fn reads_the_base_in_order(&self) -> bool {
        !self.invalidated && !self.cold_finished && self.manager.has_backing()
    }

    /// Whether the pass went on to the resident rows, whose positions are all
    /// listed whatever their age.
    pub(crate) fn followed_into_resident_rows(&self) -> bool {
        self.cold_finished
    }

    /// Where an ordered pass ended: the last row of the base it read as
    /// expired or already removed.
    pub(crate) fn ordered_position(&self) -> Option<Vec<u8>> {
        self.ordered_done.then(|| self.cold_after.clone()).flatten()
    }

    /// Starts the pass after `key` instead of at the first row of the base.
    pub(crate) fn resume_after(&mut self, key: Vec<u8>) {
        self.cold_after = Some(key);
    }
}

/// How long a maintenance tick waits for the publication fence.
const MAINTENANCE_FENCE_WAIT: std::time::Duration = std::time::Duration::from_millis(50);

/// How long a maintenance removal waits for a walk of the collection's disk
/// base. It holds the publication fence meanwhile, and readers of the
/// collection queue behind it.
pub(super) const MAINTENANCE_WALK_WAIT: std::time::Duration = std::time::Duration::from_millis(5);

/// Maximum wall-clock duration a single `maintenance_fence` acquisition inside
/// `reclaim_mvcc_tick_with` may hold `vault_publication_lock` before flushing
/// its slice, handing the lock off fairly (`unlock_fair`), and yielding to
/// waiting foreground writers (`B-102`).
const RECLAIM_FENCE_SLICE_MAX: std::time::Duration = std::time::Duration::from_millis(2);
/// Maximum cumulative wall-clock budget for multi-slice resumption within one
/// `reclaim_mvcc_tick_with` call (stays within the 15 ms maintenance burst cap).
const RECLAIM_TOTAL_SLICE_WALL_MAX: std::time::Duration = std::time::Duration::from_millis(12);
/// Inspect at least this many positions per slice before checking elapsed slice
/// time, and re-check every `RECLAIM_SLICE_CHECK_STRIDE` positions to avoid
/// per-row clock overhead while bounding lock holds on cold B-tree scans.
const RECLAIM_SLICE_CHECK_STRIDE: usize = 64;
/// Maximum dead versions deleted under a single `maintenance_fence` slice so
/// `delete_batch_between_walks` cannot stretch a fence hold while idle bursts
/// still drain up to the full `reclaim_budget` across consecutive slices.
const RECLAIM_DELETE_BATCH_MAX: usize = 64;

/// How much one call may do. A slice is the time of one fence, for which a
/// statement can have to wait.
#[derive(Clone, Copy, Debug)]
pub(crate) struct ReclaimSlices {
    pub(crate) slices: usize,
    /// Dead versions deleted in a slice.
    pub(crate) rows: usize,
    /// After this long a slice looks for no more of them.
    pub(crate) time: std::time::Duration,
}

impl ReclaimSlices {
    pub(crate) const ALL: Self = Self {
        slices: usize::MAX,
        rows: RECLAIM_DELETE_BATCH_MAX,
        time: RECLAIM_FENCE_SLICE_MAX,
    };
    pub(crate) const ONE: Self = Self {
        slices: 1,
        ..Self::ALL
    };
    /// On a busy machine every wait adds to those of the statements before.
    pub(crate) const BUSY: Self = Self {
        slices: 1,
        rows: 16,
        time: std::time::Duration::from_micros(500),
    };
}

#[cfg(test)]
mod slice_test_hooks {
    use std::cell::{Cell, RefCell};

    thread_local! {
        pub(super) static SLICE_MAX_ROWS_OVERRIDE: Cell<usize> = const { Cell::new(0) };
        pub(super) static SLICE_COUNT: Cell<u64> = const { Cell::new(0) };
        pub(super) static MAX_SLICE_HOLD_US: Cell<u64> = const { Cell::new(0) };
        pub(super) static BETWEEN_SLICES: RefCell<Option<Box<dyn FnMut(usize)>>> =
            const { RefCell::new(None) };
    }

    pub(super) fn reset() {
        SLICE_MAX_ROWS_OVERRIDE.with(|c| c.set(0));
        SLICE_COUNT.with(|c| c.set(0));
        MAX_SLICE_HOLD_US.with(|c| c.set(0));
        BETWEEN_SLICES.with(|c| *c.borrow_mut() = None);
    }

    pub(super) fn record_slice(hold_us: u64) {
        SLICE_COUNT.with(|c| c.set(c.get().saturating_add(1)));
        MAX_SLICE_HOLD_US.with(|c| c.set(c.get().max(hold_us)));
    }

    pub(super) fn run_between_slices(completed_slices: usize) {
        let cb = BETWEEN_SLICES.with(|cell| cell.borrow_mut().take());
        if let Some(mut f) = cb {
            f(completed_slices);
            BETWEEN_SLICES.with(|cell| *cell.borrow_mut() = Some(f));
        }
    }
}

impl UnifiedStore {
    pub(crate) fn mvcc_reclaim_cursor(&self, collection: String) -> Option<MvccReclaimCursor> {
        let manager = self.get_collection(&collection)?;
        let started_at = CollectionState::of(&manager);
        let scan = manager.physical_scan_cursor();
        Some(MvccReclaimCursor {
            collection,
            manager,
            scan,
            cold_after: None,
            cold_is_visibility: None,
            cold_finished: false,
            ordered_done: false,
            waits_for_checkpoint: false,
            invalidated: false,
            started_at,
            unsettled: false,
            oldest_kept_end: None,
            held: std::time::Duration::ZERO,
            gave_up: false,
            #[cfg(test)]
            positions: 0,
        })
    }

    /// Inventory at most `budget` physical positions for retention. The caller
    /// must recheck the current row and retention predicate before deletion.
    /// The publication fence for one background maintenance tick.
    ///
    /// A tick that only tried the fence lost to foreground statements almost
    /// every time on a busy node: retention and version reclaim stopped while
    /// the load lasted and their backlog grew without bound. A short wait is
    /// enough to take a turn between statements; a checkpoint holding the
    /// fence for longer still makes the tick give up until the next one.
    fn maintenance_fence(&self) -> Option<super::publication_fence::PublicationFenceGuard<'_>> {
        self.vault_publication_lock
            .try_lock_for(MAINTENANCE_FENCE_WAIT)
    }

    /// [`Self::retention_scan_tick`] for a collection whose rows expire in the
    /// order of their ids: an insert-only ledger kept by its insertion time.
    ///
    /// The general inventory visits every position of the collection, pass
    /// after pass, because an expired row can be anywhere. A ledger of 800,000
    /// rows that loses 80 a minute was walked from end to end every few
    /// minutes for them, through a page cache far smaller than the ledger.
    /// Here the first row on disk still inside the window ends the pass: every
    /// later id, on disk or resident, was inserted later.
    ///
    /// A clock that stepped can leave an expired row behind a live one. Reads
    /// hide it at once; the caller's periodic pass over every position
    /// removes it.
    pub(crate) fn retention_scan_ordered_tick(
        &self,
        cursor: &mut MvccReclaimCursor,
        budget: usize,
        expired: &dyn Fn(&UnifiedEntity) -> bool,
    ) -> Result<(Vec<EntityId>, usize), StoreError> {
        let mut ids = Vec::new();
        let mut work_left = budget;
        {
            let Some(_publication) = self.maintenance_fence() else {
                return Ok((Vec::new(), 0));
            };
            let Some(manager) = self.get_collection(&cursor.collection) else {
                cursor.invalidated = true;
                return Ok((Vec::new(), 0));
            };
            if !Arc::ptr_eq(&manager, &cursor.manager) {
                cursor.invalidated = true;
                return Ok((Vec::new(), 0));
            }
            if !manager.has_backing() || cursor.cold_finished {
                // Nothing on disk to go by: every resident position is inspected.
                return self.retention_scan_tick(cursor, budget);
            }
            let tree = self
                .btree_indices
                .read()
                .get(&cursor.collection)
                .cloned()
                .ok_or_else(|| {
                    StoreError::Serialization("retention base has no published tree".into())
                })?;
            let start = match cursor.cold_after.as_deref() {
                Some(after) => {
                    let raw: [u8; 8] = after.try_into().map_err(|_| {
                        StoreError::Serialization("invalid retention cursor identity".into())
                    })?;
                    u64::from_be_bytes(raw).saturating_add(1).to_be_bytes()
                }
                None => 0_u64.to_be_bytes(),
            };
            let mut native = tree
                .cursor_seek(&start)
                .map_err(|e| StoreError::Io(std::io::Error::other(e.to_string())))?;
            while work_left > 0 {
                let Some(key) = native
                    .peek_key()
                    .map_err(|e| StoreError::Io(std::io::Error::other(e.to_string())))?
                else {
                    cursor.cold_finished = true;
                    break;
                };
                work_left -= 1;
                let raw: [u8; 8] = key.as_slice().try_into().map_err(|_| {
                    StoreError::Serialization("invalid retention physical identity".into())
                })?;
                let id = EntityId::new(u64::from_be_bytes(raw));
                // A removal stays in the base until the next checkpoint. Its
                // record is passed over without being read.
                if manager.backing_row_is_removed(id) {
                    native
                        .skip_next()
                        .map_err(|e| StoreError::Io(std::io::Error::other(e.to_string())))?;
                    cursor.cold_after = Some(key);
                    continue;
                }
                let Some((_, value)) = native
                    .next()
                    .map_err(|e| StoreError::Io(std::io::Error::other(e.to_string())))?
                else {
                    cursor.cold_finished = true;
                    break;
                };
                let (entity, _) = Self::deserialize_entity_record(&value, self.format_version())?;
                // An event already removed stays in the base until its
                // version is reclaimed. It is not a candidate again, and it
                // does not end the pass: it was written before any live one.
                if entity.xmax != 0 {
                    cursor.cold_after = Some(key);
                    continue;
                }
                if !expired(&entity) {
                    cursor.ordered_done = true;
                    break;
                }
                cursor.cold_after = Some(key);
                ids.push(id);
            }
            if cursor.ordered_done || !cursor.cold_finished {
                return Ok((ids, budget - work_left));
            }
        }
        // The whole base has expired, so resident rows may have too.
        let (resident, scanned) = self.retention_scan_tick(cursor, work_left)?;
        ids.extend(resident);
        ids.sort_unstable();
        ids.dedup();
        Ok((ids, budget - work_left + scanned))
    }

    pub(crate) fn retention_scan_tick(
        &self,
        cursor: &mut MvccReclaimCursor,
        budget: usize,
    ) -> Result<(Vec<EntityId>, usize), StoreError> {
        let Some(_publication) = self.maintenance_fence() else {
            return Ok((Vec::new(), 0));
        };
        let Some(manager) = self.get_collection(&cursor.collection) else {
            cursor.invalidated = true;
            return Ok((Vec::new(), 0));
        };
        if !Arc::ptr_eq(&manager, &cursor.manager) {
            cursor.invalidated = true;
            return Ok((Vec::new(), 0));
        }
        let mut work_left = budget;
        let mut ids = Vec::with_capacity(budget.min(128));
        while work_left > 0 && !cursor.scan.finished() {
            ids.extend(manager.physical_scan_batch(&mut cursor.scan, &mut work_left));
        }
        if !manager.has_backing() {
            cursor.cold_finished = true;
        }
        if work_left > 0 && !cursor.cold_finished {
            let tree = self
                .btree_indices
                .read()
                .get(&cursor.collection)
                .cloned()
                .ok_or_else(|| {
                    StoreError::Serialization("retention base has no published tree".into())
                })?;
            let start = match cursor.cold_after.as_deref() {
                Some(after) => {
                    let raw: [u8; 8] = after.try_into().map_err(|_| {
                        StoreError::Serialization("invalid retention cursor identity".into())
                    })?;
                    let Some(next) = u64::from_be_bytes(raw).checked_add(1) else {
                        cursor.cold_finished = true;
                        ids.sort_unstable();
                        ids.dedup();
                        return Ok((ids, budget - work_left));
                    };
                    next.to_be_bytes()
                }
                None => 0_u64.to_be_bytes(),
            };
            let mut native = tree
                .cursor_seek(&start)
                .map_err(|e| StoreError::Io(std::io::Error::other(e.to_string())))?;
            while work_left > 0 {
                let Some(key) = native
                    .peek_key()
                    .map_err(|e| StoreError::Io(std::io::Error::other(e.to_string())))?
                else {
                    cursor.cold_finished = true;
                    break;
                };
                let raw: [u8; 8] = key.as_slice().try_into().map_err(|_| {
                    StoreError::Serialization("invalid retention physical identity".into())
                })?;
                native
                    .skip_next()
                    .map_err(|e| StoreError::Io(std::io::Error::other(e.to_string())))?;
                cursor.cold_after = Some(key);
                ids.push(EntityId::new(u64::from_be_bytes(raw)));
                work_left -= 1;
            }
        }
        ids.sort_unstable();
        ids.dedup();
        Ok((ids, budget - work_left))
    }

    /// A busy checkpoint leaves the cursor untouched. Work is bounded by
    /// inspected positions, reclaimed versions and decoded bytes. Generation
    /// pins never survive the tick and force unrelated appends to copy history.
    pub(crate) fn reclaim_mvcc_tick(
        &self,
        cursor: &mut MvccReclaimCursor,
        snapshots: &SnapshotManager,
        cutoff: u64,
        scan_budget: usize,
        reclaim_budget: usize,
    ) -> Result<usize, StoreError> {
        self.reclaim_mvcc_tick_with(
            cursor,
            snapshots,
            |_| Ok(cutoff),
            scan_budget,
            reclaim_budget,
            ReclaimSlices::ALL,
        )
    }

    /// Resolves the collection's cutoff inside each `maintenance_fence` slice,
    /// so a retention or snapshot-horizon decision cannot race a concurrent
    /// change of policy or a newly opened reader snapshot.
    ///
    /// To prevent multi-thousand-row background scans from stalling foreground
    /// writers behind `vault_publication_lock`, work is sliced into bounded
    /// lock-hold intervals (`limits.time`, `limits.rows` deletions
    /// per slice). Each slice flushes its own validated deletions,
    /// drops all generation pins, and releases the fence with `unlock_fair`
    /// before yielding. When no writer contends for the fence, subsequent slices
    /// resume immediately via `try_lock` so idle dead-version drains retain full
    /// throughput; when a writer claims the fence, the tick returns cleanly with
    /// exact cursor position preserved (`B-102`).
    pub(crate) fn reclaim_mvcc_tick_with(
        &self,
        cursor: &mut MvccReclaimCursor,
        snapshots: &SnapshotManager,
        mut cutoff: impl FnMut(&str) -> Result<u64, StoreError>,
        scan_budget: usize,
        reclaim_budget: usize,
        limits: ReclaimSlices,
    ) -> Result<usize, StoreError> {
        let tick_started = std::time::Instant::now();
        let read_limit = self.mvcc_reclaim_read_limit();
        let mut decoded_bytes = 0_usize;
        let mut scan_left = scan_budget;
        let mut reclaim_left = reclaim_budget;
        let mut total_reclaimed = 0_usize;
        let mut slice_index = 0_usize;
        cursor.gave_up = false;

        while scan_left > 0 && reclaim_left > 0 && decoded_bytes < read_limit && !cursor.finished()
        {
            if slice_index > 0 {
                if slice_index >= limits.slices
                    || tick_started.elapsed() >= RECLAIM_TOTAL_SLICE_WALL_MAX
                {
                    break;
                }
                std::thread::yield_now();
            }
            let mut since = None;
            let Some(publication) = (if slice_index == 0 {
                self.vault_publication_lock
                    .try_lock_for_since(MAINTENANCE_FENCE_WAIT, &mut since)
            } else {
                self.vault_publication_lock.try_lock()
            }) else {
                cursor.held += since.map_or(std::time::Duration::ZERO, |at| at.elapsed());
                cursor.gave_up = slice_index == 0;
                break;
            };
            slice_index += 1;
            let slice_started = std::time::Instant::now();
            #[cfg(test)]
            let test_slice_max_rows = slice_test_hooks::SLICE_MAX_ROWS_OVERRIDE.with(|c| c.get());
            #[cfg(not(test))]
            let test_slice_max_rows = 0usize;

            let Some(manager) = self.get_collection(&cursor.collection) else {
                cursor.invalidated = true;
                publication.unlock_fair();
                break;
            };
            if !Arc::ptr_eq(&manager, &cursor.manager) {
                cursor.invalidated = true;
                publication.unlock_fair();
                break;
            }
            let allowance = self.maintenance_allowance_up_to(&cursor.collection, limits.rows);
            if allowance == 0 {
                // The pass ends here: the caller moves on to the next collection
                // and comes back to this one after the checkpoint.
                cursor.waits_for_checkpoint = true;
                publication.unlock_fair();
                break;
            }
            let slice_reclaim_budget = reclaim_left.min(allowance).min(limits.rows);
            let slice_cutoff = match cutoff(&cursor.collection) {
                Ok(c) => c,
                Err(err) => {
                    publication.unlock_fair();
                    return Err(err);
                }
            };
            let mut slice_scanned = 0_usize;
            let mut slice_budget_hit = false;
            let mut reclaim = Vec::with_capacity(slice_reclaim_budget);

            while scan_left > 0 && reclaim.len() < slice_reclaim_budget && !cursor.scan.finished() {
                let stride = if test_slice_max_rows > 0 {
                    test_slice_max_rows.saturating_sub(slice_scanned)
                } else {
                    RECLAIM_SLICE_CHECK_STRIDE
                };
                if stride == 0 {
                    slice_budget_hit = true;
                    break;
                }
                let work = scan_left
                    .min(slice_reclaim_budget - reclaim.len())
                    .min(stride);
                let mut work_left = work;
                let ids = manager.physical_scan_batch(&mut cursor.scan, &mut work_left);
                let batch_scanned = work - work_left;
                scan_left -= batch_scanned;
                slice_scanned += batch_scanned;
                manager.for_each_id(&ids, |_, entity| {
                    if matches!(
                        entity.kind,
                        EntityKind::TableRow { .. } | EntityKind::QueueMessage { .. }
                    ) && cursor.inspect(snapshots, slice_cutoff, entity.xmin, entity.xmax)
                    {
                        reclaim.push(entity.id);
                    }
                });
                if (test_slice_max_rows > 0 && slice_scanned >= test_slice_max_rows)
                    || (slice_scanned >= RECLAIM_SLICE_CHECK_STRIDE
                        && slice_started.elapsed() >= limits.time)
                {
                    slice_budget_hit = true;
                    break;
                }
            }
            if !manager.has_backing() {
                cursor.cold_finished = true;
            }
            if !slice_budget_hit
                && scan_left > 0
                && reclaim.len() < slice_reclaim_budget
                && decoded_bytes < read_limit
                && !cursor.cold_finished
            {
                let previous_visibility = cursor.cold_is_visibility;
                let after = (previous_visibility == Some(true))
                    .then_some(cursor.cold_after.as_deref())
                    .flatten();
                let mut inventory = if let Some(index) =
                    self.count_visibility_cursor(&cursor.collection, &manager, after)?
                {
                    cursor.cold_is_visibility = Some(true);
                    ColdInventory::Visibility(index)
                } else {
                    let after = (previous_visibility == Some(false))
                        .then_some(cursor.cold_after.as_deref())
                        .flatten();
                    let tree = self
                        .btree_indices
                        .read()
                        .get(&cursor.collection)
                        .cloned()
                        .ok_or_else(|| {
                            StoreError::Serialization("native GC base has no published tree".into())
                        })?;
                    let mut native = tree
                        .cursor_seek(after.unwrap_or_default())
                        .map_err(|e| StoreError::Io(std::io::Error::other(e.to_string())))?;
                    if let Some(after) = after {
                        if native
                            .peek_key()
                            .map_err(|e| StoreError::Io(std::io::Error::other(e.to_string())))?
                            .as_deref()
                            == Some(after)
                        {
                            native.skip_next().map_err(|e| {
                                StoreError::Io(std::io::Error::other(e.to_string()))
                            })?;
                        }
                    }
                    cursor.cold_is_visibility = Some(false);
                    ColdInventory::Payloads(native)
                };
                let mut projection = [0; SECONDARY_KEY_BYTES_MAX];
                while scan_left > 0
                    && reclaim.len() < slice_reclaim_budget
                    && decoded_bytes < read_limit
                {
                    if test_slice_max_rows > 0 && slice_scanned >= test_slice_max_rows {
                        break;
                    }
                    scan_left -= 1;
                    slice_scanned += 1;
                    let (id, candidate) = match &mut inventory {
                        ColdInventory::Payloads(native) => {
                            let Some(key) = native.peek_key().map_err(|e| {
                                StoreError::Io(std::io::Error::other(e.to_string()))
                            })?
                            else {
                                cursor.cold_finished = true;
                                break;
                            };
                            let raw: [u8; 8] = key.as_slice().try_into().map_err(|_| {
                                StoreError::Serialization("invalid GC physical identity".into())
                            })?;
                            native.skip_next().map_err(|e| {
                                StoreError::Io(std::io::Error::other(e.to_string()))
                            })?;
                            cursor.cold_after = Some(key);
                            (EntityId::new(u64::from_be_bytes(raw)), true)
                        }
                        ColdInventory::Visibility(index) => {
                            let Some((length, id)) = index.next_posting(&mut projection)? else {
                                cursor.cold_finished = true;
                                break;
                            };
                            if length != 17 || projection[16] > 1 {
                                return Err(StoreError::Serialization(
                                    "invalid GC visibility projection".into(),
                                ));
                            }
                            let position = cursor
                                .cold_after
                                .get_or_insert_with(|| Vec::with_capacity(25));
                            position.clear();
                            position.extend_from_slice(&projection[..length]);
                            position.extend_from_slice(&id.raw().to_be_bytes());
                            let xmin = u64::from_be_bytes(
                                projection[..8].try_into().expect("eight-byte xmin"),
                            );
                            let xmax = u64::from_be_bytes(
                                projection[8..16].try_into().expect("eight-byte xmax"),
                            );
                            (id, cursor.inspect(snapshots, slice_cutoff, xmin, xmax))
                        }
                    };
                    if candidate {
                        // Positions inventory a possibly superseded generation. Only
                        // the current base/overlay can authorize physical reclamation.
                        if let Some(entity) = manager.try_get(id, read_limit)? {
                            decoded_bytes = decoded_bytes.saturating_add(
                                crate::storage::unified::memory_size::entity_bytes(&entity),
                            );
                            if matches!(
                                entity.kind,
                                EntityKind::TableRow { .. } | EntityKind::QueueMessage { .. }
                            ) && cursor.inspect(
                                snapshots,
                                slice_cutoff,
                                entity.xmin,
                                entity.xmax,
                            ) {
                                reclaim.push(id);
                            }
                        }
                        if slice_started.elapsed() >= limits.time {
                            break;
                        }
                    } else if slice_scanned >= RECLAIM_SLICE_CHECK_STRIDE
                        && slice_scanned.is_multiple_of(RECLAIM_SLICE_CHECK_STRIDE)
                        && slice_started.elapsed() >= limits.time
                    {
                        break;
                    }
                }
            } // Release primary and visibility generation pins before publication.

            #[cfg(test)]
            {
                cursor.positions += slice_scanned;
            }
            if !reclaim.is_empty() {
                // A removal may have to wait for a reader of the disk base.
                cursor.unsettled = true;
                reclaim.sort_unstable();
                reclaim.dedup();
                let before = self.mutations_since_checkpoint(&cursor.collection);
                let reclaimed = self
                    .delete_batch_between_walks(&cursor.collection, &reclaim)?
                    .len();
                self.charge_maintenance(&cursor.collection, reclaimed, before);
                total_reclaimed = total_reclaimed.saturating_add(reclaimed);
                reclaim_left = reclaim_left.saturating_sub(reclaimed);
            }

            #[cfg(test)]
            slice_test_hooks::record_slice(slice_started.elapsed().as_micros() as u64);

            // Fair handoff: if any foreground writer is parked on
            // `vault_publication_lock`, hand ownership directly to it instead
            // of allowing the next slice's `try_lock` to barge ahead.
            publication.unlock_fair();
            cursor.held += since.unwrap_or(slice_started).elapsed();
            #[cfg(test)]
            slice_test_hooks::run_between_slices(slice_index);
        }

        Ok(total_reclaimed)
    }

    /// Removes the versions no read can reach any more from the rows that the
    /// next checkpoint of `collection` writes.
    ///
    /// An `UPDATE` leaves the version it replaced. Written with the mark of
    /// its end, it costs its leaf and its index entries once now and once more
    /// when it is removed. Removed first, one checkpoint does both. The rows
    /// are in the checkpoint's list already, so this doesn't make it longer.
    pub(crate) fn remove_dead_versions_before_checkpoint(
        &self,
        collection: &str,
        snapshots: &SnapshotManager,
        mut cutoff: impl FnMut(&str) -> Result<u64, StoreError>,
    ) -> Result<RemovedBeforeCheckpoint, StoreError> {
        let collection = Self::canonical_collection(collection);
        let Some(manager) = self.get_collection(collection) else {
            return Ok(RemovedBeforeCheckpoint::default());
        };
        let changed = self
            .checkpoint_versions
            .read()
            .get(collection)
            .and_then(|version| manager.checkpoint_mutations_since(&version.segments));
        let changed = changed.unwrap_or_default();
        let mut slices: std::collections::VecDeque<_> =
            changed.chunks(CHECKPOINT_ROWS_PER_SLICE).collect();
        let mut waits_left = CHECKPOINT_WAITS_MAX;
        let mut done = RemovedBeforeCheckpoint::default();
        while let Some(ids) = slices.pop_front() {
            // A slice that met a lock comes again after the others.
            let mut later = |left: &mut usize, rows: usize| {
                *left += rows;
                slices.push_back(ids);
                waits_left -= 1;
                waits_left > 0
            };
            let Some(publication) = self.maintenance_fence() else {
                if later(&mut done.no_fence, ids.len()) {
                    continue;
                }
                break;
            };
            if !self
                .get_collection(collection)
                .is_some_and(|current| Arc::ptr_eq(&current, &manager))
            {
                break;
            }
            let cutoff = cutoff(collection)?;
            let mut dead = Vec::new();
            manager.for_each_id(ids, |_, entity| {
                if !matches!(entity.kind, EntityKind::TableRow { .. }) {
                    return;
                }
                if reclaimable(snapshots, cutoff, entity.xmin, entity.xmax) {
                    dead.push(entity.id);
                } else if entity.xmax != 0 {
                    done.still_read += 1;
                }
            });
            let mut deleted = 0;
            if !dead.is_empty() {
                let before = self.mutations_since_checkpoint(collection);
                deleted = self.delete_batch_between_walks(collection, &dead)?.len();
                self.charge_maintenance(collection, deleted, before);
                done.removed += deleted;
            }
            publication.unlock_fair();
            if deleted < dead.len() && !later(&mut done.walked, dead.len() - deleted) {
                break;
            }
        }
        Ok(done)
    }

    pub(crate) fn mvcc_reclaim_read_limit(&self) -> usize {
        usize::try_from(self.config.resident_memory_bytes_max.unwrap_or(0) / 8)
            .unwrap_or(usize::MAX)
            .clamp(16 * 1024, 16 * 1024 * 1024)
    }
}

fn reclaimable(snapshots: &SnapshotManager, cutoff: u64, xmin: u64, xmax: u64) -> bool {
    (xmin != 0 && snapshots.is_aborted(xmin))
        || (xmax != 0 && xmax < cutoff && !snapshots.is_aborted(xmax))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{RedDBOptions, RedDBRuntime};

    #[test]
    fn cold_gc_rechecks_overlays_and_preserves_active_creators() {
        for projected in [false, true] {
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("gc.rdb");
            let mut config = UnifiedStoreConfig::default().with_page_cache_slots(8);
            config.resident_memory_bytes_max = Some(4 * 1024 * 1024);
            let store = UnifiedStore::open_with_config(&path, config.clone()).unwrap();
            store.create_collection("rows").unwrap();
            if projected {
                store.register_count_index("rows").unwrap();
            }
            let snapshots = SnapshotManager::new();
            let active = snapshots.begin();
            let aborted = snapshots.begin();
            snapshots.rollback(aborted);
            for id in 1..=5 {
                let mut entity = UnifiedEntity::table_row(
                    EntityId::new(id),
                    "rows",
                    id,
                    vec![Value::Integer(id as i64)],
                );
                match id {
                    1 | 2 | 5 => entity.xmax = 5,
                    3 => entity.xmin = active,
                    4 => entity.xmin = aborted,
                    _ => unreachable!(),
                }
                store.insert("rows", entity).unwrap();
            }
            store.persist().unwrap();
            let manager = store.get_collection("rows").unwrap();
            assert!(manager.has_backing());
            let mut revived = manager
                .try_get(EntityId::new(2), usize::MAX)
                .unwrap()
                .unwrap();
            revived.xmax = 0;
            manager.update(revived).unwrap();
            let mut cursor = store.mvcc_reclaim_cursor("rows".into()).unwrap();
            let mut reclaimed = 0;
            for _ in 0..32 {
                let tick = store
                    .reclaim_mvcc_tick(&mut cursor, &snapshots, 10, 1, 1)
                    .unwrap();
                assert!(tick <= 1);
                reclaimed += tick;
                if cursor.finished() {
                    break;
                }
            }
            assert!(cursor.finished());
            assert_eq!(reclaimed, 3);
            assert!(cursor.clean_pass().is_none(), "it removed versions");
            assert!(manager
                .try_get(EntityId::new(1), usize::MAX)
                .unwrap()
                .is_none());
            assert!(manager
                .try_get(EntityId::new(4), usize::MAX)
                .unwrap()
                .is_none());
            assert!(
                manager
                    .try_get(EntityId::new(5), usize::MAX)
                    .unwrap()
                    .is_none(),
                "resume must preserve IDs sharing the same projected XIDs"
            );
            for id in [2, 3] {
                assert!(manager
                    .try_get(EntityId::new(id), usize::MAX)
                    .unwrap()
                    .is_some());
            }
            let pass = |cutoff: u64| {
                let mut cursor = store.mvcc_reclaim_cursor("rows".into()).unwrap();
                let mut reclaimed = 0;
                while !cursor.finished() {
                    reclaimed += store
                        .reclaim_mvcc_tick(&mut cursor, &snapshots, cutoff, 1_000, 100)
                        .unwrap();
                }
                (reclaimed, cursor.clean_pass())
            };
            let (reclaimed, clean) = pass(10);
            assert_eq!(reclaimed, 0);
            assert!(clean.is_none(), "the creator of row 3 can still roll back");
            store.persist().unwrap();
            drop(manager);
            drop(store);
            let reopened = UnifiedStore::open_with_config(&path, config).unwrap();
            assert_eq!(reopened.get_collection("rows").unwrap().count(), 2);
        }
    }

    /// A pass that found nothing counts until something can be found (B-800).
    #[test]
    fn a_clean_pass_holds_until_a_version_can_go() {
        for (saved, projected) in [(false, false), (true, false), (true, true)] {
            let what = format!("saved: {saved}, projected: {projected}");
            let directory = tempfile::tempdir().unwrap();
            let mut config = UnifiedStoreConfig::default().with_page_cache_slots(8);
            config.resident_memory_bytes_max = Some(4 * 1024 * 1024);
            let store =
                UnifiedStore::open_with_config(directory.path().join("clean.rdb"), config).unwrap();
            store.create_collection("rows").unwrap();
            if projected {
                store.register_count_index("rows").unwrap();
            }
            let snapshots = SnapshotManager::new();
            let insert = |id: u64, xmin: u64, xmax: u64| {
                let mut entity = UnifiedEntity::table_row(
                    EntityId::new(id),
                    "rows",
                    id,
                    vec![Value::Integer(id as i64)],
                );
                entity.xmin = xmin;
                entity.xmax = xmax;
                store.insert("rows", entity).unwrap();
            };
            let creator = snapshots.begin();
            insert(1, 0, 0);
            insert(2, 0, 50);
            insert(3, creator, 0);
            if saved {
                store.persist().unwrap();
            }
            let manager = store.get_collection("rows").unwrap();
            assert_eq!(manager.has_backing(), saved, "{what}");
            let pass = |cutoff: u64| {
                let mut cursor = store.mvcc_reclaim_cursor("rows".into()).unwrap();
                let mut reclaimed = 0;
                while !cursor.finished() {
                    reclaimed += store
                        .reclaim_mvcc_tick(&mut cursor, &snapshots, cutoff, 1_000, 100)
                        .unwrap();
                }
                (reclaimed, cursor.clean_pass())
            };

            let (reclaimed, clean) = pass(40);
            assert_eq!(reclaimed, 0, "{what}");
            assert!(clean.is_none(), "{what}: row 3 may still be rolled back");
            snapshots.rollback(creator);
            assert_eq!(pass(40).0, 1, "{what}: row 3 was rolled back");

            let (reclaimed, clean) = pass(40);
            assert_eq!(reclaimed, 0, "{what}");
            let clean = clean.expect("nothing to remove");
            assert!(clean.still_holds(&manager, || Some(50)), "{what}");
            assert!(
                !clean.still_holds(&manager, || Some(51)),
                "{what}: nobody needs the old version of row 2 any more"
            );
            assert!(!clean.still_holds(&manager, || None), "{what}");
            assert_eq!(pass(51).0, 1, "{what}");

            let clean = pass(51).1.expect("nothing to remove");
            // Nothing was kept for a reader, so the cutoff no longer counts.
            assert!(clean.still_holds(&manager, || None), "{what}");
            insert(4, 0, 0);
            assert!(
                !clean.still_holds(&manager, || Some(51)),
                "{what}: a new row"
            );

            let clean = pass(51).1.expect("nothing to remove");
            let mut ended = manager
                .try_get(EntityId::new(1), usize::MAX)
                .unwrap()
                .unwrap();
            ended.xmax = 51;
            manager.update(ended).unwrap();
            assert!(
                !clean.still_holds(&manager, || Some(51)),
                "{what}: an old row"
            );

            // A table of the same name is another table.
            let clean = pass(51).1.expect("nothing to remove");
            drop(manager);
            store.drop_collection("rows").unwrap();
            store.create_collection("rows").unwrap();
            let manager = store.get_collection("rows").unwrap();
            assert!(!clean.still_holds(&manager, || Some(51)), "{what}");
        }
    }

    fn fixture() -> RedDBRuntime {
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime opens");
        runtime
            .execute_query("SET CONFIG runtime.mvcc.autovacuum.enabled = false")
            .expect("disable automatic ticks");
        runtime
            .execute_query("CREATE TABLE reclaim_rows (id INTEGER, n INTEGER)")
            .expect("create table");
        runtime
    }

    #[test]
    fn maintenance_ticks_take_their_turn_on_a_busy_fence() {
        let runtime = fixture();
        runtime
            .execute_query("INSERT INTO reclaim_rows (id, n) VALUES (1, 0), (2, 0), (3, 0)")
            .expect("seed rows");
        let store = runtime.db().store();
        let cursor = || {
            store
                .mvcc_reclaim_cursor("reclaim_rows".to_string())
                .expect("open cursor")
        };
        if std::env::var_os("REDDB_TEST_WALL_BUDGETS").is_none() {
            // A stalled foreground thread may legitimately outlive the fence
            // budget. Force that outcome, then resume from the same cursor.
            let first = store.retention_scan_tick(&mut cursor(), 8).unwrap();
            assert!(first.1 > 0);
            for _ in 0..20 {
                let mut scan = cursor();
                let fence = store.vault_publication_lock.lock();
                // The fence is reentrant, so the contender must be another thread.
                let deferred = std::thread::scope(|scope| {
                    scope
                        .spawn(|| store.retention_scan_tick(&mut scan, 8))
                        .join()
                        .unwrap()
                        .unwrap()
                });
                drop(fence);
                assert_eq!(deferred, (Vec::new(), 0));
                assert!(!scan.finished());
                assert_eq!(store.retention_scan_tick(&mut scan, 8).unwrap(), first);
            }
            return;
        }

        // The controlled performance lane requires all 20 ticks to make
        // progress while another thread repeatedly reacquires the fence.
        let started = std::sync::Barrier::new(2);
        let stop = std::sync::atomic::AtomicBool::new(false);
        std::thread::scope(|scope| {
            // Foreground statements: the fence is free only between them.
            scope.spawn(|| {
                {
                    let _fence = store.vault_publication_lock.lock();
                    started.wait();
                    std::thread::sleep(std::time::Duration::from_millis(2));
                }
                while !stop.load(Ordering::Acquire) {
                    let _fence = store.vault_publication_lock.lock();
                    std::thread::sleep(std::time::Duration::from_millis(2));
                }
            });
            started.wait();
            let mut worked = 0;
            for _ in 0..20 {
                let (_, scanned) = store
                    .retention_scan_tick(&mut cursor(), 8)
                    .expect("retention tick");
                worked += usize::from(scanned > 0);
            }
            stop.store(true, Ordering::Release);
            assert_eq!(worked, 20, "a tick must take its turn instead of skipping");
        });
    }

    #[test]
    fn the_wait_for_the_fence_is_no_time_that_held_it() {
        let runtime = fixture();
        for sql in [
            "INSERT INTO reclaim_rows (id, n) VALUES (1, 0), (2, 0), (3, 0)",
            "UPDATE reclaim_rows SET n = 1",
        ] {
            runtime.execute_query(sql).expect(sql);
        }
        let store = runtime.db().store();
        let mut cursor = store
            .mvcc_reclaim_cursor("reclaim_rows".to_string())
            .expect("open cursor");
        let mut tick = || {
            let started = std::time::Instant::now();
            let reclaimed = store
                .reclaim_mvcc_tick_with(
                    &mut cursor,
                    &runtime.snapshot_manager(),
                    |_| Ok(runtime.mvcc_vacuum_cutoff_xid()),
                    64,
                    64,
                    super::ReclaimSlices::BUSY,
                )
                .expect("tick");
            (reclaimed, cursor.gave_up, cursor.held, started.elapsed())
        };
        let locked = std::sync::Barrier::new(2);
        let wait = std::time::Duration::from_millis(30);
        std::thread::scope(|scope| {
            // Longer than a tick waits: it gives up.
            scope.spawn(|| {
                let _fence = store.vault_publication_lock.lock();
                locked.wait();
                locked.wait();
            });
            locked.wait();
            let (reclaimed, gave_up, held, took) = tick();
            locked.wait();
            let nothing = std::time::Duration::ZERO;
            assert_eq!((reclaimed, gave_up, held), (0, true, nothing));
            assert!(took >= wait, "{took:?}");
        });
        let (reclaimed, gave_up, held, took) = tick();
        assert_eq!((reclaimed, gave_up), (3, false));
        assert!(!held.is_zero() && held <= took, "{held:?} of {took:?}");
    }

    #[test]
    fn collection_replacement_finishes_its_stale_cursor() {
        let runtime = fixture();
        runtime
            .execute_query("INSERT INTO reclaim_rows (id, n) VALUES (1, 0)")
            .expect("seed row");
        let store = runtime.db().store();
        let mut cursor = store
            .mvcc_reclaim_cursor("reclaim_rows".to_string())
            .expect("open cursor");
        runtime
            .execute_query("DROP TABLE reclaim_rows")
            .expect("drop source");
        runtime
            .execute_query("CREATE TABLE reclaim_rows (id INTEGER, n INTEGER)")
            .expect("replace source");
        runtime
            .execute_query("INSERT INTO reclaim_rows (id, n) VALUES (2, 1)")
            .expect("seed replacement");
        let reclaimed = store
            .reclaim_mvcc_tick(
                &mut cursor,
                &runtime.snapshot_manager(),
                runtime.mvcc_vacuum_cutoff_xid(),
                4096,
                256,
            )
            .expect("invalidate stale cursor");
        assert_eq!(reclaimed, 0);
        assert!(
            cursor.finished(),
            "collector would remain stuck on the replaced collection"
        );
        assert_eq!(
            runtime
                .execute_query("SELECT n FROM reclaim_rows WHERE id = 2")
                .expect("replacement survives")
                .result
                .records
                .len(),
            1
        );
    }

    #[test]
    fn reclamation_resumes_without_exceeding_its_delete_budget() {
        let runtime = fixture();
        let values = (0..128)
            .map(|id| format!("({id}, 0)"))
            .collect::<Vec<_>>()
            .join(",");
        runtime
            .execute_query(&format!("INSERT INTO reclaim_rows (id, n) VALUES {values}"))
            .expect("seed rows");
        runtime
            .execute_query("UPDATE reclaim_rows SET n = 1")
            .expect("create history");
        let store = runtime.db().store();
        let mut cursor = store
            .mvcc_reclaim_cursor("reclaim_rows".to_string())
            .expect("open cursor");
        let mut total = 0;
        for _ in 0..64 {
            let reclaimed = store
                .reclaim_mvcc_tick(
                    &mut cursor,
                    &runtime.snapshot_manager(),
                    runtime.mvcc_vacuum_cutoff_xid(),
                    32,
                    8,
                )
                .expect("bounded tick succeeds");
            assert!(reclaimed <= 8);
            total += reclaimed;
            if cursor.finished() {
                break;
            }
        }
        assert!(cursor.finished());
        assert_eq!(total, 128);
        assert_eq!(
            runtime
                .execute_query("SELECT COUNT(*) AS n FROM reclaim_rows WHERE n = 1")
                .expect("live rows survive")
                .result
                .records[0]
                .get("n")
                .expect("count exists")
                .to_string(),
            "128"
        );
    }

    #[test]
    fn aborted_event_messages_are_reclaimed_in_bounded_ticks_without_touching_readers() {
        use crate::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
        let runtime = fixture();
        runtime.execute_query("CREATE TABLE reclaim_event_source (id INT, payload TEXT) WITH EVENTS (DELETE) TO reclaim_events").expect("event source");
        let payload = "x".repeat(8192);
        runtime.execute_query(&format!("INSERT INTO reclaim_event_source (id, payload) VALUES (1, '{payload}'), (2, '{payload}'), (3, '{payload}')")).expect("source rows");
        runtime
            .enqueue_event_payload("reclaim_events", Value::text("committed"))
            .expect("committed message");
        set_current_connection_id(873);
        runtime.execute_query("BEGIN").expect("pending producer");
        runtime
            .enqueue_event_payload("reclaim_events", Value::text("pending"))
            .expect("pending message");
        clear_current_connection_id();
        let store = runtime.db().store();
        let queue = store.get_collection("reclaim_events").expect("outbox");
        let drain = || {
            let mut cursor = store
                .mvcc_reclaim_cursor("reclaim_events".into())
                .expect("queue cursor");
            let mut total = 0;
            for _ in 0..128 {
                let reclaimed = store
                    .reclaim_mvcc_tick(
                        &mut cursor,
                        &runtime.snapshot_manager(),
                        runtime.mvcc_vacuum_cutoff_xid(),
                        2,
                        1,
                    )
                    .expect("paced reclaim");
                assert!(reclaimed <= 1, "one tick exceeded its reclaim allowance");
                total += reclaimed;
                if cursor.finished() {
                    break;
                }
            }
            assert!(cursor.finished(), "bounded scan failed to finish");
            total
        };
        for cycle in 0..100 {
            store
                .test_fail_deferred_wal_append
                .store(true, Ordering::SeqCst);
            let error = runtime
                .execute_query("DELETE FROM reclaim_event_source")
                .expect_err("injected failed DELETE");
            assert!(error
                .to_string()
                .contains("injected deferred WAL append failure"));
            assert_eq!(drain(), 3, "aborted messages retained at cycle {cycle}");
            assert_eq!(
                queue.count(),
                2,
                "GC must keep committed and active creators"
            );
            queue.force_seal().expect("seal maintenance fixture");
            for _ in 0..16 {
                if !queue.pressure_consolidation_tick() {
                    break;
                }
            }
            assert!(
                queue.resident_bytes() < 64 * 1024,
                "failed outbox payloads accumulated at cycle {cycle}: {} bytes",
                queue.resident_bytes()
            );
            assert_eq!(
                runtime
                    .execute_query("QUEUE LEN reclaim_events")
                    .expect("visible message count")
                    .result
                    .records[0]
                    .get("len"),
                Some(&Value::UnsignedInteger(1))
            );
        }
        set_current_connection_id(873);
        runtime
            .execute_query("ROLLBACK")
            .expect("abort pending message");
        clear_current_connection_id();
        assert_eq!(
            drain(),
            1,
            "only the newly aborted producer becomes reclaimable"
        );
        assert_eq!(queue.count(), 1);
        assert_eq!(
            runtime
                .execute_query("DELETE FROM reclaim_event_source")
                .expect("successful source retry")
                .affected_rows,
            3
        );
        assert_eq!(drain(), 0, "committed event messages are not garbage");
        assert_eq!(
            runtime
                .execute_query("QUEUE LEN reclaim_events")
                .expect("committed event count")
                .result
                .records[0]
                .get("len"),
            Some(&Value::UnsignedInteger(4))
        );
    }

    #[test]
    fn queue_reclamation_preserves_old_readers_and_unfinished_deletions() {
        let runtime = fixture();
        runtime
            .execute_query("CREATE QUEUE retained_queue")
            .expect("queue");
        let store = runtime.db().store();
        let queue = store
            .get_collection("retained_queue")
            .expect("message store");
        let snapshots = runtime.snapshot_manager();
        let old_reader = snapshots.begin();
        let committed_delete = snapshots.begin();
        snapshots.commit(committed_delete);
        let pending_delete = snapshots.begin();
        let aborted_delete = snapshots.begin();
        snapshots.rollback(aborted_delete);
        for stamp in [0, committed_delete, pending_delete, aborted_delete] {
            let id = runtime
                .enqueue_event_payload("retained_queue", Value::text("retained"))
                .expect("message");
            let mut entity = queue.get(id).expect("message preimage");
            entity.set_xmax(stamp);
            queue.update(entity).expect("retirement stamp");
        }
        let reclaim = || {
            let mut cursor = store
                .mvcc_reclaim_cursor("retained_queue".into())
                .expect("cursor");
            let mut total = 0;
            for _ in 0..32 {
                let count = store
                    .reclaim_mvcc_tick(
                        &mut cursor,
                        &snapshots,
                        runtime.mvcc_vacuum_cutoff_xid(),
                        2,
                        1,
                    )
                    .expect("reclaim");
                assert!(count <= 1);
                total += count;
                if cursor.finished() {
                    break;
                }
            }
            assert!(cursor.finished());
            total
        };
        assert_eq!(
            reclaim(),
            0,
            "the old reader still needs the committed preimage"
        );
        assert_eq!(queue.count(), 4);
        snapshots.rollback(old_reader);
        assert_eq!(
            reclaim(),
            1,
            "only the committed, obsolete deletion is reclaimable"
        );
        assert_eq!(queue.count(), 3);
        snapshots.rollback(pending_delete);
        assert_eq!(
            reclaim(),
            0,
            "rolled-back deletions must preserve their messages"
        );
        assert_eq!(
            runtime
                .execute_query("QUEUE LEN retained_queue")
                .expect("retained messages")
                .result
                .records[0]
                .get("len"),
            Some(&Value::UnsignedInteger(3))
        );
    }

    #[test]
    fn b102_fence_hold_is_sliced_under_concurrent_writers_and_unblocks_inserts() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("b102_concurrent.rdb");
        let options = RedDBOptions::persistent(&path)
            .with_memory_budget(64 * 1024 * 1024)
            .with_bounded_disk_residency(true);
        let runtime = Arc::new(RedDBRuntime::with_options(options).expect("open paged runtime"));
        runtime
            .execute_query("SET CONFIG runtime.mvcc.autovacuum.enabled = false")
            .expect("disable background autovacuum");
        runtime
            .execute_query("CREATE TABLE b102_churn (id INT PRIMARY KEY, payload TEXT)")
            .expect("create table");

        // Seed 1,000 paged rows with 256 B payloads and update 300 of them to
        // produce a cold B-tree + dead-version backlog.
        let payload = "p".repeat(256);
        let mut next_id = 1i64;
        for _ in 0..10 {
            let vals = (0..100)
                .map(|_| {
                    let id = next_id;
                    next_id += 1;
                    format!("({id}, '{payload}')")
                })
                .collect::<Vec<_>>()
                .join(",");
            runtime
                .execute_query(&format!(
                    "INSERT INTO b102_churn (id, payload) VALUES {vals}"
                ))
                .expect("seed batch");
        }
        runtime
            .execute_query("UPDATE b102_churn SET payload = 'updated' WHERE id <= 300")
            .expect("create dead versions");
        runtime.checkpoint().expect("publish paged backing");

        let store = runtime.db().store();
        assert!(store
            .get_collection("b102_churn")
            .expect("collection")
            .has_backing());

        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let writer_started = Arc::new(std::sync::Barrier::new(2));
        let inserts_done = Arc::new(std::sync::atomic::AtomicUsize::new(0));

        let rt_w = Arc::clone(&runtime);
        let stop_w = Arc::clone(&stop);
        let started_w = Arc::clone(&writer_started);
        let done_w = Arc::clone(&inserts_done);
        let writer = std::thread::spawn(move || {
            started_w.wait();
            let mut id = 10_000i64;
            while !stop_w.load(Ordering::Acquire) {
                rt_w.execute_query(&format!(
                    "INSERT INTO b102_churn (id, payload) VALUES ({id}, 'live-{id}')"
                ))
                .expect("concurrent insert succeeds");
                done_w.fetch_add(1, Ordering::Relaxed);
                id += 1;
                std::thread::yield_now();
            }
        });

        slice_test_hooks::reset();
        let mut cursor = store
            .mvcc_reclaim_cursor("b102_churn".to_string())
            .expect("cursor");
        writer_started.wait();

        let mut reclaimed_total = 0usize;
        let snapshots = runtime.snapshot_manager();
        for _ in 0..64 {
            let reclaimed = store
                .reclaim_mvcc_tick_with(
                    &mut cursor,
                    &snapshots,
                    |_| Ok(runtime.mvcc_vacuum_cutoff_xid()),
                    8_192,
                    1_024,
                    ReclaimSlices::ALL,
                )
                .expect("sliced reclaim tick");
            reclaimed_total += reclaimed;
            if cursor.finished() {
                break;
            }
        }
        stop.store(true, Ordering::Release);
        writer.join().expect("join writer");

        let slices = slice_test_hooks::SLICE_COUNT.with(|c| c.get());
        slice_test_hooks::reset();

        assert!(
            cursor.finished(),
            "cursor must complete cleanly under concurrent writers"
        );
        assert_eq!(
            reclaimed_total, 300,
            "all 300 dead versions must be reclaimed under concurrent inserts"
        );
        assert!(
            slices >= 2,
            "reclaim must split across multiple fence slices, got {slices}"
        );
        let inserted = inserts_done.load(Ordering::Acquire);
        assert!(
            inserted > 0,
            "concurrent writer must make forward progress between slices"
        );

        let expected_rows = 1_000 + inserted as i64;
        let count = runtime
            .execute_query("SELECT COUNT(*) AS c FROM b102_churn")
            .expect("count after concurrent reclaim");
        assert_eq!(
            count.result.records[0].get("c"),
            Some(&Value::Integer(expected_rows))
        );
        runtime.graceful_shutdown(true).expect("shutdown");
    }

    #[test]
    fn b102_idle_cleanup_drains_full_budget_and_preserves_cursor_across_slices() {
        // 1. Multi-slice single-tick idle throughput check (in-memory store
        //    avoids host disk fsync jitter while exercising the exact same
        //    8,192 / 1,024 sliced loop).
        {
            let mem_rt = fixture();
            let mut next_id = 1i64;
            for _ in 0..4 {
                let vals = (0..100)
                    .map(|_| {
                        let id = next_id;
                        next_id += 1;
                        format!("({id}, 0)")
                    })
                    .collect::<Vec<_>>()
                    .join(",");
                mem_rt
                    .execute_query(&format!("INSERT INTO reclaim_rows (id, n) VALUES {vals}"))
                    .expect("seed mem rows");
            }
            mem_rt
                .execute_query("UPDATE reclaim_rows SET n = 1 WHERE id <= 250")
                .expect("create 250 dead versions");
            let mem_store = mem_rt.db().store();
            slice_test_hooks::reset();
            // Cap each slice to 8 scanned positions so multi-slice resumption
            // inside a single tick is deterministic even in unoptimized debug
            // builds under CI CPU contention.
            slice_test_hooks::SLICE_MAX_ROWS_OVERRIDE.with(|c| c.set(8));
            let mut cursor = mem_store
                .mvcc_reclaim_cursor("reclaim_rows".to_string())
                .expect("open mem cursor");
            let snapshots = mem_rt.snapshot_manager();
            let mut max_tick_reclaimed = 0usize;
            let mut max_tick_slices = 0u64;
            let mut mem_total = 0usize;
            for _ in 0..32 {
                if cursor.finished() {
                    break;
                }
                let slices_before = slice_test_hooks::SLICE_COUNT.with(|c| c.get());
                let tick_reclaimed = mem_store
                    .reclaim_mvcc_tick(
                        &mut cursor,
                        &snapshots,
                        mem_rt.mvcc_vacuum_cutoff_xid(),
                        8_192,
                        1_024,
                    )
                    .expect("idle mem tick");
                let tick_slices = slice_test_hooks::SLICE_COUNT.with(|c| c.get()) - slices_before;
                max_tick_reclaimed = max_tick_reclaimed.max(tick_reclaimed);
                max_tick_slices = max_tick_slices.max(tick_slices);
                mem_total += tick_reclaimed;
            }
            slice_test_hooks::reset();
            assert!(cursor.finished(), "idle mem cursor must complete");
            assert_eq!(mem_total, 250, "all 250 idle dead versions must drain");
            assert!(
                max_tick_reclaimed > 8,
                "idle tick must resume across multiple slices in one tick (> 8), got max={max_tick_reclaimed}"
            );
            assert!(
                max_tick_slices >= 2,
                "expected multi-slice execution inside an idle tick, got max={max_tick_slices}"
            );
        }

        // 2. Full paged persistent drain + cursor preservation + reopen parity.
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("b102_idle.rdb");
        let options = RedDBOptions::persistent(&path)
            .with_memory_budget(64 * 1024 * 1024)
            .with_bounded_disk_residency(true);
        {
            let runtime = RedDBRuntime::with_options(options.clone()).expect("open idle runtime");
            runtime
                .execute_query("SET CONFIG runtime.mvcc.autovacuum.enabled = false")
                .expect("disable background autovacuum");
            runtime
                .execute_query("CREATE TABLE b102_idle (id INT PRIMARY KEY, n INT)")
                .expect("create table");

            let mut next_id = 1i64;
            for _ in 0..8 {
                let vals = (0..100)
                    .map(|_| {
                        let id = next_id;
                        next_id += 1;
                        format!("({id}, 0)")
                    })
                    .collect::<Vec<_>>()
                    .join(",");
                runtime
                    .execute_query(&format!("INSERT INTO b102_idle (id, n) VALUES {vals}"))
                    .expect("seed idle rows");
            }
            runtime
                .execute_query("UPDATE b102_idle SET n = 1 WHERE id <= 300")
                .expect("create 300 dead versions");
            runtime.checkpoint().expect("publish idle base");

            let store = runtime.db().store();
            slice_test_hooks::reset();
            let mut cursor = store
                .mvcc_reclaim_cursor("b102_idle".to_string())
                .expect("open cursor");
            let snapshots = runtime.snapshot_manager();

            let mut total = 0usize;
            for _ in 0..16 {
                if cursor.finished() {
                    break;
                }
                total += store
                    .reclaim_mvcc_tick(
                        &mut cursor,
                        &snapshots,
                        runtime.mvcc_vacuum_cutoff_xid(),
                        8_192,
                        1_024,
                    )
                    .expect("idle paged tick");
            }
            let total_slices = slice_test_hooks::SLICE_COUNT.with(|c| c.get());
            slice_test_hooks::reset();
            assert!(cursor.finished(), "idle cursor must finish completely");
            assert!(
                total_slices >= 5,
                "300 dead versions must span >= 5 64-row slices, got {total_slices}"
            );
            assert_eq!(total, 300, "zero leaked dead versions expected");
            assert_eq!(
                store
                    .get_collection("b102_idle")
                    .expect("collection")
                    .count(),
                800,
                "only 800 live rows must remain physically"
            );

            runtime.checkpoint().expect("checkpoint after idle drain");
            runtime.graceful_shutdown(true).expect("shutdown idle");
        }

        // Reopen and verify exact live count and updated values survive cleanly.
        let reopened = RedDBRuntime::with_options(options).expect("reopen idle");
        let check = reopened
            .execute_query("SELECT COUNT(*) AS c FROM b102_idle WHERE n = 1")
            .expect("verify reopened updated rows");
        assert_eq!(check.result.records[0].get("c"), Some(&Value::Integer(300)));
        let check_all = reopened
            .execute_query("SELECT COUNT(*) AS c FROM b102_idle")
            .expect("verify reopened total rows");
        assert_eq!(
            check_all.result.records[0].get("c"),
            Some(&Value::Integer(800))
        );
        reopened.graceful_shutdown(true).expect("shutdown reopened");
    }

    #[test]
    fn b102_snapshot_horizon_and_collection_drop_revalidated_across_yield_boundaries() {
        // Part A: Cutoff / snapshot horizon narrows between slice 0 and slice 1.
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("b102_horizon.rdb");
        let mut config = UnifiedStoreConfig::default().with_page_cache_slots(16);
        config.resident_memory_bytes_max = Some(8 * 1024 * 1024);
        {
            let store = UnifiedStore::open_with_config(&path, config.clone()).unwrap();
            store.create_collection("rows").unwrap();
            let snapshots = SnapshotManager::new();
            let xid_old = snapshots.begin();
            snapshots.commit(xid_old);
            let xid_mid = snapshots.begin();
            snapshots.commit(xid_mid);

            // Seed 160 dead versions retired at `xid_mid` plus 20 live rows.
            for id in 1..=180u64 {
                let mut entity = UnifiedEntity::table_row(
                    EntityId::new(id),
                    "rows",
                    id,
                    vec![Value::Integer(id as i64)],
                );
                if id <= 160 {
                    entity.xmax = xid_mid;
                }
                store.insert("rows", entity).unwrap();
            }
            store.persist().unwrap();

            // Force small 32-row slices and lower the cutoff between slice 0 and
            // slice 1 to simulate a newly pinned retention/snapshot horizon.
            slice_test_hooks::reset();
            slice_test_hooks::SLICE_MAX_ROWS_OVERRIDE.with(|c| c.set(32));
            let dynamic_cutoff = Arc::new(std::sync::atomic::AtomicU64::new(xid_mid + 1));
            let cutoff_hook = Arc::clone(&dynamic_cutoff);
            slice_test_hooks::BETWEEN_SLICES.with(|cell| {
                *cell.borrow_mut() = Some(Box::new(move |completed_slices| {
                    if completed_slices == 1 {
                        // Drop cutoff back to `xid_mid` so `xmax == xid_mid` is
                        // NO LONGER strictly `< cutoff` on slice 1+!
                        cutoff_hook.store(xid_mid, Ordering::SeqCst);
                    }
                }));
            });

            let mut cursor = store.mvcc_reclaim_cursor("rows".into()).unwrap();
            let cutoff_read = Arc::clone(&dynamic_cutoff);
            let reclaimed_first = store
                .reclaim_mvcc_tick_with(
                    &mut cursor,
                    &snapshots,
                    |_| Ok(cutoff_read.load(Ordering::SeqCst)),
                    512,
                    512,
                    ReclaimSlices::ALL,
                )
                .unwrap();
            slice_test_hooks::reset();

            // Slice 0 scanned at most 32 dead rows (or fewer if the 2 ms wall
            // cap fired first in debug mode). Slice 1+ re-evaluated
            // cutoff = xid_mid and MUST NOT reclaim ANY remaining dead rows!
            assert!(
                (1..=32).contains(&reclaimed_first),
                "slice 0 must reclaim between 1 and 32 rows and slice 1+ must revalidate narrowed cutoff, got {reclaimed_first}"
            );
            assert_eq!(
                store.get_collection("rows").unwrap().count(),
                180 - reclaimed_first,
                "remaining protected dead rows + 20 live rows must remain intact"
            );

            // Once horizon advances again, a fresh cursor reclaims the remaining dead rows cleanly.
            let mut cursor2 = store.mvcc_reclaim_cursor("rows".into()).unwrap();
            let mut reclaimed_rest = 0usize;
            for _ in 0..16 {
                reclaimed_rest += store
                    .reclaim_mvcc_tick(&mut cursor2, &snapshots, xid_mid + 1, 512, 512)
                    .unwrap();
                if cursor2.finished() {
                    break;
                }
            }
            assert!(cursor2.finished());
            assert_eq!(reclaimed_rest, 160 - reclaimed_first);
            assert_eq!(store.get_collection("rows").unwrap().count(), 20);
            store.persist().unwrap();
        }
        let reopened = UnifiedStore::open_with_config(&path, config).unwrap();
        assert_eq!(reopened.get_collection("rows").unwrap().count(), 20);

        // Part B: Collection replaced between slice 0 and slice 1 invalidates cursor safely.
        let runtime = fixture();
        let vals = (1..=100)
            .map(|id| format!("({id}, 0)"))
            .collect::<Vec<_>>()
            .join(",");
        runtime
            .execute_query(&format!("INSERT INTO reclaim_rows (id, n) VALUES {vals}"))
            .expect("seed");
        runtime
            .execute_query("UPDATE reclaim_rows SET n = 1")
            .expect("create dead versions");
        let store = runtime.db().store();
        let mut cursor = store
            .mvcc_reclaim_cursor("reclaim_rows".to_string())
            .expect("cursor");

        slice_test_hooks::reset();
        slice_test_hooks::SLICE_MAX_ROWS_OVERRIDE.with(|c| c.set(16));
        let store_drop = Arc::clone(&store);
        slice_test_hooks::BETWEEN_SLICES.with(|cell| {
            *cell.borrow_mut() = Some(Box::new(move |completed_slices| {
                if completed_slices == 1 {
                    store_drop.drop_collection("reclaim_rows").unwrap();
                    store_drop.create_collection("reclaim_rows").unwrap();
                    let fresh = UnifiedEntity::table_row(
                        EntityId::new(999),
                        "reclaim_rows",
                        999,
                        vec![Value::Integer(999)],
                    );
                    store_drop.insert("reclaim_rows", fresh).unwrap();
                }
            }));
        });
        let snapshots = runtime.snapshot_manager();
        let mut reclaimed = 0usize;
        for _ in 0..4 {
            reclaimed += store
                .reclaim_mvcc_tick(
                    &mut cursor,
                    &snapshots,
                    runtime.mvcc_vacuum_cutoff_xid(),
                    512,
                    512,
                )
                .expect("reclaim handles mid-tick collection replacement");
            if cursor.finished() {
                break;
            }
        }
        slice_test_hooks::reset();

        assert!(reclaimed <= 16);
        assert!(
            cursor.finished(),
            "replaced collection between slices must invalidate cursor"
        );
        assert_eq!(
            store
                .get_collection("reclaim_rows")
                .expect("new collection")
                .count(),
            1,
            "replacement collection row must remain untouched"
        );
    }
}
