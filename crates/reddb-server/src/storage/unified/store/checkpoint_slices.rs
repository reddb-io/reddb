//! Take a large delta into its base ahead of the checkpoint, a few rows at a
//! time, so that writers wait for one slice instead of for all of them.
//!
//! The rows a slice writes stay resident, and a resident row wins over the
//! base. A base that has taken a part of the delta therefore reads like the one
//! before it, as after a checkpoint that left rows to a later one. The slices
//! share one page ownership epoch, which the checkpoint adopts: a crash before
//! its catalog is published restores every page they changed, and the WAL is
//! not cut before that.
//!
//! Rows changed after the list was made are left out of the slices. They are
//! the next, shorter delta. The list is on disk in the WAL before its first
//! slice, and a slice writes nothing newer.

use std::collections::HashSet;
use std::time::{Duration, Instant};

use super::checkpoint_exchange::{Build, Piece};
use super::commit::StoreCommitCoordinator;
use super::*;

/// New and changed rows that are left to the checkpoint itself, which writes them with
/// the writers stopped. Shared by the collections that have any: 16 of them
/// with 512 rows each were 100 to 200 milliseconds.
const LEFT_ROWS: usize = 512;
/// A delta below this is not worth the stops of a pass.
const SLICED_FROM_ROWS_MIN: usize = 64;
/// How long an exchange holds the writers. The pages of a piece follow from
/// what the exchange before it took.
const EXCHANGE_HOLD: Duration = Duration::from_millis(5);
const PIECE_PAGES_FIRST: usize = 512;
const PIECE_PAGES_MIN: usize = 64;
const PIECE_PAGES_MAX: usize = 4_096;
/// Pieces in a row that others may take the epoch from, a definition each.
const PIECES_LOST_MAX: usize = 8;
/// Writers run as long as a slice held them, and shorter when they change rows
/// faster than the slices write them.
const PAUSE_MIN: Duration = Duration::from_millis(1);
const PAUSE_MAX: Duration = Duration::from_millis(25);
const PAUSE_SHARE_MIN: f64 = 1.0 / 16.0;
/// Old page contents that wait in memory are written out between two slices.
/// Left alone they grew long, and one slice wrote them all with the writers
/// stopped.
const IMAGES_WRITTEN_FROM: u64 = 1024 * 1024;
/// Rows whose WAL references go at once, with the writers stopped.
const REFERENCES_AT_ONCE: usize = 4_096;
/// How long a slice waits, with the writers stopped, for a reader of the base.
pub(super) const READER_WAIT: Duration = Duration::from_millis(2);
/// How long the slices try again, with the writers running, before the
/// checkpoint has to deal with a reader.
const READER_PATIENCE: Duration = Duration::from_secs(3);
/// Each pass takes what was written during the one before it, until so little
/// is left that the checkpoint takes it.
const PASSES_MAX: usize = 16;
/// The large collections once more: writers filled the first ones while the
/// others were written.
const ROUNDS_MAX: usize = 4;

/// A delta as it was when its slices began.
pub(super) struct ListedDelta {
    previous_segments: Vec<(u64, u64)>,
    previous_deferred: Arc<Vec<EntityId>>,
    revisions: Vec<(u64, u64)>,
    pub(super) rows: Vec<EntityId>,
    /// How long the list stopped the writers.
    held: Duration,
}

impl ListedDelta {
    /// Whether no checkpoint and no other slices replaced the version.
    pub(super) fn starts_from(
        &self,
        version: &CheckpointVersion,
        manager: &Arc<SegmentManager>,
    ) -> bool {
        version.manager.ptr_eq(&Arc::downgrade(manager))
            && version.segments == self.previous_segments
            && version
                .deferred_rows
                .as_ref()
                .is_some_and(|rows| Arc::ptr_eq(rows, &self.previous_deferred))
    }
}

/// Rows changed since the delta was listed.
pub(super) struct ChangedSince {
    pub(super) rows: HashSet<EntityId>,
    pub(super) revisions: Vec<(u64, u64)>,
}

pub(super) enum SliceOutcome {
    /// Written, with the rows an open transaction keeps out of the base.
    Written(Vec<EntityId>),
    /// A reader holds the base.
    Refused,
    /// Another checkpoint took the pages back. The rows are still to be written.
    Lost,
    /// The checkpoint has to do the rest its own way.
    Stopped(&'static str),
}

#[cfg(test)]
thread_local! {
    /// Run between two slices, with nothing held.
    pub(super) static BETWEEN_SLICES: std::cell::RefCell<Option<Box<dyn FnMut()>>> =
        const { std::cell::RefCell::new(None) };
    pub(super) static SLICES_WRITTEN: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// Slices that stopped the writers, written or not.
    pub(super) static SLICES_BEGUN: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static WITHOUT_SLICES: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// A delta that no slice takes, for example because of a reader, is prepared
/// for the checkpoint while writers run. Tests of that work keep the slices of
/// this thread out until they drop this.
#[cfg(test)]
pub(super) struct WithoutSlices;

#[cfg(test)]
pub(super) fn without_slices() -> WithoutSlices {
    WITHOUT_SLICES.with(|without| without.set(true));
    WithoutSlices
}

#[cfg(test)]
impl Drop for WithoutSlices {
    fn drop(&mut self) {
        WITHOUT_SLICES.with(|without| without.set(false));
    }
}

impl UnifiedStore {
    /// Write the large deltas of this store into their bases. Whatever is left
    /// out, and everything when the slices stop early, is written by the
    /// checkpoint that follows. Answers whether anything was written.
    pub(crate) fn publish_deltas_in_slices(&self) -> Result<bool, StoreError> {
        let (Some(pager), Some(commit)) = (self.pager.as_ref(), self.commit.as_ref()) else {
            return Ok(false);
        };
        if self.is_read_only() || self.config.resident_memory_bytes_max.is_none() {
            return Ok(false);
        }
        // Writers of a caller that holds them would wait for every slice.
        if self.vault_publication_lock.is_owned_by_current_thread() {
            return Ok(false);
        }
        #[cfg(test)]
        if WITHOUT_SLICES.with(std::cell::Cell::get) {
            return Ok(false);
        }
        let _alone = self.volume_deltas.one_writes_slices.lock();
        let mut names = self.list_collections();
        names.sort_unstable();
        let mut any = false;
        for _ in 0..ROUNDS_MAX {
            let sliced_from = self.sliced_from_rows(&names);
            let mut written = false;
            for name in &names {
                let Some(manager) = self.get_collection(name) else {
                    continue;
                };
                if manager.has_backing() {
                    written |= self.publish_passes(pager, commit, name, &manager, sliced_from)? > 0;
                }
            }
            any |= written;
            if !written {
                break;
            }
        }
        Ok(any)
    }

    /// The length from which a delta goes in pieces, for each collection alike.
    fn sliced_from_rows(&self, names: &[String]) -> usize {
        let changing = names
            .iter()
            .filter_map(|name| Some((name, self.get_collection(name)?)))
            .filter(|(name, manager)| {
                manager.has_backing()
                    && self.checkpoint_mutations(name, manager) >= SLICED_FROM_ROWS_MIN as u64
            })
            .count();
        (LEFT_ROWS / changing.max(1)).max(SLICED_FROM_ROWS_MIN)
    }

    fn publish_passes(
        &self,
        pager: &Pager,
        commit: &StoreCommitCoordinator,
        name: &str,
        manager: &Arc<SegmentManager>,
        sliced_from: usize,
    ) -> Result<usize, StoreError> {
        struct EndOfSlices<'a>(&'a UnifiedStore, &'a str);
        impl Drop for EndOfSlices<'_> {
            fn drop(&mut self) {
                self.0.volume_deltas.end_slices(self.1);
            }
        }
        let _end = EndOfSlices(self, name);
        let mut before = usize::MAX;
        let mut share = 1.0;
        let mut passes = 0;
        while passes < PASSES_MAX {
            let Some(rows) =
                self.publish_delta_in_slices(pager, commit, name, manager, sliced_from, share)?
            else {
                break;
            };
            passes += 1;
            if rows > before / 2 {
                share = (share / 2.0).max(PAUSE_SHARE_MIN);
            }
            before = rows;
        }
        if passes > 0 {
            tracing::debug!(collection = %name, passes, last_rows = before, share, "the slices of a delta end");
        }
        Ok(passes)
    }

    /// One pass. Answers with the rows it listed, or `None` when the
    /// checkpoint has to take the delta as it is.
    fn publish_delta_in_slices(
        &self,
        pager: &Pager,
        commit: &StoreCommitCoordinator,
        name: &str,
        manager: &Arc<SegmentManager>,
        sliced_from: usize,
        share: f64,
    ) -> Result<Option<usize>, StoreError> {
        let Some(delta) = self.list_delta(name, manager, sliced_from) else {
            return Ok(None);
        };
        commit.sync_pending().map_err(StoreError::Io)?;
        commit.force_sync().map_err(StoreError::Io)?;

        tracing::debug!(collection = %name, rows = delta.rows.len(), "a pass of slices begins");
        let started = Instant::now();
        let mut changed = ChangedSince {
            rows: HashSet::new(),
            revisions: delta.revisions.clone(),
        };
        let mut deferred = Vec::new();
        let mut next = 0;
        let mut built: Option<Piece> = None;
        let mut pages_max = PIECE_PAGES_FIRST;
        let mut refused: Option<Instant> = None;
        let mut pieces = 0_usize;
        let mut lost = 0_usize;
        let mut held_total = delta.held;
        let mut held_max = Duration::ZERO;
        let mut writers_run_until = started;
        while next < delta.rows.len() {
            if lost > PIECES_LOST_MAX {
                tracing::info!(collection = %name, next, "others end the pieces of a delta");
                return Ok(None);
            }
            if built.is_none() {
                match self.build_piece(
                    pager,
                    commit,
                    name,
                    manager,
                    &delta,
                    next,
                    pages_max,
                    &mut changed,
                )? {
                    Build::Finished(piece) => built = Some(piece),
                    Build::Lost => {
                        lost += 1;
                        continue;
                    }
                    Build::Stopped(reason) => {
                        tracing::info!(collection = %name, next, reason, "the pieces of a delta end early");
                        return Ok(None);
                    }
                }
            }
            let piece = built.as_mut().expect("built above");
            #[cfg(test)]
            BETWEEN_SLICES.with(|hook| {
                if let Some(hook) = hook.borrow_mut().as_mut() {
                    hook();
                }
            });
            std::thread::sleep(writers_run_until.saturating_duration_since(Instant::now()));
            let mut held = Duration::ZERO;
            // A long read is waited for here, where writers go on. The exchange
            // itself waits only for a reader that comes in between.
            let free = super::checkpoint_delta::readers_leave(
                super::checkpoint_delta::READER_PIN_WAIT,
                || self.readers_hold_trees(name, manager),
            );
            let outcome = if free {
                #[cfg(test)]
                SLICES_BEGUN.with(|begun| begun.set(begun.get() + 1));
                self.exchange_piece(pager, name, manager, &delta, piece, &mut held)?
            } else {
                SliceOutcome::Refused
            };
            held_total += held;
            held_max = held_max.max(held);
            match outcome {
                SliceOutcome::Written(rows) => {
                    deferred.extend(rows);
                    next = piece.end;
                    refused = None;
                    lost = 0;
                    pieces += 1;
                    let ratio = EXCHANGE_HOLD.as_secs_f64() / held.as_secs_f64().max(1e-6);
                    // One that was small for lack of rows says little.
                    if piece.pages >= pages_max / 2 || ratio < 1.0 {
                        pages_max = ((piece.pages as f64 * ratio.clamp(0.25, 2.0)) as usize)
                            .clamp(PIECE_PAGES_MIN, PIECE_PAGES_MAX);
                    }
                    built = None;
                    #[cfg(test)]
                    SLICES_WRITTEN.with(|written| written.set(written.get() + 1));
                }
                SliceOutcome::Refused => {
                    if refused.get_or_insert_with(Instant::now).elapsed() < READER_PATIENCE {
                        std::thread::sleep(PAUSE_MAX);
                        continue;
                    }
                    tracing::info!(collection = %name, next, "a reader ends the pieces of a delta");
                    // What the pieces wrote does not come again.
                    deferred.extend_from_slice(&delta.rows[next..]);
                    self.record_sliced_delta(name, manager, &delta, deferred);
                    return Ok(None);
                }
                SliceOutcome::Lost => {
                    lost += 1;
                    built = None;
                }
                SliceOutcome::Stopped(reason) => {
                    tracing::info!(collection = %name, next, reason, "the pieces of a delta end early");
                    return Ok(None);
                }
            }
            // The fuller the next delta, the shorter the pause. The next piece
            // is built in it.
            let share = share * (1.0 - 0.75 * self.room_used_behind_slices(name, manager));
            let pause = held.mul_f64(share).clamp(PAUSE_MIN, PAUSE_MAX);
            writers_run_until = Instant::now() + pause;
            if commit.queued_image_bytes() >= IMAGES_WRITTEN_FROM {
                commit.sync_pending().map_err(StoreError::Io)?;
            }
        }
        let kept: HashSet<EntityId> = deferred.iter().copied().collect();
        if !self.record_sliced_delta(name, manager, &delta, deferred) {
            return Ok(None);
        }
        let end_held =
            self.forget_written_references(name, manager, &delta.rows, &kept, &mut changed);
        held_total += end_held;
        tracing::debug!(
            collection = %name,
            rows = delta.rows.len(),
            left_out = changed.rows.len(),
            pieces,
            held_max_ms = held_max.as_secs_f64() * 1e3,
            list_held_ms = delta.held.as_secs_f64() * 1e3,
            end_held_ms = end_held.as_secs_f64() * 1e3,
            held_total_ms = held_total.as_secs_f64() * 1e3,
            took_ms = started.elapsed().as_millis() as u64,
            "a delta went into its base in slices"
        );
        Ok(Some(delta.rows.len()))
    }

    /// Whether a read is using a tree that a slice of `name` would change. The
    /// slice checks each of them again with the writers stopped.
    fn readers_hold_trees(&self, name: &str, manager: &SegmentManager) -> bool {
        let shared = |tree: &Arc<BTree>, owners: usize| {
            Arc::strong_count(tree) > owners || tree.has_retirement_readers()
        };
        // The store and the base of the collection each hold one. One lock
        // at a time: a slice takes them in an order of its own.
        let data = self
            .btree_indices
            .read()
            .get(name)
            .is_some_and(|tree| shared(tree, 2));
        data || self.key_indices.read().get(name).is_some_and(|keys| {
            shared(&keys.tree, 2) || keys.secondary.values().any(|index| shared(&index.tree, 1))
        }) || !manager.backing_is_free()
    }

    fn list_delta(
        &self,
        name: &str,
        manager: &Arc<SegmentManager>,
        sliced_from: usize,
    ) -> Option<ListedDelta> {
        // An upper bound but for the removals from the base, without stopping
        // the writers of a quiet collection.
        if self.checkpoint_mutations(name, manager) + (manager.backing_removed_count() as u64)
            < sliced_from as u64
            && self
                .checkpoint_versions
                .read()
                .get(name)
                .and_then(|version| version.deferred_rows.as_ref())
                .is_none_or(|rows| rows.len() < sliced_from)
        {
            return None;
        }
        let _publication = self.lock_publication_for_pages();
        let began = Instant::now();
        let (previous_segments, previous_deferred) = {
            let versions = self.checkpoint_versions.read();
            let previous = versions.get(name)?;
            if !previous.manager.ptr_eq(&Arc::downgrade(manager))
                || previous.format_version != self.format_version()
                || previous.publication_deferral.is_some()
            {
                return None;
            }
            (
                previous.segments.clone(),
                Arc::clone(previous.deferred_rows.as_ref()?),
            )
        };
        let mut rows = manager.checkpoint_mutations_since(&previous_segments)?;
        rows.extend(previous_deferred.iter().copied());
        rows.extend(manager.backing_removed_rows());
        rows.sort_unstable();
        rows.dedup();
        // A base without a row gets its first ones from the checkpoint.
        self.btree_indices.read().get(name)?.last_key().ok()??;
        if rows.len() < sliced_from || self.delta_not_ready(name, manager, &rows).is_some() {
            return None;
        }
        let revisions = manager.checkpoint_revisions();
        self.volume_deltas.begin_list(name, revisions.clone());
        Some(ListedDelta {
            previous_segments,
            previous_deferred,
            revisions,
            rows,
            held: began.elapsed(),
        })
    }

    /// Give back the WAL references of a pass that is in the base. Kept until
    /// the checkpoint ended, those of all its passes together reached their
    /// limit, and every writer stood still until the last pass was written: up
    /// to two seconds beside large UPDATEs.
    ///
    /// Not before the version starts at the list: if the slices end early, the
    /// checkpoint takes the whole delta, and needs all of them. A row that
    /// changed since, and one an open transaction keeps out, belongs to the
    /// next delta and keeps its own.
    fn forget_written_references(
        &self,
        name: &str,
        manager: &Arc<SegmentManager>,
        written: &[EntityId],
        kept: &HashSet<EntityId>,
        changed: &mut ChangedSince,
    ) -> Duration {
        let mut held = Duration::ZERO;
        for rows in written.chunks(REFERENCES_AT_ONCE) {
            // A writer journals its rows before it logs them, and logs them
            // under this lock.
            let _publication = self.lock_publication_for_pages();
            let began = Instant::now();
            let Some(newer) = manager.checkpoint_mutations_since(&changed.revisions) else {
                return held;
            };
            changed.rows.extend(newer);
            changed.revisions = manager.checkpoint_revisions();
            self.forget_row_references(
                name,
                rows.iter()
                    .filter(|id| !kept.contains(id) && !changed.rows.contains(id))
                    .copied(),
            );
            held += began.elapsed();
        }
        held
    }

    /// The base has the listed delta, all but what changed since and
    /// `deferred`: the next delta starts at the list.
    fn record_sliced_delta(
        &self,
        name: &str,
        manager: &Arc<SegmentManager>,
        delta: &ListedDelta,
        deferred: Vec<EntityId>,
    ) -> bool {
        let _publication = self.lock_publication_for_pages();
        let mut versions = self.checkpoint_versions.write();
        let Some(version) = versions
            .get_mut(name)
            .filter(|version| delta.starts_from(version, manager))
        else {
            return false;
        };
        version.primary_changes = None;
        version.segments = delta.revisions.clone();
        version.deferred_rows = Some(Arc::new(deferred));
        // The catalog does not have these rows yet. Nothing may take the
        // tree for a published one, or reuse it as unchanged.
        version.has_unprojected_rows = true;
        true
    }
}
