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

use super::commit::StoreCommitCoordinator;
use super::*;

/// A delta below this is written by the checkpoint itself, with the writers
/// stopped: about 20 milliseconds.
const SLICED_FROM_ROWS: usize = 512;
/// How long a slice holds the writers. Its rows follow from what the slice
/// before it took.
const SLICE_HOLD: Duration = Duration::from_millis(5);
const SLICE_ROWS_FIRST: usize = 256;
const SLICE_ROWS_MIN: usize = 32;
#[cfg(not(test))]
const SLICE_ROWS_MAX: usize = 4_096;
/// A test runs statements between many slices of a short delta.
#[cfg(test)]
const SLICE_ROWS_MAX: usize = 256;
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
const READER_WAIT: Duration = Duration::from_millis(2);
/// How long the slices try again, with the writers running, before the
/// checkpoint has to deal with a reader.
const READER_PATIENCE: Duration = Duration::from_secs(3);
/// Each pass takes what was written during the one before it, until so little
/// is left that the checkpoint takes it.
const PASSES_MAX: usize = 16;
/// The large collections once more: writers filled the first ones while the
/// others were written.
const ROUNDS_MAX: usize = 4;

/// The part of a delta that one call writes.
#[derive(Clone, Copy)]
pub(super) struct DeltaSlice<'a> {
    /// Ascending, and none of them changed since the delta was listed.
    pub(super) rows: &'a [EntityId],
    /// Rows of the base before this slice.
    pub(super) base_rows: u64,
}

/// A delta as it was when its slices began.
struct ListedDelta {
    previous_segments: Vec<(u64, u64)>,
    previous_deferred: Arc<Vec<EntityId>>,
    revisions: Vec<(u64, u64)>,
    rows: Vec<EntityId>,
    /// How long the list stopped the writers.
    held: Duration,
}

impl ListedDelta {
    /// Whether no checkpoint and no other slices replaced the version.
    fn starts_from(&self, version: &CheckpointVersion, manager: &Arc<SegmentManager>) -> bool {
        version.manager.ptr_eq(&Arc::downgrade(manager))
            && version.segments == self.previous_segments
            && version
                .deferred_rows
                .as_ref()
                .is_some_and(|rows| Arc::ptr_eq(rows, &self.previous_deferred))
    }
}

/// Rows changed since the delta was listed.
struct ChangedSince {
    rows: HashSet<EntityId>,
    revisions: Vec<(u64, u64)>,
}

enum SliceOutcome {
    /// Written, with the rows an open transaction keeps out of the base.
    Written(Vec<EntityId>),
    /// A reader holds the base.
    Refused,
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
        let _alone = self.volume_deltas.one_writes_slices.lock();
        let mut names = self.list_collections();
        names.sort_unstable();
        let mut any = false;
        for _ in 0..ROUNDS_MAX {
            let mut written = false;
            for name in &names {
                let Some(manager) = self.get_collection(name) else {
                    continue;
                };
                if manager.has_backing() {
                    written |= self.publish_passes(pager, commit, name, &manager)? > 0;
                }
            }
            any |= written;
            if !written {
                break;
            }
        }
        Ok(any)
    }

    fn publish_passes(
        &self,
        pager: &Pager,
        commit: &StoreCommitCoordinator,
        name: &str,
        manager: &Arc<SegmentManager>,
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
            let Some(rows) = self.publish_delta_in_slices(pager, commit, name, manager, share)?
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
        share: f64,
    ) -> Result<Option<usize>, StoreError> {
        let Some(delta) = self.list_delta(name, manager) else {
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
        let mut slice_rows = SLICE_ROWS_FIRST;
        let mut refused: Option<Instant> = None;
        let mut slices = 0_usize;
        let mut held_total = delta.held;
        let mut held_max = Duration::ZERO;
        while next < delta.rows.len() {
            let end = delta.rows.len().min(next + slice_rows);
            let mut held = Duration::ZERO;
            // A long read is waited for here, where writers go on. The slice
            // itself waits only for a reader that comes in between.
            let free = super::checkpoint_delta::readers_leave(
                super::checkpoint_delta::READER_PIN_WAIT,
                || self.readers_hold_trees(name, manager),
            );
            let outcome = if free {
                #[cfg(test)]
                SLICES_BEGUN.with(|begun| begun.set(begun.get() + 1));
                self.publish_delta_slice(
                    pager,
                    commit,
                    name,
                    manager,
                    &delta,
                    &delta.rows[next..end],
                    &mut changed,
                    &mut held,
                )?
            } else {
                SliceOutcome::Refused
            };
            held_total += held;
            held_max = held_max.max(held);
            match outcome {
                SliceOutcome::Written(rows) => {
                    deferred.extend(rows);
                    next = end;
                    refused = None;
                    slices += 1;
                    #[cfg(test)]
                    SLICES_WRITTEN.with(|written| written.set(written.get() + 1));
                }
                SliceOutcome::Refused => {
                    if refused.get_or_insert_with(Instant::now).elapsed() < READER_PATIENCE {
                        std::thread::sleep(PAUSE_MAX);
                        continue;
                    }
                    tracing::info!(collection = %name, next, "a reader ends the slices of a delta");
                    // What the slices wrote does not come again.
                    deferred.extend_from_slice(&delta.rows[next..]);
                    self.record_sliced_delta(name, manager, &delta, deferred);
                    return Ok(None);
                }
                SliceOutcome::Stopped(reason) => {
                    tracing::info!(collection = %name, next, reason, "the slices of a delta end early");
                    return Ok(None);
                }
            }
            let ratio = SLICE_HOLD.as_secs_f64() / held.as_secs_f64().max(1e-6);
            slice_rows = ((slice_rows as f64 * ratio.clamp(0.25, 2.0)) as usize)
                .clamp(SLICE_ROWS_MIN, SLICE_ROWS_MAX);
            #[cfg(test)]
            BETWEEN_SLICES.with(|hook| {
                if let Some(hook) = hook.borrow_mut().as_mut() {
                    hook();
                }
            });
            let resumed = Instant::now();
            if commit.queued_image_bytes() >= IMAGES_WRITTEN_FROM {
                commit.sync_pending().map_err(StoreError::Io)?;
            }
            // The fuller the next delta, the shorter the pause.
            let share = share * (1.0 - 0.75 * self.room_used_behind_slices(name, manager));
            let pause = held.mul_f64(share).clamp(PAUSE_MIN, PAUSE_MAX);
            std::thread::sleep(pause.saturating_sub(resumed.elapsed()));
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
            slices,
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

    fn list_delta(&self, name: &str, manager: &Arc<SegmentManager>) -> Option<ListedDelta> {
        // An upper bound but for the removals from the base, without stopping
        // the writers of a quiet collection.
        if self.checkpoint_mutations(name, manager) + (manager.backing_removed_count() as u64)
            < SLICED_FROM_ROWS as u64
            && self
                .checkpoint_versions
                .read()
                .get(name)
                .and_then(|version| version.deferred_rows.as_ref())
                .is_none_or(|rows| rows.len() < SLICED_FROM_ROWS)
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
        // Rows behind the last one of the base are prepared while writers run,
        // and go in many at a time. A slice of them costs four times as much.
        let trees = self.btree_indices.read();
        let last = trees.get(name)?.last_key().ok()??;
        drop(trees);
        let changed = rows.partition_point(|id| id.raw().to_be_bytes()[..] <= last[..]);
        if changed < SLICED_FROM_ROWS || self.delta_not_ready(name, manager, &rows).is_some() {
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

    #[allow(clippy::too_many_arguments)]
    fn publish_delta_slice(
        &self,
        pager: &Pager,
        commit: &StoreCommitCoordinator,
        name: &str,
        manager: &Arc<SegmentManager>,
        delta: &ListedDelta,
        rows: &[EntityId],
        changed: &mut ChangedSince,
        held: &mut Duration,
    ) -> Result<SliceOutcome, StoreError> {
        struct InterruptedOwnership<'a> {
            pager: &'a Pager,
            active: bool,
        }
        impl Drop for InterruptedOwnership<'_> {
            fn drop(&mut self) {
                if self.active {
                    self.pager.fence_interrupted_ownership();
                }
            }
        }

        // The locks in the checkpoint's order.
        let _publication = self.lock_publication_for_pages();
        let started = Instant::now();
        let pending_vault = self.pending_vault_versions.read();
        if !self.count_builds.read().is_empty() {
            return Ok(SliceOutcome::Stopped("a projection is being built"));
        }
        let ready = self.volume_deltas.take_ready_prewrite_waiting()?;
        let _ownership = pager.lock_ownership_mutations();
        let mut interrupted = InterruptedOwnership {
            pager,
            active: ready.is_some(),
        };
        let active = self.ownership_active_epoch.load(Ordering::Acquire);
        let (epoch, pages) = match ready {
            Some((epoch, pages)) if epoch == active => (epoch, pages),
            Some(_) => {
                return Err(StoreError::Io(std::io::Error::other(
                    "the ownership epoch of a delta's slices is no longer active",
                )))
            }
            None if active == 0 => {
                commit.sync_pending().map_err(StoreError::Io)?;
                commit.force_sync().map_err(StoreError::Io)?;
                let epoch = commit
                    .next_page_ownership_epoch(self)
                    .map_err(StoreError::Io)?;
                commit
                    .begin_page_ownership_epoch(self, epoch)
                    .map_err(StoreError::Io)?;
                interrupted.active = true;
                (epoch, Vec::new())
            }
            None => return Ok(SliceOutcome::Stopped("another ownership epoch is active")),
        };
        self.volume_deltas.begin_checkpoint_phase_accum();
        let outcome =
            self.write_delta_slice(name, manager, delta, rows, changed, &pending_vault)?;
        #[cfg(test)]
        if super::impl_pages::checkpoint_kill_is_armed("exchange") {
            pager.flush_some_dirty(3).expect("a part of the pages");
            super::impl_pages::checkpoint_kill_point("exchange");
        }
        let resumed = self.volume_deltas.begin_prewrite_streaming(epoch);
        debug_assert!(resumed, "the publication lock keeps other epochs out");
        self.volume_deltas.finish_prewrite_streaming(epoch, pages);
        interrupted.active = false;
        *held = started.elapsed();
        Ok(outcome)
    }

    fn write_delta_slice(
        &self,
        name: &str,
        manager: &Arc<SegmentManager>,
        delta: &ListedDelta,
        rows: &[EntityId],
        changed: &mut ChangedSince,
        pending_vault: &HashSet<EntityId>,
    ) -> Result<SliceOutcome, StoreError> {
        let (visibility_revision, excluded, untracked_visibility_revision) =
            self.snapshot_manager.get().map_or_else(
                || (0, Default::default(), 0),
                |snapshots| snapshots.checkpoint_projection_state(),
            );
        // Only a whole copy leaves out references to a hidden record.
        if !self
            .resident
            .snapshot_excluded_graph_ids(pending_vault, &excluded)
            .is_empty()
        {
            return Ok(SliceOutcome::Stopped("a graph record is hidden"));
        }
        // For writing, as in a checkpoint: a lookup of an index takes no other
        // lock, and must not walk a tree whose pages move.
        let trees = self.btree_indices.write();
        let Some(tree) = trees.get(name).filter(|tree| tree.has_page_proofs()) else {
            return Ok(SliceOutcome::Stopped("the collection has no tree"));
        };
        let versions = self.checkpoint_versions.read();
        let Some(previous) = versions
            .get(name)
            .filter(|version| delta.starts_from(version, manager))
        else {
            return Ok(SliceOutcome::Stopped("another checkpoint took the delta"));
        };
        let Some(newer) = manager.checkpoint_mutations_since(&changed.revisions) else {
            return Ok(SliceOutcome::Stopped("the mutation journal starts anew"));
        };
        changed.rows.extend(newer);
        changed.revisions = manager.checkpoint_revisions();
        let rows: Vec<EntityId> = rows
            .iter()
            .filter(|id| !changed.rows.contains(id))
            .copied()
            .collect();
        if rows.is_empty() {
            return Ok(SliceOutcome::Written(Vec::new()));
        }
        let Some(base_rows) = manager.backing_count_at_root(tree.root_page_id()) else {
            return Ok(SliceOutcome::Stopped("the base has another root"));
        };
        let mut current = CheckpointVersion {
            primary_changes: None,
            manager: Arc::downgrade(manager),
            segments: changed.revisions.clone(),
            visibility_revision,
            untracked_visibility_revision,
            excluded_xids: Arc::new(excluded),
            pending_vault: Arc::new(pending_vault.clone()),
            format_version: self.format_version(),
            deferred_rows: Some(Arc::default()),
            has_unprojected_rows: false,
            publication_deferral: None,
        };
        super::checkpoint_delta::take_declined();
        let written = self.sparse_cold_row_tree(
            name,
            manager,
            tree,
            previous,
            &mut current,
            Some(READER_WAIT),
            None,
            None,
            Some(DeltaSlice {
                rows: &rows,
                base_rows,
            }),
        )?;
        if written.is_some() {
            return Ok(SliceOutcome::Written(
                current
                    .deferred_rows
                    .map_or_else(Vec::new, |rows| rows.to_vec()),
            ));
        }
        Ok(match super::checkpoint_delta::take_declined() {
            Some(declined) if declined.reader => SliceOutcome::Refused,
            declined => {
                SliceOutcome::Stopped(declined.map_or("the delta was refused", |d| d.reason))
            }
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
