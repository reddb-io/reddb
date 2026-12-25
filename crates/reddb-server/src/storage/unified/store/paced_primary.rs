use super::super::checkpoint_cold_append::{classified_row, key_posting, posting, PostingPlan};
use super::super::checkpoint_delta::CopyStage;
use super::super::secondary_index::{
    PublishedSecondaryIndex, SecondaryIndexIdentity, SecondaryIndexSpec, POSTING_RUNS_BYTES_MAX,
    SECONDARY_KEY_BYTES_MAX,
};
use super::*;
use reddb_engine::storage::collection_read::{CollectionCursor, CollectionRead, EncodedRecord};
use reddb_engine::storage::segment_key_lookup::SegmentKeyLookup;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

type Source = Arc<dyn CollectionRead + Send + Sync>;

/// Rows buffered per paced primary staging batch.
/// Server budgets (`>= 16 MiB` staging budget) use 16,384-row batches to slash
/// ownership-epoch and manifest fsync cycles during off-lock first publication
/// (`M-14` Stage 1B). Smaller budgets take as many rows as their batch bytes
/// hold, and at least 4,096.
const STAGED_PRIMARY_BATCH_ROWS_EDGE: usize = 4_096;
const STAGED_PRIMARY_BATCH_ROWS_SERVER: usize = 16_384;
const STAGED_PRIMARY_BATCH_BYTES: usize = 4 * 1024 * 1024;
const STAGED_PRIMARY_BATCH_BYTES_SERVER: usize = 8 * 1024 * 1024;
/// Postings published together, chosen like the rows above. One publication
/// writes the whole catalog and waits for the disk several times, however few
/// postings it carries. A larger one makes the writers wait longer.
const STAGED_INDEX_BATCH_POSTINGS: usize = 8_192;
const STAGED_INDEX_BATCH_POSTINGS_SERVER: usize = 32_768;
const STAGED_INDEX_BATCH_BYTES: usize = 4 * 1024 * 1024;
const STAGED_INDEX_BATCH_BYTES_SERVER: usize = 8 * 1024 * 1024;
/// Memory a buffered row or posting takes besides its own bytes.
const STAGED_ENTRY_OVERHEAD_BYTES: usize = 80;
/// How often a copy writes what changed meanwhile, before it goes to its
/// checkpoint. Each time takes less than the one before, or the writers wait.
const CATCHUP_PASSES_MAX: usize = 16;
/// The part of them written at once.
const CATCHUP_PART_ROWS: usize = 65_536;
const CATCHUP_PART_BYTES: usize = 32 * 1024 * 1024;
/// So few changed rows are written in the hold of the checkpoint.
const OFF_LOCK_CONVERGED_ROWS: usize = 2_048;
/// So many may be left where it does not get better.
const OFF_LOCK_FINAL_CUT_HANDOFF_MAX: usize =
    crate::storage::unified::segment::CHECKPOINT_ROWS_PLANNED / 2;
/// With more the checkpoint copies the collection again, all of it in its hold.
const CHANGES_IN_HOLD_MAX: usize = crate::storage::unified::segment::CHECKPOINT_ROWS_PLANNED * 16;
/// Pages of a copy that wait in memory for the disk: 64 MB.
const STAGED_PAGES_IN_MEMORY_MAX: usize = 4_096;
/// Pages written to the disk in one go: 16 MB. Reads of the file wait for it.
const WRITTEN_BACK_AT_ONCE: usize = 1_024;
/// How often all copies of a checkpoint write what changed since, one after
/// the other, and for how long. Then the checkpoint takes the rest, however
/// much: a writer that is fast enough would keep them going for ever.
const LAST_ROUNDS_MAX: usize = 5;
const LAST_ROUNDS_TIME: std::time::Duration = std::time::Duration::from_secs(3);
/// The part of their speed that is left to the writers in these rounds.
const WRITERS_KEEP: f64 = 0.4;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct PacedPrimaryTelemetry {
    pub eligible: u64,
    pub staged_collections: u64,
    pub catchup_passes: u64,
    pub catchup_rows_applied: u64,
    pub max_changed_ids: u64,
    pub cut_accepted: u64,
    pub cut_aborted_journal_lost: u64,
    pub cut_aborted_delta_limit: u64,
    pub cut_aborted_pass_budget: u64,
    pub cut_aborted_identity_or_state: u64,
    pub cut_aborted_uncommitted_xmin: u64,
    pub final_cut_lock_hold_us_max: u64,
    pub last_fallback_reason: Option<&'static str>,
}

#[cfg(test)]
type CatchupPassHook = Box<dyn FnMut(&str, usize) + Send>;

#[cfg(test)]
thread_local! {
    static CATCHUP_PASS_HOOK: std::cell::RefCell<Option<CatchupPassHook>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
thread_local! {
    static STAGED_PUBLICATIONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
fn fire_catchup_pass_hook(collection: &str, pass: usize) {
    let mut hook = CATCHUP_PASS_HOOK.with(|slot| slot.borrow_mut().take());
    if let Some(mut f) = hook.take() {
        f(collection, pass);
        CATCHUP_PASS_HOOK.with(|slot| {
            let mut slot = slot.borrow_mut();
            if slot.is_none() {
                *slot = Some(f);
            }
        });
    }
}

#[cfg(test)]
pub(super) struct CatchupPassHookGuard;

#[cfg(test)]
impl Drop for CatchupPassHookGuard {
    fn drop(&mut self) {
        CATCHUP_PASS_HOOK.with(|slot| {
            *slot.borrow_mut() = None;
        });
    }
}

#[cfg(test)]
pub(super) fn set_catchup_pass_hook(
    hook: impl FnMut(&str, usize) + Send + 'static,
) -> CatchupPassHookGuard {
    CATCHUP_PASS_HOOK.with(|slot| {
        *slot.borrow_mut() = Some(Box::new(hook));
    });
    CatchupPassHookGuard
}

#[cfg(test)]
thread_local! {
    /// The most pages that a copy of this thread left for the publication.
    static PAGES_LEFT_FOR_THE_HOLD: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
thread_local! {
    /// Runs once, at the end of the next change of a staged tree.
    static STAGED_CHANGE_HOOK: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
fn fire_staged_change_hook() {
    if let Some(hook) = STAGED_CHANGE_HOOK.with(|slot| slot.borrow_mut().take()) {
        hook();
    }
}

/// How often a checkpoint looks for collections to copy ahead.
const COPY_ROUNDS_MAX: usize = 3;

struct StagedCandidate {
    collection: String,
    manager: Arc<SegmentManager>,
    tree: Arc<BTree>,
    base: Option<Source>,
    snapshot_backing_revision: u64,
    snapshot_removed: HashSet<EntityId>,
    secondary_specs: BTreeMap<String, SecondaryIndexSpec>,
    format_version: u32,
    running: super::super::checkpoint_delta::StagingFirstPublicationGuard,
    since: std::time::Instant,
    state: StateToCopyFrom,
}

/// What a copy must know about the open transactions when it starts.
struct StateToCopyFrom {
    excluded: HashSet<u64>,
    pending_vault: HashSet<EntityId>,
    untracked_visibility_revision: u64,
    /// Collections that cannot be copied now.
    references_hidden: HashSet<String>,
}

/// Rows that the copy has as they were before a transaction that is still
/// open. The end of the transaction changes them, and nothing else says so.
#[derive(Default)]
struct DeferredRows(HashMap<u64, Vec<EntityId>>);

impl DeferredRows {
    /// No transaction, but a version of the vault that is not published.
    const VAULT: u64 = 0;

    fn add(&mut self, entity: &UnifiedEntity, open: &HashSet<u64>) {
        let mut found = false;
        let deletions = entity
            .branch_version()
            .into_iter()
            .flat_map(|branch| branch.deletions.iter().map(|(_, xid)| *xid));
        for xid in [entity.xmin, entity.xmax].into_iter().chain(deletions) {
            if open.contains(&xid) {
                self.0.entry(xid).or_default().push(entity.id);
                found = true;
            }
        }
        if !found {
            self.0.entry(Self::VAULT).or_default().push(entity.id);
        }
    }

    fn len(&self) -> usize {
        self.0.values().map(Vec::len).sum()
    }

    fn has_ended(xid: u64, open: &HashSet<u64>) -> bool {
        xid != Self::VAULT && !open.contains(&xid)
    }

    /// The rows of the transactions that have ended meanwhile.
    fn ended<'a>(&'a self, open: &'a HashSet<u64>) -> impl Iterator<Item = EntityId> + 'a {
        self.0
            .iter()
            .filter(|(xid, _)| Self::has_ended(**xid, open))
            .flat_map(|(_, rows)| rows.iter().copied())
    }

    fn still_open(&self, open: &HashSet<u64>) -> Self {
        Self(
            self.0
                .iter()
                .filter(|(xid, _)| !Self::has_ended(**xid, open))
                .map(|(xid, rows)| (*xid, rows.clone()))
                .collect(),
        )
    }
}

struct PreparedKeyIndex {
    indexed: bool,
    tree: Arc<BTree>,
    secondary: BTreeMap<String, PublishedSecondaryIndex>,
}

pub(super) struct PreparedCatchUp {
    pub(super) tree: Arc<BTree>,
    pub(super) key_index: Option<PublishedKeyIndex>,
    pub(super) entity_count: u64,
}

pub(super) struct PreparedCollection {
    pub(super) collection: String,
    pub(super) tree: Arc<BTree>,
    key_index: Option<PreparedKeyIndex>,
    staged_secondary_specs: BTreeMap<String, SecondaryIndexSpec>,
    manager: std::sync::Weak<SegmentManager>,
    version: u32,
    snapshot_backing_revision: u64,
    snapshot_removed: HashSet<EntityId>,
    snapshot_pending_vault: HashSet<EntityId>,
    snapshot_deferred_rows: DeferredRows,
    snapshot_untracked_visibility_revision: u64,
    staged_entity_count: u64,
    running: super::super::checkpoint_delta::StagingFirstPublicationGuard,
    /// Since when `running` collects what it has now.
    since: std::time::Instant,
    /// Changes it collected before, and those of them that were written.
    collected: u64,
    written: u64,
    written_in: std::time::Duration,
}

pub(crate) struct PreparedPrimary {
    /// How often all copies wrote what changed since, and what was left then.
    pub(super) last_rounds: usize,
    pub(super) changes_left: usize,
    collections: HashMap<String, PreparedCollection>,
    sparse_deltas: HashMap<String, super::super::checkpoint_cold_append::PreparedSparseDelta>,
}

impl PreparedPrimary {
    fn changes(&self) -> usize {
        self.collections
            .values()
            .map(PreparedCollection::changes)
            .sum()
    }

    /// Whether it copied collections, which others may wait for.
    pub(crate) fn has_copies(&self) -> bool {
        !self.collections.is_empty()
    }

    pub(super) fn get(&self, collection: &str) -> Option<&PreparedCollection> {
        self.collections.get(collection)
    }

    pub(super) fn sparse_delta(
        &self,
        collection: &str,
    ) -> Option<&super::super::checkpoint_cold_append::PreparedSparseDelta> {
        self.sparse_deltas.get(collection)
    }
}

/// What one publication of staged index postings may carry.
#[derive(Clone, Copy)]
struct IndexBatch {
    postings: usize,
    bytes: usize,
}

/// Off-lock posting run collector that spills to crash-safe retired B-trees
/// when a single index exceeds its staging memory slice.
#[derive(Default)]
struct StagedPostingRun {
    bytes: Vec<u8>,
    spans: Vec<(u32, u16)>,
    spilled: Vec<Arc<BTree>>,
}

impl StagedPostingRun {
    fn push(&mut self, posting: &[u8]) {
        self.spans
            .push((self.bytes.len() as u32, posting.len() as u16));
        self.bytes.extend_from_slice(posting);
    }

    fn bytes(&self) -> usize {
        self.bytes.len() + self.spans.len() * std::mem::size_of::<(u32, u16)>()
    }

    fn is_empty(&self) -> bool {
        self.spans.is_empty() && self.spilled.is_empty()
    }

    fn spill(
        &mut self,
        store: &UnifiedStore,
        pager: &Arc<Pager>,
        batch: IndexBatch,
    ) -> Result<(), StoreError> {
        if self.spans.is_empty() {
            return Ok(());
        }
        let temp = UnifiedStore::new_derived_btree(pager)?;
        self.write_sorted(store, &temp, batch)?;
        self.spilled.push(temp);
        Ok(())
    }

    fn take_sorted_entries(&mut self) -> Vec<(Vec<u8>, Vec<u8>)> {
        let bytes = &self.bytes;
        let posting = |&(start, length): &(u32, u16)| {
            &bytes[start as usize..start as usize + usize::from(length)]
        };
        self.spans
            .sort_unstable_by(|a, b| posting(a).cmp(posting(b)));
        let mut entries = Vec::with_capacity(self.spans.len());
        for span in &self.spans {
            entries.push((posting(span).to_vec(), Vec::new()));
        }
        self.spans.clear();
        self.bytes.clear();
        entries
    }

    /// Write the buffered postings into `tree` in key order. A publication
    /// carries a whole `batch`, copied in smaller parts: its memory stays the
    /// run's own.
    fn write_sorted(
        &mut self,
        store: &UnifiedStore,
        tree: &Arc<BTree>,
        batch: IndexBatch,
    ) -> Result<(), StoreError> {
        let bytes = &self.bytes;
        let posting = |&(start, length): &(u32, u16)| {
            &bytes[start as usize..start as usize + usize::from(length)]
        };
        self.spans
            .sort_unstable_by(|a, b| posting(a).cmp(posting(b)));
        let mut rest = self.spans.as_slice();
        while !rest.is_empty() {
            let mut batch_bytes = 0usize;
            let fitting = rest
                .iter()
                .take(batch.postings)
                .take_while(|(_, length)| {
                    batch_bytes += usize::from(*length) + 8;
                    batch_bytes <= batch.bytes
                })
                .count()
                .max(1);
            let (now, later) = rest.split_at(fitting);
            store.publish_staged(|| {
                let mut part = Vec::with_capacity(now.len().min(STAGED_INDEX_BATCH_POSTINGS));
                for spans in now.chunks(STAGED_INDEX_BATCH_POSTINGS) {
                    part.clear();
                    part.extend(
                        spans
                            .iter()
                            .map(|span| (posting(span).to_vec(), Vec::new())),
                    );
                    store.fill_staged_tree(tree, &part)?;
                }
                Ok(())
            })?;
            rest = later;
        }
        self.spans.clear();
        self.bytes.clear();
        Ok(())
    }

    fn finish_into(
        mut self,
        store: &UnifiedStore,
        pager: &Arc<Pager>,
        target: &Arc<BTree>,
        limit: IndexBatch,
    ) -> Result<(), StoreError> {
        if self.spilled.is_empty() {
            return self.write_sorted(store, target, limit);
        }
        self.spill(store, pager, limit)?;
        // The merge below needs this memory for its batches.
        self.bytes = Vec::new();
        self.spans = Vec::new();
        let failed = |error: BTreeError| StoreError::Io(std::io::Error::other(error.to_string()));
        let mut cursors = Vec::with_capacity(self.spilled.len());
        let mut heads = std::collections::BinaryHeap::with_capacity(self.spilled.len());
        for (run, spilled) in self.spilled.iter().enumerate() {
            let mut cursor = spilled.cursor_first_frozen().map_err(failed)?;
            if let Some((posting, _)) = cursor.next().map_err(failed)? {
                heads.push(std::cmp::Reverse((posting, run)));
            }
            cursors.push(cursor);
        }
        let mut batch = Vec::with_capacity(STAGED_INDEX_BATCH_POSTINGS);
        let mut batch_bytes = 0usize;
        while let Some(std::cmp::Reverse((posting, run))) = heads.pop() {
            let entry_bytes = posting.len() + 8;
            if !batch.is_empty()
                && (batch.len() >= limit.postings
                    || batch_bytes.saturating_add(entry_bytes) > limit.bytes)
            {
                store.write_staged_trees_batch(&[(target, &batch)])?;
                batch.clear();
                batch_bytes = 0;
            }
            batch_bytes = batch_bytes.saturating_add(entry_bytes);
            batch.push((posting, Vec::new()));
            if let Some((next_posting, _)) = cursors[run].next().map_err(failed)? {
                heads.push(std::cmp::Reverse((next_posting, run)));
            }
        }
        if !batch.is_empty() {
            store.write_staged_trees_batch(&[(target, &batch)])?;
        }
        drop(cursors);
        // Spilled temp trees were already added to `retired_btrees` when written.
        Ok(())
    }
}

/// Single-pass off-lock index posting collector fed directly from Phase 2a's
/// in-memory normalized entities (`M-14` Stage 1B), eliminating the redundant
/// Phase 2b B-tree scan and record decode while coalescing all non-spilled
/// index writes into minimal joint multi-tree ownership epochs.
struct StagedIndexCollector {
    indexed: bool,
    key_run: StagedPostingRun,
    sec_builds: Vec<(String, SecondaryIndexSpec, StagedPostingRun)>,
    per_run_bytes: usize,
    key_buf: [u8; SECONDARY_KEY_BYTES_MAX],
}

impl StagedIndexCollector {
    fn new(
        secondary_specs: &BTreeMap<String, SecondaryIndexSpec>,
        index_run_budget: usize,
    ) -> Self {
        let num_runs = 1 + secondary_specs.len();
        let per_run_bytes = (index_run_budget / num_runs).max(128 * 1024);
        let sec_builds = secondary_specs
            .iter()
            .map(|(name, spec)| (name.clone(), spec.clone(), StagedPostingRun::default()))
            .collect();
        Self {
            indexed: true,
            key_run: StagedPostingRun::default(),
            sec_builds,
            per_run_bytes,
            key_buf: [0u8; SECONDARY_KEY_BYTES_MAX],
        }
    }

    /// Pure in-memory posting projection (zero locks, zero I/O) safe to run
    /// inside `SegmentManager::get_with`.
    fn record_entity(&mut self, entity: &UnifiedEntity) -> Result<(), StoreError> {
        if self.indexed {
            if matches!(&entity.data, EntityData::Row(row) if row.named.is_none()
                && row.schema.is_none() && !row.columns.is_empty())
            {
                self.indexed = false;
                self.key_run = StagedPostingRun::default();
            } else if let Some(key) = SegmentKeyLookup::key(entity) {
                let fingerprint = reddb_file::native_key_index::fingerprint(key);
                let candidate =
                    reddb_file::native_key_index::encode_candidate(&fingerprint, entity.id.raw());
                self.key_run.push(&candidate);
            }
        }
        for (_, spec, run) in &mut self.sec_builds {
            let Some(length) = spec.projector.project(entity, &mut self.key_buf)? else {
                continue;
            };
            if length > self.key_buf.len() {
                return Err(StoreError::Serialization(
                    "secondary key exceeds its bounded buffer".into(),
                ));
            }
            let mut posting = [0u8; SECONDARY_KEY_BYTES_MAX + 8];
            posting[..length].copy_from_slice(&self.key_buf[..length]);
            posting[length..length + 8].copy_from_slice(&entity.id.raw().to_be_bytes());
            run.push(&posting[..length + 8]);
        }
        Ok(())
    }

    /// Spill oversized runs strictly outside any segment shard lock.
    fn maybe_spill(
        &mut self,
        store: &UnifiedStore,
        pager: &Arc<Pager>,
        batch: IndexBatch,
    ) -> Result<(), StoreError> {
        if self.indexed && self.key_run.bytes() >= self.per_run_bytes {
            self.key_run.spill(store, pager, batch)?;
        }
        for (_, _, run) in &mut self.sec_builds {
            if run.bytes() >= self.per_run_bytes {
                run.spill(store, pager, batch)?;
            }
        }
        Ok(())
    }

    fn finish(
        mut self,
        store: &UnifiedStore,
        pager: &Arc<Pager>,
        batch: IndexBatch,
    ) -> Result<PreparedKeyIndex, StoreError> {
        let key_tree = UnifiedStore::new_derived_btree(pager)?;
        let mut sec_trees: Vec<(String, SecondaryIndexSpec, Arc<BTree>, StagedPostingRun)> =
            Vec::with_capacity(self.sec_builds.len());
        for (name, spec, run) in self.sec_builds {
            sec_trees.push((name, spec, UnifiedStore::new_derived_btree(pager)?, run));
        }

        // Sort every non-spilled run completely off-lock and pack slices across
        // key + secondary trees into joint multi-tree ownership epochs.
        let mut sorted_runs: Vec<(Arc<BTree>, Vec<(Vec<u8>, Vec<u8>)>)> = Vec::new();
        let mut spilled_runs: Vec<(Arc<BTree>, StagedPostingRun)> = Vec::new();

        if self.indexed && !self.key_run.is_empty() {
            if self.key_run.spilled.is_empty() {
                sorted_runs.push((Arc::clone(&key_tree), self.key_run.take_sorted_entries()));
            } else {
                spilled_runs.push((Arc::clone(&key_tree), self.key_run));
            }
        }
        for (_, _, tree, run) in &mut sec_trees {
            let mut run = std::mem::take(run);
            if run.is_empty() {
                continue;
            }
            if run.spilled.is_empty() {
                sorted_runs.push((Arc::clone(tree), run.take_sorted_entries()));
            } else {
                spilled_runs.push((Arc::clone(tree), run));
            }
        }

        if !sorted_runs.is_empty() {
            let mut pending: Vec<(Arc<BTree>, Vec<(Vec<u8>, Vec<u8>)>)> = Vec::new();
            let mut pending_postings = 0usize;
            let mut pending_bytes = 0usize;
            let flush_joint = |pending: &mut Vec<(Arc<BTree>, Vec<(Vec<u8>, Vec<u8>)>)>,
                               pending_postings: &mut usize,
                               pending_bytes: &mut usize|
             -> Result<(), StoreError> {
                if pending.is_empty() {
                    return Ok(());
                }
                let refs: Vec<(&Arc<BTree>, &[(Vec<u8>, Vec<u8>)])> = pending
                    .iter()
                    .map(|(tree, entries)| (tree, entries.as_slice()))
                    .collect();
                store.write_staged_trees_batch(&refs)?;
                pending.clear();
                *pending_postings = 0;
                *pending_bytes = 0;
                Ok(())
            };

            for (tree, entries) in sorted_runs {
                let mut current_chunk: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
                for entry in entries {
                    let entry_bytes = entry.0.len() + 8;
                    if (pending_postings > 0 || !current_chunk.is_empty())
                        && (pending_postings.saturating_add(current_chunk.len()) >= batch.postings
                            || pending_bytes.saturating_add(entry_bytes) > batch.bytes)
                    {
                        if !current_chunk.is_empty() {
                            pending_postings = pending_postings.saturating_add(current_chunk.len());
                            pending.push((Arc::clone(&tree), std::mem::take(&mut current_chunk)));
                        }
                        flush_joint(&mut pending, &mut pending_postings, &mut pending_bytes)?;
                    }
                    pending_bytes = pending_bytes.saturating_add(entry_bytes);
                    current_chunk.push(entry);
                }
                if !current_chunk.is_empty() {
                    pending_postings = pending_postings.saturating_add(current_chunk.len());
                    pending.push((tree, current_chunk));
                }
            }
            flush_joint(&mut pending, &mut pending_postings, &mut pending_bytes)?;
        }

        for (tree, run) in spilled_runs {
            run.finish_into(store, pager, &tree, batch)?;
        }

        let secondary = sec_trees
            .into_iter()
            .map(|(name, spec, tree, _)| {
                (
                    name,
                    PublishedSecondaryIndex {
                        identity: spec.identity,
                        tree,
                    },
                )
            })
            .collect();

        Ok(PreparedKeyIndex {
            indexed: self.indexed,
            tree: key_tree,
            secondary,
        })
    }
}

impl PreparedCollection {
    /// Catch up this off-lock staged collection to the authoritative state
    /// under `vault_publication_lock` and the active checkpoint ownership epoch.
    ///
    /// Returns `Ok(None)` (fail closed to full synchronous rebuild) only if
    /// segment consolidation/overflow invalidated mutation tracking, the
    /// backing changed concurrently, a row references a hidden graph record,
    /// or more than `CHANGES_IN_HOLD_MAX` rows changed since the last pass.
    pub(super) fn catch_up_in_checkpoint(
        &self,
        store: &UnifiedStore,
        manager: &Arc<SegmentManager>,
        excluded: &HashSet<u64>,
        pending_vault_versions: &HashSet<EntityId>,
        untracked_visibility_revision: u64,
        references_hidden: bool,
        version: &mut CheckpointVersion,
    ) -> Result<Option<PreparedCatchUp>, StoreError> {
        let cut_started = std::time::Instant::now();
        self.running.set_stage(CopyStage::Checkpoint);
        let record_cut_hold = || {
            let hold_us = cut_started.elapsed().as_micros() as u64;
            let mut t = store.paced_primary_telemetry.lock();
            t.final_cut_lock_hold_us_max = t.final_cut_lock_hold_us_max.max(hold_us);
        };
        if references_hidden
            || self.version != store.format_version()
            || !self.manager.ptr_eq(&Arc::downgrade(manager))
            || self.snapshot_backing_revision != manager.backing_revision()
            || self.snapshot_untracked_visibility_revision != untracked_visibility_revision
            || store.ownership_active_epoch.load(Ordering::Acquire) == 0
        {
            record_cut_hold();
            let mut t = store.paced_primary_telemetry.lock();
            t.cut_aborted_identity_or_state += 1;
            t.last_fallback_reason = Some("identity or visibility state changed before final cut");
            return Ok(None);
        }

        let Some(mutated_ids) = self.running.changes.take() else {
            record_cut_hold();
            let mut t = store.paced_primary_telemetry.lock();
            t.cut_aborted_journal_lost += 1;
            t.last_fallback_reason =
                Some("more changes than a copy may collect, before the final cut");
            return Ok(None);
        };
        let current_removed_vec = manager.backing_removed_rows();
        let mut delta_ids: BTreeSet<EntityId> = mutated_ids.into_iter().collect();
        for &id in &current_removed_vec {
            if !self.snapshot_removed.contains(&id) {
                delta_ids.insert(id);
            }
        }
        delta_ids.extend(self.snapshot_deferred_rows.ended(excluded));
        delta_ids.extend(
            self.snapshot_pending_vault
                .symmetric_difference(pending_vault_versions)
                .copied(),
        );
        // The copy has the rows of a transaction that is still open as they
        // have to be. The next delta must know them.
        let still_open: BTreeSet<EntityId> = self
            .snapshot_deferred_rows
            .still_open(excluded)
            .0
            .into_values()
            .flatten()
            .filter(|id| !delta_ids.contains(id))
            .collect();
        for id in still_open {
            version.remember_deferred_row(id);
        }
        {
            let mut t = store.paced_primary_telemetry.lock();
            t.max_changed_ids = t.max_changed_ids.max(delta_ids.len() as u64);
        }
        if delta_ids.len() > CHANGES_IN_HOLD_MAX {
            record_cut_hold();
            let mut t = store.paced_primary_telemetry.lock();
            t.cut_aborted_delta_limit += 1;
            t.last_fallback_reason = Some("too many changes for the final cut");
            return Ok(None);
        }

        let specs_guard = store.secondary_index_specs.read();
        let specs = specs_guard.get(&self.collection);

        // Check whether every currently declared secondary index spec is
        // already present in our staged key & secondary index generation.
        // Extra pre-staged trees (e.g. speculative count index on direct
        // `store.persist()` calls, or an index dropped during staging) are
        // simply omitted and stay in `retired_btrees` for reclamation.
        let mut active_secondary_names: Vec<String> = Vec::new();
        let mut relabeled: HashMap<String, SecondaryIndexIdentity> = HashMap::new();
        let mut can_reuse_key_index = self.key_index.as_ref().is_some_and(|pki| {
            let Some(specs) = specs else {
                return true;
            };
            for (name, spec) in specs {
                let Some(idx) = pki.secondary.get(name) else {
                    return false;
                };
                if spec.identity != idx.identity {
                    if spec.predecessors.contains(&idx.identity) {
                        relabeled.insert(name.clone(), spec.identity.clone());
                    } else {
                        return false;
                    }
                }
                active_secondary_names.push(name.clone());
            }
            true
        });

        let build_published_key_index =
            |pki: &PreparedKeyIndex,
             active_names: &[String],
             relabel: &HashMap<String, SecondaryIndexIdentity>| {
                let mut secondary = BTreeMap::new();
                for name in active_names {
                    if let Some(idx) = pki.secondary.get(name) {
                        let mut entry = idx.clone();
                        if let Some(identity) = relabel.get(name) {
                            entry.identity = identity.clone();
                        }
                        secondary.insert(name.clone(), entry);
                    }
                }
                PublishedKeyIndex {
                    indexed: pki.indexed,
                    source: Arc::downgrade(&self.tree),
                    tree: Arc::clone(&pki.tree),
                    secondary,
                }
            };

        // Fast path: zero post-cutoff changes and zero deferred rows to revisit.
        if delta_ids.is_empty() {
            let key_index = if can_reuse_key_index {
                self.key_index
                    .as_ref()
                    .map(|pki| build_published_key_index(pki, &active_secondary_names, &relabeled))
            } else {
                None
            };
            record_cut_hold();
            store.paced_primary_telemetry.lock().cut_accepted += 1;
            return Ok(Some(PreparedCatchUp {
                tree: Arc::clone(&self.tree),
                key_index,
                entity_count: self.staged_entity_count,
            }));
        }

        let current_removed_set: HashSet<EntityId> = current_removed_vec.into_iter().collect();
        let read_limit = store
            .config
            .resident_memory_bytes_max
            .and_then(|limit| usize::try_from(limit).ok())
            .unwrap_or(usize::MAX);
        let dense_rows = store.dense_checkpoint_rows(&self.collection);
        let format_version = store.format_version();

        let mut upserts: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
        let mut deletes: Vec<EntityId> = Vec::new();
        let mut entity_count_delta: i128 = 0;
        let mut postings = PostingPlan::new(store.posting_limits());
        let mut probe = self.tree.sorted_probe();
        let decode_limit = 1024 * 1024;

        for id in delta_ids {
            let key_bytes = id.raw().to_be_bytes();
            let old_bytes = probe
                .get(&key_bytes, read_limit)
                .map_err(|e| StoreError::Io(std::io::Error::other(e.to_string())))?;

            // Load current authoritative entity + metadata from the manager.
            let mut current_entity = manager.get_with(id, |entity| entity.clone());
            let mut current_metadata = if current_entity.is_some() {
                manager.get_metadata(id)
            } else {
                None
            };
            if current_entity.is_none()
                && old_bytes.is_some()
                && manager.has_backing()
                && !current_removed_set.contains(&id)
            {
                current_entity = manager.try_get(id, read_limit)?;
                if current_entity.is_some() {
                    current_metadata = manager.try_get_metadata(id, read_limit)?;
                }
            }

            // Decode old staged entity when needed for hidden-xmin verification
            // or index posting reconciliation.
            let mut old_entity: Option<UnifiedEntity> = None;
            let need_old_decode = old_bytes.is_some()
                && (can_reuse_key_index
                    || current_entity.as_ref().is_some_and(|e| {
                        pending_vault_versions.contains(&e.id) || excluded.contains(&e.xmin)
                    }));
            if need_old_decode {
                if let Some(bytes) = old_bytes.as_ref() {
                    if bytes.len() > decode_limit {
                        if can_reuse_key_index {
                            can_reuse_key_index = false;
                        }
                    } else {
                        let record = EncodedRecord {
                            id,
                            bytes: bytes.clone(),
                        };
                        match record.decode_with_budget(format_version, decode_limit) {
                            Ok((entity, _)) => {
                                if can_reuse_key_index && !classified_row(&entity) {
                                    can_reuse_key_index = false;
                                }
                                old_entity = Some(entity);
                            }
                            Err(StoreError::ReadLimitExceeded { .. }) => {
                                can_reuse_key_index = false;
                            }
                            Err(error) => return Err(error),
                        }
                    }
                }
            }

            let mut published_after: Option<UnifiedEntity> = None;
            let mut new_bytes: Option<Vec<u8>> = None;

            if let Some(mut entity) = current_entity {
                let hidden =
                    pending_vault_versions.contains(&entity.id) || excluded.contains(&entity.xmin);
                let normalize_xmax = excluded.contains(&entity.xmax);
                let normalize_branch = entity.branch_version().is_some_and(|branch| {
                    branch
                        .deletions
                        .iter()
                        .any(|(_, xid)| excluded.contains(xid))
                });
                if hidden || normalize_xmax || normalize_branch {
                    version.remember_deferred_row(entity.id);
                }
                if hidden {
                    // If our off-lock scan accidentally captured this
                    // uncommitted row (matching xmin), remove it from the
                    // staged tree; otherwise fail closed so we never drop an
                    // older committed image.
                    if old_bytes.is_some() {
                        let old_xmin = match &old_entity {
                            Some(e) => Some(e.xmin),
                            None => old_bytes
                                .as_ref()
                                .map(|b| {
                                    let rec = EncodedRecord {
                                        id,
                                        bytes: b.clone(),
                                    };
                                    rec.decode_with_budget(format_version, read_limit)
                                        .map(|(e, _)| e.xmin)
                                })
                                .transpose()?,
                        };
                        if old_xmin != Some(entity.xmin) {
                            record_cut_hold();
                            let mut t = store.paced_primary_telemetry.lock();
                            t.cut_aborted_uncommitted_xmin += 1;
                            t.last_fallback_reason =
                                Some("uncommitted xmin mismatch on hidden row at final cut");
                            return Ok(None);
                        }
                    }
                } else {
                    if normalize_xmax {
                        entity.xmax = 0;
                    }
                    if normalize_branch {
                        entity.retain_branch_deletions(|xid| !excluded.contains(&xid));
                    }
                    let encoded = serialize_paged_entity_record_with_compression(
                        &entity,
                        current_metadata.as_ref(),
                        format_version,
                        dense_rows.as_ref().and_then(|select| select(&entity)),
                    );
                    if can_reuse_key_index && !classified_row(&entity) {
                        can_reuse_key_index = false;
                    }
                    new_bytes = Some(encoded);
                    published_after = Some(entity);
                }
            }

            match (&old_bytes, &new_bytes) {
                (Some(old), Some(new)) if old == new => {
                    // Identical published image — no data or index update needed.
                    continue;
                }
                (None, None) => {
                    continue;
                }
                (Some(_), None) => {
                    deletes.push(id);
                    entity_count_delta -= 1;
                }
                (None, Some(new)) => {
                    upserts.push((key_bytes.to_vec(), new.clone()));
                    entity_count_delta += 1;
                }
                (Some(_), Some(new)) => {
                    upserts.push((key_bytes.to_vec(), new.clone()));
                }
            }

            if can_reuse_key_index {
                if let Some(pki) = &self.key_index {
                    if pki.indexed {
                        let before_key = old_entity.as_ref().and_then(key_posting);
                        let after_key = published_after.as_ref().and_then(key_posting);
                        if !postings.add(&pki.tree, before_key, after_key)? {
                            can_reuse_key_index = false;
                        }
                    }
                    if can_reuse_key_index {
                        if let Some(specs) = specs {
                            for name in &active_secondary_names {
                                let idx = &pki.secondary[name];
                                let projector = specs[name].projector.as_ref();
                                let before = old_entity
                                    .as_ref()
                                    .map(|row| posting(projector, row))
                                    .transpose()?
                                    .flatten();
                                let after = published_after
                                    .as_ref()
                                    .map(|row| posting(projector, row))
                                    .transpose()?
                                    .flatten();
                                if !postings.add(&idx.tree, before, after)? {
                                    can_reuse_key_index = false;
                                    break;
                                }
                            }
                        }
                    }
                }
            }
        }
        drop(probe);

        // Validate posting plan against staged index trees BEFORE mutating any
        // tree; any discrepancy cleanly falls back to `checkpoint_key_indices`.
        if can_reuse_key_index && !postings.is_empty() && !postings.matches_its_trees()? {
            can_reuse_key_index = false;
        }

        // Apply post-cutoff data delta to the unpublished staged primary tree
        // inside the checkpoint's active ownership epoch.
        let mut batch = Vec::new();
        let mut batch_bytes = 0usize;
        for (key, value) in upserts {
            let entry_bytes = key.len() + value.len();
            if !batch.is_empty()
                && (batch.len() >= CHECKPOINT_BATCH_ROWS
                    || batch_bytes.saturating_add(entry_bytes) > CHECKPOINT_BATCH_BYTES)
            {
                self.tree
                    .upsert_batch_sorted(&batch)
                    .map_err(|e| StoreError::Io(std::io::Error::other(e.to_string())))?;
                batch.clear();
                batch_bytes = 0;
            }
            batch_bytes = batch_bytes.saturating_add(entry_bytes);
            batch.push((key, value));
        }
        if !batch.is_empty() {
            self.tree
                .upsert_batch_sorted(&batch)
                .map_err(|e| StoreError::Io(std::io::Error::other(e.to_string())))?;
        }
        for id in deletes {
            let _ = self
                .tree
                .delete(&id.raw().to_be_bytes())
                .map_err(|e| StoreError::Io(std::io::Error::other(e.to_string())))?;
        }

        let key_index = if can_reuse_key_index {
            if !postings.is_empty() {
                let _ = postings.apply()?;
            }
            self.key_index
                .as_ref()
                .map(|pki| build_published_key_index(pki, &active_secondary_names, &relabeled))
        } else {
            None
        };

        let final_count = (self.staged_entity_count as i128)
            .checked_add(entity_count_delta)
            .and_then(|v| u64::try_from(v).ok())
            .ok_or_else(|| {
                StoreError::Serialization("staged collection entity count underflow".into())
            })?;

        record_cut_hold();
        store.paced_primary_telemetry.lock().cut_accepted += 1;
        Ok(Some(PreparedCatchUp {
            tree: Arc::clone(&self.tree),
            key_index,
            entity_count: final_count,
        }))
    }

    /// Write what changed since the copy, outside the hold of its checkpoint
    /// (`M-14` Stage 1).
    ///
    /// Keeps the last proven durable cut untouched on disk: every write targets
    /// only unpublished `retired_btrees` inside brief page-ownership epochs.
    /// `Ok(true)` if what is left fits the hold; the caller's checkpoint may
    /// find more, see `preparation_is_behind`. `Ok(false)` if this copy cannot
    /// be used.
    fn catch_up_off_lock_bounded(
        &mut self,
        store: &UnifiedStore,
        manager: &Arc<SegmentManager>,
        primary_batch_rows: usize,
        batch_byte_limit: usize,
        read_limit: usize,
        converged_rows: usize,
        passes_max: usize,
    ) -> Result<bool, StoreError> {
        let mut slower = 1.0;
        let mut prev_delta_len = usize::MAX;
        let dense_rows = store.dense_checkpoint_rows(&self.collection);
        let decode_limit = 1024 * 1024;
        self.running.set_stage(CopyStage::Writing);

        for pass in 0..passes_max {
            #[cfg(test)]
            fire_catchup_pass_hook(&self.collection, pass);

            // Brief metadata-only capture under `vault_publication_lock`.
            let (
                mutated_ids,
                next_removed_vec,
                next_excluded,
                next_pending_vault,
                next_untracked_vis,
                specs,
            ) = {
                let _publication = store.vault_publication_lock.lock();
                let (_, excluded, untracked_visibility_revision) =
                    store.snapshot_manager.get().map_or_else(
                        || (0, HashSet::new(), 0),
                        |s| s.checkpoint_projection_state(),
                    );
                let pending = store.pending_vault_versions.read().clone();
                let hidden_graph_ids = store
                    .resident
                    .snapshot_excluded_graph_ids(&pending, &excluded);
                if store
                    .resident
                    .collections_referencing_excluded(&hidden_graph_ids, &pending, &excluded)
                    .contains(&self.collection)
                    || !self.is_of(store, manager)
                {
                    let mut t = store.paced_primary_telemetry.lock();
                    t.cut_aborted_identity_or_state += 1;
                    t.last_fallback_reason =
                        Some("identity or state changed during off-lock catch-up");
                    return Ok(false);
                }
                let entries = self.running.changes.entries();
                let Some(mutated_ids) = self.running.changes.take() else {
                    let mut t = store.paced_primary_telemetry.lock();
                    t.cut_aborted_journal_lost += 1;
                    t.last_fallback_reason = Some("more changes than a copy may collect");
                    return Ok(false);
                };
                self.collected += entries as u64;
                let specs = store
                    .secondary_index_specs
                    .read()
                    .get(&self.collection)
                    .cloned();
                (
                    mutated_ids,
                    manager.backing_removed_rows(),
                    excluded,
                    pending,
                    untracked_visibility_revision,
                    specs,
                )
            };
            let since = std::mem::replace(&mut self.since, std::time::Instant::now());
            let mut delta_ids = mutated_ids.clone();
            delta_ids.extend(
                next_removed_vec
                    .iter()
                    .filter(|id| !self.snapshot_removed.contains(id)),
            );
            delta_ids.extend(
                self.snapshot_pending_vault
                    .symmetric_difference(&next_pending_vault)
                    .copied(),
            );
            delta_ids.extend(self.snapshot_deferred_rows.ended(&next_excluded));
            let mut next_deferred_rows = self.snapshot_deferred_rows.still_open(&next_excluded);
            delta_ids.sort_unstable();
            delta_ids.dedup();
            let delta_len = delta_ids.len();
            {
                let mut t = store.paced_primary_telemetry.lock();
                t.max_changed_ids = t.max_changed_ids.max(delta_len as u64);
            }
            let keeps_up = delta_len <= prev_delta_len / 4 * 3;
            if delta_len <= converged_rows
                || (!keeps_up && delta_len <= OFF_LOCK_FINAL_CUT_HANDOFF_MAX)
            {
                self.collected = self.collected.saturating_sub(mutated_ids.len() as u64);
                self.since = since;
                self.running.changes.put_back(mutated_ids);
                return Ok(true);
            }
            if !keeps_up {
                // The writers are as fast as this. Slower and slower, until it
                // gets less.
                slower /= 2.0;
                let arrived = mutated_ids.len() as f64 / since.elapsed().as_secs_f64().max(0.001);
                store.pace_writers(slower * self.speed().min(arrived), self.collected);
            }
            drop(mutated_ids);
            let next_removed_set: HashSet<EntityId> = next_removed_vec.into_iter().collect();

            // Check whether staged index trees still cover all active secondary specs.
            // We update EVERY spec in `self.staged_secondary_specs` (including
            // pre-staged `red.count`, which may not be registered in
            // `store.secondary_index_specs` yet before `prepare_paged_counts()`)
            // so all staged index trees remain 100% in lockstep with `self.tree`.
            let mut can_reuse_key_index = self.key_index.as_ref().is_some_and(|pki| {
                let Some(specs) = specs.as_ref() else {
                    return true;
                };
                for (name, spec) in specs {
                    let Some(idx) = pki.secondary.get(name) else {
                        return false;
                    };
                    if spec.identity != idx.identity && !spec.predecessors.contains(&idx.identity) {
                        return false;
                    }
                }
                true
            });

            // Build primary + posting delta completely off-lock against our
            // exclusively owned staged trees.
            let mut entity_count_delta: i128 = 0;
            let format_version = self.version;
            let mut delta_ids = delta_ids.into_iter().peekable();
            while delta_ids.peek().is_some() {
                store.volume_deltas.keep_pace();
                let mut upserts: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
                let mut deletes: Vec<EntityId> = Vec::new();
                let mut part_rows = 0usize;
                let mut part_bytes = 0usize;
                let mut postings = PostingPlan::new(store.posting_limits());
                let mut probe = self.tree.sorted_probe();

                while part_rows < CATCHUP_PART_ROWS && part_bytes < CATCHUP_PART_BYTES {
                    let Some(id) = delta_ids.next() else {
                        break;
                    };
                    part_rows += 1;
                    let key_bytes = id.raw().to_be_bytes();
                    let old_bytes = probe
                        .get(&key_bytes, read_limit)
                        .map_err(|e| StoreError::Io(std::io::Error::other(e.to_string())))?;

                    let mut current_entity = manager.get_with(id, |entity| entity.clone());
                    let mut current_metadata = if current_entity.is_some() {
                        manager.get_metadata(id)
                    } else {
                        None
                    };
                    if current_entity.is_none()
                        && old_bytes.is_some()
                        && manager.has_backing()
                        && !next_removed_set.contains(&id)
                    {
                        current_entity = manager.try_get(id, read_limit)?;
                        if current_entity.is_some() {
                            current_metadata = manager.try_get_metadata(id, read_limit)?;
                        }
                    }

                    let mut old_entity: Option<UnifiedEntity> = None;
                    let need_old_decode = old_bytes.is_some()
                        && (can_reuse_key_index
                            || current_entity.as_ref().is_some_and(|e| {
                                next_pending_vault.contains(&e.id)
                                    || next_excluded.contains(&e.xmin)
                            }));
                    if need_old_decode {
                        if let Some(bytes) = old_bytes.as_ref() {
                            if bytes.len() > decode_limit {
                                can_reuse_key_index = false;
                            } else {
                                let record = EncodedRecord {
                                    id,
                                    bytes: bytes.clone(),
                                };
                                match record.decode_with_budget(format_version, decode_limit) {
                                    Ok((entity, _)) => {
                                        if can_reuse_key_index && !classified_row(&entity) {
                                            can_reuse_key_index = false;
                                        }
                                        old_entity = Some(entity);
                                    }
                                    Err(StoreError::ReadLimitExceeded { .. }) => {
                                        can_reuse_key_index = false;
                                    }
                                    Err(error) => return Err(error),
                                }
                            }
                        }
                    }

                    let mut published_after: Option<UnifiedEntity> = None;
                    let mut new_bytes: Option<Vec<u8>> = None;

                    if let Some(mut entity) = current_entity {
                        let hidden = next_pending_vault.contains(&entity.id)
                            || next_excluded.contains(&entity.xmin);
                        let normalize_xmax = next_excluded.contains(&entity.xmax);
                        let normalize_branch = entity.branch_version().is_some_and(|branch| {
                            branch
                                .deletions
                                .iter()
                                .any(|(_, xid)| next_excluded.contains(xid))
                        });
                        if hidden || normalize_xmax || normalize_branch {
                            if next_deferred_rows.len() >= self.running.changes_max {
                                let mut t = store.paced_primary_telemetry.lock();
                                t.cut_aborted_delta_limit += 1;
                                t.last_fallback_reason =
                                    Some("deferred row budget exceeded during off-lock catch-up");
                                return Ok(false);
                            }
                            next_deferred_rows.add(&entity, &next_excluded);
                        }
                        if hidden {
                            if old_bytes.is_some() {
                                let old_xmin = match &old_entity {
                                    Some(e) => Some(e.xmin),
                                    None => old_bytes
                                        .as_ref()
                                        .map(|b| {
                                            let rec = EncodedRecord {
                                                id,
                                                bytes: b.clone(),
                                            };
                                            rec.decode_with_budget(format_version, read_limit)
                                                .map(|(e, _)| e.xmin)
                                        })
                                        .transpose()?,
                                };
                                if old_xmin != Some(entity.xmin) {
                                    let mut t = store.paced_primary_telemetry.lock();
                                    t.cut_aborted_uncommitted_xmin += 1;
                                    t.last_fallback_reason = Some(
                                    "uncommitted xmin mismatch on hidden row during off-lock catch-up",
                                );
                                    return Ok(false);
                                }
                            }
                        } else {
                            if normalize_xmax {
                                entity.xmax = 0;
                            }
                            if normalize_branch {
                                entity.retain_branch_deletions(|xid| !next_excluded.contains(&xid));
                            }
                            let encoded = serialize_paged_entity_record_with_compression(
                                &entity,
                                current_metadata.as_ref(),
                                format_version,
                                dense_rows.as_ref().and_then(|select| select(&entity)),
                            );
                            if can_reuse_key_index && !classified_row(&entity) {
                                can_reuse_key_index = false;
                            }
                            new_bytes = Some(encoded);
                            published_after = Some(entity);
                        }
                    }

                    match (&old_bytes, &new_bytes) {
                        (Some(old), Some(new)) if old == new => continue,
                        (None, None) => continue,
                        (Some(_), None) => {
                            deletes.push(id);
                            entity_count_delta -= 1;
                        }
                        (None, Some(new)) => {
                            part_bytes = part_bytes.saturating_add(new.len() + 8);
                            upserts.push((key_bytes.to_vec(), new.clone()));
                            entity_count_delta += 1;
                        }
                        (Some(_), Some(new)) => {
                            part_bytes = part_bytes.saturating_add(new.len() + 8);
                            upserts.push((key_bytes.to_vec(), new.clone()));
                        }
                    }

                    if can_reuse_key_index {
                        if let Some(pki) = &self.key_index {
                            if pki.indexed {
                                let before_key = old_entity.as_ref().and_then(key_posting);
                                let after_key = published_after.as_ref().and_then(key_posting);
                                if !postings.add(&pki.tree, before_key, after_key)? {
                                    can_reuse_key_index = false;
                                }
                            }
                            if can_reuse_key_index {
                                for (name, spec) in &self.staged_secondary_specs {
                                    let Some(idx) = pki.secondary.get(name) else {
                                        can_reuse_key_index = false;
                                        break;
                                    };
                                    let projector = spec.projector.as_ref();
                                    let before = old_entity
                                        .as_ref()
                                        .map(|row| posting(projector, row))
                                        .transpose()?
                                        .flatten();
                                    let after = published_after
                                        .as_ref()
                                        .map(|row| posting(projector, row))
                                        .transpose()?
                                        .flatten();
                                    if !postings.add(&idx.tree, before, after)? {
                                        can_reuse_key_index = false;
                                        break;
                                    }
                                }
                            }
                        }
                    }
                }
                drop(probe);

                if can_reuse_key_index && !postings.is_empty() && !postings.matches_its_trees()? {
                    can_reuse_key_index = false;
                }

                // Apply primary delta AND staged index postings together in a
                // single coalesced ownership epoch whenever they fit in one chunk
                // (cutting `vault_publication_lock` holds and registry fsyncs in half).
                let postings_for_epoch = if can_reuse_key_index && !postings.is_empty() {
                    Some(postings)
                } else {
                    drop(postings);
                    None
                };
                store.apply_staged_catchup(
                    &self.tree,
                    &upserts,
                    &deletes,
                    postings_for_epoch,
                    primary_batch_rows,
                    batch_byte_limit,
                )?;
                if !can_reuse_key_index {
                    self.key_index = None;
                }
            }

            let updated_count = (self.staged_entity_count as i128)
                .checked_add(entity_count_delta)
                .and_then(|v| u64::try_from(v).ok())
                .ok_or_else(|| {
                    StoreError::Serialization(
                        "staged collection entity count underflow during off-lock catch-up".into(),
                    )
                })?;

            self.snapshot_removed = next_removed_set;
            self.snapshot_pending_vault = next_pending_vault;
            self.snapshot_deferred_rows = next_deferred_rows;
            self.snapshot_untracked_visibility_revision = next_untracked_vis;
            self.staged_entity_count = updated_count;
            prev_delta_len = delta_len;
            self.written += delta_len as u64;
            self.written_in += self.since.elapsed();

            {
                let mut t = store.paced_primary_telemetry.lock();
                t.catchup_passes += 1;
                t.catchup_rows_applied = t.catchup_rows_applied.saturating_add(delta_len as u64);
            }
        }

        Ok(true)
    }

    /// Changes it has collected and not written. None if there were too many:
    /// it is of no use then.
    fn changes(&self) -> usize {
        match self.running.changes.entries() {
            usize::MAX => 0,
            entries => entries,
        }
    }

    /// Changes it writes in a second.
    fn speed(&self) -> f64 {
        self.written as f64 / self.written_in.as_secs_f64().max(0.001)
    }

    /// Whether the copy is of the collection as it is published now.
    fn is_of(&self, store: &UnifiedStore, manager: &Arc<SegmentManager>) -> bool {
        self.version == store.format_version()
            && self.manager.ptr_eq(&Arc::downgrade(manager))
            && self.snapshot_backing_revision == manager.backing_revision()
    }
}

impl UnifiedStore {
    pub(crate) fn paced_primary_telemetry(&self) -> PacedPrimaryTelemetry {
        *self.paced_primary_telemetry.lock()
    }

    /// Stage every large changed collection whose delta cannot be applied in
    /// place, along with its key index and declared secondary indexes, outside
    /// `vault_publication_lock`.
    ///
    /// Each completed batch is owned by the durable retired-tree ledger so any
    /// interruption leaves zero unclassified pages. Foreground writers commit
    /// freely between batches — even to the same collection being staged — and
    /// `persist_checkpoint_scoped` catches up only the bounded post-cutoff delta
    /// under the final lock.
    ///
    /// Then it looks again: while collections are copied, the log records of
    /// another one may go, and the checkpoint would copy that one with the
    /// writers waiting.
    pub(crate) fn prepare_paced_primary(
        &self,
        budget: usize,
    ) -> Result<Option<PreparedPrimary>, StoreError> {
        self.prepare_paced_primary_again(budget, None)
    }

    /// Go on with a preparation that `preparation_is_behind` found too old for
    /// its checkpoint.
    pub(crate) fn prepare_paced_primary_again(
        &self,
        budget: usize,
        prepared: Option<PreparedPrimary>,
    ) -> Result<Option<PreparedPrimary>, StoreError> {
        let mut prepared = prepared.unwrap_or_else(|| PreparedPrimary {
            last_rounds: 0,
            changes_left: 0,
            collections: HashMap::new(),
            sparse_deltas: HashMap::new(),
        });
        prepared.sparse_deltas.clear();
        prepared.collections.retain(|name, copy| {
            self.get_collection(name)
                .is_some_and(|manager| copy.is_of(self, &manager))
                && copy.running.changes.entries() != usize::MAX
        });
        for copy in prepared.collections.values() {
            copy.running.set_stage(CopyStage::Writing);
        }
        let mut tried = prepared.collections.keys().cloned().collect();
        let mut catch_up = !prepared.collections.is_empty();
        for round in 1..=COPY_ROUNDS_MAX {
            let last = round == COPY_ROUNDS_MAX;
            if !self.prepare_round(budget, last, catch_up, &mut tried, &mut prepared)? {
                break;
            }
            catch_up |= prepared.collections.len() > 1;
        }
        for copy in prepared.collections.values() {
            copy.running
                .set_stage(CopyStage::Ready(OFF_LOCK_FINAL_CUT_HANDOFF_MAX));
        }
        prepared.changes_left = prepared.changes();
        let empty = prepared.collections.is_empty() && prepared.sparse_deltas.is_empty();
        Ok((!empty).then_some(prepared))
    }

    /// Whether a checkpoint with this preparation would hold the writers for
    /// long: they went on, and one of their statements may have changed more
    /// rows than the journal of its table holds.
    pub(crate) fn preparation_is_behind(&self, prepared: Option<&PreparedPrimary>) -> bool {
        if self.config.resident_memory_bytes_max.is_none() {
            return false;
        }
        let excluded = self
            .snapshot_manager
            .get()
            .map_or_else(HashSet::new, |s| s.checkpoint_projection_state().1);
        let copies = prepared.map(|prepared| &prepared.collections);
        if copies.is_some_and(|copies| {
            copies.values().any(|copy| {
                let ended = copy.snapshot_deferred_rows.ended(&excluded).count();
                copy.running.changes.rows().saturating_add(ended) > OFF_LOCK_FINAL_CUT_HANDOFF_MAX
            })
        }) {
            return true;
        }
        self.rows_past_their_journal(|name| copies.is_some_and(|copies| copies.contains_key(name)))
            > super::super::checkpoint_delta::ROWS_COPIED_IN_HOLD_MAX
    }

    /// Whether another round has to follow: this one copied collections and
    /// left the deltas to the next.
    fn prepare_round(
        &self,
        budget: usize,
        last: bool,
        catch_up: bool,
        tried: &mut HashSet<String>,
        prepared: &mut PreparedPrimary,
    ) -> Result<bool, StoreError> {
        if self.is_read_only()
            || self.config.resident_memory_bytes_max.is_none()
            || self.commit.is_none()
            || budget < 1024 * 1024
        {
            return Ok(false);
        }
        let Some(pager) = self.pager.as_ref() else {
            return Ok(false);
        };
        self.publish_deltas_in_slices()?;
        let server_scale = budget >= 16 * 1024 * 1024;
        let entries_in_a_batch = budget / 4 / STAGED_ENTRY_OVERHEAD_BYTES;
        let primary_batch_rows = if server_scale {
            STAGED_PRIMARY_BATCH_ROWS_SERVER
        } else {
            entries_in_a_batch.clamp(
                STAGED_PRIMARY_BATCH_ROWS_EDGE,
                STAGED_PRIMARY_BATCH_ROWS_SERVER,
            )
        };
        let index_batch_postings = if server_scale {
            STAGED_INDEX_BATCH_POSTINGS_SERVER
        } else {
            entries_in_a_batch.clamp(
                STAGED_INDEX_BATCH_POSTINGS,
                STAGED_INDEX_BATCH_POSTINGS_SERVER,
            )
        };
        let batch_byte_limit = (budget / 4).clamp(
            256 * 1024,
            if server_scale {
                STAGED_PRIMARY_BATCH_BYTES_SERVER
            } else {
                STAGED_PRIMARY_BATCH_BYTES
            },
        );
        let index_batch_byte_limit = (budget / 4).clamp(
            256 * 1024,
            if server_scale {
                STAGED_INDEX_BATCH_BYTES_SERVER
            } else {
                STAGED_INDEX_BATCH_BYTES
            },
        );
        let index_batch = IndexBatch {
            postings: index_batch_postings,
            bytes: index_batch_byte_limit,
        };
        let index_run_budget = (budget / 2).clamp(512 * 1024, POSTING_RUNS_BYTES_MAX);
        let read_limit = self
            .config
            .resident_memory_bytes_max
            .and_then(|limit| usize::try_from(limit).ok())
            .unwrap_or(usize::MAX);

        // Phase 1 (T0): brief metadata-only snapshot under `vault_publication_lock`.
        // Zero row iteration and zero serialization while holding the fence.
        let (mut candidates, sparse_delta_candidates) = {
            let _publication = self.vault_publication_lock.lock();
            let capabilities = pager
                .header()
                .map_err(|e| StoreError::Io(std::io::Error::other(e.to_string())))?
                .required_capabilities;
            let required = reddb_file::file_format::FILE_CAPABILITY_TREE_PROOFS
                | reddb_file::file_format::FILE_CAPABILITY_DWB_PUBLICATION;
            if capabilities & required != required {
                return Ok(false);
            }
            let references_hidden = self.state_to_copy_from().references_hidden;
            let versions = self.checkpoint_versions.read();
            let mut names = self.list_collections();
            names.sort_unstable();
            let mut chosen = Vec::new();
            let mut sparse_candidates = Vec::new();
            let mut left_to_hold = 0;
            for name in names {
                if tried.contains(&name) {
                    continue;
                }
                let Some(manager) = self.get_collection(&name) else {
                    continue;
                };
                if manager.count() <= CHECKPOINT_BATCH_ROWS
                    || manager.checkpoint_revisions().is_empty()
                    || references_hidden.contains(&name)
                {
                    continue;
                }
                // Skip collections whose base is actively held by a scan: a
                // deferring checkpoint will leave them unpublished anyway.
                if manager.has_backing() && !manager.backing_is_free() {
                    continue;
                }
                let before = versions
                    .get(&name)
                    .map_or(&[][..], |v| v.segments.as_slice());
                // Copying a collection in durable batches is the expensive way
                // to publish it. Leave to the incremental checkpoint every
                // delta it is certain to have the means to apply — while still
                // pre-verifying and pre-sorting eligible cold deltas off-lock
                // (`M-14` `c3`) so the final publication fence only applies
                // validated images and sorted postings.
                let reason = match manager.checkpoint_mutations_since(before) {
                    None => "the mutation journal no longer reaches the previous checkpoint",
                    Some(ids) => match self.delta_not_ready(&name, &manager, &ids) {
                        None => {
                            if ids.len() > CHECKPOINT_BATCH_ROWS && manager.has_backing() {
                                sparse_candidates.push((name, manager));
                            }
                            continue;
                        }
                        // Few rows changed, and the checkpoint copies all of
                        // them: short collections, and only so many of them.
                        Some(_)
                            if ids.len() <= CHECKPOINT_BATCH_ROWS
                                && left_to_hold + manager.count() as u64
                                    <= super::super::checkpoint_delta::ROWS_COPIED_IN_HOLD_MAX =>
                        {
                            left_to_hold += manager.count() as u64;
                            continue;
                        }
                        Some(reason) => reason,
                    },
                };
                tracing::info!(
                    collection = %name,
                    rows = manager.count(),
                    reason,
                    "a whole collection is copied ahead of its checkpoint"
                );
                chosen.push((self.claim_staging(&name), name, manager));
            }
            (chosen, sparse_candidates)
        };

        if candidates.is_empty() && sparse_delta_candidates.is_empty() && !catch_up {
            return Ok(false);
        }
        if !candidates.is_empty() {
            let mut t = self.paced_primary_telemetry.lock();
            t.eligible = t.eligible.saturating_add(candidates.len() as u64);
        }

        // Phase 2 ([T0, T1]): build each staged primary tree + key index +
        // secondary indexes off-lock in paced durable batches, followed by
        // bounded multi-pass catch-up so concurrent writers stay within the
        // 16,384 changed-ID final cut window (`M-14` Stage 1).
        let copied = !candidates.is_empty();
        let again = copied && !last;
        while !candidates.is_empty() {
            // Statements may have asked for another one during the last copy.
            let names = candidates.iter().map(|(_, name, _)| name.as_str());
            let next = self.volume_deltas.next_to_copy(names);
            let (_claim, name, manager) = candidates.remove(next);
            // Each from now on, not from the start of the first: what changed
            // in it meanwhile it would write twice.
            let candidate = self.begin_staging(pager, &name, manager)?;
            let Some(candidate) = candidate else {
                continue;
            };
            tried.insert(name);
            if let Some(staged) = self.stage_candidate_off_lock(
                pager,
                candidate,
                primary_batch_rows,
                batch_byte_limit,
                index_batch,
                index_run_budget,
                read_limit,
            )? {
                self.paced_primary_telemetry.lock().staged_collections += 1;
                prepared
                    .collections
                    .insert(staged.collection.clone(), staged);
            }
        }
        if again {
            self.end_staged_changes()?;
            return Ok(true);
        }
        // Writers went on with the first of them while the others were copied,
        // and the checkpoint would take all of that in one hold, or copy the
        // collection again. What one cannot catch up with stays for it.
        if catch_up || prepared.collections.len() > 1 {
            self.write_last_changes(prepared, primary_batch_rows, batch_byte_limit, read_limit)?;
        }

        // The large rows of a delta need an epoch of their own.
        if copied || !prepared.collections.is_empty() {
            self.end_staged_changes()?;
        }

        // Phase 2b (`M-14` `c3`): pre-verify WAL images and pre-sort/probe
        // index postings off-lock for eligible published sparse deltas.
        for (name, manager) in sparse_delta_candidates {
            if let Some(delta) = self.prepare_sparse_cold_delta(&name, &manager, budget)? {
                prepared.sparse_deltas.insert(name, delta);
            }
        }
        Ok(false)
    }

    /// All copies write what changed since they were made, one after the other.
    /// While one does, the writers go on with the others. So again and again,
    /// with the writers slowed down a little, until there is not much left for
    /// the checkpoint, which stops them.
    fn write_last_changes(
        &self,
        prepared: &mut PreparedPrimary,
        primary_batch_rows: usize,
        batch_byte_limit: usize,
        read_limit: usize,
    ) -> Result<(), StoreError> {
        let started = std::time::Instant::now();
        let converged_rows = (OFF_LOCK_CONVERGED_ROWS / prepared.collections.len().max(1)).max(64);
        let mut before = usize::MAX;
        let mut unpaced = None;
        prepared.last_rounds = 0;
        for round in 0..LAST_ROUNDS_MAX {
            let left = prepared.changes();
            let (written, written_in) = prepared
                .collections
                .values()
                .fold((0, std::time::Duration::ZERO), |(rows, time), copy| {
                    (rows + copy.written, time + copy.written_in)
                });
            let speed = written as f64 / written_in.as_secs_f64().max(0.001);
            let takes = std::time::Duration::from_secs_f64(left as f64 / speed.max(1_000.0));
            if left <= OFF_LOCK_CONVERGED_ROWS
                || left >= before
                || (round > 0 && started.elapsed() + takes > LAST_ROUNDS_TIME)
            {
                break;
            }
            before = left;
            let arrive: f64 = prepared
                .collections
                .values()
                .map(|copy| copy.changes() as f64 / copy.since.elapsed().as_secs_f64().max(0.001))
                .sum();
            let unpaced = *unpaced.get_or_insert(arrive);
            if written > 0 {
                // With what is left: statements that made it are counted.
                let collected = left as u64
                    + prepared
                        .collections
                        .values()
                        .map(|copy| copy.collected)
                        .sum::<u64>();
                let pace = (speed / 2.0).max(unpaced * WRITERS_KEEP);
                if pace < unpaced {
                    self.pace_writers(pace, collected);
                }
            }
            for copy in prepared.collections.values_mut() {
                self.volume_deltas.keep_pace();
                (copy.written, copy.written_in) = (0, std::time::Duration::ZERO);
                if let Some(manager) = copy.manager.upgrade() {
                    // What one cannot write stays for the checkpoint.
                    copy.catch_up_off_lock_bounded(
                        self,
                        &manager,
                        primary_batch_rows,
                        batch_byte_limit,
                        read_limit,
                        converged_rows,
                        1,
                    )?;
                }
            }
            prepared.last_rounds = round + 1;
        }
        self.volume_deltas.keep_pace();
        Ok(())
    }

    /// Slow the statements down to so many changes a second. They know their
    /// rows, and one row may be several changes: `collected` came from those
    /// that were let through so far.
    fn pace_writers(&self, changes_per_second: f64, collected: u64) {
        let rows = self.volume_deltas.rows_let_through();
        if rows > 0 && collected > 0 {
            self.volume_deltas
                .set_pace(Some(changes_per_second * rows as f64 / collected as f64));
        }
    }

    /// The state a copy of the collection starts from. `None` if it cannot be
    /// copied now.
    fn begin_staging(
        &self,
        pager: &Arc<Pager>,
        collection: &str,
        manager: Arc<SegmentManager>,
    ) -> Result<Option<StagedCandidate>, StoreError> {
        let _publication = self.vault_publication_lock.lock();
        if self
            .get_collection(collection)
            .is_none_or(|now| !Arc::ptr_eq(&now, &manager))
            || (manager.has_backing() && !manager.backing_is_free())
        {
            return Ok(None);
        }
        let state = self.state_to_copy_from();
        if state.references_hidden.contains(collection) {
            return Ok(None);
        }
        // Also for a collection that has a base: its writers go on too, and
        // may change more rows than the journal holds. Before anything of it
        // is read.
        let running = self.claim_staging_first_publication(collection, &manager);
        let since = std::time::Instant::now();
        let mut secondary_specs = self
            .secondary_index_specs
            .read()
            .get(collection)
            .cloned()
            .unwrap_or_default();
        // `RedDBRuntime::checkpoint_local_with` registers the internal COUNT
        // visibility projection inside `vault_publication_lock` AFTER
        // `prepare_paced_primary` returns. Pre-stage it here in the same
        // single off-lock scan so first-publication checkpoints reuse ALL
        // index trees instead of rebuilding everything synchronously under
        // `vault_publication_lock`.
        if !secondary_specs.contains_key(super::super::count_index::NAME) {
            let schema = manager.column_schema();
            let count_identity =
                super::super::count_index::identity(schema.as_deref().map(Vec::as_slice));
            secondary_specs.insert(
                super::super::count_index::NAME.to_owned(),
                SecondaryIndexSpec {
                    identity: count_identity,
                    predecessors: Vec::new(),
                    projector: Arc::new(super::super::count_index::VisibilityProjection { schema }),
                    deferred: false,
                    optional: false,
                },
            );
        }
        Ok(Some(StagedCandidate {
            collection: collection.to_owned(),
            tree: Self::new_derived_btree(pager)?,
            base: manager.backing_source(),
            snapshot_backing_revision: manager.backing_revision(),
            snapshot_removed: manager.backing_removed_rows().into_iter().collect(),
            manager,
            secondary_specs,
            format_version: self.format_version(),
            running,
            since,
            state,
        }))
    }

    /// Call it with the publication lock.
    fn state_to_copy_from(&self) -> StateToCopyFrom {
        let (_, excluded, untracked_visibility_revision) = self.snapshot_manager.get().map_or_else(
            || (0, HashSet::new(), 0),
            |s| s.checkpoint_projection_state(),
        );
        let pending_vault = self.pending_vault_versions.read().clone();
        let hidden_graph_ids = self
            .resident
            .snapshot_excluded_graph_ids(&pending_vault, &excluded);
        let references_hidden = self.resident.collections_referencing_excluded(
            &hidden_graph_ids,
            &pending_vault,
            &excluded,
        );
        StateToCopyFrom {
            excluded,
            pending_vault,
            untracked_visibility_revision,
            references_hidden,
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn stage_candidate_off_lock(
        &self,
        pager: &Arc<Pager>,
        mut candidate: StagedCandidate,
        primary_batch_rows: usize,
        batch_byte_limit: usize,
        index_batch: IndexBatch,
        index_run_budget: usize,
        read_limit: usize,
    ) -> Result<Option<PreparedCollection>, StoreError> {
        #[cfg(test)]
        super::impl_pages::note_staged_copy(&candidate.collection);

        // Collect only resident EntityIds off-lock (8 bytes per dirty row)
        // instead of buffering all serialized row payloads in RAM.
        let mut resident_ids: Vec<EntityId> = Vec::new();
        candidate.manager.for_each_entity(|entity| {
            resident_ids.push(entity.id);
            true
        });
        resident_ids.sort_unstable();
        resident_ids.dedup();

        let StateToCopyFrom {
            excluded: t0_excluded,
            pending_vault: t0_pending_vault,
            untracked_visibility_revision,
            ..
        } = candidate.state;
        let dense_rows = self.dense_checkpoint_rows(&candidate.collection);
        let format_version = candidate.format_version;
        let mut snapshot_deferred_rows = DeferredRows::default();
        let mut deferred_overflow = false;
        let mut staged_entity_count: u64 = 0;

        // Single-pass fused Phase 2a + 2b (`M-14` Stage 1B): collect key and
        // secondary-index postings directly from the in-memory normalized
        // entities we already serialize here, eliminating the redundant
        // Phase 2b B-tree scan and record decode.
        let mut index_collector = self
            .config
            .resident_memory_bytes_max
            .is_some()
            .then(|| StagedIndexCollector::new(&candidate.secondary_specs, index_run_budget));

        let mut records: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
        let mut batch_bytes = 0usize;
        let mut flush_record = |id: EntityId, value: Vec<u8>| -> Result<(), StoreError> {
            let entry_bytes = value.len() + 8;
            if !records.is_empty()
                && (records.len() >= primary_batch_rows
                    || batch_bytes.saturating_add(entry_bytes) > batch_byte_limit)
            {
                self.write_staged_primary_batch(&candidate.tree, &records)?;
                records.clear();
                batch_bytes = 0;
            }
            batch_bytes = batch_bytes.saturating_add(entry_bytes);
            records.push((id.raw().to_be_bytes().to_vec(), value));
            staged_entity_count += 1;
            Ok(())
        };

        let encode_resident = |id: EntityId,
                               deferred_rows: &mut DeferredRows,
                               overflow: &mut bool,
                               collector: &mut Option<StagedIndexCollector>|
         -> Result<Option<Vec<u8>>, StoreError> {
            let metadata = candidate.manager.get_metadata(id);
            let encoded = candidate.manager.get_with(id, |entity| {
                let hidden =
                    t0_pending_vault.contains(&entity.id) || t0_excluded.contains(&entity.xmin);
                let normalize_xmax = t0_excluded.contains(&entity.xmax);
                let normalize_branch = entity.branch_version().is_some_and(|branch| {
                    branch
                        .deletions
                        .iter()
                        .any(|(_, xid)| t0_excluded.contains(xid))
                });
                if hidden || normalize_xmax || normalize_branch {
                    if deferred_rows.len() >= candidate.running.changes_max {
                        *overflow = true;
                    } else {
                        deferred_rows.add(entity, &t0_excluded);
                    }
                }
                if hidden {
                    return Ok(None);
                }
                let mut normalized = std::borrow::Cow::Borrowed(entity);
                if normalize_xmax {
                    normalized.to_mut().xmax = 0;
                }
                if normalize_branch {
                    normalized
                        .to_mut()
                        .retain_branch_deletions(|xid| !t0_excluded.contains(&xid));
                }
                // Pure in-memory posting projection (zero locks/I/O) while we
                // already hold `&normalized`; any spill happens AFTER `get_with`.
                if let Some(col) = collector.as_mut() {
                    col.record_entity(&normalized)?;
                }
                Ok(Some(serialize_paged_entity_record_with_compression(
                    &normalized,
                    metadata.as_ref(),
                    format_version,
                    dense_rows.as_ref().and_then(|select| select(&normalized)),
                )))
            });
            match encoded {
                Some(Ok(bytes)) => Ok(bytes),
                Some(Err(error)) => Err(error),
                None => Ok(None),
            }
        };

        // Stream merged ascending EntityIds from `base` + `resident_ids`.
        let base = candidate.base.take();
        if let Some(base) = base {
            let mut cursor = base.cursor()?;
            let mut resident_iter = resident_ids.into_iter().peekable();
            loop {
                if deferred_overflow {
                    break;
                }
                let base_id = cursor.peek_id()?;
                let res_id = resident_iter.peek().copied();
                match (base_id, res_id) {
                    (Some(b), Some(r)) if r <= b => {
                        if r == b {
                            cursor.skip_record()?;
                        }
                        resident_iter.next();
                        if let Some(bytes) = encode_resident(
                            r,
                            &mut snapshot_deferred_rows,
                            &mut deferred_overflow,
                            &mut index_collector,
                        )? {
                            if let Some(col) = index_collector.as_mut() {
                                col.maybe_spill(self, pager, index_batch)?;
                            }
                            flush_record(r, bytes)?;
                        }
                    }
                    (None, Some(r)) => {
                        resident_iter.next();
                        if let Some(bytes) = encode_resident(
                            r,
                            &mut snapshot_deferred_rows,
                            &mut deferred_overflow,
                            &mut index_collector,
                        )? {
                            if let Some(col) = index_collector.as_mut() {
                                col.maybe_spill(self, pager, index_batch)?;
                            }
                            flush_record(r, bytes)?;
                        }
                    }
                    (Some(b), _) => {
                        if candidate.snapshot_removed.contains(&b) {
                            cursor.skip_record()?;
                            continue;
                        }
                        match cursor.next_record(read_limit) {
                            Ok(Some(record)) => {
                                if let Some(col) = index_collector.as_mut() {
                                    match record.decode_with_budget(format_version, read_limit) {
                                        Ok((entity, _)) => {
                                            col.record_entity(&entity)?;
                                            col.maybe_spill(self, pager, index_batch)?;
                                        }
                                        Err(StoreError::ReadLimitExceeded { .. }) => {
                                            index_collector = None;
                                        }
                                        Err(error) => return Err(error),
                                    }
                                }
                                flush_record(record.id, record.bytes)?;
                            }
                            Ok(None) => break,
                            Err(StoreError::ReadLimitExceeded { .. }) => return Ok(None),
                            Err(error) => return Err(error),
                        }
                    }
                    (None, None) => break,
                }
            }
            // `cursor` and `base` drop right here so `backing_is_free()` is
            // immediately true before building indexes or entering checkpoint!
        } else {
            for r in resident_ids {
                if deferred_overflow {
                    break;
                }
                if let Some(bytes) = encode_resident(
                    r,
                    &mut snapshot_deferred_rows,
                    &mut deferred_overflow,
                    &mut index_collector,
                )? {
                    if let Some(col) = index_collector.as_mut() {
                        col.maybe_spill(self, pager, index_batch)?;
                    }
                    flush_record(r, bytes)?;
                }
            }
        }

        if deferred_overflow || staged_entity_count == 0 {
            return Ok(None);
        }
        if !records.is_empty() {
            self.write_staged_primary_batch(&candidate.tree, &records)?;
        }

        // Flush all key + secondary index postings collected in-pass into
        // minimal joint multi-tree ownership epochs (zero disk re-scan!).
        let key_index = match index_collector {
            Some(collector) => Some(collector.finish(self, pager, index_batch)?),
            None => None,
        };

        let mut prepared = PreparedCollection {
            collection: candidate.collection,
            tree: candidate.tree,
            key_index,
            staged_secondary_specs: candidate.secondary_specs,
            manager: Arc::downgrade(&candidate.manager),
            version: format_version,
            snapshot_backing_revision: candidate.snapshot_backing_revision,
            snapshot_removed: candidate.snapshot_removed,
            snapshot_pending_vault: t0_pending_vault,
            snapshot_deferred_rows,
            snapshot_untracked_visibility_revision: untracked_visibility_revision,
            staged_entity_count,
            running: candidate.running,
            since: candidate.since,
            collected: 0,
            written: 0,
            written_in: std::time::Duration::ZERO,
        };

        // A pace was for the changes of the copy before.
        self.volume_deltas.set_pace(None);
        // Phase 2c (`M-14` Stage 1B): bounded off-lock multi-pass catch-up
        // updating primary + index trees in coalesced epochs and advancing
        // the first-publication headroom watermark after each pass so
        // sustained concurrent write floods converge deterministically.
        if !prepared.catch_up_off_lock_bounded(
            self,
            &candidate.manager,
            primary_batch_rows,
            batch_byte_limit,
            read_limit,
            OFF_LOCK_CONVERGED_ROWS,
            CATCHUP_PASSES_MAX,
        )? {
            return Ok(None);
        }

        Ok(Some(prepared))
    }

    fn write_staged_primary_batch(
        &self,
        tree: &Arc<BTree>,
        records: &[(Vec<u8>, Vec<u8>)],
    ) -> Result<(), StoreError> {
        self.write_staged_trees_batch(&[(tree, records)])?;
        #[cfg(test)]
        super::checkpoint_overlap::after_primary_batch(records);
        Ok(())
    }

    fn write_staged_trees_batch(
        &self,
        batches: &[(&Arc<BTree>, &[(Vec<u8>, Vec<u8>)])],
    ) -> Result<(), StoreError> {
        self.publish_staged(|| {
            for &(tree, records) in batches {
                self.fill_staged_tree(tree, records)?;
            }
            Ok(())
        })
    }

    /// Append sorted records to a staged tree, inside `publish_staged`.
    fn fill_staged_tree(
        &self,
        tree: &Arc<BTree>,
        records: &[(Vec<u8>, Vec<u8>)],
    ) -> Result<(), StoreError> {
        if records.is_empty() {
            return Ok(());
        }
        tree.bulk_insert_sorted(records)
            .map_err(|e| StoreError::Io(std::io::Error::other(e.to_string())))?;
        self.retire_btree(Arc::clone(tree));
        Ok(())
    }

    /// Run `fill`, which names the trees it wrote for the next catalog.
    fn publish_staged(
        &self,
        fill: impl FnOnce() -> Result<(), StoreError>,
    ) -> Result<(), StoreError> {
        #[cfg(test)]
        STAGED_PUBLICATIONS.with(|count| count.set(count.get() + 1));
        self.change_staged_trees(Vec::new(), fill)
    }

    /// Change trees that only this preparation knows, while the writers go on.
    ///
    /// They stop only for the start of a page ownership epoch. It stays open
    /// from one change to the next, until another writer of pages needs one of
    /// its own or `end_staged_changes` ends it: a batch of 8 MiB held them for
    /// its pages and several syncs, and a copy of 400,000 rows left them a
    /// third of their speed for six seconds.
    fn change_staged_trees(
        &self,
        trees: Vec<Arc<BTree>>,
        change: impl FnOnce() -> Result<(), StoreError>,
    ) -> Result<(), StoreError> {
        let commit = self.commit.as_ref().expect("logged checkpoint");
        let pager = self.pager.as_ref().expect("paged checkpoint");
        // No page gets ahead of the log of the rows in it.
        commit.force_sync().map_err(StoreError::Io)?;
        let epoch = match self.volume_deltas.resume_empty_prewrite_streaming() {
            Some(epoch) => epoch,
            None => {
                let _publication = self.lock_publication_for_pages();
                self.end_prewrite_epoch()?;
                let _ownership = pager.lock_ownership_mutations();
                let epoch = commit
                    .next_page_ownership_epoch(self)
                    .map_err(StoreError::Io)?;
                commit
                    .begin_page_ownership_epoch(self, epoch)
                    .map_err(StoreError::Io)?;
                let started = self.volume_deltas.begin_prewrite_streaming(epoch);
                debug_assert!(started, "the publication lock keeps others out");
                epoch
            }
        };
        // Whoever holds the publication lock may wait for the end of this
        // change. It must not take that lock.
        struct Change<'a> {
            store: &'a UnifiedStore,
            pager: &'a Pager,
            epoch: u64,
            complete: bool,
        }
        impl Drop for Change<'_> {
            fn drop(&mut self) {
                let epochs = &self.store.volume_deltas;
                if self.complete {
                    epochs.finish_prewrite_streaming(self.epoch, Vec::new());
                } else {
                    self.pager.fence_interrupted_ownership();
                    epochs.fail_prewrite_streaming(self.epoch);
                }
            }
        }
        let mut running = Change {
            store: self,
            pager,
            epoch,
            complete: false,
        };
        change()?;
        // The next catalog names them, so that their pages come back if this
        // preparation is not used.
        for tree in trees {
            self.retire_btree(tree);
        }
        #[cfg(test)]
        fire_staged_change_hook();
        running.complete = true;
        drop(running);
        // A smaller cache writes pages itself, and leaves their sync to others.
        let keep = STAGED_PAGES_IN_MEMORY_MAX.min(pager.cache_target() / 4);
        self.write_back_staged_pages(keep)
    }

    /// Bring pages of the copy to the disk, a few at a time, until at most
    /// `keep` are left in memory. The next catalog is published with the
    /// writers waiting, and forces out every page that is still there: the
    /// 1.2 GB of one copy took seven seconds.
    fn write_back_staged_pages(&self, keep: usize) -> Result<(), StoreError> {
        let pager = self.pager.as_ref().expect("paged checkpoint");
        // Counted, so that pages others change meanwhile do not keep it here.
        let rounds = pager.dirty_page_count() / WRITTEN_BACK_AT_ONCE + 1;
        for _ in 0..rounds {
            if pager.dirty_page_count() <= keep {
                break;
            }
            let written = pager
                .flush_some_dirty(WRITTEN_BACK_AT_ONCE)
                .map_err(|e| StoreError::Io(std::io::Error::other(e.to_string())))?;
            if written == 0 {
                break;
            }
        }
        Ok(())
    }

    /// End the epoch that `change_staged_trees` left open, if it is still.
    fn end_staged_changes(&self) -> Result<(), StoreError> {
        self.write_back_staged_pages(0)?;
        let _publication = self.lock_publication_for_pages();
        let _timing = super::impl_pages::CheckpointPhase::start("end_staged_changes", "");
        #[cfg(test)]
        PAGES_LEFT_FOR_THE_HOLD.with(|left| {
            let pager = self.pager.as_ref().expect("paged checkpoint");
            left.set(left.get().max(pager.dirty_page_count()));
        });
        self.end_prewrite_epoch()
    }

    fn apply_staged_catchup(
        &self,
        tree: &Arc<BTree>,
        upserts: &[(Vec<u8>, Vec<u8>)],
        deletes: &[EntityId],
        mut postings: Option<PostingPlan<'_>>,
        primary_batch_rows: usize,
        batch_byte_limit: usize,
    ) -> Result<(), StoreError> {
        if upserts.is_empty()
            && deletes.is_empty()
            && postings.as_ref().is_none_or(PostingPlan::is_empty)
        {
            return Ok(());
        }
        // Apply upserts in bounded ownership-epoch chunks and coalesce deletes
        // plus index postings into the final primary epoch so a catch-up pass
        // pays only one `vault_publication_lock` + registry flush cycle.
        let mut idx = 0usize;
        while idx < upserts.len() {
            let mut end = idx;
            let mut bytes = 0usize;
            while end < upserts.len() && (end - idx) < primary_batch_rows {
                let entry_bytes = upserts[end].0.len() + upserts[end].1.len();
                if end > idx && bytes.saturating_add(entry_bytes) > batch_byte_limit {
                    break;
                }
                bytes = bytes.saturating_add(entry_bytes);
                end += 1;
            }
            let chunk = &upserts[idx..end];
            let is_last = end == upserts.len();
            let chunk_deletes: &[EntityId] = if is_last { deletes } else { &[] };
            let chunk_postings = if is_last { postings.take() } else { None };
            self.apply_staged_catchup_epoch(tree, chunk, chunk_deletes, chunk_postings)?;
            idx = end;
        }
        if upserts.is_empty()
            && (!deletes.is_empty() || postings.as_ref().is_some_and(|p| !p.is_empty()))
        {
            self.apply_staged_catchup_epoch(tree, &[], deletes, postings)?;
        }
        Ok(())
    }

    fn apply_staged_catchup_epoch(
        &self,
        tree: &Arc<BTree>,
        upserts: &[(Vec<u8>, Vec<u8>)],
        deletes: &[EntityId],
        postings: Option<PostingPlan<'_>>,
    ) -> Result<(), StoreError> {
        let mut trees: Vec<Arc<BTree>> = postings
            .as_ref()
            .map(|p| p.trees().into_iter().map(Arc::clone).collect())
            .unwrap_or_default();
        if !upserts.is_empty() || !deletes.is_empty() {
            trees.push(Arc::clone(tree));
        }
        self.change_staged_trees(trees, || {
            if !upserts.is_empty() {
                tree.upsert_batch_sorted(upserts)
                    .map_err(|e| StoreError::Io(std::io::Error::other(e.to_string())))?;
            }
            for id in deletes {
                let _ = tree
                    .delete(&id.raw().to_be_bytes())
                    .map_err(|e| StoreError::Io(std::io::Error::other(e.to_string())))?;
            }
            if let Some(postings) = postings.filter(|postings| !postings.is_empty()) {
                let _ = postings.apply()?;
            }
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{api::DurabilityMode, RedDBOptions, RedDBRuntime};
    use std::collections::BTreeMap;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::{Duration, Instant};

    fn open_disk_runtime(path: &std::path::Path) -> RedDBRuntime {
        open_disk_runtime_with(path, DurabilityMode::Strict)
    }

    fn open_disk_runtime_with(path: &std::path::Path, mode: DurabilityMode) -> RedDBRuntime {
        let mut rt = RedDBRuntime::with_options(
            RedDBOptions::persistent(path.to_owned())
                .with_bounded_disk_residency(true)
                .with_memory_budget(256 * 1024 * 1024)
                .with_durability_mode(mode)
                .with_auto_checkpoint(0),
        )
        .expect("open disk runtime");
        rt.stop_background_tasks_for_test();
        rt
    }

    fn insert_rows(rt: &RedDBRuntime, table: &str, range: std::ops::Range<i64>) {
        let ids: Vec<i64> = range.collect();
        for chunk in ids.chunks(512) {
            let values = chunk
                .iter()
                .map(|id| format!("({id}, {}, 'v-{id}')", id % 16))
                .collect::<Vec<_>>()
                .join(",");
            rt.execute_query(&format!(
                "INSERT INTO {table} (id, grp, val) VALUES {values}"
            ))
            .expect("bulk insert");
        }
    }

    fn assert_scrub_clean(path: &std::path::Path, context: &str) {
        let scrub = crate::storage::compact::scrub_paged(path).expect("offline scrub");
        assert!(
            scrub.trees.findings.is_empty(),
            "{context}: scrub findings: {:?}",
            scrub.trees.findings
        );
        assert!(scrub.assets_verified, "{context}: assets not verified");
        assert_eq!(
            scrub.unclassified_pages, 0,
            "{context}: leaked unclassified pages"
        );
    }

    fn run_with_server_stack(f: impl FnOnce() + Send + 'static) {
        std::thread::Builder::new()
            .stack_size(8 * 1024 * 1024)
            .spawn(f)
            .expect("spawn test thread")
            .join()
            .unwrap_or_else(|panic| std::panic::resume_unwind(panic));
    }

    /// A one-row update is logged, and commits its xid a moment later. A
    /// checkpoint in between cuts the log, and must save the update (B-739).
    #[test]
    fn a_checkpoint_saves_an_update_that_is_logged_and_not_yet_committed() {
        let mut failed = Vec::new();
        for mode in [
            DurabilityMode::WalDurableGrouped,
            DurabilityMode::Async,
            DurabilityMode::Strict,
        ] {
            for (single_file, automatic) in [(false, false), (false, true), (true, false)] {
                for fast in [true, false] {
                    if !fast
                        && (mode == DurabilityMode::Strict
                            || (single_file && mode == DurabilityMode::Async))
                    {
                        continue; // It commits before it gives back the lock.
                    }
                    let case = || {
                        checkpoint_between_log_and_commit(mode, single_file, automatic, fast);
                    };
                    if std::panic::catch_unwind(case).is_err() {
                        failed.push(format!(
                            "{mode:?}, single file: {single_file}, automatic: {automatic}, fast: {fast}"
                        ));
                    }
                }
            }
        }
        assert!(failed.is_empty(), "{failed:#?}");
    }

    fn checkpoint_between_log_and_commit(
        mode: DurabilityMode,
        single_file: bool,
        automatic: bool,
        fast: bool,
    ) {
        run_with_server_stack(move || {
            use crate::runtime::mvcc::set_current_connection_id;
            use crate::runtime::MutationTestPhase;
            use reddb_types::Value;
            use std::sync::{mpsc, Arc, Mutex};
            let open = |path: &std::path::Path| {
                let mut rt = RedDBRuntime::with_options(
                    RedDBOptions::persistent(path.to_owned())
                        .with_bounded_disk_residency(!single_file)
                        .with_memory_budget(256 * 1024 * 1024)
                        .with_durability_mode(mode)
                        .with_auto_checkpoint(0),
                )
                .expect("open disk runtime");
                rt.stop_background_tasks_for_test();
                rt
            };
            let dir = tempfile::tempdir().expect("tempdir");
            let rt = open(&dir.path().join("logged.rdb"));
            assert_eq!(rt.db().store().is_paged(), !single_file);
            set_current_connection_id(1);
            let numbers = |runtime: &RedDBRuntime, condition: &str| -> Vec<i64> {
                let sql = format!("SELECT n FROM logged {condition}");
                let result = runtime.execute_query(&sql).expect(&sql).result;
                let number =
                    |row: &crate::storage::query::unified::UnifiedRecord| match row.get("n") {
                        Some(Value::Integer(n) | Value::BigInt(n)) => *n,
                        other => panic!("{sql}: {other:?}"),
                    };
                result.records.iter().map(number).collect()
            };
            for sql in [
                "CREATE TABLE logged (id BIGINT PRIMARY KEY, grp BIGINT, val TEXT, n BIGINT)",
                "CREATE INDEX logged_grp ON logged (grp) USING BTREE",
                "CREATE INDEX logged_val ON logged (val) USING HASH",
            ] {
                rt.execute_query(sql).expect(sql);
            }
            let rows: Vec<String> = (0..100)
                .map(|id| format!("({id}, {id}, 'v-{id}', 0)"))
                .collect();
            rt.execute_query(&format!(
                "INSERT INTO logged (id, grp, val, n) VALUES {}",
                rows.join(",")
            ))
            .expect("rows");
            rt.checkpoint().expect("publish the table");
            rt.checkpoint().expect("publish its indexes");

            // Both ways a one-row update can take.
            let (id, engine, condition) = if fast {
                (7, "runtime-dml-fast", "id = 7")
            } else {
                (8, "runtime-dml", "val = 'v-8'")
            };
            let row = format!("WHERE id = {id}");
            let old_reader = |statement: &str| {
                set_current_connection_id(2);
                let result = rt.execute_query(statement).map(|_| ());
                result.expect(statement);
                let seen = numbers(&rt, &row);
                set_current_connection_id(1);
                seen
            };
            let begin_reader = || {
                assert_eq!(old_reader("BEGIN ISOLATION LEVEL REPEATABLE READ"), [0]);
            };
            let wait = Duration::from_secs(20);
            let (logged, is_logged) = mpsc::channel();
            let (go_on, may_go_on) = mpsc::channel::<()>();
            let may_go_on = Mutex::new(may_go_on);
            let pause = move || {
                logged.send(()).expect("test waits");
                let _ = may_go_on.lock().expect("receiver").recv_timeout(wait);
            };
            let copy = tempfile::tempdir().expect("copy directory");
            let update =
                || rt.execute_query(&format!("UPDATE logged SET n = n + 1 WHERE {condition}"));
            std::thread::scope(|scope| {
                // An open transaction and a hook turn the fast way off.
                let writer = if engine == "runtime-dml-fast" {
                    let update = &update;
                    scope.spawn(move || {
                        crate::runtime::FAST_UPDATE_LOGGED.set(Some(Box::new(pause)));
                        update()
                    })
                } else {
                    begin_reader();
                    rt.index_store_ref()
                        .set_mutation_test_hook(Some(Arc::new(move |_, phase| {
                            if phase == MutationTestPhase::LoggedBeforeCommit {
                                pause();
                            }
                        })));
                    scope.spawn(&update)
                };
                if is_logged.recv_timeout(wait).is_err() {
                    panic!("the test did not reach the update it is for: {engine}");
                }
                if engine == "runtime-dml-fast" {
                    begin_reader();
                }
                if automatic {
                    // As the server does it by itself after many changes.
                    rt.checkpoint_for_volume_delta(|| {})
                } else {
                    rt.checkpoint()
                }
                .expect("checkpoint in between");
                // The files as a kill at this moment would leave them.
                for file in std::fs::read_dir(dir.path()).expect("list files") {
                    let file = file.expect("file");
                    if file.file_type().expect("file type").is_file() {
                        std::fs::copy(file.path(), copy.path().join(file.file_name()))
                            .expect("copy");
                    }
                }
                // Not confirmed yet, so nobody sees it.
                assert_eq!(numbers(&rt, &row), [0]);
                assert_eq!(numbers(&rt, "").len(), 100);
                assert_eq!(old_reader("SELECT 1"), [0]);
                go_on.send(()).expect("writer waits");
                let result = writer.join().expect("writer").expect("update");
                assert_eq!((result.engine, result.affected_rows), (engine, 1));
            });
            rt.index_store_ref().set_mutation_test_hook(None);

            let reopened = open(&copy.path().join("logged.rdb"));
            let check = |runtime: &RedDBRuntime, when: &str| {
                assert_eq!(numbers(runtime, "").len(), 100, "{when}: rows");
                for column in ["id = ", "grp = ", "val = 'v-"] {
                    let quote = if column.ends_with("'v-") { "'" } else { "" };
                    assert_eq!(
                        numbers(runtime, &format!("WHERE {column}{id}{quote}")),
                        [1],
                        "{when}: {mode:?}, {engine}, {single_file}, {automatic}, {column}{id}"
                    );
                }
                if !single_file {
                    let findings = runtime.verify_persisted_indexes("logged").expect("compare");
                    assert!(findings.is_empty(), "{when}: {findings:?}");
                }
            };
            check(&reopened, "after a kill");
            check(&rt, "in the running server");
            rt.checkpoint().expect("next checkpoint");
            check(&rt, "after the next checkpoint");
            assert_eq!(
                old_reader("SELECT 1"),
                [0],
                "a transaction that began before"
            );
            assert_eq!(old_reader("COMMIT"), [1]);
        });
    }

    /// Work can be prepared, and used, before, while and after an update is
    /// logged and not yet committed. The checkpoint must save it (B-730, B-739).
    #[test]
    fn prepared_work_and_an_update_that_is_logged_and_not_yet_committed() {
        for id in [100, 2_500] {
            for (prepare, publish) in [(0, 1), (0, 2), (1, 1), (1, 2)] {
                prepared_around_a_logged_update(id, prepare, publish);
            }
        }
    }

    /// Row 100 is in the data file, row 2,500 only in the log. The steps are
    /// 0 before the update, 1 while it is logged, 2 after its commit.
    fn prepared_around_a_logged_update(id: usize, prepare: usize, publish: usize) {
        run_with_server_stack(move || {
            use crate::runtime::MutationTestPhase;
            use std::sync::{mpsc, Arc, Mutex};
            let _whole = super::super::checkpoint_slices::without_slices();
            let case = format!("row {id}, prepared at {prepare}, published at {publish}");
            let dir = tempfile::tempdir().expect("tempdir");
            // In `Strict` mode this update commits before it gives back the lock.
            let mode = DurabilityMode::WalDurableGrouped;
            let rt = open_disk_runtime_with(&dir.path().join("logged.rdb"), mode);
            for sql in [
                "CREATE TABLE logged (id INTEGER, grp INTEGER, val TEXT)",
                "CREATE UNIQUE INDEX logged_val ON logged (val)",
                "CREATE INDEX logged_grp ON logged (grp) USING BTREE",
            ] {
                rt.execute_query(sql).expect(sql);
            }
            insert_rows(&rt, "logged", 0..2_048);
            rt.checkpoint().expect("publish the table");
            rt.checkpoint().expect("publish its indexes");
            insert_rows(&rt, "logged", 2_048..3_072);

            let wait = Duration::from_secs(60);
            let (logged, is_logged) = mpsc::channel();
            let (go_on, may_go_on) = mpsc::channel::<()>();
            let may_go_on = Mutex::new(may_go_on);
            rt.index_store_ref()
                .set_mutation_test_hook(Some(Arc::new(move |_, phase| {
                    if phase == MutationTestPhase::LoggedBeforeCommit {
                        logged.send(()).expect("test waits");
                        let _ = may_go_on.lock().expect("receiver").recv_timeout(wait);
                    }
                })));
            let store = rt.db().store();
            let copy = tempfile::tempdir().expect("copy directory");
            let mut prepared = None;
            let mut step = |now: usize| {
                if now == prepare {
                    prepared = store
                        .prepare_paced_primary(16 * 1024 * 1024)
                        .expect("prepare");
                    let prepared = prepared.as_ref().expect("prepared work");
                    assert!(prepared.sparse_delta("logged").is_some(), "{case}");
                }
                if now == publish {
                    let consumed = store.volume_delta_telemetry().off_lock_consumed;
                    store
                        .persist_checkpoint(
                            false,
                            prepared.as_ref(),
                            super::super::checkpoint_delta::ReaderDeferral::Never,
                            None,
                            &HashMap::new(),
                        )
                        .expect("publication");
                    assert_eq!(
                        store.volume_delta_telemetry().off_lock_consumed,
                        consumed + 1,
                        "{case}: the prepared work was thrown away"
                    );
                    for file in std::fs::read_dir(dir.path()).expect("list files") {
                        let file = file.expect("file");
                        if file.file_type().expect("file type").is_file() {
                            std::fs::copy(file.path(), copy.path().join(file.file_name()))
                                .expect("copy");
                        }
                    }
                }
            };
            step(0);
            std::thread::scope(|scope| {
                let writer = scope.spawn(|| {
                    rt.execute_query(&format!("UPDATE logged SET grp = 99 WHERE val = 'v-{id}'"))
                });
                is_logged.recv_timeout(wait).expect("the update is logged");
                step(1);
                go_on.send(()).expect("writer waits");
                let result = writer.join().expect("writer").expect("update");
                assert_eq!((result.engine, result.affected_rows), ("runtime-dml", 1));
            });
            rt.index_store_ref().set_mutation_test_hook(None);
            step(2);

            let reopened = open_disk_runtime_with(&copy.path().join("logged.rdb"), mode);
            for (runtime, when) in [(&reopened, "after a kill"), (&rt, "running")] {
                let rows = |condition: &str| {
                    let sql = format!("SELECT id FROM logged {condition}");
                    runtime
                        .execute_query(&sql)
                        .expect(&sql)
                        .result
                        .records
                        .len()
                };
                assert_eq!(rows(""), 3_072, "{case}, {when}");
                assert_eq!(rows("WHERE grp = 99"), 1, "{case}, {when}");
                let both = format!("WHERE val = 'v-{id}' AND grp = 99");
                assert_eq!(rows(&both), 1, "{case}, {when}");
                let findings = runtime.verify_persisted_indexes("logged").expect("compare");
                assert!(findings.is_empty(), "{case}, {when}: {findings:?}");
            }
        });
    }

    /// Under load, other transactions are open when a checkpoint stops the
    /// writers than when it prepared its work. The work must be used, without
    /// the rows of a transaction that is open or was rolled back (B-730).
    #[test]
    fn prepared_work_is_used_although_other_transactions_are_open() {
        run_with_server_stack(|| {
            use crate::runtime::mvcc::set_current_connection_id;
            let _whole = super::super::checkpoint_slices::without_slices();
            let dir = tempfile::tempdir().expect("tempdir");
            let rt = open_disk_runtime(&dir.path().join("kept.rdb"));
            let run = |connection: u64, sql: &str| {
                set_current_connection_id(connection);
                rt.execute_query(sql)
                    .unwrap_or_else(|error| panic!("{sql}: {error}"));
            };
            run(1, "CREATE TABLE kept (id INTEGER, grp INTEGER, val TEXT)");
            run(1, "CREATE UNIQUE INDEX kept_val ON kept (val)");
            run(1, "CREATE INDEX kept_grp ON kept (grp) USING BTREE");
            insert_rows(&rt, "kept", 0..2_048);
            rt.checkpoint().expect("publish the table");
            rt.checkpoint().expect("publish its indexes");
            insert_rows(&rt, "kept", 2_048..3_072);
            for (connection, id, val) in [(2, 5_000, "commits"), (3, 5_001, "rolls back")] {
                run(connection, "BEGIN");
                run(
                    connection,
                    &format!("INSERT INTO kept (id, grp, val) VALUES ({id}, 1, '{val}')"),
                );
            }
            run(4, "BEGIN");
            run(
                4,
                "INSERT INTO kept (id, grp, val) VALUES (5002, 1, 'stays open')",
            );

            let store = rt.db().store();
            let prepared = store
                .prepare_paced_primary(16 * 1024 * 1024)
                .expect("prepare")
                .expect("prepared work");
            assert!(prepared.sparse_delta("kept").is_some(), "no delta");

            run(2, "COMMIT");
            run(3, "ROLLBACK");
            run(5, "BEGIN");
            run(
                5,
                "INSERT INTO kept (id, grp, val) VALUES (5003, 1, 'began later')",
            );
            // A prepared row that an open transaction changes again.
            run(6, "BEGIN");
            run(6, "UPDATE kept SET grp = 77 WHERE id = 2500");
            let before = store.volume_delta_telemetry();
            store
                .persist_checkpoint(
                    false,
                    Some(&prepared),
                    super::super::checkpoint_delta::ReaderDeferral::Never,
                    None,
                    &HashMap::new(),
                )
                .expect("publication");
            let after = store.volume_delta_telemetry();
            assert_eq!(
                (after.off_lock_consumed, after.off_lock_aborted),
                (before.off_lock_consumed + 1, before.off_lock_aborted),
                "the prepared work was thrown away"
            );

            // What this checkpoint left on disk, not what closing would add.
            let copy = tempfile::tempdir().expect("copy directory");
            for file in std::fs::read_dir(dir.path()).expect("list files") {
                let file = file.expect("file");
                if file.file_type().expect("file type").is_file() {
                    std::fs::copy(file.path(), copy.path().join(file.file_name())).expect("copy");
                }
            }
            let reopened = open_disk_runtime(&copy.path().join("kept.rdb"));
            let rows = |runtime: &RedDBRuntime, condition: &str| {
                set_current_connection_id(1);
                runtime
                    .execute_query(&format!("SELECT id FROM kept {condition}"))
                    .expect(condition)
                    .result
                    .records
                    .len()
            };
            for runtime in [&rt, &reopened] {
                assert_eq!(rows(runtime, ""), 3_073);
                assert_eq!(rows(runtime, "WHERE val = 'commits'"), 1);
                assert_eq!(rows(runtime, "WHERE id > 5000"), 0);
                assert_eq!(rows(runtime, "WHERE grp = 1"), 3_072 / 16 + 1);
                assert_eq!(rows(runtime, "WHERE id = 2500 AND grp <> 77"), 1);
            }
            let findings = reopened.verify_persisted_indexes("kept").expect("compare");
            assert!(findings.is_empty(), "{findings:?}");
            for (val, free) in [("commits", false), ("v-2500", false), ("rolls back", true)] {
                let insert = reopened.execute_query(&format!(
                    "INSERT INTO kept (id, grp, val) VALUES (6000, 1, '{val}')"
                ));
                assert_eq!(insert.is_ok(), free, "{val}");
            }

            run(4, "ROLLBACK");
            run(5, "COMMIT");
            run(6, "COMMIT");
            rt.checkpoint().expect("next checkpoint");
            assert_eq!(rows(&rt, ""), 3_074);
            assert_eq!(rows(&rt, "WHERE id = 2500 AND grp = 77"), 1);
            assert_eq!(rows(&rt, "WHERE val = 'began later'"), 1);
            let findings = rt.verify_persisted_indexes("kept").expect("compare");
            assert!(findings.is_empty(), "{findings:?}");
        });
    }

    /// The check ahead of a checkpoint may find a row published as it is and
    /// leave its table to a delta (B-538). A row that changes after the check
    /// must still be written.
    #[test]
    fn a_row_that_changes_after_the_check_is_published_with_its_change() {
        run_with_server_stack(|| {
            use crate::runtime::mvcc::set_current_connection_id;
            let _whole = super::super::checkpoint_slices::without_slices();
            let dir = tempfile::tempdir().expect("tempdir");
            let path = dir.path().join("late.rdb");
            let rt = open_disk_runtime(&path);
            let run = |connection: u64, sql: &str| {
                set_current_connection_id(connection);
                rt.execute_query(sql).expect(sql);
            };
            run(1, "CREATE TABLE late (id INTEGER, grp INTEGER, val TEXT)");
            insert_rows(&rt, "late", 0..2_048);
            rt.checkpoint().expect("publish the table");
            insert_rows(&rt, "late", 2_048..3_072);

            // Rows 0 and 1: loaded from disk by a removal that a walk of the
            // table keeps out. Row 2: replaced by an open transaction.
            let store = rt.db().store();
            let manager = store.get_collection("late").expect("collection");
            let mut ids = Vec::new();
            manager
                .try_for_each_entity(usize::MAX, |entity| {
                    ids.push(entity.id);
                    true
                })
                .expect("row ids");
            ids.sort_unstable();
            let loaded = [ids[0], ids[1]];
            manager
                .try_for_each_entity(usize::MAX, |_| {
                    std::thread::scope(|scope| {
                        scope.spawn(|| {
                            for id in loaded {
                                let removed = manager
                                    .delete_batch_between_walks(&[id], Duration::from_millis(5))
                                    .expect("removal");
                                assert!(removed.is_empty(), "nothing was walking");
                            }
                        });
                    });
                    false
                })
                .expect("walk");
            for id in loaded {
                assert!(manager.get_with(id, |_| ()).is_some(), "not loaded");
            }
            run(2, "BEGIN");
            run(2, "UPDATE late SET val = 'committed late' WHERE id = 2");

            let prepared = store
                .prepare_paced_primary(16 * 1024 * 1024)
                .expect("prepare")
                .expect("a prepared delta");
            assert!(prepared.get("late").is_none(), "the table was copied");

            run(1, "UPDATE late SET val = 'updated late' WHERE id = 0");
            run(1, "DELETE FROM late WHERE id = 1");
            run(2, "COMMIT");
            store
                .persist_checkpoint(
                    false,
                    Some(&prepared),
                    super::super::checkpoint_delta::ReaderDeferral::Never,
                    None,
                    &HashMap::new(),
                )
                .expect("publication");

            // What this checkpoint left on disk, not what closing would add.
            let copy = tempfile::tempdir().expect("copy directory");
            for file in std::fs::read_dir(dir.path()).expect("list files") {
                let file = file.expect("file");
                if file.file_type().expect("file type").is_file() {
                    std::fs::copy(file.path(), copy.path().join(file.file_name())).expect("copy");
                }
            }
            let reopened = open_disk_runtime(&copy.path().join("late.rdb"));
            for runtime in [&rt, &reopened] {
                set_current_connection_id(1);
                let read = |sql: &str| {
                    runtime
                        .execute_query(sql)
                        .expect(sql)
                        .result
                        .records
                        .iter()
                        .map(|row| row.get("v").expect("value").display_string())
                        .collect::<Vec<_>>()
                };
                assert_eq!(read("SELECT COUNT(*) AS v FROM late"), ["3071"]);
                assert_eq!(
                    read("SELECT val AS v FROM late WHERE id = 0"),
                    ["'updated late'"]
                );
                assert!(read("SELECT val AS v FROM late WHERE id = 1").is_empty());
                assert_eq!(
                    read("SELECT val AS v FROM late WHERE id = 2"),
                    ["'committed late'"]
                );
            }
        });
    }

    #[test]
    fn paced_primary_stages_multiple_dirty_collections_off_lock_and_catches_up() {
        run_with_server_stack(|| {
            let dir = tempfile::tempdir().expect("tempdir");
            let path = dir.path().join("multi.rdb");
            let rows = crate::storage::unified::segment::CHECKPOINT_ROWS_PLANNED as i64 + 512;

            {
                let rt = open_disk_runtime(&path);
                for tbl in ["multi_a", "multi_b"] {
                    rt.execute_query(&format!(
                        "CREATE TABLE {tbl} (id INTEGER PRIMARY KEY, grp INTEGER, val TEXT)"
                    ))
                    .expect("create table");
                    rt.execute_query(&format!("CREATE INDEX idx_{tbl}_grp ON {tbl} (grp)"))
                        .expect("create index");
                    insert_rows(&rt, tbl, 0..rows);
                }

                let store = rt.db().store();
                for tbl in ["multi_a", "multi_b"] {
                    let manager = store.get_collection(tbl).expect("table");
                    manager.forget_checkpoint_mutations();
                }
                let prepared = store
                    .prepare_paced_primary(32 * 1024 * 1024)
                    .expect("prepare multi")
                    .expect("expected staged collections");
                assert!(
                    prepared.collections.contains_key("multi_a")
                        && prepared.collections.contains_key("multi_b"),
                    "both large dirty collections should be staged: {:?}",
                    prepared.collections.keys().collect::<Vec<_>>()
                );
                for tbl in ["multi_a", "multi_b"] {
                    let staged = prepared.get(tbl).expect("staged collection");
                    let ki = staged
                        .key_index
                        .as_ref()
                        .expect("staged key + secondary indexes");
                    assert!(ki.indexed, "{tbl} key index should be staged");
                    assert!(
                        ki.secondary.contains_key(&format!("idx_{tbl}_grp")),
                        "{tbl} secondary index should be staged"
                    );
                }

                // Concurrent writes arrive on BOTH staged collections AFTER staging
                // completes and BEFORE final publication.
                for tbl in ["multi_a", "multi_b"] {
                    for id in rows..rows + 64 {
                        rt.execute_query(&format!(
                            "INSERT INTO {tbl} (id, grp, val) VALUES ({id}, 99, 'post-{id}')"
                        ))
                        .expect("post-cutoff insert");
                    }
                    rt.execute_query(&format!(
                        "UPDATE {tbl} SET grp = 77, val = 'updated' WHERE id >= 10 AND id < 20"
                    ))
                    .expect("post-cutoff update");
                    rt.execute_query(&format!("DELETE FROM {tbl} WHERE id >= 20 AND id < 30"))
                        .expect("post-cutoff delete");
                }

                super::impl_pages::CHECKPOINT_SERIALIZED_ROWS.with(|c| c.set(0));
                store
                    .persist_checkpoint(
                        false,
                        Some(&prepared),
                        super::super::checkpoint_delta::ReaderDeferral::Never,
                        None,
                        &HashMap::new(),
                    )
                    .expect("final checkpoint publication");

                let serialized = super::impl_pages::CHECKPOINT_SERIALIZED_ROWS.with(|c| c.get());
                assert!(
                serialized < 1_000,
                "staged collections (33,792 rows) with post-cutoff writes must catch up instead of falling back to full rebuild (serialized={serialized})"
            );
                let lock_hold_ms = super::impl_pages::last_checkpoint_lock_hold_ms();
                eprintln!(
                "paced_primary_stages_multiple_dirty_collections: final vault_publication_lock held for {lock_hold_ms} ms (serialized_small_system_rows={serialized})"
            );

                rt.graceful_shutdown(false).expect("shutdown");
            }

            // Reopen and verify all pre-cutoff + post-cutoff rows and secondary indexes.
            {
                let rt = open_disk_runtime(&path);
                for tbl in ["multi_a", "multi_b"] {
                    let cnt = rt
                        .execute_query(&format!("SELECT COUNT(*) AS c FROM {tbl}"))
                        .expect("count")
                        .result
                        .records[0]
                        .get("c")
                        .unwrap()
                        .clone();
                    assert_eq!(
                        cnt,
                        reddb_types::Value::Integer(rows + 64 - 10),
                        "{tbl} count"
                    );

                    let post_rows = rt
                        .execute_query(&format!("SELECT id FROM {tbl} WHERE grp = 99"))
                        .expect("secondary index post-cutoff inserts")
                        .result
                        .records;
                    assert_eq!(post_rows.len(), 64, "{tbl} post-cutoff inserts via index");

                    let updated_rows = rt
                        .execute_query(&format!("SELECT id, val FROM {tbl} WHERE grp = 77"))
                        .expect("secondary index post-cutoff updates")
                        .result
                        .records;
                    assert_eq!(
                        updated_rows.len(),
                        10,
                        "{tbl} post-cutoff updates via index"
                    );

                    let deleted_rows = rt
                        .execute_query(&format!("SELECT id FROM {tbl} WHERE id >= 20 AND id < 30"))
                        .expect("deleted check")
                        .result
                        .records;
                    assert!(deleted_rows.is_empty(), "{tbl} deleted rows resurrected");
                }
                rt.graceful_shutdown(false).expect("shutdown");
            }
            assert_scrub_clean(&path, "multi-collection catch-up");
        });
    }

    #[test]
    fn paced_primary_concurrent_same_and_unrelated_writes_catch_up_and_scrub_clean() {
        run_with_server_stack(|| {
            let dir = tempfile::tempdir().expect("tempdir");
            let path = dir.path().join("concurrent_hammer.rdb");
            let base_rows =
                crate::storage::unified::segment::CHECKPOINT_MUTATIONS_MAX as i64 + 1_024;

            let expected_hot_inserts: Vec<i64>;
            let expected_side_inserts: Vec<i64>;

            {
                let rt = Arc::new(open_disk_runtime(&path));
                rt.execute_query(
                    "CREATE TABLE hot_tbl (id INTEGER PRIMARY KEY, grp INTEGER, val TEXT)",
                )
                .expect("create hot_tbl");
                rt.execute_query("CREATE INDEX idx_hot_grp ON hot_tbl (grp)")
                    .expect("create hot index");
                rt.execute_query("CREATE TABLE side_tbl (id INTEGER PRIMARY KEY, val INTEGER)")
                    .expect("create side_tbl");

                insert_rows(&rt, "hot_tbl", 0..base_rows);

                let stop = Arc::new(AtomicBool::new(false));
                let rt_hot = Arc::clone(&rt);
                let stop_hot = Arc::clone(&stop);
                let hot_writer = std::thread::Builder::new()
                .stack_size(8 * 1024 * 1024)
                .spawn(move || {
                let mut inserted = Vec::new();
                let mut next_id = base_rows;
                let mut max_write_ms = 0u64;
                while !stop_hot.load(Ordering::Acquire) && inserted.len() < 300 {
                    let t0 = Instant::now();
                    rt_hot
                        .execute_query(&format!(
                            "INSERT INTO hot_tbl (id, grp, val) VALUES ({next_id}, 88, 'live-{next_id}')"
                        ))
                        .expect("concurrent hot insert");
                    max_write_ms = max_write_ms.max(t0.elapsed().as_millis() as u64);
                    inserted.push(next_id);
                    next_id += 1;
                    // Also mix in updates to previously loaded rows on the same table.
                    if inserted.len() % 10 == 0 {
                        let target = (inserted.len() as i64) * 3;
                        rt_hot
                            .execute_query(&format!(
                                "UPDATE hot_tbl SET grp = 55, val = 'upd-{target}' WHERE id = {target}"
                            ))
                            .expect("concurrent hot update");
                    }
                    std::thread::sleep(Duration::from_millis(1));
                }
                (inserted, max_write_ms)
            });

                let rt_side = Arc::clone(&rt);
                let stop_side = Arc::clone(&stop);
                let side_writer = std::thread::Builder::new()
                    .stack_size(8 * 1024 * 1024)
                    .spawn(move || {
                        let mut inserted = Vec::new();
                        let mut next_id = 1i64;
                        let mut max_write_ms = 0u64;
                        while !stop_side.load(Ordering::Acquire) && inserted.len() < 300 {
                            let t0 = Instant::now();
                            rt_side
                                .execute_query(&format!(
                                    "INSERT INTO side_tbl (id, val) VALUES ({next_id}, {})",
                                    next_id * 10
                                ))
                                .expect("concurrent side insert");
                            max_write_ms = max_write_ms.max(t0.elapsed().as_millis() as u64);
                            inserted.push(next_id);
                            next_id += 1;
                            std::thread::sleep(Duration::from_millis(1));
                        }
                        (inserted, max_write_ms)
                    });

                // Let writers warm up, then run checkpoint concurrently.
                std::thread::sleep(Duration::from_millis(20));
                super::impl_pages::CHECKPOINT_SERIALIZED_ROWS.with(|c| c.set(0));
                let cp_started = Instant::now();
                rt.checkpoint().expect("concurrent checkpoint");
                let cp_total_ms = cp_started.elapsed().as_millis() as u64;
                let lock_hold_ms = super::impl_pages::last_checkpoint_lock_hold_ms();

                stop.store(true, Ordering::Release);
                let (hot_ids, hot_max_ms) =
                    hot_writer.expect("spawn hot").join().expect("hot writer");
                let (side_ids, side_max_ms) = side_writer
                    .expect("spawn side")
                    .join()
                    .expect("side writer");

                eprintln!(
                "concurrent_hammer: checkpoint_total={cp_total_ms}ms, final_lock_hold={lock_hold_ms}ms, hot_writes={} (max={hot_max_ms}ms), side_writes={} (max={side_max_ms}ms)",
                hot_ids.len(),
                side_ids.len()
            );
                assert!(
                    !hot_ids.is_empty() && !side_ids.is_empty(),
                    "concurrent writers must make progress during checkpoint"
                );
                let serialized = super::impl_pages::CHECKPOINT_SERIALIZED_ROWS.with(|c| c.get());
                assert!(
                serialized < 1_000,
                "checkpoint must not abort staging of 17,408-row hot_tbl and fall back to full synchronous rebuild (serialized={serialized})"
            );

                expected_hot_inserts = hot_ids;
                expected_side_inserts = side_ids;

                rt.graceful_shutdown(false).expect("shutdown");
            }

            // Reopen from disk + WAL replay and verify zero lost writes, zero duplicates,
            // consistent secondary index, and clean offline scrub.
            {
                let rt = open_disk_runtime(&path);
                let hot_cnt = rt
                    .execute_query("SELECT COUNT(*) AS c FROM hot_tbl")
                    .expect("hot count")
                    .result
                    .records[0]
                    .get("c")
                    .unwrap()
                    .clone();
                assert_eq!(
                    hot_cnt,
                    reddb_types::Value::Integer(base_rows + expected_hot_inserts.len() as i64)
                );

                let live_via_idx = rt
                    .execute_query("SELECT id FROM hot_tbl WHERE grp = 88")
                    .expect("secondary index scan for live inserts")
                    .result
                    .records
                    .len();
                assert_eq!(live_via_idx, expected_hot_inserts.len());

                let updated_via_idx = rt
                    .execute_query("SELECT id FROM hot_tbl WHERE grp = 55")
                    .expect("secondary index scan for live updates")
                    .result
                    .records
                    .len();
                assert_eq!(updated_via_idx, expected_hot_inserts.len() / 10);

                let side_cnt = rt
                    .execute_query("SELECT COUNT(*) AS c FROM side_tbl")
                    .expect("side count")
                    .result
                    .records[0]
                    .get("c")
                    .unwrap()
                    .clone();
                assert_eq!(
                    side_cnt,
                    reddb_types::Value::Integer(expected_side_inserts.len() as i64)
                );

                rt.graceful_shutdown(false).expect("shutdown");
            }
            assert_scrub_clean(&path, "concurrent same + unrelated writes");
        });
    }

    #[test]
    fn paced_primary_preserves_mvcc_uncommitted_transactions_across_staging_and_catchup() {
        run_with_server_stack(|| {
            use crate::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};

            let dir = tempfile::tempdir().expect("tempdir");
            let path = dir.path().join("mvcc_staged.rdb");
            let base_rows = crate::storage::unified::segment::CHECKPOINT_ROWS_PLANNED as i64 + 512;

            {
                let rt = open_disk_runtime(&path);
                rt.execute_query(
                    "CREATE TABLE mvcc_t (id INTEGER PRIMARY KEY, grp INTEGER, val TEXT)",
                )
                .expect("create table");
                rt.execute_query("CREATE INDEX idx_mvcc_grp ON mvcc_t (grp)")
                    .expect("create index");
                insert_rows(&rt, "mvcc_t", 0..base_rows);

                // Conn 1: starts BEFORE staging, commits BEFORE final publication.
                set_current_connection_id(101);
                rt.execute_query("BEGIN").expect("begin c1");
                rt.execute_query(&format!(
                    "INSERT INTO mvcc_t (id, grp, val) VALUES ({}, 41, 'c1-ins')",
                    base_rows + 1
                ))
                .expect("c1 insert");
                rt.execute_query("UPDATE mvcc_t SET grp = 41, val = 'c1-upd' WHERE id = 1")
                    .expect("c1 update");

                // Conn 2: starts BEFORE staging, stays OPEN across publication, rolls back AFTER.
                set_current_connection_id(102);
                rt.execute_query("BEGIN").expect("begin c2");
                rt.execute_query(&format!(
                    "INSERT INTO mvcc_t (id, grp, val) VALUES ({}, 42, 'c2-ins')",
                    base_rows + 2
                ))
                .expect("c2 insert");
                rt.execute_query("UPDATE mvcc_t SET grp = 42, val = 'c2-upd' WHERE id = 2")
                    .expect("c2 update");
                clear_current_connection_id();

                // Stage off-lock while both Conn 1 and Conn 2 are uncommitted.
                let store = rt.db().store();
                let manager = store.get_collection("mvcc_t").expect("table");
                manager.forget_checkpoint_mutations();
                let prepared = store
                    .prepare_paced_primary(32 * 1024 * 1024)
                    .expect("stage")
                    .expect("expected staged mvcc_t");
                assert!(prepared.collections.contains_key("mvcc_t"));

                // Commit Conn 1 before final publication.
                set_current_connection_id(101);
                rt.execute_query("COMMIT").expect("commit c1");

                // Conn 3: starts AFTER staging, stays OPEN across publication, commits AFTER.
                set_current_connection_id(103);
                rt.execute_query("BEGIN").expect("begin c3");
                rt.execute_query(&format!(
                    "INSERT INTO mvcc_t (id, grp, val) VALUES ({}, 43, 'c3-ins')",
                    base_rows + 3
                ))
                .expect("c3 insert");
                clear_current_connection_id();

                // Publish staged checkpoint with Conn 1 committed, Conn 2 & 3 open.
                store
                    .persist_checkpoint(
                        false,
                        Some(&prepared),
                        super::super::checkpoint_delta::ReaderDeferral::Never,
                        None,
                        &HashMap::new(),
                    )
                    .expect("publish checkpoint");

                // Roll back Conn 2 and commit Conn 3 AFTER publication.
                set_current_connection_id(102);
                rt.execute_query("ROLLBACK").expect("rollback c2");
                set_current_connection_id(103);
                rt.execute_query("COMMIT").expect("commit c3");
                clear_current_connection_id();

                // Verify live visibility and run a follow-up checkpoint.
                let c1 = rt
                    .execute_query("SELECT id FROM mvcc_t WHERE grp = 41 ORDER BY id")
                    .expect("c1 query")
                    .result
                    .records;
                assert_eq!(c1.len(), 2, "c1 insert + update must be visible");

                let c2 = rt
                    .execute_query("SELECT id FROM mvcc_t WHERE grp = 42")
                    .expect("c2 query")
                    .result
                    .records;
                assert!(c2.is_empty(), "rolled-back c2 must be invisible");

                let c3 = rt
                    .execute_query("SELECT id FROM mvcc_t WHERE grp = 43")
                    .expect("c3 query")
                    .result
                    .records;
                assert_eq!(c3.len(), 1, "committed c3 must be visible");

                rt.checkpoint().expect("second checkpoint");
                rt.graceful_shutdown(false).expect("shutdown");
            }

            // Reopen and verify MVCC durability + index agreement + clean scrub.
            {
                let rt = open_disk_runtime(&path);
                let mut by_grp: BTreeMap<i64, usize> = BTreeMap::new();
                for grp in [41, 42, 43] {
                    let n = rt
                        .execute_query(&format!("SELECT id FROM mvcc_t WHERE grp = {grp}"))
                        .expect("reopened grp query")
                        .result
                        .records
                        .len();
                    by_grp.insert(grp, n);
                }
                assert_eq!(by_grp[&41], 2, "c1 durable");
                assert_eq!(by_grp[&42], 0, "c2 rolled back");
                assert_eq!(by_grp[&43], 1, "c3 durable");

                let total = rt
                    .execute_query("SELECT COUNT(*) AS c FROM mvcc_t")
                    .expect("total count")
                    .result
                    .records[0]
                    .get("c")
                    .unwrap()
                    .clone();
                assert_eq!(total, reddb_types::Value::Integer(base_rows + 2));

                rt.graceful_shutdown(false).expect("shutdown");
            }
            assert_scrub_clean(&path, "mvcc staged catch-up");
        });
    }

    #[test]
    fn direct_store_persist_auto_stages_large_disk_resident_collection_off_lock() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("direct_persist.rdb");
        let rows = crate::storage::unified::segment::CHECKPOINT_MUTATIONS_MAX as u64 + 512;

        let config = UnifiedStoreConfig {
            resident_memory_bytes_max: Some(64 * 1024 * 1024),
            durability_mode: DurabilityMode::Strict,
            ..UnifiedStoreConfig::default()
        };
        {
            let store = UnifiedStore::open_with_config(&path, config.clone()).expect("open");
            let entities: Vec<_> = (1..=rows)
                .map(|id| {
                    UnifiedEntity::table_row(
                        EntityId::new(id),
                        "direct_rows",
                        id,
                        vec![Value::Integer(id as i64)],
                    )
                })
                .collect();
            store.bulk_insert("direct_rows", entities).expect("seed");

            super::impl_pages::CHECKPOINT_SERIALIZED_ROWS.with(|c| c.set(0));
            store.persist().expect("auto-staged persist");
            assert_eq!(
                super::impl_pages::CHECKPOINT_SERIALIZED_ROWS.with(|c| c.get()),
                0,
                "direct store.persist() should auto-stage large collections off-lock"
            );
        }
        {
            let reopened = UnifiedStore::open_with_config(&path, config).expect("reopen");
            assert_eq!(
                reopened
                    .get_collection("direct_rows")
                    .expect("collection")
                    .count(),
                rows as usize
            );
        }
        assert_scrub_clean(&path, "direct store.persist() auto-staging");
    }

    /// Every publication waits for the disk many times. The postings of one
    /// index were published 8,192 at a time, first as runs and again when the
    /// runs were merged: hundreds of publications for a million rows (B-902).
    #[test]
    fn spilled_index_postings_are_published_in_full_batches() {
        const POSTINGS: u32 = 100_000;
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("spilled_postings.rdb");
        let store = UnifiedStore::open_with_config(
            &path,
            UnifiedStoreConfig {
                resident_memory_bytes_max: Some(64 * 1024 * 1024),
                durability_mode: DurabilityMode::Strict,
                ..UnifiedStoreConfig::default()
            },
        )
        .expect("open");
        let pager = store.pager.as_ref().expect("pager");
        let batch = IndexBatch {
            postings: STAGED_INDEX_BATCH_POSTINGS_SERVER,
            bytes: STAGED_INDEX_BATCH_BYTES_SERVER,
        };
        let mut run = StagedPostingRun::default();
        STAGED_PUBLICATIONS.with(|count| count.set(0));
        for number in 0..POSTINGS {
            // Not in key order: 7,919 and 100,000 have no common divisor.
            let key = (u64::from(number) * 7_919 % u64::from(POSTINGS)) as u32;
            let mut posting = [0u8; 24];
            posting[..4].copy_from_slice(&key.to_be_bytes());
            run.push(&posting);
            if number == POSTINGS / 2 {
                run.spill(&store, pager, batch).expect("spill");
            }
        }
        let tree = UnifiedStore::new_derived_btree(pager).expect("tree");
        run.finish_into(&store, pager, &tree, batch).expect("merge");
        let published = STAGED_PUBLICATIONS.with(std::cell::Cell::get);
        assert_eq!(published, 8, "two for each run, four for the merged index");

        let mut cursor = tree.cursor_first().expect("cursor");
        for key in 0..POSTINGS {
            let (posting, _) = cursor.next().expect("read").expect("posting");
            assert_eq!(posting[..4], key.to_be_bytes());
        }
        assert!(cursor.next().expect("read").is_none());
    }

    #[test]
    fn m14_stage1_multipass_off_lock_catchup_converges_past_16384_ids_and_scrubs_clean() {
        run_with_server_stack(|| {
            let dir = tempfile::tempdir().expect("tempdir");
            let path = dir.path().join("m14_stage1_multipass.rdb");
            let initial_rows = 33_000i64;
            let pass0_rows = 10_000i64;
            let pass1_rows = 10_000i64;
            let pass2_rows = 3_000i64;
            let total_inserted = initial_rows + pass0_rows + pass1_rows + pass2_rows;

            {
                let rt = open_disk_runtime(&path);
                rt.execute_query(
                    "CREATE TABLE accounts (id INTEGER PRIMARY KEY, grp INTEGER, val TEXT)",
                )
                .expect("create table");
                rt.execute_query("CREATE INDEX idx_accounts_grp ON accounts (grp)")
                    .expect("create secondary index");
                insert_rows(&rt, "accounts", 0..initial_rows);

                let rt_hook = rt.clone();
                let hook = set_catchup_pass_hook(move |collection, pass| {
                    if collection != "accounts" {
                        return;
                    }
                    match pass {
                        0 => {
                            // Mid-stage between Phase 2a and Phase 2b: +10,000 rows + updates + deletes.
                            insert_rows(
                                &rt_hook,
                                "accounts",
                                initial_rows..initial_rows + pass0_rows,
                            );
                            rt_hook
                                .execute_query(
                                    "UPDATE accounts SET grp = 77, val = 'p0' WHERE id >= 10 AND id < 20",
                                )
                                .expect("pass0 update");
                            rt_hook
                                .execute_query("DELETE FROM accounts WHERE id >= 20 AND id < 30")
                                .expect("pass0 delete");
                        }
                        1 => {
                            // After Phase 2b (Catch-Up Pass 1): +10,000 more rows (total 20,000 > 16,384!).
                            let start = initial_rows + pass0_rows;
                            insert_rows(&rt_hook, "accounts", start..start + pass1_rows);
                            rt_hook
                                .execute_query(
                                    "UPDATE accounts SET grp = 88, val = 'p1' WHERE id >= 30 AND id < 40",
                                )
                                .expect("pass1 update");
                        }
                        2 => {
                            // After Catch-Up Pass 1 (Catch-Up Pass 2): +3,000 more rows (total 23,000!).
                            let start = initial_rows + pass0_rows + pass1_rows;
                            insert_rows(&rt_hook, "accounts", start..start + pass2_rows);
                        }
                        _ => {}
                    }
                });

                let store = rt.db().store();
                let prepared = store
                    .prepare_paced_primary(32 * 1024 * 1024)
                    .expect("prepare_paced_primary");
                drop(hook);
                let prepared = prepared.unwrap_or_else(|| {
                    panic!(
                        "multi-pass catch-up must converge instead of aborting past 16,384 IDs; telemetry={:?}",
                        store.paced_primary_telemetry()
                    )
                });
                assert!(prepared.get("accounts").is_some());

                super::impl_pages::CHECKPOINT_SERIALIZED_ROWS.with(|c| c.set(0));
                store
                    .persist_checkpoint(
                        false,
                        Some(&prepared),
                        super::super::checkpoint_delta::ReaderDeferral::Never,
                        None,
                        &HashMap::new(),
                    )
                    .expect("persist_checkpoint with multi-pass prepared tree");
                let serialized = super::impl_pages::CHECKPOINT_SERIALIZED_ROWS.with(|c| c.get());
                assert!(
                    serialized < 500,
                    "final cut must accept staged multi-pass tree with zero full table rebuild (only small system rows); serialized={serialized}"
                );

                let tel = store.paced_primary_telemetry();
                assert!(
                    tel.catchup_passes >= 3,
                    "expected >= 3 off-lock catch-up passes, got {tel:?}"
                );
                assert!(
                    tel.catchup_rows_applied >= (pass0_rows + pass1_rows + pass2_rows) as u64,
                    "expected >= 23,000 catch-up rows applied, got {tel:?}"
                );
                assert_eq!(tel.cut_accepted, 1, "expected 1 accepted cut, got {tel:?}");
                assert_eq!(tel.cut_aborted_delta_limit, 0);
                assert_eq!(tel.cut_aborted_journal_lost, 0);
            }

            // Reopen from disk and verify exact row count, updates, deletes, secondary index, and COUNT.
            let reopened = open_disk_runtime(&path);
            let expected_count = total_inserted - 10; // deleted ids 20..30
            let cnt = reopened
                .execute_query("SELECT COUNT(*) AS c FROM accounts")
                .expect("count after reopen");
            assert_eq!(
                cnt.result.records[0].get("c"),
                Some(&Value::Integer(expected_count))
            );
            let p0 = reopened
                .execute_query("SELECT COUNT(*) AS c FROM accounts WHERE grp = 77")
                .expect("grp=77 index query");
            assert_eq!(p0.result.records[0].get("c"), Some(&Value::Integer(10)));
            let p1 = reopened
                .execute_query("SELECT COUNT(*) AS c FROM accounts WHERE grp = 88")
                .expect("grp=88 index query");
            assert_eq!(p1.result.records[0].get("c"), Some(&Value::Integer(10)));
            let deleted = reopened
                .execute_query("SELECT COUNT(*) AS c FROM accounts WHERE id >= 20 AND id < 30")
                .expect("deleted range");
            assert_eq!(deleted.result.records[0].get("c"), Some(&Value::Integer(0)));
            let tail = reopened
                .execute_query(&format!(
                    "SELECT id, val FROM accounts WHERE id = {}",
                    total_inserted - 1
                ))
                .expect("tail row");
            assert_eq!(tail.result.records.len(), 1);
            assert_eq!(
                tail.result.records[0].get("val"),
                Some(&Value::text(format!("v-{}", total_inserted - 1)))
            );
            reopened.checkpoint().expect("checkpoint reopened");
            drop(reopened);

            assert_scrub_clean(&path, "m14 stage1 multi-pass off-lock catch-up");
        });
    }

    /// Four tables that need a copy, and the store they are in.
    fn four_tables_to_copy(path: &std::path::Path) -> RedDBRuntime {
        let rt = open_disk_runtime(path);
        for table in ["a", "b", "c", "d"] {
            rt.execute_query(&format!(
                "CREATE TABLE {table} (id INTEGER PRIMARY KEY, grp INTEGER, val TEXT)"
            ))
            .expect("create table");
            insert_rows(&rt, table, 0..17_000);
        }
        rt
    }

    fn publish_copies(rt: &RedDBRuntime, prepared: &PreparedPrimary) {
        rt.db()
            .store()
            .persist_checkpoint(
                false,
                Some(prepared),
                super::super::checkpoint_delta::ReaderDeferral::Never,
                None,
                &HashMap::new(),
            )
            .expect("checkpoint");
    }

    fn assert_rows_after_a_start(path: &std::path::Path, table: &str, rows: i64) {
        let rt = open_disk_runtime(path);
        let found = rt
            .execute_query(&format!("SELECT COUNT(*) AS c FROM {table}"))
            .expect("count");
        assert_eq!(
            found.result.records[0].get("c"),
            Some(&Value::Integer(rows))
        );
        // Only a file without a log can be scrubbed.
        rt.graceful_shutdown(true).expect("shutdown");
        drop(rt);
        assert_scrub_clean(path, table);
    }

    /// What changes in a table before its own copy starts is in that copy, and
    /// is not written a second time.
    #[test]
    fn each_table_is_copied_as_it_is_when_its_turn_comes() {
        run_with_server_stack(|| {
            let dir = tempfile::tempdir().expect("tempdir");
            let path = dir.path().join("turns.rdb");
            {
                let rt = four_tables_to_copy(&path);
                let (other, mut first) = (rt.clone(), true);
                let hook = set_catchup_pass_hook(move |collection, _| {
                    if std::mem::take(&mut first) {
                        assert_eq!(collection, "a");
                        insert_rows(&other, "d", 17_000..27_000);
                    }
                });
                let store = rt.db().store();
                let prepared = store
                    .prepare_paced_primary(32 * 1024 * 1024)
                    .expect("prepare")
                    .expect("copies");
                drop(hook);
                for table in ["a", "b", "c", "d"] {
                    assert!(prepared.get(table).is_some(), "no copy of {table}");
                }
                let told = store.paced_primary_telemetry();
                assert!(
                    told.catchup_rows_applied < 10_000,
                    "rows that changed before the copy are written twice: {told:?}"
                );
                publish_copies(&rt, &prepared);
            }
            assert_rows_after_a_start(&path, "d", 27_000);
        });
    }

    /// Fifteen tables were copied for 28 seconds before the one whose writers
    /// had asked for the checkpoint.
    #[test]
    fn a_table_that_somebody_waits_for_is_copied_first() {
        run_with_server_stack(|| {
            let dir = tempfile::tempdir().expect("tempdir");
            let path = dir.path().join("asked.rdb");
            {
                let rt = four_tables_to_copy(&path);
                let store = rt.db().store();
                let asked = store
                    .claim_volume_delta_handoff_for_test("c")
                    .expect("asked for before");
                let later = Arc::new(parking_lot::Mutex::new(None));
                let (other, slot) = (Arc::clone(&store), Arc::clone(&later));
                let hook = set_catchup_pass_hook(move |collection, _| {
                    let mut slot = slot.lock();
                    if slot.is_none() {
                        assert_eq!(collection, "c");
                        *slot = other.claim_volume_delta_handoff_for_test("d");
                    }
                });
                super::super::take_republished_collections();
                let prepared = store
                    .prepare_paced_primary(32 * 1024 * 1024)
                    .expect("prepare")
                    .expect("copies");
                drop(hook);
                let order: Vec<String> = super::super::take_republished_collections()
                    .iter()
                    .filter_map(|copy| copy.strip_suffix(": copied in staged batches"))
                    .filter(|table| !table.starts_with("red."))
                    .map(str::to_owned)
                    .collect();
                assert_eq!(order, ["c", "d", "a", "b"]);
                publish_copies(&rt, &prepared);
                drop((asked, later));
            }
            assert_rows_after_a_start(&path, "c", 17_000);
        });
    }

    /// Writers go on with one copy while another writes what changed. The
    /// checkpoint gets little of that, and not all that the first round left.
    #[test]
    fn copies_write_their_changes_again_until_little_is_left() {
        run_with_server_stack(|| {
            let dir = tempfile::tempdir().expect("tempdir");
            let path = dir.path().join("rounds.rdb");
            let written = Arc::new(std::sync::atomic::AtomicI64::new(17_000));
            {
                let rt = four_tables_to_copy(&path);
                let (other, rows) = (rt.clone(), Arc::clone(&written));
                // Whichever table has the last turn of a round, one that had
                // its turn gets rows: many, then half as many, and so on.
                let (mut more, mut in_b, mut turns) = (6_000, 17_000, 0);
                let hook = set_catchup_pass_hook(move |collection, pass| {
                    if pass > 0 {
                        return;
                    }
                    turns += 1;
                    if turns % 4 > 0 {
                        return;
                    }
                    if collection == "a" {
                        insert_rows(&other, "b", in_b..in_b + more);
                        in_b += more;
                    } else {
                        let first = rows.fetch_add(more, Ordering::SeqCst);
                        insert_rows(&other, "a", first..first + more);
                    }
                    more /= 2;
                });
                let prepared = rt
                    .db()
                    .store()
                    .prepare_paced_primary(32 * 1024 * 1024)
                    .expect("prepare")
                    .expect("copies");
                drop(hook);
                assert!(
                    (2..=LAST_ROUNDS_MAX).contains(&prepared.last_rounds)
                        && prepared.changes_left <= OFF_LOCK_CONVERGED_ROWS,
                    "{} rounds, {} changes left",
                    prepared.last_rounds,
                    prepared.changes_left
                );
                publish_copies(&rt, &prepared);
            }
            assert_rows_after_a_start(&path, "a", written.load(Ordering::SeqCst));
        });
    }

    /// The rounds end, also with a writer that never gets slower.
    #[test]
    fn the_last_rounds_end_with_a_writer_that_does_not() {
        run_with_server_stack(|| {
            let dir = tempfile::tempdir().expect("tempdir");
            let path = dir.path().join("endless.rdb");
            let written = Arc::new(std::sync::atomic::AtomicI64::new(17_000));
            {
                let rt = four_tables_to_copy(&path);
                let (other, rows) = (rt.clone(), Arc::clone(&written));
                // Whichever copy comes last leaves the rows of another one.
                let mut in_b = 17_000;
                let hook = set_catchup_pass_hook(move |collection, _| {
                    if collection == "a" {
                        insert_rows(&other, "b", in_b..in_b + 4_000);
                        in_b += 4_000;
                    } else {
                        let first = rows.fetch_add(4_000, Ordering::SeqCst);
                        insert_rows(&other, "a", first..first + 4_000);
                    }
                });
                let prepared = rt
                    .db()
                    .store()
                    .prepare_paced_primary(32 * 1024 * 1024)
                    .expect("prepare")
                    .expect("copies");
                drop(hook);
                assert!(
                    prepared.last_rounds <= LAST_ROUNDS_MAX && prepared.changes_left >= 4_000,
                    "{} rounds, {} changes left",
                    prepared.last_rounds,
                    prepared.changes_left
                );
                publish_copies(&rt, &prepared);
            }
            assert_rows_after_a_start(&path, "a", written.load(Ordering::SeqCst));
        });
    }

    const LATER_FIRST: i64 = 33_000;
    const LATER_ONE_STATEMENT: i64 = 17_000;
    const LATER_MEANWHILE: i64 = 24_000;
    /// All of them, less the ten that are deleted meanwhile.
    const LATER_ROWS: i64 = LATER_FIRST + LATER_ONE_STATEMENT + LATER_MEANWHILE - 10;

    /// A table with a first copy, and more changed rows since than the journal
    /// holds: the next checkpoint copies it too.
    fn with_a_later_copy_due(path: &std::path::Path) -> RedDBRuntime {
        let rt = open_disk_runtime(path);
        rt.execute_query("CREATE TABLE later (id INTEGER PRIMARY KEY, grp INTEGER, val TEXT)")
            .expect("create table");
        rt.execute_query("CREATE INDEX idx_later_grp ON later (grp)")
            .expect("create index");
        insert_rows(&rt, "later", 0..LATER_FIRST);
        rt.checkpoint().expect("first copy");
        let ids: Vec<String> = (LATER_FIRST..LATER_FIRST + LATER_ONE_STATEMENT)
            .map(|id| format!("({id}, {}, 'v-{id}')", id % 16))
            .collect();
        rt.execute_query(&format!(
            "INSERT INTO later (id, grp, val) VALUES {}",
            ids.join(",")
        ))
        .expect("one large insert");
        let store = rt.db().store();
        let manager = store.get_collection("later").expect("collection");
        assert_ne!(manager.backing_root_page().unwrap_or(0), 0);
        assert!(!store.next_checkpoint_is_a_delta_for_test("later"));
        rt
    }

    /// A writer beside the copy changes more rows than the journal holds. Then
    /// `then` runs for each further pass that catches up with it.
    fn write_beside_the_copy(
        rt: &RedDBRuntime,
        mut then: impl FnMut(usize) + Send + 'static,
    ) -> CatchupPassHookGuard {
        let rt = rt.clone();
        set_catchup_pass_hook(move |collection, pass| {
            if collection != "later" {
                return;
            }
            if pass == 0 {
                let start = LATER_FIRST + LATER_ONE_STATEMENT;
                std::thread::scope(|scope| {
                    std::thread::Builder::new()
                        .stack_size(8 * 1024 * 1024)
                        .spawn_scoped(scope, || {
                            insert_rows(&rt, "later", start..start + LATER_MEANWHILE);
                            rt.execute_query("UPDATE later SET grp = 99 WHERE id < 10")
                                .expect("update meanwhile");
                            rt.execute_query("DELETE FROM later WHERE id >= 20 AND id < 30")
                                .expect("delete meanwhile");
                        })
                        .expect("writer")
                        .join()
                        .expect("writer");
                });
            }
            then(pass);
        })
    }

    fn count_later(rt: &RedDBRuntime, filter: &str) -> Option<Value> {
        let answer = rt
            .execute_query(&format!("SELECT COUNT(*) AS c FROM later{filter}"))
            .expect("count");
        answer.result.records[0].get("c").cloned()
    }

    fn assert_later_rows(path: &std::path::Path, stopped: &'static str) {
        let reopened = open_disk_runtime(path);
        let count = |filter: &str| count_later(&reopened, filter);
        for look in 0..2 {
            assert_eq!(
                count(""),
                Some(Value::Integer(LATER_ROWS)),
                "{stopped}, look {look}"
            );
            assert_eq!(count(" WHERE grp = 99"), Some(Value::Integer(10)));
            assert_eq!(
                count(" WHERE id >= 20 AND id < 30"),
                Some(Value::Integer(0))
            );
            assert_eq!(
                count(&format!(
                    " WHERE id >= {}",
                    LATER_FIRST + LATER_ONE_STATEMENT
                )),
                Some(Value::Integer(LATER_MEANWHILE))
            );
            reopened.checkpoint().expect("next checkpoint");
        }
        drop(reopened);
        assert_scrub_clean(path, "a later copy with many writes meanwhile");
    }

    /// Only the first copy of a table collected the rows its writers changed
    /// meanwhile. A later one lost them past the end of the journal, and the
    /// checkpoint copied the table again with every writer waiting.
    #[test]
    fn a_later_copy_of_a_table_keeps_up_with_more_writes_than_the_journal_holds() {
        run_with_server_stack(|| {
            let dir = tempfile::tempdir().expect("tempdir");
            let path = dir.path().join("later_copy.rdb");
            {
                let rt = with_a_later_copy_due(&path);
                let store = rt.db().store();
                let hook = write_beside_the_copy(&rt, |_| {});
                let before = store.paced_primary_telemetry();
                let prepared = store
                    .prepare_paced_primary(32 * 1024 * 1024)
                    .expect("prepare_paced_primary");
                drop(hook);
                let after = store.paced_primary_telemetry();
                let prepared = prepared.unwrap_or_else(|| panic!("no copy: {after:?}"));
                assert!(prepared.get("later").is_some(), "{after:?}");

                super::impl_pages::CHECKPOINT_SERIALIZED_ROWS.with(|c| c.set(0));
                store
                    .persist_checkpoint(
                        false,
                        Some(&prepared),
                        super::super::checkpoint_delta::ReaderDeferral::Never,
                        None,
                        &HashMap::new(),
                    )
                    .expect("checkpoint with the copy");
                let serialized = super::impl_pages::CHECKPOINT_SERIALIZED_ROWS.with(|c| c.get());
                assert!(serialized < 500, "copied again: {serialized} rows");
                let after = store.paced_primary_telemetry();
                assert_eq!(after.cut_accepted, before.cut_accepted + 1, "{after:?}");
            }
            assert_later_rows(&path, "not stopped");
        });
    }

    fn table_with_rows(rt: &RedDBRuntime, table: &str, rows: i64) {
        rt.execute_query(&format!(
            "CREATE TABLE {table} (id INTEGER PRIMARY KEY, grp INTEGER, val TEXT)"
        ))
        .expect("create table");
        insert_rows(rt, table, 0..rows);
    }

    fn assert_rows(rt: &RedDBRuntime, table: &str, rows: i64) {
        let answer = rt
            .execute_query(&format!("SELECT COUNT(*) AS c FROM {table}"))
            .expect("count");
        assert_eq!(
            answer.result.records[0].get("c").cloned(),
            Some(Value::Integer(rows)),
            "{table}"
        );
    }

    /// The tables this thread copied since the last call with the writers
    /// waiting.
    fn copied_in_hold() -> Vec<String> {
        super::super::take_republished_collections()
            .into_iter()
            .filter(|copied| !copied.starts_with("red."))
            .filter(|copied| !copied.ends_with(": copied in staged batches"))
            .collect()
    }

    fn insert_in_one_statement(rt: &RedDBRuntime, table: &str, ids: std::ops::Range<i64>) {
        let rows: Vec<String> = ids
            .map(|id| format!("({id}, {}, 'v-{id}')", id % 16))
            .collect();
        rt.execute_query(&format!(
            "INSERT INTO {table} (id, grp, val) VALUES {}",
            rows.join(",")
        ))
        .expect("one large insert");
    }

    /// While one table was copied, a statement changed more rows of another
    /// than its journal holds. The checkpoint copied that one with everybody
    /// waiting: a table of 7,900,000 rows for 30 seconds.
    #[test]
    fn a_checkpoint_goes_back_when_another_table_passed_its_journal() {
        run_with_server_stack(|| {
            const FIRST: i64 = 33_000;
            const LARGE: i64 = 17_000;
            let dir = tempfile::tempdir().expect("tempdir");
            let path = dir.path().join("second_look.rdb");
            {
                let rt = open_disk_runtime(&path);
                table_with_rows(&rt, "copied", FIRST);
                table_with_rows(&rt, "other", FIRST);
                rt.checkpoint().expect("first copies");
                insert_in_one_statement(&rt, "copied", FIRST..FIRST + LARGE);
                let store = rt.db().store();
                let budget = 32 * 1024 * 1024;
                let prepared = store.prepare_paced_primary(budget).expect("prepare");
                assert!(prepared.as_ref().is_some_and(|p| p.get("copied").is_some()));
                assert!(!store.preparation_is_behind(prepared.as_ref()));

                insert_in_one_statement(&rt, "other", FIRST..FIRST + LARGE);
                assert!(store.preparation_is_behind(prepared.as_ref()));
                let prepared = store
                    .prepare_paced_primary_again(budget, prepared)
                    .expect("prepare again");
                assert!(!store.preparation_is_behind(prepared.as_ref()));

                // Also the one that is copied already.
                insert_in_one_statement(&rt, "copied", FIRST + LARGE..FIRST + 2 * LARGE);
                assert!(store.preparation_is_behind(prepared.as_ref()));
                let prepared = store
                    .prepare_paced_primary_again(budget, prepared)
                    .expect("prepare again");
                assert!(!store.preparation_is_behind(prepared.as_ref()));

                copied_in_hold();
                store
                    .persist_checkpoint(
                        false,
                        prepared.as_ref(),
                        super::super::checkpoint_delta::ReaderDeferral::Never,
                        None,
                        &HashMap::new(),
                    )
                    .expect("checkpoint");
                assert_eq!(copied_in_hold(), Vec::<String>::new());
            }
            let rt = open_disk_runtime(&path);
            assert_rows(&rt, "copied", FIRST + 2 * LARGE);
            assert_rows(&rt, "other", FIRST + LARGE);
        });
    }

    /// Rows of an open transaction are not in the copy, and are again and
    /// again among those a copy has to look at.
    #[test]
    fn a_copy_beside_an_open_transaction_of_many_rows() {
        run_with_server_stack(|| {
            const FIRST: i64 = 33_000;
            const OPEN: i64 = 4_000;
            let dir = tempfile::tempdir().expect("tempdir");
            let path = dir.path().join("open_transaction.rdb");
            {
                let rt = open_disk_runtime(&path);
                table_with_rows(&rt, "items", FIRST);
                rt.checkpoint().expect("first copy");
                insert_in_one_statement(&rt, "items", FIRST..FIRST + 17_000);
                rt.execute_query("BEGIN").expect("begin");
                rt.execute_query(&format!("UPDATE items SET grp = 99 WHERE id < {OPEN}"))
                    .expect("update");
                let other = rt.clone();
                std::thread::Builder::new()
                    .stack_size(8 * 1024 * 1024)
                    .spawn(move || {
                        copied_in_hold();
                        other.checkpoint().expect("checkpoint");
                        assert_eq!(copied_in_hold(), Vec::<String>::new());
                    })
                    .expect("thread")
                    .join()
                    .expect("checkpoint beside the transaction");
                rt.execute_query("COMMIT").expect("commit");
            }
            for _ in 0..2 {
                let rt = open_disk_runtime(&path);
                assert_rows(&rt, "items", FIRST + 17_000);
                let changed = rt
                    .execute_query("SELECT COUNT(*) AS c FROM items WHERE grp = 99")
                    .expect("count");
                assert_eq!(
                    changed.result.records[0].get("c").cloned(),
                    Some(Value::Integer(OPEN))
                );
                rt.checkpoint().expect("checkpoint");
            }
        });
    }

    fn forget_log_records(store: &UnifiedStore) {
        *store.checkpoint_durable_rows.write() = Default::default();
    }

    /// The log records of many tables together passed their limit, and the
    /// statement that found this took the checkpoint itself. It copied all of
    /// them in one hold: 16 tables of 32,700 rows in 2.4 seconds.
    #[test]
    fn a_statement_does_not_copy_many_tables_with_the_writers_waiting() {
        run_with_server_stack(|| {
            const LARGE: i64 = 33_000;
            const SMALL: i64 = 1_000;
            const GROWN: i64 = 7_000;
            let dir = tempfile::tempdir().expect("tempdir");
            let path = dir.path().join("many.rdb");
            let small: Vec<String> = (0..8).map(|n| format!("small_{n}")).collect();
            let mut rows = LARGE;
            {
                let rt = RedDBRuntime::with_options(
                    RedDBOptions::persistent(path.clone())
                        .with_bounded_disk_residency(true)
                        .with_memory_budget(1024 * 1024 * 1024)
                        .with_auto_checkpoint(0),
                )
                .expect("open");
                // Otherwise they all wait for a long log.
                rt.db().store().save_by_deltas_only_for_test();
                table_with_rows(&rt, "large", LARGE);
                for table in &small {
                    table_with_rows(&rt, table, SMALL);
                }
                rt.checkpoint().expect("first copies");
                for from in (SMALL..GROWN).step_by(500) {
                    for table in &small {
                        insert_rows(&rt, table, from..from + 500);
                    }
                }
                let store = rt.db().store();
                let before = store.paced_primary_telemetry();
                copied_in_hold();
                let started = Instant::now();
                while store.paced_primary_telemetry().cut_accepted < before.cut_accepted + 3 {
                    store.reset_delta_sample_clock_for_test();
                    insert_rows(&rt, "large", rows..rows + 20);
                    rows += 20;
                    let copied = copied_in_hold();
                    assert!(copied.is_empty(), "with the writers waiting: {copied:?}");
                    assert!(
                        started.elapsed() < Duration::from_secs(60),
                        "no checkpoint: {:?}",
                        store.paced_primary_telemetry()
                    );
                    if rows > LARGE + 1_000 {
                        std::thread::sleep(Duration::from_millis(5));
                    }
                }
                rt.graceful_shutdown(true).expect("shutdown");
            }
            let rt = open_disk_runtime(&path);
            assert_rows(&rt, "large", rows);
            for table in &small {
                assert_rows(&rt, table, GROWN);
            }
            rt.checkpoint().expect("checkpoint reopened");
            drop(rt);
            assert_scrub_clean(&path, "many tables copied beside a writer");
        });
    }

    /// A copy writes its pages in batches, and each of them held the writers
    /// to its end.
    #[test]
    fn a_writer_does_not_wait_for_the_pages_of_a_copy() {
        run_with_server_stack(|| {
            const ROWS: i64 = 2_000;
            let dir = tempfile::tempdir().expect("tempdir");
            let path = dir.path().join("beside.rdb");
            {
                let rt = open_disk_runtime(&path);
                table_with_rows(&rt, "t", ROWS);
                let (written, answer) = std::sync::mpsc::channel();
                let writer = rt.clone();
                STAGED_CHANGE_HOOK.with(|slot| {
                    *slot.borrow_mut() = Some(Box::new(move || {
                        std::thread::Builder::new()
                            .stack_size(8 * 1024 * 1024)
                            .spawn(move || {
                                insert_rows(&writer, "t", ROWS..ROWS + 1);
                                written.send(()).expect("the test waits");
                            })
                            .expect("writer");
                        answer
                            .recv_timeout(Duration::from_secs(20))
                            .expect("an INSERT waits for the pages of the copy");
                    }))
                });
                PAGES_LEFT_FOR_THE_HOLD.with(|left| left.set(0));
                rt.checkpoint().expect("checkpoint");
                assert!(
                    STAGED_CHANGE_HOOK.with(|slot| slot.borrow().is_none()),
                    "nothing was copied ahead"
                );
                assert_eq!(
                    PAGES_LEFT_FOR_THE_HOLD.with(std::cell::Cell::get),
                    0,
                    "pages of the copy are written with the writers waiting"
                );
                rt.graceful_shutdown(false).expect("shutdown");
            }
            let rt = open_disk_runtime(&path);
            assert_rows(&rt, "t", ROWS + 1);
            rt.checkpoint().expect("checkpoint reopened");
            drop(rt);
            assert_scrub_clean(&path, "an INSERT beside the pages of a copy");
        });
    }

    /// Two tables that changed little, and have no log records of that any
    /// more: the checkpoint copied both with the writers waiting. The second
    /// one loses its records only while the first is copied.
    #[test]
    fn a_few_changed_rows_do_not_copy_a_table_with_the_writers_waiting() {
        run_with_server_stack(|| {
            const ROWS: i64 = 17_000;
            let dir = tempfile::tempdir().expect("tempdir");
            let path = dir.path().join("few.rdb");
            {
                let rt = open_disk_runtime(&path);
                table_with_rows(&rt, "early", ROWS);
                table_with_rows(&rt, "late", ROWS);
                table_with_rows(&rt, "short", 600);
                rt.checkpoint().expect("first copies");
                let store = rt.db().store();
                insert_rows(&rt, "early", ROWS..ROWS + 10);
                forget_log_records(&store);
                insert_rows(&rt, "late", ROWS..ROWS + 10);
                insert_rows(&rt, "short", 600..610);
                copied_in_hold();
                let staged = store.paced_primary_telemetry().staged_collections;
                let hook = {
                    let store = Arc::clone(&store);
                    set_catchup_pass_hook(move |_, _| forget_log_records(&store))
                };
                rt.checkpoint().expect("checkpoint");
                drop(hook);
                let copied = copied_in_hold();
                assert!(
                    copied.iter().all(|copied| copied.starts_with("short:")),
                    "with the writers waiting: {copied:?}"
                );
                assert_eq!(copied.len(), 1, "a short table is not copied ahead");
                assert_eq!(
                    store.paced_primary_telemetry().staged_collections,
                    staged + 2
                );
                rt.graceful_shutdown(false).expect("shutdown");
            }
            let rt = open_disk_runtime(&path);
            for (table, rows) in [("early", ROWS + 10), ("late", ROWS + 10), ("short", 610)] {
                assert_rows(&rt, table, rows);
            }
            rt.checkpoint().expect("checkpoint reopened");
            drop(rt);
            assert_scrub_clean(&path, "tables with few changed rows");
        });
    }

    /// While the second table is copied, more rows of the first change than
    /// the checkpoint takes into a finished copy. It copied the first again,
    /// with the writers waiting.
    #[test]
    fn a_copy_catches_up_again_after_the_tables_copied_behind_it() {
        run_with_server_stack(|| {
            const FIRST: i64 = 2_000;
            const MEANWHILE: i64 =
                crate::storage::unified::segment::CHECKPOINT_MUTATIONS_MAX as i64 + 1_000;
            let dir = tempfile::tempdir().expect("tempdir");
            let path = dir.path().join("again.rdb");
            {
                let rt = open_disk_runtime(&path);
                table_with_rows(&rt, "a", FIRST);
                table_with_rows(&rt, "b", FIRST);
                let hook = {
                    let rt = rt.clone();
                    let mut written = false;
                    set_catchup_pass_hook(move |collection, _| {
                        if collection != "b" || std::mem::replace(&mut written, true) {
                            return;
                        }
                        std::thread::scope(|scope| {
                            std::thread::Builder::new()
                                .stack_size(8 * 1024 * 1024)
                                .spawn_scoped(scope, || {
                                    insert_rows(&rt, "a", FIRST..FIRST + MEANWHILE)
                                })
                                .expect("writer")
                                .join()
                                .expect("writer");
                        });
                    })
                };
                rt.checkpoint().expect("checkpoint");
                drop(hook);
                let paced = rt.db().store().paced_primary_telemetry();
                assert_eq!(
                    (paced.staged_collections, paced.cut_accepted),
                    (2, 2),
                    "{paced:?}"
                );
                rt.graceful_shutdown(false).expect("shutdown");
            }
            let rt = open_disk_runtime(&path);
            assert_rows(&rt, "a", FIRST + MEANWHILE);
            assert_rows(&rt, "b", FIRST);
            rt.checkpoint().expect("checkpoint reopened");
            drop(rt);
            assert_scrub_clean(&path, "a copy that caught up again");
        });
    }

    /// The process ends inside a later copy: after its writers changed more
    /// rows than the journal holds, after those were caught up with, and right
    /// before and after the new catalog is published.
    fn kill_inside_a_later_copy(stop: &'static str, code: i32) {
        const CHILD: &str = "REDDB_TEST_LATER_COPY_CHILD";
        const STOP: &str = "REDDB_TEST_LATER_COPY_STOP";
        if let Some(path) = std::env::var_os(CHILD) {
            run_with_server_stack(move || {
                let rt = with_a_later_copy_due(std::path::Path::new(&path));
                let stop = std::env::var(STOP).expect("where to stop");
                let at_pass = stop.parse::<usize>().ok();
                let hook = write_beside_the_copy(&rt, move |pass| {
                    if at_pass == Some(pass) {
                        std::process::exit(193);
                    }
                });
                if at_pass.is_some() {
                    rt.checkpoint().expect("checkpoint");
                    panic!("the checkpoint did not stop at {stop}");
                }
                let store = rt.db().store();
                let prepared = store
                    .prepare_paced_primary(32 * 1024 * 1024)
                    .expect("prepare_paced_primary");
                drop(hook);
                assert!(prepared.as_ref().is_some_and(|p| p.get("later").is_some()));
                assert_eq!(count_later(&rt, ""), Some(Value::Integer(LATER_ROWS)));
                // Only now: each batch of the copy publishes a catalog as well,
                // the first of them before the rows above were written.
                std::env::set_var(&stop, "1");
                let _ = store.persist_checkpoint(
                    false,
                    prepared.as_ref(),
                    super::super::checkpoint_delta::ReaderDeferral::Never,
                    None,
                    &HashMap::new(),
                );
                panic!("the checkpoint did not stop at {stop}");
            });
            return;
        }
        let test = std::thread::current()
            .name()
            .expect("name of the test")
            .to_owned();
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("later_kill.rdb");
        let child = std::process::Command::new(std::env::current_exe().expect("test binary"))
            .args(["--exact", &test, "--nocapture"])
            .env(CHILD, &path)
            .env(STOP, stop)
            .output()
            .expect("child");
        assert_eq!(
            child.status.code(),
            Some(code),
            "{stop}: {}",
            String::from_utf8_lossy(&child.stderr)
        );
        run_with_server_stack(move || assert_later_rows(&path, stop));
    }

    #[test]
    fn a_kill_inside_a_later_copy_after_many_writes_loses_no_row() {
        kill_inside_a_later_copy("0", 193);
    }

    #[test]
    fn a_kill_inside_a_later_copy_that_caught_up_loses_no_row() {
        kill_inside_a_later_copy("1", 193);
    }

    #[test]
    fn a_kill_inside_a_later_copy_before_its_catalog_loses_no_row() {
        kill_inside_a_later_copy("REDDB_TEST_EXIT_BEFORE_CATALOG_ROOT_PUBLICATION", 197);
    }

    #[test]
    fn a_kill_inside_a_later_copy_after_its_catalog_loses_no_row() {
        kill_inside_a_later_copy("REDDB_TEST_EXIT_AFTER_CATALOG_ROOT_PUBLICATION", 198);
    }

    /// A transaction that used up the memory took the checkpoint itself at its
    /// COMMIT, and copied the whole table with every writer waiting: 34 and 57
    /// seconds with 3,900,000 and 6,800,000 rows.
    #[test]
    fn a_commit_that_uses_up_the_memory_leaves_the_copy_to_the_worker() {
        run_with_server_stack(|| {
            let mut rows = 1_000;
            let dir = tempfile::tempdir().expect("tempdir");
            let path = dir.path().join("memory.rdb");
            let options = RedDBOptions::persistent(path.clone())
                .with_bounded_disk_residency(true)
                .with_memory_budget(256 * 1024 * 1024)
                .with_auto_checkpoint(0);
            {
                let rt = RedDBRuntime::with_options(options.clone()).expect("open");
                table_with_rows(&rt, "t", rows);
                rt.checkpoint().expect("first copy");
                let store = rt.db().store();
                let limit = store.config().resident_memory_bytes_max.expect("a limit");
                let staged = store.paced_primary_telemetry().staged_collections;
                let text = "x".repeat(300);
                rt.execute_query("BEGIN").expect("begin");
                // As much as makes a checkpoint due.
                while store.segment_memory_bytes() < limit / 4 * 3 {
                    let values: Vec<String> = (rows..rows + 1_000)
                        .map(|id| format!("({id}, 1, '{text}')"))
                        .collect();
                    rt.execute_query(&format!(
                        "INSERT INTO t (id, grp, val) VALUES {}",
                        values.join(",")
                    ))
                    .expect("insert");
                    rows += 1_000;
                    assert!(rows < 500_000, "{} bytes", store.segment_memory_bytes());
                }
                copied_in_hold();
                rt.execute_query("COMMIT").expect("commit");
                assert_eq!(
                    copied_in_hold(),
                    Vec::<String>::new(),
                    "the COMMIT copied the table itself"
                );
                assert!(store.wait_for_expected_copies(Duration::from_secs(120)));
                assert!(store.paced_primary_telemetry().staged_collections > staged);
                assert!(
                    store.segment_memory_bytes() < limit / 4 * 3,
                    "the copy made no room"
                );
                assert_rows(&rt, "t", rows);
                rt.graceful_shutdown(false).expect("shutdown");
            }
            let rt = open_disk_runtime(&path);
            assert_rows(&rt, "t", rows);
            rt.checkpoint().expect("checkpoint reopened");
            drop(rt);
            assert_scrub_clean(&path, "a copy for a COMMIT without memory");
        });
    }

    #[test]
    fn m14_stage1_a_copy_keeps_up_with_a_statement_larger_than_the_journal() {
        run_with_server_stack(|| {
            let dir = tempfile::tempdir().expect("tempdir");
            let path = dir.path().join("m14_stage1_overflow.rdb");
            let initial_rows = 33_000i64;
            let burst_rows = 17_000i64;

            {
                let rt = open_disk_runtime(&path);
                rt.execute_query(
                    "CREATE TABLE overflow_tbl (id INTEGER PRIMARY KEY, grp INTEGER, val TEXT)",
                )
                .expect("create table");
                insert_rows(&rt, "overflow_tbl", 0..initial_rows);

                let rt_hook = rt.clone();
                let hook = set_catchup_pass_hook(move |collection, pass| {
                    if collection == "overflow_tbl" && pass == 0 {
                        insert_rows(
                            &rt_hook,
                            "overflow_tbl",
                            initial_rows..initial_rows + burst_rows,
                        );
                        // As if they were more than the journal holds.
                        let manager = rt_hook.db().store().get_collection(collection);
                        manager.expect("table").forget_checkpoint_mutations();
                    }
                });

                let store = rt.db().store();
                let prepared = store
                    .prepare_paced_primary(32 * 1024 * 1024)
                    .expect("prepare_paced_primary");
                drop(hook);
                let tel = store.paced_primary_telemetry();
                assert!(prepared.is_some(), "no copy: {tel:?}");
                assert!(tel.catchup_rows_applied >= burst_rows as u64, "{tel:?}");
                drop(prepared);

                // Authoritative checkpoint recovers cleanly and reclaims speculative retired pages.
                rt.checkpoint().expect("fallback authoritative checkpoint");
            }

            let reopened = open_disk_runtime(&path);
            let cnt = reopened
                .execute_query("SELECT COUNT(*) AS c FROM overflow_tbl")
                .expect("count after fallback checkpoint");
            assert_eq!(
                cnt.result.records[0].get("c"),
                Some(&Value::Integer(initial_rows + burst_rows))
            );
            reopened.checkpoint().expect("checkpoint reopened");
            drop(reopened);

            assert_scrub_clean(&path, "m14 stage1 overflow fallback reclamation");
        });
    }
}
