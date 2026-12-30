use super::super::checkpoint_cold_append::{classified_row, key_posting, posting, PostingPlan};
use super::super::secondary_index::{
    PublishedSecondaryIndex, SecondaryIndexIdentity, SecondaryIndexSpec, POSTING_RUNS_BYTES_MAX,
    SECONDARY_KEY_BYTES_MAX,
};
use super::*;
use crate::storage::engine::BTreeCursor;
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
/// Unpublished primary + spill bytes streamed inside one `publish_staged()`
/// ownership epoch when no concurrent foreground writers are active (such as
/// `db.close()` or quiescent bulk-load checkpoints). Individual
/// `bulk_insert_sorted` chunks stay bounded by `batch_byte_limit` (`<= 8 MiB`),
/// and `Pager` evicts dirty unpublished pages straight home without DWB frames.
const STAGED_WAVE_BYTES_QUIET: usize = 256 * 1024 * 1024;
const STAGED_WAVE_ROWS_QUIET: usize = 524_288;
/// Shorter staging wave ceiling used when concurrent writers are observed so
/// foreground OLTP latency stays bounded between waves.
const STAGED_WAVE_BYTES_CONTENDED: usize = 32 * 1024 * 1024;
const STAGED_WAVE_ROWS_CONTENDED: usize = 65_536;
const STAGED_WAVE_TIME_CONTENDED: std::time::Duration = std::time::Duration::from_millis(200);
/// Coalesced index posting wave ceilings per `publish_staged()` ownership epoch
/// (RAM per `fill_staged_tree` chunk stays bounded by `IndexBatch`).
const STAGED_INDEX_WAVE_POSTINGS_QUIET: usize = 2_097_152;
const STAGED_INDEX_WAVE_BYTES_QUIET: usize = 128 * 1024 * 1024;
const STAGED_INDEX_WAVE_POSTINGS_CONTENDED: usize = 262_144;
const STAGED_INDEX_WAVE_BYTES_CONTENDED: usize = 16 * 1024 * 1024;
/// Memory a buffered row or posting takes besides its own bytes.
const STAGED_ENTRY_OVERHEAD_BYTES: usize = 80;
/// Matches `CheckpointVersion::remember_deferred_row`.
const STAGED_DEFERRED_ROWS_MAX: usize = 1_024;
/// Maximum bounded off-lock catch-up passes executed after fused initial
/// staging before entering the final `vault_publication_lock` cut (`M-14` Stage 1B).
const MAX_OFF_LOCK_CATCHUP_PASSES: usize = 5;
/// Changed-ID tail size considered small enough to finish directly inside the
/// final publication cut without another off-lock pass.
const OFF_LOCK_CONVERGED_ROWS: usize = 2_048;
/// Maximum changed-ID tail allowed to hand off directly to the final cut when
/// off-lock catch-up hits its time, byte, or non-decreasing pass budget instead
/// of discarding the staged tree and forcing a full synchronous rebuild.
const OFF_LOCK_FINAL_CUT_HANDOFF_MAX: usize =
    crate::storage::unified::segment::CHECKPOINT_MUTATIONS_MAX / 2;
/// Cumulative wall-clock ceiling for off-lock multi-pass catch-up per
/// collection so sustained write overload hands off or aborts promptly.
/// Debug builds allow a wider ceiling so unoptimized test suites don't cut off
/// deterministic multi-pass catch-up prematurely under parallel CPU load.
const OFF_LOCK_CATCHUP_TIME_BUDGET: std::time::Duration = if cfg!(debug_assertions) {
    std::time::Duration::from_secs(30)
} else {
    std::time::Duration::from_secs(5)
};
/// Cumulative encoded-byte ceiling for off-lock catch-up passes per collection.
const OFF_LOCK_CATCHUP_BYTES_BUDGET: usize = 64 * 1024 * 1024;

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

struct StagedCandidate {
    collection: String,
    manager: Arc<SegmentManager>,
    tree: Arc<BTree>,
    base: Option<Source>,
    snapshot_revisions: Vec<(u64, u64)>,
    snapshot_backing_revision: u64,
    snapshot_removed: HashSet<EntityId>,
    secondary_specs: BTreeMap<String, SecondaryIndexSpec>,
    format_version: u32,
    _staging_first_pub_guard: Option<super::super::checkpoint_delta::StagingFirstPublicationGuard>,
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
    snapshot_revisions: Vec<(u64, u64)>,
    snapshot_backing_revision: u64,
    snapshot_removed: HashSet<EntityId>,
    snapshot_pending_vault: HashSet<EntityId>,
    snapshot_deferred_rows: Vec<EntityId>,
    snapshot_untracked_visibility_revision: u64,
    staged_entity_count: u64,
    _staging_first_pub_guard: Option<super::super::checkpoint_delta::StagingFirstPublicationGuard>,
}

pub(crate) struct PreparedPrimary {
    collections: HashMap<String, PreparedCollection>,
    sparse_deltas: HashMap<String, super::super::checkpoint_cold_append::PreparedSparseDelta>,
}

impl PreparedPrimary {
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

/// RAM chunk limits and coalesced publication-wave limits for staged index
/// postings.
#[derive(Clone, Copy)]
struct IndexBatch {
    /// Per-`fill_staged_tree` chunk limits (keeps RAM bounded).
    postings: usize,
    bytes: usize,
    /// Per-`publish_staged` ownership-epoch wave limits (amortizes catalog/DWB
    /// fsync barriers across many chunks).
    wave_postings: usize,
    wave_bytes: usize,
}

impl IndexBatch {
    fn with_contention(self, writers_active: bool) -> Self {
        if writers_active {
            Self {
                postings: self.postings,
                bytes: self.bytes,
                wave_postings: self.wave_postings.min(STAGED_INDEX_WAVE_POSTINGS_CONTENDED),
                wave_bytes: self.wave_bytes.min(STAGED_INDEX_WAVE_BYTES_CONTENDED),
            }
        } else {
            self
        }
    }
}

/// Lightweight write-activity snapshot used to distinguish quiescent bulk
/// closes from live concurrent OLTP traffic between staging waves.
#[derive(Clone, PartialEq, Eq)]
struct WriteActivityWatermark {
    next_entity_id: u64,
    collection_revisions: Vec<(u64, u64)>,
}

impl WriteActivityWatermark {
    fn capture(store: &UnifiedStore, manager: &SegmentManager) -> Self {
        Self {
            next_entity_id: store.resident.next_entity_id.load(Ordering::Relaxed),
            collection_revisions: manager.checkpoint_revisions(),
        }
    }
}

/// Off-lock posting run collector that spills to crash-safe retired B-trees
/// when index staging exceeds its memory slice.
#[derive(Default)]
struct StagedPostingRun {
    bytes: Vec<u8>,
    spans: Vec<(u32, u16)>,
    spilled: Vec<Arc<BTree>>,
}

impl StagedPostingRun {
    fn push(&mut self, posting: &[u8]) -> usize {
        self.spans
            .push((self.bytes.len() as u32, posting.len() as u16));
        self.bytes.extend_from_slice(posting);
        posting.len() + std::mem::size_of::<(u32, u16)>()
    }

    fn bytes(&self) -> usize {
        self.bytes.len() + self.spans.len() * std::mem::size_of::<(u32, u16)>()
    }

    fn is_empty(&self) -> bool {
        self.spans.is_empty() && self.spilled.is_empty()
    }

    fn sort_spans(&mut self) {
        let bytes = &self.bytes;
        self.spans.sort_unstable_by(|a, b| {
            let left = &bytes[a.0 as usize..a.0 as usize + usize::from(a.1)];
            let right = &bytes[b.0 as usize..b.0 as usize + usize::from(b.1)];
            left.cmp(right)
        });
    }

    fn clear_buffered(&mut self) {
        self.spans.clear();
        self.bytes.clear();
    }

    #[cfg(test)]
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

    /// Spill buffered postings into a temporary retired B-tree inside the
    /// caller's already-active `publish_staged()` ownership epoch (zero extra
    /// catalog/DWB sync barriers).
    fn spill_in_epoch(
        &mut self,
        store: &UnifiedStore,
        pager: &Arc<Pager>,
        chunk_postings: usize,
        chunk_bytes: usize,
    ) -> Result<usize, StoreError> {
        if self.spans.is_empty() {
            return Ok(0);
        }
        let temp = UnifiedStore::new_derived_btree(pager)?;
        let written_bytes =
            self.write_sorted_in_epoch(store, &temp, chunk_postings, chunk_bytes)?;
        self.spilled.push(temp);
        Ok(written_bytes)
    }

    fn write_sorted_in_epoch(
        &mut self,
        store: &UnifiedStore,
        tree: &Arc<BTree>,
        chunk_postings: usize,
        chunk_bytes: usize,
    ) -> Result<usize, StoreError> {
        self.sort_spans();
        let max_postings = chunk_postings.max(1);
        let max_bytes = chunk_bytes.max(1);
        let mut part = Vec::with_capacity(self.spans.len().min(max_postings));
        let mut part_bytes = 0usize;
        let mut written_bytes = 0usize;
        for &(start, length) in &self.spans {
            let entry_bytes = usize::from(length) + 8;
            if !part.is_empty()
                && (part.len() >= max_postings
                    || part_bytes.saturating_add(entry_bytes) > max_bytes)
            {
                store.fill_staged_tree(tree, &part)?;
                part.clear();
                part_bytes = 0;
            }
            let slice = &self.bytes[start as usize..start as usize + usize::from(length)];
            part.push((slice.to_vec(), Vec::new()));
            part_bytes = part_bytes.saturating_add(entry_bytes);
            written_bytes = written_bytes.saturating_add(entry_bytes);
        }
        if !part.is_empty() {
            store.fill_staged_tree(tree, &part)?;
        }
        self.clear_buffered();
        Ok(written_bytes)
    }

    /// Write the buffered postings into `tree` in key order. Each
    /// `publish_staged()` epoch carries up to one full wave (`wave_postings`,
    /// `wave_bytes`), fed to `fill_staged_tree` in RAM-bounded chunks
    /// (`postings`, `bytes`).
    #[cfg(test)]
    fn write_sorted(
        &mut self,
        store: &UnifiedStore,
        tree: &Arc<BTree>,
        batch: IndexBatch,
    ) -> Result<(), StoreError> {
        self.sort_spans();
        let bytes = &self.bytes;
        let posting = |&(start, length): &(u32, u16)| {
            &bytes[start as usize..start as usize + usize::from(length)]
        };
        let chunk_postings = batch.postings.max(1);
        let chunk_bytes = batch.bytes.max(1);
        let wave_postings = batch.wave_postings.max(chunk_postings);
        let wave_bytes = batch.wave_bytes.max(chunk_bytes);
        let mut rest = self.spans.as_slice();
        while !rest.is_empty() {
            let mut acc_bytes = 0usize;
            let fitting = rest
                .iter()
                .take(wave_postings)
                .take_while(|(_, length)| {
                    acc_bytes = acc_bytes.saturating_add(usize::from(*length) + 8);
                    acc_bytes <= wave_bytes
                })
                .count()
                .max(1);
            let (now, later) = rest.split_at(fitting);
            store.publish_staged(|| {
                let mut part = Vec::with_capacity(now.len().min(chunk_postings));
                let mut part_bytes = 0usize;
                for span in now {
                    let entry_bytes = usize::from(span.1) + 8;
                    if !part.is_empty()
                        && (part.len() >= chunk_postings
                            || part_bytes.saturating_add(entry_bytes) > chunk_bytes)
                    {
                        store.fill_staged_tree(tree, &part)?;
                        part.clear();
                        part_bytes = 0;
                    }
                    part.push((posting(span).to_vec(), Vec::new()));
                    part_bytes = part_bytes.saturating_add(entry_bytes);
                }
                if !part.is_empty() {
                    store.fill_staged_tree(tree, &part)?;
                }
                Ok(())
            })?;
            rest = later;
        }
        self.clear_buffered();
        Ok(())
    }

    #[cfg(test)]
    fn finish_into(
        self,
        store: &UnifiedStore,
        _pager: &Arc<Pager>,
        target: &Arc<BTree>,
        limit: IndexBatch,
    ) -> Result<(), StoreError> {
        if self.spilled.is_empty() {
            let mut run = self;
            return run.write_sorted(store, target, limit);
        }
        let mut merger = SpilledRunMerger::open(Arc::clone(target), self, false)?;
        let mut chunk = Vec::with_capacity(limit.postings.min(STAGED_INDEX_BATCH_POSTINGS));
        while !merger.is_exhausted() {
            store.publish_staged(|| {
                let mut wave_postings = 0usize;
                let mut wave_bytes = 0usize;
                let _ = merger.drain_into_wave(
                    store,
                    limit,
                    &mut chunk,
                    &mut wave_postings,
                    &mut wave_bytes,
                )?;
                Ok(())
            })?;
        }
        drop(merger);
        // Spilled temp trees were already added to `retired_btrees` when written.
        Ok(())
    }
}

/// Streaming k-way merger combining any spilled temp B-trees with the final
/// sorted in-memory tail run without paying an extra disk spill for the tail.
struct SpilledRunMerger {
    target: Arc<BTree>,
    cursors: Vec<BTreeCursor>,
    in_memory_bytes: Vec<u8>,
    in_memory_spans: Vec<(u32, u16)>,
    in_memory_index: usize,
    heads: std::collections::BinaryHeap<std::cmp::Reverse<(Vec<u8>, usize)>>,
}

impl SpilledRunMerger {
    fn open(
        target: Arc<BTree>,
        mut run: StagedPostingRun,
        presorted: bool,
    ) -> Result<Self, StoreError> {
        let failed = |error: BTreeError| StoreError::Io(std::io::Error::other(error.to_string()));
        if !presorted && !run.spans.is_empty() {
            run.sort_spans();
        }
        let mut cursors = Vec::with_capacity(run.spilled.len());
        let mut heads = std::collections::BinaryHeap::with_capacity(run.spilled.len() + 1);
        for (idx, spilled) in run.spilled.iter().enumerate() {
            let mut cursor = spilled.cursor_first_frozen().map_err(failed)?;
            if let Some((posting, _)) = cursor.next().map_err(failed)? {
                heads.push(std::cmp::Reverse((posting, idx)));
            }
            cursors.push(cursor);
        }
        let mut in_memory_index = 0usize;
        if !run.spans.is_empty() {
            let (start, length) = run.spans[0];
            let first = run.bytes[start as usize..start as usize + usize::from(length)].to_vec();
            in_memory_index = 1;
            heads.push(std::cmp::Reverse((first, cursors.len())));
        }
        Ok(Self {
            target,
            cursors,
            in_memory_bytes: run.bytes,
            in_memory_spans: run.spans,
            in_memory_index,
            heads,
        })
    }

    #[cfg(test)]
    fn is_exhausted(&self) -> bool {
        self.heads.is_empty()
    }

    /// Merge into `self.target` inside an active `publish_staged()` ownership
    /// epoch until either this index finishes (`Ok(true)`) or the wave ceiling
    /// is reached (`Ok(false)`).
    fn drain_into_wave(
        &mut self,
        store: &UnifiedStore,
        limit: IndexBatch,
        chunk: &mut Vec<(Vec<u8>, Vec<u8>)>,
        wave_postings: &mut usize,
        wave_bytes: &mut usize,
    ) -> Result<bool, StoreError> {
        let failed = |error: BTreeError| StoreError::Io(std::io::Error::other(error.to_string()));
        let chunk_postings = limit.postings.max(1);
        let chunk_bytes_cap = limit.bytes.max(1);
        let wave_postings_cap = limit.wave_postings.max(chunk_postings);
        let wave_bytes_cap = limit.wave_bytes.max(chunk_bytes_cap);
        let mut chunk_bytes = 0usize;
        chunk.clear();
        while let Some(std::cmp::Reverse((posting, _))) = self.heads.peek() {
            let entry_bytes = posting.len() + 8;
            if *wave_postings > 0
                && (*wave_postings >= wave_postings_cap
                    || wave_bytes.saturating_add(entry_bytes) > wave_bytes_cap)
            {
                if !chunk.is_empty() {
                    store.fill_staged_tree(&self.target, chunk)?;
                    chunk.clear();
                }
                return Ok(false);
            }
            let std::cmp::Reverse((posting, run_idx)) = self
                .heads
                .pop()
                .expect("invariant: peeked merge-heap head must pop");
            if !chunk.is_empty()
                && (chunk.len() >= chunk_postings
                    || chunk_bytes.saturating_add(entry_bytes) > chunk_bytes_cap)
            {
                store.fill_staged_tree(&self.target, chunk)?;
                chunk.clear();
                chunk_bytes = 0;
            }
            chunk_bytes = chunk_bytes.saturating_add(entry_bytes);
            *wave_bytes = wave_bytes.saturating_add(entry_bytes);
            *wave_postings = wave_postings.saturating_add(1);
            chunk.push((posting, Vec::new()));

            if run_idx < self.cursors.len() {
                if let Some((next_posting, _)) = self.cursors[run_idx].next().map_err(failed)? {
                    self.heads.push(std::cmp::Reverse((next_posting, run_idx)));
                }
            } else if self.in_memory_index < self.in_memory_spans.len() {
                let (start, length) = self.in_memory_spans[self.in_memory_index];
                self.in_memory_index += 1;
                let next_posting = self.in_memory_bytes
                    [start as usize..start as usize + usize::from(length)]
                    .to_vec();
                self.heads.push(std::cmp::Reverse((next_posting, run_idx)));
            }
        }
        if !chunk.is_empty() {
            store.fill_staged_tree(&self.target, chunk)?;
            chunk.clear();
        }
        Ok(true)
    }
}

/// Single-pass off-lock index posting collector fed directly from Phase 2a's
/// in-memory normalized entities (`M-14` Stage 1B), eliminating the redundant
/// Phase 2b B-tree scan and record decode while coalescing spills and index
/// builds into large multi-tree ownership waves.
struct StagedIndexCollector {
    indexed: bool,
    key_run: StagedPostingRun,
    sec_builds: Vec<(String, SecondaryIndexSpec, StagedPostingRun)>,
    total_budget_bytes: usize,
    total_buffered_bytes: usize,
    key_buf: [u8; SECONDARY_KEY_BYTES_MAX],
}

impl StagedIndexCollector {
    fn new(
        secondary_specs: &BTreeMap<String, SecondaryIndexSpec>,
        index_run_budget: usize,
    ) -> Self {
        let sec_builds = secondary_specs
            .iter()
            .map(|(name, spec)| (name.clone(), spec.clone(), StagedPostingRun::default()))
            .collect();
        Self {
            indexed: true,
            key_run: StagedPostingRun::default(),
            sec_builds,
            total_budget_bytes: index_run_budget.max(256 * 1024),
            total_buffered_bytes: 0,
            key_buf: [0u8; SECONDARY_KEY_BYTES_MAX],
        }
    }

    fn needs_spill(&self) -> bool {
        self.total_buffered_bytes >= self.total_budget_bytes
    }

    /// Pure in-memory posting projection (zero locks, zero I/O) safe to run
    /// inside `SegmentManager::get_with`.
    fn record_entity(&mut self, entity: &UnifiedEntity) -> Result<(), StoreError> {
        if self.indexed {
            if matches!(&entity.data, EntityData::Row(row) if row.named.is_none()
                && row.schema.is_none() && !row.columns.is_empty())
            {
                self.indexed = false;
                self.total_buffered_bytes = self
                    .total_buffered_bytes
                    .saturating_sub(self.key_run.bytes());
                self.key_run = StagedPostingRun::default();
            } else if let Some(key) = SegmentKeyLookup::key(entity) {
                let fingerprint = reddb_file::native_key_index::fingerprint(key);
                let candidate =
                    reddb_file::native_key_index::encode_candidate(&fingerprint, entity.id.raw());
                let added = self.key_run.push(&candidate);
                self.total_buffered_bytes = self.total_buffered_bytes.saturating_add(added);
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
            let added = run.push(&posting[..length + 8]);
            self.total_buffered_bytes = self.total_buffered_bytes.saturating_add(added);
        }
        Ok(())
    }

    /// Spill oversized buffered runs into temporary retired B-trees inside the
    /// caller's already-active `publish_staged()` ownership epoch so spills
    /// never pay separate catalog/DWB sync barriers.
    fn maybe_spill_in_epoch(
        &mut self,
        store: &UnifiedStore,
        pager: &Arc<Pager>,
        batch: IndexBatch,
    ) -> Result<usize, StoreError> {
        if !self.needs_spill() {
            return Ok(0);
        }
        let num_runs = 1 + self.sec_builds.len();
        let spill_floor = (self.total_budget_bytes / (num_runs * 2)).clamp(64 * 1024, 512 * 1024);
        let mut spilled_bytes = 0usize;

        // First spill every run above `spill_floor` so tiny/nullable indexes do
        // not spawn redundant temp B-trees.
        if self.indexed && self.key_run.bytes() >= spill_floor {
            let before = self.key_run.bytes();
            spilled_bytes = spilled_bytes.saturating_add(self.key_run.spill_in_epoch(
                store,
                pager,
                batch.postings,
                batch.bytes,
            )?);
            self.total_buffered_bytes = self.total_buffered_bytes.saturating_sub(before);
        }
        for (_, _, run) in &mut self.sec_builds {
            if run.bytes() >= spill_floor {
                let before = run.bytes();
                spilled_bytes = spilled_bytes.saturating_add(run.spill_in_epoch(
                    store,
                    pager,
                    batch.postings,
                    batch.bytes,
                )?);
                self.total_buffered_bytes = self.total_buffered_bytes.saturating_sub(before);
            }
        }

        // If many small runs still keep buffered memory above half the budget,
        // flush remaining non-empty runs so memory stays strictly bounded.
        let target_remaining = self.total_budget_bytes / 2;
        if self.total_buffered_bytes > target_remaining {
            if self.indexed && !self.key_run.spans.is_empty() {
                let before = self.key_run.bytes();
                spilled_bytes = spilled_bytes.saturating_add(self.key_run.spill_in_epoch(
                    store,
                    pager,
                    batch.postings,
                    batch.bytes,
                )?);
                self.total_buffered_bytes = self.total_buffered_bytes.saturating_sub(before);
            }
            for (_, _, run) in &mut self.sec_builds {
                if self.total_buffered_bytes <= target_remaining {
                    break;
                }
                if !run.spans.is_empty() {
                    let before = run.bytes();
                    spilled_bytes = spilled_bytes.saturating_add(run.spill_in_epoch(
                        store,
                        pager,
                        batch.postings,
                        batch.bytes,
                    )?);
                    self.total_buffered_bytes = self.total_buffered_bytes.saturating_sub(before);
                }
            }
        }
        Ok(spilled_bytes)
    }

    fn finish(
        self,
        store: &UnifiedStore,
        pager: &Arc<Pager>,
        batch: IndexBatch,
        manager: &SegmentManager,
        watermark: &mut WriteActivityWatermark,
    ) -> Result<PreparedKeyIndex, StoreError> {
        let key_tree = UnifiedStore::new_derived_btree(pager)?;
        let mut sec_trees: Vec<(String, SecondaryIndexSpec, Arc<BTree>, StagedPostingRun)> =
            Vec::with_capacity(self.sec_builds.len());
        for (name, spec, run) in self.sec_builds {
            sec_trees.push((name, spec, UnifiedStore::new_derived_btree(pager)?, run));
        }

        // Partition runs and pre-sort all buffered spans off-lock without
        // duplicating posting bytes into an extra `Vec<(Vec<u8>, Vec<u8>)>`.
        let mut non_spilled: Vec<(Arc<BTree>, StagedPostingRun)> = Vec::new();
        let mut spilled_runs: Vec<(Arc<BTree>, StagedPostingRun)> = Vec::new();

        if self.indexed && !self.key_run.is_empty() {
            let mut key_run = self.key_run;
            key_run.sort_spans();
            if key_run.spilled.is_empty() {
                non_spilled.push((Arc::clone(&key_tree), key_run));
            } else {
                spilled_runs.push((Arc::clone(&key_tree), key_run));
            }
        }
        for (_, _, tree, run) in &mut sec_trees {
            let mut run = std::mem::take(run);
            if run.is_empty() {
                continue;
            }
            run.sort_spans();
            if run.spilled.is_empty() {
                non_spilled.push((Arc::clone(tree), run));
            } else {
                spilled_runs.push((Arc::clone(tree), run));
            }
        }

        // Stream all non-spilled runs across key + secondary trees in large
        // coalesced waves while keeping per-`fill_staged_tree` chunk RAM bounded.
        if !non_spilled.is_empty() {
            let chunk_postings = batch.postings.max(1);
            let chunk_bytes_cap = batch.bytes.max(1);
            let mut run_idx = 0usize;
            let mut span_idx = 0usize;
            let mut part = Vec::with_capacity(chunk_postings.min(STAGED_INDEX_BATCH_POSTINGS));

            while run_idx < non_spilled.len() {
                let current_mark = WriteActivityWatermark::capture(store, manager);
                let effective = batch.with_contention(current_mark != *watermark);
                let wave_postings_cap = effective.wave_postings.max(chunk_postings);
                let wave_bytes_cap = effective.wave_bytes.max(chunk_bytes_cap);
                store.publish_staged(|| {
                    let mut wave_postings = 0usize;
                    let mut wave_bytes = 0usize;
                    while run_idx < non_spilled.len() {
                        let (tree, run) = &mut non_spilled[run_idx];
                        let mut part_bytes = 0usize;
                        part.clear();
                        let mut wave_full = false;
                        while span_idx < run.spans.len() {
                            let (start, length) = run.spans[span_idx];
                            let entry_bytes = usize::from(length) + 8;
                            if wave_postings > 0
                                && (wave_postings >= wave_postings_cap
                                    || wave_bytes.saturating_add(entry_bytes) > wave_bytes_cap)
                            {
                                wave_full = true;
                                break;
                            }
                            if !part.is_empty()
                                && (part.len() >= chunk_postings
                                    || part_bytes.saturating_add(entry_bytes) > chunk_bytes_cap)
                            {
                                store.fill_staged_tree(tree, &part)?;
                                part.clear();
                                part_bytes = 0;
                            }
                            let slice =
                                &run.bytes[start as usize..start as usize + usize::from(length)];
                            part.push((slice.to_vec(), Vec::new()));
                            part_bytes = part_bytes.saturating_add(entry_bytes);
                            wave_bytes = wave_bytes.saturating_add(entry_bytes);
                            wave_postings = wave_postings.saturating_add(1);
                            span_idx += 1;
                        }
                        if !part.is_empty() {
                            store.fill_staged_tree(tree, &part)?;
                            part.clear();
                        }
                        if span_idx >= run.spans.len() {
                            // Release finished run's posting buffer immediately.
                            run.clear_buffered();
                            run_idx += 1;
                            span_idx = 0;
                        }
                        if wave_full {
                            break;
                        }
                    }
                    Ok(())
                })?;
                *watermark = WriteActivityWatermark::capture(store, manager);
            }
        }

        // Coalesce k-way merges across spilled runs into large waves while
        // holding at most one index's spilled cursors open at a time.
        if !spilled_runs.is_empty() {
            let mut remaining = spilled_runs.into_iter();
            let mut active_merger: Option<SpilledRunMerger> = None;
            let mut chunk = Vec::with_capacity(batch.postings.min(STAGED_INDEX_BATCH_POSTINGS));

            loop {
                if active_merger.is_none() {
                    let Some((tree, run)) = remaining.next() else {
                        break;
                    };
                    active_merger = Some(SpilledRunMerger::open(tree, run, true)?);
                }
                let current_mark = WriteActivityWatermark::capture(store, manager);
                let effective = batch.with_contention(current_mark != *watermark);
                store.publish_staged(|| {
                    let mut wave_postings = 0usize;
                    let mut wave_bytes = 0usize;
                    loop {
                        let Some(merger) = active_merger.as_mut() else {
                            let Some((tree, run)) = remaining.next() else {
                                break;
                            };
                            active_merger = Some(SpilledRunMerger::open(tree, run, true)?);
                            continue;
                        };
                        let finished = merger.drain_into_wave(
                            store,
                            effective,
                            &mut chunk,
                            &mut wave_postings,
                            &mut wave_bytes,
                        )?;
                        if finished {
                            active_merger = None;
                        } else {
                            break;
                        }
                    }
                    Ok(())
                })?;
                *watermark = WriteActivityWatermark::capture(store, manager);
            }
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
    /// or more than `CHECKPOINT_MUTATIONS_MAX` rows changed during staging.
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

        let Some(mutated_ids) = (match &self._staging_first_pub_guard {
            Some(guard) => guard
                .collect_mutations(&self.snapshot_revisions, manager)
                .map(|(ids, _)| ids),
            None => manager.checkpoint_mutations_since(&self.snapshot_revisions),
        }) else {
            record_cut_hold();
            let mut t = store.paced_primary_telemetry.lock();
            t.cut_aborted_journal_lost += 1;
            t.last_fallback_reason = Some("mutation journal lost coverage before final cut");
            return Ok(None);
        };
        let current_removed_vec = manager.backing_removed_rows();
        let mut delta_ids: BTreeSet<EntityId> = mutated_ids.into_iter().collect();
        for &id in &current_removed_vec {
            if !self.snapshot_removed.contains(&id) {
                delta_ids.insert(id);
            }
        }
        delta_ids.extend(self.snapshot_deferred_rows.iter().copied());
        delta_ids.extend(
            self.snapshot_pending_vault
                .symmetric_difference(pending_vault_versions)
                .copied(),
        );
        {
            let mut t = store.paced_primary_telemetry.lock();
            t.max_changed_ids = t.max_changed_ids.max(delta_ids.len() as u64);
        }
        if delta_ids.len() > crate::storage::unified::segment::CHECKPOINT_MUTATIONS_MAX {
            record_cut_hold();
            let mut t = store.paced_primary_telemetry.lock();
            t.cut_aborted_delta_limit += 1;
            t.last_fallback_reason = Some("delta exceeded CHECKPOINT_MUTATIONS_MAX at final cut");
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

    /// Bounded live-migration multi-pass catch-up executed completely outside
    /// the final publication fence (`M-14` Stage 1).
    ///
    /// Keeps the last proven durable cut untouched on disk: every write targets
    /// only unpublished `retired_btrees` inside brief page-ownership epochs.
    /// Returns `Ok(true)` once the remaining tail converges (or fits the final
    /// cut budget), or `Ok(false)` to cleanly abandon speculative staging and
    /// fall back to the authoritative checkpoint path.
    fn catch_up_off_lock_bounded(
        &mut self,
        store: &UnifiedStore,
        manager: &Arc<SegmentManager>,
        primary_batch_rows: usize,
        batch_byte_limit: usize,
        read_limit: usize,
    ) -> Result<bool, StoreError> {
        let mut work_elapsed = std::time::Duration::ZERO;
        let mut cumulative_bytes = 0usize;
        let mut prev_delta_len = usize::MAX;
        let dense_rows = store.dense_checkpoint_rows(&self.collection);
        let decode_limit = 1024 * 1024;

        for pass in 0..MAX_OFF_LOCK_CATCHUP_PASSES {
            #[cfg(test)]
            fire_catchup_pass_hook(&self.collection, pass);
            let pass_started = std::time::Instant::now();

            // Brief metadata-only capture under `vault_publication_lock`.
            let snapshot_state = {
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
                    || self.version != store.format_version()
                    || !self.manager.ptr_eq(&Arc::downgrade(manager))
                    || self.snapshot_backing_revision != manager.backing_revision()
                {
                    let mut t = store.paced_primary_telemetry.lock();
                    t.cut_aborted_identity_or_state += 1;
                    t.last_fallback_reason =
                        Some("identity or state changed during off-lock catch-up");
                    return Ok(false);
                }
                let Some((mutated_ids, used_drain)) = (match &self._staging_first_pub_guard {
                    Some(guard) => guard.collect_mutations(&self.snapshot_revisions, manager),
                    None => manager
                        .checkpoint_mutations_since(&self.snapshot_revisions)
                        .map(|ids| (ids, false)),
                }) else {
                    let mut t = store.paced_primary_telemetry.lock();
                    t.cut_aborted_journal_lost += 1;
                    t.last_fallback_reason =
                        Some("mutation journal lost coverage during off-lock catch-up");
                    return Ok(false);
                };
                let next_removed_vec = manager.backing_removed_rows();
                let mut delta_ids: BTreeSet<EntityId> = mutated_ids.into_iter().collect();
                for &id in &next_removed_vec {
                    if !self.snapshot_removed.contains(&id) {
                        delta_ids.insert(id);
                    }
                }
                delta_ids.extend(self.snapshot_deferred_rows.iter().copied());
                delta_ids.extend(
                    self.snapshot_pending_vault
                        .symmetric_difference(&pending)
                        .copied(),
                );
                let delta_len = delta_ids.len();
                {
                    let mut t = store.paced_primary_telemetry.lock();
                    t.max_changed_ids = t.max_changed_ids.max(delta_len as u64);
                }
                if delta_len <= OFF_LOCK_CONVERGED_ROWS {
                    return Ok(true);
                }
                let max_pass_ids = if used_drain {
                    super::super::checkpoint_delta::FIRST_PUB_MAX_DRAINED_IDS
                } else {
                    crate::storage::unified::segment::CHECKPOINT_MUTATIONS_MAX
                };
                if delta_len > max_pass_ids {
                    let mut t = store.paced_primary_telemetry.lock();
                    t.cut_aborted_delta_limit += 1;
                    t.last_fallback_reason =
                        Some("off-lock catch-up exceeded mutation tracking ceiling");
                    return Ok(false);
                }
                if work_elapsed >= OFF_LOCK_CATCHUP_TIME_BUDGET
                    || cumulative_bytes >= OFF_LOCK_CATCHUP_BYTES_BUDGET
                    || (pass >= 2 && delta_len >= prev_delta_len)
                {
                    if delta_len <= OFF_LOCK_FINAL_CUT_HANDOFF_MAX {
                        // Tail already fits cleanly within half of
                        // `CHECKPOINT_MUTATIONS_MAX`: hand off directly to
                        // `catch_up_in_checkpoint` instead of discarding the
                        // staged tree and triggering a full synchronous rebuild.
                        return Ok(true);
                    }
                    let mut t = store.paced_primary_telemetry.lock();
                    t.cut_aborted_pass_budget += 1;
                    t.last_fallback_reason =
                        Some("off-lock catch-up exceeded time/byte/convergence budget");
                    return Ok(false);
                }
                let next_revisions = manager.checkpoint_revisions();
                // Atomically commit the drain accumulator to `next_revisions`
                // while holding `vault_publication_lock` so new writes arriving
                // during this off-lock pass accumulate cleanly for the next pass.
                if let Some(guard) = &self._staging_first_pub_guard {
                    guard.reset_to_revisions(&next_revisions);
                }
                let specs = store
                    .secondary_index_specs
                    .read()
                    .get(&self.collection)
                    .cloned();
                (
                    delta_ids,
                    next_revisions,
                    next_removed_vec,
                    excluded,
                    pending,
                    untracked_visibility_revision,
                    specs,
                )
            };

            let (
                delta_ids,
                next_revisions,
                next_removed_vec,
                next_excluded,
                next_pending_vault,
                next_untracked_vis,
                specs,
            ) = snapshot_state;
            let delta_len = delta_ids.len();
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
            let mut upserts: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
            let mut deletes: Vec<EntityId> = Vec::new();
            let mut next_deferred_rows: Vec<EntityId> = Vec::new();
            let mut entity_count_delta: i128 = 0;
            let mut pass_encoded_bytes = 0usize;
            let mut postings = PostingPlan::new(store.posting_limits());
            let mut probe = self.tree.sorted_probe();
            let format_version = self.version;

            for id in delta_ids {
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
                            next_pending_vault.contains(&e.id) || next_excluded.contains(&e.xmin)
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
                        if next_deferred_rows.len() == STAGED_DEFERRED_ROWS_MAX {
                            let mut t = store.paced_primary_telemetry.lock();
                            t.cut_aborted_delta_limit += 1;
                            t.last_fallback_reason =
                                Some("deferred row budget exceeded during off-lock catch-up");
                            return Ok(false);
                        }
                        next_deferred_rows.push(entity.id);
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
                        pass_encoded_bytes = pass_encoded_bytes.saturating_add(new.len() + 8);
                        upserts.push((key_bytes.to_vec(), new.clone()));
                        entity_count_delta += 1;
                    }
                    (Some(_), Some(new)) => {
                        pass_encoded_bytes = pass_encoded_bytes.saturating_add(new.len() + 8);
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

            cumulative_bytes = cumulative_bytes.saturating_add(pass_encoded_bytes);
            if cumulative_bytes > OFF_LOCK_CATCHUP_BYTES_BUDGET {
                let mut t = store.paced_primary_telemetry.lock();
                t.cut_aborted_pass_budget += 1;
                t.last_fallback_reason =
                    Some("off-lock catch-up byte budget exceeded before batch write");
                return Ok(false);
            }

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

            let updated_count = (self.staged_entity_count as i128)
                .checked_add(entity_count_delta)
                .and_then(|v| u64::try_from(v).ok())
                .ok_or_else(|| {
                    StoreError::Serialization(
                        "staged collection entity count underflow during off-lock catch-up".into(),
                    )
                })?;

            self.snapshot_revisions = next_revisions;
            self.snapshot_removed = next_removed_set;
            self.snapshot_pending_vault = next_pending_vault;
            self.snapshot_deferred_rows = next_deferred_rows;
            self.snapshot_untracked_visibility_revision = next_untracked_vis;
            self.staged_entity_count = updated_count;
            prev_delta_len = delta_len;
            work_elapsed = work_elapsed.saturating_add(pass_started.elapsed());

            {
                let mut t = store.paced_primary_telemetry.lock();
                t.catchup_passes += 1;
                t.catchup_rows_applied = t.catchup_rows_applied.saturating_add(delta_len as u64);
            }
        }

        // After exhausting MAX_OFF_LOCK_CATCHUP_PASSES, verify the remaining
        // tail still fits within CHECKPOINT_MUTATIONS_MAX before handing off.
        let _publication = store.vault_publication_lock.lock();
        let Some(mutated_ids) = (match &self._staging_first_pub_guard {
            Some(guard) => guard
                .collect_mutations(&self.snapshot_revisions, manager)
                .map(|(ids, _)| ids),
            None => manager.checkpoint_mutations_since(&self.snapshot_revisions),
        }) else {
            let mut t = store.paced_primary_telemetry.lock();
            t.cut_aborted_journal_lost += 1;
            t.last_fallback_reason =
                Some("mutation journal lost coverage after off-lock catch-up passes");
            return Ok(false);
        };
        let remaining = mutated_ids.len();
        {
            let mut t = store.paced_primary_telemetry.lock();
            t.max_changed_ids = t.max_changed_ids.max(remaining as u64);
        }
        if remaining > crate::storage::unified::segment::CHECKPOINT_MUTATIONS_MAX {
            let mut t = store.paced_primary_telemetry.lock();
            t.cut_aborted_pass_budget += 1;
            t.last_fallback_reason =
                Some("writers outran MAX_OFF_LOCK_CATCHUP_PASSES before final cut");
            return Ok(false);
        }
        Ok(true)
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
    pub(crate) fn prepare_paced_primary(
        &self,
        budget: usize,
    ) -> Result<Option<PreparedPrimary>, StoreError> {
        if self.is_read_only()
            || self.config.resident_memory_bytes_max.is_none()
            || self.commit.is_none()
            || budget < 1024 * 1024
        {
            return Ok(None);
        }
        let Some(pager) = self.pager.as_ref() else {
            return Ok(None);
        };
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
        let wave_bytes_quiet = budget
            .saturating_mul(16)
            .clamp(16 * 1024 * 1024, STAGED_WAVE_BYTES_QUIET);
        let index_wave_bytes_quiet = budget
            .saturating_mul(8)
            .clamp(16 * 1024 * 1024, STAGED_INDEX_WAVE_BYTES_QUIET);
        let index_batch = IndexBatch {
            postings: index_batch_postings,
            bytes: index_batch_byte_limit,
            wave_postings: STAGED_INDEX_WAVE_POSTINGS_QUIET,
            wave_bytes: index_wave_bytes_quiet,
        };
        let index_run_budget = (budget / 2).clamp(512 * 1024, POSTING_RUNS_BYTES_MAX);
        let read_limit = self
            .config
            .resident_memory_bytes_max
            .and_then(|limit| usize::try_from(limit).ok())
            .unwrap_or(usize::MAX);

        // Phase 1 (T0): brief metadata-only snapshot under `vault_publication_lock`.
        // Zero row iteration and zero serialization while holding the fence.
        let (
            candidates,
            sparse_delta_candidates,
            t0_excluded,
            t0_pending_vault,
            t0_untracked_visibility_revision,
        ) = {
            let _publication = self.vault_publication_lock.lock();
            let capabilities = pager
                .header()
                .map_err(|e| StoreError::Io(std::io::Error::other(e.to_string())))?
                .required_capabilities;
            let required = reddb_file::file_format::FILE_CAPABILITY_TREE_PROOFS
                | reddb_file::file_format::FILE_CAPABILITY_DWB_PUBLICATION;
            if capabilities & required != required {
                return Ok(None);
            }
            let (_, excluded, untracked_visibility_revision) =
                self.snapshot_manager.get().map_or_else(
                    || (0, HashSet::new(), 0),
                    |s| s.checkpoint_projection_state(),
                );
            let pending = self.pending_vault_versions.read().clone();
            let hidden_graph_ids = self
                .resident
                .snapshot_excluded_graph_ids(&pending, &excluded);
            let references_hidden = self.resident.collections_referencing_excluded(
                &hidden_graph_ids,
                &pending,
                &excluded,
            );
            let versions = self.checkpoint_versions.read();
            let all_specs = self.secondary_index_specs.read();
            let mut names = self.list_collections();
            names.sort_unstable();
            let mut chosen = Vec::new();
            let mut sparse_candidates = Vec::new();
            for name in names {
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
                    Some(ids) if ids.len() <= CHECKPOINT_BATCH_ROWS => continue,
                    Some(ids) => match self.delta_not_ready(
                        &name,
                        &manager,
                        &ids,
                        &excluded,
                        &pending,
                        versions
                            .get(&name)
                            .is_some_and(CheckpointVersion::has_deferred_rows),
                    ) {
                        None => {
                            if manager.has_backing() {
                                sparse_candidates.push((name, manager));
                            }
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
                let snapshot_revisions = manager.checkpoint_revisions();
                let snapshot_backing_revision = manager.backing_revision();
                let snapshot_removed: HashSet<EntityId> =
                    manager.backing_removed_rows().into_iter().collect();
                let base = manager.backing_source();
                let mut secondary_specs = all_specs.get(&name).cloned().unwrap_or_default();
                // `RedDBRuntime::checkpoint_local_with` registers the internal
                // COUNT visibility projection inside `vault_publication_lock`
                // AFTER `prepare_paced_primary` returns. Pre-stage it here in
                // the same single off-lock scan so first-publication
                // checkpoints reuse ALL index trees instead of rebuilding
                // everything synchronously under `vault_publication_lock`.
                if !secondary_specs.contains_key(super::super::count_index::NAME) {
                    let schema = manager.column_schema();
                    let count_identity =
                        super::super::count_index::identity(schema.as_deref().map(Vec::as_slice));
                    secondary_specs.insert(
                        super::super::count_index::NAME.to_owned(),
                        SecondaryIndexSpec {
                            identity: count_identity,
                            predecessors: Vec::new(),
                            projector: Arc::new(super::super::count_index::VisibilityProjection {
                                schema,
                            }),
                            deferred: false,
                            optional: false,
                        },
                    );
                }
                let staging_first_pub_guard =
                    (manager.backing_root_page().unwrap_or(0) == 0).then(|| {
                        self.claim_staging_first_publication(
                            &name,
                            &manager,
                            snapshot_revisions.clone(),
                        )
                    });
                chosen.push(StagedCandidate {
                    collection: name,
                    manager,
                    tree: Self::new_derived_btree(pager)?,
                    base,
                    snapshot_revisions,
                    snapshot_backing_revision,
                    snapshot_removed,
                    secondary_specs,
                    format_version: self.format_version(),
                    _staging_first_pub_guard: staging_first_pub_guard,
                });
            }
            (
                chosen,
                sparse_candidates,
                excluded,
                pending,
                untracked_visibility_revision,
            )
        };

        if candidates.is_empty() && sparse_delta_candidates.is_empty() {
            return Ok(None);
        }
        if !candidates.is_empty() {
            let mut t = self.paced_primary_telemetry.lock();
            t.eligible = t.eligible.saturating_add(candidates.len() as u64);
        }

        // Phase 2 ([T0, T1]): build each staged primary tree + key index +
        // secondary indexes off-lock in paced durable batches, followed by
        // bounded multi-pass catch-up so concurrent writers stay within the
        // 16,384 changed-ID final cut window (`M-14` Stage 1).
        let mut prepared_collections = HashMap::with_capacity(candidates.len());
        for candidate in candidates {
            // The checkpoint leaves it for later too, or it is refused.
            let last = self
                .btree_indices
                .read()
                .get(&candidate.collection)
                .cloned();
            if last.is_some_and(|last| {
                !self.disk_has_room_for_copy(&candidate.collection, &candidate.manager, &last)
            }) {
                continue;
            }
            if let Some(staged) = self.stage_candidate_off_lock(
                pager,
                candidate,
                &t0_excluded,
                &t0_pending_vault,
                t0_untracked_visibility_revision,
                primary_batch_rows,
                batch_byte_limit,
                wave_bytes_quiet,
                index_batch,
                index_run_budget,
                read_limit,
            )? {
                self.paced_primary_telemetry.lock().staged_collections += 1;
                prepared_collections.insert(staged.collection.clone(), staged);
            }
        }

        // Phase 2b (`M-14` `c3`): pre-verify WAL images and pre-sort/probe
        // index postings off-lock for eligible published sparse deltas.
        let mut prepared_sparse_deltas = HashMap::with_capacity(sparse_delta_candidates.len());
        for (name, manager) in sparse_delta_candidates {
            if let Some(delta) = self.prepare_sparse_cold_delta(&name, &manager, budget)? {
                prepared_sparse_deltas.insert(name, delta);
            }
        }

        if prepared_collections.is_empty() && prepared_sparse_deltas.is_empty() {
            Ok(None)
        } else {
            Ok(Some(PreparedPrimary {
                collections: prepared_collections,
                sparse_deltas: prepared_sparse_deltas,
            }))
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn stage_candidate_off_lock(
        &self,
        pager: &Arc<Pager>,
        mut candidate: StagedCandidate,
        t0_excluded: &HashSet<u64>,
        t0_pending_vault: &HashSet<EntityId>,
        t0_untracked_visibility_revision: u64,
        primary_batch_rows: usize,
        batch_byte_limit: usize,
        wave_bytes_quiet: usize,
        index_batch: IndexBatch,
        index_run_budget: usize,
        read_limit: usize,
    ) -> Result<Option<PreparedCollection>, StoreError> {
        #[cfg(test)]
        super::impl_pages::note_staged_copy(&candidate.collection);

        let mut watermark = WriteActivityWatermark::capture(self, &candidate.manager);

        // Collect only resident EntityIds off-lock (8 bytes per dirty row)
        // instead of buffering all serialized row payloads in RAM.
        let mut resident_ids: Vec<EntityId> = Vec::new();
        candidate.manager.for_each_entity(|entity| {
            resident_ids.push(entity.id);
            true
        });
        resident_ids.sort_unstable();
        resident_ids.dedup();

        let dense_rows = self.dense_checkpoint_rows(&candidate.collection);
        let format_version = candidate.format_version;
        let mut snapshot_deferred_rows: Vec<EntityId> = Vec::new();
        let mut deferred_overflow = false;
        let mut read_limit_aborted = false;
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

        let encode_resident = |id: EntityId,
                               deferred_rows: &mut Vec<EntityId>,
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
                    if deferred_rows.len() == STAGED_DEFERRED_ROWS_MAX {
                        *overflow = true;
                    } else {
                        deferred_rows.push(entity.id);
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

        // Stream merged ascending EntityIds from `base` + `resident_ids` in
        // coalesced `publish_staged()` waves. Each wave buffers at most one
        // RAM-bounded chunk (`<= batch_byte_limit`) at a time, runs any
        // triggered index spills inside the same ownership epoch, and yields
        // `vault_publication_lock` between waves.
        {
            let base = candidate.base.take();
            let mut base_cursor = base.as_ref().map(|source| source.cursor()).transpose()?;
            let mut resident_iter = resident_ids.into_iter().peekable();
            let mut stream_exhausted = false;

            {
                let mut pull_next_record =
                    |deferred_rows: &mut Vec<EntityId>,
                     overflow: &mut bool,
                     read_aborted: &mut bool,
                     collector: &mut Option<StagedIndexCollector>|
                     -> Result<Option<(EntityId, Vec<u8>)>, StoreError> {
                        loop {
                            if *overflow || *read_aborted {
                                return Ok(None);
                            }
                            if let Some(cursor) = base_cursor.as_mut() {
                                let base_id = cursor.peek_id()?;
                                let res_id = resident_iter.peek().copied();
                                match (base_id, res_id) {
                                    (Some(b), Some(r)) if r <= b => {
                                        if r == b {
                                            cursor.skip_record()?;
                                        }
                                        resident_iter.next();
                                        if let Some(bytes) =
                                            encode_resident(r, deferred_rows, overflow, collector)?
                                        {
                                            return Ok(Some((r, bytes)));
                                        }
                                    }
                                    (None, Some(r)) => {
                                        resident_iter.next();
                                        if let Some(bytes) =
                                            encode_resident(r, deferred_rows, overflow, collector)?
                                        {
                                            return Ok(Some((r, bytes)));
                                        }
                                    }
                                    (Some(b), _) => {
                                        if candidate.snapshot_removed.contains(&b) {
                                            cursor.skip_record()?;
                                            continue;
                                        }
                                        match cursor.next_record(read_limit) {
                                            Ok(Some(record)) => {
                                                if let Some(col) = collector.as_mut() {
                                                    match record.decode_with_budget(
                                                        format_version,
                                                        read_limit,
                                                    ) {
                                                        Ok((entity, _)) => {
                                                            col.record_entity(&entity)?;
                                                        }
                                                        Err(StoreError::ReadLimitExceeded {
                                                            ..
                                                        }) => {
                                                            *collector = None;
                                                        }
                                                        Err(error) => return Err(error),
                                                    }
                                                }
                                                return Ok(Some((record.id, record.bytes)));
                                            }
                                            Ok(None) => return Ok(None),
                                            Err(StoreError::ReadLimitExceeded { .. }) => {
                                                *read_aborted = true;
                                                return Ok(None);
                                            }
                                            Err(error) => return Err(error),
                                        }
                                    }
                                    (None, None) => return Ok(None),
                                }
                            } else if let Some(r) = resident_iter.next() {
                                if let Some(bytes) =
                                    encode_resident(r, deferred_rows, overflow, collector)?
                                {
                                    return Ok(Some((r, bytes)));
                                }
                            } else {
                                return Ok(None);
                            }
                        }
                    };

                let mut records: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
                while !stream_exhausted && !deferred_overflow && !read_limit_aborted {
                    // Pre-encode the wave's first RAM-bounded chunk completely
                    // off-lock so small/medium tables pay zero row serialization
                    // inside `vault_publication_lock`, and aborted/empty streams
                    // never open an ownership epoch.
                    records.clear();
                    let mut initial_chunk_bytes = 0usize;
                    while records.len() < primary_batch_rows
                        && initial_chunk_bytes < batch_byte_limit
                    {
                        let Some((id, value)) = pull_next_record(
                            &mut snapshot_deferred_rows,
                            &mut deferred_overflow,
                            &mut read_limit_aborted,
                            &mut index_collector,
                        )?
                        else {
                            stream_exhausted = true;
                            break;
                        };
                        let entry_bytes = value.len() + 8;
                        initial_chunk_bytes = initial_chunk_bytes.saturating_add(entry_bytes);
                        records.push((id.raw().to_be_bytes().to_vec(), value));
                        staged_entity_count += 1;
                        if index_collector
                            .as_ref()
                            .is_some_and(StagedIndexCollector::needs_spill)
                        {
                            break;
                        }
                    }
                    if deferred_overflow || read_limit_aborted || records.is_empty() {
                        break;
                    }

                    #[cfg(test)]
                    let wave_sample = records.first().cloned().into_iter().collect::<Vec<_>>();

                    let current_mark = WriteActivityWatermark::capture(self, &candidate.manager);
                    let writers_active = current_mark != watermark;
                    let wave_bytes_cap = if writers_active {
                        wave_bytes_quiet.min(STAGED_WAVE_BYTES_CONTENDED)
                    } else {
                        wave_bytes_quiet
                    };
                    let wave_rows_cap = if writers_active {
                        STAGED_WAVE_ROWS_CONTENDED
                    } else {
                        STAGED_WAVE_ROWS_QUIET
                    };
                    let wave_started = std::time::Instant::now();

                    self.publish_staged(|| {
                        let mut wave_bytes = initial_chunk_bytes;
                        let mut wave_rows = records.len();
                        let mut chunk_bytes = 0usize;
                        self.fill_staged_tree(&candidate.tree, &records)?;
                        records.clear();
                        if let Some(col) = index_collector.as_mut() {
                            let spilled = col.maybe_spill_in_epoch(self, pager, index_batch)?;
                            wave_bytes = wave_bytes.saturating_add(spilled);
                        }

                        while !stream_exhausted
                            && !deferred_overflow
                            && !read_limit_aborted
                            && wave_bytes < wave_bytes_cap
                            && wave_rows < wave_rows_cap
                            && (!writers_active
                                || wave_started.elapsed() < STAGED_WAVE_TIME_CONTENDED)
                        {
                            let Some((id, value)) = pull_next_record(
                                &mut snapshot_deferred_rows,
                                &mut deferred_overflow,
                                &mut read_limit_aborted,
                                &mut index_collector,
                            )?
                            else {
                                stream_exhausted = true;
                                break;
                            };
                            let entry_bytes = value.len() + 8;
                            if !records.is_empty()
                                && (records.len() >= primary_batch_rows
                                    || chunk_bytes.saturating_add(entry_bytes) > batch_byte_limit)
                            {
                                self.fill_staged_tree(&candidate.tree, &records)?;
                                records.clear();
                                chunk_bytes = 0;
                            }
                            chunk_bytes = chunk_bytes.saturating_add(entry_bytes);
                            wave_bytes = wave_bytes.saturating_add(entry_bytes);
                            wave_rows = wave_rows.saturating_add(1);
                            records.push((id.raw().to_be_bytes().to_vec(), value));
                            staged_entity_count += 1;

                            if index_collector
                                .as_ref()
                                .is_some_and(StagedIndexCollector::needs_spill)
                            {
                                if !records.is_empty() {
                                    self.fill_staged_tree(&candidate.tree, &records)?;
                                    records.clear();
                                    chunk_bytes = 0;
                                }
                                if let Some(col) = index_collector.as_mut() {
                                    let spilled =
                                        col.maybe_spill_in_epoch(self, pager, index_batch)?;
                                    wave_bytes = wave_bytes.saturating_add(spilled);
                                }
                            }
                        }

                        if !records.is_empty() {
                            self.fill_staged_tree(&candidate.tree, &records)?;
                            records.clear();
                        }
                        if let Some(col) = index_collector.as_mut() {
                            let _ = col.maybe_spill_in_epoch(self, pager, index_batch)?;
                        }
                        Ok(())
                    })?;

                    watermark = WriteActivityWatermark::capture(self, &candidate.manager);
                    if let Some(guard) = &candidate._staging_first_pub_guard {
                        guard.drain_if_needed();
                    }
                    #[cfg(test)]
                    if !wave_sample.is_empty() {
                        super::checkpoint_overlap::after_primary_batch(&wave_sample);
                    }
                }
            }
            // `base_cursor` and `base` drop right here so `backing_is_free()`
            // is immediately true before building indexes or entering checkpoint!
            drop(base_cursor);
            drop(base);
        }

        if deferred_overflow || read_limit_aborted || staged_entity_count == 0 {
            return Ok(None);
        }

        // Flush all key + secondary index postings collected in-pass into
        // minimal joint multi-tree ownership waves (zero disk re-scan!).
        let key_index = match index_collector {
            Some(collector) => Some(collector.finish(
                self,
                pager,
                index_batch,
                &candidate.manager,
                &mut watermark,
            )?),
            None => None,
        };

        let mut prepared = PreparedCollection {
            collection: candidate.collection,
            tree: candidate.tree,
            key_index,
            staged_secondary_specs: candidate.secondary_specs,
            manager: Arc::downgrade(&candidate.manager),
            version: format_version,
            snapshot_revisions: candidate.snapshot_revisions,
            snapshot_backing_revision: candidate.snapshot_backing_revision,
            snapshot_removed: candidate.snapshot_removed,
            snapshot_pending_vault: t0_pending_vault.clone(),
            snapshot_deferred_rows,
            snapshot_untracked_visibility_revision: t0_untracked_visibility_revision,
            staged_entity_count,
            _staging_first_pub_guard: candidate._staging_first_pub_guard,
        };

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
        )? {
            return Ok(None);
        }

        Ok(Some(prepared))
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

    /// Run `fill` in an ownership epoch of its own and publish the catalog
    /// with the trees it wrote: a crash then frees them, or keeps them whole.
    fn publish_staged(
        &self,
        fill: impl FnOnce() -> Result<(), StoreError>,
    ) -> Result<(), StoreError> {
        #[cfg(test)]
        STAGED_PUBLICATIONS.with(|count| count.set(count.get() + 1));
        let commit = self.commit.as_ref().expect("logged checkpoint");
        // Pre-drain any large pending WAL burst BEFORE acquiring
        // `vault_publication_lock` so foreground writers aren't stalled behind
        // an unrelated group-commit fsync.
        commit.force_sync().map_err(StoreError::Io)?;
        let _publication = self.vault_publication_lock.lock();
        self.end_prewrite_epoch()?;
        let pager = self.pager.as_ref().expect("paged checkpoint");
        let _ownership = pager.lock_ownership_mutations();
        commit.force_sync().map_err(StoreError::Io)?;
        let epoch = commit
            .next_page_ownership_epoch(self)
            .map_err(StoreError::Io)?;
        commit
            .begin_page_ownership_epoch(self, epoch)
            .map_err(StoreError::Io)?;
        struct Fence<'a>(&'a Pager, bool);
        impl Drop for Fence<'_> {
            fn drop(&mut self) {
                if self.1 {
                    self.0.fence_interrupted_ownership();
                }
            }
        }
        let mut fence = Fence(pager, true);
        fill()?;
        self.flush_paged_registry()?;
        commit
            .finish_count_batch_ownership_epoch(self, epoch)
            .map_err(StoreError::Io)?;
        fence.1 = false;
        Ok(())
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
        let touched_posting_trees: Vec<Arc<BTree>> = postings
            .as_ref()
            .map(|p| p.trees().into_iter().map(Arc::clone).collect())
            .unwrap_or_default();
        let commit = self.commit.as_ref().expect("logged checkpoint");
        commit.force_sync().map_err(StoreError::Io)?;
        let _publication = self.vault_publication_lock.lock();
        self.end_prewrite_epoch()?;
        let pager = self.pager.as_ref().expect("paged checkpoint");
        let _ownership = pager.lock_ownership_mutations();
        commit.force_sync().map_err(StoreError::Io)?;
        let epoch = commit
            .next_page_ownership_epoch(self)
            .map_err(StoreError::Io)?;
        commit
            .begin_page_ownership_epoch(self, epoch)
            .map_err(StoreError::Io)?;
        struct Fence<'a>(&'a Pager, bool);
        impl Drop for Fence<'_> {
            fn drop(&mut self) {
                if self.1 {
                    self.0.fence_interrupted_ownership();
                }
            }
        }
        let mut fence = Fence(pager, true);
        let touched_primary = !upserts.is_empty() || !deletes.is_empty();
        if !upserts.is_empty() {
            tree.upsert_batch_sorted(upserts)
                .map_err(|e| StoreError::Io(std::io::Error::other(e.to_string())))?;
        }
        for id in deletes {
            let _ = tree
                .delete(&id.raw().to_be_bytes())
                .map_err(|e| StoreError::Io(std::io::Error::other(e.to_string())))?;
        }
        if touched_primary {
            self.retire_btree(Arc::clone(tree));
        }
        if let Some(postings) = postings {
            if !postings.is_empty() {
                let _ = postings.apply()?;
                for index_tree in touched_posting_trees {
                    self.retire_btree(index_tree);
                }
            }
        }
        self.flush_paged_registry()?;
        commit
            .finish_count_batch_ownership_epoch(self, epoch)
            .map_err(StoreError::Io)?;
        fence.1 = false;
        Ok(())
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
            let rows = crate::storage::unified::segment::CHECKPOINT_MUTATIONS_MAX as i64 + 512;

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
            let base_rows = crate::storage::unified::segment::CHECKPOINT_MUTATIONS_MAX as i64 + 512;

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
            wave_postings: STAGED_INDEX_WAVE_POSTINGS_QUIET,
            wave_bytes: STAGED_INDEX_WAVE_BYTES_QUIET,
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
        assert_eq!(
            published, 2,
            "one publication for the spilled run, one for the merged index (tail merged in-memory)"
        );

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

    #[test]
    fn m14_stage1_single_interval_overflow_aborts_safely_and_reclaims_pages() {
        run_with_server_stack(|| {
            let dir = tempfile::tempdir().expect("tempdir");
            let path = dir.path().join("m14_stage1_overflow.rdb");
            let initial_rows = 33_000i64;
            let burst_rows = 17_000i64; // > CHECKPOINT_MUTATIONS_MAX (16,384) in a single interval!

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
                    }
                });

                let store = rt.db().store();
                let prepared = store
                    .prepare_paced_primary(32 * 1024 * 1024)
                    .expect("prepare_paced_primary returns Ok(None) on single-interval overflow");
                drop(hook);
                assert!(
                    prepared.is_none(),
                    "single 17,000-ID interval must fail closed instead of publishing partial tree"
                );
                let tel = store.paced_primary_telemetry();
                assert!(
                    tel.cut_aborted_delta_limit >= 1 || tel.cut_aborted_journal_lost >= 1,
                    "expected abort telemetry counter, got {tel:?}"
                );
                assert!(tel.last_fallback_reason.is_some());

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

    #[test]
    fn staged_bulk_checkpoint_coalesces_publications_and_scrubs_clean() {
        run_with_server_stack(|| {
            let dir = tempfile::tempdir().expect("invariant: create temp dir");
            let path = dir.path().join("coalesced_bulk.rdb");
            // Stay below the 32,768-row / 32 MiB volume-delta auto-flush
            // threshold while keeping ~20 MiB of primary + index payload so
            // `prepare_paced_primary` exercises first-publication staging.
            let total_rows = 24_576i64; // Exact multiple of 32, 64, and 512.
            let pad = "p".repeat(800);

            {
                let rt = open_disk_runtime(&path);
                rt.execute_query(
                    "CREATE TABLE bulk_stage (id INTEGER PRIMARY KEY, grp INTEGER, bucket INTEGER, payload TEXT)",
                )
                .expect("invariant: create bulk_stage");
                rt.execute_query("CREATE INDEX idx_bulk_grp ON bulk_stage (grp)")
                    .expect("invariant: create grp index");
                rt.execute_query("CREATE INDEX idx_bulk_bucket ON bulk_stage (bucket)")
                    .expect("invariant: create bucket index");

                let ids: Vec<i64> = (0..total_rows).collect();
                for chunk in ids.chunks(512) {
                    let values = chunk
                        .iter()
                        .map(|id| format!("({id}, {}, {}, '{pad}-{id}')", id % 32, id % 64))
                        .collect::<Vec<_>>()
                        .join(",");
                    rt.execute_query(&format!(
                        "INSERT INTO bulk_stage (id, grp, bucket, payload) VALUES {values}"
                    ))
                    .expect("invariant: seed bulk_stage chunk");
                }

                let store = rt.db().store();
                assert!(
                    !store
                        .get_collection("bulk_stage")
                        .expect("invariant: bulk_stage exists")
                        .has_backing(),
                    "bulk_stage should still be uncheckpointed before prepare_paced_primary"
                );
                STAGED_PUBLICATIONS.with(|count| count.set(0));
                let prepared = store
                    .prepare_paced_primary(16 * 1024 * 1024)
                    .expect("invariant: prepare_paced_primary")
                    .expect("invariant: bulk_stage staged");
                let publications = STAGED_PUBLICATIONS.with(std::cell::Cell::get);
                assert!(
                    (1..=3).contains(&publications),
                    "expected ~22 MiB primary + indexes to coalesce into <= 3 publish_staged waves, got {publications}"
                );
                assert!(prepared.get("bulk_stage").is_some());

                store
                    .persist_checkpoint(
                        false,
                        Some(&prepared),
                        super::super::checkpoint_delta::ReaderDeferral::Never,
                        None,
                        &HashMap::new(),
                    )
                    .expect("invariant: persist_checkpoint with coalesced staged tree");
                rt.graceful_shutdown(false)
                    .expect("invariant: graceful shutdown");
            }

            {
                let reopened = open_disk_runtime(&path);
                let cnt = reopened
                    .execute_query("SELECT COUNT(*) AS c FROM bulk_stage")
                    .expect("invariant: count after reopen");
                assert_eq!(
                    cnt.result.records[0].get("c"),
                    Some(&Value::Integer(total_rows))
                );
                let grp_rows = reopened
                    .execute_query("SELECT id FROM bulk_stage WHERE grp = 7")
                    .expect("invariant: grp secondary index query");
                assert_eq!(grp_rows.result.records.len(), (total_rows / 32) as usize);
                let bucket_rows = reopened
                    .execute_query("SELECT id FROM bulk_stage WHERE bucket = 13")
                    .expect("invariant: bucket secondary index query");
                assert_eq!(bucket_rows.result.records.len(), (total_rows / 64) as usize);
                let findings = reopened
                    .verify_persisted_indexes("bulk_stage")
                    .expect("invariant: verify persisted indexes");
                assert!(findings.is_empty(), "index parity findings: {findings:?}");
                reopened
                    .graceful_shutdown(false)
                    .expect("invariant: shutdown reopened");
            }
            assert_scrub_clean(&path, "coalesced staged bulk checkpoint");
        });
    }

    #[test]
    fn staged_index_spill_coalesces_inside_primary_wave_and_reopens_clean() {
        run_with_server_stack(|| {
            let dir = tempfile::tempdir().expect("invariant: create temp dir");
            let path = dir.path().join("coalesced_spill.rdb");
            let total_rows = 25_000i64;

            {
                let rt = open_disk_runtime(&path);
                rt.execute_query(
                    "CREATE TABLE spill_stage (id INTEGER PRIMARY KEY, grp INTEGER, bucket INTEGER, tag TEXT)",
                )
                .expect("invariant: create spill_stage");
                rt.execute_query("CREATE INDEX idx_spill_grp ON spill_stage (grp)")
                    .expect("invariant: create grp index");
                rt.execute_query("CREATE INDEX idx_spill_bucket ON spill_stage (bucket)")
                    .expect("invariant: create bucket index");
                rt.execute_query("CREATE INDEX idx_spill_tag ON spill_stage (tag)")
                    .expect("invariant: create tag index");

                let ids: Vec<i64> = (0..total_rows).collect();
                for chunk in ids.chunks(512) {
                    let values = chunk
                        .iter()
                        .map(|id| {
                            format!(
                                "({id}, {}, {}, 'tag-{:06}')",
                                (id * 7) % 50,
                                (id * 13) % 100,
                                id
                            )
                        })
                        .collect::<Vec<_>>()
                        .join(",");
                    rt.execute_query(&format!(
                        "INSERT INTO spill_stage (id, grp, bucket, tag) VALUES {values}"
                    ))
                    .expect("invariant: seed spill_stage chunk");
                }

                // 2 MiB budget -> 1 MiB total index-run buffer, forcing multiple
                // spills across 5 runs that all coalesce inside the primary wave
                // epoch and merge in a single coalesced finish wave.
                let store = rt.db().store();
                STAGED_PUBLICATIONS.with(|count| count.set(0));
                let prepared = store
                    .prepare_paced_primary(2 * 1024 * 1024)
                    .expect("invariant: prepare_paced_primary with tight spill budget")
                    .expect("invariant: spill_stage staged");
                let publications = STAGED_PUBLICATIONS.with(std::cell::Cell::get);
                assert!(
                    (1..=4).contains(&publications),
                    "expected tight-budget spilled index staging to coalesce into <= 4 publications, got {publications}"
                );
                assert!(prepared.get("spill_stage").is_some());

                store
                    .persist_checkpoint(
                        false,
                        Some(&prepared),
                        super::super::checkpoint_delta::ReaderDeferral::Never,
                        None,
                        &HashMap::new(),
                    )
                    .expect("invariant: persist_checkpoint with spilled indexes");
                rt.graceful_shutdown(false)
                    .expect("invariant: graceful shutdown");
            }

            {
                let reopened = open_disk_runtime(&path);
                let cnt = reopened
                    .execute_query("SELECT COUNT(*) AS c FROM spill_stage")
                    .expect("invariant: count spill_stage");
                assert_eq!(
                    cnt.result.records[0].get("c"),
                    Some(&Value::Integer(total_rows))
                );
                let by_tag = reopened
                    .execute_query("SELECT id FROM spill_stage WHERE tag = 'tag-012345'")
                    .expect("invariant: tag index lookup");
                assert_eq!(by_tag.result.records.len(), 1);
                assert_eq!(
                    by_tag.result.records[0].get("id"),
                    Some(&Value::Integer(12_345))
                );
                let findings = reopened
                    .verify_persisted_indexes("spill_stage")
                    .expect("invariant: verify spilled persisted indexes");
                assert!(findings.is_empty(), "spilled index findings: {findings:?}");
                reopened
                    .graceful_shutdown(false)
                    .expect("invariant: shutdown reopened");
            }
            assert_scrub_clean(&path, "coalesced spilled index staging");
        });
    }
}
